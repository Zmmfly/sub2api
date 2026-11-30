package middleware

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestPanelAuditUploadBody(t *testing.T) {
	const edit = "/api/v1/admin/users"
	const omitted = "/api/v1/admin/prompt-audit/config"
	const limit = service.AuditRequestBodyCaptureLimit
	for _, tc := range []struct {
		name, path, failure    string
		textLength, wantStatus int
		wantHandler            bool
	}{
		{"stalled during audit", edit, "stall", 3, 408, false},
		{"coordinator failed during audit", edit, "redisBeforeAudit", 3, 503, false},
		{"stalled after audit prefix", edit, "stall", limit + 128, 408, true},
		{"coordinator failed after audit prefix", edit, "redisDuringBind", limit + 128, 503, true},
		{"credential-bearing body", omitted, "redisDuringBind", 3, 503, true},
		{"complete large edit", edit, "", limit + 128, 200, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &auditCaptureRepository{}
			audit := service.NewAuditLogService(repo, nil)
			audit.Start()
			t.Cleanup(audit.Stop)
			db := miniredis.RunT(t)
			client := uploadRedisClient(t, db)
			require.NoError(t, client.Ping(context.Background()).Err())
			settings := service.NewSettingService(uploadHTTPSettings{values: map[string]string{
				service.SettingKeyRequestThrottleEnabled: "true",
			}}, &config.Config{})
			if tc.failure == "redisBeforeAudit" {
				db.SetError("ERR coordinator unavailable")
			}
			router := gin.New()
			user := &service.User{ID: 7, UserUploadMbps: 64, RequestUploadMbps: 64}
			router.Use(RequestUploadPolicy(settings, client, nil), func(c *gin.Context) {
				ApplyUserUploadThrottle(c, user, func(context.Context) (*service.User, error) { return user, nil })
				c.Set(string(ContextKeyUser), AuthSubject{UserID: user.ID})
				c.Next()
			}, gin.HandlerFunc(NewAuditLogMiddleware(audit)))
			var called atomic.Bool
			router.PUT(tc.path, func(c *gin.Context) {
				called.Store(true)
				if tc.failure == "redisDuringBind" {
					db.SetError("ERR coordinator unavailable")
				}
				var edit struct{ Text string }
				if err := c.ShouldBindJSON(&edit); err != nil {
					response.BadRequest(c, "Invalid edit")
					return
				}
				if edit.Text != strings.Repeat("x", tc.textLength) {
					response.BadRequest(c, "Incomplete edit")
					return
				}
				response.Success(c, nil)
			})
			server := httptest.NewServer(httputil.WithBodyReadTimeout(router, 120*time.Millisecond))
			t.Cleanup(server.Close)
			conn, err := net.DialTimeout("tcp", server.Listener.Addr().String(), time.Second)
			require.NoError(t, err)
			defer func() { _ = conn.Close() }()
			require.NoError(t, conn.SetDeadline(time.Now().Add(6*time.Second)))
			data := `{"text":"` + strings.Repeat("x", tc.textLength) + `"}`
			length := len(data)
			if tc.failure == "stall" {
				data = data[:length-2] // Leave a JSON string and the socket open.
			}
			_, err = fmt.Fprintf(conn, "PUT %s HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", tc.path, length, data)
			require.NoError(t, err)
			res, err := http.ReadResponse(bufio.NewReader(conn), nil)
			require.NoError(t, err)
			defer func() { _ = res.Body.Close() }()
			body, err := io.ReadAll(res.Body)
			require.NoError(t, err)
			require.Equal(t, tc.wantStatus, res.StatusCode, string(body))
			if tc.wantStatus >= 400 {
				require.Contains(t, string(body), fmt.Sprintf(`"code":%d`, tc.wantStatus))
			}
			if tc.wantStatus == 503 {
				require.Equal(t, "1", res.Header.Get("Retry-After"))
			}
			require.Equal(t, tc.wantHandler, called.Load())
			server.Close()
			audit.Stop()
			require.Len(t, repo.logs, 1)
			require.Equal(t, tc.wantStatus, repo.logs[0].StatusCode)
			require.Equal(t, user.ID, *repo.logs[0].ActorUserID)
			require.NotContains(t, repo.logs[0].RequestBody, "xxx")
			if tc.textLength > limit {
				require.Contains(t, repo.logs[0].RequestBody, "exceeds")
			}
		})
	}
}
