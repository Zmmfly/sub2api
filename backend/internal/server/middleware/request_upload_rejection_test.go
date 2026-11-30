package middleware

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestRequestUploadHTTPGroupAndBudgetRejectionsBeforeBody(t *testing.T) {
	cfg := &config.Config{RunMode: config.RunModeStandard}
	settings := service.NewSettingService(uploadHTTPSettings{values: map[string]string{
		service.SettingKeyRequestThrottleEnabled: "true",
	}}, cfg)
	user := &service.User{ID: 7, Status: service.StatusActive, Balance: 10}
	repo := fakeAPIKeyRepo{getByKey: func(_ context.Context, credential string) (*service.APIKey, error) {
		group := &service.Group{ID: 41, Platform: service.PlatformAnthropic, Status: service.StatusActive, Hydrated: true}
		key := &service.APIKey{ID: 11, Key: credential, Status: service.StatusActive, UserID: user.ID, User: user, GroupID: &group.ID, Group: group}
		switch credential {
		case "disabled-group":
			group.Status = service.StatusDisabled
		case "exhausted-quota":
			key.Status = service.StatusAPIKeyQuotaExhausted
		default:
			return nil, service.ErrAPIKeyNotFound
		}
		return key, nil
	}}
	keys := service.NewAPIKeyService(repo, nil, nil, nil, nil, nil, cfg)
	auth := NewAPIKeyAuthMiddleware(keys, nil, cfg)
	router := gin.New()
	router.Use(RequestUploadPolicy(settings, uploadRedisClient(t, miniredis.RunT(t)), nil))
	router.POST("/v1/messages", gin.HandlerFunc(auth), func(c *gin.Context) { c.Status(http.StatusOK) })
	server := httptest.NewServer(httputil.WithBodyReadTimeout(router, 0))
	defer server.Close()

	for _, tc := range []struct {
		credential string
		status     int
		code       string
		message    string
	}{
		{"disabled-group", http.StatusForbidden, "GROUP_DISABLED", "API Key 所属分组已停用"},
		{"exhausted-quota", http.StatusTooManyRequests, "API_KEY_QUOTA_EXHAUSTED", "API key 额度已用完"},
	} {
		t.Run(tc.credential, func(t *testing.T) {
			conn, err := net.DialTimeout("tcp", server.Listener.Addr().String(), time.Second)
			require.NoError(t, err)
			defer func() { _ = conn.Close() }()
			require.NoError(t, conn.SetDeadline(time.Now().Add(2*time.Second)))
			// Keep the body unfinished and the write side open until the rejection arrives.
			_, err = fmt.Fprintf(conn, "POST /v1/messages HTTP/1.1\r\nHost: localhost\r\nx-api-key: %s\r\nContent-Length: 4096\r\n\r\n{", tc.credential)
			require.NoError(t, err)
			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			require.NoError(t, err, "admission must reject without waiting for the upload to finish")
			defer func() { _ = resp.Body.Close() }()
			var body ErrorResponse
			require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
			require.Equal(t, tc.status, resp.StatusCode)
			require.Equal(t, tc.code, body.Code)
			require.Equal(t, tc.message, body.Message)
		})
	}
}
