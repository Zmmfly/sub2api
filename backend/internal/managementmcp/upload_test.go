package managementmcp

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/Wei-Shaw/sub2api/internal/pkg/uploadrate"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

type uploadSettingRepo struct{ service.SettingRepository }

func (uploadSettingRepo) GetValue(_ context.Context, key string) (string, error) {
	if key == service.SettingKeyRequestThrottleEnabled {
		return "true", nil
	}
	return "", service.ErrSettingNotFound
}

func TestMCPUploadThrottleChargesOnlyExternalToolBody(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const resource = "https://platform.example/api/v1/mcp"
	settings := service.NewSettingService(uploadSettingRepo{}, nil)
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	auth := &testTokenAuth{principals: map[string]*service.MCPPrincipal{
		"writer": {UserID: 7, GrantID: "write", Role: service.RoleUser, Scope: service.MCPScopeUser, Resource: resource, UserUploadMbps: 3, RequestUploadMbps: 1},
	}}

	// This private handler is entered after the public request was completely
	// uploaded. Removing the bandwidth coordinator there checks that reading
	// the SDK-generated REST request consumes no second bandwidth grant.
	var dispatched atomic.Int32
	inner := gin.New()
	inner.POST("/api/v1/keys", DispatchAuth(false), func(c *gin.Context) {
		subject, ok := middleware.GetAuthSubjectFromContext(c)
		require.True(t, ok)
		require.Equal(t, int64(7), subject.UserID)
		server.Close()
		var payload struct{ Name string }
		require.NoError(t, json.NewDecoder(c.Request.Body).Decode(&payload))
		require.Equal(t, "upload-test", payload.Name)
		dispatched.Add(1)
		c.JSON(http.StatusCreated, gin.H{"data": gin.H{"id": 8}})
	})
	outer := gin.New()
	outer.POST("/api/v1/mcp", middleware.RequestUploadPolicy(settings, client, nil), Authenticate(auth, nil, func(context.Context) (string, error) { return resource, nil }), gin.WrapH(NewHandler(inner, nil)))
	body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"user_create_api_key","arguments":{"idempotency_key":"upload-rate","body":{"name":"upload-test"}}}}` + strings.Repeat(" ", 60_000)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer writer")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("MCP-Protocol-Version", "2025-06-18")
	rec := httptest.NewRecorder()
	started := time.Now()
	outer.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.EqualValues(t, 1, dispatched.Load(), rec.Body.String())
	require.Greater(t, time.Since(started), 350*time.Millisecond)
}

type mcpFailedBody struct{ err error }

func (r mcpFailedBody) Read([]byte) (int, error) { return 0, r.err }

func TestMCPUploadReadErrorPreservesCause(t *testing.T) {
	handler := NewHandler(http.NotFoundHandler(), nil)
	for _, tc := range []struct {
		name   string
		err    error
		status int
	}{
		{"rate coordinator", uploadrate.ErrUnavailable, http.StatusServiceUnavailable},
		{"size", &http.MaxBytesError{Limit: maxRequestBytes}, http.StatusRequestEntityTooLarge},
		{"truncated", io.ErrUnexpectedEOF, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, "/api/v1/mcp", io.NopCloser(mcpFailedBody{tc.err}))
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			require.Equal(t, tc.status, response.Code)
			if tc.status == http.StatusServiceUnavailable {
				require.Equal(t, "1", response.Header().Get("Retry-After"))
			}
		})
	}
}

func TestMCPUploadFailureOnWire(t *testing.T) {
	const resource = "https://platform.example/api/v1/mcp"
	settings := service.NewSettingService(uploadSettingRepo{}, nil)
	db := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: db.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	require.NoError(t, client.Ping(context.Background()).Err())
	auth := &testTokenAuth{principals: map[string]*service.MCPPrincipal{
		"writer": {UserID: 7, Role: service.RoleUser, Scope: service.MCPScopeUser, Resource: resource},
	}}
	router := gin.New()
	router.POST("/api/v1/mcp", middleware.RequestUploadPolicy(settings, client, nil),
		Authenticate(auth, nil, func(context.Context) (string, error) { return resource, nil }),
		gin.WrapH(NewHandler(http.NotFoundHandler(), nil)))
	server := httptest.NewServer(httputil.WithBodyReadTimeout(router, 120*time.Millisecond))
	defer server.Close()

	for _, tc := range []struct {
		name           string
		length, status int
	}{
		{"stalled upload", 10, http.StatusRequestTimeout},
		{"coordinator unavailable", 1, http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.status == http.StatusServiceUnavailable {
				db.SetError("ERR coordinator unavailable")
			}
			conn, err := net.DialTimeout("tcp", server.Listener.Addr().String(), time.Second)
			require.NoError(t, err)
			defer func() { _ = conn.Close() }()
			require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
			_, err = fmt.Fprintf(conn, "POST /api/v1/mcp HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer writer\r\nContent-Length: %d\r\n\r\n{", tc.length)
			require.NoError(t, err)
			res, err := http.ReadResponse(bufio.NewReader(conn), nil)
			require.NoError(t, err)
			defer func() { _ = res.Body.Close() }()
			require.Equal(t, tc.status, res.StatusCode)
			if tc.status == http.StatusServiceUnavailable {
				require.Equal(t, "1", res.Header.Get("Retry-After"))
			}
		})
	}
}
