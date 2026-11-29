//go:build integration

package routes

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

type mixedUploadKeyRepo struct {
	service.APIKeyRepository
	keys map[string]*service.APIKey
}

func (r *mixedUploadKeyRepo) GetByKeyForAuth(_ context.Context, key string) (*service.APIKey, error) {
	stored, ok := r.keys[key]
	if !ok {
		return nil, service.ErrAPIKeyNotFound
	}
	clone := *stored
	return &clone, nil
}

func (*mixedUploadKeyRepo) UpdateLastUsed(context.Context, int64, time.Time) error { return nil }

// Two independent auth/settings caches and Redis clients model two replicas.
// Only the upstream response is replaced: the test acknowledges the number of
// bytes actually consumed so client-side TCP buffering cannot end a measurement.
func newMixedUploadGateway(t *testing.T, addr string, keys *mixedUploadKeyRepo, ready chan<- struct{}, release <-chan struct{}) *httptest.Server {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = rdb.Close() })
	cfg := &config.Config{RunMode: config.RunModeSimple}
	settings := service.NewSettingService(&mcpRouteSettingsRepo{
		values: map[string]string{service.SettingKeyRequestThrottleEnabled: "true"},
	}, cfg)
	keyService := service.NewAPIKeyService(keys, nil, nil, nil, nil, nil, cfg)
	auth := middleware.NewAPIKeyAuthMiddleware(keyService, nil, cfg)
	r := gin.New()
	r.Use(middleware.RequestUploadPolicy(settings, rdb, nil), middleware.TrafficCapture(), gin.HandlerFunc(auth))
	r.Use(func(c *gin.Context) {
		ready <- struct{}{}
		select {
		case <-release:
			c.Next()
		case <-c.Request.Context().Done():
			c.Abort()
		}
	})
	r.POST("/v1/responses", func(c *gin.Context) {
		body, err := httputil.ReadRequestBodyWithPrealloc(c.Request)
		if err != nil {
			if !middleware.RejectRequestBodyReadError(c, "openai", err) {
				middleware.AbortWithError(c, http.StatusBadRequest, "INVALID_REQUEST", "Could not read request body")
			}
			return
		}
		count := strconv.Itoa(len(body))
		if c.GetHeader("Accept") == "text/event-stream" {
			c.SSEvent("received", count)
			c.Writer.Flush()
		} else {
			c.String(http.StatusOK, "%s", count)
		}
	})
	r.GET("/v1/responses", func(c *gin.Context) {
		traffic := service.NewOpenAIWSClientTraffic()
		defer traffic.Close()
		conn, err := websocket.Accept(traffic.WrapResponseWriter(c.Writer), c.Request, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		conn.SetReadLimit(1 << 20)
		ctx := c.Request.Context()
		_, body, err := traffic.ReadClientMessage(ctx, conn, 3*time.Second, websocket.StatusPolicyViolation, "upload stalled")
		if err == nil {
			_ = traffic.WriteClientMessage(ctx, conn, websocket.MessageText, []byte(strconv.Itoa(len(body))))
		}
	})
	s := httptest.NewServer(httputil.WithBodyReadTimeout(r, 2*time.Second))
	t.Cleanup(s.Close)
	return s
}

func mixedUploadHTTP(ctx context.Context, server *httptest.Server, key string, body []byte, stream bool) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v1/responses", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("x-api-key", key)
	if stream {
		req.Header.Set("Accept", "text/event-stream")
	}
	resp, err := server.Client().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	reply, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	want := strconv.Itoa(len(body))
	if stream {
		if !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
			return fmt.Errorf("expected SSE, received %q", resp.Header.Get("Content-Type"))
		}
		want = "event:received\ndata:" + want + "\n\n"
	}
	if resp.StatusCode != http.StatusOK || string(reply) != want {
		return fmt.Errorf("HTTP %d acknowledged %q, want %q", resp.StatusCode, reply, want)
	}
	return nil
}

func mixedUploadWS(ctx context.Context, server *httptest.Server, key string, body []byte) error {
	url := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses"
	conn, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{
		HTTPHeader: http.Header{"X-Api-Key": {key}},
		HTTPClient: server.Client(),
	})
	if err != nil {
		return err
	}
	defer conn.CloseNow()
	if err := conn.Write(ctx, websocket.MessageBinary, body); err != nil {
		return err
	}
	kind, reply, err := conn.Read(ctx)
	if err != nil {
		return err
	}
	if kind != websocket.MessageText || string(reply) != strconv.Itoa(len(body)) {
		return fmt.Errorf("WebSocket acknowledged %q (%v)", reply, kind)
	}
	return nil
}

func TestRequestThrottleAcrossReplicasAndProtocols(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rdb := startAuthRouteRedis(t, context.Background())
	const singleUpload = 250_000
	const totalPerUser = 3 * singleUpload
	shared := &service.User{ID: 7, Status: service.StatusActive, RequestUploadMbps: 8, UserUploadMbps: 2}
	other := &service.User{ID: 8, Status: service.StatusActive, RequestUploadMbps: 8, UserUploadMbps: 2}
	keys := &mixedUploadKeyRepo{keys: make(map[string]*service.APIKey)}
	for i, binding := range []struct {
		key  string
		user *service.User
	}{
		{"shared-http", shared}, {"shared-sse", shared}, {"shared-ws", shared}, {"other-http", other},
	} {
		keys.keys[binding.key] = &service.APIKey{ID: int64(i + 1), Key: binding.key, User: binding.user, UserID: binding.user.ID, Status: service.StatusActive}
	}
	ready := make(chan struct{}, 4)
	release := make(chan struct{})
	first := newMixedUploadGateway(t, rdb.Options().Addr, keys, ready, release)
	second := newMixedUploadGateway(t, rdb.Options().Addr, keys, ready, release)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	body := bytes.Repeat([]byte("x"), totalPerUser)
	type result struct {
		name string
		at   time.Time
		err  error
	}
	done := make(chan result, 4)
	for _, job := range []struct {
		name   string
		upload func() error
	}{
		{"shared HTTP", func() error { return mixedUploadHTTP(ctx, first, "shared-http", body[:singleUpload], false) }},
		{"shared SSE", func() error { return mixedUploadHTTP(ctx, second, "shared-sse", body[:singleUpload], true) }},
		{"shared WS", func() error { return mixedUploadWS(ctx, second, "shared-ws", body[:singleUpload]) }},
		{"other HTTP", func() error { return mixedUploadHTTP(ctx, first, "other-http", body, false) }},
	} {
		go func() {
			err := job.upload()
			done <- result{job.name, time.Now(), err}
		}()
	}
	for range 4 {
		select {
		case <-ready:
		case <-ctx.Done():
			close(release)
			t.Fatal("the four authenticated transports did not arrive at the start barrier")
		}
	}
	start := time.Now()
	close(release)
	var sharedDuration, otherDuration time.Duration
	for range 4 {
		result := <-done
		require.NoError(t, result.err, result.name)
		duration := result.at.Sub(start)
		t.Logf("%s acknowledged in %s", result.name, duration.Round(time.Millisecond))
		if result.name == "other HTTP" {
			otherDuration = duration
		} else {
			sharedDuration = max(sharedDuration, duration)
		}
	}
	// Each user uploads 750,000 bytes at 2 Mbps, i.e. three seconds.
	// Omitting any one shared transport, or accounting separately by replica
	// or credential, lets the shared user finish within ~2s. Using one bucket
	// for all users makes the last acknowledgement take ~6s.
	for label, d := range map[string]time.Duration{"shared user": sharedDuration, "other user": otherDuration} {
		t.Logf("%s: %.3f Mbps over %d payload bytes", label, float64(totalPerUser)*8/1e6/d.Seconds(), totalPerUser)
		require.Greater(t, d, 2700*time.Millisecond, label)
		require.Less(t, d, 5200*time.Millisecond, label)
	}
}
