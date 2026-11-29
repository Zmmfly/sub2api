//go:build integration

package routes

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/handler"
	adminhandler "github.com/Wei-Shaw/sub2api/internal/handler/admin"
	"github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/Wei-Shaw/sub2api/internal/pkg/uploadrate"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

const (
	liveSelfPath = "/api/v1/usage/dashboard/upload-rate"
	liveListPath = "/api/v1/admin/users/upload-rates?user_ids=7,8,9"
	liveOpsPath  = "/api/v1/admin/ops/user-upload-rates"
)

type liveRateUsers struct {
	service.UserRepository
	byID map[int64]*service.User
}

func (r *liveRateUsers) GetByID(_ context.Context, id int64) (*service.User, error) {
	if user := r.byID[id]; user != nil {
		copy := *user
		return &copy, nil
	}
	return nil, service.ErrUserNotFound
}

func (*liveRateUsers) GetUserAvatar(context.Context, int64) (*service.UserAvatar, error) {
	return nil, nil
}

func newLiveRateGateway(t *testing.T, addr string, keys *mixedUploadKeyRepo, users *service.UserService, jwt *service.AuthService, cfg *config.Config, enabled bool) *httptest.Server {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: addr, ReadTimeout: 400 * time.Millisecond, MaxRetries: -1})
	t.Cleanup(func() { _ = rdb.Close() })
	meter := uploadrate.NewMeter(rdb)
	t.Cleanup(meter.Close)
	settings := service.NewSettingService(&mcpRouteSettingsRepo{values: map[string]string{service.SettingKeyRequestThrottleEnabled: strconv.FormatBool(enabled)}}, cfg)
	keyService := service.NewAPIKeyService(keys, nil, nil, nil, nil, nil, cfg)
	keyAuth := middleware.NewAPIKeyAuthMiddleware(keyService, nil, cfg)
	r := gin.New()
	r.Use(middleware.UploadRateContext(meter), middleware.RequestUploadPolicy(settings, rdb, meter), middleware.TrafficCapture())
	api := r.Group("/v1", gin.HandlerFunc(keyAuth))
	api.POST("/responses", func(c *gin.Context) {
		// Replay the decompressed body as model admission does. Meter only the original ingress.
		body, err := httputil.ReadRequestBodyWithPrealloc(c.Request)
		if err != nil {
			middleware.RejectRequestBodyReadError(c, "openai", err)
			return
		}
		c.Request.Body = httputil.NewPrereadBody(body)
		body, err = httputil.ReadRequestBodyWithPrealloc(c.Request)
		if err != nil {
			middleware.RejectRequestBodyReadError(c, "openai", err)
			return
		}
		count := strconv.Itoa(len(body))
		if c.GetHeader("Accept") == "text/event-stream" {
			c.SSEvent("received", count)
			c.Writer.Flush()
			return
		}
		c.String(http.StatusOK, "%s", count)
	})
	api.GET("/responses", func(c *gin.Context) {
		conn, err := websocket.Accept(c.Writer, c.Request, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		conn.SetReadLimit(1 << 20)
		_, body, err := conn.Read(c.Request.Context())
		if err == nil {
			_ = conn.Write(c.Request.Context(), websocket.MessageText, []byte(strconv.Itoa(len(body))))
		}
	})
	ops := service.NewOpsService(nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	h := mcpRouteHandlers()
	h.Usage = handler.NewUsageHandler(nil, nil, ops, nil, nil)
	h.Admin.User = adminhandler.NewUserHandler(nil, nil, nil, nil, nil, users, nil)
	h.Admin.Ops = adminhandler.NewOpsHandler(ops)
	v1 := r.Group("/api/v1")
	audit := middleware.AuditLogMiddleware(mcpRouteNext)
	RegisterUserRoutes(v1, h, middleware.NewJWTAuthMiddleware(jwt, users, nil, nil), audit, nil, nil)
	RegisterAdminRoutes(v1, h, middleware.NewAdminAuthMiddleware(jwt, users, nil, nil), audit, middleware.StepUpAuthMiddleware(mcpRouteNext), nil, nil)
	server := httptest.NewServer(httputil.WithBodyReadTimeout(r, 12*time.Second))
	t.Cleanup(server.Close)
	return server
}

type liveRateView struct {
	Self    *float64          `json:"upload_mbps"`
	ByUser  map[int64]float64 `json:"upload_mbps_by_user"`
	Enabled bool              `json:"enabled"`
}

func pollLiveRates(t *testing.T, ctx context.Context, server *httptest.Server, path, token string, status int) liveRateView {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+path, nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, status, resp.StatusCode, "%s: %s", path, body)
	require.Contains(t, resp.Header.Get("Cache-Control"), "no-store")
	var result struct {
		Data liveRateView `json:"data"`
	}
	require.NoError(t, json.Unmarshal(body, &result))
	return result.Data
}

func waitForLiveRate(t *testing.T, timeout time.Duration, matches func() bool, why string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !matches() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", why)
		}
		time.Sleep(80 * time.Millisecond)
	}
}

func postLiveEntity(ctx context.Context, s *httptest.Server, key string, body io.Reader, length int, encoding string, want int) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.URL+"/v1/responses", body)
	if err != nil {
		return err
	}
	req.ContentLength = int64(length)
	req.Header.Set("X-Api-Key", key)
	if encoding != "" {
		req.Header.Set("Content-Encoding", encoding)
	}
	resp, err := s.Client().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	reply, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK || string(reply) != strconv.Itoa(want) {
		return fmt.Errorf("HTTP %d acknowledged %q, expected %d bytes", resp.StatusCode, reply, want)
	}
	return nil
}

func TestLiveUploadRatesAcrossReplicasAndRoutes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rdb := startAuthRouteRedis(t, context.Background())
	now := time.Now()
	repo := &liveRateUsers{byID: map[int64]*service.User{}}
	keys := &mixedUploadKeyRepo{keys: map[string]*service.APIKey{}}
	for id, role := range map[int64]string{7: service.RoleUser, 8: service.RoleUser, 9: service.RoleAdmin} {
		repo.byID[id] = &service.User{ID: id, Role: role, Status: service.StatusActive, LastActiveAt: &now, RequestUploadMbps: 2, UserUploadMbps: 2}
	}
	for key, id := range map[string]int64{"live-http": 7, "live-sse": 7, "live-ws": 7, "live-other": 8} {
		keys.keys[key] = &service.APIKey{ID: int64(len(keys.keys) + 1), Key: key, UserID: id, User: repo.byID[id], Status: service.StatusActive}
	}
	cfg := &config.Config{RunMode: config.RunModeSimple, JWT: config.JWTConfig{Secret: "live-upload-route-fixture", ExpireHour: 1}}
	users := service.NewUserService(repo, nil, nil, nil)
	jwt := service.NewAuthService(nil, nil, nil, nil, cfg, nil, nil, nil, nil, nil, nil, nil, nil)
	tokens := make(map[int64]string)
	for id := range repo.byID {
		user, err := users.GetByID(t.Context(), id)
		require.NoError(t, err)
		tokens[id], err = jwt.GenerateToken(t.Context(), user)
		require.NoError(t, err)
	}
	const chunkSize = 80_000
	chunk := bytes.Repeat([]byte("x"), chunkSize)
	plain := make([]byte, 300_000)
	// Only this short prefix is incompressible. Double-counting decoded/replayed
	// bytes would inflate the other user's speed by almost an order of magnitude.
	_, _ = rand.New(rand.NewSource(3)).Read(plain[:32_000])
	var encoded bytes.Buffer
	zip := gzip.NewWriter(&encoded)
	_, err := zip.Write(plain)
	require.NoError(t, err)
	require.NoError(t, zip.Close())

	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("throttled=%t", enabled), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			first := newLiveRateGateway(t, rdb.Options().Addr, keys, users, jwt, cfg, enabled)
			second := newLiveRateGateway(t, rdb.Options().Addr, keys, users, jwt, cfg, enabled)
			pending, sender := io.Pipe()
			defer pending.Close()
			defer sender.Close()
			done := make(chan error, 1)
			go func() { done <- postLiveEntity(ctx, first, "live-http", pending, chunkSize+1, "", chunkSize+1) }()
			_, err := sender.Write(chunk)
			require.NoError(t, err)
			results := make(chan error, 3)
			go func() { results <- mixedUploadHTTP(ctx, second, "live-sse", chunk, true) }()
			go func() { results <- mixedUploadWS(ctx, second, "live-ws", chunk) }()
			go func() {
				results <- postLiveEntity(ctx, first, "live-other", bytes.NewReader(encoded.Bytes()), encoded.Len(), "gzip", len(plain))
			}()
			for range 3 {
				require.NoError(t, <-results)
			}
			wantShared := float64(3*chunkSize) * 8 / 3e6
			wantOther := float64(encoded.Len()) * 8 / 3e6
			// The first HTTP request is still incomplete. The dashboard must already
			// include it, along with the second replica's SSE and WS upload.
			waitForLiveRate(t, 2*time.Second, func() bool {
				rates := pollLiveRates(t, ctx, second, liveListPath, tokens[9], 200).ByUser
				return math.Abs(rates[7]-wantShared) < .001 && math.Abs(rates[8]-wantOther) < .000001
			}, "the three-second aggregate before HTTP upload completion")
			self := pollLiveRates(t, ctx, first, liveSelfPath, tokens[7], 200)
			require.NotNil(t, self.Self)
			require.InDelta(t, wantShared, *self.Self, .001)
			other := pollLiveRates(t, ctx, second, liveSelfPath+"?user_id=7", tokens[8], 200)
			require.NotNil(t, other.Self)
			require.InDelta(t, wantOther, *other.Self, .000001)
			ops := pollLiveRates(t, ctx, first, liveOpsPath, tokens[9], 200)
			require.True(t, ops.Enabled)
			require.InDelta(t, *self.Self, ops.ByUser[7], .000001)
			require.InDelta(t, wantOther, ops.ByUser[8], .000001)
			require.NotContains(t, ops.ByUser, int64(9))
			t.Logf("unfinished shared HTTP + SSE + WS: %.5f Mbps; separate gzip user: %.5f Mbps (%d encoded / %d decoded bytes)", *self.Self, *other.Self, encoded.Len(), len(plain))
			_, err = sender.Write([]byte{'.'})
			require.NoError(t, err)
			require.NoError(t, sender.Close())
			require.NoError(t, <-done)
			waitForLiveRate(t, 5*time.Second, func() bool {
				return len(pollLiveRates(t, ctx, second, liveOpsPath, tokens[9], 200).ByUser) == 0
			}, "the idle traffic window to expire")
			idle := pollLiveRates(t, ctx, first, liveListPath, tokens[9], 200)
			require.Equal(t, map[int64]float64{7: 0, 8: 0, 9: 0}, idle.ByUser)
		})
	}

	t.Run("coordinator unavailable", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		server := newLiveRateGateway(t, rdb.Options().Addr, keys, users, jwt, cfg, false)
		require.NoError(t, rdb.Do(ctx, "CLIENT", "PAUSE", 5000, "ALL").Err())
		defer func() { require.NoError(t, rdb.Do(ctx, "CLIENT", "UNPAUSE").Err()) }()
		pollLiveRates(t, ctx, server, liveSelfPath, tokens[7], http.StatusServiceUnavailable)
		// The Redis primary remains paused. Monitoring must never delay an
		// unthrottled data-plane read or serve a false zero to the dashboard.
		dataCtx, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		require.NoError(t, mixedUploadHTTP(dataCtx, server, "live-http", chunk, false))
	})
}
