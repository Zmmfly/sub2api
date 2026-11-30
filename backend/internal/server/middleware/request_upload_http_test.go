package middleware

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	pkghttputil "github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/Wei-Shaw/sub2api/internal/pkg/uploadrate"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

const (
	uploadChatPath   = "/v1/chat/completions"
	uploadGooglePath = "/v1beta/models/secondary:generateContent"
	uploadSSESize    = 1 << 20
)

type uploadHTTPSettings struct {
	service.SettingRepository
	values map[string]string
}

func (s uploadHTTPSettings) GetValue(_ context.Context, key string) (string, error) {
	if v, ok := s.values[key]; ok {
		return v, nil
	}
	return "", service.ErrSettingNotFound
}

func (s uploadHTTPSettings) SetMultiple(_ context.Context, values map[string]string) error {
	for key, value := range values {
		s.values[key] = value
	}
	return nil
}

func newUploadHTTPServer(t *testing.T, client *redis.Client, meter *uploadrate.Meter, settings map[string]string, user service.User, idle time.Duration, h2 bool) *httptest.Server {
	t.Helper()
	cfg := &config.Config{RunMode: config.RunModeSimple}
	settingService := service.NewSettingService(uploadHTTPSettings{values: settings}, cfg)
	group := &service.Group{
		ID: 7, Platform: service.PlatformGemini, Status: service.StatusActive, Hydrated: true,
		ModelAllowlist: service.GroupModelAllowlist{Enabled: true, Models: []string{"secondary"}},
	}
	user.ID, user.Status, user.Balance = 3, service.StatusActive, 50
	repo := fakeAPIKeyRepo{getByKey: func(ctx context.Context, credential string) (*service.APIKey, error) {
		id := int64(1)
		switch credential {
		case "primary-key":
		case "second-key":
			id = 2
		default:
			return nil, service.ErrAPIKeyNotFound
		}
		return &service.APIKey{ID: id, UserID: user.ID, Key: credential, User: &user, Status: service.StatusAPIKeyActive,
			GroupID: &group.ID, Group: group}, nil
	}}
	keys := service.NewAPIKeyService(repo, nil, nil, nil, nil, nil, cfg)
	router := gin.New()
	router.Use(RequestUploadPolicy(settingService, client, meter), TrafficCapture(), RequestBodyLimit(4<<20))
	handler := func(c *gin.Context) {
		body, err := pkghttputil.ReadRequestBodyWithPrealloc(c.Request)
		if err != nil {
			if !RejectRequestBodyReadError(c, "test.upload", err) {
				AbortWithRequestBodyReadFailure(c, "test.upload", err)
			}
			return
		}
		key, _ := GetAPIKeyFromContext(c)
		c.Header("X-Group", strconv.FormatInt(*key.GroupID, 10))
		c.Header("X-Upload-Bytes", strconv.Itoa(len(body)))
		if c.GetHeader("Accept") == "text/event-stream" {
			c.Header("Content-Type", "text/event-stream")
			_, _ = c.Writer.WriteString("data: ")
			c.Writer.Flush()
			_, _ = c.Writer.WriteString(strings.Repeat("x", uploadSSESize) + "\n\n")
			return
		}
		c.Status(http.StatusNoContent)
	}
	router.POST(uploadChatPath, gin.HandlerFunc(NewAPIKeyAuthMiddleware(keys, nil, cfg)), GroupModelAllowlist(), RejectConflictingRequestFields(), handler)
	router.POST("/v1beta/models/*modelAction", APIKeyAuthGoogle(keys, cfg), GroupModelAllowlist(), RejectConflictingRequestFields(), handler)
	server := httptest.NewUnstartedServer(pkghttputil.WithBodyReadTimeout(router, idle))
	server.EnableHTTP2 = h2
	if h2 {
		server.StartTLS()
	} else {
		server.Start()
	}
	t.Cleanup(server.Close)
	return server
}

func uploadRedisClient(t *testing.T, database *miniredis.Miniredis) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: database.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

type uploadHTTPResult struct {
	err          error
	status       int
	proto        int
	header       http.Header
	body         string
	downloadTime time.Duration
}

func postUpload(ctx context.Context, server *httptest.Server, path, credential, data string, sse bool) uploadHTTPResult {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+path, strings.NewReader(data))
	if err != nil {
		return uploadHTTPResult{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	if strings.HasPrefix(path, "/v1beta/") {
		req.Header.Set("x-goog-api-key", credential)
	} else {
		req.Header.Set("x-api-key", credential)
	}
	if sse {
		req.Header.Set("Accept", "text/event-stream")
	}
	resp, err := server.Client().Do(req)
	if err != nil {
		return uploadHTTPResult{err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	start := time.Now()
	body, err := io.ReadAll(resp.Body)
	return uploadHTTPResult{err: err, status: resp.StatusCode, proto: resp.ProtoMajor, header: resp.Header, body: string(body), downloadTime: time.Since(start)}
}

func TestRequestUploadHTTPAggregatesAcrossKeysReplicasAndSSE(t *testing.T) {
	database := miniredis.RunT(t)
	settings := map[string]string{service.SettingKeyRequestThrottleEnabled: "true"}
	// Each request alone fits in <100ms at 16 Mbps. Two independent servers and
	// two credentials must still spend ~1s at the user's shared 2 Mbps.
	user := service.User{RequestUploadMbps: 16, UserUploadMbps: 2}
	a := newUploadHTTPServer(t, uploadRedisClient(t, database), nil, settings, user, 40*time.Millisecond, false)
	b := newUploadHTTPServer(t, uploadRedisClient(t, database), nil, settings, user, 40*time.Millisecond, true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	data := `{"model":"secondary","contents":["` + strings.Repeat("a", 125000) + `"]}`
	results := make(chan uploadHTTPResult, 2)
	start := time.Now()
	go func() { results <- postUpload(ctx, a, uploadChatPath, "primary-key", data, false) }()
	go func() { results <- postUpload(ctx, b, uploadGooglePath, "second-key", data, true) }()
	var sawSSE, sawPlain bool
	for range 2 {
		res := <-results
		require.NoError(t, res.err)
		require.Equal(t, "7", res.header.Get("X-Group"), "admission and preread must complete: %.120s", res.body)
		require.Equal(t, strconv.Itoa(len(data)), res.header.Get("X-Upload-Bytes"))
		if res.proto == 2 {
			require.Equal(t, http.StatusOK, res.status)
			require.Equal(t, "text/event-stream", res.header.Get("Content-Type"))
			require.Len(t, res.body, uploadSSESize+len("data: \n\n"))
			// At 2 Mbps a limited downstream write would take over four seconds.
			require.Less(t, res.downloadTime, 2*time.Second)
			sawSSE = true
		} else {
			require.Equal(t, http.StatusNoContent, res.status)
			sawPlain = true
		}
	}
	require.True(t, sawSSE && sawPlain)
	// Permit one short initial grant and scheduling variance. Independent user
	// buckets or an unmetered preread would complete in <550ms.
	require.GreaterOrEqual(t, time.Since(start), 850*time.Millisecond)
}

func TestRequestUploadHTTPSingleLimitAndDefaultOff(t *testing.T) {
	data := `{"model":"secondary","messages":["` + strings.Repeat("a", 125000) + `"]}`
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	t.Run("single request and progressing upload", func(t *testing.T) {
		client := uploadRedisClient(t, miniredis.RunT(t))
		server := newUploadHTTPServer(t, client, nil, map[string]string{service.SettingKeyRequestThrottleEnabled: "true"},
			service.User{RequestUploadMbps: 1, UserUploadMbps: 32}, 40*time.Millisecond, false)
		start := time.Now()
		res := postUpload(ctx, server, uploadChatPath, "primary-key", data, false)
		require.NoError(t, res.err)
		require.Equal(t, http.StatusNoContent, res.status, res.body)
		require.GreaterOrEqual(t, time.Since(start), 850*time.Millisecond)
	})
	t.Run("unset switch needs no coordinator", func(t *testing.T) {
		server := newUploadHTTPServer(t, nil, nil, nil, service.User{RequestUploadMbps: 1, UserUploadMbps: 1}, time.Second, false)
		res := postUpload(ctx, server, uploadChatPath, "primary-key", data, false)
		require.NoError(t, res.err)
		require.Equal(t, http.StatusNoContent, res.status, res.body)
		require.Equal(t, strconv.Itoa(len(data)), res.header.Get("X-Upload-Bytes"))
	})
}

func TestRequestUploadHTTPStalledBodyStillReturns408(t *testing.T) {
	client := uploadRedisClient(t, miniredis.RunT(t))
	settings := map[string]string{service.SettingKeyRequestThrottleEnabled: "true"}
	t.Run("HTTP1 while validating the group model allowlist", func(t *testing.T) {
		server := newUploadHTTPServer(t, client, nil, settings, service.User{}, 100*time.Millisecond, false)
		conn, err := net.DialTimeout("tcp", server.Listener.Addr().String(), time.Second)
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
		_, err = fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: localhost\r\nx-api-key: primary-key\r\nContent-Length: 1000\r\n\r\n{", uploadChatPath)
		require.NoError(t, err)
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, http.StatusRequestTimeout, resp.StatusCode)
		require.Contains(t, string(body), "Request body upload timed out")
	})
	t.Run("HTTP2 Google error envelope", func(t *testing.T) {
		server := newUploadHTTPServer(t, client, nil, settings, service.User{}, 100*time.Millisecond, true)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		r, w := io.Pipe()
		defer func() { _ = w.Close() }()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+uploadGooglePath, r)
		require.NoError(t, err)
		req.Header.Set("x-goog-api-key", "second-key")
		go func() { _, _ = io.WriteString(w, "{") }()
		resp, err := server.Client().Do(req)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, 2, resp.ProtoMajor)
		require.Equal(t, http.StatusRequestTimeout, resp.StatusCode)
		require.Contains(t, string(body), `"code":408`)
	})
}

// Constrain the kernel buffers and make the payload much larger than either
// buffer: a response delay after eagerly draining the upload would pass the
// elapsed-response tests above but let this sender write at line rate.
func TestRequestUploadHTTPBackpressureReachesClient(t *testing.T) {
	client := uploadRedisClient(t, miniredis.RunT(t))
	cfg := &config.Config{RunMode: config.RunModeSimple}
	settings := service.NewSettingService(uploadHTTPSettings{values: map[string]string{service.SettingKeyRequestThrottleEnabled: "true"}}, cfg)
	user := &service.User{ID: 13, RequestUploadMbps: 8, UserUploadMbps: 8}
	router := gin.New()
	router.Use(RequestUploadPolicy(settings, client, nil), func(c *gin.Context) {
		ApplyUserUploadThrottle(c, user, func(context.Context) (*service.User, error) { return user, nil })
		c.Next()
	})
	router.POST("/upload", func(c *gin.Context) {
		n, err := io.Copy(io.Discard, c.Request.Body)
		if err != nil {
			AbortWithRequestBodyReadFailure(c, "test.upload", err)
			return
		}
		c.Header("X-Upload-Bytes", strconv.FormatInt(n, 10))
		c.Status(http.StatusNoContent)
	})
	server := httptest.NewUnstartedServer(router)
	server.Config.ConnContext = func(ctx context.Context, conn net.Conn) context.Context {
		tcpConn, ok := conn.(*net.TCPConn)
		if !ok {
			t.Errorf("expected a TCP server connection, got %T", conn)
			return ctx
		}
		if err := tcpConn.SetReadBuffer(64 << 10); err != nil {
			t.Errorf("configure test receive buffer: %v", err)
		}
		return ctx
	}
	server.Start()
	defer server.Close()
	conn, err := net.DialTimeout("tcp", server.Listener.Addr().String(), time.Second)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.SetDeadline(time.Now().Add(12*time.Second)))
	tcpConn, ok := conn.(*net.TCPConn)
	require.True(t, ok, "expected a TCP client connection, got %T", conn)
	require.NoError(t, tcpConn.SetWriteBuffer(32<<10))
	const size = 2 << 20
	_, err = fmt.Fprintf(conn, "POST /upload HTTP/1.1\r\nHost: localhost\r\nContent-Length: %d\r\n\r\n", size)
	require.NoError(t, err)
	data := make([]byte, size)
	start := time.Now()
	n, err := conn.Write(data)
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.Equal(t, size, n)
	require.GreaterOrEqual(t, elapsed, 1300*time.Millisecond, "large client write completed before the gateway consumed its paced bytes")
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	require.Equal(t, strconv.Itoa(size), resp.Header.Get("X-Upload-Bytes"))
}

func TestRequestUploadHTTPEnablingDuringAnUpload(t *testing.T) {
	settings := service.NewSettingService(uploadHTTPSettings{values: make(map[string]string)}, &config.Config{})
	user := &service.User{ID: 13, RequestUploadMbps: 1, UserUploadMbps: 8}
	client := uploadRedisClient(t, miniredis.RunT(t))
	started := make(chan struct{})
	proceed := make(chan struct{})
	engine := gin.New()
	engine.Use(RequestUploadPolicy(settings, client, nil))
	engine.POST("/upload", func(c *gin.Context) {
		ApplyUserUploadThrottle(c, user, func(context.Context) (*service.User, error) { return user, nil })
		if _, err := io.ReadFull(c.Request.Body, make([]byte, 1)); err != nil {
			c.AbortWithStatus(http.StatusBadRequest)
			return
		}
		close(started)
		select {
		case <-proceed:
		case <-c.Request.Context().Done():
			return
		}
		total, err := io.Copy(io.Discard, c.Request.Body)
		if err != nil || total != 125_000 {
			c.AbortWithStatus(http.StatusBadRequest)
			return
		}
		c.Status(http.StatusNoContent)
	})
	server := httptest.NewServer(pkghttputil.WithBodyReadTimeout(engine, 50*time.Millisecond))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan uploadHTTPResult, 1)
	go func() { done <- postUpload(ctx, server, "/upload", "key", strings.Repeat("a", 125_001), false) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.NoError(t, settings.UpdateSettings(ctx, &service.SystemSettings{RequestThrottleEnabled: true}))
	now := time.Now()
	close(proceed)
	result := <-done
	require.NoError(t, result.err)
	require.Equal(t, http.StatusNoContent, result.status)
	require.GreaterOrEqual(t, time.Since(now), 900*time.Millisecond)
}
