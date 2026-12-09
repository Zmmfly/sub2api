//go:build unit

package middleware

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/uploadrate"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

const wsThrottleKey = "test-upload-client"

func wsThrottleRedis(t *testing.T) *redis.Client {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// Exercise both downstream handshake paths used by the gateway: Responses wraps
// the Gin writer in its wire meter, whereas Live sideband and Grok use it directly.
func wsThrottleServer(t *testing.T, client *redis.Client, meterResponses bool, idle time.Duration, requestMbps, userMbps int) *httptest.Server {
	t.Helper()
	cfg := &config.Config{RunMode: config.RunModeSimple}
	settings := service.NewSettingService(fakeSettingRepo{values: map[string]string{
		service.SettingKeyRequestThrottleEnabled: "true",
	}}, cfg)
	return wsThrottleConfiguredServer(t, client, nil, settings, meterResponses, idle, func() (int, int) { return requestMbps, userMbps })
}

func wsThrottleConfiguredServer(t *testing.T, client *redis.Client, uploadMeter *uploadrate.Meter, settings *service.SettingService, meterResponses bool, idle time.Duration, rates func() (int, int)) *httptest.Server {
	t.Helper()
	cfg := &config.Config{RunMode: config.RunModeSimple}
	keys := service.NewAPIKeyService(fakeAPIKeyRepo{getByKey: func(_ context.Context, credential string) (*service.APIKey, error) {
		var keyID int64
		switch credential {
		case wsThrottleKey:
			keyID = 219
		case wsThrottleKey + "-second":
			keyID = 220
		default:
			return nil, service.ErrAPIKeyNotFound
		}
		requestMbps, userMbps := rates()
		user := &service.User{ID: 72, Status: service.StatusActive, RequestUploadMbps: requestMbps, UserUploadMbps: userMbps}
		return &service.APIKey{ID: keyID, Key: credential, UserID: user.ID, User: user, Status: service.StatusAPIKeyActive}, nil
	}}, nil, nil, nil, nil, nil, cfg)
	auth := NewAPIKeyAuthMiddleware(keys, nil, cfg)
	var active sync.WaitGroup
	engine := gin.New()
	engine.Use(RequestUploadPolicy(settings, client, uploadMeter), TrafficCapture(), gin.HandlerFunc(auth))
	engine.POST("/stream", func(c *gin.Context) {
		n, err := io.Copy(io.Discard, c.Request.Body)
		if err != nil {
			AbortWithRequestBodyReadFailure(c, "test.upload", err)
			return
		}
		c.Header("Content-Type", "text/event-stream")
		fmt.Fprintf(c.Writer, "data: %d\n\n", n)
		c.Writer.Flush()
	})
	engine.GET("/socket", func(c *gin.Context) {
		active.Add(1)
		defer active.Done()
		ctx := c.Request.Context()
		writer := c.Writer
		var meter *service.OpenAIWSClientTraffic
		if meterResponses {
			meter = service.NewOpenAIWSClientTraffic()
			defer meter.Close()
			ctx = service.WithOpenAIWSClientTraffic(ctx, meter)
			writer = meter.WrapResponseWriter(writer)
		}
		conn, err := websocket.Accept(writer, c.Request, &websocket.AcceptOptions{
			CompressionMode: websocket.CompressionContextTakeover,
		})
		if err != nil {
			return
		}
		defer conn.CloseNow()
		conn.SetReadLimit(4 << 20)
		for {
			var kind websocket.MessageType
			var data []byte
			if meterResponses {
				kind, data, err = meter.ReadClientMessage(ctx, conn, idle, websocket.StatusPolicyViolation, "waiting for client message")
			} else {
				kind, data, err = conn.Read(ctx)
			}
			if err != nil {
				return
			}
			if err = conn.Write(ctx, kind, data); err != nil {
				return
			}
		}
	})
	server := httptest.NewServer(engine)
	t.Cleanup(func() { server.Close(); active.Wait() })
	return server
}

func wsThrottleDial(t *testing.T, server *httptest.Server, compressed bool) *websocket.Conn {
	t.Helper()
	opts := &websocket.DialOptions{HTTPHeader: http.Header{"X-Api-Key": {wsThrottleKey}}}
	if compressed {
		opts.CompressionMode = websocket.CompressionContextTakeover
	}
	conn, resp, err := websocket.Dial(t.Context(), "ws"+strings.TrimPrefix(server.URL, "http")+"/socket", opts)
	require.NoError(t, err)
	if compressed {
		require.Contains(t, resp.Header.Get("Sec-WebSocket-Extensions"), "permessage-deflate")
	}
	conn.SetReadLimit(4 << 20)
	t.Cleanup(func() { _ = conn.CloseNow() })
	return conn
}

func wsThrottleRoundTrip(ctx context.Context, conn *websocket.Conn, message []byte) error {
	if err := conn.Write(ctx, websocket.MessageBinary, message); err != nil {
		return err
	}
	kind, got, err := conn.Read(ctx)
	if err != nil {
		return err
	}
	if kind != websocket.MessageBinary || !bytes.Equal(got, message) {
		return fmt.Errorf("WebSocket echo changed message type or contents")
	}
	return nil
}

func TestRequestUploadWebSocketResponsesPacesFirstAndSubsequentMessages(t *testing.T) {
	// Each message takes about 1 s at 1 Mbps, much longer than the 100 ms
	// first-message/inter-turn timer. The large echo is sent at socket speed.
	server := wsThrottleServer(t, wsThrottleRedis(t), true, 100*time.Millisecond, 1, 12)
	conn := wsThrottleDial(t, server, false)
	msg := bytes.Repeat([]byte("a"), 125_000)
	for turn := 1; turn <= 2; turn++ {
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		start := time.Now()
		err := wsThrottleRoundTrip(ctx, conn, msg)
		cancel()
		require.NoError(t, err, "turn %d", turn)
		require.Greater(t, time.Since(start), 800*time.Millisecond, "unpaced turn %d", turn)
	}
}

func TestRequestUploadWebSocketCompressedWireAndUnthrottledDownstream(t *testing.T) {
	server := wsThrottleServer(t, wsThrottleRedis(t), false, 0, 1, 1)
	conn := wsThrottleDial(t, server, true)
	// At 1 Mbps the decoded payload would need >16 s in each direction.
	// The highly compressible upload is a small fraction of that on the wire.
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	require.NoError(t, wsThrottleRoundTrip(ctx, conn, bytes.Repeat([]byte("abc"), 700_000)))
}

func TestRequestUploadWebSocketDownstreamDoesNotWaitForUploadCredit(t *testing.T) {
	server := wsThrottleServer(t, wsThrottleRedis(t), false, 0, 1, 1)
	conn := wsThrottleDial(t, server, false)
	payload := bytes.Repeat([]byte("w"), 250_000)
	// An incoming 250 kB message needs ~2 s. Measure the echo separately:
	// a symmetric 1 Mbps cap on its uncompressed bytes would add another 2 s.
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Second)
	defer cancel()
	require.NoError(t, conn.Write(ctx, websocket.MessageBinary, payload))
	kind, reader, err := conn.Reader(ctx)
	require.NoError(t, err)
	require.Equal(t, websocket.MessageBinary, kind)
	start := time.Now()
	got, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, payload, got)
	require.Less(t, time.Since(start), time.Second, "downstream echo should stream at socket speed")
}

func TestRequestUploadWebSocketAndSSEShareBandwidthAcrossKeys(t *testing.T) {
	client := wsThrottleRedis(t)
	server := wsThrottleServer(t, client, true, 150*time.Millisecond, 12, 1)
	conn := wsThrottleDial(t, server, false)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	payload := bytes.Repeat([]byte("s"), 100_000)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/stream", bytes.NewReader(payload))
	require.NoError(t, err)
	httpReq.Header.Set("X-Api-Key", wsThrottleKey+"-second")
	result := make(chan error, 1)
	start := time.Now()
	go func() { result <- wsThrottleRoundTrip(ctx, conn, payload) }()
	resp, err := server.Client().Do(httpReq)
	require.NoError(t, err)
	defer resp.Body.Close()
	got, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))
	require.Equal(t, "data: 100000\n\n", string(got))
	require.NoError(t, <-result)
	require.Greater(t, time.Since(start), 1350*time.Millisecond, "SSE upload and WS input must share the owner budget across keys")
}

func TestRequestUploadWebSocketPlainAndResponsesShareUserBandwidth(t *testing.T) {
	client := wsThrottleRedis(t)
	responses := wsThrottleDial(t, wsThrottleServer(t, client, true, 100*time.Millisecond, 12, 1), false)
	sideband := wsThrottleDial(t, wsThrottleServer(t, client, false, 0, 12, 1), false)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	payload := bytes.Repeat([]byte("s"), 100_000)
	start := time.Now()
	result := make(chan error, 2)
	for _, conn := range []*websocket.Conn{responses, sideband} {
		go func() { result <- wsThrottleRoundTrip(ctx, conn, payload) }()
	}
	require.NoError(t, <-result)
	require.NoError(t, <-result)
	require.Greater(t, time.Since(start), 1350*time.Millisecond, "200 kB across two 1 Mbps user-limited sockets should take about 1.6 s")
}

func TestRequestUploadWebSocketIdleStillCloses(t *testing.T) {
	server := wsThrottleServer(t, wsThrottleRedis(t), true, 120*time.Millisecond, 1, 1)
	conn := wsThrottleDial(t, server, false)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	_, _, err := conn.Read(ctx)
	require.Equal(t, websocket.StatusPolicyViolation, websocket.CloseStatus(err))
}

func TestRequestUploadWebSocketTracksLiveSettingsAndUserEdits(t *testing.T) {
	// This is the same persisted settings write that the admin handler uses.
	// The API key repository supplies the current user's rates on refresh.
	settings := service.NewSettingService(uploadHTTPSettings{values: make(map[string]string)}, &config.Config{})
	var requestMbps atomic.Int64
	requestMbps.Store(1)
	server := wsThrottleConfiguredServer(t, wsThrottleRedis(t), nil, settings, false, 0, func() (int, int) {
		return int(requestMbps.Load()), 12
	})
	conn := wsThrottleDial(t, server, false)
	payload := bytes.Repeat([]byte("b"), 250_000)
	roundTrip := func() time.Duration {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		start := time.Now()
		require.NoError(t, wsThrottleRoundTrip(ctx, conn, payload))
		return time.Since(start)
	}
	require.Less(t, roundTrip(), 950*time.Millisecond, "default off")
	require.NoError(t, settings.UpdateSettings(t.Context(), &service.SystemSettings{RequestThrottleEnabled: true}))
	require.Greater(t, roundTrip(), 1700*time.Millisecond, "enabling throttles the open socket")
	requestMbps.Store(4)
	time.Sleep(5200 * time.Millisecond) // allow the open connection's user snapshot to refresh
	updated := roundTrip()
	require.Greater(t, updated, 380*time.Millisecond, "edited 4 Mbps limit still paces the upload")
	require.Less(t, updated, 1400*time.Millisecond, "open socket picked up the faster rate")
	require.NoError(t, settings.UpdateSettings(t.Context(), &service.SystemSettings{RequestThrottleEnabled: false}))
	require.Less(t, roundTrip(), 380*time.Millisecond, "disabling removes the cap from the open socket")
}

func TestRequestUploadWebSocketDisabledKeepsFirstMessageDeadline(t *testing.T) {
	const idle = 300 * time.Millisecond
	settings := service.NewSettingService(fakeSettingRepo{}, &config.Config{})
	server := wsThrottleConfiguredServer(t, nil, nil, settings, true, idle, func() (int, int) { return 1, 1 })

	t.Run("pure_idle_still_hits_first_message_deadline", func(t *testing.T) {
		_, reader := wsThrottleRawDial(t, server, "websocket", nil)
		start := time.Now()
		wsThrottleReadTimeoutClose(t, reader)
		elapsed := time.Since(start)
		require.Greater(t, elapsed, idle-100*time.Millisecond)
		require.Less(t, elapsed, idle+400*time.Millisecond)
	})

	t.Run("active_partial_frame_upload_extends_idle_deadline", func(t *testing.T) {
		conn, reader := wsThrottleRawDial(t, server, "websocket", nil)
		// Send a 10-byte masked text frame over ~450ms (> 300ms idle) to verify
		// active unthrottled uploads reset the idle timer and complete cleanly.
		mask := [4]byte{1, 2, 3, 4}
		payload := []byte("0123456789")
		_, err := conn.Write([]byte{0x81, 0x80 | byte(len(payload)), mask[0], mask[1], mask[2], mask[3]})
		require.NoError(t, err)
		for i, b := range payload {
			if i > 0 {
				time.Sleep(45 * time.Millisecond)
			}
			_, err = conn.Write([]byte{b ^ mask[i%4]})
			require.NoError(t, err)
		}
		var hdr [2]byte
		_, err = io.ReadFull(reader, hdr[:])
		require.NoError(t, err)
		require.Equal(t, byte(0x81), hdr[0])
		got := make([]byte, int(hdr[1]))
		_, err = io.ReadFull(reader, got)
		require.NoError(t, err)
		require.Equal(t, payload, got)
	})
}

func TestRequestUploadWebSocketKeepaliveDoesNotReplaceClientMessage(t *testing.T) {
	server := wsThrottleServer(t, wsThrottleRedis(t), true, 200*time.Millisecond, 1, 1)
	conn := wsThrottleDial(t, server, false)
	ctx, cancel := context.WithTimeout(t.Context(), 1200*time.Millisecond)
	defer cancel()
	stopPing := make(chan struct{})
	go func() {
		defer close(stopPing)
		ticker := time.NewTicker(40 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := conn.Ping(ctx); err != nil {
					return
				}
			}
		}
	}()
	_, _, err := conn.Read(ctx)
	cancel()
	<-stopPing
	require.Equal(t, websocket.StatusPolicyViolation, websocket.CloseStatus(err))
}

func TestRequestUploadWebSocketGlobalQueueExceedsMessageIdle(t *testing.T) {
	client := wsThrottleRedis(t)
	server := wsThrottleServer(t, client, true, 180*time.Millisecond, 1, 1)
	require.NoError(t, client.Set(t.Context(), "upload:clock:72", strconv.FormatInt(time.Now().Add(time.Second).UnixMicro(), 10), 2*time.Second).Err())
	conn := wsThrottleDial(t, server, false)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	start := time.Now()
	require.NoError(t, wsThrottleRoundTrip(ctx, conn, []byte("queued client message")))
	require.Greater(t, time.Since(start), 650*time.Millisecond)
}

// Retain the raw TCP connection for tests that send a partial or a pipelined
// WebSocket frame. Standard WebSocket writers always send complete frames.
func wsThrottleRawDial(t *testing.T, server *httptest.Server, upgrade string, prefix []byte) (net.Conn, *bufio.Reader) {
	t.Helper()
	addr := server.Listener.Addr().String()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	header := fmt.Sprintf("GET /socket HTTP/1.1\r\nHost: %s\r\nConnection: Upgrade\r\nUpgrade: %s\r\nSec-WebSocket-Key: MDEyMzQ1Njc4OWFiY2RlZg==\r\nSec-WebSocket-Version: 13\r\nX-Api-Key: %s\r\n\r\n", addr, upgrade, wsThrottleKey)
	_, err = conn.Write(append([]byte(header), prefix...))
	require.NoError(t, err)
	reader := bufio.NewReader(conn)
	response, err := http.ReadResponse(reader, &http.Request{Method: http.MethodGet})
	require.NoError(t, err)
	require.Equal(t, http.StatusSwitchingProtocols, response.StatusCode)
	return conn, reader
}

func wsThrottleReadTimeoutClose(t *testing.T, reader *bufio.Reader) {
	t.Helper()
	var header [2]byte
	_, err := io.ReadFull(reader, header[:])
	require.NoError(t, err)
	require.Equal(t, byte(0x88), header[0])
	framePayload := make([]byte, int(header[1]))
	_, err = io.ReadFull(reader, framePayload)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(framePayload), 2)
	require.Equal(t, websocket.StatusPolicyViolation, websocket.StatusCode(binary.BigEndian.Uint16(framePayload[:2])))
}

func TestRequestUploadWebSocketPartialFrameUsesLastPayloadDeadline(t *testing.T) {
	const idle = 750 * time.Millisecond
	server := wsThrottleServer(t, wsThrottleRedis(t), true, idle, 1, 1)
	conn, reader := wsThrottleRawDial(t, server, "websocket", nil)
	// Introduce a gap, then send just one byte of a declared 100-byte frame.
	// Starting a new idle window only when the old timer fires would close
	// after ~1.35 s here, instead of 750 ms after the payload stopped.
	time.Sleep(150 * time.Millisecond)
	start := time.Now()
	_, err := conn.Write([]byte{0x81, 0x80 | 100, 1, 2, 3, 4, 'x' ^ 1})
	require.NoError(t, err)
	wsThrottleReadTimeoutClose(t, reader)
	elapsed := time.Since(start)
	require.Greater(t, elapsed, idle-80*time.Millisecond)
	require.Less(t, elapsed, idle+350*time.Millisecond)
}

func TestRequestUploadWebSocketPipelinedPrefixUsesSameAdmission(t *testing.T) {
	client := wsThrottleRedis(t)
	server := wsThrottleServer(t, client, false, 0, 1, 1)
	// Another upload holds the user's next slot. Queue a complete small frame
	// with the HTTP headers, so it fits entirely in net/http's hijacked reader.
	// Even a pre-buffered payload must wait behind the existing reservation.
	ctx := t.Context()
	require.NoError(t, client.Set(ctx, "upload:clock:72", strconv.FormatInt(time.Now().Add(800*time.Millisecond).UnixMicro(), 10), time.Second).Err())
	// Live accepts WebSocket among multiple Upgrade protocol tokens.
	frame := []byte{0x81, 0x81, 1, 2, 3, 4, 'x' ^ 1}
	start := time.Now()
	_, reader := wsThrottleRawDial(t, server, "h2c, websocket", frame)
	echo := make([]byte, 3)
	_, err := io.ReadFull(reader, echo)
	require.NoError(t, err)
	require.Equal(t, []byte{0x81, 1, 'x'}, echo)
	require.Greater(t, time.Since(start), 550*time.Millisecond)
}
