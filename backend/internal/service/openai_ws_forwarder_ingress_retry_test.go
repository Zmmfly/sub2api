package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

type openAIWSSlowPongCaptureConn struct {
	*openAIWSCaptureConn
	delay time.Duration
	pings atomic.Int32
}

func (c *openAIWSSlowPongCaptureConn) Ping(ctx context.Context) error {
	c.pings.Add(1)
	timer := time.NewTimer(c.delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// 轮次间隔后的预检 ping 经代理可能 2 秒多才回 pong：慢 pong 不应被判为连接失效而换连。
func TestOpenAIGatewayService_ProxyResponsesWebSocketFromClient_PreflightPingToleratesSlowPong(t *testing.T) {
	gin.SetMode(gin.TestMode)
	prevPreflightPingIdle := openAIWSIngressPreflightPingIdle
	openAIWSIngressPreflightPingIdle = 0
	defer func() {
		openAIWSIngressPreflightPingIdle = prevPreflightPingIdle
	}()

	cfg := &config.Config{}
	cfg.Security.URLAllowlist.Enabled = false
	cfg.Security.URLAllowlist.AllowInsecureHTTP = true
	cfg.Gateway.OpenAIWS.Enabled = true
	cfg.Gateway.OpenAIWS.OAuthEnabled = true
	cfg.Gateway.OpenAIWS.APIKeyEnabled = true
	cfg.Gateway.OpenAIWS.ResponsesWebsocketsV2 = true
	cfg.Gateway.OpenAIWS.MaxConnsPerAccount = 2
	cfg.Gateway.OpenAIWS.MinIdlePerAccount = 0
	cfg.Gateway.OpenAIWS.MaxIdlePerAccount = 2
	cfg.Gateway.OpenAIWS.QueueLimitPerConn = 8
	cfg.Gateway.OpenAIWS.DialTimeoutSeconds = 3
	cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 5
	cfg.Gateway.OpenAIWS.WriteTimeoutSeconds = 3

	slowConn := &openAIWSSlowPongCaptureConn{
		openAIWSCaptureConn: &openAIWSCaptureConn{
			events: [][]byte{
				[]byte(`{"type":"response.completed","response":{"id":"resp_slow_pong_1","model":"gpt-5.1","usage":{"input_tokens":1,"output_tokens":1}}}`),
				[]byte(`{"type":"response.completed","response":{"id":"resp_slow_pong_2","model":"gpt-5.1","usage":{"input_tokens":1,"output_tokens":1}}}`),
			},
		},
		delay: 2500 * time.Millisecond,
	}
	fallback := &openAIWSCaptureConn{
		events: [][]byte{
			[]byte(`{"type":"response.completed","response":{"id":"resp_slow_pong_fallback","model":"gpt-5.1","usage":{"input_tokens":1,"output_tokens":1}}}`),
		},
	}
	dialer := &openAIWSQueueDialer{conns: []openAIWSClientConn{slowConn, fallback}}
	pool := newOpenAIWSConnPool(cfg)
	pool.setClientDialerForTest(dialer)

	svc := &OpenAIGatewayService{
		cfg:              cfg,
		httpUpstream:     &httpUpstreamRecorder{},
		cache:            &stubGatewayCache{},
		openaiWSResolver: NewOpenAIWSProtocolResolver(cfg),
		toolCorrector:    NewCodexToolCorrector(),
		openaiWSPool:     pool,
	}
	account := &Account{
		ID:          444,
		Name:        "openai-ingress-preflight-slow-pong",
		Platform:    PlatformOpenAI,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		Concurrency: 1,
		Credentials: map[string]any{"api_key": "sk-test"},
		Extra:       map[string]any{"responses_websockets_v2_enabled": true},
	}

	serverErrCh := make(chan error, 1)
	wsServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, &coderws.AcceptOptions{CompressionMode: coderws.CompressionContextTakeover})
		if err != nil {
			serverErrCh <- err
			return
		}
		defer func() { _ = conn.CloseNow() }()
		rec := httptest.NewRecorder()
		ginCtx, _ := gin.CreateTestContext(rec)
		req := r.Clone(r.Context())
		req.Header = req.Header.Clone()
		req.Header.Set("User-Agent", "unit-test-agent/1.0")
		ginCtx.Request = req
		readCtx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		msgType, firstMessage, readErr := conn.Read(readCtx)
		cancel()
		if readErr != nil {
			serverErrCh <- readErr
			return
		}
		if msgType != coderws.MessageText && msgType != coderws.MessageBinary {
			serverErrCh <- errors.New("unsupported websocket client message type")
			return
		}
		serverErrCh <- svc.ProxyResponsesWebSocketFromClient(r.Context(), ginCtx, conn, account, "sk-test", firstMessage, nil)
	}))
	defer wsServer.Close()

	dialCtx, cancelDial := context.WithTimeout(context.Background(), 3*time.Second)
	clientConn, _, err := coderws.Dial(dialCtx, "ws"+strings.TrimPrefix(wsServer.URL, "http"), nil)
	cancelDial()
	require.NoError(t, err)
	defer func() { _ = clientConn.CloseNow() }()

	writeMessage := func(payload string) {
		writeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		require.NoError(t, clientConn.Write(writeCtx, coderws.MessageText, []byte(payload)))
	}
	readMessage := func() []byte {
		readCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		msgType, message, readErr := clientConn.Read(readCtx)
		require.NoError(t, readErr)
		require.Equal(t, coderws.MessageText, msgType)
		return message
	}

	writeMessage(`{"type":"response.create","model":"gpt-5.1","stream":false,"input":[{"type":"input_text","text":"hello"}]}`)
	require.Equal(t, "resp_slow_pong_1", gjson.GetBytes(readMessage(), "response.id").String())
	writeMessage(`{"type":"response.create","model":"gpt-5.1","stream":false,"input":[{"type":"input_text","text":"world"}]}`)
	require.Equal(t, "resp_slow_pong_2", gjson.GetBytes(readMessage(), "response.id").String(), "慢 pong 的健康会话连接应继续使用")

	require.NoError(t, clientConn.Close(coderws.StatusNormalClosure, "done"))
	select {
	case serverErr := <-serverErrCh:
		require.NoError(t, serverErr)
	case <-time.After(5 * time.Second):
		t.Fatal("等待 ingress websocket 结束超时")
	}
	require.GreaterOrEqual(t, slowConn.pings.Load(), int32(1), "第二轮前应执行预检 ping")
	require.Equal(t, 1, dialer.DialCount(), "预检 ping 慢于 2 秒不应换连")
}

// 场景：池内两条空闲连接同批陈旧（首读即失败）。首轮拿到其一失败后重试，
// 重试必须新建连接，而不是再从池里拿另一条同样陈旧的连接。
func TestOpenAIGatewayService_ProxyResponsesWebSocketFromClient_TurnRetryForcesFreshConn(t *testing.T) {
	gin.SetMode(gin.TestMode)

	cfg := &config.Config{}
	cfg.Security.URLAllowlist.Enabled = false
	cfg.Security.URLAllowlist.AllowInsecureHTTP = true
	cfg.Gateway.OpenAIWS.Enabled = true
	cfg.Gateway.OpenAIWS.OAuthEnabled = true
	cfg.Gateway.OpenAIWS.APIKeyEnabled = true
	cfg.Gateway.OpenAIWS.ResponsesWebsocketsV2 = true
	cfg.Gateway.OpenAIWS.MaxConnsPerAccount = 2
	cfg.Gateway.OpenAIWS.MinIdlePerAccount = 0
	cfg.Gateway.OpenAIWS.MaxIdlePerAccount = 2
	cfg.Gateway.OpenAIWS.QueueLimitPerConn = 8
	cfg.Gateway.OpenAIWS.DialTimeoutSeconds = 3
	cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 3
	cfg.Gateway.OpenAIWS.WriteTimeoutSeconds = 3

	// 首会话用完 events 后归还池内，再次借出时首读即 EOF，等价于上游已判死的空闲连接。
	staleA := &openAIWSCaptureConn{
		events: [][]byte{
			[]byte(`{"type":"response.completed","response":{"id":"resp_retry_first","model":"gpt-5.1","usage":{"input_tokens":1,"output_tokens":1}}}`),
		},
	}
	staleB := &openAIWSCaptureConn{}
	fresh := &openAIWSCaptureConn{
		events: [][]byte{
			[]byte(`{"type":"response.completed","response":{"id":"resp_retry_fresh","model":"gpt-5.1","usage":{"input_tokens":1,"output_tokens":1}}}`),
		},
	}
	dialer := &openAIWSQueueDialer{
		conns: []openAIWSClientConn{staleA, fresh},
	}
	pool := newOpenAIWSConnPool(cfg)
	pool.setClientDialerForTest(dialer)

	svc := &OpenAIGatewayService{
		cfg:              cfg,
		httpUpstream:     &httpUpstreamRecorder{},
		cache:            &stubGatewayCache{},
		openaiWSResolver: NewOpenAIWSProtocolResolver(cfg),
		toolCorrector:    NewCodexToolCorrector(),
		openaiWSPool:     pool,
	}

	account := &Account{
		ID:          443,
		Name:        "openai-ingress-turn-retry-fresh",
		Platform:    PlatformOpenAI,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		Concurrency: 1,
		Credentials: map[string]any{
			"api_key": "sk-test",
		},
		Extra: map[string]any{
			"responses_websockets_v2_enabled": true,
		},
	}

	serverErrCh := make(chan error, 2)
	wsServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, &coderws.AcceptOptions{
			CompressionMode: coderws.CompressionContextTakeover,
		})
		if err != nil {
			serverErrCh <- err
			return
		}
		defer func() {
			_ = conn.CloseNow()
		}()

		rec := httptest.NewRecorder()
		ginCtx, _ := gin.CreateTestContext(rec)
		req := r.Clone(r.Context())
		req.Header = req.Header.Clone()
		req.Header.Set("User-Agent", "unit-test-agent/1.0")
		ginCtx.Request = req

		readCtx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		msgType, firstMessage, readErr := conn.Read(readCtx)
		cancel()
		if readErr != nil {
			serverErrCh <- readErr
			return
		}
		if msgType != coderws.MessageText && msgType != coderws.MessageBinary {
			serverErrCh <- errors.New("unsupported websocket client message type")
			return
		}

		serverErrCh <- svc.ProxyResponsesWebSocketFromClient(r.Context(), ginCtx, conn, account, "sk-test", firstMessage, nil)
	}))
	defer wsServer.Close()

	runSingleTurnSession := func(expectedResponseID string) {
		dialCtx, cancelDial := context.WithTimeout(context.Background(), 3*time.Second)
		clientConn, _, err := coderws.Dial(dialCtx, "ws"+strings.TrimPrefix(wsServer.URL, "http"), nil)
		cancelDial()
		require.NoError(t, err)
		defer func() {
			_ = clientConn.CloseNow()
		}()

		writeCtx, cancelWrite := context.WithTimeout(context.Background(), 3*time.Second)
		err = clientConn.Write(writeCtx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.1","stream":false}`))
		cancelWrite()
		require.NoError(t, err)

		readCtx, cancelRead := context.WithTimeout(context.Background(), 3*time.Second)
		msgType, event, readErr := clientConn.Read(readCtx)
		cancelRead()
		require.NoError(t, readErr)
		require.Equal(t, coderws.MessageText, msgType)
		require.Equal(t, expectedResponseID, gjson.GetBytes(event, "response.id").String())

		require.NoError(t, clientConn.Close(coderws.StatusNormalClosure, "done"))

		select {
		case serverErr := <-serverErrCh:
			require.NoError(t, serverErr)
		case <-time.After(5 * time.Second):
			t.Fatal("等待 ingress websocket 结束超时")
		}
	}

	runSingleTurnSession("resp_retry_first")
	require.Equal(t, 1, dialer.DialCount())

	// 用首会话的真实 acquire 参数构造第二条空闲连接，保证握手兼容键与后续请求一致。
	ap := pool.getOrCreateAccountPool(account.ID)
	ap.mu.Lock()
	lastAcquire := ap.lastAcquire
	ap.mu.Unlock()
	require.NotNil(t, lastAcquire)
	staleConnB := newOpenAIWSConn(pool.nextConnID(account.ID), account.ID, staleB, nil)
	staleConnB.handshakeCompatibility = normalizeOpenAIWSHandshakeCompatibility(lastAcquire.Account, lastAcquire.Headers)
	staleConnB.routingAffinity = normalizeOpenAIWSRoutingAffinity(lastAcquire.Headers)
	ap.mu.Lock()
	ap.conns[staleConnB.id] = staleConnB
	idleConns := len(ap.conns)
	ap.mu.Unlock()
	require.Equal(t, 2, idleConns, "第二会话开始前池内应有两条空闲连接")

	runSingleTurnSession("resp_retry_fresh")

	require.Equal(t, 2, dialer.DialCount(), "首读失败后的重试应新建连接")
	fresh.mu.Lock()
	freshWrites := len(fresh.writes)
	fresh.mu.Unlock()
	require.Equal(t, 1, freshWrites)
}

type openAIWSNormalCloseConn struct {
	mu           sync.Mutex
	events       [][]byte
	readCalls    int
	writes       [][]byte
	writeErrFrom int
	writeErr     error
	pingErr      error
}

func (c *openAIWSNormalCloseConn) WriteJSON(_ context.Context, v any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	raw, _ := json.Marshal(v)
	c.writes = append(c.writes, raw)
	if c.writeErrFrom > 0 && len(c.writes) >= c.writeErrFrom {
		if c.writeErr != nil {
			return c.writeErr
		}
		return errOpenAIWSConnClosed
	}
	return nil
}

func (c *openAIWSNormalCloseConn) ReadMessage(_ context.Context) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.readCalls++
	if len(c.events) == 0 {
		return nil, coderws.CloseError{Code: coderws.StatusNormalClosure, Reason: ""}
	}
	ev := c.events[0]
	c.events = c.events[1:]
	return ev, nil
}

func (c *openAIWSNormalCloseConn) Ping(_ context.Context) error {
	return c.pingErr
}

func (c *openAIWSNormalCloseConn) Close() error {
	return nil
}

func (c *openAIWSNormalCloseConn) WritePayloads() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([][]byte, len(c.writes))
	copy(out, c.writes)
	return out
}

func TestIsOpenAIWSUpstreamError(t *testing.T) {
	normalClose := coderws.CloseError{Code: coderws.StatusNormalClosure, Reason: ""}
	for _, stage := range []string{
		"acquire_upstream",
		"write_upstream",
		"read_upstream",
		"read_upstream_after_event",
		"upstream_message",
		openAIWSIngressStagePreviousResponseNotFound,
	} {
		t.Run("upstream_"+stage, func(t *testing.T) {
			err := wrapOpenAIWSIngressTurnError(stage, fmt.Errorf("upstream %s: %w", stage, normalClose), false)
			require.True(t, IsOpenAIWSUpstreamError(err))
			require.Equal(t, coderws.StatusNormalClosure, coderws.CloseStatus(err))
		})
	}
	require.True(t, IsOpenAIWSUpstreamError(&openAIWSDialError{StatusCode: 502, Err: normalClose}))

	require.False(t, IsOpenAIWSUpstreamError(nil))
	require.False(t, IsOpenAIWSUpstreamError(normalClose))
	require.False(t, IsOpenAIWSUpstreamError(NewOpenAIWSClientCloseError(coderws.StatusNormalClosure, "idle timeout", context.DeadlineExceeded)))
	require.False(t, IsOpenAIWSUpstreamError(wrapOpenAIWSIngressTurnError("read_client", normalClose, false)))
	require.False(t, IsOpenAIWSUpstreamError(wrapOpenAIWSIngressTurnError("write_client", normalClose, false)))
	require.False(t, IsOpenAIWSUpstreamError(wrapOpenAIWSIngressTurnError("idle_timeout", context.DeadlineExceeded, false)))
	require.False(t, IsOpenAIWSUpstreamError(&OpenAIWSAccountBusyError{AccountID: 7}))
}

func startIngressRetryTestServer(
	t *testing.T,
	svc *OpenAIGatewayService,
	account *Account,
	token string,
	hooks *OpenAIWSIngressHooks,
) (*httptest.Server, chan error) {
	t.Helper()
	serverErrCh := make(chan error, 4)
	wsServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, &coderws.AcceptOptions{CompressionMode: coderws.CompressionContextTakeover})
		if err != nil {
			serverErrCh <- err
			return
		}
		defer func() { _ = conn.CloseNow() }()
		rec := httptest.NewRecorder()
		ginCtx, _ := gin.CreateTestContext(rec)
		req := r.Clone(r.Context())
		req.Header = req.Header.Clone()
		req.Header.Set("User-Agent", "unit-test-agent/1.0")
		ginCtx.Request = req
		readCtx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		msgType, firstMessage, readErr := conn.Read(readCtx)
		cancel()
		if readErr != nil {
			serverErrCh <- readErr
			return
		}
		if msgType != coderws.MessageText && msgType != coderws.MessageBinary {
			serverErrCh <- errors.New("unsupported websocket client message type")
			return
		}
		serverErrCh <- svc.ProxyResponsesWebSocketFromClient(r.Context(), ginCtx, conn, account, token, firstMessage, hooks)
	}))
	t.Cleanup(wsServer.Close)
	return wsServer, serverErrCh
}

func TestOpenAIGatewayService_ProxyResponsesWebSocketFromClient_StrictAffinityWriteFailRecoversWithFullInput(t *testing.T) {
	gin.SetMode(gin.TestMode)
	prevPreflightPingIdle := openAIWSIngressPreflightPingIdle
	openAIWSIngressPreflightPingIdle = time.Hour // ensure preflight ping is skipped so write_upstream hits the dead socket
	defer func() { openAIWSIngressPreflightPingIdle = prevPreflightPingIdle }()

	cfg := &config.Config{}
	cfg.Security.URLAllowlist.Enabled = false
	cfg.Security.URLAllowlist.AllowInsecureHTTP = true
	cfg.Gateway.OpenAIWS.Enabled = true
	cfg.Gateway.OpenAIWS.OAuthEnabled = true
	cfg.Gateway.OpenAIWS.APIKeyEnabled = true
	cfg.Gateway.OpenAIWS.ResponsesWebsocketsV2 = true
	cfg.Gateway.OpenAIWS.MaxConnsPerAccount = 2
	cfg.Gateway.OpenAIWS.MinIdlePerAccount = 0
	cfg.Gateway.OpenAIWS.MaxIdlePerAccount = 2
	cfg.Gateway.OpenAIWS.QueueLimitPerConn = 8
	cfg.Gateway.OpenAIWS.DialTimeoutSeconds = 3
	cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 3
	cfg.Gateway.OpenAIWS.WriteTimeoutSeconds = 3

	firstConn := &openAIWSNormalCloseConn{
		events: [][]byte{
			[]byte(`{"type":"response.completed","response":{"id":"resp_strict_write_1","model":"gpt-5.1","usage":{"input_tokens":1,"output_tokens":1}}}`),
		},
		writeErrFrom: 2,
		writeErr:     errOpenAIWSConnClosed,
	}
	secondConn := &openAIWSNormalCloseConn{
		events: [][]byte{
			[]byte(`{"type":"response.completed","response":{"id":"resp_strict_write_2","model":"gpt-5.1","usage":{"input_tokens":2,"output_tokens":1}}}`),
			[]byte(`{"type":"response.completed","response":{"id":"resp_strict_write_3","model":"gpt-5.1","usage":{"input_tokens":3,"output_tokens":1}}}`),
		},
	}
	dialer := &openAIWSQueueDialer{conns: []openAIWSClientConn{firstConn, secondConn}}
	pool := newOpenAIWSConnPool(cfg)
	pool.setClientDialerForTest(dialer)
	defer pool.Close()

	svc := &OpenAIGatewayService{
		cfg:              cfg,
		httpUpstream:     &httpUpstreamRecorder{},
		cache:            &stubGatewayCache{},
		openaiWSResolver: NewOpenAIWSProtocolResolver(cfg),
		toolCorrector:    NewCodexToolCorrector(),
		openaiWSPool:     pool,
	}
	account := &Account{
		ID:          445,
		Name:        "openai-ingress-strict-write-recovery",
		Platform:    PlatformOpenAI,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		Concurrency: 1,
		Credentials: map[string]any{"api_key": "sk-test"},
		Extra:       map[string]any{"responses_websockets_v2_enabled": true},
	}

	var beforeTurns atomic.Int32
	hooks := &OpenAIWSIngressHooks{
		BeforeTurn: func(_ int) error {
			beforeTurns.Add(1)
			return nil
		},
	}
	wsServer, serverErrCh := startIngressRetryTestServer(t, svc, account, "sk-test", hooks)
	dialCtx, cancelDial := context.WithTimeout(context.Background(), 3*time.Second)
	clientConn, _, err := coderws.Dial(dialCtx, "ws"+strings.TrimPrefix(wsServer.URL, "http"), nil)
	cancelDial()
	require.NoError(t, err)
	defer func() { _ = clientConn.CloseNow() }()

	writeMsg := func(payload string) {
		wCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		require.NoError(t, clientConn.Write(wCtx, coderws.MessageText, []byte(payload)))
	}
	readMsg := func() []byte {
		rCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, msg, rErr := clientConn.Read(rCtx)
		require.NoError(t, rErr)
		return msg
	}

	writeMsg(`{"type":"response.create","model":"gpt-5.1","stream":false,"store":false,"input":[{"type":"input_text","text":"hello"}]}`)
	require.Equal(t, "resp_strict_write_1", gjson.GetBytes(readMsg(), "response.id").String())

	// Turn 2 hits dead conn on write_upstream -> recovers on fresh conn with full input
	writeMsg(`{"type":"response.create","model":"gpt-5.1","stream":false,"store":false,"previous_response_id":"resp_strict_write_1","input":[{"type":"input_text","text":"world"}]}`)
	require.Equal(t, "resp_strict_write_2", gjson.GetBytes(readMsg(), "response.id").String())

	// Turn 3 continues on the recovered connection
	writeMsg(`{"type":"response.create","model":"gpt-5.1","stream":false,"store":false,"previous_response_id":"resp_strict_write_2","input":[{"type":"input_text","text":"again"}]}`)
	require.Equal(t, "resp_strict_write_3", gjson.GetBytes(readMsg(), "response.id").String())

	require.NoError(t, clientConn.Close(coderws.StatusNormalClosure, "done"))
	select {
	case serverErr := <-serverErrCh:
		require.NoError(t, serverErr)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for ingress completion")
	}

	require.Equal(t, 2, dialer.DialCount(), "dead strict_affinity conn should recover on a fresh upstream conn")
	require.Equal(t, int32(3), beforeTurns.Load(), "retry must not re-run BeforeTurn")
	secondWrites := secondConn.WritePayloads()
	require.Len(t, secondWrites, 2)
	require.False(t, gjson.GetBytes(secondWrites[0], "previous_response_id").Exists(), "recovered turn 2 must strip previous_response_id")
	require.Equal(t, 2, len(gjson.GetBytes(secondWrites[0], "input").Array()))
	require.Equal(t, "hello", gjson.GetBytes(secondWrites[0], "input.0.text").String())
	require.Equal(t, "world", gjson.GetBytes(secondWrites[0], "input.1.text").String())
	require.Equal(t, "resp_strict_write_2", gjson.GetBytes(secondWrites[1], "previous_response_id").String())
}

func TestOpenAIGatewayService_ProxyResponsesWebSocketFromClient_StrictAffinityReadZeroFrameRecoversFunctionCallOutputWithContext(t *testing.T) {
	gin.SetMode(gin.TestMode)
	prevPreflightPingIdle := openAIWSIngressPreflightPingIdle
	openAIWSIngressPreflightPingIdle = time.Hour
	defer func() { openAIWSIngressPreflightPingIdle = prevPreflightPingIdle }()

	cfg := &config.Config{}
	cfg.Security.URLAllowlist.Enabled = false
	cfg.Security.URLAllowlist.AllowInsecureHTTP = true
	cfg.Gateway.OpenAIWS.Enabled = true
	cfg.Gateway.OpenAIWS.OAuthEnabled = true
	cfg.Gateway.OpenAIWS.APIKeyEnabled = true
	cfg.Gateway.OpenAIWS.ResponsesWebsocketsV2 = true
	cfg.Gateway.OpenAIWS.MaxConnsPerAccount = 2
	cfg.Gateway.OpenAIWS.MinIdlePerAccount = 0
	cfg.Gateway.OpenAIWS.MaxIdlePerAccount = 2
	cfg.Gateway.OpenAIWS.QueueLimitPerConn = 8
	cfg.Gateway.OpenAIWS.DialTimeoutSeconds = 3
	cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 3
	cfg.Gateway.OpenAIWS.WriteTimeoutSeconds = 3

	// Conn 1 succeeds on turn 1 emitting function_call, then closes with zero-frame 1000 on turn 2 read_upstream.
	firstConn := &openAIWSNormalCloseConn{
		events: [][]byte{
			[]byte(`{"type":"response.output_item.done","item":{"id":"fc_1","type":"function_call","call_id":"call_strict_1","name":"lookup","arguments":"{}"}}`),
			[]byte(`{"type":"response.completed","response":{"id":"resp_fc_1","model":"gpt-5.1","output":[{"id":"fc_1","type":"function_call","call_id":"call_strict_1","name":"lookup","arguments":"{}"}],"usage":{"input_tokens":1,"output_tokens":1}}}`),
		},
	}
	secondConn := &openAIWSNormalCloseConn{
		events: [][]byte{
			[]byte(`{"type":"response.completed","response":{"id":"resp_fc_2","model":"gpt-5.1","usage":{"input_tokens":2,"output_tokens":1}}}`),
		},
	}
	dialer := &openAIWSQueueDialer{conns: []openAIWSClientConn{firstConn, secondConn}}
	pool := newOpenAIWSConnPool(cfg)
	pool.setClientDialerForTest(dialer)
	defer pool.Close()

	svc := &OpenAIGatewayService{
		cfg:              cfg,
		httpUpstream:     &httpUpstreamRecorder{},
		cache:            &stubGatewayCache{},
		openaiWSResolver: NewOpenAIWSProtocolResolver(cfg),
		toolCorrector:    NewCodexToolCorrector(),
		openaiWSPool:     pool,
	}
	account := &Account{
		ID:          446,
		Name:        "openai-ingress-strict-fco-recovery",
		Platform:    PlatformOpenAI,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		Concurrency: 1,
		Credentials: map[string]any{"api_key": "sk-test"},
		Extra:       map[string]any{"responses_websockets_v2_enabled": true},
	}

	wsServer, serverErrCh := startIngressRetryTestServer(t, svc, account, "sk-test", nil)
	dialCtx, cancelDial := context.WithTimeout(context.Background(), 3*time.Second)
	clientConn, _, err := coderws.Dial(dialCtx, "ws"+strings.TrimPrefix(wsServer.URL, "http"), nil)
	cancelDial()
	require.NoError(t, err)
	defer func() { _ = clientConn.CloseNow() }()

	writeMsg := func(payload string) {
		wCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		require.NoError(t, clientConn.Write(wCtx, coderws.MessageText, []byte(payload)))
	}
	readMsg := func() []byte {
		rCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, msg, rErr := clientConn.Read(rCtx)
		require.NoError(t, rErr)
		return msg
	}

	writeMsg(`{"type":"response.create","model":"gpt-5.1","stream":false,"store":false,"input":[{"type":"input_text","text":"run lookup"}]}`)
	require.Equal(t, "response.output_item.done", gjson.GetBytes(readMsg(), "type").String())
	require.Equal(t, "resp_fc_1", gjson.GetBytes(readMsg(), "response.id").String())

	writeMsg(`{"type":"response.create","model":"gpt-5.1","stream":false,"store":false,"previous_response_id":"resp_fc_1","input":[{"type":"function_call_output","call_id":"call_strict_1","output":"42"}]}`)
	require.Equal(t, "resp_fc_2", gjson.GetBytes(readMsg(), "response.id").String())

	require.NoError(t, clientConn.Close(coderws.StatusNormalClosure, "done"))
	select {
	case serverErr := <-serverErrCh:
		require.NoError(t, serverErr)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for ingress completion")
	}

	require.Equal(t, 2, dialer.DialCount())
	secondWrites := secondConn.WritePayloads()
	require.Len(t, secondWrites, 1)
	require.False(t, gjson.GetBytes(secondWrites[0], "previous_response_id").Exists())
	require.Equal(t, 3, len(gjson.GetBytes(secondWrites[0], "input").Array()))
	require.Equal(t, "function_call", gjson.GetBytes(secondWrites[0], "input.1.type").String())
	require.Equal(t, "call_strict_1", gjson.GetBytes(secondWrites[0], "input.1.call_id").String())
	require.Equal(t, "function_call_output", gjson.GetBytes(secondWrites[0], "input.2.type").String())
	require.Equal(t, "call_strict_1", gjson.GetBytes(secondWrites[0], "input.2.call_id").String())
}

func TestOpenAIGatewayService_ProxyResponsesWebSocketFromClient_StrictAffinityWriteFailClosedWhenUnsafe(t *testing.T) {
	gin.SetMode(gin.TestMode)
	prevPreflightPingIdle := openAIWSIngressPreflightPingIdle
	openAIWSIngressPreflightPingIdle = time.Hour
	defer func() { openAIWSIngressPreflightPingIdle = prevPreflightPingIdle }()

	cases := []struct {
		name        string
		turn1Events [][]byte
		turn2Body   string
	}{
		{
			name: "incomplete_replay_history",
			turn1Events: [][]byte{
				[]byte(`{"type":"response.completed","response":{"id":"resp_unsafe_1","model":"gpt-5.1","output":[{"id":"msg_1","type":"message","role":"assistant","content":[{"type":"output_text","text":"answer"}]}],"usage":{"input_tokens":1,"output_tokens":1}}}`),
			},
			turn2Body: `{"type":"response.create","model":"gpt-5.1","stream":false,"store":false,"previous_response_id":"resp_unsafe_1","input":[{"type":"input_text","text":"follow up"}]}`,
		},
		{
			name: "function_call_output_missing_context",
			turn1Events: [][]byte{
				[]byte(`{"type":"response.completed","response":{"id":"resp_unsafe_2","model":"gpt-5.1","usage":{"input_tokens":1,"output_tokens":1}}}`),
			},
			turn2Body: `{"type":"response.create","model":"gpt-5.1","stream":false,"store":false,"previous_response_id":"resp_unsafe_2","input":[{"type":"function_call_output","call_id":"call_missing","output":"42"}]}`,
		},
	}

	for idx, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{}
			cfg.Security.URLAllowlist.Enabled = false
			cfg.Security.URLAllowlist.AllowInsecureHTTP = true
			cfg.Gateway.OpenAIWS.Enabled = true
			cfg.Gateway.OpenAIWS.OAuthEnabled = true
			cfg.Gateway.OpenAIWS.APIKeyEnabled = true
			cfg.Gateway.OpenAIWS.ResponsesWebsocketsV2 = true
			cfg.Gateway.OpenAIWS.MaxConnsPerAccount = 2
			cfg.Gateway.OpenAIWS.MinIdlePerAccount = 0
			cfg.Gateway.OpenAIWS.MaxIdlePerAccount = 2
			cfg.Gateway.OpenAIWS.QueueLimitPerConn = 8
			cfg.Gateway.OpenAIWS.DialTimeoutSeconds = 3
			cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 3
			cfg.Gateway.OpenAIWS.WriteTimeoutSeconds = 3

			firstConn := &openAIWSNormalCloseConn{
				events:       tc.turn1Events,
				writeErrFrom: 2,
				writeErr:     errOpenAIWSConnClosed,
			}
			unusedConn := &openAIWSNormalCloseConn{
				events: [][]byte{
					[]byte(`{"type":"response.completed","response":{"id":"resp_should_not_run","model":"gpt-5.1","usage":{"input_tokens":1,"output_tokens":1}}}`),
				},
			}
			dialer := &openAIWSQueueDialer{conns: []openAIWSClientConn{firstConn, unusedConn}}
			pool := newOpenAIWSConnPool(cfg)
			pool.setClientDialerForTest(dialer)
			defer pool.Close()

			svc := &OpenAIGatewayService{
				cfg:              cfg,
				httpUpstream:     &httpUpstreamRecorder{},
				cache:            &stubGatewayCache{},
				openaiWSResolver: NewOpenAIWSProtocolResolver(cfg),
				toolCorrector:    NewCodexToolCorrector(),
				openaiWSPool:     pool,
			}
			account := &Account{
				ID:          int64(450 + idx),
				Name:        "openai-ingress-strict-unsafe-" + tc.name,
				Platform:    PlatformOpenAI,
				Type:        AccountTypeAPIKey,
				Status:      StatusActive,
				Schedulable: true,
				Concurrency: 1,
				Credentials: map[string]any{"api_key": "sk-test"},
				Extra:       map[string]any{"responses_websockets_v2_enabled": true},
			}

			wsServer, serverErrCh := startIngressRetryTestServer(t, svc, account, "sk-test", nil)
			dialCtx, cancelDial := context.WithTimeout(context.Background(), 3*time.Second)
			clientConn, _, err := coderws.Dial(dialCtx, "ws"+strings.TrimPrefix(wsServer.URL, "http"), nil)
			cancelDial()
			require.NoError(t, err)
			defer func() { _ = clientConn.CloseNow() }()

			wCtx, cancelW := context.WithTimeout(context.Background(), 3*time.Second)
			require.NoError(t, clientConn.Write(wCtx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.1","stream":false,"store":false,"input":[{"type":"input_text","text":"hello"}]}`)))
			cancelW()
			rCtx, cancelR := context.WithTimeout(context.Background(), 3*time.Second)
			_, _, rErr := clientConn.Read(rCtx)
			cancelR()
			require.NoError(t, rErr)

			wCtx2, cancelW2 := context.WithTimeout(context.Background(), 3*time.Second)
			require.NoError(t, clientConn.Write(wCtx2, coderws.MessageText, []byte(tc.turn2Body)))
			cancelW2()

			select {
			case serverErr := <-serverErrCh:
				require.Error(t, serverErr)
				require.True(t, IsOpenAIWSUpstreamError(serverErr))
				var failoverErr *UpstreamFailoverError
				require.False(t, errors.As(serverErr, &failoverErr), "unsafe strict_affinity turn must fail closed and never fail over")
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for fail-closed ingress error")
			}
			require.Equal(t, 1, dialer.DialCount(), "unsafe strict_affinity turn must not dial a fresh connection")
			require.Empty(t, unusedConn.WritePayloads())
		})
	}
}

func TestOpenAIGatewayService_ProxyResponsesWebSocketFromClient_ZeroFrameNormalCloseRetryAndFailover(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("same_account_retry_succeeds", func(t *testing.T) {
		cfg := &config.Config{}
		cfg.Security.URLAllowlist.Enabled = false
		cfg.Security.URLAllowlist.AllowInsecureHTTP = true
		cfg.Gateway.OpenAIWS.Enabled = true
		cfg.Gateway.OpenAIWS.OAuthEnabled = true
		cfg.Gateway.OpenAIWS.APIKeyEnabled = true
		cfg.Gateway.OpenAIWS.ResponsesWebsocketsV2 = true
		cfg.Gateway.OpenAIWS.MaxConnsPerAccount = 2
		cfg.Gateway.OpenAIWS.MaxIdlePerAccount = 2
		cfg.Gateway.OpenAIWS.QueueLimitPerConn = 8
		cfg.Gateway.OpenAIWS.DialTimeoutSeconds = 3
		cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 3
		cfg.Gateway.OpenAIWS.WriteTimeoutSeconds = 3

		conn1 := &openAIWSNormalCloseConn{} // immediate 1000 StatusNormalClosure
		conn2 := &openAIWSNormalCloseConn{
			events: [][]byte{
				[]byte(`{"type":"response.completed","response":{"id":"resp_zero_retry_ok","model":"gpt-5.1","usage":{"input_tokens":1,"output_tokens":1}}}`),
			},
		}
		dialer := &openAIWSQueueDialer{conns: []openAIWSClientConn{conn1, conn2}}
		pool := newOpenAIWSConnPool(cfg)
		pool.setClientDialerForTest(dialer)
		defer pool.Close()

		svc := &OpenAIGatewayService{
			cfg:              cfg,
			httpUpstream:     &httpUpstreamRecorder{},
			cache:            &stubGatewayCache{},
			openaiWSResolver: NewOpenAIWSProtocolResolver(cfg),
			toolCorrector:    NewCodexToolCorrector(),
			openaiWSPool:     pool,
		}
		account := &Account{
			ID: 460, Name: "zero-frame-retry", Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
			Status: StatusActive, Schedulable: true, Concurrency: 1,
			Credentials: map[string]any{"api_key": "sk-test"},
			Extra:       map[string]any{"responses_websockets_v2_enabled": true},
		}

		wsServer, serverErrCh := startIngressRetryTestServer(t, svc, account, "sk-test", nil)
		dialCtx, cancelDial := context.WithTimeout(context.Background(), 3*time.Second)
		clientConn, _, err := coderws.Dial(dialCtx, "ws"+strings.TrimPrefix(wsServer.URL, "http"), nil)
		cancelDial()
		require.NoError(t, err)
		defer func() { _ = clientConn.CloseNow() }()

		wCtx, cancelW := context.WithTimeout(context.Background(), 3*time.Second)
		require.NoError(t, clientConn.Write(wCtx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.1","stream":false,"input":[{"type":"input_text","text":"hi"}]}`)))
		cancelW()
		rCtx, cancelR := context.WithTimeout(context.Background(), 3*time.Second)
		_, msg, rErr := clientConn.Read(rCtx)
		cancelR()
		require.NoError(t, rErr)
		require.Equal(t, "resp_zero_retry_ok", gjson.GetBytes(msg, "response.id").String())

		require.NoError(t, clientConn.Close(coderws.StatusNormalClosure, "done"))
		require.NoError(t, <-serverErrCh)
		require.Equal(t, 2, dialer.DialCount())
	})

	t.Run("retry_exhausted_returns_transport_failover_error", func(t *testing.T) {
		cfg := &config.Config{}
		cfg.Security.URLAllowlist.Enabled = false
		cfg.Security.URLAllowlist.AllowInsecureHTTP = true
		cfg.Gateway.OpenAIWS.Enabled = true
		cfg.Gateway.OpenAIWS.OAuthEnabled = true
		cfg.Gateway.OpenAIWS.APIKeyEnabled = true
		cfg.Gateway.OpenAIWS.ResponsesWebsocketsV2 = true
		cfg.Gateway.OpenAIWS.MaxConnsPerAccount = 2
		cfg.Gateway.OpenAIWS.MaxIdlePerAccount = 2
		cfg.Gateway.OpenAIWS.QueueLimitPerConn = 8
		cfg.Gateway.OpenAIWS.DialTimeoutSeconds = 3
		cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 3
		cfg.Gateway.OpenAIWS.WriteTimeoutSeconds = 3

		conn1 := &openAIWSNormalCloseConn{}
		conn2 := &openAIWSNormalCloseConn{}
		dialer := &openAIWSQueueDialer{conns: []openAIWSClientConn{conn1, conn2}}
		pool := newOpenAIWSConnPool(cfg)
		pool.setClientDialerForTest(dialer)
		defer pool.Close()

		svc := &OpenAIGatewayService{
			cfg:              cfg,
			httpUpstream:     &httpUpstreamRecorder{},
			cache:            &stubGatewayCache{},
			openaiWSResolver: NewOpenAIWSProtocolResolver(cfg),
			toolCorrector:    NewCodexToolCorrector(),
			openaiWSPool:     pool,
		}
		account := &Account{
			ID: 461, Name: "zero-frame-failover", Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
			Status: StatusActive, Schedulable: true, Concurrency: 1,
			Credentials: map[string]any{"api_key": "sk-test"},
			Extra:       map[string]any{"responses_websockets_v2_enabled": true},
		}

		wsServer, serverErrCh := startIngressRetryTestServer(t, svc, account, "sk-test", nil)
		dialCtx, cancelDial := context.WithTimeout(context.Background(), 3*time.Second)
		clientConn, _, err := coderws.Dial(dialCtx, "ws"+strings.TrimPrefix(wsServer.URL, "http"), nil)
		cancelDial()
		require.NoError(t, err)
		defer func() { _ = clientConn.CloseNow() }()

		wCtx, cancelW := context.WithTimeout(context.Background(), 3*time.Second)
		require.NoError(t, clientConn.Write(wCtx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.1","stream":false,"input":[{"type":"input_text","text":"hi"}]}`)))
		cancelW()

		serverErr := <-serverErrCh
		require.Error(t, serverErr)
		require.True(t, IsOpenAIWSUpstreamError(serverErr))
		require.Equal(t, coderws.StatusNormalClosure, coderws.CloseStatus(serverErr))
		var failoverErr *UpstreamFailoverError
		require.ErrorAs(t, serverErr, &failoverErr)
		require.Equal(t, GatewayFailureReason("upstream_ws_transport_failed"), failoverErr.Reason)
		require.Equal(t, 2, dialer.DialCount())
	})
}

func TestOpenAIGatewayService_ProxyResponsesWebSocketFromClient_StoreDisabledTurn1HonorsForceNewConnMode(t *testing.T) {
	gin.SetMode(gin.TestMode)

	for _, tc := range []struct {
		name      string
		mode      string
		wantDials int
	}{
		{name: "strict_forces_fresh_conn", mode: openAIWSStoreDisabledConnModeStrict, wantDials: 2},
		{name: "off_reuses_idle_conn", mode: openAIWSStoreDisabledConnModeOff, wantDials: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{}
			cfg.Security.URLAllowlist.Enabled = false
			cfg.Security.URLAllowlist.AllowInsecureHTTP = true
			cfg.Gateway.OpenAIWS.Enabled = true
			cfg.Gateway.OpenAIWS.OAuthEnabled = true
			cfg.Gateway.OpenAIWS.APIKeyEnabled = true
			cfg.Gateway.OpenAIWS.ResponsesWebsocketsV2 = true
			cfg.Gateway.OpenAIWS.StoreDisabledConnMode = tc.mode
			cfg.Gateway.OpenAIWS.MaxConnsPerAccount = 2
			cfg.Gateway.OpenAIWS.MaxIdlePerAccount = 2
			cfg.Gateway.OpenAIWS.QueueLimitPerConn = 8
			cfg.Gateway.OpenAIWS.DialTimeoutSeconds = 3
			cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 3
			cfg.Gateway.OpenAIWS.WriteTimeoutSeconds = 3

			conn1 := &openAIWSNormalCloseConn{
				events: [][]byte{
					[]byte(`{"type":"response.completed","response":{"id":"resp_sd_1","model":"gpt-5.1","usage":{"input_tokens":1,"output_tokens":1}}}`),
					[]byte(`{"type":"response.completed","response":{"id":"resp_sd_reused","model":"gpt-5.1","usage":{"input_tokens":1,"output_tokens":1}}}`),
				},
			}
			conn2 := &openAIWSNormalCloseConn{
				events: [][]byte{
					[]byte(`{"type":"response.completed","response":{"id":"resp_sd_fresh","model":"gpt-5.1","usage":{"input_tokens":1,"output_tokens":1}}}`),
				},
			}
			dialer := &openAIWSQueueDialer{conns: []openAIWSClientConn{conn1, conn2}}
			pool := newOpenAIWSConnPool(cfg)
			pool.setClientDialerForTest(dialer)
			defer pool.Close()

			svc := &OpenAIGatewayService{
				cfg:              cfg,
				httpUpstream:     &httpUpstreamRecorder{},
				cache:            &stubGatewayCache{},
				openaiWSResolver: NewOpenAIWSProtocolResolver(cfg),
				toolCorrector:    NewCodexToolCorrector(),
				openaiWSPool:     pool,
			}
			account := &Account{
				ID: 470, Name: "store-disabled-turn1-" + tc.name, Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
				Status: StatusActive, Schedulable: true, Concurrency: 2,
				Credentials: map[string]any{"api_key": "sk-test"},
				Extra:       map[string]any{"responses_websockets_v2_enabled": true},
			}

			wsServer, serverErrCh := startIngressRetryTestServer(t, svc, account, "sk-test", nil)
			runSession := func(prompt string) string {
				dialCtx, cancelDial := context.WithTimeout(context.Background(), 3*time.Second)
				clientConn, _, err := coderws.Dial(dialCtx, "ws"+strings.TrimPrefix(wsServer.URL, "http"), nil)
				cancelDial()
				require.NoError(t, err)
				defer func() { _ = clientConn.CloseNow() }()

				wCtx, cancelW := context.WithTimeout(context.Background(), 3*time.Second)
				require.NoError(t, clientConn.Write(wCtx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.1","stream":false,"store":false,"input":[{"type":"input_text","text":"`+prompt+`"}]}`)))
				cancelW()
				rCtx, cancelR := context.WithTimeout(context.Background(), 3*time.Second)
				_, msg, rErr := clientConn.Read(rCtx)
				cancelR()
				require.NoError(t, rErr)
				require.NoError(t, clientConn.Close(coderws.StatusNormalClosure, "done"))
				require.NoError(t, <-serverErrCh)
				return gjson.GetBytes(msg, "response.id").String()
			}

			require.Equal(t, "resp_sd_1", runSession("session one"))
			resp2 := runSession("session two")
			require.Equal(t, tc.wantDials, dialer.DialCount())
			if tc.wantDials == 2 {
				require.Equal(t, "resp_sd_fresh", resp2)
			} else {
				require.Equal(t, "resp_sd_reused", resp2)
			}
		})
	}
}
