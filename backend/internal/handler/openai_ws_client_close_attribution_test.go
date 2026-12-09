package handler

import (
	"context"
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
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// issue #6105：入站 Responses WebSocket 的正常结束会被记成账号故障。
//
// 归因发生在 openai_gateway_handler.go 的 ingress 收尾处：只有
// *service.OpenAIWSClientCloseError 且状态码为 1000 被认作正常关闭，其余一律落到
// shouldReportOpenAIWSProxyAccountFailure —— 而它只排除 model-switch 与
// session-preempted 两种。于是客户端干净关闭（底层直接回裸 coderws.CloseError{1000}）
// 与客户端中途断开（context.Canceled，收尾用 1001 关闭）都会喂给
// ObserveOpenAIAPIKeyHealthFailure 与 scheduler.ReportResult(success=false)，
// 累积到阈值即把上游账号熔断出调度池。
//
// 这些用例钉住判定本身，与既有的 TestShouldReportOpenAIWSProxyAccountFailure 同一层级：
// 调用点位于一个需要真实上游 WS 才能进入的巨型 handler 循环内，仓库既有约定就是直接测判定函数。

// 缺陷主复现之一：客户端干净关闭。底层 conn.Read 的错误被 ReadOpenAIWSClientMessage
// 原样返回，没有任何地方把它包成 *OpenAIWSClientCloseError，所以旧断言看不见它。
func TestOpenAIWSIngressEndedByClient_BareNormalClosureIsNotAccountFailure(t *testing.T) {
	err := coderws.CloseError{Code: coderws.StatusNormalClosure, Reason: "client done"}

	// 前提：这正是旧判据漏掉它的原因——类型不匹配，不是状态码不匹配。
	var closeErr *service.OpenAIWSClientCloseError
	require.False(t, errors.As(err, &closeErr),
		"裸 coderws.CloseError 不是 *OpenAIWSClientCloseError，旧的 errors.As 必然为假")
	// 而按关闭码读，它确实是 1000。
	require.Equal(t, coderws.StatusNormalClosure, coderws.CloseStatus(err))

	require.True(t, openAIWSIngressEndedByClient(err))
}

// 同一形状被包一层（例如 ingress 把 read 错误裹进上下文）时也必须认得。
func TestOpenAIWSIngressEndedByClient_WrappedBareNormalClosureIsNotAccountFailure(t *testing.T) {
	err := fmt.Errorf("ingress turn 3: %w",
		coderws.CloseError{Code: coderws.StatusNormalClosure, Reason: "client done"})

	require.True(t, openAIWSIngressEndedByClient(err))
}

// 缺陷主复现之二：客户端中途断开。ReadOpenAIWSClientMessage 在 controlCtx.Done()
// 分支用 StatusGoingAway 收尾并把 context.Canceled 作为 cause，所以「只认 1000」
// 这一条判据根本匹配不到它。
func TestOpenAIWSIngressEndedByClient_ClientCancelDuringTurnIsNotAccountFailure(t *testing.T) {
	err := service.NewOpenAIWSClientCloseError(
		coderws.StatusGoingAway, "websocket request canceled", context.Canceled)

	// 前提：状态码是 1001 不是 1000，旧判据必然放行到账号归因。
	var closeErr *service.OpenAIWSClientCloseError
	require.ErrorAs(t, err, &closeErr)
	require.Equal(t, coderws.StatusGoingAway, closeErr.StatusCode())
	require.NotEqual(t, coderws.StatusNormalClosure, closeErr.StatusCode())

	require.True(t, openAIWSIngressEndedByClient(err))
}

// 既有行为不得回退：网关自己用 1000 收尾（inter-turn idle timeout 就是这条）
// 原本就被认作正常关闭。
func TestOpenAIWSIngressEndedByClient_GatewayNormalClosureStillRecognised(t *testing.T) {
	err := service.NewOpenAIWSClientCloseError(
		coderws.StatusNormalClosure, "websocket idle timeout", context.DeadlineExceeded)

	require.True(t, openAIWSIngressEndedByClient(err))
}

// 收窄证明：1001 本身不足以豁免。网关也会因自身原因用 GoingAway 收场，
// 客户端取消那一支已由 context.Canceled 覆盖，无需整类放行。
func TestOpenAIWSIngressEndedByClient_GoingAwayWithoutCancellationStillReported(t *testing.T) {
	err := service.NewOpenAIWSClientCloseError(
		coderws.StatusGoingAway, "upstream going away", errors.New("upstream closed session"))

	require.False(t, openAIWSIngressEndedByClient(err))
	require.True(t, shouldReportOpenAIWSProxyAccountFailure(err), "真实上游故障仍须归因账号")
}

// 契约没有丢：真正的故障仍然惩罚账号。判定组合与调用点一致——
// openAIWSIngressEndedByClient 为假才会走到 shouldReportOpenAIWSProxyAccountFailure。
func TestOpenAIWSIngressEndedByClient_AbnormalClosuresStillReportAccountFailure(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{
			name: "upstream_policy_violation",
			err: service.NewOpenAIWSClientCloseError(
				coderws.StatusPolicyViolation, "upstream websocket authentication failed",
				errors.New("upstream rejected credentials")),
		},
		{
			name: "upstream_internal_error",
			err: service.NewOpenAIWSClientCloseError(
				coderws.StatusInternalError, "upstream websocket proxy failed", nil),
		},
		{
			name: "bare_abnormal_closure",
			err:  coderws.CloseError{Code: coderws.StatusAbnormalClosure, Reason: "connection reset"},
		},
		{
			name: "generic_read_failure",
			err:  errors.New("upstream websocket read failed"),
		},
		{
			// 空闲超时之外的 deadline 是真实停滞：不豁免。
			name: "deadline_without_normal_close",
			err:  fmt.Errorf("upstream stalled: %w", context.DeadlineExceeded),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.False(t, openAIWSIngressEndedByClient(tc.err))
			require.True(t, shouldReportOpenAIWSProxyAccountFailure(tc.err))
		})
	}
}

// 不变式：同一条错误，日志侧与归因侧必须给出一致的结论。
// summarizeWSCloseErrorForLog 一直用 coderws.CloseStatus 读关闭码，这正是缺陷时期
// WARN 打印 close_status=1000(StatusNormalClosure) 却同时把账号记为故障的原因。
// 以后任何一侧改了读法，这条会红。
func TestOpenAIWSIngressEndedByClient_MatchesCloseCodeReportedInLog(t *testing.T) {
	errs := []error{
		coderws.CloseError{Code: coderws.StatusNormalClosure, Reason: "client done"},
		fmt.Errorf("ingress turn 3: %w", coderws.CloseError{Code: coderws.StatusNormalClosure}),
		service.NewOpenAIWSClientCloseError(coderws.StatusNormalClosure, "websocket idle timeout", context.DeadlineExceeded),
		service.NewOpenAIWSClientCloseError(coderws.StatusGoingAway, "websocket request canceled", context.Canceled),
		coderws.CloseError{Code: coderws.StatusAbnormalClosure, Reason: "connection reset"},
		errors.New("upstream websocket read failed"),
	}

	for _, err := range errs {
		t.Run(err.Error(), func(t *testing.T) {
			closeStatus, _ := summarizeWSCloseErrorForLog(err)
			if closeStatus == "1000(StatusNormalClosure)" {
				require.True(t, openAIWSIngressEndedByClient(err),
					"日志按 1000 归类为正常关闭，归因侧不得同时判为账号故障")
			}
		})
	}
}

func TestOpenAIWSIngressEndedByClient_UpstreamNormalClosureIsNotClientClose(t *testing.T) {
	normalClose := coderws.CloseError{Code: coderws.StatusNormalClosure, Reason: ""}
	cases := []struct {
		name string
		err  error
	}{
		{
			name: "read_upstream",
			err:  service.WrapOpenAIWSUpstreamError("read_upstream", fmt.Errorf("read upstream websocket event: %w", normalClose), false),
		},
		{
			name: "read_upstream_after_event",
			err:  service.WrapOpenAIWSUpstreamError("read_upstream_after_event", fmt.Errorf("read upstream websocket event: %w", normalClose), false),
		},
		{
			name: "write_upstream",
			err:  service.WrapOpenAIWSUpstreamError("write_upstream", fmt.Errorf("write upstream websocket request: %w", normalClose), false),
		},
		{
			name: "acquire_upstream",
			err:  service.WrapOpenAIWSUpstreamError("acquire_upstream", fmt.Errorf("acquire upstream websocket: %w", normalClose), false),
		},
		{
			name: "passthrough_upstream_message",
			err:  service.WrapOpenAIWSUpstreamError("upstream_message", fmt.Errorf("upstream closed: %w", normalClose), true),
		},
		{
			name: "passthrough_mid_turn_normal_closure",
			err:  service.WrapOpenAIWSUpstreamError("read_upstream", fmt.Errorf("upstream websocket closed before terminal event: %w", normalClose), true),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.True(t, service.IsOpenAIWSUpstreamError(tc.err))
			require.Equal(t, coderws.StatusNormalClosure, coderws.CloseStatus(tc.err))
			require.False(t, openAIWSIngressEndedByClient(tc.err),
				"upstream StatusNormalClosure must not be classified as a healthy client close")
			require.True(t, shouldReportOpenAIWSProxyAccountFailure(tc.err),
				"upstream StatusNormalClosure must be attributed as an upstream proxy failure")
		})
	}

	t.Run("account_busy_is_not_upstream_error", func(t *testing.T) {
		busyErr := &service.OpenAIWSAccountBusyError{AccountID: 42}
		require.False(t, service.IsOpenAIWSUpstreamError(busyErr))
		require.False(t, shouldReportOpenAIWSProxyAccountFailure(busyErr))
	})

	t.Run("client_cancel_mid_turn_remains_client_close", func(t *testing.T) {
		cancelErr := service.WrapOpenAIWSUpstreamError("read_upstream", fmt.Errorf("read upstream websocket event: %w", context.Canceled), false)
		require.True(t, openAIWSIngressEndedByClient(cancelErr))
	})
}

func TestOpenAIResponsesWebSocket_UpstreamMidTurnNormalClosureClosesWith1011AndReportsFailure(t *testing.T) {
	gin.SetMode(gin.TestMode)

	for _, mode := range []string{
		service.OpenAIWSIngressModeCtxPool,
		service.OpenAIWSIngressModePassthrough,
	} {
		t.Run(mode, func(t *testing.T) {
			var upstreamConns atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				upstreamConns.Add(1)
				conn, err := coderws.Accept(w, r, &coderws.AcceptOptions{CompressionMode: coderws.CompressionContextTakeover})
				if err != nil {
					return
				}
				defer func() { _ = conn.CloseNow() }()
				_, _, err = conn.Read(r.Context())
				if err != nil {
					return
				}
				_ = conn.Write(r.Context(), coderws.MessageText, []byte(`{"type":"response.created","response":{"id":"resp_mid_close_1","status":"in_progress"}}`))
				_ = conn.Close(coderws.StatusNormalClosure, "")
			}))
			t.Cleanup(upstream.Close)

			groupID := int64(4310)
			accounts := []service.Account{
				{
					ID: 9971, Name: "ws-midturn-1000-" + mode,
					Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey,
					Status: service.StatusActive, Schedulable: true, Concurrency: 2, Priority: 1,
					Credentials: map[string]any{"api_key": "sk-midturn", "base_url": upstream.URL},
					Extra: map[string]any{
						"openai_apikey_responses_websockets_v2_enabled": true,
						"openai_apikey_responses_websockets_v2_mode":    mode,
					},
				},
			}

			cfg := &config.Config{}
			cfg.RunMode = config.RunModeSimple
			cfg.Default.RateMultiplier = 1
			cfg.Security.URLAllowlist.Enabled = false
			cfg.Security.URLAllowlist.AllowInsecureHTTP = true
			cfg.Gateway.OpenAIWS.Enabled = true
			cfg.Gateway.OpenAIWS.APIKeyEnabled = true
			cfg.Gateway.OpenAIWS.ResponsesWebsocketsV2 = true
			cfg.Gateway.OpenAIWS.ModeRouterV2Enabled = true
			cfg.Gateway.OpenAIWS.DialTimeoutSeconds = 3
			cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 3
			cfg.Gateway.OpenAIWS.WriteTimeoutSeconds = 3

			accountRepo := &openAIWSFailoverHandlerAccountRepoStub{accounts: accounts}
			rateLimitSvc := service.NewRateLimitService(accountRepo, nil, cfg, nil, nil)
			billingCacheSvc := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
			t.Cleanup(billingCacheSvc.Stop)
			gatewaySvc := service.NewOpenAIGatewayService(
				accountRepo, nil, nil, nil, nil, nil, nil, cfg, nil, nil,
				service.NewBillingService(cfg, nil), rateLimitSvc, billingCacheSvc, nil,
				&service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil,
			)
			cache := &concurrencyCacheMock{
				acquireUserSlotFn:    func(context.Context, int64, int, string) (bool, error) { return true, nil },
				acquireAccountSlotFn: func(context.Context, int64, int, string) (bool, error) { return true, nil },
			}
			h := &OpenAIGatewayHandler{
				gatewayService:      gatewaySvc,
				billingCacheService: billingCacheSvc,
				apiKeyService:       &service.APIKeyService{},
				concurrencyHelper:   NewConcurrencyHelper(service.NewConcurrencyService(cache), SSEPingFormatNone, time.Second),
				maxAccountSwitches:  1,
			}
			apiKey := &service.APIKey{
				ID: 1971, GroupID: &groupID,
				User:  &service.User{ID: 1871, Status: service.StatusActive},
				Group: &service.Group{ID: groupID, Platform: service.PlatformOpenAI, Status: service.StatusActive},
			}

			core, observedLogs := observer.New(zap.DebugLevel)
			handlerDone := make(chan struct{})
			router := gin.New()
			router.Use(func(c *gin.Context) {
				c.Request = c.Request.WithContext(logger.IntoContext(c.Request.Context(), zap.New(core)))
				c.Set(string(middleware.ContextKeyAPIKey), apiKey)
				c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: apiKey.User.ID, Concurrency: 2})
				c.Next()
			})
			router.GET("/openai/v1/responses", func(c *gin.Context) {
				defer close(handlerDone)
				h.ResponsesWebSocket(c)
			})
			srv := httptest.NewServer(router)
			t.Cleanup(srv.Close)

			conn := dialOpenAIWSUserSlotTestClient(t, "ws"+strings.TrimPrefix(srv.URL, "http")+"/openai/v1/responses")
			writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","input":[{"type":"input_text","text":"hello"}]}`)

			ev, err := readOpenAIWSUserSlotTestEvent(conn)
			require.NoError(t, err)
			require.Equal(t, "response.created", gjson.GetBytes(ev, "type").String())

			_, err = readOpenAIWSUserSlotTestEvent(conn)
			require.Error(t, err)
			require.Equal(t, coderws.StatusInternalError, coderws.CloseStatus(err),
				"upstream mid-turn 1000 must close downstream with 1011, not 1000: err=%v", err)

			select {
			case <-handlerDone:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for ResponsesWebSocket handler to finish")
			}

			require.Equal(t, int32(1), upstreamConns.Load(), "mid-turn close after upstream frame must not retry")
			proxyFailedLogs := observedLogs.FilterMessage("openai.websocket_proxy_failed").All()
			require.NotEmpty(t, proxyFailedLogs,
				"upstream mid-turn 1000 must log openai.websocket_proxy_failed")
			require.Equal(t, "1000(StatusNormalClosure)", proxyFailedLogs[0].ContextMap()["close_status"],
				"openai.websocket_proxy_failed must preserve upstream 1000 close_status for mode=%s", mode)
			require.Empty(t, observedLogs.FilterMessage("openai.websocket_ingress_closed_normally").All(),
				"upstream mid-turn 1000 must not log openai.websocket_ingress_closed_normally")
		})
	}
}

func TestOpenAIResponsesWebSocket_ClientCompressionModeConfig(t *testing.T) {
	gin.SetMode(gin.TestMode)

	cases := []struct {
		mode               string
		wantDeflate        bool
		wantNoContextParam bool
	}{
		{mode: "context_takeover", wantDeflate: true, wantNoContextParam: false},
		{mode: "no_context_takeover", wantDeflate: true, wantNoContextParam: true},
		{mode: "disabled", wantDeflate: false, wantNoContextParam: false},
	}

	for _, tc := range cases {
		t.Run(tc.mode, func(t *testing.T) {
			groupID := int64(4399)
			cfg := &config.Config{}
			cfg.RunMode = config.RunModeSimple
			cfg.Gateway.OpenAIWS.Enabled = true
			cfg.Gateway.OpenAIWS.ClientCompressionMode = tc.mode
			cfg.Gateway.OpenAIWS.ClientFirstMessageTimeoutSeconds = 1

			billingCacheSvc := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
			t.Cleanup(billingCacheSvc.Stop)
			cache := &concurrencyCacheMock{
				acquireUserSlotFn:    func(context.Context, int64, int, string) (bool, error) { return true, nil },
				acquireAccountSlotFn: func(context.Context, int64, int, string) (bool, error) { return true, nil },
			}
			h := &OpenAIGatewayHandler{
				gatewayService:      &service.OpenAIGatewayService{},
				billingCacheService: billingCacheSvc,
				apiKeyService:       &service.APIKeyService{},
				concurrencyHelper:   NewConcurrencyHelper(service.NewConcurrencyService(cache), SSEPingFormatNone, time.Second),
				cfg:                 cfg,
			}
			apiKey := &service.APIKey{
				ID: 1999, GroupID: &groupID,
				User:  &service.User{ID: 1899, Status: service.StatusActive},
				Group: &service.Group{ID: groupID, Platform: service.PlatformOpenAI, Status: service.StatusActive},
			}

			handlerDone := make(chan struct{})
			router := gin.New()
			router.Use(func(c *gin.Context) {
				c.Set(string(middleware.ContextKeyAPIKey), apiKey)
				c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: apiKey.User.ID, Concurrency: 2})
				c.Next()
			})
			router.GET("/openai/v1/responses", func(c *gin.Context) {
				defer close(handlerDone)
				h.ResponsesWebSocket(c)
			})
			srv := httptest.NewServer(router)
			t.Cleanup(srv.Close)

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			conn, resp, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/openai/v1/responses", &coderws.DialOptions{
				CompressionMode: coderws.CompressionContextTakeover,
			})
			require.NoError(t, err)
			ext := resp.Header.Get("Sec-WebSocket-Extensions")
			if tc.wantDeflate {
				require.Contains(t, ext, "permessage-deflate")
			} else {
				require.NotContains(t, ext, "permessage-deflate")
			}
			if tc.wantNoContextParam {
				require.Contains(t, ext, "no_context_takeover")
			} else {
				require.NotContains(t, ext, "no_context_takeover")
			}
			_ = conn.Close(coderws.StatusNormalClosure, "done")
			select {
			case <-handlerDone:
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for ResponsesWebSocket handler to exit")
			}
		})
	}
}

func TestOpenAIResponsesWebSocket_ZeroFrameUpstreamNormalCloseFailsOverAcrossAccounts(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("turn1_fails_over_without_closing_client", func(t *testing.T) {
		var acc1Dials atomic.Int32
		acc1Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			acc1Dials.Add(1)
			conn, err := coderws.Accept(w, r, &coderws.AcceptOptions{CompressionMode: coderws.CompressionContextTakeover})
			if err != nil {
				return
			}
			defer func() { _ = conn.CloseNow() }()
			_, _, err = conn.Read(r.Context())
			if err != nil {
				return
			}
			_ = conn.Close(coderws.StatusNormalClosure, "")
		}))
		t.Cleanup(acc1Server.Close)

		var acc2Dials atomic.Int32
		acc2Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			acc2Dials.Add(1)
			conn, err := coderws.Accept(w, r, &coderws.AcceptOptions{CompressionMode: coderws.CompressionContextTakeover})
			if err != nil {
				return
			}
			defer func() { _ = conn.CloseNow() }()
			_, _, err = conn.Read(r.Context())
			if err != nil {
				return
			}
			_ = conn.Write(r.Context(), coderws.MessageText, []byte(`{"type":"response.completed","response":{"id":"resp_acc2_t1","model":"gpt-5.1","usage":{"input_tokens":1,"output_tokens":1}}}`))
		}))
		t.Cleanup(acc2Server.Close)

		groupID := int64(4311)
		accounts := []service.Account{
			{
				ID: 9981, Name: "ws-failover-acc1", Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey,
				Status: service.StatusActive, Schedulable: true, Concurrency: 2, Priority: 1,
				Credentials: map[string]any{"api_key": "sk-acc1", "base_url": acc1Server.URL},
				Extra: map[string]any{
					"openai_apikey_responses_websockets_v2_enabled": true,
					"openai_apikey_responses_websockets_v2_mode":    service.OpenAIWSIngressModeCtxPool,
				},
			},
			{
				ID: 9982, Name: "ws-failover-acc2", Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey,
				Status: service.StatusActive, Schedulable: true, Concurrency: 2, Priority: 2,
				Credentials: map[string]any{"api_key": "sk-acc2", "base_url": acc2Server.URL},
				Extra: map[string]any{
					"openai_apikey_responses_websockets_v2_enabled": true,
					"openai_apikey_responses_websockets_v2_mode":    service.OpenAIWSIngressModeCtxPool,
				},
			},
		}

		cfg := &config.Config{}
		cfg.RunMode = config.RunModeSimple
		cfg.Default.RateMultiplier = 1
		cfg.Security.URLAllowlist.Enabled = false
		cfg.Security.URLAllowlist.AllowInsecureHTTP = true
		cfg.Gateway.OpenAIWS.Enabled = true
		cfg.Gateway.OpenAIWS.APIKeyEnabled = true
		cfg.Gateway.OpenAIWS.ResponsesWebsocketsV2 = true
		cfg.Gateway.OpenAIWS.ModeRouterV2Enabled = true
		cfg.Gateway.OpenAIWS.DialTimeoutSeconds = 3
		cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 3
		cfg.Gateway.OpenAIWS.WriteTimeoutSeconds = 3
		cfg.Gateway.MaxAccountSwitches = 2

		accountRepo := &openAIWSFailoverHandlerAccountRepoStub{accounts: accounts}
		rateLimitSvc := service.NewRateLimitService(accountRepo, nil, cfg, nil, nil)
		billingCacheSvc := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
		t.Cleanup(billingCacheSvc.Stop)
		gatewaySvc := service.NewOpenAIGatewayService(
			accountRepo, nil, nil, nil, nil, nil, nil, cfg, nil, nil,
			service.NewBillingService(cfg, nil), rateLimitSvc, billingCacheSvc, nil,
			&service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil,
		)
		cache := &concurrencyCacheMock{
			acquireUserSlotFn:    func(context.Context, int64, int, string) (bool, error) { return true, nil },
			acquireAccountSlotFn: func(context.Context, int64, int, string) (bool, error) { return true, nil },
		}
		h := &OpenAIGatewayHandler{
			gatewayService:      gatewaySvc,
			billingCacheService: billingCacheSvc,
			apiKeyService:       &service.APIKeyService{},
			concurrencyHelper:   NewConcurrencyHelper(service.NewConcurrencyService(cache), SSEPingFormatNone, time.Second),
			maxAccountSwitches:  2,
		}
		apiKey := &service.APIKey{
			ID: 1981, GroupID: &groupID,
			User:  &service.User{ID: 1881, Status: service.StatusActive},
			Group: &service.Group{ID: groupID, Platform: service.PlatformOpenAI, Status: service.StatusActive},
		}

		router := gin.New()
		router.Use(func(c *gin.Context) {
			c.Set(string(middleware.ContextKeyAPIKey), apiKey)
			c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: apiKey.User.ID, Concurrency: 2})
			c.Next()
		})
		router.GET("/openai/v1/responses", h.ResponsesWebSocket)
		srv := httptest.NewServer(router)
		t.Cleanup(srv.Close)

		conn := dialOpenAIWSUserSlotTestClient(t, "ws"+strings.TrimPrefix(srv.URL, "http")+"/openai/v1/responses")
		writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","input":[{"type":"input_text","text":"hello"}]}`)
		ev, err := readOpenAIWSUserSlotTestEvent(conn)
		require.NoError(t, err)
		require.Equal(t, "resp_acc2_t1", gjson.GetBytes(ev, "response.id").String())
		require.Equal(t, int32(2), acc1Dials.Load(), "account 1 should attempt initial + 1 fresh-conn retry before failover")
		require.Equal(t, int32(1), acc2Dials.Load(), "account 2 should serve the turn after failover")
	})

	t.Run("turn2_safe_replay_fails_over_without_old_previous_response_id", func(t *testing.T) {
		var acc1Reads atomic.Int32
		acc1Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := coderws.Accept(w, r, &coderws.AcceptOptions{CompressionMode: coderws.CompressionContextTakeover})
			if err != nil {
				return
			}
			defer func() { _ = conn.CloseNow() }()
			for {
				_, _, err := conn.Read(r.Context())
				if err != nil {
					return
				}
				n := acc1Reads.Add(1)
				if n == 1 {
					_ = conn.Write(r.Context(), coderws.MessageText, []byte(`{"type":"response.output_item.done","item":{"id":"fc_fo_1","type":"function_call","call_id":"call_fo_1","name":"lookup","arguments":"{}"}}`))
					_ = conn.Write(r.Context(), coderws.MessageText, []byte(`{"type":"response.completed","response":{"id":"resp_acc1_t1","model":"gpt-5.1","output":[{"id":"fc_fo_1","type":"function_call","call_id":"call_fo_1","name":"lookup","arguments":"{}"}],"usage":{"input_tokens":1,"output_tokens":1}}}`))
					continue
				}
				_ = conn.Close(coderws.StatusNormalClosure, "")
				return
			}
		}))
		t.Cleanup(acc1Server.Close)

		var acc2Mu sync.Mutex
		var acc2Payloads [][]byte
		acc2Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := coderws.Accept(w, r, &coderws.AcceptOptions{CompressionMode: coderws.CompressionContextTakeover})
			if err != nil {
				return
			}
			defer func() { _ = conn.CloseNow() }()
			_, payload, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			acc2Mu.Lock()
			acc2Payloads = append(acc2Payloads, append([]byte(nil), payload...))
			acc2Mu.Unlock()
			_ = conn.Write(r.Context(), coderws.MessageText, []byte(`{"type":"response.completed","response":{"id":"resp_acc2_t2","model":"gpt-5.1","usage":{"input_tokens":2,"output_tokens":1}}}`))
		}))
		t.Cleanup(acc2Server.Close)

		groupID := int64(4312)
		accounts := []service.Account{
			{
				ID: 9983, Name: "ws-t2-failover-acc1", Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey,
				Status: service.StatusActive, Schedulable: true, Concurrency: 2, Priority: 1,
				Credentials: map[string]any{"api_key": "sk-acc1", "base_url": acc1Server.URL},
				Extra: map[string]any{
					"openai_apikey_responses_websockets_v2_enabled": true,
					"openai_apikey_responses_websockets_v2_mode":    service.OpenAIWSIngressModeCtxPool,
				},
			},
			{
				ID: 9984, Name: "ws-t2-failover-acc2", Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey,
				Status: service.StatusActive, Schedulable: true, Concurrency: 2, Priority: 2,
				Credentials: map[string]any{"api_key": "sk-acc2", "base_url": acc2Server.URL},
				Extra: map[string]any{
					"openai_apikey_responses_websockets_v2_enabled": true,
					"openai_apikey_responses_websockets_v2_mode":    service.OpenAIWSIngressModeCtxPool,
				},
			},
		}

		cfg := &config.Config{}
		cfg.RunMode = config.RunModeSimple
		cfg.Default.RateMultiplier = 1
		cfg.Security.URLAllowlist.Enabled = false
		cfg.Security.URLAllowlist.AllowInsecureHTTP = true
		cfg.Gateway.OpenAIWS.Enabled = true
		cfg.Gateway.OpenAIWS.APIKeyEnabled = true
		cfg.Gateway.OpenAIWS.ResponsesWebsocketsV2 = true
		cfg.Gateway.OpenAIWS.ModeRouterV2Enabled = true
		cfg.Gateway.OpenAIWS.DialTimeoutSeconds = 3
		cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 3
		cfg.Gateway.OpenAIWS.WriteTimeoutSeconds = 3
		cfg.Gateway.MaxAccountSwitches = 2

		accountRepo := &openAIWSFailoverHandlerAccountRepoStub{accounts: accounts}
		rateLimitSvc := service.NewRateLimitService(accountRepo, nil, cfg, nil, nil)
		billingCacheSvc := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
		t.Cleanup(billingCacheSvc.Stop)
		gatewaySvc := service.NewOpenAIGatewayService(
			accountRepo, nil, nil, nil, nil, nil, nil, cfg, nil, nil,
			service.NewBillingService(cfg, nil), rateLimitSvc, billingCacheSvc, nil,
			&service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil,
		)
		cache := &concurrencyCacheMock{
			acquireUserSlotFn:    func(context.Context, int64, int, string) (bool, error) { return true, nil },
			acquireAccountSlotFn: func(context.Context, int64, int, string) (bool, error) { return true, nil },
		}
		h := &OpenAIGatewayHandler{
			gatewayService:      gatewaySvc,
			billingCacheService: billingCacheSvc,
			apiKeyService:       &service.APIKeyService{},
			concurrencyHelper:   NewConcurrencyHelper(service.NewConcurrencyService(cache), SSEPingFormatNone, time.Second),
			maxAccountSwitches:  2,
		}
		apiKey := &service.APIKey{
			ID: 1983, GroupID: &groupID,
			User:  &service.User{ID: 1883, Status: service.StatusActive},
			Group: &service.Group{ID: groupID, Platform: service.PlatformOpenAI, Status: service.StatusActive},
		}

		router := gin.New()
		router.Use(func(c *gin.Context) {
			c.Set(string(middleware.ContextKeyAPIKey), apiKey)
			c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: apiKey.User.ID, Concurrency: 2})
			c.Next()
		})
		router.GET("/openai/v1/responses", h.ResponsesWebSocket)
		srv := httptest.NewServer(router)
		t.Cleanup(srv.Close)

		conn := dialOpenAIWSUserSlotTestClient(t, "ws"+strings.TrimPrefix(srv.URL, "http")+"/openai/v1/responses")
		writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","store":false,"input":[{"type":"input_text","text":"run lookup"}]}`)
		ev1, err := readOpenAIWSUserSlotTestEvent(conn)
		require.NoError(t, err)
		require.Equal(t, "response.output_item.done", gjson.GetBytes(ev1, "type").String())
		ev2, err := readOpenAIWSUserSlotTestEvent(conn)
		require.NoError(t, err)
		require.Equal(t, "resp_acc1_t1", gjson.GetBytes(ev2, "response.id").String())

		// Turn 2: account 1 closes with zero-frame 1000 on both initial + fresh retry -> fails over to account 2
		writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","store":false,"previous_response_id":"resp_acc1_t1","input":[{"type":"function_call_output","call_id":"call_fo_1","output":"ok"}]}`)
		ev3, err := readOpenAIWSUserSlotTestEvent(conn)
		require.NoError(t, err)
		require.Equal(t, "resp_acc2_t2", gjson.GetBytes(ev3, "response.id").String())

		require.Equal(t, int32(3), acc1Reads.Load(), "account 1 should serve turn 1 + attempt turn 2 twice before failover")
		acc2Mu.Lock()
		require.Len(t, acc2Payloads, 1)
		got := acc2Payloads[0]
		acc2Mu.Unlock()
		require.False(t, gjson.GetBytes(got, "previous_response_id").Exists(), "account 2 must never receive account 1's previous_response_id")
		require.Equal(t, 3, len(gjson.GetBytes(got, "input").Array()))
		require.Equal(t, "function_call", gjson.GetBytes(got, "input.1.type").String())
		require.Equal(t, "function_call_output", gjson.GetBytes(got, "input.2.type").String())
	})
}
