package handler

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

type openAIWSAccountRerouteUpstream struct {
	accountID int64
	messages  atomic.Int32
	mu        sync.Mutex
	payloads  [][]byte
}

func (u *openAIWSAccountRerouteUpstream) serve(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, &coderws.AcceptOptions{CompressionMode: coderws.CompressionContextTakeover})
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		for {
			_, payload, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			u.mu.Lock()
			u.payloads = append(u.payloads, append([]byte(nil), payload...))
			u.mu.Unlock()
			turn := u.messages.Add(1)
			completed := fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_reroute_%d_%d","model":"gpt-5.1","output":[{"type":"message","id":"msg_reroute_%d_%d","role":"assistant","content":"answer"}],"usage":{"input_tokens":1,"output_tokens":1}}}`, u.accountID, turn, u.accountID, turn)
			if err := conn.Write(r.Context(), coderws.MessageText, []byte(completed)); err != nil {
				return
			}
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func (u *openAIWSAccountRerouteUpstream) lastPayload() []byte {
	u.mu.Lock()
	defer u.mu.Unlock()
	if len(u.payloads) == 0 {
		return nil
	}
	return u.payloads[len(u.payloads)-1]
}

type openAIWSAccountRerouteCache struct {
	concurrencyCacheMock
	waitIncrements atomic.Int32
	waitDecrements atomic.Int32
}

func (c *openAIWSAccountRerouteCache) IncrementAccountWaitCount(context.Context, int64, int) (bool, error) {
	c.waitIncrements.Add(1)
	return true, nil
}

func (c *openAIWSAccountRerouteCache) DecrementAccountWaitCount(context.Context, int64) error {
	c.waitDecrements.Add(1)
	return nil
}

func TestOpenAIResponsesWebSocket_BusyLaterTurnReroutesWithPortableInput(t *testing.T) {
	previousWait := openAIWSAccountSlotWait
	openAIWSAccountSlotWait = 250 * time.Millisecond
	t.Cleanup(func() { openAIWSAccountSlotWait = previousWait })
	gin.SetMode(gin.TestMode)

	first := &openAIWSAccountRerouteUpstream{accountID: 9961}
	second := &openAIWSAccountRerouteUpstream{accountID: 9962}
	firstServer, secondServer := first.serve(t), second.serve(t)
	groupID := int64(4302)
	accounts := make([]service.Account, 0, 2)
	for i, upstream := range []struct {
		state *openAIWSAccountRerouteUpstream
		url   string
	}{{first, firstServer.URL}, {second, secondServer.URL}} {
		accounts = append(accounts, service.Account{
			ID: upstream.state.accountID, Name: fmt.Sprintf("openai-ws-reroute-%d", i+1),
			Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey,
			Status: service.StatusActive, Schedulable: true, Concurrency: 1, Priority: i + 1,
			Credentials: map[string]any{"api_key": "sk-reroute", "base_url": upstream.url},
			Extra: map[string]any{
				"openai_apikey_responses_websockets_v2_enabled": true,
				"openai_apikey_responses_websockets_v2_mode":    service.OpenAIWSIngressModeCtxPool,
			},
		})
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

	var pinnedAccount atomic.Int64
	cache := &openAIWSAccountRerouteCache{concurrencyCacheMock: concurrencyCacheMock{
		acquireUserSlotFn: func(context.Context, int64, int, string) (bool, error) { return true, nil },
		acquireAccountSlotFn: func(_ context.Context, accountID int64, _ int, _ string) (bool, error) {
			pinned := pinnedAccount.Load()
			return pinned == 0 || accountID != pinned, nil
		},
	}}
	h := &OpenAIGatewayHandler{
		gatewayService: gatewaySvc, billingCacheService: billingCacheSvc,
		apiKeyService:      &service.APIKeyService{},
		concurrencyHelper:  NewConcurrencyHelper(service.NewConcurrencyService(cache), SSEPingFormatNone, time.Second),
		maxAccountSwitches: 1,
	}
	apiKey := &service.APIKey{
		ID: 1952, GroupID: &groupID, User: &service.User{ID: 1852, Status: service.StatusActive},
		Group: &service.Group{ID: groupID, Platform: service.PlatformOpenAI, Status: service.StatusActive},
	}
	router := gin.New()
	router.Use(func(c *gin.Context) {
		c.Set(string(middleware.ContextKeyAPIKey), apiKey)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: apiKey.User.ID, Concurrency: 2})
		c.Next()
	})
	router.GET("/openai/v1/responses", h.ResponsesWebSocket)
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)
	conn := dialOpenAIWSUserSlotTestClient(t, "ws"+strings.TrimPrefix(server.URL, "http")+"/openai/v1/responses")

	writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","input":[{"role":"user","content":"first"}]}`)
	event, err := readOpenAIWSUserSlotTestEvent(conn)
	require.NoError(t, err)
	firstResponseID := gjson.GetBytes(event, "response.id").String()
	require.Equal(t, "response.completed", gjson.GetBytes(event, "type").String())
	if first.messages.Load() == 1 {
		pinnedAccount.Store(first.accountID)
	} else {
		require.Equal(t, int32(1), second.messages.Load())
		pinnedAccount.Store(second.accountID)
	}

	writeOpenAIWSUserSlotTestMessage(t, conn, fmt.Sprintf(`{"type":"response.create","model":"gpt-5.1","previous_response_id":%q,"input":[{"role":"user","content":"second"}]}`, firstResponseID))
	event, err = readOpenAIWSUserSlotTestEvent(conn)
	require.NoError(t, err, "safe account reselection must retain the downstream socket")
	require.Equal(t, "response.completed", gjson.GetBytes(event, "type").String())
	require.Equal(t, int32(2), first.messages.Load()+second.messages.Load(), "the two turns must reach distinct upstream accounts")

	rerouted := second
	if pinnedAccount.Load() == second.accountID {
		rerouted = first
	}
	payload := rerouted.lastPayload()
	require.NotNil(t, payload)
	require.Empty(t, gjson.GetBytes(payload, "previous_response_id").String())
	require.NotContains(t, string(payload), firstResponseID)
	require.Contains(t, string(payload), "first")
	require.Contains(t, string(payload), "answer")
	require.Contains(t, string(payload), "second")
	require.GreaterOrEqual(t, len(gjson.GetBytes(payload, "input").Array()), 3)
	require.Equal(t, cache.waitIncrements.Load(), cache.waitDecrements.Load())
	require.Eventually(t, func() bool {
		return atomic.LoadInt32(&cache.releaseUserCalled) == 3
	}, time.Second, 10*time.Millisecond, "turn 1, the busy attempt, and the rerouted turn each release their user slot once")
}
