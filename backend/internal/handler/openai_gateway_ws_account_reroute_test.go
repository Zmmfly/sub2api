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
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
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

type openAIWSStateTrackingCache struct {
	concurrencyCacheMock

	mu sync.Mutex

	userCapacity       int
	accountBlocked     atomic.Bool
	accountWaitAllowed bool

	activeUser        int
	activeAccount     int
	activeAPIKey      int
	activeUserWait    int
	activeAccountWait int

	accountAcquireOKCalls int
	accountReleaseCalls   int
	accountWaitIncCalls   int
	accountWaitDecCalls   int
	userWaitIncCalls      int
	userWaitDecCalls      int

	maxUserHeldDuringAccountWait   int
	maxAPIKeyHeldDuringAccountWait int

	onEnterAccountWait func()
}

func (c *openAIWSStateTrackingCache) AcquireUserSlot(ctx context.Context, userID int64, maxConcurrency int, requestID string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.activeAccountWait > 0 {
		if c.activeUser > c.maxUserHeldDuringAccountWait {
			c.maxUserHeldDuringAccountWait = c.activeUser
		}
		if c.activeAPIKey > c.maxAPIKeyHeldDuringAccountWait {
			c.maxAPIKeyHeldDuringAccountWait = c.activeAPIKey
		}
	}
	limit := c.userCapacity
	if limit <= 0 {
		limit = maxConcurrency
	}
	if limit > 0 && c.activeUser >= limit {
		return false, nil
	}
	c.activeUser++
	return true, nil
}

func (c *openAIWSStateTrackingCache) ReleaseUserSlot(ctx context.Context, userID int64, requestID string) error {
	c.mu.Lock()
	c.activeUser--
	c.mu.Unlock()
	atomic.AddInt32(&c.releaseUserCalled, 1)
	return nil
}

func (c *openAIWSStateTrackingCache) AcquireAccountSlot(ctx context.Context, accountID int64, maxConcurrency int, requestID string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.activeAccountWait > 0 {
		if c.activeUser > c.maxUserHeldDuringAccountWait {
			c.maxUserHeldDuringAccountWait = c.activeUser
		}
		if c.activeAPIKey > c.maxAPIKeyHeldDuringAccountWait {
			c.maxAPIKeyHeldDuringAccountWait = c.activeAPIKey
		}
	}
	if c.accountBlocked.Load() {
		return false, nil
	}
	c.activeAccount++
	c.accountAcquireOKCalls++
	return true, nil
}

func (c *openAIWSStateTrackingCache) ReleaseAccountSlot(ctx context.Context, accountID int64, requestID string) error {
	c.mu.Lock()
	c.activeAccount--
	c.accountReleaseCalls++
	c.mu.Unlock()
	atomic.AddInt32(&c.releaseAccountCalled, 1)
	return nil
}

func (c *openAIWSStateTrackingCache) IncrementWaitCount(ctx context.Context, userID int64, maxWait int) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.userWaitIncCalls++
	c.activeUserWait++
	return true, nil
}

func (c *openAIWSStateTrackingCache) DecrementWaitCount(ctx context.Context, userID int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.userWaitDecCalls++
	c.activeUserWait--
	return nil
}

func (c *openAIWSStateTrackingCache) IncrementAccountWaitCount(ctx context.Context, accountID int64, maxWait int) (bool, error) {
	c.mu.Lock()
	c.accountWaitIncCalls++
	if c.activeUser > c.maxUserHeldDuringAccountWait {
		c.maxUserHeldDuringAccountWait = c.activeUser
	}
	if c.activeAPIKey > c.maxAPIKeyHeldDuringAccountWait {
		c.maxAPIKeyHeldDuringAccountWait = c.activeAPIKey
	}
	allowed := c.accountWaitAllowed
	if allowed {
		c.activeAccountWait++
	}
	hook := c.onEnterAccountWait
	c.mu.Unlock()
	if hook != nil {
		hook()
	}
	return allowed, nil
}

func (c *openAIWSStateTrackingCache) DecrementAccountWaitCount(ctx context.Context, accountID int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.accountWaitDecCalls++
	c.activeAccountWait--
	return nil
}

func (c *openAIWSStateTrackingCache) TrackAPIKeySlot(ctx context.Context, apiKeyID int64, requestID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.activeAPIKey++
	return nil
}

func (c *openAIWSStateTrackingCache) ReleaseAPIKeySlot(ctx context.Context, apiKeyID int64, requestID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.activeAPIKey--
	return nil
}

func (c *openAIWSStateTrackingCache) GetAPIKeyConcurrencyBatch(ctx context.Context, apiKeyIDs []int64) (map[int64]int, error) {
	out := make(map[int64]int, len(apiKeyIDs))
	for _, id := range apiKeyIDs {
		out[id] = 0
	}
	return out, nil
}

func (c *openAIWSStateTrackingCache) snapshot() (activeUser, activeAccount, activeAPIKey, activeUserWait, activeAccountWait int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.activeUser, c.activeAccount, c.activeAPIKey, c.activeUserWait, c.activeAccountWait
}

func TestOpenAIResponsesWebSocket_LaterTurnReleasesUserSlotDuringAccountWait(t *testing.T) {
	previousUserWait := openAIWSUserSlotWait
	previousAccountWait := openAIWSAccountSlotWait
	openAIWSUserSlotWait = 2 * time.Second
	openAIWSAccountSlotWait = 2 * time.Second
	t.Cleanup(func() {
		openAIWSUserSlotWait = previousUserWait
		openAIWSAccountSlotWait = previousAccountWait
	})
	gin.SetMode(gin.TestMode)

	upstream := &openAIWSAccountRerouteUpstream{accountID: 9971}
	upstreamServer := upstream.serve(t)
	groupID := int64(4310)
	accounts := []service.Account{{
		ID:          upstream.accountID,
		Name:        "openai-ws-coord-slot",
		Platform:    service.PlatformOpenAI,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Schedulable: true,
		Concurrency: 1,
		Priority:    1,
		Credentials: map[string]any{"api_key": "sk-coord", "base_url": upstreamServer.URL},
		Extra: map[string]any{
			"openai_apikey_responses_websockets_v2_enabled": true,
			"openai_apikey_responses_websockets_v2_mode":    service.OpenAIWSIngressModeCtxPool,
		},
	}}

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

	enteredAccountWait := make(chan struct{}, 1)
	cache := &openAIWSStateTrackingCache{
		userCapacity:       1,
		accountWaitAllowed: true,
		onEnterAccountWait: func() {
			select {
			case enteredAccountWait <- struct{}{}:
			default:
			}
		},
	}
	helper := NewConcurrencyHelper(service.NewConcurrencyService(cache), SSEPingFormatNone, time.Second)
	h := &OpenAIGatewayHandler{
		gatewayService:      gatewaySvc,
		billingCacheService: billingCacheSvc,
		apiKeyService:       &service.APIKeyService{},
		concurrencyHelper:   helper,
		maxAccountSwitches:  1,
	}
	apiKey := &service.APIKey{
		ID:      1971,
		GroupID: &groupID,
		User:    &service.User{ID: 1871, Status: service.StatusActive},
		Group:   &service.Group{ID: groupID, Platform: service.PlatformOpenAI, Status: service.StatusActive},
	}
	router := gin.New()
	router.Use(func(c *gin.Context) {
		c.Set(string(middleware.ContextKeyAPIKey), apiKey)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: apiKey.User.ID, Concurrency: 1})
		c.Next()
	})
	router.GET("/openai/v1/responses", h.ResponsesWebSocket)
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)
	conn := dialOpenAIWSUserSlotTestClient(t, "ws"+strings.TrimPrefix(server.URL, "http")+"/openai/v1/responses")

	writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","input":[{"role":"user","content":"turn1"}]}`)
	event, err := readOpenAIWSUserSlotTestEvent(conn)
	require.NoError(t, err)
	require.Equal(t, "response.completed", gjson.GetBytes(event, "type").String())
	firstResponseID := gjson.GetBytes(event, "response.id").String()

	// Block the account slot before turn 2 starts so turn 2 enters the account wait queue.
	cache.accountBlocked.Store(true)
	writeOpenAIWSUserSlotTestMessage(t, conn, fmt.Sprintf(`{"type":"response.create","model":"gpt-5.1","previous_response_id":%q,"input":[{"role":"user","content":"turn2"}]}`, firstResponseID))

	select {
	case <-enteredAccountWait:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for turn 2 to enter account slot wait queue")
	}

	// While turn 2 is waiting for the account slot, the user slot must be free (0 held)
	// so another concurrent request for the same user (concurrency=1) is not starved.
	activeUser, _, activeAPIKey, _, activeAccountWait := cache.snapshot()
	require.Zero(t, activeUser, "user slot must not be held while turn 2 waits for account slot")
	require.Zero(t, activeAPIKey, "API key slot must not be held while turn 2 waits for account slot")
	require.Equal(t, 1, activeAccountWait)

	otherUserRel, otherAcquired, err := helper.TryAcquireUserSlot(context.Background(), apiKey.User.ID, 1)
	require.NoError(t, err)
	require.True(t, otherAcquired, "another request by the same user must acquire the user slot while turn 2 waits for the account slot")
	otherUserRel()

	// Unblock account slot: turn 2 must complete on the same downstream WebSocket.
	cache.accountBlocked.Store(false)
	event, err = readOpenAIWSUserSlotTestEvent(conn)
	require.NoError(t, err)
	require.Equal(t, "response.completed", gjson.GetBytes(event, "type").String())
	require.Equal(t, int32(2), upstream.messages.Load())

	require.Eventually(t, func() bool {
		u, a, k, uw, aw := cache.snapshot()
		return u == 0 && a == 0 && k == 0 && uw == 0 && aw == 0
	}, time.Second, 10*time.Millisecond)
	cache.mu.Lock()
	require.Zero(t, cache.maxUserHeldDuringAccountWait)
	require.Zero(t, cache.maxAPIKeyHeldDuringAccountWait)
	require.Equal(t, cache.accountWaitIncCalls, cache.accountWaitDecCalls)
	cache.mu.Unlock()
}

func TestOpenAIResponsesWebSocket_LaterTurnEvaluatesProfitVetoAndPricingAfterSlotWait(t *testing.T) {
	previousUserWait := openAIWSUserSlotWait
	previousAccountWait := openAIWSAccountSlotWait
	openAIWSUserSlotWait = 2 * time.Second
	openAIWSAccountSlotWait = 2 * time.Second
	t.Cleanup(func() {
		openAIWSUserSlotWait = previousUserWait
		openAIWSAccountSlotWait = previousAccountWait
	})

	runCase := func(t *testing.T, newRate float64, expectVeto bool) {
		t.Helper()
		gin.SetMode(gin.TestMode)

		upstream := &openAIWSAccountRerouteUpstream{accountID: 9972}
		upstreamServer := upstream.serve(t)
		repo := newWSGroupPricingAPIKeyRepoStub(3.0)
		repo.group.ProfitControlEnabled = true
		repo.group.ProfitMinMargin = 0.1
		apiKeySvc := newWSGroupPricingAPIKeyService(repo)
		accountRate := 1.0

		account := service.Account{
			ID:             upstream.accountID,
			Name:           "openai-ws-post-wait-pricing",
			Platform:       service.PlatformOpenAI,
			Type:           service.AccountTypeAPIKey,
			Status:         service.StatusActive,
			Schedulable:    true,
			Concurrency:    1,
			Priority:       1,
			RateMultiplier: &accountRate,
			Credentials:    map[string]any{"api_key": "sk-post-wait", "base_url": upstreamServer.URL},
			Extra: map[string]any{
				"openai_apikey_responses_websockets_v2_enabled": true,
				"openai_apikey_responses_websockets_v2_mode":    service.OpenAIWSIngressModeCtxPool,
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

		accountRepo := &openAIWSUsageHandlerAccountRepoStub{account: account}
		usageRepo := &openAIWSUsageHandlerUsageLogRepoStub{created: make(chan *service.UsageLog, 2)}
		billingCacheSvc := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
		t.Cleanup(billingCacheSvc.Stop)
		gatewaySvc := service.NewOpenAIGatewayService(
			accountRepo, usageRepo, nil, nil, nil, nil, nil, cfg, nil, nil,
			service.NewBillingService(cfg, nil), nil, billingCacheSvc, nil,
			&service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil,
		)

		enteredAccountWait := make(chan struct{}, 1)
		cache := &openAIWSStateTrackingCache{
			userCapacity:       1,
			accountWaitAllowed: true,
			onEnterAccountWait: func() {
				select {
				case enteredAccountWait <- struct{}{}:
				default:
				}
			},
		}
		h := &OpenAIGatewayHandler{
			cfg:                 cfg,
			gatewayService:      gatewaySvc,
			billingCacheService: billingCacheSvc,
			apiKeyService:       apiKeySvc,
			concurrencyHelper:   NewConcurrencyHelper(service.NewConcurrencyService(cache), SSEPingFormatNone, time.Second),
			maxAccountSwitches:  1,
		}
		apiKey, err := apiKeySvc.GetByKey(context.Background(), wsGroupPricingKey)
		require.NoError(t, err)

		router := gin.New()
		router.Use(func(c *gin.Context) {
			c.Set(string(middleware.ContextKeyAPIKey), apiKey)
			c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: apiKey.User.ID, Concurrency: 1})
			if apiKey.Group != nil {
				c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), ctxkey.Group, apiKey.Group))
			}
			c.Next()
		})
		router.GET("/openai/v1/responses", h.ResponsesWebSocket)
		server := httptest.NewServer(router)
		t.Cleanup(server.Close)
		conn := dialOpenAIWSUserSlotTestClient(t, "ws"+strings.TrimPrefix(server.URL, "http")+"/openai/v1/responses")

		writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","input":[{"role":"user","content":"turn1"}]}`)
		event, err := readOpenAIWSUserSlotTestEvent(conn)
		require.NoError(t, err)
		require.Equal(t, "response.completed", gjson.GetBytes(event, "type").String())
		firstResponseID := gjson.GetBytes(event, "response.id").String()

		select {
		case log1 := <-usageRepo.created:
			require.InDelta(t, 3.0, log1.RateMultiplier, 1e-12)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for turn 1 usage log")
		}

		// Force turn 2 to block waiting for the account slot, then mutate group pricing
		// WHILE turn 2 is waiting (crossing a rate/profit boundary during slot wait).
		cache.accountBlocked.Store(true)
		writeOpenAIWSUserSlotTestMessage(t, conn, fmt.Sprintf(`{"type":"response.create","model":"gpt-5.1","previous_response_id":%q,"input":[{"role":"user","content":"turn2"}]}`, firstResponseID))

		select {
		case <-enteredAccountWait:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for turn 2 to enter account wait queue")
		}

		require.NoError(t, repo.adminUpdate(apiKeySvc, func(_ *service.APIKey, group *service.Group) {
			group.RateMultiplier = newRate
		}))
		cache.accountBlocked.Store(false)

		event, err = readOpenAIWSUserSlotTestEvent(conn)
		if expectVeto {
			require.Error(t, err)
			require.Equal(t, coderws.StatusTryAgainLater, coderws.CloseStatus(err), "got %v", err)
			require.ErrorContains(t, err, "no longer eligible for this connection")
			require.Equal(t, int32(1), upstream.messages.Load(), "vetoed turn 2 must not reach upstream")
		} else {
			require.NoError(t, err)
			require.Equal(t, "response.completed", gjson.GetBytes(event, "type").String())
			require.Equal(t, int32(2), upstream.messages.Load())
			select {
			case log2 := <-usageRepo.created:
				require.InDelta(t, newRate, log2.RateMultiplier, 1e-12, "turn 2 must freeze post-wait pricing, not pre-wait pricing")
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for turn 2 usage log")
			}
		}

		// Both acquired slots (and wait queue entries) must be completely released,
		// including when post-wait profit control vetoes the turn.
		require.Eventually(t, func() bool {
			u, a, k, uw, aw := cache.snapshot()
			return u == 0 && a == 0 && k == 0 && uw == 0 && aw == 0
		}, time.Second, 10*time.Millisecond)
		cache.mu.Lock()
		require.Equal(t, 1, cache.accountAcquireOKCalls, "turn 2 must acquire account slot before post-wait evaluation")
		require.Equal(t, 1, cache.accountReleaseCalls, "turn 2 must release account slot even on post-wait veto")
		require.Equal(t, cache.accountWaitIncCalls, cache.accountWaitDecCalls)
		cache.mu.Unlock()
	}

	t.Run("profit_veto_triggered_during_account_wait", func(t *testing.T) {
		runCase(t, 0.3, true)
	})

	t.Run("pricing_refreshed_during_account_wait", func(t *testing.T) {
		runCase(t, 1.5, false)
	})
}

func TestOpenAIResponsesWebSocket_BusyLaterTurnAccountWaitQueueFullReroutesCleanly(t *testing.T) {
	previousUserWait := openAIWSUserSlotWait
	previousAccountWait := openAIWSAccountSlotWait
	openAIWSUserSlotWait = 2 * time.Second
	openAIWSAccountSlotWait = 2 * time.Second
	t.Cleanup(func() {
		openAIWSUserSlotWait = previousUserWait
		openAIWSAccountSlotWait = previousAccountWait
	})
	gin.SetMode(gin.TestMode)

	first := &openAIWSAccountRerouteUpstream{accountID: 9975}
	second := &openAIWSAccountRerouteUpstream{accountID: 9976}
	firstServer, secondServer := first.serve(t), second.serve(t)
	groupID := int64(4315)
	accounts := make([]service.Account, 0, 2)
	for i, upstream := range []struct {
		state *openAIWSAccountRerouteUpstream
		url   string
	}{{first, firstServer.URL}, {second, secondServer.URL}} {
		accounts = append(accounts, service.Account{
			ID: upstream.state.accountID, Name: fmt.Sprintf("openai-ws-qfull-reroute-%d", i+1),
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

	cache := &openAIWSStateTrackingCache{
		userCapacity:       1,
		accountWaitAllowed: false, // account wait queue full -> immediate OpenAIWSAccountBusyError -> reroute
	}
	h := &OpenAIGatewayHandler{
		gatewayService:      gatewaySvc,
		billingCacheService: billingCacheSvc,
		apiKeyService:       &service.APIKeyService{},
		concurrencyHelper:   NewConcurrencyHelper(service.NewConcurrencyService(cache), SSEPingFormatNone, time.Second),
		maxAccountSwitches:  1,
	}
	apiKey := &service.APIKey{
		ID:      1975,
		GroupID: &groupID,
		User:    &service.User{ID: 1875, Status: service.StatusActive},
		Group:   &service.Group{ID: groupID, Platform: service.PlatformOpenAI, Status: service.StatusActive},
	}
	router := gin.New()
	router.Use(func(c *gin.Context) {
		c.Set(string(middleware.ContextKeyAPIKey), apiKey)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: apiKey.User.ID, Concurrency: 1})
		c.Next()
	})
	router.GET("/openai/v1/responses", h.ResponsesWebSocket)
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)
	conn := dialOpenAIWSUserSlotTestClient(t, "ws"+strings.TrimPrefix(server.URL, "http")+"/openai/v1/responses")

	writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","input":[{"role":"user","content":"first"}]}`)
	event, err := readOpenAIWSUserSlotTestEvent(conn)
	require.NoError(t, err)
	require.Equal(t, "response.completed", gjson.GetBytes(event, "type").String())
	firstResponseID := gjson.GetBytes(event, "response.id").String()
	pinned := first.accountID
	if second.messages.Load() == 1 {
		pinned = second.accountID
	}

	// Block account slot for turn 2; because accountWaitAllowed==false, turn 2 must immediately
	// release its user slot, return OpenAIWSAccountBusyError, and reroute to the other account.
	cache.accountBlocked.Store(true)
	writeOpenAIWSUserSlotTestMessage(t, conn, fmt.Sprintf(`{"type":"response.create","model":"gpt-5.1","previous_response_id":%q,"input":[{"role":"user","content":"second"}]}`, firstResponseID))
	event, err = readOpenAIWSUserSlotTestEvent(conn)
	require.NoError(t, err, "account wait queue full must trigger safe reroute without closing downstream socket")
	require.Equal(t, "response.completed", gjson.GetBytes(event, "type").String())
	require.Equal(t, int32(2), first.messages.Load()+second.messages.Load())

	rerouted := second
	if pinned == second.accountID {
		rerouted = first
	}
	require.Equal(t, int32(1), rerouted.messages.Load())
	require.Eventually(t, func() bool {
		u, a, k, uw, aw := cache.snapshot()
		return u == 0 && a == 0 && k == 0 && uw == 0 && aw == 0
	}, time.Second, 10*time.Millisecond)
	cache.mu.Lock()
	require.Zero(t, cache.maxUserHeldDuringAccountWait)
	require.Zero(t, cache.maxAPIKeyHeldDuringAccountWait)
	require.Equal(t, 1, cache.accountWaitIncCalls)
	require.Zero(t, cache.accountWaitDecCalls)
	cache.mu.Unlock()
}
