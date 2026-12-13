package handler

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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

type compositeWSRouteRepo struct {
	service.CompositeModelRouteRepository
	routes []service.CompositeModelRoute
	err    error
}

func (r *compositeWSRouteRepo) ListByGroup(context.Context, int64, bool) ([]service.CompositeModelRoute, error) {
	return r.routes, r.err
}

type compositeWSHTTPUpstream struct{ service.HTTPUpstream }

func (*compositeWSHTTPUpstream) Do(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	return http.DefaultClient.Do(req)
}

func compositeWSResolver(platform, endpoint, upstream string) *service.CompositeRouteResolver {
	return service.NewCompositeRouteResolver(&compositeWSRouteRepo{routes: []service.CompositeModelRoute{{
		GroupID: 4201, PublicModel: "public-alias", MatchType: service.CompositeRouteMatchExact,
		TargetPlatform: platform, Endpoint: endpoint, UpstreamModel: upstream, Enabled: true,
	}}})
}
func compositeWSGroup(models ...string) *service.Group {
	g := wsAllowlistGroup(len(models) > 0, models...)
	g.Platform = service.PlatformComposite
	return g
}

func TestOpenAIResponsesWebSocket_CompositeAlias(t *testing.T) {
	for _, platform := range []string{service.PlatformOpenAI, service.PlatformGrok} {
		for _, endpoint := range []string{service.CompositeRouteEndpointResponses, service.CompositeRouteEndpointAny} {
			for _, mode := range []string{service.OpenAIWSIngressModePassthrough, service.OpenAIWSIngressModeDedicated} {
				t.Run(platform+"/"+endpoint+"/"+mode, func(t *testing.T) {
					upstream := "gpt-5.4"
					if platform == service.PlatformGrok {
						upstream = "grok-4.3"
					}
					got := runOpenAIResponsesWebSocketUsageLogCase(t, openAIResponsesWSUsageLogCase{
						firstPayload:  `{"type":"response.create","model":"public-alias","input":"hi"}`,
						secondPayload: `{"type":"response.create","input":"again"}`,
						group:         compositeWSGroup("public-alias"), accountPlatform: platform, ingressMode: mode,
						compositeResolver: compositeWSResolver(platform, endpoint, upstream),
					})
					require.Len(t, got.upstreamPayloads, 2)
					for i, payload := range got.upstreamPayloads {
						require.Equal(t, upstream, gjson.GetBytes(payload, "model").String())
						require.Equal(t, "public-alias", gjson.GetBytes(got.clientEvents[i], "response.model").String())
						require.Equal(t, "public-alias", got.logs[i].RequestedModel)
						require.NotNil(t, got.logs[i].UpstreamModel)
						require.Equal(t, upstream, *got.logs[i].UpstreamModel)
					}
				})
			}
		}
	}
}

func TestOpenAIResponsesWebSocket_CompositeGPT63PersistentCeiling(t *testing.T) {
	for _, mode := range []string{service.OpenAIWSIngressModePassthrough, service.OpenAIWSIngressModeDedicated} {
		t.Run(mode, func(t *testing.T) {
			group := compositeWSGroup("public-alias")
			group.MaxReasoningEffort = "high"
			group.ReasoningEffortMappings = []service.ReasoningEffortMapping{
				{From: "low", To: "medium", MatchType: "exact", Model: "public-alias"},
			}
			group.MaxReasoningEffortOverLimit = service.ReasoningEffortOverLimitDowngrade
			got := runOpenAIResponsesWebSocketUsageLogCase(t, openAIResponsesWSUsageLogCase{
				group:             group,
				ingressMode:       mode,
				compositeResolver: compositeWSResolver(service.PlatformOpenAI, service.CompositeRouteEndpointResponses, "gpt-6.3-astra"),
				firstPayload:      `{"type":"response.create","model":"public-alias","temperature":0.4,"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}},"input":[{"type":"configuration_update","reasoning":{"effort":"low"}}]}`,
				secondPayload:     `{"type":"response.create","temperature":0.4,"reasoning":{"effort":"low"},"input":[{"type":"configuration_update","reasoning":{"effort":"max"}},{"type":"configuration_update","reasoning":{"effort":"disabled"}}]}`,
			})
			require.Len(t, got.upstreamPayloads, 2)
			for i, payload := range got.upstreamPayloads {
				require.Equal(t, "gpt-6.3-astra", gjson.GetBytes(payload, "model").String())
				require.False(t, gjson.GetBytes(payload, "temperature").Exists())
				require.Equal(t, "public-alias", got.logs[i].RequestedModel)
			}
			first, second := got.upstreamPayloads[0], got.upstreamPayloads[1]
			require.False(t, gjson.GetBytes(first, "reasoning.experimental.persistent").Exists())
			require.Equal(t, "high", gjson.GetBytes(first, "reasoning.effort").String())
			require.Equal(t, "medium", gjson.GetBytes(first, "input.0.reasoning.effort").String())
			require.Equal(t, "low", gjson.GetBytes(second, "reasoning.effort").String())
			require.Equal(t, "high", gjson.GetBytes(second, "input.1.reasoning.effort").String())
			require.Equal(t, "max", gjson.GetBytes(second, "input.0.reasoning.effort").String())
		})
	}
}

func TestOpenAIResponsesWebSocket_CompositeRouteRejections(t *testing.T) {
	for _, tc := range []struct {
		name, platform, endpoint, model, reason string
		repoErr                                 error
		status                                  coderws.StatusCode
	}{
		{name: "disallowed platform", platform: service.PlatformAnthropic, endpoint: "responses", model: "public-alias", reason: "only supports OpenAI-compatible"},
		{name: "wrong endpoint", platform: service.PlatformOpenAI, endpoint: "messages", model: "public-alias", reason: "only supports OpenAI-compatible"},
		{name: "unknown alias", platform: service.PlatformOpenAI, endpoint: "responses", model: "unknown-alias", reason: "only supports OpenAI-compatible"},
		{name: "resolver error", model: "gpt-5.4", repoErr: errors.New("database unavailable"), reason: "Failed to resolve composite model route", status: coderws.StatusInternalError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resolver := compositeWSResolver(tc.platform, tc.endpoint, "gpt-5.4")
			if tc.repoErr != nil {
				resolver = service.NewCompositeRouteResolver(&compositeWSRouteRepo{err: tc.repoErr})
			}
			runOpenAIResponsesWebSocketUsageLogCase(t, openAIResponsesWSUsageLogCase{
				firstPayload: `{"type":"response.create","model":"` + tc.model + `"}`, group: compositeWSGroup(), compositeResolver: resolver,
				firstFrameCloseExpected: true, closeReason: tc.reason, closeStatus: tc.status,
			})
		})
	}
}

func TestOpenAIResponsesWebSocket_CompositeAdmissionUsesPublicModel(t *testing.T) {
	runOpenAIResponsesWebSocketUsageLogCase(t, openAIResponsesWSUsageLogCase{
		firstPayload: `{"type":"response.create","model":"public-alias"}`, group: compositeWSGroup("gpt-5.4"),
		compositeResolver: compositeWSResolver(service.PlatformOpenAI, "responses", "gpt-5.4"), firstFrameCloseExpected: true,
	})
}

func TestOpenAIResponsesWebSocket_CompositeModelSwitch(t *testing.T) {
	for _, mode := range []string{service.OpenAIWSIngressModePassthrough, service.OpenAIWSIngressModeDedicated} {
		for _, model := range []string{"gpt-5.4", "gpt-6.2-astra", "grok-4.3", "unknown-alias"} {
			t.Run(mode+"/"+model, func(t *testing.T) {
				got := runOpenAIResponsesWebSocketUsageLogCase(t, openAIResponsesWSUsageLogCase{
					firstPayload:  `{"type":"response.create","model":"public-alias"}`,
					secondPayload: `{"type":"response.create","model":"` + model + `"}`, group: compositeWSGroup(), ingressMode: mode,
					compositeResolver:   compositeWSResolver(service.PlatformOpenAI, "responses", "gpt-5.4"),
					secondTurnErrorCode: map[string]string{"grok-4.3": "no_available_account", "unknown-alias": "model_not_available"}[model],
				})
				if model == "gpt-5.4" || model == "gpt-6.2-astra" {
					require.Equal(t, model, gjson.GetBytes(got.upstreamPayloads[1], "model").String())
					require.Equal(t, model, got.logs[1].RequestedModel)
				}
			})
		}
	}
}

func TestOpenAIResponsesWebSocket_CompositeChannelBilling(t *testing.T) {
	for _, source := range []string{service.BillingModelSourceRequested, service.BillingModelSourceChannelMapped, service.BillingModelSourceUpstream} {
		t.Run(source, func(t *testing.T) {
			got := runOpenAIResponsesWebSocketUsageLogCase(t, openAIResponsesWSUsageLogCase{
				firstPayload:      `{"type":"response.create","model":"gpt-5.6-sol"}`,
				secondPayload:     `{"type":"response.create","model":"gpt-5.6-sol"}`,
				group:             compositeWSGroup("gpt-5.6-sol"),
				compositeResolver: service.NewCompositeRouteResolver(&compositeWSRouteRepo{routes: []service.CompositeModelRoute{{PublicModel: "gpt-5.6-sol", MatchType: service.CompositeRouteMatchExact, TargetPlatform: service.PlatformOpenAI, Endpoint: service.CompositeRouteEndpointResponses, UpstreamModel: "route-target"}}}),
				channelMapping:    map[string]string{"route-target": "gpt-5.4"}, billingModelSource: source,
				accountModelMapping: map[string]any{"gpt-5.4": "gpt-5.4"},
			})
			for i, log := range got.logs {
				require.Equal(t, "gpt-5.4", gjson.GetBytes(got.upstreamPayloads[i], "model").String())
				require.Equal(t, "gpt-5.6-sol", log.RequestedModel)
				require.Equal(t, "gpt-5.6-sol", log.Model)
				if source == service.BillingModelSourceRequested {
					require.InDelta(t, 40e-6, log.TotalCost, 1e-12)
				} else {
					require.InDelta(t, 20e-6, log.TotalCost, 1e-12)
				}
			}
		})
	}
}

func TestOpenAIResponsesWebSocket_CompositeDetectorFallback(t *testing.T) {
	got := runOpenAIResponsesWebSocketUsageLogCase(t, openAIResponsesWSUsageLogCase{
		firstPayload: `{"type":"response.create","model":"gpt-5.4"}`, group: compositeWSGroup(),
		compositeResolver: service.NewCompositeRouteResolver(&compositeWSRouteRepo{}),
	})
	require.Equal(t, "gpt-5.4", gjson.GetBytes(got.upstreamFirstPayload, "model").String())
}

func TestOpenAIResponsesWebSocket_CompositeSessionModelSwitchReportsUnavailableRoute(t *testing.T) {
	runOpenAIResponsesWebSocketUsageLogCase(t, openAIResponsesWSUsageLogCase{
		firstPayload:  `{"type":"response.create","model":"public-alias"}`,
		midPayload:    `{"type":"session.update","session":{"model":"grok-4.3"}}`,
		secondPayload: `{"type":"response.create"}`, group: compositeWSGroup(),
		compositeResolver:   compositeWSResolver(service.PlatformOpenAI, "responses", "gpt-5.4"),
		secondTurnErrorCode: "no_available_account",
	})
}

func TestOpenAIResponsesWebSocket_ModelSwitchReroutesAcrossAccountsWithoutClosing(t *testing.T) {
	gin.SetMode(gin.TestMode)

	for _, mode := range []string{service.OpenAIWSIngressModePassthrough, service.OpenAIWSIngressModeDedicated} {
		t.Run(mode, func(t *testing.T) {
			type capturedReq struct {
				tag     string
				payload []byte
			}
			var mu sync.Mutex
			var captured []capturedReq

			newUpstream := func(tag, respPrefix, replyText string) *httptest.Server {
				var seq int
				return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					conn, err := coderws.Accept(w, r, nil)
					if err != nil {
						return
					}
					defer func() { _ = conn.CloseNow() }()
					for {
						_, payload, err := conn.Read(r.Context())
						if err != nil {
							return
						}
						mu.Lock()
						seq++
						turnSeq := seq
						captured = append(captured, capturedReq{tag: tag, payload: append([]byte(nil), payload...)})
						mu.Unlock()
						model := gjson.GetBytes(payload, "model").String()
						respID := fmt.Sprintf("%s_%d", respPrefix, turnSeq)
						events := []string{
							fmt.Sprintf(`{"type":"response.created","response":{"id":%q,"model":%q,"status":"in_progress"}}`, respID, model),
							fmt.Sprintf(`{"type":"response.completed","response":{"id":%q,"model":%q,"status":"completed","output":[{"type":"message","id":"msg_%s","role":"assistant","content":[{"type":"output_text","text":%q}]}],"usage":{"input_tokens":5,"output_tokens":3}}}`, respID, model, respID, replyText),
						}
						for _, ev := range events {
							if err := conn.Write(r.Context(), coderws.MessageText, []byte(ev)); err != nil {
								return
							}
						}
					}
				}))
			}

			upstreamA := newUpstream("A", "resp_a", "alpha reply")
			defer upstreamA.Close()
			upstreamB := newUpstream("B", "resp_b", "beta reply")
			defer upstreamB.Close()

			cfg := &config.Config{
				RunMode: config.RunModeSimple,
				Security: config.SecurityConfig{
					URLAllowlist: config.URLAllowlistConfig{Enabled: false, AllowInsecureHTTP: true},
				},
				Gateway: config.GatewayConfig{
					OpenAIWS: config.GatewayOpenAIWSConfig{
						Enabled:               true,
						APIKeyEnabled:         true,
						ResponsesWebsocketsV2: true,
						ModeRouterV2Enabled:   true,
						IngressModeDefault:    mode,
						DialTimeoutSeconds:    3,
						ReadTimeoutSeconds:    3,
						WriteTimeoutSeconds:   3,
					},
				},
			}

			groupID := int64(4201)
			accountA := service.Account{
				ID: 8101, Name: "acct-A", Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey,
				Status: service.StatusActive, Schedulable: true, Concurrency: 4,
				Credentials: map[string]any{
					"api_key":       "sk-a",
					"base_url":      upstreamA.URL,
					"model_mapping": map[string]any{"gpt-5.4": "gpt-5.4"},
				},
				Extra: map[string]any{"openai_apikey_responses_websockets_v2_mode": mode},
			}
			accountB := service.Account{
				ID: 8102, Name: "acct-B", Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey,
				Status: service.StatusActive, Schedulable: true, Concurrency: 4,
				Credentials: map[string]any{
					"api_key":       "sk-b",
					"base_url":      upstreamB.URL,
					"model_mapping": map[string]any{"gpt-6.2-astra": "gpt-6.2-astra"},
				},
				Extra: map[string]any{"openai_apikey_responses_websockets_v2_mode": mode},
			}

			accountRepo := &openAIWSFailoverHandlerAccountRepoStub{accounts: []service.Account{accountA, accountB}}
			billingCacheSvc := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
			t.Cleanup(billingCacheSvc.Stop)
			gatewaySvc := service.NewOpenAIGatewayService(
				accountRepo, nil, nil, nil, nil, nil, nil, cfg, nil, nil,
				service.NewBillingService(cfg, nil), nil, billingCacheSvc,
				&compositeWSHTTPUpstream{}, &service.DeferredService{},
				nil, nil, nil, nil, nil, nil, nil,
			)
			cache := &concurrencyCacheMock{
				acquireUserSlotFn:    func(context.Context, int64, int, string) (bool, error) { return true, nil },
				acquireAccountSlotFn: func(context.Context, int64, int, string) (bool, error) { return true, nil },
			}
			h := &OpenAIGatewayHandler{
				cfg:                 cfg,
				compositeResolver:   compositeWSResolver(service.PlatformOpenAI, "responses", "gpt-5.4"),
				gatewayService:      gatewaySvc,
				billingCacheService: billingCacheSvc,
				apiKeyService:       &service.APIKeyService{},
				concurrencyHelper:   NewConcurrencyHelper(service.NewConcurrencyService(cache), SSEPingFormatNone, time.Second),
			}

			apiKey := &service.APIKey{
				ID:      1801,
				GroupID: &groupID,
				Group:   compositeWSGroup(),
				User:    &service.User{ID: 1701, Status: service.StatusActive},
			}
			router := gin.New()
			router.Use(func(c *gin.Context) {
				c.Set(string(middleware.ContextKeyAPIKey), apiKey)
				c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: apiKey.User.ID, Concurrency: 4})
				c.Next()
			})
			router.GET("/openai/v1/responses", h.ResponsesWebSocket)
			handlerServer := httptest.NewServer(router)
			defer handlerServer.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			clientConn, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(handlerServer.URL, "http")+"/openai/v1/responses", nil)
			require.NoError(t, err)
			defer func() { _ = clientConn.CloseNow() }()

			readUntilCompleted := func() []byte {
				t.Helper()
				for {
					_, msg, err := clientConn.Read(ctx)
					require.NoError(t, err)
					if gjson.GetBytes(msg, "type").String() == "response.completed" {
						return msg
					}
				}
			}

			// Turn 1: public-alias -> Account A (gpt-5.4).
			require.NoError(t, clientConn.Write(ctx, coderws.MessageText, []byte(`{"type":"response.create","model":"public-alias","input":"hello"}`)))
			turn1Done := readUntilCompleted()
			require.Equal(t, "resp_a_1", gjson.GetBytes(turn1Done, "response.id").String())

			// Invalid model switch returns structured error event without closing the socket.
			require.NoError(t, clientConn.Write(ctx, coderws.MessageText, []byte(`{"type":"response.create","model":"unknown-alias","input":"bad"}`)))
			_, errEvent, err := clientConn.Read(ctx)
			require.NoError(t, err)
			require.Equal(t, "model_not_available", gjson.GetBytes(errEvent, "error.code").String(), string(errEvent))

			// Retry on the SAME socket with gpt-6.2-astra + previous_response_id -> reroutes to Account B with replayed full input!
			require.NoError(t, clientConn.Write(ctx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-6.2-astra","previous_response_id":"resp_a_1","input":"follow up"}`)))
			turn2Done := readUntilCompleted()
			require.Equal(t, "resp_b_1", gjson.GetBytes(turn2Done, "response.id").String())

			// Turn 3: switch back to gpt-5.4 on the SAME socket -> reroutes back to Account A!
			require.NoError(t, clientConn.Write(ctx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.4","input":"back to a"}`)))
			turn3Done := readUntilCompleted()
			require.Equal(t, "resp_a_2", gjson.GetBytes(turn3Done, "response.id").String())

			require.NoError(t, clientConn.Close(coderws.StatusNormalClosure, "done"))

			mu.Lock()
			got := append([]capturedReq(nil), captured...)
			mu.Unlock()
			require.Len(t, got, 3)
			require.Equal(t, "A", got[0].tag)
			require.Equal(t, "gpt-5.4", gjson.GetBytes(got[0].payload, "model").String())

			require.Equal(t, "B", got[1].tag)
			require.Equal(t, "gpt-6.2-astra", gjson.GetBytes(got[1].payload, "model").String())
			require.False(t, gjson.GetBytes(got[1].payload, "previous_response_id").Exists(), "rerouted turn must strip account-local previous_response_id")
			replayedInput := gjson.GetBytes(got[1].payload, "input").Array()
			require.Len(t, replayedInput, 3, "rerouted turn must replay prior user+assistant items plus new user input: %s", string(got[1].payload))
			require.Equal(t, "hello", replayedInput[0].Get("content.0.text").String())
			require.Equal(t, "alpha reply", replayedInput[1].Get("content.0.text").String())
			require.Equal(t, "follow up", replayedInput[2].Get("content.0.text").String())

			require.Equal(t, "A", got[2].tag)
			require.Equal(t, "gpt-5.4", gjson.GetBytes(got[2].payload, "model").String())
		})
	}
}
