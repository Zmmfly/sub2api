//go:build unit

package service

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/gin-gonic/gin"
)

type codexBenchUpstream struct {
	sseBytes   []byte
	lastLength int64
}

func (u *codexBenchUpstream) Do(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	u.lastLength = req.ContentLength
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       io.NopCloser(bytes.NewReader(u.sseBytes)),
	}, nil
}

func (u *codexBenchUpstream) DoWithTLS(req *http.Request, proxyURL string, accountID int64, accountConcurrency int, _ *tlsfingerprint.Profile) (*http.Response, error) {
	return u.Do(req, proxyURL, accountID, accountConcurrency)
}

func buildRealisticCodexResponsesPayload(targetBytes int) []byte {
	buf := make([]byte, 0, targetBytes+8192)
	buf = append(buf, `{"model":"gpt-5.4","instructions":"You are Codex, an expert software engineering agent. Follow repository conventions carefully.","input":[`...)
	buf = append(buf, `{"type":"message","role":"developer","content":[{"type":"input_text","text":"Environment: Linux x86_64. Always inspect files before editing."}]}`...)
	buf = append(buf, `,{"type":"message","role":"user","content":[{"type":"input_text","text":"Investigate the performance bottleneck in our Go HTTP gateway."}]}`...)
	codeSample := strings.Repeat(`// Realistic source file content containing null, oneOf, agent, messages, prompt, and escapes \\n\nfunc handle(req *Request) error { if req == nil { return nil }; return process(req) }\n`, 35)
	for turn := 0; len(buf) < targetBytes; turn++ {
		callID := fmt.Sprintf("fc_turn_%04d", turn)
		buf = fmt.Appendf(buf, `,{"type":"reasoning","id":"rs_turn_%04d","summary":[{"type":"summary_text","text":"Inspecting module %d"}],"encrypted_content":"gAAAAABn%s"}`, turn, turn, strings.Repeat("AbCdEf0123456789", 24))
		buf = fmt.Appendf(buf, `,{"type":"function_call","id":"%s","call_id":"%s","name":"exec_command","arguments":"{\"cmd\":\"sed -n '1,120p' file_%d.go\"}"}`, callID, callID, turn)
		buf = fmt.Appendf(buf, `,{"type":"function_call_output","call_id":"%s","output":"%s"}`, callID, codeSample)
		buf = fmt.Appendf(buf, `,{"type":"message","id":"msg_turn_%04d","role":"assistant","content":[{"type":"output_text","text":"Reviewed file_%d.go and noted allocation patterns."}]}`, turn, turn)
	}
	buf = append(buf, `],"tools":[`...)
	for i := 0; i < 12; i++ {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = fmt.Appendf(buf, `{"type":"function","name":"tool_%d","description":"Executes workspace action %d (supports pipes).","parameters":{"type":"object","properties":{"cmd":{"type":"string"},"timeout":{"type":"integer"}},"required":["cmd"]}}`, i, i)
	}
	buf = append(buf, `,{"type":"namespace","name":"image_gen","tools":[{"type":"function","name":"imagegen","description":"Generate image","parameters":{"type":"object","properties":{"prompt":{"type":"string"}},"required":["prompt"]}}]}]`...)
	buf = append(buf, `,"tool_choice":"auto","parallel_tool_calls":true,"reasoning":{"effort":"high","summary":"auto"},"store":false,"stream":true,"include":["reasoning.encrypted_content"],"prompt_cache_key":"sess_0196f1a2-3b4c-7d8e-9f0a-1b2c3d4e5f6a"}`...)
	return buf
}

func benchmarkOpenAICodexForward(b *testing.B, targetBytes int) {
	gin.SetMode(gin.TestMode)
	payload := buildRealisticCodexResponsesPayload(targetBytes)
	upstream := &codexBenchUpstream{
		sseBytes: []byte("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_bench\",\"model\":\"gpt-5.4\",\"output\":[],\"usage\":{\"input_tokens\":1000,\"output_tokens\":20,\"total_tokens\":1020}}}\n\ndata: [DONE]\n\n"),
	}
	cfg := &config.Config{}
	svc := &OpenAIGatewayService{
		cfg:              cfg,
		httpUpstream:     upstream,
		cache:            &stubGatewayCache{},
		openaiWSResolver: NewOpenAIWSProtocolResolver(cfg),
		toolCorrector:    NewCodexToolCorrector(),
	}
	account := &Account{
		ID:          101,
		Name:        "bench-codex-oauth",
		Platform:    PlatformOpenAI,
		Type:        AccountTypeOAuth,
		Concurrency: 10,
		Credentials: map[string]any{
			"access_token":       "oauth-bench-token",
			"chatgpt_account_id": "chatgpt-bench-acct",
		},
		Extra: map[string]any{
			"openai_device_id": "dev-bench-0123456789",
		},
	}

	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
		c.Request.Header.Set("User-Agent", "codex_cli_rs/0.144.1")
		c.Request.Header.Set("originator", "codex_cli_rs")
		c.Request.Header.Set("session_id", "sess_0196f1a2-3b4c-7d8e-9f0a-1b2c3d4e5f6a")
		SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
		MarkOpenAIRequestBodyJSONValidated(c)
		SetOpenAIImageIntentHint(c, false)

		res, err := svc.Forward(context.Background(), c, account, payload)
		if err != nil || res == nil {
			b.Fatalf("Forward failed: res=%v err=%v", res, err)
		}
	}
}

func BenchmarkOpenAICodexForward_2MiB(b *testing.B) {
	benchmarkOpenAICodexForward(b, 2<<20)
}

func BenchmarkOpenAICodexForward_8MiB(b *testing.B) {
	benchmarkOpenAICodexForward(b, 8<<20)
}

func BenchmarkOpenAIResponsesToolSchemasForPlatform_Realistic2MiB(b *testing.B) {
	payload := buildRealisticCodexResponsesPayload(2 << 20)
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, err := sanitizeOpenAIResponsesToolSchemasForPlatform(payload, PlatformOpenAI)
		if err != nil {
			b.Fatalf("sanitize failed: %v", err)
		}
	}
}

func BenchmarkOpenAIResponsesToolSchemasForPlatform_Realistic8MiB(b *testing.B) {
	payload := buildRealisticCodexResponsesPayload(8 << 20)
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, err := sanitizeOpenAIResponsesToolSchemasForPlatform(payload, PlatformOpenAI)
		if err != nil {
			b.Fatalf("sanitize failed: %v", err)
		}
	}
}
func TestApplyCodexOAuthTransformRawFastPath_EquivalenceWithMapPath(t *testing.T) {
	account := &Account{
		ID:       202,
		Name:     "equiv-codex-oauth",
		Platform: PlatformOpenAI,
		Type:     AccountTypeOAuth,
		Credentials: map[string]any{
			"access_token":       "tok",
			"chatgpt_account_id": "acct-1",
		},
		Extra: map[string]any{
			"openai_device_id": "dev-equiv-999",
		},
	}

	cases := []struct {
		name               string
		body               string
		patches            []openAIRequestPatch
		deletePrevRespID   bool
		stripReasonContent bool
		wantHandled        bool
	}{
		{
			name: "typical codex payload with reasoning id middle and first",
			body: `{
				"model": "gpt-5.4",
				"instructions": "You are Codex.",
				"input": [
					{"type":"message","role":"developer","content":[{"type":"input_text","text":"sys"}]},
					{"type":"reasoning","id":"rs_1","summary":[{"type":"summary_text","text":"think"}],"encrypted_content":"enc1"},
					{"id":"rs_2","type":"reasoning","summary":[],"encrypted_content":"enc2"},
					{"type":"reasoning","summary":null,"id":"rs_3","encrypted_content":"enc3","content":[{"type":"reasoning_text","text":"dropme"}]},
					{"type":"function_call","id":"fc_1","call_id":"call_abc","name":"exec_command","arguments":"{\"cmd\":\"ls\"}"},
					{"type":"function_call_output","call_id":"call_abc","output":"file1.go\nfile2.go"},
					{"type":"function_call_output","call_id":"call_orphan","output":"should drop"},
					{"type":"message","id":"msg_1","role":"assistant","content":[{"type":"output_text","text":"done <ok> & good"}]}
				],
				"tools": [
					{"type":"function","name":"exec_command","parameters":{"type":"object","properties":{"cmd":{"type":"string"}}}},
					{"type":"namespace","name":"image_gen","tools":[{"type":"function","name":"imagegen","parameters":{"type":"object"}}]}
				],
				"tool_choice": "auto",
				"reasoning": {"effort": "high"},
				"store": true,
				"stream": false,
				"temperature": 0.5,
				"max_output_tokens": 4096,
				"prompt_cache_key": "sess_equiv_1"
			}`,
			deletePrevRespID:   true,
			stripReasonContent: true,
			wantHandled:        true,
		},
		{
			name: "pre-543 patches model instructions reasoning.effort and previous_response_id strip",
			body: `{
				"model": "gpt-5.4-high",
				"instructions": "   ",
				"previous_response_id": "resp_old_1",
				"reasoning": {"effort": "minimal"},
				"input": [
					{"type":"message","id":"msg_1","role":"user","content":[{"type":"input_text","text":"hi"}]},
					{"type":"function_call_output","call_id":"fc_orphan","output":"drop after prev deleted"}
				]
			}`,
			patches: []openAIRequestPatch{
				{path: "model", value: "gpt-5.4"},
				{path: "instructions", value: "Custom patched instructions."},
				{path: "reasoning.effort", value: "none"},
			},
			deletePrevRespID:   true,
			stripReasonContent: true,
			wantHandled:        true,
		},
		{
			name:        "fallback on role system",
			body:        `{"model":"gpt-5.4","instructions":"ok","input":[{"type":"message","role":"system","content":"be nice"}]}`,
			wantHandled: false,
		},
		{
			name:        "fallback on role tool",
			body:        `{"model":"gpt-5.4","instructions":"ok","input":[{"role":"tool","call_id":"c1","content":"res"}]}`,
			wantHandled: false,
		},
		{
			name:        "fallback on reserved python tool",
			body:        `{"model":"gpt-5.4","instructions":"ok","tools":[{"type":"function","name":"python","parameters":{"type":"object"}}],"input":[{"type":"message","role":"user","content":"hi"}]}`,
			wantHandled: false,
		},
		{
			name:        "fallback on string input",
			body:        `{"model":"gpt-5.4","instructions":"ok","input":"hello world"}`,
			wantHandled: false,
		},
		{
			name:        "fallback on duplicate top-level key",
			body:        `{"model":"gpt-5.4","model":"gpt-5.5","instructions":"ok","input":[]}`,
			wantHandled: false,
		},
		{
			name:        "fallback on non-string message text",
			body:        `{"model":"gpt-5.4","instructions":"ok","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":123}]}]}`,
			wantHandled: false,
		},
		{
			name:        "fallback on web_search_call without declared tool",
			body:        `{"model":"gpt-5.4","instructions":"ok","input":[{"type":"web_search_call","id":"ws_1"}]}`,
			wantHandled: false,
		},
		{
			name:        "fallback on spark model",
			body:        `{"model":"gpt-5.3-codex-spark","instructions":"ok","input":[{"type":"message","role":"user","content":"hi"}]}`,
			wantHandled: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			orig := []byte(tc.body)
			origCopy := append([]byte(nil), orig...)

			rawOut, err := applyCodexOAuthTransformRawFastPath(codexOAuthRawFastPathInput{
				Body:          orig,
				BodyValidated: true,
				Patches:       tc.patches,
				TransformOpts: codexOAuthTransformOptions{
					IsCodexCLI:                          true,
					OmitPromotedSystemMessagesFromInput: true,
				},
				Account:                  account,
				IdentitySource:           account,
				APIKeyID:                 42,
				ClientSessionID:          "sess_equiv_1",
				DeletePreviousResponseID: tc.deletePrevRespID,
				StripReasoningContent:    tc.stripReasonContent,
			})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !bytes.Equal(orig, origCopy) {
				t.Fatalf("input body was mutated!")
			}
			if rawOut.Handled != tc.wantHandled {
				t.Fatalf("Handled=%v, want %v", rawOut.Handled, tc.wantHandled)
			}
			if !tc.wantHandled {
				return
			}

			refBody := append([]byte(nil), origCopy...)
			if tc.stripReasonContent {
				refBody, _, err = normalizeOpenAIResponsesReasoningContentReplay(refBody)
				if err != nil {
					t.Fatalf("ref reasoning replay: %v", err)
				}
				refBody, _, err = sanitizeOpenAIResponsesInputItemIDs(refBody)
				if err != nil {
					t.Fatalf("ref item ids: %v", err)
				}
			}
			var decoded map[string]any
			if err := decodeOpenAIJSONUseNumber(refBody, &decoded); err != nil {
				t.Fatalf("ref decode: %v", err)
			}
			for _, p := range tc.patches {
				if p.delete {
					deleteOpenAIRequestMapPath(decoded, p.path)
				} else {
					setOpenAIRequestMapPath(decoded, p.path, p.value)
				}
			}
			applyCodexOAuthTransformWithOptions(decoded, codexOAuthTransformOptions{
				IsCodexCLI:                          true,
				OmitPromotedSystemMessagesFromInput: true,
			})
			applyCodexClientMetadata(decoded, account)
			applyCodexAccountIdentityClientMetadataMap(decoded, account, 42, "sess_equiv_1")
			if tc.deletePrevRespID {
				delete(decoded, "previous_response_id")
			}
			if inp, ok := decoded["input"].([]any); ok {
				sanitizeOpenAIResponsesOrphanToolOutputs(
					decoded,
					inp,
					strings.TrimSpace(firstNonEmptyString(decoded["previous_response_id"])) != "",
				)
			}
			refJSON, err := marshalOpenAIUpstreamJSON(decoded)
			if err != nil {
				t.Fatalf("ref marshal: %v", err)
			}

			var gotMap, wantMap map[string]any
			if err := decodeOpenAIJSONUseNumber(rawOut.Body, &gotMap); err != nil {
				t.Fatalf("rawOut.Body is not valid JSON: %v\nbody=%s", err, string(rawOut.Body))
			}
			if err := decodeOpenAIJSONUseNumber(refJSON, &wantMap); err != nil {
				t.Fatalf("refJSON decode: %v", err)
			}
			gotCanonical, _ := marshalOpenAIUpstreamJSON(gotMap)
			wantCanonical, _ := marshalOpenAIUpstreamJSON(wantMap)
			if !bytes.Equal(gotCanonical, wantCanonical) {
				t.Fatalf("mismatch between fast path and reference map path:\nGOT:  %s\nWANT: %s", gotCanonical, wantCanonical)
			}
		})
	}
}
