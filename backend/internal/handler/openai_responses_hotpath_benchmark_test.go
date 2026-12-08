//go:build unit

package handler

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

func buildRealisticCodexResponsesPayloadForHandlerBench(targetBytes int) []byte {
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

func benchmarkOpenAIResponsesHandlerIngress(b *testing.B, targetBytes int) {
	gin.SetMode(gin.TestMode)
	payload := buildRealisticCodexResponsesPayloadForHandlerBench(targetBytes)
	h := &OpenAIGatewayHandler{}
	reqLog := zap.NewNop()

	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
		body := payload
		mayEscapeChecked := false
		mayEscape := false
		getMayEscape := func() bool {
			if !mayEscapeChecked {
				mayEscape = service.JSONMayEscapePlainASCII(body)
				mayEscapeChecked = true
			}
			return mayEscape
		}
		var ok bool
		body, _, ok = h.normalizeOpenAIResponsesCompactRequestWithV2Escape(c, reqLog, body, getMayEscape)
		if !ok {
			b.Fatal("compact normalization failed")
		}
		fields := parseOpenAIResponsesIngressFields(body)
		if !fields.ModelValid || !fields.StreamValid {
			b.Fatal("invalid ingress fields")
		}
		if next, changed := normalizeCodexUntrustedContextWithInput(body, fields.Input, getMayEscape); changed {
			body = next
			mayEscapeChecked = false
			fields = parseOpenAIResponsesIngressFields(body)
		}
		if next, changed := normalizeCodexAutomationBootstrapWithInput(body, fields.Input, getMayEscape); changed {
			body = next
			mayEscapeChecked = false
			fields = parseOpenAIResponsesIngressFields(body)
		}
		if next, changed := normalizeCodexDelegationBootstrapWithInput(body, fields.Input, getMayEscape); changed {
			body = next
			mayEscapeChecked = false
			fields = parseOpenAIResponsesIngressFields(body)
		}
		_ = service.IsExplicitImageGenerationIntentFromResults("/v1/responses", fields.Model, fields.Tools, fields.ToolChoice)
		if !h.validateFunctionCallOutputRequestWithInput(c, fields.PreviousResponseID, fields.Input, reqLog) {
			b.Fatal("function_call_output validation failed")
		}
	}
}

func BenchmarkOpenAIResponsesHandlerIngress_2MiB(b *testing.B) {
	benchmarkOpenAIResponsesHandlerIngress(b, 2<<20)
}

func BenchmarkOpenAIResponsesHandlerIngress_8MiB(b *testing.B) {
	benchmarkOpenAIResponsesHandlerIngress(b, 8<<20)
}
