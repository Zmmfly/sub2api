package middleware

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

type benchDiscardResponseWriter struct {
	header http.Header
	code   int
}

func (w *benchDiscardResponseWriter) Header() http.Header {
	return w.header
}

func (w *benchDiscardResponseWriter) Write(p []byte) (int, error) {
	return len(p), nil
}

func (w *benchDiscardResponseWriter) WriteHeader(code int) {
	w.code = code
}

func (w *benchDiscardResponseWriter) Flush() {}

func (w *benchDiscardResponseWriter) reset() {
	clear(w.header)
	w.code = http.StatusOK
}

func BenchmarkResponseCompressNegotiate(b *testing.B) {
	cases := []struct {
		name string
		ae   string
	}{
		{name: "gzip_deflate_br", ae: "gzip, deflate, br"},
		{name: "gzip_deflate_br_zstd", ae: "gzip, deflate, br, zstd"},
		{name: "gzip", ae: "gzip"},
		{name: "empty", ae: ""},
		{name: "qvalues_br_gzip", ae: "br;q=1.0, gzip;q=0.8"},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_ = NegotiateContentEncoding(tc.ae)
			}
		})
	}
}

func BenchmarkResponseCompressSmallJSON(b *testing.B) {
	gin.SetMode(gin.ReleaseMode)
	payload := `{"code":0,"message":"ok","data":{"upload_bytes_per_sec":12345,"download_bytes_per_sec":67890,"active_connections":42,"window_seconds":60,"updated_at":"2026-04-17T12:00:00Z","series":[{"ts":1776427140,"up":1024,"down":4096},{"ts":1776427150,"up":2048,"down":8192},{"ts":1776427160,"up":1536,"down":6144},{"ts":1776427170,"up":2560,"down":9216},{"ts":1776427180,"up":1792,"down":7168},{"ts":1776427190,"up":2304,"down":8704},{"ts":1776427200,"up":1920,"down":7680}]}}`
	payloadBytes := []byte(payload)

	for _, encoding := range []string{"gzip", "br", "deflate"} {
		b.Run(encoding, func(b *testing.B) {
			engine := gin.New()
			engine.Use(ResponseCompress())
			engine.GET("/api/v1/usage/dashboard/upload-rate", func(c *gin.Context) {
				c.Header("Content-Type", "application/json; charset=utf-8")
				_, _ = c.Writer.Write(payloadBytes)
			})

			req := httptest.NewRequest(http.MethodGet, "/api/v1/usage/dashboard/upload-rate", nil)
			req.Header.Set("Accept-Encoding", encoding)
			rw := &benchDiscardResponseWriter{header: make(http.Header, 8)}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rw.reset()
				engine.ServeHTTP(rw, req)
			}
		})
	}
}

func BenchmarkResponseCompressLargeJSON(b *testing.B) {
	gin.SetMode(gin.ReleaseMode)
	item := `{"id":"gpt-5.4-2026-04-01","object":"model","created":1775000000,"owned_by":"openai","permission":[{"id":"modelperm-123456","object":"model_permission","allow_create_engine":false,"allow_sampling":true,"allow_logprobs":true,"allow_search_indices":false,"allow_view":true,"allow_fine_tuning":false,"organization":"*","is_blocking":false}]},`
	payload := `{"object":"list","data":[` + strings.Repeat(item, 440) + `{"id":"end","object":"model"}]}`
	payloadBytes := []byte(payload)

	for _, encoding := range []string{"gzip", "br"} {
		b.Run(encoding, func(b *testing.B) {
			engine := gin.New()
			engine.Use(ResponseCompress())
			engine.GET("/v1/models", func(c *gin.Context) {
				c.Header("Content-Type", "application/json; charset=utf-8")
				_, _ = c.Writer.Write(payloadBytes)
			})

			req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
			req.Header.Set("Accept-Encoding", encoding)
			rw := &benchDiscardResponseWriter{header: make(http.Header, 8)}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rw.reset()
				engine.ServeHTTP(rw, req)
			}
		})
	}
}

func BenchmarkResponseCompressSSEStream(b *testing.B) {
	gin.SetMode(gin.ReleaseMode)
	chunk := `data: {"id":"resp_0123456789abcdef","type":"response.output_text.delta","sequence_number":1,"item_id":"msg_0123456789","output_index":0,"content_index":0,"delta":"Hello world token chunk "}` + "\n\n"

	for _, encoding := range []string{"gzip", "br"} {
		b.Run(encoding, func(b *testing.B) {
			engine := gin.New()
			engine.Use(ResponseCompress())
			engine.POST("/v1/responses", func(c *gin.Context) {
				c.Header("Content-Type", "text/event-stream")
				for j := 0; j < 100; j++ {
					_, _ = c.Writer.WriteString(chunk)
					c.Writer.Flush()
				}
			})

			req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
			req.Header.Set("Accept-Encoding", encoding)
			rw := &benchDiscardResponseWriter{header: make(http.Header, 8)}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rw.reset()
				engine.ServeHTTP(rw, req)
			}
		})
	}
}
