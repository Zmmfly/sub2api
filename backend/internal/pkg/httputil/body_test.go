package httputil

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"net/http"
	"strings"
	"testing"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
)

const samplePayload = `{"model":"gpt-5.5","input":"hi","stream":false}`

func newRequestWithBody(t *testing.T, body []byte, encoding string) *http.Request {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if encoding != "" {
		req.Header.Set("Content-Encoding", encoding)
	}
	req.ContentLength = int64(len(body))
	return req
}

func TestReadRequestBodyWithPrealloc_PassesThroughIdentity(t *testing.T) {
	req := newRequestWithBody(t, []byte(samplePayload), "")
	got, err := ReadRequestBodyWithPrealloc(req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(got) != samplePayload {
		t.Fatalf("body mismatch: got %q", got)
	}
}

func TestReadRequestBodyWithPrealloc_DecodesZstd(t *testing.T) {
	enc, _ := zstd.NewWriter(nil)
	compressed := enc.EncodeAll([]byte(samplePayload), nil)
	_ = enc.Close()

	req := newRequestWithBody(t, compressed, "zstd")
	got, err := ReadRequestBodyWithPrealloc(req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(got) != samplePayload {
		t.Fatalf("body mismatch: got %q", got)
	}
	if req.Header.Get("Content-Encoding") != "" {
		t.Fatalf("Content-Encoding should be cleared after decoding")
	}
	if req.ContentLength != int64(len(samplePayload)) {
		t.Fatalf("ContentLength not updated: %d", req.ContentLength)
	}
}

func TestReadRequestBodyWithPrealloc_DecodesGzip(t *testing.T) {
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write([]byte(samplePayload)); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}

	req := newRequestWithBody(t, buf.Bytes(), "gzip")
	got, err := ReadRequestBodyWithPrealloc(req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(got) != samplePayload {
		t.Fatalf("body mismatch: got %q", got)
	}
}

func TestReadRequestBodyWithPrealloc_DecodesDeflate(t *testing.T) {
	var buf bytes.Buffer
	zw := zlib.NewWriter(&buf)
	if _, err := zw.Write([]byte(samplePayload)); err != nil {
		t.Fatalf("zlib write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zlib close: %v", err)
	}

	req := newRequestWithBody(t, buf.Bytes(), "deflate")
	got, err := ReadRequestBodyWithPrealloc(req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(got) != samplePayload {
		t.Fatalf("body mismatch: got %q", got)
	}
}

func TestReadRequestBodyWithPrealloc_DecodesBrotli(t *testing.T) {
	var buf bytes.Buffer
	bw := brotli.NewWriter(&buf)
	if _, err := bw.Write([]byte(samplePayload)); err != nil {
		t.Fatalf("brotli write: %v", err)
	}
	if err := bw.Close(); err != nil {
		t.Fatalf("brotli close: %v", err)
	}

	req := newRequestWithBody(t, buf.Bytes(), "br")
	got, err := ReadRequestBodyWithPrealloc(req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(got) != samplePayload {
		t.Fatalf("body mismatch: got %q", got)
	}
	if req.Header.Get("Content-Encoding") != "" {
		t.Fatalf("Content-Encoding should be cleared after decoding")
	}
	if req.ContentLength != int64(len(samplePayload)) {
		t.Fatalf("ContentLength not updated: %d", req.ContentLength)
	}
}

func TestReadRequestBodyWithPrealloc_RejectsUnsupportedEncoding(t *testing.T) {
	req := newRequestWithBody(t, []byte(samplePayload), "compress")
	_, err := ReadRequestBodyWithPrealloc(req)
	if err == nil {
		t.Fatal("expected error for unsupported encoding, got nil")
	}
	if !strings.Contains(err.Error(), "compress") {
		t.Fatalf("error should mention encoding, got %v", err)
	}
}

func TestReadRequestBodyWithPrealloc_RejectsCorruptZstd(t *testing.T) {
	req := newRequestWithBody(t, []byte("not actually zstd"), "zstd")
	_, err := ReadRequestBodyWithPrealloc(req)
	if err == nil {
		t.Fatal("expected error for corrupt zstd body, got nil")
	}
}

func TestReadRequestBodyWithPrealloc_NilBody(t *testing.T) {
	req, err := http.NewRequest(http.MethodPost, "/v1/responses", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	got, err := ReadRequestBodyWithPrealloc(req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != nil {
		t.Fatalf("expected nil body, got %q", got)
	}
}

func TestReadRequestBodyWithPrealloc_RespectsIdentityEncoding(t *testing.T) {
	req := newRequestWithBody(t, []byte(samplePayload), "identity")
	got, err := ReadRequestBodyWithPrealloc(req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(got) != samplePayload {
		t.Fatalf("body mismatch: got %q", got)
	}
}
func buildRealisticLenientJSONBenchPayload(targetBytes int, withControlByte bool) []byte {
	buf := make([]byte, 0, targetBytes+4096)
	buf = append(buf, `{"model":"gpt-5.4","instructions":"You are Codex, a coding assistant.","input":[`...)
	chunk := `{"type":"function_call_output","call_id":"call_0001","output":"package main\n\nimport \"fmt\"\n\nfunc main() {\n\t// Realistic Go source code with quotes, escapes \\n, and UTF-8 中文注释\n\tfmt.Println(\"hello world\", nil)\n}\n` + strings.Repeat("func process(x int) int { return x*2 + 1 } // padding line with symbols: (){}[]\\n", 40) + `"}`
	for i := 0; len(buf) < targetBytes; i++ {
		if i > 0 {
			buf = append(buf, ',')
		}
		if withControlByte && i == 10 {
			buf = append(buf, `{"type":"message","role":"user","content":"line1`...)
			buf = append(buf, '\n')
			buf = append(buf, `line2"}`...)
			continue
		}
		buf = append(buf, chunk...)
	}
	buf = append(buf, `],"stream":true,"store":false}`...)
	return buf
}

func TestNormalizeLenientJSONRequestBody_SWAREdgeCases(t *testing.T) {
	cases := []struct {
		name string
		in   []byte
		want []byte
	}{
		{
			name: "whitespace outside strings untouched",
			in:   []byte("{\n\t\"a\":\r\n  \"hello world 0123456789abcdef\",\n\t\"b\": 1\n}\x00\x7f"),
			want: []byte("{\n\t\"a\":\r\n  \"hello world 0123456789abcdef\",\n\t\"b\": 1\n}\x00\x7f"),
		},
		{
			name: "control bytes inside strings at all 8-byte alignments",
			in:   []byte(`{"k":"01234567` + "\x00" + `a` + "\x09" + `bb` + "\x0a" + `ccc` + "\x0d" + `dddd` + "\x1f" + `eeeee` + "\x7f" + `"}`),
			want: []byte(`{"k":"01234567\u0000a\u0009bb\u000accc\u000ddddd\u001feeeee\u007f"}`),
		},
		{
			name: "backslash immediately before raw control byte",
			in:   []byte("{\"k\":\"abc\\\n\"}"),
			want: []byte(`{"k":"abc\\u000a"}`),
		},
		{
			name: "escaped quotes and double backslash before closing quote",
			in:   []byte("{\"a\":\"12345678\\\"still inside\nstill\\\\\"}\n"),
			want: []byte("{\"a\":\"12345678\\\"still inside\\u000astill\\\\\"}\n"),
		},
		{
			name: "utf8 multibyte chars untouched",
			in:   []byte(`{"msg":"中文测试🚀🔥0123456789abcdefghijklmnopqrstuvwxyz"}`),
			want: []byte(`{"msg":"中文测试🚀🔥0123456789abcdefghijklmnopqrstuvwxyz"}`),
		},
		{
			name: "unterminated string ending in backslash",
			in:   []byte(`{"msg":"abc\`),
			want: []byte(`{"msg":"abc\`),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NormalizeLenientJSONRequestBody(tc.in, 0)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !bytes.Equal(got, tc.want) {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}
func BenchmarkNormalizeLenientJSONRequestBody_2MiB(b *testing.B) {
	payload := buildRealisticLenientJSONBenchPayload(2<<20, false)
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := NormalizeLenientJSONRequestBody(payload, 0)
		if err != nil || len(out) != len(payload) {
			b.Fatalf("unexpected result: len=%d err=%v", len(out), err)
		}
	}
}

func BenchmarkNormalizeLenientJSONRequestBody_8MiB(b *testing.B) {
	payload := buildRealisticLenientJSONBenchPayload(8<<20, false)
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := NormalizeLenientJSONRequestBody(payload, 0)
		if err != nil || len(out) != len(payload) {
			b.Fatalf("unexpected result: len=%d err=%v", len(out), err)
		}
	}
}

func BenchmarkNormalizeLenientJSONRequestBody_WithControlByte_2MiB(b *testing.B) {
	payload := buildRealisticLenientJSONBenchPayload(2<<20, true)
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := NormalizeLenientJSONRequestBody(payload, 0)
		if err != nil || len(out) != len(payload)+5 {
			b.Fatalf("unexpected result: len=%d err=%v", len(out), err)
		}
	}
}
