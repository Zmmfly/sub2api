package middleware

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/compresslevel"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func compressedResponseWithGzipLevel(t *testing.T, level int, calls *atomic.Int32) *httptest.ResponseRecorder {
	t.Helper()
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	provider := compresslevel.ProviderFunc(func(context.Context) compresslevel.Settings {
		if calls != nil {
			calls.Add(1)
		}
		levels := compresslevel.Default()
		levels.Gzip = level
		return levels
	})
	engine.Use(ResponseCompress(provider))
	payload := strings.Repeat("response-compression-level-payload-", 4096)
	engine.GET("/payload", func(c *gin.Context) { c.String(http.StatusOK, payload) })
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/payload", nil)
	request.Header.Set("Accept-Encoding", "gzip")
	engine.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code)
	reader, err := gzip.NewReader(bytes.NewReader(recorder.Body.Bytes()))
	require.NoError(t, err)
	decoded, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	require.Equal(t, payload, string(decoded))
	return recorder
}

func TestResponseCompressUsesConfiguredGzipLevel(t *testing.T) {
	var levelZeroCalls, levelNineCalls atomic.Int32
	levelZero := compressedResponseWithGzipLevel(t, 0, &levelZeroCalls)
	levelNine := compressedResponseWithGzipLevel(t, 9, &levelNineCalls)
	require.Greater(t, levelZero.Body.Len(), levelNine.Body.Len())
	require.Equal(t, int32(1), levelZeroCalls.Load())
	require.Equal(t, int32(1), levelNineCalls.Load())
}

func TestNewCompressorWithLevelsUsesDeflateLevel(t *testing.T) {
	payload := bytes.Repeat([]byte("response-deflate-level-payload-"), 4096)
	levels := compresslevel.Default()
	levels.Deflate = 0
	var fast bytes.Buffer
	compressor, err := newCompressorWithLevels(&fast, "deflate", levels)
	require.NoError(t, err)
	_, err = compressor.Write(payload)
	require.NoError(t, err)
	require.NoError(t, compressor.Close())

	levels.Deflate = 9
	var best bytes.Buffer
	compressor, err = newCompressorWithLevels(&best, "deflate", levels)
	require.NoError(t, err)
	_, err = compressor.Write(payload)
	require.NoError(t, err)
	require.NoError(t, compressor.Close())
	require.Greater(t, fast.Len(), best.Len())

	reader, err := zlib.NewReader(bytes.NewReader(best.Bytes()))
	require.NoError(t, err)
	decoded, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	require.Equal(t, payload, decoded)
}

func TestResponseCompressSkipsLevelLookupWithoutCompression(t *testing.T) {
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	var calls atomic.Int32
	provider := compresslevel.ProviderFunc(func(context.Context) compresslevel.Settings {
		calls.Add(1)
		return compresslevel.Default()
	})
	engine.Use(ResponseCompress(provider))
	engine.GET("/payload", func(c *gin.Context) { c.String(http.StatusOK, "plain") })
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/payload", nil)
	engine.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code)
	require.Zero(t, calls.Load())
}

func TestResponseCompressUsesConfiguredBrotliLevelAcrossPoolReuse(t *testing.T) {
	payload := strings.Repeat("response-brotli-level-payload-0123456789-", 2048)

	runBrotli := func(level int) int {
		gin.SetMode(gin.TestMode)
		engine := gin.New()
		provider := compresslevel.ProviderFunc(func(context.Context) compresslevel.Settings {
			levels := compresslevel.Default()
			levels.Brotli = level
			return levels
		})
		engine.Use(ResponseCompress(provider))
		engine.GET("/payload", func(c *gin.Context) { c.String(http.StatusOK, payload) })

		var lastSize int
		// Run multiple times so the second and third requests reuse the pooled brotli.Writer.
		for i := 0; i < 3; i++ {
			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodGet, "/payload", nil)
			request.Header.Set("Accept-Encoding", "br")
			engine.ServeHTTP(recorder, request)
			require.Equal(t, http.StatusOK, recorder.Code)
			require.Equal(t, "br", recorder.Header().Get("Content-Encoding"))
			require.Equal(t, payload, decompressCompressedBody(t, "br", recorder.Body.Bytes()))
			lastSize = recorder.Body.Len()
		}
		return lastSize
	}

	sizeLevelZero := runBrotli(0)
	sizeLevelNine := runBrotli(9)
	require.Greater(t, sizeLevelZero, sizeLevelNine, "pooled brotli writer must preserve configured Quality across Reset")
}

func TestResponseCompressConcurrentPoolReuseProducesIndependentStreams(t *testing.T) {
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.Use(ResponseCompress())
	engine.GET("/echo", func(c *gin.Context) {
		id := c.Query("id")
		body := strings.Repeat("payload-"+id+"-", 64)
		_, _ = c.Writer.WriteString(body)
		c.Writer.Flush()
		// Second Flush without new data should be a safe no-op for the compressor.
		c.Writer.Flush()
	})

	for _, encoding := range []string{"br", "gzip", "deflate"} {
		t.Run(encoding, func(t *testing.T) {
			const workers = 8
			const iterations = 16
			errCh := make(chan error, workers*iterations)
			var wg sync.WaitGroup
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(workerID int) {
					defer wg.Done()
					for i := 0; i < iterations; i++ {
						id := strconv.Itoa(workerID) + "-" + strconv.Itoa(i)
						want := strings.Repeat("payload-"+id+"-", 64)
						recorder := httptest.NewRecorder()
						req := httptest.NewRequest(http.MethodGet, "/echo?id="+id, nil)
						req.Header.Set("Accept-Encoding", encoding)
						engine.ServeHTTP(recorder, req)
						if recorder.Code != http.StatusOK {
							errCh <- fmt.Errorf("status=%d", recorder.Code)
							return
						}
						if got := recorder.Header().Get("Content-Encoding"); got != encoding {
							errCh <- fmt.Errorf("Content-Encoding=%q want %q", got, encoding)
							return
						}
						if got := decompressCompressedBody(t, encoding, recorder.Body.Bytes()); got != want {
							errCh <- fmt.Errorf("body mismatch for id=%s", id)
							return
						}
					}
				}(w)
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatal(err)
			}
		})
	}
}
