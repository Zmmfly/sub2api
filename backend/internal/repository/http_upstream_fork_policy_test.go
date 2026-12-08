package repository

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pkghttputil "github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/Wei-Shaw/sub2api/internal/pkg/reqcompress"
	"github.com/Wei-Shaw/sub2api/internal/pkg/traffic"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// Run both production transport entry points against a server that changes its
// coding support. In particular, the winning fallback must reach it as plain
// JSON, not merely appear uncompressed to the usage collector.
func TestForkCompressionTransportIdentityAfterRejection(t *testing.T) {
	for _, withTLS := range []bool{false, true} {
		t.Run(fmt.Sprintf("tls=%v", withTLS), func(t *testing.T) {
			const accountID int64 = 1 // lifecycleClient's isolated upstream cache key
			shared := miniredis.RunT(t)
			redisClient := redis.NewClient(&redis.Options{Addr: shared.Addr(), MaxRetries: -1})
			reqcompress.ConfigureRedis(redisClient)
			reqcompress.SyncAccount(accountID, true, time.Time{})
			t.Cleanup(func() {
				reqcompress.ResetAccount(context.Background(), accountID)
				reqcompress.ConfigureRedis(nil)
				require.NoError(t, redisClient.Close())
			})
			body := []byte(`{"input":"` + strings.Repeat("replay intact ", 150) + `","stream":true}`)
			type sample struct {
				coding string
				wire   []byte
			}
			var mu sync.Mutex
			var observed []sample
			var reject atomic.Bool
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				coding := r.Header.Get("Content-Encoding")
				wire, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("read local wire body: %v", err)
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				mu.Lock()
				observed = append(observed, sample{coding: coding, wire: wire})
				mu.Unlock()
				copyReq := r.Clone(r.Context())
				copyReq.Body = io.NopCloser(bytes.NewReader(wire))
				decoded, err := pkghttputil.ReadRequestBodyWithPrealloc(copyReq)
				if err != nil || !bytes.Equal(body, decoded) {
					t.Errorf("received %d decoded bytes, want %d; error: %v", len(decoded), len(body), err)
				}
				if coding != "" && reject.Load() {
					w.WriteHeader(http.StatusBadRequest)
					_, _ = io.WriteString(w, `{"detail":"Bad Request"}`)
					return
				}
				_, _ = io.WriteString(w, `{"ok":true}`)
			}))
			if withTLS {
				srv.StartTLS()
			} else {
				srv.Start()
			}
			t.Cleanup(srv.Close)
			s, do := lifecycleClient(t, srv, withTLS)
			send := func() ([]sample, *traffic.Usage) {
				t.Helper()
				collector := traffic.NewCollector()
				ctx := traffic.WithCollector(t.Context(), collector)
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/backend-api/codex/responses", bytes.NewReader(body))
				require.NoError(t, err)
				req.Header.Set("Content-Type", "application/json")
				resp, err := do(req)
				require.NoError(t, err)
				got, err := io.ReadAll(resp.Body)
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
				require.Equal(t, http.StatusOK, resp.StatusCode)
				require.JSONEq(t, `{"ok":true}`, string(got))
				requireNoUpstreamInFlight(t, s)
				collector.Finalize()
				mu.Lock()
				defer mu.Unlock()
				attempts := observed
				observed = nil
				return attempts, collector.Snapshot()
			}

			attempts, usage := send()
			require.Len(t, attempts, 1)
			require.Equal(t, "br", attempts[0].coding)
			require.NotNil(t, usage)
			require.NotNil(t, usage.Upstream)
			require.NotNil(t, usage.Upstream.Request)
			require.NotNil(t, usage.Upstream.Request.ActualBytes)
			require.NotNil(t, usage.Upstream.Request.OriginalBytes)
			require.True(t, usage.Upstream.Request.Compressed)
			require.EqualValues(t, len(attempts[0].wire), *usage.Upstream.Request.ActualBytes)
			require.EqualValues(t, len(body), *usage.Upstream.Request.OriginalBytes)

			reject.Store(true)
			attempts, usage = send()
			require.Len(t, attempts, 2)
			require.Equal(t, "br", attempts[0].coding)
			require.Empty(t, attempts[1].coding)
			require.Equal(t, body, attempts[1].wire)
			require.NotNil(t, usage)
			require.NotNil(t, usage.Upstream)
			require.NotNil(t, usage.Upstream.Request)
			require.NotNil(t, usage.Upstream.Request.ActualBytes)
			require.NotNil(t, usage.Upstream.Request.OriginalBytes)
			require.False(t, usage.Upstream.Request.Compressed)
			require.EqualValues(t, len(body), *usage.Upstream.Request.ActualBytes)
			require.EqualValues(t, len(body), *usage.Upstream.Request.OriginalBytes)
			const redisKey = "reqcompress:account:1:algorithm"
			pinned, err := shared.Get(redisKey)
			require.NoError(t, err)
			require.Equal(t, "identity", pinned)
			require.Greater(t, shared.TTL(redisKey), 29*time.Minute)
			require.LessOrEqual(t, shared.TTL(redisKey), 30*time.Minute)

			attempts, _ = send()
			require.Len(t, attempts, 1)
			require.Empty(t, attempts[0].coding, "a pinned account must not send another compressed trial")
			require.Equal(t, body, attempts[0].wire)
		})
	}
}
