//go:build unit

package middleware

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/uploadrate"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func uploadWireMeter(t *testing.T, client *redis.Client) *uploadrate.Meter {
	t.Helper()
	meter := uploadrate.NewMeter(client)
	t.Cleanup(meter.Close)
	return meter
}

// The reported rate is the mean over three seconds. Comparing the exact
// byte count catches double charging on preread or on the downstream write.
func requireRecentUploadBytes(t *testing.T, meter *uploadrate.Meter, userID int64, want int) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		rates, err := meter.Rates(t.Context(), []int64{userID})
		require.NoError(c, err)
		require.InDelta(c, float64(want), rates[userID]*375_000, 0.01)
	}, 2*time.Second, 25*time.Millisecond)
}

func TestLiveUploadMeterHTTPCompressedSSEAndModelPreread(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(strconv.FormatBool(enabled), func(t *testing.T) {
			client := uploadRedisClient(t, miniredis.RunT(t))
			meter := uploadWireMeter(t, client)
			settings := map[string]string{service.SettingKeyRequestThrottleEnabled: strconv.FormatBool(enabled)}
			server := newUploadHTTPServer(t, client, meter, settings, service.User{}, time.Second, true)
			json := `{"model":"secondary","contents":["` + strings.Repeat("content", 10_000) + `"]}`
			var wire bytes.Buffer
			compress := gzip.NewWriter(&wire)
			_, err := io.WriteString(compress, json)
			require.NoError(t, err)
			require.NoError(t, compress.Close())
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+uploadGooglePath, bytes.NewReader(wire.Bytes()))
			require.NoError(t, err)
			req.Header.Set("X-Goog-Api-Key", "second-key")
			req.Header.Set("Content-Encoding", "gzip")
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Accept", "text/event-stream")
			resp, err := server.Client().Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			n, err := io.Copy(io.Discard, resp.Body)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.StatusCode)
			require.Equal(t, 2, resp.ProtoMajor)
			require.Equal(t, "7", resp.Header.Get("X-Group"))
			require.Equal(t, strconv.Itoa(len(json)), resp.Header.Get("X-Upload-Bytes"))
			require.Greater(t, n, int64(uploadSSESize))
			requireRecentUploadBytes(t, meter, 3, wire.Len())
		})
	}
}

func TestLiveUploadMeterSeesSourceBeforePacingOrCompletion(t *testing.T) {
	client := uploadRedisClient(t, miniredis.RunT(t))
	meter := uploadWireMeter(t, client)
	settings := map[string]string{service.SettingKeyRequestThrottleEnabled: "true"}
	server := newUploadHTTPServer(t, client, meter, settings, service.User{}, 2*time.Second, false)
	// Place the first actual byte behind a long queue. It should already
	// appear in telemetry even though the handler cannot consume it yet.
	require.NoError(t, client.Set(t.Context(), "upload:clock:3", time.Now().Add(4*time.Second).UnixMicro(), 5*time.Second).Err())
	conn, err := net.DialTimeout("tcp", server.Listener.Addr().String(), time.Second)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetDeadline(time.Now().Add(6*time.Second)))
	_, err = fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: localhost\r\nx-api-key: primary-key\r\nContent-Length: 2000\r\n\r\n%s", uploadChatPath, strings.Repeat("x", 1000))
	require.NoError(t, err)
	requireRecentUploadBytes(t, meter, 3, 1)
}

func TestLiveUploadMeterWebSocketPipelinedFirstFrameAndLaterFrame(t *testing.T) {
	client := uploadRedisClient(t, miniredis.RunT(t))
	meter := uploadWireMeter(t, client)
	server := wsThrottleConfiguredServer(t, client, meter, nil, true, 0, func() (int, int) { return 2, 2 })
	frame := []byte{0x81, 0x81, 1, 2, 3, 4, 'x' ^ 1}
	conn, reader := wsThrottleRawDial(t, server, "h2c, websocket", frame)
	readEcho := func() {
		t.Helper()
		var echo [3]byte
		_, err := io.ReadFull(reader, echo[:])
		require.NoError(t, err)
		require.Equal(t, [3]byte{0x81, 1, 'x'}, echo)
	}
	readEcho()
	_, err := conn.Write(frame)
	require.NoError(t, err)
	readEcho()
	requireRecentUploadBytes(t, meter, 72, 2*len(frame))
}

func TestLiveUploadMeterFailureDoesNotRejectUnthrottledRequest(t *testing.T) {
	down := miniredis.RunT(t)
	client := uploadRedisClient(t, down)
	meter := uploadWireMeter(t, client)
	down.Close()
	server := newUploadHTTPServer(t, client, meter, nil, service.User{}, time.Second, false)
	result := postUpload(t.Context(), server, uploadChatPath, "primary-key", `{"model":"secondary","messages":["sample"]}`, false)
	require.NoError(t, result.err)
	require.Equal(t, http.StatusNoContent, result.status)
}
