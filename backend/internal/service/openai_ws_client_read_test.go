package service

import (
	"bufio"
	"bytes"
	"compress/flate"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestReadOpenAIWSClientMessage_ControlCloseFrames(t *testing.T) {
	tests := []struct {
		name          string
		timeout       time.Duration
		timeoutStatus coderws.StatusCode
		timeoutReason string
		cancelCause   error
		wantStatus    coderws.StatusCode
		wantReason    string
		wantIdleClose bool
	}{
		{
			name:          "inter-turn idle sends normal close",
			timeout:       25 * time.Millisecond,
			timeoutStatus: coderws.StatusNormalClosure,
			timeoutReason: "websocket idle timeout",
			wantStatus:    coderws.StatusNormalClosure,
			wantReason:    "websocket idle timeout",
			wantIdleClose: true,
		},
		{
			name:          "first message timeout sends policy close",
			timeout:       25 * time.Millisecond,
			timeoutStatus: coderws.StatusPolicyViolation,
			timeoutReason: "missing first response.create message",
			wantStatus:    coderws.StatusPolicyViolation,
			wantReason:    "missing first response.create message",
		},
		{
			name:        "lease loss sends retry close",
			cancelCause: ErrOpenAIWSIngressLeaseLost,
			wantStatus:  coderws.StatusTryAgainLater,
			wantReason:  "websocket ingress capacity lease lost; please reconnect",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			controlCtx, cancelControl := context.WithCancelCause(context.Background())
			defer cancelControl(context.Canceled)
			serverResult := make(chan error, 1)
			readStarted := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := coderws.Accept(w, r, nil)
				if err != nil {
					serverResult <- err
					return
				}
				defer func() { _ = conn.CloseNow() }()
				close(readStarted)
				_, _, err = ReadOpenAIWSClientMessage(
					controlCtx,
					conn,
					tt.timeout,
					tt.timeoutStatus,
					tt.timeoutReason,
				)
				serverResult <- err
			}))
			defer server.Close()

			dialCtx, cancelDial := context.WithTimeout(context.Background(), time.Second)
			clientConn, _, err := coderws.Dial(dialCtx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
			cancelDial()
			require.NoError(t, err)
			defer func() { _ = clientConn.CloseNow() }()
			<-readStarted
			if tt.cancelCause != nil {
				cancelControl(tt.cancelCause)
			}

			readCtx, cancelRead := context.WithTimeout(context.Background(), time.Second)
			_, _, err = clientConn.Read(readCtx)
			cancelRead()
			var clientClose coderws.CloseError
			require.ErrorAs(t, err, &clientClose)
			require.Equal(t, tt.wantStatus, clientClose.Code)
			require.Equal(t, tt.wantReason, clientClose.Reason)

			select {
			case serverErr := <-serverResult:
				var closeErr *OpenAIWSClientCloseError
				require.ErrorAs(t, serverErr, &closeErr)
				require.Equal(t, tt.wantStatus, closeErr.StatusCode())
				require.Equal(t, tt.wantReason, closeErr.Reason())
				// Only the idle close is a normal session end for connection-exit logs.
				require.Equal(t, tt.wantIdleClose, isOpenAIWSIngressIdleClose(serverErr))
			case <-time.After(time.Second):
				t.Fatal("server read goroutine did not exit after close handshake")
			}
		})
	}
}

func TestReadOpenAIWSClientMessage_ParentCancellationStillJoinsRead(t *testing.T) {
	controlCtx, cancelControl := context.WithCancelCause(context.Background())
	serverResult := make(chan error, 1)
	readStarted := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			serverResult <- err
			return
		}
		defer func() { _ = conn.CloseNow() }()
		close(readStarted)
		_, _, err = ReadOpenAIWSClientMessage(controlCtx, conn, 0, 0, "")
		serverResult <- err
	}))
	defer server.Close()

	dialCtx, cancelDial := context.WithTimeout(context.Background(), time.Second)
	clientConn, _, err := coderws.Dial(dialCtx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	cancelDial()
	require.NoError(t, err)
	defer func() { _ = clientConn.CloseNow() }()
	<-readStarted
	cancelControl(errors.New("server shutting down"))
	readCtx, cancelRead := context.WithTimeout(context.Background(), time.Second)
	_, _, err = clientConn.Read(readCtx)
	cancelRead()
	var clientClose coderws.CloseError
	require.ErrorAs(t, err, &clientClose)
	require.Equal(t, coderws.StatusGoingAway, clientClose.Code)
	require.Equal(t, "websocket request canceled", clientClose.Reason)

	select {
	case <-serverResult:
	case <-time.After(time.Second):
		t.Fatal("server read goroutine leaked after parent cancellation")
	}
}

func dialRawWebSocketForReadTest(t *testing.T, server *httptest.Server, extraHeaders string) (net.Conn, *bufio.Reader, *http.Response) {
	t.Helper()
	addr := server.Listener.Addr().String()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))

	reqText := fmt.Sprintf(
		"GET / HTTP/1.1\r\nHost: %s\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n%s\r\n",
		addr,
		extraHeaders,
	)
	_, err = conn.Write([]byte(reqText))
	require.NoError(t, err)
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, &http.Request{Method: http.MethodGet})
	require.NoError(t, err)
	require.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)
	return conn, reader, resp
}

func makeCompressedWSFrameBytes(t *testing.T, payload []byte, maskKey [4]byte) (header []byte, maskedPayload []byte) {
	t.Helper()
	var buf bytes.Buffer
	w, err := flate.NewWriter(&buf, flate.DefaultCompression)
	require.NoError(t, err)
	_, err = w.Write(payload)
	require.NoError(t, err)
	require.NoError(t, w.Flush())
	require.NoError(t, w.Close())
	compressed := buf.Bytes()
	if len(compressed) >= 4 && bytes.Equal(compressed[len(compressed)-4:], []byte{0x00, 0x00, 0xff, 0xff}) {
		compressed = compressed[:len(compressed)-4]
	}

	header = make([]byte, 0, 14)
	header = append(header, 0x80|0x40|0x01) // FIN=1, RSV1=1 (compressed), opcode=text
	n := len(compressed)
	switch {
	case n <= 125:
		header = append(header, 0x80|byte(n))
	case n <= 65535:
		header = append(header, 0x80|126)
		var ext [2]byte
		binary.BigEndian.PutUint16(ext[:], uint16(n))
		header = append(header, ext[:]...)
	default:
		header = append(header, 0x80|127)
		var ext [8]byte
		binary.BigEndian.PutUint64(ext[:], uint64(n))
		header = append(header, ext[:]...)
	}
	header = append(header, maskKey[:]...)

	maskedPayload = make([]byte, len(compressed))
	for i, b := range compressed {
		maskedPayload[i] = b ^ maskKey[i%4]
	}
	return header, maskedPayload
}

func TestReadOpenAIWSClientMessage_FlateMidFrameDisconnectNormalization(t *testing.T) {
	// Generate incompressible-enough valid text so compressed payload is > 4096 bytes.
	plain := make([]byte, 8192)
	var state uint32 = 0x12345678
	for i := range plain {
		state = state*1664525 + 1013904223
		plain[i] = byte('a' + (state>>24)%26)
	}
	maskKey := [4]byte{0x5A, 0xA5, 0x3C, 0xC3}
	header, maskedPayload := makeCompressedWSFrameBytes(t, plain, maskKey)
	require.Greater(t, len(maskedPayload), 4096)

	t.Run("raw_coder_websocket_reproduces_flate_corrupt_input_on_mid_frame_disconnect", func(t *testing.T) {
		serverErrCh := make(chan error, 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := coderws.Accept(w, r, &coderws.AcceptOptions{
				CompressionMode: coderws.CompressionContextTakeover,
			})
			if err != nil {
				serverErrCh <- err
				return
			}
			defer func() { _ = conn.CloseNow() }()
			_, _, err = conn.Read(context.Background())
			serverErrCh <- err
		}))
		defer server.Close()

		tcpConn, _, resp := dialRawWebSocketForReadTest(t, server, "Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits\r\n")
		require.Contains(t, resp.Header.Get("Sec-WebSocket-Extensions"), "permessage-deflate")
		_, err := tcpConn.Write(append(append([]byte(nil), header...), maskedPayload[:512]...))
		require.NoError(t, err)
		require.NoError(t, tcpConn.Close())

		select {
		case readErr := <-serverErrCh:
			var corruptErr flate.CorruptInputError
			require.ErrorAs(t, readErr, &corruptErr, "raw coder/websocket v1.8.14 should surface flate.CorruptInputError on mid-frame disconnect; got: %v", readErr)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for raw server read error")
		}
	})

	t.Run("metered_read_normalizes_mid_frame_disconnect_to_unexpected_eof", func(t *testing.T) {
		gin.SetMode(gin.TestMode)
		serverErrCh := make(chan error, 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			meter := NewOpenAIWSClientTraffic()
			defer meter.Close()
			ginCtx, _ := gin.CreateTestContext(w)
			ginCtx.Request = r
			conn, err := coderws.Accept(meter.WrapResponseWriter(ginCtx.Writer), r, &coderws.AcceptOptions{
				CompressionMode: coderws.CompressionContextTakeover,
			})
			if err != nil {
				serverErrCh <- err
				return
			}
			defer func() { _ = conn.CloseNow() }()
			_, _, err = meter.ReadClientMessage(context.Background(), conn, 3*time.Second, coderws.StatusPolicyViolation, "missing first response.create message")
			serverErrCh <- err
		}))
		defer server.Close()

		tcpConn, _, resp := dialRawWebSocketForReadTest(t, server, "Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits\r\n")
		require.Contains(t, resp.Header.Get("Sec-WebSocket-Extensions"), "permessage-deflate")
		_, err := tcpConn.Write(append(append([]byte(nil), header...), maskedPayload[:512]...))
		require.NoError(t, err)
		require.NoError(t, tcpConn.Close())

		select {
		case readErr := <-serverErrCh:
			require.ErrorIs(t, readErr, io.ErrUnexpectedEOF, "metered read should normalize mid-frame disconnect to io.ErrUnexpectedEOF; got: %v", readErr)
			var corruptErr flate.CorruptInputError
			require.False(t, errors.As(readErr, &corruptErr), "normalized disconnect error must not masquerade as flate.CorruptInputError; got: %v", readErr)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for metered server read error")
		}
	})

	t.Run("metered_read_preserves_genuine_flate_corrupt_input_on_open_socket", func(t *testing.T) {
		gin.SetMode(gin.TestMode)
		serverErrCh := make(chan error, 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			meter := NewOpenAIWSClientTraffic()
			defer meter.Close()
			ginCtx, _ := gin.CreateTestContext(w)
			ginCtx.Request = r
			conn, err := coderws.Accept(meter.WrapResponseWriter(ginCtx.Writer), r, &coderws.AcceptOptions{
				CompressionMode: coderws.CompressionContextTakeover,
			})
			if err != nil {
				serverErrCh <- err
				return
			}
			defer func() { _ = conn.CloseNow() }()
			_, _, err = meter.ReadClientMessage(context.Background(), conn, 3*time.Second, coderws.StatusPolicyViolation, "missing first response.create message")
			serverErrCh <- err
		}))
		defer server.Close()

		tcpConn, _, resp := dialRawWebSocketForReadTest(t, server, "Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits\r\n")
		require.Contains(t, resp.Header.Get("Sec-WebSocket-Extensions"), "permessage-deflate")

		// Build a complete masked compressed frame whose unmasked bytes (0xFF...) have reserved deflate BTYPE=11.
		corruptRaw := bytes.Repeat([]byte{0xFF}, 64)
		corruptMask := [4]byte{0x11, 0x22, 0x33, 0x44}
		frame := make([]byte, 0, 6+len(corruptRaw))
		frame = append(frame, 0x80|0x40|0x01, 0x80|byte(len(corruptRaw)))
		frame = append(frame, corruptMask[:]...)
		for i, b := range corruptRaw {
			frame = append(frame, b^corruptMask[i%4])
		}
		_, err := tcpConn.Write(frame)
		require.NoError(t, err)
		// Keep tcpConn open while the server reads and decompresses the complete frame.

		select {
		case readErr := <-serverErrCh:
			var corruptErr flate.CorruptInputError
			require.ErrorAs(t, readErr, &corruptErr, "genuine corrupt deflate frame on an open socket must preserve flate.CorruptInputError; got: %v", readErr)
			require.False(t, errors.Is(readErr, io.ErrUnexpectedEOF))
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for genuine corrupt deflate error")
		}
	})
}

func readRawWSCloseFrame(t *testing.T, reader *bufio.Reader) coderws.StatusCode {
	t.Helper()
	var hdr [2]byte
	_, err := io.ReadFull(reader, hdr[:])
	require.NoError(t, err)
	require.Equal(t, byte(0x88), hdr[0], "expected WebSocket close frame")
	payloadLen := int(hdr[1] & 0x7f)
	payload := make([]byte, payloadLen)
	_, err = io.ReadFull(reader, payload)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(payload), 2)
	return coderws.StatusCode(binary.BigEndian.Uint16(payload[:2]))
}

func makeMaskedTextFrameBytes(payload []byte, maskKey [4]byte) (header []byte, maskedPayload []byte) {
	header = make([]byte, 0, 14)
	header = append(header, 0x81) // FIN=1, opcode=text
	n := len(payload)
	switch {
	case n <= 125:
		header = append(header, 0x80|byte(n))
	case n <= 65535:
		header = append(header, 0x80|126)
		var ext [2]byte
		binary.BigEndian.PutUint16(ext[:], uint16(n))
		header = append(header, ext[:]...)
	default:
		header = append(header, 0x80|127)
		var ext [8]byte
		binary.BigEndian.PutUint64(ext[:], uint64(n))
		header = append(header, ext[:]...)
	}
	header = append(header, maskKey[:]...)
	maskedPayload = make([]byte, n)
	for i, b := range payload {
		maskedPayload[i] = b ^ maskKey[i%4]
	}
	return header, maskedPayload
}

func TestReadOpenAIWSClientMessage_UnthrottledActiveUploadIdleClock(t *testing.T) {
	gin.SetMode(gin.TestMode)
	origMaxTotal := openAIWSUnthrottledUploadMaxTotal
	openAIWSUnthrottledUploadMaxTotal = func(time.Duration) time.Duration { return 320 * time.Millisecond }
	t.Cleanup(func() { openAIWSUnthrottledUploadMaxTotal = origMaxTotal })

	const idleTimeout = 90 * time.Millisecond

	t.Run("pure_idle_client_times_out_at_idle_timeout", func(t *testing.T) {
		serverErrCh := make(chan error, 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			meter := NewOpenAIWSClientTraffic()
			defer meter.Close()
			ginCtx, _ := gin.CreateTestContext(w)
			ginCtx.Request = r
			conn, err := coderws.Accept(meter.WrapResponseWriter(ginCtx.Writer), r, nil)
			if err != nil {
				serverErrCh <- err
				return
			}
			defer func() { _ = conn.CloseNow() }()
			_, _, err = meter.ReadClientMessage(context.Background(), conn, idleTimeout, coderws.StatusPolicyViolation, "missing first response.create message")
			serverErrCh <- err
		}))
		defer server.Close()

		tcpConn, reader, _ := dialRawWebSocketForReadTest(t, server, "")
		start := time.Now()
		gotCode := readRawWSCloseFrame(t, reader)
		elapsed := time.Since(start)
		_ = tcpConn.Close()
		require.Equal(t, coderws.StatusPolicyViolation, gotCode)
		require.GreaterOrEqual(t, elapsed, idleTimeout-25*time.Millisecond)
		require.Less(t, elapsed, 260*time.Millisecond)

		select {
		case err := <-serverErrCh:
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.ErrorContains(t, err, "missing first response.create message")
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for idle timeout")
		}
	})

	t.Run("active_slow_upload_past_idle_timeout_succeeds", func(t *testing.T) {
		wantPayload := []byte(`{"type":"response.create","model":"gpt-5","input":"slow upload chunks across idle boundary"}`)
		type readOutcome struct {
			payload []byte
			err     error
		}
		serverResCh := make(chan readOutcome, 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			meter := NewOpenAIWSClientTraffic()
			defer meter.Close()
			ginCtx, _ := gin.CreateTestContext(w)
			ginCtx.Request = r
			conn, err := coderws.Accept(meter.WrapResponseWriter(ginCtx.Writer), r, nil)
			if err != nil {
				serverResCh <- readOutcome{err: err}
				return
			}
			defer func() { _ = conn.CloseNow() }()
			_, payload, err := meter.ReadClientMessage(context.Background(), conn, idleTimeout, coderws.StatusPolicyViolation, "missing first response.create message")
			serverResCh <- readOutcome{payload: payload, err: err}
		}))
		defer server.Close()

		tcpConn, _, _ := dialRawWebSocketForReadTest(t, server, "")
		header, masked := makeMaskedTextFrameBytes(wantPayload, [4]byte{0x12, 0x34, 0x56, 0x78})
		_, err := tcpConn.Write(header)
		require.NoError(t, err)

		// Send 5 chunks spaced 45ms apart (~180ms total = 2*idleTimeout < 320ms ceiling).
		chunks := 5
		chunkSize := (len(masked) + chunks - 1) / chunks
		for i := 0; i < len(masked); i += chunkSize {
			if i > 0 {
				time.Sleep(idleTimeout / 2)
			}
			end := i + chunkSize
			if end > len(masked) {
				end = len(masked)
			}
			_, err = tcpConn.Write(masked[i:end])
			require.NoError(t, err)
		}

		select {
		case out := <-serverResCh:
			require.NoError(t, out.err)
			require.Equal(t, wantPayload, out.payload)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for slow upload to complete")
		}
	})

	t.Run("slowloris_trickle_past_total_ceiling_times_out", func(t *testing.T) {
		serverErrCh := make(chan error, 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			meter := NewOpenAIWSClientTraffic()
			defer meter.Close()
			ginCtx, _ := gin.CreateTestContext(w)
			ginCtx.Request = r
			conn, err := coderws.Accept(meter.WrapResponseWriter(ginCtx.Writer), r, nil)
			if err != nil {
				serverErrCh <- err
				return
			}
			defer func() { _ = conn.CloseNow() }()
			_, _, err = meter.ReadClientMessage(context.Background(), conn, idleTimeout, coderws.StatusPolicyViolation, "missing first response.create message")
			serverErrCh <- err
		}))
		defer server.Close()

		tcpConn, reader, _ := dialRawWebSocketForReadTest(t, server, "")
		// Declare a 100-byte masked text frame and trickle 1 byte every 35ms.
		_, err := tcpConn.Write([]byte{0x81, 0x80 | 100, 1, 2, 3, 4})
		require.NoError(t, err)

		stopTrickle := make(chan struct{})
		trickleDone := make(chan struct{})
		go func() {
			defer close(trickleDone)
			ticker := time.NewTicker(35 * time.Millisecond)
			defer ticker.Stop()
			for i := 0; i < 99; i++ {
				select {
				case <-stopTrickle:
					return
				case <-ticker.C:
					if _, wErr := tcpConn.Write([]byte{0x44}); wErr != nil {
						return
					}
				}
			}
		}()
		defer func() {
			close(stopTrickle)
			<-trickleDone
		}()

		start := time.Now()
		gotCode := readRawWSCloseFrame(t, reader)
		elapsed := time.Since(start)
		_ = tcpConn.Close()
		require.Equal(t, coderws.StatusPolicyViolation, gotCode)
		require.GreaterOrEqual(t, elapsed, 260*time.Millisecond)
		require.Less(t, elapsed, 700*time.Millisecond)

		select {
		case err := <-serverErrCh:
			require.ErrorIs(t, err, context.DeadlineExceeded)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for slowloris total ceiling termination")
		}
	})

	t.Run("previous_turn_payload_does_not_carry_over_to_idle_next_turn", func(t *testing.T) {
		turn2ErrCh := make(chan error, 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			meter := NewOpenAIWSClientTraffic()
			defer meter.Close()
			ginCtx, _ := gin.CreateTestContext(w)
			ginCtx.Request = r
			conn, err := coderws.Accept(meter.WrapResponseWriter(ginCtx.Writer), r, nil)
			if err != nil {
				turn2ErrCh <- err
				return
			}
			defer func() { _ = conn.CloseNow() }()
			_, _, err = meter.ReadClientMessage(context.Background(), conn, time.Second, coderws.StatusPolicyViolation, "missing first response.create message")
			if err != nil {
				turn2ErrCh <- err
				return
			}
			// Turn 2 is completely idle and must expire at idleTimeout.
			_, _, err = meter.ReadClientMessage(context.Background(), conn, idleTimeout, coderws.StatusNormalClosure, "websocket idle timeout")
			turn2ErrCh <- err
		}))
		defer server.Close()

		tcpConn, reader, _ := dialRawWebSocketForReadTest(t, server, "")
		header, masked := makeMaskedTextFrameBytes([]byte(`{"type":"response.create","model":"gpt-5"}`), [4]byte{1, 2, 3, 4})
		_, err := tcpConn.Write(append(header, masked...))
		require.NoError(t, err)

		start := time.Now()
		gotCode := readRawWSCloseFrame(t, reader)
		elapsed := time.Since(start)
		_ = tcpConn.Close()
		require.Equal(t, coderws.StatusNormalClosure, gotCode)
		require.Less(t, elapsed, 260*time.Millisecond)

		select {
		case err := <-turn2ErrCh:
			require.ErrorIs(t, err, context.DeadlineExceeded)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for turn 2 idle timeout")
		}
	})
}
