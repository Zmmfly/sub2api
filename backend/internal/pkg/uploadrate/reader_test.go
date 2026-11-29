package uploadrate

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// A dedicated Redis address runs the same cases against a live coordinator.
// By default each case owns its own in-process Redis server.
func coordinator(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("SUB2API_TEST_UPLOAD_REDIS_ADDR")
	if addr == "" {
		addr = miniredis.RunT(t).Addr()
	}
	return coordinatorClient(t, addr)
}

func coordinatorClient(t *testing.T, addr string) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1})
	t.Cleanup(func() { _ = client.Close() })
	require.NoError(t, client.Ping(t.Context()).Err())
	return client
}

func fixed(r Rates) func(context.Context) Rates {
	return func(context.Context) Rates { return r }
}

func TestConcurrentReadersShareUserClockAcrossClients(t *testing.T) {
	const size = 48_000
	const readers = 8
	first := coordinator(t)
	second := coordinatorClient(t, first.Options().Addr)
	payload := bytes.Repeat([]byte("u"), size)
	userID := time.Now().UnixNano()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	start := make(chan struct{})
	type result struct {
		body []byte
		err  error
	}
	done := make(chan result, readers)
	for i := range readers {
		client := []*redis.Client{first, second}[i%2]
		length := int64(size)
		if i%2 != 0 {
			length = -1
		}
		r := NewReader(ctx, bytes.NewReader(payload), client, userID, length, fixed(Rates{RequestMbps: 100, UserMbps: 2}), nil, nil)
		go func() {
			<-start
			b, err := io.ReadAll(r)
			done <- result{b, err}
		}()
	}
	begin := time.Now()
	close(start)
	for range readers {
		res := <-done
		require.NoError(t, res.err)
		require.Equal(t, payload, res.body)
	}
	elapsed := time.Since(begin)
	expected := byteDuration(size*readers, 2)
	t.Logf("%d readers over two gateway clients shared %.2f Mbps (%d bytes in %v)", readers, float64(size*readers)*8/elapsed.Seconds()/1e6, size*readers, elapsed)
	require.GreaterOrEqual(t, elapsed, expected-30*time.Millisecond)
	require.Less(t, elapsed, expected*3)
}

func TestPerRequestClockAndIndependentUserClocks(t *testing.T) {
	client := coordinator(t)
	const size = 98_000
	input := bytes.Repeat([]byte("a"), size)
	userID := time.Now().UnixNano()
	clock := NewReader(t.Context(), bytes.NewReader(input), client, userID, size, fixed(Rates{RequestMbps: 1, UserMbps: 100}), nil, nil)
	begin := time.Now()
	body, err := io.ReadAll(clock)
	elapsed := time.Since(begin)
	require.NoError(t, err)
	require.Equal(t, input, body)
	require.GreaterOrEqual(t, elapsed, byteDuration(size, 1)-15*time.Millisecond)
	t.Logf("1 Mbps per-request with 100 Mbps user cap transferred %d bytes in %v", size, elapsed)

	// Seed a busy user's clock on the coordinator and require a different
	// user's upload to finish before that clock opens.
	busyKey := fmt.Sprintf("upload:clock:%d", userID)
	now, err := client.Time(t.Context()).Result()
	require.NoError(t, err)
	blockedUntil := now.Add(2 * time.Second)
	require.NoError(t, client.Set(t.Context(), busyKey, blockedUntil.UnixMicro(), 3*time.Second).Err())
	other := NewReader(t.Context(), bytes.NewReader(input), client, userID+1, size, fixed(Rates{RequestMbps: 2, UserMbps: 2}), nil, nil)
	count, err := io.Copy(io.Discard, other)
	require.NoError(t, err)
	require.EqualValues(t, size, count)
	require.True(t, time.Now().Before(blockedUntil))
}

type blockedSource struct {
	entered chan struct{}
	release chan struct{}
}

func (r blockedSource) Read(p []byte) (int, error) {
	close(r.entered)
	<-r.release
	return 0, io.EOF
}

func TestIdleUnknownLengthReaderNeverReservesBudget(t *testing.T) {
	client := coordinator(t)
	userID := time.Now().UnixNano()
	p := &Progress{}
	source := blockedSource{make(chan struct{}), make(chan struct{})}
	r := NewReader(t.Context(), source, client, userID, -1, fixed(Rates{1, 1}), p, nil)
	done := make(chan error, 1)
	go func() { _, err := r.Read(make([]byte, 1<<20)); done <- err }()
	<-source.entered
	require.True(t, p.Enabled())
	require.Zero(t, p.TotalWait())
	count, err := client.Exists(t.Context(), fmt.Sprintf("upload:clock:%d", userID)).Result()
	require.NoError(t, err)
	require.Zero(t, count)
	close(source.release)
	require.ErrorIs(t, <-done, io.EOF)
	require.Zero(t, p.TotalWait())
}

type shortSource struct {
	remaining int
}

func (s *shortSource) Read(buf []byte) (int, error) {
	if s.remaining == 0 {
		return 0, io.EOF
	}
	n := min(s.remaining, 3, len(buf))
	s.remaining -= n
	for i := range n {
		buf[i] = 's'
	}
	if s.remaining == 0 {
		return n, io.EOF
	}
	return n, nil
}

func TestShortReadsAndEOFChargeOnlyBytesReceived(t *testing.T) {
	client := coordinator(t)
	userID := time.Now().UnixNano()
	r := NewReader(t.Context(), &shortSource{remaining: 10}, client, userID, -1, fixed(Rates{1, 1}), nil, nil)
	buf := make([]byte, maxGrant)
	var body []byte
	for {
		n, err := r.Read(buf)
		body = append(body, buf[:n]...)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
	}
	require.Equal(t, []byte("ssssssssss"), body)
	// A single actual byte leaves at most 8 us of debt at 1 Mbps. Charging
	// the caller's entire 64 KiB buffer would leave over half a second.
	now, err := client.Time(t.Context()).Result()
	require.NoError(t, err)
	raw, err := client.Get(t.Context(), fmt.Sprintf("upload:clock:%d", userID)).Result()
	if !errors.Is(err, redis.Nil) {
		require.NoError(t, err)
		last, err := strconv.ParseInt(raw, 10, 64)
		require.NoError(t, err)
		require.Less(t, last-now.UnixMicro(), int64(100))
	}
}

func TestQueuedReservationHonorsCancellationAndBoundsReadAhead(t *testing.T) {
	client := coordinator(t)
	userID := time.Now().UnixNano()
	key := fmt.Sprintf("upload:clock:%d", userID)
	now, err := client.Time(t.Context()).Result()
	require.NoError(t, err)
	seed := now.Add(3 * time.Second).UnixMicro()
	require.NoError(t, client.Set(t.Context(), key, seed, 4*time.Second).Err())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	progress := &Progress{}
	source := bytes.NewReader(make([]byte, 1<<20))
	r := NewReader(ctx, source, client, userID, -1, fixed(Rates{2, 2}), progress, nil)
	done := make(chan error, 1)
	go func() { _, err := r.Read(make([]byte, maxGrant)); done <- err }()
	require.Eventually(t, func() bool {
		next, err := client.Get(t.Context(), key).Int64()
		return err == nil && next > seed
	}, time.Second, 5*time.Millisecond)
	require.True(t, progress.Enabled())
	require.Positive(t, progress.TotalWait())
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Equal(t, (1<<20)-1, source.Len())
	require.Positive(t, progress.TotalWait())
	last, err := client.Get(t.Context(), key).Int64()
	require.NoError(t, err)
	require.EqualValues(t, 4, last-seed)
}

func TestCoordinatorFailureAndDisabledFastPath(t *testing.T) {
	server := miniredis.RunT(t)
	client := coordinatorClient(t, server.Addr())
	server.Close()
	var enabled atomic.Bool
	rates := func(context.Context) Rates {
		if enabled.Load() {
			return Rates{2, 2}
		}
		return Rates{}
	}
	src := bytes.NewBufferString("abc")
	progress := &Progress{}
	r := NewReader(t.Context(), src, client, 1, -1, rates, progress, nil)
	buf := make([]byte, 2)
	n, err := r.Read(buf)
	require.NoError(t, err)
	require.Equal(t, "ab", string(buf[:n]))
	require.False(t, progress.Enabled())
	enabled.Store(true)
	n, err = r.Read(buf)
	require.Zero(t, n)
	require.ErrorIs(t, err, ErrUnavailable)
	require.True(t, progress.Enabled())
}

func TestReservationsUseFIFOFinishTimesAcrossReplicas(t *testing.T) {
	first := coordinator(t)
	second := coordinatorClient(t, first.Options().Addr)
	userID := time.Now().UnixNano()
	key := fmt.Sprintf("upload:clock:%d", userID)
	now, err := first.Time(t.Context()).Result()
	require.NoError(t, err)
	const cost = 25 * time.Millisecond
	seed := now.Add(2 * time.Second).UnixMicro()
	require.NoError(t, first.Set(t.Context(), key, seed, 4*time.Second).Err())
	// The queue is deliberately longer than one grant. Every arriving
	// reader must still get a distinct slot at the tail in submission order.
	for i := range 16 {
		client := []*redis.Client{first, second}[i%2]
		before, err := client.Time(t.Context()).Result()
		require.NoError(t, err)
		delay, err := reserve.Run(t.Context(), client, []string{key}, cost.Microseconds()).Int64()
		require.NoError(t, err)
		after, err := client.Time(t.Context()).Result()
		require.NoError(t, err)
		finish := seed + int64(i+1)*cost.Microseconds()
		require.GreaterOrEqual(t, delay, finish-after.UnixMicro())
		require.LessOrEqual(t, delay, finish-before.UnixMicro())
		booked, err := client.Get(t.Context(), key).Int64()
		require.NoError(t, err)
		require.Equal(t, finish, booked)
	}
}
