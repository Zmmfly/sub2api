package uploadrate

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMeterConcurrentObservationsAcrossGateways(t *testing.T) {
	client := coordinator(t)
	meters := []*Meter{NewMeter(client), NewMeter(coordinatorClient(t, client.Options().Addr))}
	for _, m := range meters {
		t.Cleanup(m.Close)
	}
	user := time.Now().UnixNano()
	other := user + 1
	idle := user + 2
	var readers sync.WaitGroup
	for _, m := range meters {
		for range 4 {
			readers.Go(func() {
				for range 1_000 {
					m.Observe(user, 125)
				}
			})
		}
	}
	readers.Wait()
	meters[0].Observe(other, 375_000)
	meters[0].Observe(-1, 10)
	meters[0].Observe(idle, 0)
	meters[1].Observe(idle, -7)
	want := map[int64]float64{user: toMbps(1_000_000), other: 1, idle: 0}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		rates, err := meters[1].Rates(t.Context(), []int64{user, idle, other, user})
		require.NoError(c, err)
		require.InDeltaMapValues(c, want, rates, 1e-10)
		active, err := meters[0].ActiveRates(t.Context())
		require.NoError(c, err)
		require.InDelta(c, want[user], active[user], 1e-10)
		require.InDelta(c, want[other], active[other], 1e-10)
		require.NotContains(c, active, idle)
	}, 2*time.Second, 25*time.Millisecond)
	// The measurement survives a gateway stopping; a subsequent reader cannot
	// add samples to the closed worker or resurrect it.
	meters[0].Close()
	meters[0].Observe(user, 375_000)
	_, err := meters[0].Rates(t.Context(), []int64{user})
	require.Error(t, err)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		rates, err := meters[1].Rates(t.Context(), []int64{user, other, idle})
		require.NoError(c, err)
		require.Equal(c, map[int64]float64{user: 0, other: 0, idle: 0}, rates)
		active, err := meters[1].ActiveRates(t.Context())
		require.NoError(c, err)
		require.NotContains(c, active, user)
		require.NotContains(c, active, other)
	}, 4*time.Second, 50*time.Millisecond)
	meters[1].Observe(idle, 750_000)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		rates, err := meters[1].Rates(t.Context(), []int64{idle})
		require.NoError(c, err)
		require.Equal(c, 2.0, rates[idle])
	}, time.Second, 25*time.Millisecond)
}

func TestMeterWindowUsesRedisTimeAndExpires(t *testing.T) {
	db := miniredis.RunT(t)
	client := coordinatorClient(t, db.Addr())
	m := NewMeter(client)
	t.Cleanup(m.Close)
	// The Redis clock deliberately differs from the gateway by years.
	start := time.Unix(2_100_000_000, 100_000_000)
	db.SetTime(start)
	const user = int64(54)
	now := time.Since(m.anchor)
	m.publish(map[meterSample]int64{
		{user: user, tick: now}:               375_000,
		{user: user, tick: now - time.Second}: 750_000,
		{user: user, tick: now - meterWindow}: 999_999,
	})
	advance := func(elapsed time.Duration) {
		db.SetTime(start.Add(elapsed))
	}
	check := func(want float64) {
		rates, err := m.Rates(t.Context(), []int64{user})
		require.NoError(t, err)
		require.Equal(t, want, rates[user])
		active, err := m.ActiveRates(t.Context())
		require.NoError(t, err)
		if want == 0 {
			require.NotContains(t, active, user)
		} else {
			require.Equal(t, want, active[user])
		}
	}
	check(3)
	advance(2 * time.Second)
	check(1)
	advance(meterWindow)
	check(0)
	db.FastForward(time.Minute + time.Second)
	require.Empty(t, db.Keys(), "both telemetry hashes and publisher markers must expire")
}

func TestMeterRetryDoesNotDuplicateObservedBytes(t *testing.T) {
	client := coordinator(t)
	m := NewMeter(client)
	t.Cleanup(m.Close)
	user := time.Now().UnixNano()
	marker := m.instance + ":retry"
	for _, part := range []int{0, 0, 1, 1} {
		_, err := publishMeterScript.Eval(t.Context(), client, []string{marker}, part, 0, user, 375_000).Result()
		require.NoError(t, err)
	}
	rates, err := m.Rates(t.Context(), []int64{user})
	require.NoError(t, err)
	require.Equal(t, 2.0, rates[user])
}

func TestMeterActiveAndTargetedPages(t *testing.T) {
	client := coordinator(t)
	m := NewMeter(client)
	t.Cleanup(m.Close)
	const total = meterScanPage*3 + 1
	start := time.Now().UnixNano()
	now := time.Since(m.anchor)
	ids := make([]int64, total)
	samples := make(map[meterSample]int64, total)
	for i := range ids {
		ids[i] = start + int64(i)
		samples[meterSample{user: ids[i], tick: now}] = 375_000 * int64(i+1)
	}
	m.publish(samples)
	rates, err := m.Rates(t.Context(), ids)
	require.NoError(t, err)
	active, err := m.ActiveRates(t.Context())
	require.NoError(t, err)
	for i, id := range ids {
		require.Equal(t, float64(i+1), rates[id])
		require.Equal(t, rates[id], active[id])
	}
}

func TestMeterRedisFailureAndConcurrentClose(t *testing.T) {
	const user = int64(25)
	db := miniredis.RunT(t)
	db.SetTime(time.Now().Truncate(meterInterval))
	client := coordinatorClient(t, db.Addr())
	m := NewMeter(client)
	t.Cleanup(m.Close)
	// Redis corruption / command failure is unknown, even for an idle user.
	now, err := client.Time(t.Context()).Result()
	require.NoError(t, err)
	key := fmt.Sprintf("%sbucket:%d", meterPrefix, now.UnixMicro()/meterInterval.Microseconds())
	require.NoError(t, client.HSet(t.Context(), key, strconv.FormatInt(user, 10), "invalid").Err())
	_, err = m.Rates(t.Context(), []int64{user})
	require.Error(t, err)
	_, err = m.ActiveRates(t.Context())
	require.Error(t, err)
	db.Close()
	_, err = m.Rates(t.Context(), []int64{user})
	require.Error(t, err)
	_, err = m.ActiveRates(t.Context())
	require.Error(t, err)
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for range 100_000 {
				m.Observe(user, 64)
			}
		})
	}
	readers.Go(m.Close)
	readers.Wait()
	var absent *Meter
	absent.Observe(user, 10)
	absent.Close()
	_, err = absent.ActiveRates(context.Background())
	require.Error(t, err)
}

func TestMeterFailedPublishMarksReplicaSnapshotIncomplete(t *testing.T) {
	db := miniredis.RunT(t)
	db.SetTime(time.Now().Truncate(meterInterval).Add(150 * time.Millisecond))
	client := coordinatorClient(t, db.Addr())
	writer := NewMeter(client)
	reader := NewMeter(coordinatorClient(t, db.Addr()))
	t.Cleanup(writer.Close)
	t.Cleanup(reader.Close)
	keys, err := writer.bucketKeys(t.Context())
	require.NoError(t, err)
	require.NoError(t, client.Set(t.Context(), keys[0], "wrong key type", time.Second).Err())
	writer.publish(map[meterSample]int64{{user: 81, tick: time.Since(writer.anchor)}: 375_000})
	// The publication failed while the endpoint's own Redis reads still work.
	require.NoError(t, client.Del(t.Context(), keys[0]).Err())
	for _, m := range []*Meter{reader, writer} {
		_, err := m.Rates(t.Context(), []int64{81})
		require.ErrorIs(t, err, errMeterUnavailable)
		_, err = m.ActiveRates(t.Context())
		require.ErrorIs(t, err, errMeterUnavailable)
	}
	db.FastForward(meterWindow + time.Millisecond)
	rates, err := reader.Rates(t.Context(), []int64{81})
	require.NoError(t, err)
	require.Equal(t, 0.0, rates[81])
}

func TestMeterReadOnlyRedisDoesNotMisreportIdle(t *testing.T) {
	addr := os.Getenv("SUB2API_TEST_UPLOAD_REDIS_ADDR")
	if addr == "" {
		t.Skip("requires a real Redis server with ACL support")
	}
	client := coordinatorClient(t, addr)
	name := fmt.Sprintf("test-meter-readonly-%d", time.Now().UnixNano())
	const password = "test-meter-secret"
	require.NoError(t, client.ACLSetUser(t.Context(), name, "on", ">"+password, "~*", "+@all", "-@write", "-eval", "-evalsha").Err())
	t.Cleanup(func() { require.NoError(t, client.ACLDelUser(context.Background(), name).Err()) })
	readonly := redis.NewClient(&redis.Options{Addr: addr, Username: name, Password: password, MaxRetries: -1})
	t.Cleanup(func() { _ = readonly.Close() })
	m := NewMeter(readonly)
	t.Cleanup(m.Close)
	const user = int64(101)
	rates, err := m.Rates(t.Context(), []int64{user})
	require.NoError(t, err)
	require.Equal(t, 0.0, rates[user])
	m.publish(map[meterSample]int64{{user: user, tick: time.Since(m.anchor)}: 125_000})
	_, err = m.Rates(t.Context(), []int64{user})
	require.ErrorIs(t, err, errMeterUnavailable)
	_, err = m.ActiveRates(t.Context())
	require.ErrorIs(t, err, errMeterUnavailable)
	// A read-only credential cannot mark Redis itself. The local publisher is
	// still authoritative about recently failed writes.
	require.Zero(t, client.Exists(t.Context(), meterPrefix+"incomplete").Val())
}

func TestMeterCloseDrainsPendingToOtherReplica(t *testing.T) {
	client := coordinator(t)
	writer := NewMeter(client)
	reader := NewMeter(coordinatorClient(t, client.Options().Addr))
	t.Cleanup(writer.Close)
	t.Cleanup(reader.Close)
	user := time.Now().UnixNano()
	writer.Observe(user, 750_000)
	writer.Close()
	writer.Observe(user, 750_000)
	rates, err := reader.Rates(t.Context(), []int64{user})
	require.NoError(t, err)
	require.Equal(t, 2.0, rates[user])
}
