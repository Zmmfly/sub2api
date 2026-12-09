package handler

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

type accountSlotWaitCacheStub struct {
	helperConcurrencyCacheStub
	accountWaitAllowed        bool
	accountWaitIncrementCalls int
	accountWaitDecrementCalls int
	accountWaitMaxWait        int
}

func (s *accountSlotWaitCacheStub) IncrementAccountWaitCount(ctx context.Context, accountID int64, maxWait int) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.accountWaitIncrementCalls++
	s.accountWaitMaxWait = maxWait
	return s.accountWaitAllowed, nil
}

func (s *accountSlotWaitCacheStub) DecrementAccountWaitCount(ctx context.Context, accountID int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.accountWaitDecrementCalls++
	return nil
}

func newAccountSlotWaitHelper(cache *accountSlotWaitCacheStub) *ConcurrencyHelper {
	return NewConcurrencyHelper(service.NewConcurrencyService(cache), SSEPingFormatNone, time.Second)
}

func TestAcquireAccountSlotForWebSocketWithWait_ImmediateSkipsQueue(t *testing.T) {
	cache := &accountSlotWaitCacheStub{helperConcurrencyCacheStub: helperConcurrencyCacheStub{accountSeq: []bool{true}}}
	release, err := newAccountSlotWaitHelper(cache).AcquireAccountSlotForWebSocketWithWait(context.Background(), 9, 3, time.Second)
	require.NoError(t, err)
	require.NotNil(t, release)
	release()
	require.Equal(t, 1, cache.accountAcquireCalls)
	require.Zero(t, cache.accountWaitIncrementCalls)
	require.Zero(t, cache.accountWaitDecrementCalls)
	require.Equal(t, 1, cache.accountReleaseCalls)
}

func TestAcquireAccountSlotForWebSocketWithWait_AcquiresAfterBackoff(t *testing.T) {
	cache := &accountSlotWaitCacheStub{
		helperConcurrencyCacheStub: helperConcurrencyCacheStub{accountSeq: []bool{false, false, true}},
		accountWaitAllowed:         true,
	}
	release, err := newAccountSlotWaitHelper(cache).AcquireAccountSlotForWebSocketWithWait(context.Background(), 9, 3, 2*time.Second)
	require.NoError(t, err)
	require.NotNil(t, release)
	require.Equal(t, 3, cache.accountAcquireCalls)
	require.Equal(t, 1, cache.accountWaitIncrementCalls)
	require.Equal(t, 1, cache.accountWaitDecrementCalls)
	require.Equal(t, service.CalculateMaxWait(3)-3, cache.accountWaitMaxWait)
	release()
	require.Equal(t, 1, cache.accountReleaseCalls)
}

func TestAcquireAccountSlotForWebSocketWithWait_TimeoutReleasesQueueEntry(t *testing.T) {
	cache := &accountSlotWaitCacheStub{accountWaitAllowed: true}
	start := time.Now()
	release, err := newAccountSlotWaitHelper(cache).AcquireAccountSlotForWebSocketWithWait(context.Background(), 9, 1, 150*time.Millisecond)
	require.Nil(t, release)
	var concurrencyErr *ConcurrencyError
	require.ErrorAs(t, err, &concurrencyErr)
	require.True(t, concurrencyErr.IsTimeout)
	require.Equal(t, "account", concurrencyErr.SlotType)
	require.Less(t, time.Since(start), 2*time.Second)
	require.Equal(t, 1, cache.accountWaitIncrementCalls)
	require.Equal(t, 1, cache.accountWaitDecrementCalls)
	require.Zero(t, cache.accountReleaseCalls)
}

func TestAcquireAccountSlotForWebSocketWithWait_QueueFullDoesNotPoll(t *testing.T) {
	cache := &accountSlotWaitCacheStub{accountWaitAllowed: false}
	release, err := newAccountSlotWaitHelper(cache).AcquireAccountSlotForWebSocketWithWait(context.Background(), 9, 1, time.Second)
	require.Nil(t, release)
	var queueFullErr *WaitQueueFullError
	require.ErrorAs(t, err, &queueFullErr)
	require.Equal(t, "account", queueFullErr.SlotType)
	require.Equal(t, 1, cache.accountAcquireCalls)
	require.Equal(t, 1, cache.accountWaitIncrementCalls)
	require.Zero(t, cache.accountWaitDecrementCalls)
}

func TestAcquireAccountSlotForWebSocketWithWait_ContextCancellationReleasesQueueEntry(t *testing.T) {
	cache := &accountSlotWaitCacheStub{accountWaitAllowed: true}
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	release, err := newAccountSlotWaitHelper(cache).AcquireAccountSlotForWebSocketWithWait(ctx, 9, 1, 10*time.Second)
	require.Nil(t, release)
	require.True(t, errors.Is(err, context.Canceled), "got %v", err)
	require.Equal(t, 1, cache.accountWaitIncrementCalls)
	require.Equal(t, 1, cache.accountWaitDecrementCalls)
	require.Zero(t, cache.accountReleaseCalls)
}

func TestAcquireAccountSlotForWebSocketWithWait_ConcurrentRetryAndRelease(t *testing.T) {
	const waiters = 4
	cache := &accountSlotWaitCacheStub{
		helperConcurrencyCacheStub: helperConcurrencyCacheStub{accountSeq: []bool{false, false, false, false, true, true, true, true}},
		accountWaitAllowed:         true,
	}
	helper := newAccountSlotWaitHelper(cache)
	var wg sync.WaitGroup
	errs := make(chan error, waiters)
	for range waiters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release, err := helper.AcquireAccountSlotForWebSocketWithWait(context.Background(), 9, 1, 2*time.Second)
			if err == nil {
				if release == nil {
					err = errors.New("missing release")
				} else {
					release()
				}
			}
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, waiters, cache.accountWaitIncrementCalls)
	require.Equal(t, waiters, cache.accountWaitDecrementCalls)
	require.Equal(t, waiters, cache.accountReleaseCalls)
}
