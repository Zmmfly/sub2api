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

type coordinatedSlotCacheStub struct {
	helperConcurrencyCacheStub

	enforcedCapacity   bool
	userWaitAllowed    bool
	accountWaitAllowed bool

	userErrAt    int
	accountErrAt int

	activeUser        int
	activeAccount     int
	activeAPIKey      int
	activeUserWait    int
	activeAccountWait int

	userWaitIncCalls    int
	userWaitDecCalls    int
	accountWaitIncCalls int
	accountWaitDecCalls int

	maxUserHeldDuringAccountWait   int
	maxAPIKeyHeldDuringAccountWait int
	maxAccountHeldDuringUserWait   int
	maxAPIKeyHeldDuringUserWait    int
	maxUserObserved                int
	maxAccountObserved             int
}

func (s *coordinatedSlotCacheStub) recordWaitObservationsLocked() {
	if s.activeAccountWait > 0 {
		if s.activeUser > s.maxUserHeldDuringAccountWait {
			s.maxUserHeldDuringAccountWait = s.activeUser
		}
		if s.activeAPIKey > s.maxAPIKeyHeldDuringAccountWait {
			s.maxAPIKeyHeldDuringAccountWait = s.activeAPIKey
		}
	}
	if s.activeUserWait > 0 {
		if s.activeAccount > s.maxAccountHeldDuringUserWait {
			s.maxAccountHeldDuringUserWait = s.activeAccount
		}
		if s.activeAPIKey > s.maxAPIKeyHeldDuringUserWait {
			s.maxAPIKeyHeldDuringUserWait = s.activeAPIKey
		}
	}
}

func (s *coordinatedSlotCacheStub) AcquireUserSlot(ctx context.Context, userID int64, maxConcurrency int, requestID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.userAcquireCalls++
	s.recordWaitObservationsLocked()
	if s.userErrAt > 0 && s.userAcquireCalls == s.userErrAt {
		return false, errors.New("redis user slot error")
	}
	var acquired bool
	if s.enforcedCapacity {
		acquired = s.activeUser < maxConcurrency
	} else if len(s.userSeq) > 0 {
		acquired = s.userSeq[0]
		s.userSeq = s.userSeq[1:]
	}
	if acquired {
		s.activeUser++
		if s.activeUser > s.maxUserObserved {
			s.maxUserObserved = s.activeUser
		}
	}
	return acquired, nil
}

func (s *coordinatedSlotCacheStub) ReleaseUserSlot(ctx context.Context, userID int64, requestID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.userReleaseCalls++
	s.activeUser--
	return nil
}

func (s *coordinatedSlotCacheStub) AcquireAccountSlot(ctx context.Context, accountID int64, maxConcurrency int, requestID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.accountAcquireCalls++
	s.recordWaitObservationsLocked()
	if s.accountErrAt > 0 && s.accountAcquireCalls == s.accountErrAt {
		return false, errors.New("redis account slot error")
	}
	var acquired bool
	if s.enforcedCapacity {
		acquired = s.activeAccount < maxConcurrency
	} else if len(s.accountSeq) > 0 {
		acquired = s.accountSeq[0]
		s.accountSeq = s.accountSeq[1:]
	}
	if acquired {
		s.activeAccount++
		if s.activeAccount > s.maxAccountObserved {
			s.maxAccountObserved = s.activeAccount
		}
	}
	return acquired, nil
}

func (s *coordinatedSlotCacheStub) ReleaseAccountSlot(ctx context.Context, accountID int64, requestID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.accountReleaseCalls++
	s.activeAccount--
	return nil
}

func (s *coordinatedSlotCacheStub) IncrementWaitCount(ctx context.Context, userID int64, maxWait int) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.userWaitIncCalls++
	if s.activeAccount > s.maxAccountHeldDuringUserWait {
		s.maxAccountHeldDuringUserWait = s.activeAccount
	}
	if s.activeAPIKey > s.maxAPIKeyHeldDuringUserWait {
		s.maxAPIKeyHeldDuringUserWait = s.activeAPIKey
	}
	if !s.userWaitAllowed {
		return false, nil
	}
	s.activeUserWait++
	return true, nil
}

func (s *coordinatedSlotCacheStub) DecrementWaitCount(ctx context.Context, userID int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.userWaitDecCalls++
	s.activeUserWait--
	return nil
}

func (s *coordinatedSlotCacheStub) IncrementAccountWaitCount(ctx context.Context, accountID int64, maxWait int) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.accountWaitIncCalls++
	if s.activeUser > s.maxUserHeldDuringAccountWait {
		s.maxUserHeldDuringAccountWait = s.activeUser
	}
	if s.activeAPIKey > s.maxAPIKeyHeldDuringAccountWait {
		s.maxAPIKeyHeldDuringAccountWait = s.activeAPIKey
	}
	if !s.accountWaitAllowed {
		return false, nil
	}
	s.activeAccountWait++
	return true, nil
}

func (s *coordinatedSlotCacheStub) DecrementAccountWaitCount(ctx context.Context, accountID int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.accountWaitDecCalls++
	s.activeAccountWait--
	return nil
}

func (s *coordinatedSlotCacheStub) TrackAPIKeySlot(ctx context.Context, apiKeyID int64, requestID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.apiKeyTrackCalls++
	s.apiKeyTrackIDs = append(s.apiKeyTrackIDs, apiKeyID)
	s.activeAPIKey++
	return nil
}

func (s *coordinatedSlotCacheStub) ReleaseAPIKeySlot(ctx context.Context, apiKeyID int64, requestID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.apiKeyReleaseCalls++
	s.activeAPIKey--
	return nil
}

func newCoordinatedSlotHelper(cache *coordinatedSlotCacheStub) *ConcurrencyHelper {
	return NewConcurrencyHelper(service.NewConcurrencyService(cache), SSEPingFormatNone, time.Second)
}

func TestAcquireWebSocketTurnSlotsWithWait_FastPathAcquiresBothAndTracksAPIKey(t *testing.T) {
	cache := &coordinatedSlotCacheStub{
		helperConcurrencyCacheStub: helperConcurrencyCacheStub{
			userSeq:    []bool{true},
			accountSeq: []bool{true},
		},
		userWaitAllowed:    true,
		accountWaitAllowed: true,
	}
	userRel, accountRel, err := newCoordinatedSlotHelper(cache).AcquireWebSocketTurnSlotsWithWait(
		context.Background(), 7, 2, 42, 9, 2, time.Second, time.Second,
	)
	require.NoError(t, err)
	require.NotNil(t, userRel)
	require.NotNil(t, accountRel)
	require.Equal(t, 1, cache.activeUser)
	require.Equal(t, 1, cache.activeAccount)
	require.Equal(t, 1, cache.activeAPIKey)
	require.Zero(t, cache.userWaitIncCalls)
	require.Zero(t, cache.accountWaitIncCalls)

	accountRel()
	userRel()
	require.Zero(t, cache.activeUser)
	require.Zero(t, cache.activeAccount)
	require.Zero(t, cache.activeAPIKey)
	require.Equal(t, 1, cache.apiKeyTrackCalls)
	require.Equal(t, 1, cache.apiKeyReleaseCalls)
}

func TestAcquireWebSocketTurnSlotsWithWait_ReleasesUserSlotWhileWaitingForAccount(t *testing.T) {
	cache := &coordinatedSlotCacheStub{
		helperConcurrencyCacheStub: helperConcurrencyCacheStub{
			userSeq:    []bool{true, true},
			accountSeq: []bool{false, false, true},
		},
		userWaitAllowed:    true,
		accountWaitAllowed: true,
	}
	userRel, accountRel, err := newCoordinatedSlotHelper(cache).AcquireWebSocketTurnSlotsWithWait(
		context.Background(), 7, 1, 42, 9, 1, 2*time.Second, 2*time.Second,
	)
	require.NoError(t, err)
	require.NotNil(t, userRel)
	require.NotNil(t, accountRel)

	require.Zero(t, cache.maxUserHeldDuringAccountWait, "user slot must not be held while waiting for account slot")
	require.Zero(t, cache.maxAPIKeyHeldDuringAccountWait, "API key slot must not be tracked while waiting for account slot")
	require.Equal(t, 1, cache.accountWaitIncCalls)
	require.Equal(t, 1, cache.accountWaitDecCalls)
	require.Zero(t, cache.activeAccountWait)
	require.Equal(t, 1, cache.activeUser)
	require.Equal(t, 1, cache.activeAccount)
	require.Equal(t, 1, cache.activeAPIKey)
	require.Equal(t, 1, cache.apiKeyTrackCalls, "API key tracking must only attach once both slots are acquired")

	accountRel()
	userRel()
	require.Zero(t, cache.activeUser)
	require.Zero(t, cache.activeAccount)
	require.Zero(t, cache.activeAPIKey)
	require.Equal(t, 1, cache.apiKeyReleaseCalls)
}

func TestAcquireWebSocketTurnSlotsWithWait_AlternatesWithoutHoldingOtherSlot(t *testing.T) {
	// Fast path: user#1=true, account#1=false -> release user -> wait account.
	// Account wait: account#2=true -> try user#2=false -> release account -> wait user.
	// User wait: user#3=true -> try account#3=true -> both acquired.
	cache := &coordinatedSlotCacheStub{
		helperConcurrencyCacheStub: helperConcurrencyCacheStub{
			userSeq:    []bool{true, false, true},
			accountSeq: []bool{false, true, true},
		},
		userWaitAllowed:    true,
		accountWaitAllowed: true,
	}
	userRel, accountRel, err := newCoordinatedSlotHelper(cache).AcquireWebSocketTurnSlotsWithWait(
		context.Background(), 7, 1, 42, 9, 1, 2*time.Second, 2*time.Second,
	)
	require.NoError(t, err)
	require.NotNil(t, userRel)
	require.NotNil(t, accountRel)

	require.Zero(t, cache.maxUserHeldDuringAccountWait, "user slot must be 0 during account wait")
	require.Zero(t, cache.maxAPIKeyHeldDuringAccountWait, "API key slot must be 0 during account wait")
	require.Zero(t, cache.maxAccountHeldDuringUserWait, "account slot must be 0 during user wait")
	require.Zero(t, cache.maxAPIKeyHeldDuringUserWait, "API key slot must be 0 during user wait")
	require.Equal(t, 1, cache.accountWaitIncCalls)
	require.Equal(t, 1, cache.accountWaitDecCalls)
	require.Equal(t, 1, cache.userWaitIncCalls)
	require.Equal(t, 1, cache.userWaitDecCalls)
	require.Zero(t, cache.activeUserWait)
	require.Zero(t, cache.activeAccountWait)
	require.Equal(t, 1, cache.apiKeyTrackCalls)

	accountRel()
	userRel()
	require.Zero(t, cache.activeUser)
	require.Zero(t, cache.activeAccount)
	require.Zero(t, cache.activeAPIKey)
	require.Equal(t, 1, cache.apiKeyReleaseCalls)
}

func TestAcquireWebSocketTurnSlotsWithWait_TimeoutsQueueFullCancelAndError(t *testing.T) {
	t.Run("account_timeout", func(t *testing.T) {
		cache := &coordinatedSlotCacheStub{
			helperConcurrencyCacheStub: helperConcurrencyCacheStub{userSeq: []bool{true}},
			userWaitAllowed:            true,
			accountWaitAllowed:         true,
		}
		uRel, aRel, err := newCoordinatedSlotHelper(cache).AcquireWebSocketTurnSlotsWithWait(
			context.Background(), 7, 1, 42, 9, 1, 2*time.Second, 150*time.Millisecond,
		)
		require.Nil(t, uRel)
		require.Nil(t, aRel)
		var ce *ConcurrencyError
		require.ErrorAs(t, err, &ce)
		require.True(t, ce.IsTimeout)
		require.Equal(t, "account", ce.SlotType)
		require.Zero(t, cache.maxUserHeldDuringAccountWait)
		require.Zero(t, cache.activeUser)
		require.Zero(t, cache.activeAccount)
		require.Zero(t, cache.activeAPIKey)
		require.Zero(t, cache.activeAccountWait)
		require.Equal(t, 1, cache.accountWaitIncCalls)
		require.Equal(t, 1, cache.accountWaitDecCalls)
	})

	t.Run("user_timeout", func(t *testing.T) {
		cache := &coordinatedSlotCacheStub{
			userWaitAllowed:    true,
			accountWaitAllowed: true,
		}
		uRel, aRel, err := newCoordinatedSlotHelper(cache).AcquireWebSocketTurnSlotsWithWait(
			context.Background(), 7, 1, 42, 9, 1, 150*time.Millisecond, 2*time.Second,
		)
		require.Nil(t, uRel)
		require.Nil(t, aRel)
		var ce *ConcurrencyError
		require.ErrorAs(t, err, &ce)
		require.True(t, ce.IsTimeout)
		require.Equal(t, "user", ce.SlotType)
		require.Zero(t, cache.activeUser)
		require.Zero(t, cache.activeAccount)
		require.Zero(t, cache.activeAPIKey)
		require.Zero(t, cache.activeUserWait)
		require.Equal(t, 1, cache.userWaitIncCalls)
		require.Equal(t, 1, cache.userWaitDecCalls)
	})

	t.Run("account_queue_full", func(t *testing.T) {
		cache := &coordinatedSlotCacheStub{
			helperConcurrencyCacheStub: helperConcurrencyCacheStub{userSeq: []bool{true}},
			userWaitAllowed:            true,
			accountWaitAllowed:         false,
		}
		uRel, aRel, err := newCoordinatedSlotHelper(cache).AcquireWebSocketTurnSlotsWithWait(
			context.Background(), 7, 1, 42, 9, 1, time.Second, time.Second,
		)
		require.Nil(t, uRel)
		require.Nil(t, aRel)
		var qfe *WaitQueueFullError
		require.ErrorAs(t, err, &qfe)
		require.Equal(t, "account", qfe.SlotType)
		require.Zero(t, cache.maxUserHeldDuringAccountWait)
		require.Zero(t, cache.activeUser)
		require.Zero(t, cache.activeAccount)
		require.Zero(t, cache.activeAPIKey)
		require.Zero(t, cache.activeAccountWait)
		require.Equal(t, 1, cache.accountWaitIncCalls)
		require.Zero(t, cache.accountWaitDecCalls)
	})

	t.Run("user_queue_full", func(t *testing.T) {
		cache := &coordinatedSlotCacheStub{
			userWaitAllowed:    false,
			accountWaitAllowed: true,
		}
		uRel, aRel, err := newCoordinatedSlotHelper(cache).AcquireWebSocketTurnSlotsWithWait(
			context.Background(), 7, 1, 42, 9, 1, time.Second, time.Second,
		)
		require.Nil(t, uRel)
		require.Nil(t, aRel)
		var qfe *WaitQueueFullError
		require.ErrorAs(t, err, &qfe)
		require.Equal(t, "user", qfe.SlotType)
		require.Zero(t, cache.activeUser)
		require.Zero(t, cache.activeAccount)
		require.Zero(t, cache.activeAPIKey)
		require.Equal(t, 1, cache.userWaitIncCalls)
		require.Zero(t, cache.userWaitDecCalls)
	})

	t.Run("context_canceled", func(t *testing.T) {
		cache := &coordinatedSlotCacheStub{
			helperConcurrencyCacheStub: helperConcurrencyCacheStub{userSeq: []bool{true}},
			userWaitAllowed:            true,
			accountWaitAllowed:         true,
		}
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(80*time.Millisecond, cancel)
		uRel, aRel, err := newCoordinatedSlotHelper(cache).AcquireWebSocketTurnSlotsWithWait(
			ctx, 7, 1, 42, 9, 1, 5*time.Second, 5*time.Second,
		)
		require.Nil(t, uRel)
		require.Nil(t, aRel)
		require.True(t, errors.Is(err, context.Canceled), "got %v", err)
		require.Zero(t, cache.maxUserHeldDuringAccountWait)
		require.Zero(t, cache.activeUser)
		require.Zero(t, cache.activeAccount)
		require.Zero(t, cache.activeAPIKey)
		require.Zero(t, cache.activeAccountWait)
		require.Equal(t, 1, cache.accountWaitIncCalls)
		require.Equal(t, 1, cache.accountWaitDecCalls)
	})

	t.Run("backend_error_releases_held_slot", func(t *testing.T) {
		cache := &coordinatedSlotCacheStub{
			helperConcurrencyCacheStub: helperConcurrencyCacheStub{userSeq: []bool{true}},
			accountErrAt:               1,
			userWaitAllowed:            true,
			accountWaitAllowed:         true,
		}
		uRel, aRel, err := newCoordinatedSlotHelper(cache).AcquireWebSocketTurnSlotsWithWait(
			context.Background(), 7, 1, 42, 9, 1, time.Second, time.Second,
		)
		require.Nil(t, uRel)
		require.Nil(t, aRel)
		require.ErrorContains(t, err, "redis account slot error")
		require.Zero(t, cache.activeUser)
		require.Zero(t, cache.activeAccount)
		require.Zero(t, cache.activeAPIKey)
		require.Zero(t, cache.apiKeyTrackCalls)
	})
}

func TestAcquireWebSocketTurnSlotsWithWait_ConcurrentAcquireAndReleaseRaceFree(t *testing.T) {
	const waiters = 6
	cache := &coordinatedSlotCacheStub{
		enforcedCapacity:   true,
		userWaitAllowed:    true,
		accountWaitAllowed: true,
	}
	helper := newCoordinatedSlotHelper(cache)
	var wg sync.WaitGroup
	errs := make(chan error, waiters)
	for range waiters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			userRel, accountRel, err := helper.AcquireWebSocketTurnSlotsWithWait(
				context.Background(), 7, 2, 42, 9, 1, 4*time.Second, 4*time.Second,
			)
			if err != nil {
				errs <- err
				return
			}
			time.Sleep(15 * time.Millisecond)
			accountRel()
			userRel()
			errs <- nil
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	require.LessOrEqual(t, cache.maxUserObserved, 2)
	require.LessOrEqual(t, cache.maxAccountObserved, 1)
	require.Zero(t, cache.activeUser)
	require.Zero(t, cache.activeAccount)
	require.Zero(t, cache.activeAPIKey)
	require.Zero(t, cache.activeUserWait)
	require.Zero(t, cache.activeAccountWait)
	require.Equal(t, cache.userWaitIncCalls, cache.userWaitDecCalls)
	require.Equal(t, cache.accountWaitIncCalls, cache.accountWaitDecCalls)
	require.Equal(t, waiters, cache.apiKeyTrackCalls)
	require.Equal(t, waiters, cache.apiKeyReleaseCalls)
}
