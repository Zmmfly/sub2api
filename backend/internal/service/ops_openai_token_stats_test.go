package service

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/stretchr/testify/require"
)

type openAITokenStatsRepoStub struct {
	OpsRepository
	mu       sync.Mutex
	resp     *OpsOpenAITokenStatsResponse
	err      error
	captured *OpsOpenAITokenStatsFilter
	calls    atomic.Int64
	fn       func(ctx context.Context, filter *OpsOpenAITokenStatsFilter) (*OpsOpenAITokenStatsResponse, error)
}

func (s *openAITokenStatsRepoStub) GetOpenAITokenStats(ctx context.Context, filter *OpsOpenAITokenStatsFilter) (*OpsOpenAITokenStatsResponse, error) {
	s.calls.Add(1)
	s.mu.Lock()
	if filter != nil {
		copied := *filter
		s.captured = &copied
	}
	fn := s.fn
	resp := s.resp
	err := s.err
	s.mu.Unlock()

	if fn != nil {
		return fn(ctx, filter)
	}
	if err != nil {
		return nil, err
	}
	if resp != nil {
		return resp, nil
	}
	return &OpsOpenAITokenStatsResponse{}, nil
}

func TestOpsServiceGetOpenAITokenStats_Validation(t *testing.T) {
	now := time.Now().UTC()

	tests := []struct {
		name       string
		filter     *OpsOpenAITokenStatsFilter
		wantCode   int
		wantReason string
	}{
		{
			name:       "filter 不能为空",
			filter:     nil,
			wantCode:   400,
			wantReason: "OPS_FILTER_REQUIRED",
		},
		{
			name: "start_time/end_time 必填",
			filter: &OpsOpenAITokenStatsFilter{
				StartTime: time.Time{},
				EndTime:   now,
			},
			wantCode:   400,
			wantReason: "OPS_TIME_RANGE_REQUIRED",
		},
		{
			name: "start_time 不能晚于 end_time",
			filter: &OpsOpenAITokenStatsFilter{
				StartTime: now,
				EndTime:   now.Add(-1 * time.Minute),
			},
			wantCode:   400,
			wantReason: "OPS_TIME_RANGE_INVALID",
		},
		{
			name: "group_id 必须大于 0",
			filter: &OpsOpenAITokenStatsFilter{
				StartTime: now.Add(-time.Hour),
				EndTime:   now,
				GroupID:   int64Ptr(0),
			},
			wantCode:   400,
			wantReason: "OPS_GROUP_ID_INVALID",
		},
		{
			name: "top_n 与分页参数互斥",
			filter: &OpsOpenAITokenStatsFilter{
				StartTime: now.Add(-time.Hour),
				EndTime:   now,
				TopN:      10,
				Page:      1,
			},
			wantCode:   400,
			wantReason: "OPS_PAGINATION_CONFLICT",
		},
		{
			name: "top_n 参数越界",
			filter: &OpsOpenAITokenStatsFilter{
				StartTime: now.Add(-time.Hour),
				EndTime:   now,
				TopN:      101,
			},
			wantCode:   400,
			wantReason: "OPS_TOPN_INVALID",
		},
		{
			name: "page_size 参数越界",
			filter: &OpsOpenAITokenStatsFilter{
				StartTime: now.Add(-time.Hour),
				EndTime:   now,
				Page:      1,
				PageSize:  101,
			},
			wantCode:   400,
			wantReason: "OPS_PAGE_SIZE_INVALID",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := &OpsService{
				opsRepo: &openAITokenStatsRepoStub{},
			}

			_, err := svc.GetOpenAITokenStats(context.Background(), tt.filter)
			require.Error(t, err)
			require.Equal(t, tt.wantCode, infraerrors.Code(err))
			require.Equal(t, tt.wantReason, infraerrors.Reason(err))
		})
	}
}

func TestOpsServiceGetOpenAITokenStats_DefaultPagination(t *testing.T) {
	now := time.Now().UTC()
	repo := &openAITokenStatsRepoStub{
		resp: &OpsOpenAITokenStatsResponse{
			Items: []*OpsOpenAITokenStatsItem{
				{Model: "gpt-4o-mini", RequestCount: 10},
			},
			Total: 1,
		},
	}
	svc := &OpsService{opsRepo: repo}

	filter := &OpsOpenAITokenStatsFilter{
		TimeRange: "30d",
		StartTime: now.Add(-30 * 24 * time.Hour),
		EndTime:   now,
	}
	resp, err := svc.GetOpenAITokenStats(context.Background(), filter)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.NotNil(t, repo.captured)
	require.Equal(t, 1, repo.captured.Page)
	require.Equal(t, 20, repo.captured.PageSize)
	require.Equal(t, 0, repo.captured.TopN)
}

func TestOpsServiceGetOpenAITokenStats_RepoUnavailable(t *testing.T) {
	now := time.Now().UTC()
	svc := &OpsService{}

	_, err := svc.GetOpenAITokenStats(context.Background(), &OpsOpenAITokenStatsFilter{
		TimeRange: "1h",
		StartTime: now.Add(-time.Hour),
		EndTime:   now,
		TopN:      10,
	})
	require.Error(t, err)
	require.Equal(t, 503, infraerrors.Code(err))
	require.Equal(t, "OPS_REPO_UNAVAILABLE", infraerrors.Reason(err))
}

func TestOpsServiceGetOpenAITokenStats_CacheHitAndRollingNormalization(t *testing.T) {
	clock := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	tps := 42.5
	repo := &openAITokenStatsRepoStub{
		resp: &OpsOpenAITokenStatsResponse{
			TimeRange: "30d",
			Total:     1,
			Items: []*OpsOpenAITokenStatsItem{
				{Model: "gpt-4o", RequestCount: 100, AvgTokensPerSec: &tps},
			},
		},
	}
	svc := &OpsService{
		opsRepo: repo,
		openAITokenStatsCache: opsOpenAITokenStatsCache{
			ttl: 30 * time.Second,
			now: func() time.Time { return clock },
		},
	}

	// First call: default pagination (0, 0 -> 1, 20) with mixed-case/whitespace platform.
	resp1, err := svc.GetOpenAITokenStats(context.Background(), &OpsOpenAITokenStatsFilter{
		TimeRange: "30d",
		StartTime: clock.Add(-30 * 24 * time.Hour),
		EndTime:   clock,
		Platform:  " OpenAI ",
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), repo.calls.Load())
	require.Equal(t, int64(1), resp1.Total)

	// Second call 5 seconds later with drifting StartTime/EndTime, explicit page=1/page_size=20,
	// and normalized platform: must hit the cache.
	clock = clock.Add(5 * time.Second)
	resp2, err := svc.GetOpenAITokenStats(context.Background(), &OpsOpenAITokenStatsFilter{
		TimeRange: "30d",
		StartTime: clock.Add(-30*24*time.Hour + 250*time.Millisecond),
		EndTime:   clock.Add(250 * time.Millisecond),
		Platform:  "openai",
		Page:      1,
		PageSize:  20,
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), repo.calls.Load())
	require.Equal(t, "gpt-4o", resp2.Items[0].Model)
}

func TestOpsServiceGetOpenAITokenStats_CacheExpiration(t *testing.T) {
	clock := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	repo := &openAITokenStatsRepoStub{
		fn: func(ctx context.Context, filter *OpsOpenAITokenStatsFilter) (*OpsOpenAITokenStatsResponse, error) {
			return &OpsOpenAITokenStatsResponse{
				TimeRange: filter.TimeRange,
				Total:     repoTotalFromTime(clock),
			}, nil
		},
	}
	svc := &OpsService{
		opsRepo: repo,
		openAITokenStatsCache: opsOpenAITokenStatsCache{
			ttl: 30 * time.Second,
			now: func() time.Time { return clock },
		},
	}

	makeFilter := func() *OpsOpenAITokenStatsFilter {
		return &OpsOpenAITokenStatsFilter{
			TimeRange: "30d",
			StartTime: clock.Add(-30 * 24 * time.Hour),
			EndTime:   clock,
			TopN:      20,
		}
	}

	resp1, err := svc.GetOpenAITokenStats(context.Background(), makeFilter())
	require.NoError(t, err)
	require.Equal(t, int64(1), repo.calls.Load())

	clock = clock.Add(29 * time.Second)
	resp2, err := svc.GetOpenAITokenStats(context.Background(), makeFilter())
	require.NoError(t, err)
	require.Equal(t, int64(1), repo.calls.Load())
	require.Equal(t, resp1.Total, resp2.Total)

	// At +30s TTL has expired -> reloads from repository.
	clock = clock.Add(time.Second)
	resp3, err := svc.GetOpenAITokenStats(context.Background(), makeFilter())
	require.NoError(t, err)
	require.Equal(t, int64(2), repo.calls.Load())
	require.NotEqual(t, resp1.Total, resp3.Total)
}

func TestOpsServiceGetOpenAITokenStats_CacheKeyIsolation(t *testing.T) {
	clock := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	repo := &openAITokenStatsRepoStub{
		fn: func(ctx context.Context, filter *OpsOpenAITokenStatsFilter) (*OpsOpenAITokenStatsResponse, error) {
			return &OpsOpenAITokenStatsResponse{TimeRange: filter.TimeRange, Total: 1}, nil
		},
	}
	svc := &OpsService{
		opsRepo: repo,
		openAITokenStatsCache: opsOpenAITokenStatsCache{
			ttl: 30 * time.Second,
			now: func() time.Time { return clock },
		},
	}

	filters := []*OpsOpenAITokenStatsFilter{
		{TimeRange: "30d", StartTime: clock.Add(-30 * 24 * time.Hour), EndTime: clock, TopN: 20},
		{TimeRange: "1d", StartTime: clock.Add(-24 * time.Hour), EndTime: clock, TopN: 20},
		{TimeRange: "30d", StartTime: clock.Add(-30 * 24 * time.Hour), EndTime: clock, Platform: "openai", TopN: 20},
		{TimeRange: "30d", StartTime: clock.Add(-30 * 24 * time.Hour), EndTime: clock, GroupID: int64Ptr(1), TopN: 20},
		{TimeRange: "30d", StartTime: clock.Add(-30 * 24 * time.Hour), EndTime: clock, GroupID: int64Ptr(2), TopN: 20},
		{TimeRange: "30d", StartTime: clock.Add(-30 * 24 * time.Hour), EndTime: clock, TopN: 10},
		{TimeRange: "30d", StartTime: clock.Add(-30 * 24 * time.Hour), EndTime: clock, Page: 1, PageSize: 20},
		{TimeRange: "30d", StartTime: clock.Add(-30 * 24 * time.Hour), EndTime: clock, Page: 2, PageSize: 20},
		// Custom empty time_range with explicit windows.
		{TimeRange: "", StartTime: clock.Add(-2 * time.Hour), EndTime: clock.Add(-time.Hour), TopN: 20},
		{TimeRange: "", StartTime: clock.Add(-3 * time.Hour), EndTime: clock.Add(-2 * time.Hour), TopN: 20},
		// Historical fixed window with preset time_range far from now must not collide with rolling 1h.
		{TimeRange: "1h", StartTime: clock.Add(-48 * time.Hour), EndTime: clock.Add(-47 * time.Hour), TopN: 20},
		{TimeRange: "1h", StartTime: clock.Add(-time.Hour), EndTime: clock, TopN: 20},
	}

	for i, f := range filters {
		_, err := svc.GetOpenAITokenStats(context.Background(), f)
		require.NoError(t, err)
		require.Equal(t, int64(i+1), repo.calls.Load(), "filter index %d unexpectedly hit another key", i)
	}
}

func TestOpsServiceGetOpenAITokenStats_CacheBoundedEviction(t *testing.T) {
	clock := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	repo := &openAITokenStatsRepoStub{
		fn: func(ctx context.Context, filter *OpsOpenAITokenStatsFilter) (*OpsOpenAITokenStatsResponse, error) {
			return &OpsOpenAITokenStatsResponse{Total: 1}, nil
		},
	}
	svc := &OpsService{
		opsRepo: repo,
		openAITokenStatsCache: opsOpenAITokenStatsCache{
			ttl:        30 * time.Second,
			maxEntries: 3,
			now:        func() time.Time { return clock },
		},
	}

	callPage := func(page int) {
		t.Helper()
		_, err := svc.GetOpenAITokenStats(context.Background(), &OpsOpenAITokenStatsFilter{
			TimeRange: "30d",
			StartTime: clock.Add(-30 * 24 * time.Hour),
			EndTime:   clock,
			Page:      page,
			PageSize:  20,
		})
		require.NoError(t, err)
	}

	// Insert 3 distinct pages at staggered timestamps so page 1 expires earliest.
	callPage(1)
	clock = clock.Add(time.Second)
	callPage(2)
	clock = clock.Add(time.Second)
	callPage(3)
	require.Equal(t, int64(3), repo.calls.Load())

	// 4th distinct key must evict page 1 (earliest expiresAt) and keep size bounded at 3.
	clock = clock.Add(time.Second)
	callPage(4)
	require.Equal(t, int64(4), repo.calls.Load())
	svc.openAITokenStatsCache.mu.Lock()
	require.Len(t, svc.openAITokenStatsCache.entries, 3)
	svc.openAITokenStatsCache.mu.Unlock()

	// Pages 2, 3, 4 are still cached; page 1 was evicted and triggers a repo miss.
	callPage(2)
	callPage(3)
	callPage(4)
	require.Equal(t, int64(4), repo.calls.Load())

	callPage(1)
	require.Equal(t, int64(5), repo.calls.Load())
}

func TestOpsServiceGetOpenAITokenStats_SingleflightCoalescing(t *testing.T) {
	clock := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	started := make(chan struct{})
	release := make(chan struct{})

	repo := &openAITokenStatsRepoStub{
		fn: func(ctx context.Context, filter *OpsOpenAITokenStatsFilter) (*OpsOpenAITokenStatsResponse, error) {
			close(started)
			<-release
			return &OpsOpenAITokenStatsResponse{
				TimeRange: filter.TimeRange,
				Total:     7,
				Items:     []*OpsOpenAITokenStatsItem{{Model: "gpt-5", RequestCount: 42}},
			}, nil
		},
	}
	svc := &OpsService{
		opsRepo: repo,
		openAITokenStatsCache: opsOpenAITokenStatsCache{
			ttl: 30 * time.Second,
			now: func() time.Time { return clock },
		},
	}

	const concurrency = 10
	var wg sync.WaitGroup
	errs := make([]error, concurrency)
	resps := make([]*OpsOpenAITokenStatsResponse, concurrency)

	// Start the first caller and wait until it enters the repository so subsequent
	// callers reliably join the in-flight singleflight group.
	wg.Add(1)
	go func() {
		defer wg.Done()
		resps[0], errs[0] = svc.GetOpenAITokenStats(context.Background(), &OpsOpenAITokenStatsFilter{
			TimeRange: "30d",
			StartTime: clock.Add(-30 * 24 * time.Hour),
			EndTime:   clock,
			TopN:      20,
		})
	}()
	<-started

	for i := 1; i < concurrency; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			drift := time.Duration(idx) * 100 * time.Millisecond
			resps[idx], errs[idx] = svc.GetOpenAITokenStats(context.Background(), &OpsOpenAITokenStatsFilter{
				TimeRange: "30d",
				StartTime: clock.Add(-30*24*time.Hour + drift),
				EndTime:   clock.Add(drift),
				TopN:      20,
			})
		}(i)
	}

	// Give waiters a moment to queue on singleflight, then release the single repo call.
	time.Sleep(20 * time.Millisecond)
	close(release)
	wg.Wait()

	require.Equal(t, int64(1), repo.calls.Load())
	for i := 0; i < concurrency; i++ {
		require.NoError(t, errs[i])
		require.NotNil(t, resps[i])
		require.Equal(t, int64(7), resps[i].Total)
		require.Len(t, resps[i].Items, 1)
		require.Equal(t, "gpt-5", resps[i].Items[0].Model)
	}
}

func TestOpsServiceGetOpenAITokenStats_SingleflightCallerCancelIsolation(t *testing.T) {
	clock := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	started := make(chan struct{})
	release := make(chan struct{})

	repo := &openAITokenStatsRepoStub{
		fn: func(ctx context.Context, filter *OpsOpenAITokenStatsFilter) (*OpsOpenAITokenStatsResponse, error) {
			close(started)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-release:
				return &OpsOpenAITokenStatsResponse{TimeRange: "30d", Total: 3}, nil
			}
		},
	}
	svc := &OpsService{
		opsRepo: repo,
		openAITokenStatsCache: opsOpenAITokenStatsCache{
			ttl: 30 * time.Second,
			now: func() time.Time { return clock },
		},
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	errCh1 := make(chan error, 1)
	go func() {
		_, err := svc.GetOpenAITokenStats(ctx1, &OpsOpenAITokenStatsFilter{
			TimeRange: "30d",
			StartTime: clock.Add(-30 * 24 * time.Hour),
			EndTime:   clock,
			TopN:      20,
		})
		errCh1 <- err
	}()
	<-started

	// Caller 2 joins the same flight before caller 1 cancels.
	type result2 struct {
		resp *OpsOpenAITokenStatsResponse
		err  error
	}
	ch2 := make(chan result2, 1)
	go func() {
		resp, err := svc.GetOpenAITokenStats(context.Background(), &OpsOpenAITokenStatsFilter{
			TimeRange: "30d",
			StartTime: clock.Add(-30 * 24 * time.Hour),
			EndTime:   clock,
			TopN:      20,
		})
		ch2 <- result2{resp: resp, err: err}
	}()
	time.Sleep(15 * time.Millisecond)

	// Cancel caller 1: must return context.Canceled without aborting the shared DB call.
	cancel1()
	require.ErrorIs(t, <-errCh1, context.Canceled)

	close(release)
	res2 := <-ch2
	require.NoError(t, res2.err)
	require.NotNil(t, res2.resp)
	require.Equal(t, int64(3), res2.resp.Total)
	require.Equal(t, int64(1), repo.calls.Load())

	// Subsequent caller hits the populated cache.
	resp3, err := svc.GetOpenAITokenStats(context.Background(), &OpsOpenAITokenStatsFilter{
		TimeRange: "30d",
		StartTime: clock.Add(-30 * 24 * time.Hour),
		EndTime:   clock,
		TopN:      20,
	})
	require.NoError(t, err)
	require.Equal(t, int64(3), resp3.Total)
	require.Equal(t, int64(1), repo.calls.Load())
}

func TestOpsServiceGetOpenAITokenStats_ErrorNotCached(t *testing.T) {
	clock := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	dbErr := errors.New("db timeout")
	var failFirst atomic.Bool
	failFirst.Store(true)

	repo := &openAITokenStatsRepoStub{
		fn: func(ctx context.Context, filter *OpsOpenAITokenStatsFilter) (*OpsOpenAITokenStatsResponse, error) {
			if failFirst.Swap(false) {
				return nil, dbErr
			}
			return &OpsOpenAITokenStatsResponse{TimeRange: "30d", Total: 9}, nil
		},
	}
	svc := &OpsService{
		opsRepo: repo,
		openAITokenStatsCache: opsOpenAITokenStatsCache{
			ttl: 30 * time.Second,
			now: func() time.Time { return clock },
		},
	}

	filter := &OpsOpenAITokenStatsFilter{
		TimeRange: "30d",
		StartTime: clock.Add(-30 * 24 * time.Hour),
		EndTime:   clock,
		TopN:      20,
	}

	_, err := svc.GetOpenAITokenStats(context.Background(), filter)
	require.ErrorIs(t, err, dbErr)
	require.Equal(t, int64(1), repo.calls.Load())

	resp, err := svc.GetOpenAITokenStats(context.Background(), filter)
	require.NoError(t, err)
	require.Equal(t, int64(9), resp.Total)
	require.Equal(t, int64(2), repo.calls.Load())

	// Successful response IS now cached.
	resp2, err := svc.GetOpenAITokenStats(context.Background(), filter)
	require.NoError(t, err)
	require.Equal(t, int64(9), resp2.Total)
	require.Equal(t, int64(2), repo.calls.Load())
}

func TestOpsServiceGetOpenAITokenStats_ResponseImmutability(t *testing.T) {
	clock := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	tps := 55.5
	ttft := 120.25
	groupID := int64(7)
	topN := 20

	repo := &openAITokenStatsRepoStub{
		resp: &OpsOpenAITokenStatsResponse{
			TimeRange: "30d",
			GroupID:   &groupID,
			TopN:      &topN,
			Total:     1,
			Items: []*OpsOpenAITokenStatsItem{
				{
					Model:           "gpt-4o",
					RequestCount:    10,
					AvgTokensPerSec: &tps,
					AvgFirstTokenMs: &ttft,
				},
			},
		},
	}
	svc := &OpsService{
		opsRepo: repo,
		openAITokenStatsCache: opsOpenAITokenStatsCache{
			ttl: 30 * time.Second,
			now: func() time.Time { return clock },
		},
	}

	filter := &OpsOpenAITokenStatsFilter{
		TimeRange: "30d",
		StartTime: clock.Add(-30 * 24 * time.Hour),
		EndTime:   clock,
		GroupID:   int64Ptr(7),
		TopN:      20,
	}

	resp1, err := svc.GetOpenAITokenStats(context.Background(), filter)
	require.NoError(t, err)

	// Mutate every pointer/slice field on the returned response.
	*resp1.GroupID = 999
	*resp1.TopN = 1
	resp1.Items[0].Model = "mutated"
	*resp1.Items[0].AvgTokensPerSec = 0.0
	*resp1.Items[0].AvgFirstTokenMs = 0.0
	resp1.Items[0] = nil

	// Second call must receive an uncorrupted clone from the cache.
	resp2, err := svc.GetOpenAITokenStats(context.Background(), filter)
	require.NoError(t, err)
	require.Equal(t, int64(1), repo.calls.Load())
	require.Equal(t, int64(7), *resp2.GroupID)
	require.Equal(t, 20, *resp2.TopN)
	require.Len(t, resp2.Items, 1)
	require.NotNil(t, resp2.Items[0])
	require.Equal(t, "gpt-4o", resp2.Items[0].Model)
	require.InDelta(t, 55.5, *resp2.Items[0].AvgTokensPerSec, 0.0001)
	require.InDelta(t, 120.25, *resp2.Items[0].AvgFirstTokenMs, 0.0001)
}

func repoTotalFromTime(t time.Time) int64 {
	return t.Unix()
}

func int64Ptr(v int64) *int64 { return &v }
