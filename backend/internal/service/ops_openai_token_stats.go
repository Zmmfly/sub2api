package service

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"golang.org/x/sync/singleflight"
)

const (
	defaultOpsOpenAITokenStatsCacheTTL        = 30 * time.Second
	defaultOpsOpenAITokenStatsCacheMaxEntries = 128
	opsOpenAITokenStatsQueryTimeout           = 30 * time.Second

	// Tolerance for treating a preset time_range filter as a rolling "now" window.
	opsOpenAITokenStatsRollingEndTolerance      = time.Minute
	opsOpenAITokenStatsRollingDurationTolerance = 5 * time.Second
)

type opsOpenAITokenStatsCacheKey struct {
	timeRange     string
	startUnixNano int64
	endUnixNano   int64
	platform      string
	hasGroupID    bool
	groupID       int64
	topN          int
	page          int
	pageSize      int
}

func (k opsOpenAITokenStatsCacheKey) singleflightKey() string {
	return strings.Join([]string{
		strconv.Quote(k.timeRange),
		strconv.FormatInt(k.startUnixNano, 10),
		strconv.FormatInt(k.endUnixNano, 10),
		strconv.Quote(k.platform),
		strconv.FormatBool(k.hasGroupID),
		strconv.FormatInt(k.groupID, 10),
		strconv.Itoa(k.topN),
		strconv.Itoa(k.page),
		strconv.Itoa(k.pageSize),
	}, "|")
}

type opsOpenAITokenStatsCacheEntry struct {
	resp      *OpsOpenAITokenStatsResponse
	expiresAt time.Time
}

// opsOpenAITokenStatsCache provides bounded short-TTL caching and singleflight
// request coalescing for Ops OpenAI token stats queries. Zero value is ready to use.
type opsOpenAITokenStatsCache struct {
	mu         sync.Mutex
	ttl        time.Duration
	maxEntries int
	now        func() time.Time
	entries    map[opsOpenAITokenStatsCacheKey]opsOpenAITokenStatsCacheEntry
	sf         singleflight.Group
}

func (c *opsOpenAITokenStatsCache) currentTime() time.Time {
	if c != nil && c.now != nil {
		return c.now().UTC()
	}
	return time.Now().UTC()
}

func (c *opsOpenAITokenStatsCache) effectiveTTL() time.Duration {
	if c != nil && c.ttl > 0 {
		return c.ttl
	}
	return defaultOpsOpenAITokenStatsCacheTTL
}

func (c *opsOpenAITokenStatsCache) effectiveMaxEntries() int {
	if c != nil && c.maxEntries > 0 {
		return c.maxEntries
	}
	return defaultOpsOpenAITokenStatsCacheMaxEntries
}

func (c *opsOpenAITokenStatsCache) get(key opsOpenAITokenStatsCacheKey, now time.Time) (*OpsOpenAITokenStatsResponse, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok {
		return nil, false
	}
	if !now.Before(entry.expiresAt) {
		delete(c.entries, key)
		return nil, false
	}
	return cloneOpsOpenAITokenStatsResponse(entry.resp), true
}

func (c *opsOpenAITokenStatsCache) set(key opsOpenAITokenStatsCacheKey, resp *OpsOpenAITokenStatsResponse, now time.Time) {
	if c == nil || resp == nil {
		return
	}
	ttl := c.effectiveTTL()
	maxEntries := c.effectiveMaxEntries()
	cloned := cloneOpsOpenAITokenStatsResponse(resp)

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[opsOpenAITokenStatsCacheKey]opsOpenAITokenStatsCacheEntry)
	}
	if _, exists := c.entries[key]; !exists && len(c.entries) >= maxEntries {
		for cachedKey, entry := range c.entries {
			if !now.Before(entry.expiresAt) {
				delete(c.entries, cachedKey)
			}
		}
	}
	if _, exists := c.entries[key]; !exists && len(c.entries) >= maxEntries {
		var (
			oldestKey opsOpenAITokenStatsCacheKey
			oldestAt  time.Time
			found     bool
		)
		for cachedKey, entry := range c.entries {
			if !found || entry.expiresAt.Before(oldestAt) {
				oldestKey = cachedKey
				oldestAt = entry.expiresAt
				found = true
			}
		}
		if found {
			delete(c.entries, oldestKey)
		}
	}
	c.entries[key] = opsOpenAITokenStatsCacheEntry{
		resp:      cloned,
		expiresAt: now.Add(ttl),
	}
}

func presetOpsOpenAITokenStatsDuration(timeRange string) (time.Duration, bool) {
	switch timeRange {
	case "30m":
		return 30 * time.Minute, true
	case "1h":
		return time.Hour, true
	case "1d":
		return 24 * time.Hour, true
	case "15d":
		return 15 * 24 * time.Hour, true
	case "30d":
		return 30 * 24 * time.Hour, true
	default:
		return 0, false
	}
}

func buildOpenAITokenStatsCacheKey(filter *OpsOpenAITokenStatsFilter, now time.Time) opsOpenAITokenStatsCacheKey {
	timeRange := strings.TrimSpace(strings.ToLower(filter.TimeRange))
	key := opsOpenAITokenStatsCacheKey{
		timeRange: timeRange,
		platform:  strings.TrimSpace(strings.ToLower(filter.Platform)),
	}
	if filter.GroupID != nil {
		key.hasGroupID = true
		key.groupID = *filter.GroupID
	}
	if filter.IsTopNMode() {
		key.topN = filter.TopN
	} else {
		key.page = filter.Page
		key.pageSize = filter.PageSize
	}

	startUTC := filter.StartTime.UTC()
	endUTC := filter.EndTime.UTC()
	isRollingPreset := false
	if presetDur, ok := presetOpsOpenAITokenStatsDuration(timeRange); ok {
		endDelta := now.UTC().Sub(endUTC)
		if endDelta < 0 {
			endDelta = -endDelta
		}
		durDelta := endUTC.Sub(startUTC) - presetDur
		if durDelta < 0 {
			durDelta = -durDelta
		}
		if endDelta <= opsOpenAITokenStatsRollingEndTolerance && durDelta <= opsOpenAITokenStatsRollingDurationTolerance {
			isRollingPreset = true
		}
	}
	if !isRollingPreset {
		key.startUnixNano = startUTC.UnixNano()
		key.endUnixNano = endUTC.UnixNano()
	}
	return key
}

func cloneOpsOpenAITokenStatsResponse(src *OpsOpenAITokenStatsResponse) *OpsOpenAITokenStatsResponse {
	if src == nil {
		return nil
	}
	dst := *src
	if src.GroupID != nil {
		v := *src.GroupID
		dst.GroupID = &v
	}
	if src.TopN != nil {
		v := *src.TopN
		dst.TopN = &v
	}
	if src.Items != nil {
		dst.Items = make([]*OpsOpenAITokenStatsItem, len(src.Items))
		for i, item := range src.Items {
			if item == nil {
				continue
			}
			copied := *item
			if item.AvgTokensPerSec != nil {
				v := *item.AvgTokensPerSec
				copied.AvgTokensPerSec = &v
			}
			if item.AvgFirstTokenMs != nil {
				v := *item.AvgFirstTokenMs
				copied.AvgFirstTokenMs = &v
			}
			dst.Items[i] = &copied
		}
	}
	return &dst
}

func (s *OpsService) GetOpenAITokenStats(ctx context.Context, filter *OpsOpenAITokenStatsFilter) (*OpsOpenAITokenStatsResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.RequireMonitoringEnabled(ctx); err != nil {
		return nil, err
	}
	if s.opsRepo == nil {
		return nil, infraerrors.ServiceUnavailable("OPS_REPO_UNAVAILABLE", "Ops repository not available")
	}
	if filter == nil {
		return nil, infraerrors.BadRequest("OPS_FILTER_REQUIRED", "filter is required")
	}
	if filter.StartTime.IsZero() || filter.EndTime.IsZero() {
		return nil, infraerrors.BadRequest("OPS_TIME_RANGE_REQUIRED", "start_time/end_time are required")
	}
	if filter.StartTime.After(filter.EndTime) {
		return nil, infraerrors.BadRequest("OPS_TIME_RANGE_INVALID", "start_time must be <= end_time")
	}

	if filter.GroupID != nil && *filter.GroupID <= 0 {
		return nil, infraerrors.BadRequest("OPS_GROUP_ID_INVALID", "group_id must be > 0")
	}

	// top_n cannot be mixed with page/page_size params.
	if filter.TopN > 0 && (filter.Page > 0 || filter.PageSize > 0) {
		return nil, infraerrors.BadRequest("OPS_PAGINATION_CONFLICT", "top_n cannot be used with page/page_size")
	}

	if filter.TopN > 0 {
		if filter.TopN < 1 || filter.TopN > 100 {
			return nil, infraerrors.BadRequest("OPS_TOPN_INVALID", "top_n must be between 1 and 100")
		}
	} else {
		if filter.Page <= 0 {
			filter.Page = 1
		}
		if filter.PageSize <= 0 {
			filter.PageSize = 20
		}
		if filter.Page < 1 {
			return nil, infraerrors.BadRequest("OPS_PAGE_INVALID", "page must be >= 1")
		}
		if filter.PageSize < 1 || filter.PageSize > 100 {
			return nil, infraerrors.BadRequest("OPS_PAGE_SIZE_INVALID", "page_size must be between 1 and 100")
		}
	}

	cache := &s.openAITokenStatsCache
	now := cache.currentTime()
	cacheKey := buildOpenAITokenStatsCacheKey(filter, now)
	if cached, ok := cache.get(cacheKey, now); ok {
		return cached, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Detach the shared query from any individual caller's cancellation so one
	// disconnected tab cannot abort an in-flight DB scan for other waiters.
	ch := cache.sf.DoChan(cacheKey.singleflightKey(), func() (any, error) {
		loadNow := cache.currentTime()
		if cached, ok := cache.get(cacheKey, loadNow); ok {
			return cached, nil
		}
		queryCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), opsOpenAITokenStatsQueryTimeout)
		defer cancel()
		resp, err := s.opsRepo.GetOpenAITokenStats(queryCtx, filter)
		if err != nil {
			return nil, err
		}
		cache.set(cacheKey, resp, cache.currentTime())
		return resp, nil
	})

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}
		resp, _ := res.Val.(*OpsOpenAITokenStatsResponse)
		return cloneOpsOpenAITokenStatsResponse(resp), nil
	}
}
