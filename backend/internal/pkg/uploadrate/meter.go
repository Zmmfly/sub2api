package uploadrate

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	meterPrefix    = "upload:live:"
	meterInterval  = 250 * time.Millisecond
	meterWindow    = 3 * time.Second
	meterBuckets   = int(meterWindow / meterInterval)
	meterTimeout   = time.Second
	meterBatchSize = 128
	meterScanPage  = 256
)

var errMeterUnavailable = errors.New("live upload measurement unavailable")

// All replicas use Redis TIME to name the short-lived buckets. A field holds
// the sum of observed bytes for one user. Retrying a write whose reply got lost
// must not add those same bytes twice. The per-writer marker is shared by all
// chunks in a publish cycle, and outlives both the buckets and client retries.
var publishMeterScript = redis.NewScript(fmt.Sprintf(`
if redis.call('SADD', KEYS[1], ARGV[1]) == 0 then return 0 end
redis.call('PEXPIRE', KEYS[1], 60000)
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000000 + tonumber(t[2])
for i = 2, #ARGV, 3 do
  local tick = math.floor((now - tonumber(ARGV[i])) / %d)
  local key = '%sbucket:' .. tick
  redis.call('HINCRBY', key, ARGV[i+1], ARGV[i+2])
  redis.call('PEXPIRE', key, %d)
end
return 1
`, meterInterval.Microseconds(), meterPrefix, (meterWindow + meterTimeout).Milliseconds()))

// Meter publishes actual input bytes, independently of admission or pacing.
// A socket goroutine only updates the current in-memory observations. The
// worker starts on demand and exits once the input goes idle.
type Meter struct {
	client   *redis.Client
	instance string
	sequence uint64 // accessed only by the publisher
	anchor   time.Time
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	mu       sync.Mutex
	running  bool
	closed   bool
	pending  map[meterSample]int64
	// A writer can fail while snapshot reads still work (e.g. a read-only
	// replica). This instance must not return a lower rate during that window.
	incompleteUntil atomic.Int64
}

type meterSample struct {
	user int64
	tick time.Duration // monotonic duration since the process-local anchor
}

func NewMeter(client *redis.Client) *Meter {
	ctx, cancel := context.WithCancel(context.Background())
	if client != nil {
		// Share the normal pool, but a stalled telemetry command must not hold
		// the publisher or a panel request for the gateway's longer I/O timeout.
		client = client.WithTimeout(meterTimeout)
	}
	return &Meter{client: client, instance: uuid.NewString(), anchor: time.Now(), ctx: ctx, cancel: cancel}
}

func (m *Meter) Observe(userID int64, n int) {
	if m == nil || m.client == nil || userID <= 0 || n <= 0 {
		return
	}
	sample := meterSample{user: userID, tick: time.Since(m.anchor).Truncate(meterInterval)}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	if m.pending == nil {
		m.pending = make(map[meterSample]int64)
	}
	m.pending[sample] += int64(n)
	if !m.running {
		m.running = true
		m.wg.Add(1)
		go m.run()
	}
}

func (m *Meter) run() {
	defer m.wg.Done()
	ticker := time.NewTicker(meterInterval)
	defer ticker.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			m.mu.Lock()
			samples := m.pending
			m.pending = nil
			if len(samples) == 0 {
				m.running = false
			}
			m.mu.Unlock()
			if len(samples) == 0 {
				return
			}
			m.publish(samples)
		}
	}
}

func (m *Meter) Close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	// The publisher flushes its final pending observations and exits when idle.
	// All telemetry commands are bounded, and closing one gateway must not
	// lose freshly received bytes for the replicas still answering reports.
	m.wg.Wait()
	m.cancel()
}

func (m *Meter) publish(samples map[meterSample]int64) {
	ctx, cancel := context.WithTimeout(m.ctx, meterTimeout)
	defer cancel()
	m.sequence++
	marker := fmt.Sprintf("%spublisher:%s:%d", meterPrefix, m.instance, m.sequence)
	now := time.Since(m.anchor)
	part := 0
	args := make([]any, 1, 1+3*meterBatchSize)
	pipe := m.client.Pipeline()
	queue := func() {
		args[0] = part
		publishMeterScript.Eval(ctx, pipe, []string{marker}, args...)
		part++
		args = make([]any, 1, 1+3*meterBatchSize)
	}
	for sample, n := range samples {
		// Send the observation's age, not the gateway's wall clock. Redis then
		// reconstructs its bucket correctly even if two machines have clock skew.
		age := max(0, now-sample.tick)
		if age >= meterWindow {
			continue
		}
		args = append(args, age.Microseconds(), sample.user, n)
		if len(args) == 1+3*meterBatchSize {
			queue()
		}
	}
	if len(args) > 1 {
		queue()
	}
	if part > 0 {
		if _, err := pipe.Exec(ctx); err != nil && m.ctx.Err() == nil {
			m.incompleteUntil.Store(time.Now().Add(meterWindow).UnixNano())
			// If only the telemetry hash/command failed, other gateway replicas
			// can still see our gap. A network partition can only be signalled
			// locally until connectivity returns. No request reader does Redis I/O.
			gapCtx, stop := context.WithTimeout(m.ctx, meterTimeout)
			defer stop()
			_ = m.client.Set(gapCtx, meterPrefix+"incomplete", "1", meterWindow).Err()
		}
	}
}

func (m *Meter) bucketKeys(ctx context.Context) ([]string, error) {
	if m == nil || m.client == nil || m.ctx.Err() != nil || time.Now().UnixNano() < m.incompleteUntil.Load() {
		return nil, errMeterUnavailable
	}
	pipe := m.client.Pipeline()
	clock := pipe.Time(ctx)
	gap := pipe.Exists(ctx, meterPrefix+"incomplete")
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	if gap.Val() != 0 {
		return nil, errMeterUnavailable
	}
	tick := clock.Val().UnixMicro() / meterInterval.Microseconds()
	keys := make([]string, meterBuckets)
	for i := range keys {
		keys[i] = meterPrefix + "bucket:" + strconv.FormatInt(tick-int64(i), 10)
	}
	return keys, nil
}

// Rates returns all requested users, including explicit zeros for idle users.
// A failed snapshot returns an error instead of reporting idle users.
func (m *Meter) Rates(ctx context.Context, ids []int64) (map[int64]float64, error) {
	rates := make(map[int64]float64, len(ids))
	fields := make([]string, 0, len(ids))
	users := make([]int64, 0, len(ids))
	for _, id := range ids {
		if _, exists := rates[id]; id <= 0 || exists {
			continue
		}
		rates[id] = 0
		users = append(users, id)
		fields = append(fields, strconv.FormatInt(id, 10))
	}
	if len(users) == 0 {
		return rates, nil
	}
	ctx, cancel := context.WithTimeout(ctx, meterTimeout)
	defer cancel()
	keys, err := m.bucketKeys(ctx)
	if err != nil {
		return nil, err
	}
	for start := 0; start < len(users); start += meterScanPage {
		end := min(start+meterScanPage, len(users))
		pipe := m.client.Pipeline()
		commands := make([]*redis.SliceCmd, len(keys))
		for i, key := range keys {
			commands[i] = pipe.HMGet(ctx, key, fields[start:end]...)
		}
		if _, err = pipe.Exec(ctx); err != nil {
			return nil, err
		}
		for _, cmd := range commands {
			for i, v := range cmd.Val() {
				if v == nil {
					continue
				}
				value, ok := v.(string)
				if !ok {
					return nil, fmt.Errorf("unexpected upload meter value type %T", v)
				}
				n, err := strconv.ParseInt(value, 10, 64)
				if err != nil {
					return nil, err
				}
				rates[users[start+i]] += toMbps(n)
			}
		}
	}
	return rates, nil
}

// ActiveRates scans only the short-lived hashes in the current window. Every
// page is bounded and the complete operation has one deadline. Slow or failed
// scans return an error instead of treating the remaining users as idle.
func (m *Meter) ActiveRates(ctx context.Context) (map[int64]float64, error) {
	ctx, cancel := context.WithTimeout(ctx, meterTimeout)
	defer cancel()
	keys, err := m.bucketKeys(ctx)
	if err != nil {
		return nil, err
	}
	// HSCAN may return a field twice if the latest bucket grows while scanning.
	// Count each field exactly once per bucket.
	type scan struct {
		key    string
		cursor uint64
		seen   map[int64]struct{}
		cmd    *redis.ScanCmd
	}
	pages := make([]scan, len(keys))
	for i, key := range keys {
		pages[i].key = key
		pages[i].seen = make(map[int64]struct{})
	}
	rates := make(map[int64]float64)
	for len(pages) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		pipe := m.client.Pipeline()
		for i := range pages {
			p := &pages[i]
			p.cmd = pipe.HScan(ctx, p.key, p.cursor, "", meterScanPage)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return nil, err
		}
		remaining := pages[:0]
		for _, p := range pages {
			entries, cursor := p.cmd.Val()
			for i := 0; i < len(entries); i += 2 {
				id, err := strconv.ParseInt(entries[i], 10, 64)
				if err != nil {
					return nil, err
				}
				if _, seen := p.seen[id]; seen {
					continue
				}
				p.seen[id] = struct{}{}
				n, err := strconv.ParseInt(entries[i+1], 10, 64)
				if err != nil {
					return nil, err
				}
				rates[id] += toMbps(n)
			}
			if cursor != 0 {
				p.cursor = cursor
				remaining = append(remaining, p)
			}
		}
		pages = remaining
	}
	return rates, nil
}

func toMbps(bytes int64) float64 {
	return float64(bytes) / (float64(bytesPerMbps) * meterWindow.Seconds())
}
