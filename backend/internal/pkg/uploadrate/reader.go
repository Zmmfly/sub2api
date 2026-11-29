// Package uploadrate paces client uploads with a per-request clock and a
// Redis clock shared by all requests from the same user.
package uploadrate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const bytesPerMbps = 125_000
const maxGrant = 64 << 10

var ErrUnavailable = errors.New("upload rate coordinator unavailable")

// Book one bounded chunk of bytes that the client has already supplied.
// Returning its finish time gives contending readers FIFO service. Each
// reader has at most one outstanding reservation. An abandoned reservation
// costs only the bytes actually received, even if the other readers are slow.
var reserve = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000000 + tonumber(t[2])
local due = math.max(now, tonumber(redis.call('GET', KEYS[1])) or now)
local finish = due + tonumber(ARGV[1])
local delay = finish - now
redis.call('SET', KEYS[1], string.format('%.0f', finish), 'PX', math.ceil(delay / 1000) + 1)
return delay
`)

type Rates struct {
	RequestMbps int
	UserMbps    int
}

// Reader holds at most one bounded chunk in the caller's buffer. The first
// wire read probes one byte. Only a reader with actual demand can queue for
// capacity or read a larger chunk. Short reads spend exactly the bytes they
// received, and an idle connection spends nothing.
type Reader struct {
	ctx      context.Context
	source   io.Reader
	redis    *redis.Client
	key      string
	userID   int64
	meter    *Meter
	rates    func(context.Context) Rates
	progress *Progress

	mu        sync.Mutex
	remaining int64
	lastRead  time.Time
	next      time.Time
}

func NewReader(ctx context.Context, source io.Reader, client *redis.Client, userID int64, length int64, rates func(context.Context) Rates, progress *Progress, meter *Meter) *Reader {
	return &Reader{ctx: ctx, source: source, redis: client, key: fmt.Sprintf("upload:clock:%d", userID), userID: userID, meter: meter, remaining: length, rates: rates, progress: progress}
}

func (r *Reader) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(p) == 0 {
		return 0, nil
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	rates := r.rates(r.ctx)
	enabled := rates.RequestMbps > 0 && rates.UserMbps > 0
	r.progress.setEnabled(enabled)
	if !enabled {
		r.lastRead = time.Time{}
		r.next = time.Time{}
		n, err := r.source.Read(p)
		r.consume(n)
		return n, err
	}
	if r.redis == nil {
		return 0, ErrUnavailable
	}
	// Limit read-ahead to 1/16 s at the narrower rate. Fresh and newly idle
	// readers cannot collectively pull a full chunk apiece before admission.
	limit := min(int64(len(p)), maxGrant, int64(min(rates.RequestMbps, rates.UserMbps))*bytesPerMbps/16)
	if r.lastRead.IsZero() || time.Since(r.lastRead) > time.Second {
		limit = 1
	}
	if r.remaining >= 0 {
		limit = min(limit, max(1, r.remaining))
	}
	start := time.Now()
	n, readErr := r.source.Read(p[:limit])
	if n == 0 {
		return 0, readErr
	}
	r.consume(n)

	// The underlying read deadline is already clear. Pace the bytes before
	// returning them to the consumer and before attempting another wire read.
	r.progress.beginWait()
	err := r.acquire(n, rates, start)
	r.progress.endWait()
	if err != nil {
		return 0, err
	}
	r.lastRead = time.Now()
	return n, readErr
}

func (r *Reader) consume(n int) {
	// A successful source read is an arrival even if pacing later fails.
	if n > 0 {
		r.meter.Observe(r.userID, n)
	}
	if r.remaining >= 0 {
		r.remaining = max(0, r.remaining-int64(n))
	}
}

func byteDuration(n, mbps int) time.Duration {
	bps := int64(mbps) * bytesPerMbps
	return time.Duration((int64(n)*int64(time.Second) + bps - 1) / bps)
}

func (r *Reader) acquire(n int, rates Rates, start time.Time) error {
	if err := r.ctx.Err(); err != nil {
		return err
	}
	if r.next.Before(start) {
		r.next = start
	}
	r.next = r.next.Add(byteDuration(n, rates.RequestMbps))

	// Both rate intervals run concurrently. Redis uses its own clock, so host
	// clock skew cannot create extra user-wide bandwidth.
	cost := (byteDuration(n, rates.UserMbps) + time.Microsecond - 1).Microseconds()
	delay, err := reserve.Run(r.ctx, r.redis, []string{r.key}, cost).Int64()
	if err != nil {
		if cause := r.ctx.Err(); cause != nil {
			return cause
		}
		return fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	return wait(r.ctx, max(time.Until(r.next), time.Duration(delay)*time.Microsecond))
}

func wait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
