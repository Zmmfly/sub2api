package uploadrate

import (
	"context"
	"sync"
	"time"
)

// Progress measures time spent on server-imposed bandwidth waits. The
// WebSocket protocol separately tracks incoming data-frame progress.
type Progress struct {
	mu        sync.Mutex
	enabled   bool
	waitStart time.Time
	waited    time.Duration
}

type progressKey struct{}

func WithProgress(ctx context.Context, p *Progress) context.Context {
	return context.WithValue(ctx, progressKey{}, p)
}

func ProgressFromContext(ctx context.Context) *Progress {
	p, _ := ctx.Value(progressKey{}).(*Progress)
	return p
}

func (p *Progress) setEnabled(enabled bool) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.enabled = enabled
}

func (p *Progress) Enabled() bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.enabled
}

func (p *Progress) beginWait() {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.waitStart = time.Now()
}

func (p *Progress) endWait() {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.waited += time.Since(p.waitStart)
	p.waitStart = time.Time{}
}

// TotalWait includes a reservation still in progress and uses a monotonic
// clock. An idle socket or a blocked underlying read does not advance it.
func (p *Progress) TotalWait() time.Duration {
	if p == nil {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.waitStart.IsZero() {
		return p.waited
	}
	return p.waited + time.Since(p.waitStart)
}
