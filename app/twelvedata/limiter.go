package twelvedata

import (
	"context"
	"sync"
	"time"
)

// limiter hands out credits in wall-clock minute windows, the way Twelve Data
// counts them. The clock and sleep are fields so tests can fake time.
type limiter struct {
	mu          sync.Mutex
	perMinute   int
	reserved    int // credits per minute that background work may not use
	windowStart time.Time
	used        int
	now         func() time.Time
	sleep       func(ctx context.Context, d time.Duration) error
}

func newLimiter(perMinute int) *limiter {
	return &limiter{perMinute: perMinute, now: time.Now, sleep: sleepCtx}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// roll starts a fresh window when the minute has changed. Caller holds mu.
func (l *limiter) roll(now time.Time) time.Time {
	w := now.Truncate(time.Minute)
	if !w.Equal(l.windowStart) {
		l.windowStart = w
		l.used = 0
	}
	return w
}

// reserve takes one credit, sleeping until the next minute if this one is
// spent. Background work stops short of the share reserved for user requests.
func (l *limiter) reserve(ctx context.Context) error {
	for {
		l.mu.Lock()
		limit := l.perMinute
		if isBackground(ctx) {
			limit -= l.reserved
		}
		now := l.now()
		w := l.roll(now)
		if l.used < limit {
			l.used++
			l.mu.Unlock()
			return nil
		}
		wait := w.Add(time.Minute).Sub(now)
		l.mu.Unlock()
		if err := l.sleep(ctx, wait); err != nil {
			return err
		}
	}
}

// exhaust marks the current minute as fully spent (the server said 429).
func (l *limiter) exhaust() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.roll(l.now())
	l.used = l.perMinute
}

func (l *limiter) usedThisMinute() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.roll(l.now())
	return l.used
}
