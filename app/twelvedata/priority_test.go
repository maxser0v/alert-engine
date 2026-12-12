package twelvedata

import (
	"context"
	"testing"
	"time"
)

func TestBackgroundLeavesReservedCredits(t *testing.T) {
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	l := newLimiter(10)
	l.reserved = 3
	l.now = func() time.Time { return now }
	slept := false
	l.sleep = func(context.Context, time.Duration) error {
		slept = true
		now = now.Add(time.Minute) // the next minute starts
		return nil
	}
	bg := Background(context.Background())
	for i := 0; i < 7; i++ {
		if err := l.reserve(bg); err != nil || slept {
			t.Fatalf("background credit %d: err %v, slept %v", i, err, slept)
		}
	}
	// Background has used its 7; user requests still get the reserved 3 now.
	for i := 0; i < 3; i++ {
		if err := l.reserve(context.Background()); err != nil || slept {
			t.Fatalf("user credit %d: err %v, slept %v", i, err, slept)
		}
	}
	// The next background call must wait for the next minute.
	if err := l.reserve(bg); err != nil || !slept {
		t.Fatalf("background past its share: err %v, slept %v", err, slept)
	}
}
