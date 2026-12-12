package stream

import (
	"context"
	"sync"
	"testing"
	"time"
)

// fakePrices answers Prices with fixed values and records what was asked.
type fakePrices struct {
	mu     sync.Mutex
	prices map[string]float64
	asked  [][]string
}

func (f *fakePrices) Prices(_ context.Context, symbols []string) (map[string]float64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.asked = append(f.asked, append([]string(nil), symbols...))
	out := map[string]float64{}
	for _, s := range symbols {
		if p, ok := f.prices[s]; ok {
			out[s] = p
		}
	}
	return out, nil
}

func (f *fakePrices) lastAsked() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.asked) == 0 {
		return nil
	}
	return f.asked[len(f.asked)-1]
}

func TestOverflowSymbolsArePolledAndFire(t *testing.T) {
	store := newFakeStore()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc := NewService(Config{Shards: 2, Alerts: store, MaxLiveSymbols: 1, Now: func() time.Time { return t0 }})
	if err := svc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	svc.RuleAdded(mkRule(t, "r1", "u", []string{"AAA", "BBB"}, cmp(priceOp, "gt", val(1))))
	svc.RuleAdded(mkRule(t, "r2", "u", []string{"AAA"}, cmp(priceOp, "gt", val(1))))
	// AAA has 2 rules and takes the one WebSocket slot; BBB overflows.
	if got := svc.OverflowSymbols(); len(got) != 1 || got[0] != "BBB" {
		t.Fatalf("OverflowSymbols = %v", got)
	}

	src := &fakePrices{prices: map[string]float64{"BBB": 5, "REFUSED": 7}}
	go RunPoller(ctx, svc, src, func() []string { return []string{"REFUSED"} }, 5*time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for len(store.alertList()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	got := store.alertList()
	if len(got) != 1 || got[0].Symbol != "BBB" || !got[0].TriggeredAt.Equal(t0) {
		t.Fatalf("want one BBB alert at %s, got %+v", t0, got)
	}
	if asked := src.lastAsked(); len(asked) != 2 || asked[0] != "BBB" || asked[1] != "REFUSED" {
		t.Fatalf("polled %v, want [BBB REFUSED]", asked)
	}
}

func TestNoOverflowWithoutCap(t *testing.T) {
	svc := newTestService(t, newFakeStore(), nil)
	svc.RuleAdded(mkRule(t, "r1", "u", []string{"AAA", "BBB"}, cmp(priceOp, "gt", val(1))))
	if got := svc.OverflowSymbols(); len(got) != 0 {
		t.Fatalf("OverflowSymbols = %v, want none", got)
	}
}
