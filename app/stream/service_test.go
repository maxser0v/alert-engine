package stream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"alertengine/app/condition"
	"alertengine/app/rules"
	"alertengine/app/twelvedata"
)

const (
	alwaysTrue  = `{"left":{"value":1},"op":"gt","right":{"value":0}}`
	alwaysFalse = `{"left":{"value":1},"op":"lt","right":{"value":0}}`
)

func TestAlwaysTrueFiresOnceAndAlwaysFalseNever(t *testing.T) {
	store := newFakeStore()
	svc := newTestService(t, store, nil)
	svc.RuleAdded(mkRule(t, "r1", "u1", []string{"EVAL:A"}, alwaysTrue))
	svc.RuleAdded(mkRule(t, "r2", "u1", []string{"EVAL:A"}, alwaysFalse))
	var ticks []Tick
	for i := 0; i < 200; i++ {
		ticks = append(ticks, tick("EVAL:A", time.Duration(i)*100*time.Millisecond, 1))
	}
	mustEval(t, svc, ticks...)
	mustEval(t, svc, tick("EVAL:A", time.Hour, 1))
	got := store.alertList()
	if len(got) != 1 || got[0].RuleID != "r1" || got[0].UserID != "u1" {
		t.Fatalf("want one alert from r1, got %+v", got)
	}
	if !got[0].TriggeredAt.Equal(t0) {
		t.Errorf("TriggeredAt = %v, want first tick %v", got[0].TriggeredAt, t0)
	}
}

func TestCrossesAboveNeedsPreviousTick(t *testing.T) {
	store := newFakeStore()
	svc := newTestService(t, store, nil)
	svc.RuleAdded(mkRule(t, "r1", "u1", []string{"EVAL:A"}, cmp(priceOp, "crosses_above", val(1))))
	// First tick is already above 1: no previous tick, so no crossing (S03).
	mustEval(t, svc, tick("EVAL:A", 0, 2))
	if n := len(store.alertList()); n != 0 {
		t.Fatalf("fired without a previous tick: %d alerts", n)
	}
	mustEval(t, svc, tick("EVAL:A", time.Second, 0.5), tick("EVAL:A", 2*time.Second, 1))
	crossAt := 3 * time.Second
	mustEval(t, svc, tick("EVAL:A", crossAt, 1.5), tick("EVAL:A", 4*time.Second, 1.6))
	got := store.alertList()
	if len(got) != 1 || !got[0].TriggeredAt.Equal(t0.Add(crossAt)) {
		t.Fatalf("want one alert at %v, got %+v", t0.Add(crossAt), got)
	}
	if got[0].Values["price"] != 1.5 {
		t.Errorf("values = %v", got[0].Values)
	}
	// Re-arms after being false, then fires again.
	mustEval(t, svc, tick("EVAL:A", 5*time.Second, 0.9), tick("EVAL:A", 6*time.Second, 1.1))
	if n := len(store.alertList()); n != 2 {
		t.Fatalf("want 2 alerts after re-cross, got %d", n)
	}
}

func TestAnyAndUserIsolation(t *testing.T) {
	store := newFakeStore()
	svc := newTestService(t, store, nil)
	anyCond := `{"any":[` + cmp(priceOp, "gt", val(10)) + `,` + cmp(priceOp, "lt", val(1)) + `]}`
	svc.RuleAdded(mkRule(t, "r1", "alice", []string{"EVAL:A"}, anyCond))
	svc.RuleAdded(mkRule(t, "r2", "bob", []string{"EVAL:A"}, anyCond))
	svc.RuleAdded(mkRule(t, "r3", "bob", []string{"EVAL:A"}, cmp(priceOp, "gt", val(100))))
	mustEval(t, svc, tick("EVAL:A", 0, 5), tick("EVAL:A", time.Second, 0.5), tick("EVAL:A", 2*time.Second, 5))
	counts := map[string]int{}
	for _, a := range store.alertList() {
		counts[a.UserID+"/"+a.RuleID]++
	}
	if len(counts) != 2 || counts["alice/r1"] != 1 || counts["bob/r2"] != 1 {
		t.Fatalf("counts = %v", counts)
	}
}

func TestMultiSymbolRuleKeepsSeparateState(t *testing.T) {
	store := newFakeStore()
	svc := newTestService(t, store, nil)
	svc.RuleAdded(mkRule(t, "r1", "u", []string{"EVAL:A", "EVAL:B", "EVAL:A"}, cmp(priceOp, "gt", val(10))))
	mustEval(t, svc,
		tick("EVAL:A", 0, 11), tick("EVAL:B", 0, 1), tick("EVAL:A", time.Second, 12),
		tick("EVAL:B", time.Second, 20), tick("EVAL:B", 2*time.Second, 21))
	got := store.alertList()
	if len(got) != 2 {
		t.Fatalf("want one alert per symbol, got %+v", got)
	}
	syms := got[0].Symbol + got[1].Symbol
	if !strings.Contains(syms, "EVAL:A") || !strings.Contains(syms, "EVAL:B") {
		t.Fatalf("symbols = %s", syms)
	}
}

func TestSMAOnEvalTicks(t *testing.T) {
	store := newFakeStore()
	svc := newTestService(t, store, nil)
	r := mkRule(t, "r1", "u", []string{"EVAL:S"}, cmp(priceOp, "crosses_above", smaOp("1min", 3)))
	svc.RuleAdded(r)
	ref := r.Cond.Indicators()[0]

	mustEval(t, svc, minuteTicks("EVAL:S", 0, 10, 10, 10)...)
	if _, ok := indicatorValue(svc, "EVAL:S", ref); ok {
		t.Fatal("sma has a value before three closed candles")
	}
	mustEval(t, svc, tick("EVAL:S", 3*time.Minute+5*time.Second, 10)) // closes minute 2
	if v, ok := indicatorValue(svc, "EVAL:S", ref); !ok || v != 10 {
		t.Fatalf("sma = %v, %v; want 10", v, ok)
	}
	crossAt := 3*time.Minute + 20*time.Second
	mustEval(t, svc, tick("EVAL:S", crossAt, 12), tick("EVAL:S", 3*time.Minute+30*time.Second, 13))
	got := store.alertList()
	if len(got) != 1 || !got[0].TriggeredAt.Equal(t0.Add(crossAt)) {
		t.Fatalf("want one alert at %v, got %+v", t0.Add(crossAt), got)
	}
	// Close minute 3 at 13, then minute 4: sma of the last 3 closes (10, 10, 13).
	mustEval(t, svc, tick("EVAL:S", 4*time.Minute, 20), tick("EVAL:S", 5*time.Minute, 20))
	want := (10.0 + 13 + 20) / 3
	if v, _ := indicatorValue(svc, "EVAL:S", ref); math.Abs(v-want) > 1e-9 {
		t.Fatalf("sma = %v, want %v", v, want)
	}
}

func TestRSIRuns(t *testing.T) {
	store := newFakeStore()
	svc := newTestService(t, store, nil)
	rsi := `{"indicator":{"name":"rsi","interval":"1min","time_period":3}}`
	r := mkRule(t, "r1", "u", []string{"EVAL:R"}, cmp(rsi, "gt", val(50)))
	svc.RuleAdded(r)
	mustEval(t, svc, minuteTicks("EVAL:R", 0, 1, 2, 3, 4, 5, 4, 5, 6)...)
	if v, ok := indicatorValue(svc, "EVAL:R", r.Cond.Indicators()[0]); !ok || v <= 0 || v > 100 {
		t.Fatalf("rsi = %v, %v", v, ok)
	}
}

func TestEvalValidationIsAllOrNothing(t *testing.T) {
	store := newFakeStore()
	svc := newTestService(t, store, nil)
	svc.RuleAdded(mkRule(t, "r1", "u", []string{"EVAL:A"}, cmp(priceOp, "gt", val(10))))
	mustEval(t, svc, tick("EVAL:A", time.Second, 1))

	bad := []Tick{
		tick("EVAL:A", 2*time.Second, 20), tick("EVAL:A", 3*time.Second, 21), tick("EVAL:A", 4*time.Second, 22),
		tick("EVAL:A", 3500*time.Millisecond, 23), // index 3: before the previous tick
	}
	err := svc.Eval(context.Background(), bad)
	var verr *ValidationError
	if !errors.As(err, &verr) || !strings.HasPrefix(verr.Msg, "ticks[3]: EVAL:A timestamp 2026-12-12T15:00:03.500Z is before the previous tick 2026-12-12T15:00:04.000Z") {
		t.Fatalf("err = %v", err)
	}
	if n := len(store.alertList()); n != 0 {
		t.Fatalf("a rejected request fired %d alerts", n)
	}
	// Nothing was applied: the same ticks with a fixed index 3 are accepted and fire once.
	bad[3] = tick("EVAL:A", 5*time.Second, 23)
	mustEval(t, svc, bad...)
	if n := len(store.alertList()); n != 1 {
		t.Fatalf("want 1 alert, got %d", n)
	}
	// Older than a previous request.
	if err := svc.Eval(context.Background(), []Tick{tick("EVAL:A", time.Second, 1)}); !errors.As(err, &verr) || !strings.HasPrefix(verr.Msg, "ticks[0]:") {
		t.Fatalf("err = %v", err)
	}
	// Equal timestamps are fine.
	mustEval(t, svc, tick("EVAL:A", 5*time.Second, 1), tick("EVAL:A", 5*time.Second, 1))
}

func TestEvalRejectsLiveSymbolsAndBadPrices(t *testing.T) {
	svc := newTestService(t, newFakeStore(), nil)
	var verr *ValidationError
	err := svc.Eval(context.Background(), []Tick{tick("EVAL:A", 0, 1), tick("EUR/USD", 0, 1)})
	if !errors.As(err, &verr) || verr.Msg != `ticks[1]: symbol "EUR/USD" is not an EVAL: symbol; /eval/ticks only accepts symbols starting with "EVAL:"` {
		t.Fatalf("err = %v", err)
	}
	err = svc.Eval(context.Background(), []Tick{tick("EVAL:A", 0, math.NaN())})
	if !errors.As(err, &verr) || !strings.Contains(verr.Msg, "ticks[0]") {
		t.Fatalf("err = %v", err)
	}
}

func TestRestartDoesNotRepeatAndKeepsCandles(t *testing.T) {
	store := newFakeStore()
	ctx := context.Background()
	cond := `{"all":[` + cmp(priceOp, "gt", val(1)) + `,` + cmp(smaOp("1min", 3), "gt", val(0)) + `]}`
	first := newTestService(t, store, nil)
	r := mkRule(t, "r1", "u", []string{"EVAL:A"}, cond)
	first.RuleAdded(r)
	// Closes 10, 20, 30 for minutes 0-2, then minute 3 is open at 40.
	mustEval(t, first, minuteTicks("EVAL:A", 0, 10, 20, 30, 40)...)
	if n := len(store.alertList()); n != 1 {
		t.Fatalf("want 1 alert before restart, got %d", n)
	}

	second := newTestService(t, store, nil)
	r2 := mkRule(t, "r1", "u", []string{"EVAL:A"}, cond)
	second.RuleAdded(r2)
	if err := second.Eval(ctx, []Tick{tick("EVAL:A", time.Second, 5)}); err == nil {
		t.Fatal("tick older than the persisted history was accepted after restart")
	}
	mustEval(t, second, tick("EVAL:A", 4*time.Minute, 50), tick("EVAL:A", 5*time.Minute, 50))
	if n := len(store.alertList()); n != 1 {
		t.Fatalf("restart repeated the alert: %d alerts", n)
	}
	// Closed so far: 10, 20, 30, 40, 50 -> sma(3) = (30+40+50)/3.
	if v, ok := indicatorValue(second, "EVAL:A", r2.Cond.Indicators()[0]); !ok || math.Abs(v-40) > 1e-9 {
		t.Fatalf("sma after restart = %v, %v; want 40", v, ok)
	}
}

func TestRemovedRuleForgetsLiveSymbolOnly(t *testing.T) {
	store := newFakeStore()
	svc := newTestService(t, store, nil)
	changes := 0
	var mu sync.Mutex
	svc.OnSymbolsChanged(func() { mu.Lock(); changes++; mu.Unlock() })
	r := mkRule(t, "r1", "u", []string{"EUR/USD", "EVAL:A", "BTC/USD"}, cmp(priceOp, "gt", val(1)))
	svc.RuleAdded(r)
	if got := svc.LiveSymbols(); len(got) != 2 || got[0] != "BTC/USD" || got[1] != "EUR/USD" {
		t.Fatalf("LiveSymbols = %v", got)
	}
	svc.Push(tick("EUR/USD", 0, 2))
	mustEval(t, svc, tick("EVAL:A", time.Second, 0.5))
	svc.RuleRemoved(r)
	if got := svc.LiveSymbols(); len(got) != 0 {
		t.Fatalf("LiveSymbols after remove = %v", got)
	}
	svc.sync()
	svc.inspect("EUR/USD", func(sym *symbolState) {
		if sym != nil {
			t.Error("live symbol state kept after its last rule was removed")
		}
	})
	svc.inspect("EVAL:A", func(sym *symbolState) {
		if sym == nil || !sym.hasPrice {
			t.Error("eval symbol state dropped with its last rule")
		}
	})
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := changes
		mu.Unlock()
		if n >= 2 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("OnSymbolsChanged not called for add and remove")
}

func TestTicksBeforeRuleBuildHistory(t *testing.T) {
	svc := newTestService(t, newFakeStore(), nil)
	mustEval(t, svc, minuteTicks("EVAL:H", 0, 10, 20, 30, 40)...)
	r := mkRule(t, "r1", "u", []string{"EVAL:H"}, cmp(priceOp, "crosses_above", smaOp("1min", 3)))
	svc.RuleAdded(r)
	// Closed so far: 10, 20, 30 (minute 3 is open): sma(3) = 20 at once.
	if v, ok := indicatorValue(svc, "EVAL:H", r.Cond.Indicators()[0]); !ok || v != 20 {
		t.Fatalf("sma = %v, %v; want 20 from earlier candles", v, ok)
	}
}

func TestOutOfOrderOnRulelessEvalSymbol(t *testing.T) {
	svc := newTestService(t, newFakeStore(), nil)
	mustEval(t, svc, tick("EVAL:N", 2*time.Second, 1))
	var verr *ValidationError
	err := svc.Eval(context.Background(), []Tick{tick("EVAL:N", time.Second, 1)})
	if !errors.As(err, &verr) || !strings.HasPrefix(verr.Msg, "ticks[0]: EVAL:N timestamp") {
		t.Fatalf("across batches: %v", err)
	}
	err = svc.Eval(context.Background(), []Tick{tick("EVAL:M", 5*time.Second, 1), tick("EVAL:M", 4*time.Second, 1)})
	if !errors.As(err, &verr) || !strings.HasPrefix(verr.Msg, "ticks[1]: EVAL:M timestamp") {
		t.Fatalf("within a batch: %v", err)
	}
}

func TestRestartKeepsRulelessEvalHistory(t *testing.T) {
	store := newFakeStore()
	first := newTestService(t, store, nil)
	mustEval(t, first, minuteTicks("EVAL:K", 0, 10, 20, 30, 40)...)

	second := newTestService(t, store, nil)
	var verr *ValidationError
	if err := second.Eval(context.Background(), []Tick{tick("EVAL:K", time.Second, 1)}); !errors.As(err, &verr) {
		t.Fatalf("old tick accepted after restart: %v", err)
	}
	r := mkRule(t, "r1", "u", []string{"EVAL:K"}, cmp(priceOp, "gt", smaOp("1min", 3)))
	second.RuleAdded(r)
	if v, ok := indicatorValue(second, "EVAL:K", r.Cond.Indicators()[0]); !ok || v != 20 {
		t.Fatalf("sma after restart = %v, %v; want 20", v, ok)
	}
}

// fakeWarmer returns fixed bars for every symbol once released.
type fakeWarmer struct {
	release chan struct{}
	bars    []twelvedata.Bar
	mu      sync.Mutex
	calls   []warmCall
	failing int                // whole-call failures to produce first
	perCall [][]twelvedata.Bar // optional: response of call i (last one repeats)
}

type warmCall struct {
	symbols  []string
	interval string
	n        int
}

func (w *fakeWarmer) TimeSeriesBatch(_ context.Context, symbols []string, interval string, n int) (map[string]twelvedata.Series, map[string]error, error) {
	<-w.release
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls = append(w.calls, warmCall{symbols: symbols, interval: interval, n: n})
	if w.failing > 0 {
		w.failing--
		return nil, nil, errors.New("rate limited")
	}
	bars := w.bars
	if len(w.perCall) > 0 {
		bars = w.perCall[min(len(w.calls), len(w.perCall))-1]
	}
	out := map[string]twelvedata.Series{}
	for _, sym := range symbols {
		out[sym] = twelvedata.Series{Bars: bars}
	}
	return out, nil, nil
}

func (w *fakeWarmer) callCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.calls)
}

func warmBars() []twelvedata.Bar {
	// 30 closed minutes before the fake clock's 15:30; closes 1..30.
	var bars []twelvedata.Bar
	for i := 0; i < 30; i++ {
		bars = append(bars, twelvedata.Bar{Time: t0.Add(time.Duration(i) * time.Minute), Close: float64(i + 1)})
	}
	return bars
}

func TestWarmupMergesAndKeepsOwnCloses(t *testing.T) {
	w := &fakeWarmer{release: make(chan struct{}), bars: warmBars(), failing: 1}
	svc := newTestService(t, newFakeStore(), w)
	r := mkRule(t, "r1", "u", []string{"EUR/USD"}, cmp(priceOp, "gt", smaOp("1min", 5)))
	svc.RuleAdded(r)
	ref := r.Cond.Indicators()[0]

	// Ticks arrive before the history: minute 15:30 closes at 100 on the first tick of 15:31.
	base := t0.Add(30 * time.Minute)
	svc.Push(Tick{Symbol: "EUR/USD", Price: 99, Time: base.Add(10 * time.Second)})
	svc.Push(Tick{Symbol: "EUR/USD", Price: 100, Time: base.Add(50 * time.Second)})
	svc.Push(Tick{Symbol: "EUR/USD", Price: 7, Time: base.Add(65 * time.Second)})
	svc.sync()
	if _, ok := indicatorValue(svc, "EUR/USD", ref); ok {
		t.Fatal("indicator has a value before warm-up")
	}
	close(w.release) // first call fails, the retry succeeds
	want := (27.0 + 28 + 29 + 30 + 100) / 5
	deadline := time.Now().Add(3 * time.Second)
	for {
		svc.Push(Tick{Symbol: "EUR/USD", Price: 7, Time: base.Add(66 * time.Second)})
		svc.sync()
		if v, ok := indicatorValue(svc, "EUR/USD", ref); ok {
			if math.Abs(v-want) > 1e-9 {
				t.Fatalf("sma = %v, want %v", v, want)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no indicator value after warm-up")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if w.callCount() < 2 {
		t.Errorf("calls = %d, want a retry after the failure", w.callCount())
	}
}

func TestWarmupGapIsRefetched(t *testing.T) {
	bars := warmBars()
	w := &fakeWarmer{release: make(chan struct{}), perCall: [][]twelvedata.Bar{bars[:29], bars}} // first lacks 15:29
	svc := newTestService(t, newFakeStore(), w)
	svc.gapWait = func(time.Time, time.Duration) time.Duration { return 10 * time.Millisecond }
	r := mkRule(t, "r1", "u", []string{"EUR/USD"}, cmp(priceOp, "gt", smaOp("1min", 5)))
	svc.RuleAdded(r)
	ref := r.Cond.Indicators()[0]
	// Own candle 15:30 closes (at 100) before the history arrives.
	base := t0.Add(30 * time.Minute)
	svc.Push(Tick{Symbol: "EUR/USD", Price: 100, Time: base.Add(10 * time.Second)})
	svc.Push(Tick{Symbol: "EUR/USD", Price: 7, Time: base.Add(65 * time.Second)})
	svc.sync()
	close(w.release)
	want := (27.0 + 28 + 29 + 30 + 100) / 5
	deadline := time.Now().Add(3 * time.Second)
	for {
		v, ok := indicatorValue(svc, "EUR/USD", ref)
		if ok && math.Abs(v-want) < 1e-9 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("sma = %v, %v; want %v after the gap re-fetch", v, ok, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
	svc.inspect("EUR/USD", func(sym *symbolState) {
		ring := &sym.find("1min").ring
		if ring.len() != 31 {
			t.Errorf("ring has %d candles, want 31", ring.len())
		}
		for i := 1; i < ring.len(); i++ {
			if ring.at(i).start-ring.at(i-1).start != 60 {
				t.Errorf("gap in ring at %d", i)
			}
		}
	})
	if w.callCount() != 2 {
		t.Errorf("calls = %d, want 2 (initial + gap re-fetch through the batcher)", w.callCount())
	}
}

func TestLiveTicksOutOfOrderAreDropped(t *testing.T) {
	store := newFakeStore()
	svc := newTestService(t, store, nil)
	svc.RuleAdded(mkRule(t, "r1", "u", []string{"EUR/USD"}, cmp(priceOp, "crosses_above", val(1))))
	svc.Push(tick("EUR/USD", time.Second, 0.5))
	svc.Push(tick("EUR/USD", 0, 2)) // older: ignored
	svc.Push(tick("EUR/USD", 2*time.Second, 0.6))
	svc.sync()
	if n := len(store.alertList()); n != 0 {
		t.Fatalf("out-of-order tick fired: %d", n)
	}
	svc.Push(tick("EUR/USD", 3*time.Second, 1.2))
	svc.sync()
	if n := len(store.alertList()); n != 1 {
		t.Fatalf("want 1 alert, got %d", n)
	}
}

func TestSnapshotLoopPersistsPreviousValues(t *testing.T) {
	store := newFakeStore()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc := NewService(Config{Shards: 2, Alerts: store, SnapshotEvery: 10 * time.Millisecond})
	if err := svc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	svc.RuleAdded(mkRule(t, "r1", "u", []string{"EUR/USD"}, cmp(priceOp, "gt", val(5))))
	svc.Push(tick("EUR/USD", time.Second, 1))
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		states, _ := store.LoadRuleStates(ctx)
		if st, ok := states["r1"]["EUR/USD"]; ok && len(st.Prev) == 1 && st.Prev[0].L == 1 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("snapshot loop did not persist the dirty state")
}

func TestWarmupIsBatchedPerInterval(t *testing.T) {
	w := &fakeWarmer{release: make(chan struct{}), bars: warmBars()}
	close(w.release)
	svc := newTestService(t, newFakeStore(), w)
	svc.batchWait = 300 * time.Millisecond // all rules land in one collection window
	const symbols = 130                    // more than one call's worth for 1min
	var first *condition.Condition
	for i := 0; i < symbols; i++ {
		sym := fmt.Sprintf("SYM%03d", i)
		r := mkRule(t, "r"+sym, "u", []string{sym}, cmp(priceOp, "gt", smaOp("1min", 5)))
		first = r.Cond
		svc.RuleAdded(r)
	}
	r5 := mkRule(t, "r5", "u", []string{"SYM000", "SYM001"}, cmp(priceOp, "gt", smaOp("5min", 3)))
	svc.RuleAdded(r5)
	ref := first.Indicators()[0]
	deadline := time.Now().Add(5 * time.Second)
	for {
		ok := true
		for _, sym := range []string{"SYM000", "SYM129"} {
			if _, has := indicatorValue(svc, sym, ref); !has {
				ok = false
			}
		}
		if ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("indicators not warmed")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if v, _ := indicatorValue(svc, "SYM129", ref); v != 28 {
		t.Errorf("sma = %v, want 28", v)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	perInterval := map[string]int{}
	for _, c := range w.calls {
		perInterval[c.interval]++
		if len(c.symbols) > 120 {
			t.Errorf("call with %d symbols", len(c.symbols))
		}
	}
	if perInterval["1min"] != 2 || perInterval["5min"] != 1 || len(w.calls) != 3 {
		t.Fatalf("calls per interval = %v (%d calls), want 1min:2 5min:1 for %d symbols", perInterval, len(w.calls), symbols)
	}
}

func TestLiveSymbolsCapOrderAndWarn(t *testing.T) {
	var logs bytes.Buffer
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc := NewService(Config{Shards: 2, Alerts: newFakeStore(), MaxLiveSymbols: 2,
		Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	if err := svc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	rule := func(id string, symbols ...string) {
		svc.RuleAdded(mkRule(t, id, "u", symbols, cmp(priceOp, "gt", val(1))))
	}
	rule("r1", "AAA", "BBB", "CCC")
	rule("r2", "CCC")
	rule("r3", "CCC", "BBB")
	// Rules: CCC 3, BBB 2, AAA 1 -> AAA is dropped.
	if got := svc.LiveSymbols(); len(got) != 2 || got[0] != "BBB" || got[1] != "CCC" {
		t.Fatalf("LiveSymbols = %v", got)
	}
	rule("r4", "DDD") // a second dropped symbol within the minute: no second warning
	svc.LiveSymbols()
	if n := strings.Count(logs.String(), "level=WARN"); n != 1 {
		t.Fatalf("want one warning per minute, got %d:\n%s", n, logs.String())
	}
	for _, id := range []string{"r1", "r2", "r3", "r4"} {
		svc.RuleRemoved(&rules.Rule{ID: id})
	}
	svc.LiveSymbols()
	if n := strings.Count(logs.String(), "level=INFO"); n != 1 {
		t.Fatalf("want one info line when the cap no longer drops symbols, got %d:\n%s", n, logs.String())
	}
}

func TestLiveCandlesSavedOncePerMinute(t *testing.T) {
	store := newFakeStore()
	var mu sync.Mutex
	clock := t0
	now := func() time.Time { mu.Lock(); defer mu.Unlock(); return clock }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc := NewService(Config{Shards: 2, Alerts: store, Now: now, SnapshotEvery: time.Hour})
	if err := svc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	svc.RuleAdded(mkRule(t, "r1", "u", []string{"EUR/USD"}, cmp(priceOp, "gt", smaOp("1min", 3))))
	flush := func() {
		svc.shardFor("EUR/USD").in <- msg{kind: msgSnapshot}
		svc.sync()
	}
	writes := func() int { store.mu.Lock(); defer store.mu.Unlock(); return store.symWrites["EUR/USD"] }

	for _, tk := range minuteTicks("EUR/USD", 0, 10, 20, 30, 40) { // minutes 0-2 closed, 3 open
		svc.Push(tk)
	}
	svc.sync()
	flush()
	if writes() != 1 {
		t.Fatalf("writes = %d, want 1 after the first candles closed", writes())
	}
	svc.Push(tick("EUR/USD", 4*time.Minute, 50)) // closes minute 3
	svc.sync()
	flush()
	if writes() != 1 {
		t.Fatalf("writes = %d, want no second save within a minute", writes())
	}
	mu.Lock()
	clock = clock.Add(61 * time.Second)
	mu.Unlock()
	flush()
	flush() // nothing closed since: no extra write
	if writes() != 2 {
		t.Fatalf("writes = %d, want 2", writes())
	}

	// Restart: the saved candles make the indicator ready without any warm-up.
	second := newTestService(t, store, nil)
	r := mkRule(t, "r1", "u", []string{"EUR/USD"}, cmp(priceOp, "gt", smaOp("1min", 3)))
	second.RuleAdded(r)
	if v, ok := indicatorValue(second, "EUR/USD", r.Cond.Indicators()[0]); !ok || v != 30 {
		t.Fatalf("sma after restart = %v, %v; want 30 (closes 20, 30, 40)", v, ok)
	}
}

func TestConcurrentEvalDifferentSymbols(t *testing.T) {
	store := newFakeStore()
	svc := newTestService(t, store, nil)
	const clients = 8
	for i := 0; i < clients; i++ {
		svc.RuleAdded(mkRule(t, fmt.Sprintf("r%d", i), "u", []string{fmt.Sprintf("EVAL:C%d", i)}, cmp(priceOp, "gt", val(1))))
	}
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sym := fmt.Sprintf("EVAL:C%d", i)
			for j := 0; j < 50; j++ {
				if err := svc.Eval(context.Background(), []Tick{tick(sym, time.Duration(j)*time.Second, 2)}); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if n := len(store.alertList()); n != clients {
		t.Fatalf("want %d alerts, got %d", clients, n)
	}
}

// Overlapping requests on one symbol: the persisted snapshot must be the
// state of the last processed batch, never an older one.
func TestConcurrentEvalSameSymbolKeepsNewestSnapshot(t *testing.T) {
	store := newFakeStore()
	svc := newTestService(t, store, nil)
	svc.RuleAdded(mkRule(t, "r1", "u", []string{"EVAL:S"}, cmp(priceOp, "gt", val(1e9))))
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				// Equal timestamps are allowed, so every request validates in any order.
				if err := svc.Eval(context.Background(), []Tick{tick("EVAL:S", time.Second, float64(i*100+j))}); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	var live float64
	svc.inspect("EVAL:S", func(sym *symbolState) { live = sym.price })
	var snap symbolSnapshot
	store.mu.Lock()
	raw := store.symStates["EVAL:S"]
	store.mu.Unlock()
	if err := json.Unmarshal(raw, &snap); err != nil || snap.LastPrice != live {
		t.Fatalf("snapshot price %v (%v), state price %v", snap.LastPrice, err, live)
	}
}

// After a restart a live symbol's indicators are empty until warm-up lands.
// Rules must not be evaluated in that gap: a missing indicator counts as
// false, which would reset Fired and repeat the alert once warm-up arrives.
func TestRestartWaitsForWarmupBeforeEvaluating(t *testing.T) {
	store := newFakeStore()
	cond := cmp(priceOp, "gt", smaOp("1min", 5)) // sma of the warm-up closes is about 28
	base := t0.Add(30 * time.Minute)
	at := base
	pushUntil := func(svc *Service, want int) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for len(store.alertList()) < want {
			at = at.Add(time.Second)
			svc.Push(Tick{Symbol: "EUR/USD", Price: 100, Time: at})
			svc.sync()
			if time.Now().After(deadline) {
				t.Fatalf("got %d alerts, want %d", len(store.alertList()), want)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}

	ready := &fakeWarmer{release: make(chan struct{}), bars: warmBars()}
	close(ready.release)
	first := newTestService(t, store, ready)
	first.RuleAdded(mkRule(t, "r1", "u", []string{"EUR/USD"}, cond))
	pushUntil(first, 1)

	slow := &fakeWarmer{release: make(chan struct{}), bars: warmBars()}
	second := newTestService(t, store, slow)
	r := mkRule(t, "r1", "u", []string{"EUR/USD"}, cond)
	second.RuleAdded(r)
	for i := 0; i < 3; i++ { // ticks while the warm-up is still pending
		at = at.Add(time.Second)
		second.Push(Tick{Symbol: "EUR/USD", Price: 100, Time: at})
	}
	second.sync()
	states, _ := store.LoadRuleStates(context.Background())
	if st := states["r1"]["EUR/USD"]; !st.Fired {
		t.Fatal("rule state was reset while warm-up was pending")
	}
	close(slow.release)
	deadline := time.Now().Add(3 * time.Second)
	for {
		at = at.Add(time.Second)
		second.Push(Tick{Symbol: "EUR/USD", Price: 100, Time: at})
		second.sync()
		if _, ok := indicatorValue(second, "EUR/USD", r.Cond.Indicators()[0]); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no indicator value after warm-up")
		}
		time.Sleep(5 * time.Millisecond)
	}
	at = at.Add(time.Second)
	second.Push(Tick{Symbol: "EUR/USD", Price: 100, Time: at})
	second.sync()
	if n := len(store.alertList()); n != 1 {
		t.Fatalf("restart repeated the alert: %d alerts", n)
	}
}

// An /eval/ticks request hands all its changes (alerts, rule states, symbol
// snapshots) to the store as one group, so a kill -9 cannot keep half of it.
func TestEvalCommitsRequestAsOneGroup(t *testing.T) {
	store := newFakeStore()
	svc := newTestService(t, store, nil)
	svc.RuleAdded(mkRule(t, "r1", "u", []string{"EVAL:A", "EVAL:B"}, cmp(priceOp, "gt", val(1))))
	mustEval(t, svc, tick("EVAL:A", 0, 2), tick("EVAL:B", 0, 2), tick("EVAL:A", time.Second, 0.5))
	store.mu.Lock()
	singles, groups := store.singles, store.groups
	store.mu.Unlock()
	if singles != 0 || groups != 1 {
		t.Fatalf("eval request: %d single changes, %d groups; want 0 and 1", singles, groups)
	}
	if n := len(store.alertList()); n != 2 {
		t.Fatalf("alerts = %d, want 2", n)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.symStates["EVAL:A"] == nil || store.symStates["EVAL:B"] == nil {
		t.Fatal("symbol snapshots not in the group")
	}
}
