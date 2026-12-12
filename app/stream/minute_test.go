package stream

import (
	"math"
	"testing"
	"time"
)

// liveTick is a WebSocket price: it arrives at arrival and belongs to the
// provider's minute.
func liveTick(sym string, arrival time.Duration, minute int, price float64) Tick {
	return Tick{Symbol: sym, Price: price, Time: t0.Add(arrival), Minute: t0.Add(time.Duration(minute) * time.Minute)}
}

func closes(s *series) []float64 {
	var out []float64
	for _, c := range s.ring.ordered() {
		out = append(out, c.close)
	}
	return out
}

func TestLiveTriggeredAtIsArrivalAndCandlesUseProviderMinute(t *testing.T) {
	store := newFakeStore()
	svc := newTestService(t, store, nil)
	r := mkRule(t, "r1", "u", []string{"EUR/USD"}, cmp(smaOp("1min", 2), "gt", val(0)))
	svc.RuleAdded(r)
	svc.RuleAdded(mkRule(t, "r2", "u", []string{"EUR/USD"}, cmp(priceOp, "gt", val(5))))

	svc.Push(liveTick("EUR/USD", 30*time.Second, 0, 10))
	// Arrives after 09:01 but belongs to minute 0: it is minute 0's close.
	svc.Push(liveTick("EUR/USD", 61500*time.Millisecond, 0, 11))
	svc.Push(liveTick("EUR/USD", 90*time.Second, 1, 20))
	svc.Push(liveTick("EUR/USD", 2*time.Minute+5*time.Second, 2, 30)) // closes minute 1
	svc.sync()

	if v, ok := indicatorValue(svc, "EUR/USD", r.Cond.Indicators()[0]); !ok || math.Abs(v-15.5) > 1e-9 {
		t.Fatalf("sma(2) = %v, %v; want (11+20)/2 = 15.5", v, ok)
	}
	got := store.alertList()
	if len(got) != 2 {
		t.Fatalf("want 2 alerts, got %+v", got)
	}
	for _, a := range got {
		want := t0.Add(30 * time.Second) // price rule: first tick
		if a.RuleID == "r1" {
			want = t0.Add(2*time.Minute + 5*time.Second) // sma ready on the closing tick
		}
		if !a.TriggeredAt.Equal(want) {
			t.Errorf("%s triggered_at %s, want arrival %s", a.RuleID, a.TriggeredAt, want)
		}
	}
}

func TestCorrectionFixesClosedCandleButNotPrice(t *testing.T) {
	store := newFakeStore()
	svc := newTestService(t, store, nil)
	r := mkRule(t, "r1", "u", []string{"EUR/USD"}, cmp(smaOp("1min", 2), "gt", val(100)))
	svc.RuleAdded(r)
	svc.RuleAdded(mkRule(t, "r2", "u", []string{"EUR/USD"}, cmp(priceOp, "lt", val(15))))

	svc.Push(liveTick("EUR/USD", 20*time.Second, 0, 16))
	svc.Push(liveTick("EUR/USD", 70*time.Second, 1, 20))  // closes minute 0 at 16
	svc.Push(liveTick("EUR/USD", 75*time.Second, 0, 12))  // correction: minute 0 closed at 12
	svc.Push(liveTick("EUR/USD", 125*time.Second, 2, 30)) // closes minute 1 at 20
	svc.sync()

	if v, ok := indicatorValue(svc, "EUR/USD", r.Cond.Indicators()[0]); !ok || math.Abs(v-16) > 1e-9 {
		t.Fatalf("sma(2) = %v, %v; want (12+20)/2 = 16", v, ok)
	}
	var price float64
	svc.inspect("EUR/USD", func(sym *symbolState) { price = sym.price })
	if price != 30 {
		t.Fatalf("price %v, want 30", price)
	}
	if got := store.alertList(); len(got) != 0 {
		t.Fatalf("a correction is not the current price, yet alerts fired: %+v", got)
	}
}

func TestSeriesCorrections(t *testing.T) {
	m := func(n int) time.Time { return t0.Add(time.Duration(n) * time.Minute) }

	t.Run("older minute does not replace a newer close", func(t *testing.T) {
		s := newSeries("5min", 5*time.Minute)
		s.update(m(5), 1)
		s.update(m(9), 2)
		s.update(m(10), 3) // closes 09:05 at 2 (set at minute 9)
		if s.update(m(7), 9) {
			t.Fatal("minute 7 replaced the close set at minute 9")
		}
		if !s.update(m(9), 4) {
			t.Fatal("a correction of minute 9 was ignored")
		}
		if got := closes(s); len(got) != 1 || got[0] != 4 {
			t.Fatalf("closes %v, want [4]", got)
		}
	})

	t.Run("older minute inside the open candle", func(t *testing.T) {
		s := newSeries("5min", 5*time.Minute)
		s.update(m(5), 1)
		s.update(m(7), 2)
		s.update(m(6), 9)
		if s.openClose != 2 {
			t.Fatalf("open close %v, want 2", s.openClose)
		}
	})

	t.Run("late first price of a minute gets its candle", func(t *testing.T) {
		s := newSeries("1min", time.Minute)
		s.update(m(0), 1)
		s.update(m(2), 3)
		if !s.update(m(1), 2) {
			t.Fatal("late minute 1 was dropped")
		}
		if got := closes(s); len(got) != 2 || got[0] != 1 || got[1] != 2 {
			t.Fatalf("closes %v, want [1 2]", got)
		}
		if s.update(m(-1), 7) {
			t.Fatal("a minute older than every candle was inserted")
		}
	})
}

func TestCandleLastSurvivesSnapshot(t *testing.T) {
	s := newSeries("1min", time.Minute)
	s.update(t0, 1)
	s.update(t0.Add(time.Minute), 2)
	r := newSeries("1min", time.Minute)
	r.restore(s.snapshot(0))
	if c, _ := r.ring.last(); c.last != t0.Unix() || !r.openLast.Equal(t0.Add(time.Minute)) {
		t.Fatalf("restored last %d, open last %s", c.last, r.openLast)
	}
	if r.update(t0.Add(-time.Second), 9) {
		t.Fatal("restored candle took an older price")
	}
}
