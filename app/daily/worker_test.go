package daily

import (
	"context"
	"fmt"
	"testing"
	"time"

	"alertengine/app/condition"
	"alertengine/app/rules"
	"alertengine/app/twelvedata"
)

// clock is a settable time source for the worker tests.
type clock struct{ now time.Time }

func (c *clock) Now() time.Time { return c.now }

const crossAbove100 = `{"left":{"price":{}},"op":"crosses_above","right":{"value":100}}`

// cryptoSeries has closes for consecutive days ending on the given date.
func cryptoSeries(endDate string, closes ...float64) twelvedata.Series {
	sr := twelvedata.Series{ExchangeTimezone: "UTC", Type: "Digital Currency"}
	end, _ := time.Parse(dateLayout, endDate)
	for i, c := range closes {
		day := end.AddDate(0, 0, i-len(closes)+1)
		sr.Bars = append(sr.Bars, twelvedata.Bar{Date: day.Format(dateLayout), Close: c})
	}
	return sr
}

func startWorker(t *testing.T, data *fakeData, store *fakeStore, clk *clock) *Service {
	t.Helper()
	svc := NewService(Config{Data: data, Alerts: store, Now: clk.Now, Poll: time.Hour})
	if err := svc.loadStates(context.Background()); err != nil { // like Start, without the goroutine
		t.Fatal(err)
	}
	return svc
}

// round runs one worker round synchronously; these tests skip the goroutine.
func round(svc *Service) { svc.round(context.Background()) }

func TestLiveRuleFiresOnceOnNewBar(t *testing.T) {
	data := newFakeData()
	data.series["BTC/USD"] = cryptoSeries("2026-12-11", 90, 95)
	store := &fakeStore{}
	clk := &clock{now: at("2026-12-12T01:00:00Z")}
	svc := startWorker(t, data, store, clk)

	svc.RuleAdded(dailyRule(t, "r1", "BTC/USD", crossAbove100))
	round(svc)
	if n := len(store.alerts()); n != 0 {
		t.Fatalf("seeding fired %d alerts", n)
	}

	// Next day a bar closes above 100.
	data.series["BTC/USD"] = cryptoSeries("2026-12-12", 90, 95, 105)
	clk.now = at("2026-12-13T01:00:00Z")
	round(svc)
	got := store.alerts()
	if len(got) != 1 || got[0].TriggeredAt != at("2026-12-12T00:00:00Z") || got[0].Values["price"] != 105 {
		t.Fatalf("alerts = %+v", got)
	}
	if got[0].DetectedAt != clk.now || got[0].UserID != "u1" || got[0].RuleID != "r1" {
		t.Errorf("alert = %+v", got[0])
	}

	// Polling again with the same bar does nothing, and costs no credits.
	calls := data.count("series")
	round(svc)
	round(svc)
	if len(store.alerts()) != 1 || data.count("series") != calls {
		t.Errorf("repoll: %d alerts, %d extra series calls", len(store.alerts()), data.count("series")-calls)
	}
}

func TestNewRuleThatIsAlreadyTrueFiresOnce(t *testing.T) {
	data := newFakeData()
	data.series["BTC/USD"] = cryptoSeries("2026-12-11", 90, 120, 130)
	store := &fakeStore{}
	svc := startWorker(t, data, store, &clock{now: at("2026-12-12T01:00:00Z")})
	svc.RuleAdded(dailyRule(t, "r1", "BTC/USD", `{"left":{"price":{}},"op":"gt","right":{"value":100}}`))
	round(svc)
	round(svc)
	if got := store.alerts(); len(got) != 1 || got[0].Values["price"] != 130 {
		t.Fatalf("alerts = %+v", got)
	}
}

func TestRestartWithPersistedStateDoesNotRepeat(t *testing.T) {
	data := newFakeData()
	data.series["BTC/USD"] = cryptoSeries("2026-12-11", 90, 95, 105)
	clk := &clock{now: at("2026-12-12T01:00:00Z")}
	rule := dailyRule(t, "r1", "BTC/USD", crossAbove100)

	first := &fakeStore{}
	svc := startWorker(t, data, first, clk)
	svc.RuleAdded(rule)
	round(svc)
	if len(first.alerts()) != 1 {
		t.Fatalf("first run: %+v", first.alerts())
	}
	saved, ok := first.lastState("r1", "BTC/USD")
	if !ok || saved.AsOf.IsZero() {
		t.Fatalf("state not persisted: %+v", saved)
	}

	// kill -9 and relaunch: the persisted state comes back from the store.
	second := &fakeStore{states: map[string]map[string]condition.State{"r1": {"BTC/USD": saved}}}
	calls := data.count("series")
	svc = startWorker(t, data, second, clk)
	svc.RuleAdded(rule)
	round(svc)
	if len(second.alerts()) != 0 || data.count("series") != calls {
		t.Errorf("after restart: %d alerts, %d series calls", len(second.alerts()), data.count("series")-calls)
	}

	// A later bar is still evaluated after the restart.
	data.series["BTC/USD"] = cryptoSeries("2026-12-13", 90, 95, 105, 99, 101)
	clk.now = at("2026-12-14T01:00:00Z")
	round(svc)
	if got := second.alerts(); len(got) != 1 || got[0].Values["price"] != 101 {
		t.Errorf("after restart + new bars: %+v", got)
	}
}

func TestStockWaitsOneHourWhenBarIsMissing(t *testing.T) {
	data := newFakeData()
	// Friday 2026-12-11 is the newest bar; on Monday 17:00 ET the API has no Monday bar yet.
	data.series["AAPL"] = twelvedata.Series{ExchangeTimezone: "America/New_York", Type: "Common Stock",
		Bars: []twelvedata.Bar{{Date: "2026-12-10", Close: 90}, {Date: "2026-12-11", Close: 95}}}
	data.ind["AAPL|rsi"] = []twelvedata.Point{{Date: "2026-12-10", Values: map[string]float64{"rsi": 50}}, {Date: "2026-12-11", Values: map[string]float64{"rsi": 40}}}
	store := &fakeStore{}
	clk := &clock{now: at("2026-12-14T22:00:00Z")}
	svc := startWorker(t, data, store, clk)
	svc.RuleAdded(newRule(t, "r1", []string{"AAPL"}, `{"left":{"indicator":{"name":"rsi","interval":"1day"}},"op":"lt","right":{"value":45}}`))
	round(svc) // seeds on Friday's bar (fires: RSI 40 < 45)
	if len(store.alerts()) != 1 {
		t.Fatalf("alerts = %+v", store.alerts())
	}

	calls := data.count("series")
	round(svc) // Monday's bar is expected but missing: first miss was recorded at seeding
	clk.now = clk.now.Add(30 * time.Minute)
	round(svc)
	if data.count("series") != calls {
		t.Errorf("fetched again within the hour: %d calls", data.count("series")-calls)
	}

	data.series["AAPL"] = twelvedata.Series{ExchangeTimezone: "America/New_York", Type: "Common Stock",
		Bars: []twelvedata.Bar{{Date: "2026-12-10", Close: 90}, {Date: "2026-12-11", Close: 95}, {Date: "2026-12-14", Close: 96}}}
	data.ind["AAPL|rsi"] = append(data.ind["AAPL|rsi"], twelvedata.Point{Date: "2026-12-14", Values: map[string]float64{"rsi": 41}})
	clk.now = clk.now.Add(40 * time.Minute)
	round(svc)
	if data.count("series") != calls+1 {
		t.Errorf("series calls = %d, want %d", data.count("series"), calls+1)
	}
	st, _ := store.lastState("r1", "AAPL")
	if st.AsOf != at("2026-12-14T00:00:00Z") {
		t.Errorf("AsOf = %v", st.AsOf)
	}
	if len(store.alerts()) != 1 {
		t.Errorf("RSI stayed below 45, must not fire again: %+v", store.alerts())
	}
}

func TestOneFetchPerSymbolForManyRules(t *testing.T) {
	data := loadPublicCandles(t)
	store := &fakeStore{}
	svc := startWorker(t, data, store, &clock{now: publicNow})
	for _, id := range []string{"a", "b", "c"} {
		svc.RuleAdded(newRule(t, id, []string{"BTC/USD"}, `{"left":{"indicator":{"name":"rsi","interval":"1day"}},"op":"lt","right":{"value":31}}`))
	}
	round(svc)
	if data.count("series") != 1 || data.count("indicator") != 1 {
		t.Errorf("series=%d indicator=%d, want 1 each", data.count("series"), data.count("indicator"))
	}
	if len(store.alerts()) != 3 {
		t.Errorf("alerts = %d, want one per rule", len(store.alerts()))
	}
}

func TestRuleRemovedStopsEvaluation(t *testing.T) {
	data := newFakeData()
	data.series["BTC/USD"] = cryptoSeries("2026-12-11", 90, 95, 105)
	store := &fakeStore{}
	svc := startWorker(t, data, store, &clock{now: at("2026-12-12T01:00:00Z")})
	r := dailyRule(t, "r1", "BTC/USD", crossAbove100)
	svc.RuleAdded(r)
	svc.RuleRemoved(r)
	round(svc)
	if len(store.changes) != 0 || data.count("series") != 0 {
		t.Errorf("removed rule still evaluated: %d changes", len(store.changes))
	}
}

func TestStreamRulesAreIgnored(t *testing.T) {
	svc := startWorker(t, newFakeData(), &fakeStore{}, &clock{now: publicNow})
	svc.RuleAdded(newRule(t, "s", []string{"EUR/USD"}, `{"left":{"price":{}},"op":"gt","right":{"value":1}}`))
	if len(svc.rules) != 0 {
		t.Error("stream rule was registered")
	}
}

func TestWorkerGoroutineEvaluatesAddedRule(t *testing.T) {
	data := newFakeData()
	data.series["BTC/USD"] = cryptoSeries("2026-12-11", 90, 120)
	store := &fakeStore{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc := NewService(Config{Data: data, Alerts: store, Now: func() time.Time { return at("2026-12-12T01:00:00Z") }, Poll: time.Hour})
	if err := svc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	svc.RuleAdded(dailyRule(t, "r1", "BTC/USD", `{"left":{"price":{}},"op":"gt","right":{"value":100}}`))
	deadline := time.Now().Add(2 * time.Second)
	for len(store.alerts()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if len(store.alerts()) != 1 {
		t.Fatalf("alerts = %+v", store.alerts())
	}
}

// dailyRule forces Kind daily: price-only rules are stream rules in real life,
// but they let these tests drive the worker with bare closes.
func dailyRule(t *testing.T, id, symbol, cond string) *rules.Rule {
	t.Helper()
	r := newRule(t, id, []string{symbol}, cond)
	r.Kind = condition.KindDaily
	return r
}

// Many due symbols: one batched prefetch per kind, every symbol evaluated, no races.
func TestRoundPrefetchesInBatchesAndEvaluatesAll(t *testing.T) {
	data := newFakeData()
	store := &fakeStore{}
	svc := startWorker(t, data, store, &clock{now: at("2026-12-12T01:00:00Z")})
	const symbols = 50
	for i := range symbols {
		symbol := fmt.Sprintf("C%d/USD", i)
		data.series[symbol] = cryptoSeries("2026-12-11", 90, 120)
		data.ind[symbol+"|rsi"] = []twelvedata.Point{
			{Date: "2026-12-10", Values: map[string]float64{"rsi": 50}},
			{Date: "2026-12-11", Values: map[string]float64{"rsi": 20}},
		}
		svc.RuleAdded(newRule(t, fmt.Sprintf("r%d", i), []string{symbol}, `{"left":{"indicator":{"name":"rsi","interval":"1day"}},"op":"lt","right":{"value":30}}`))
	}
	round(svc)
	if data.count("prefetch_series") != 1 || data.count("prefetch_indicator") != 1 {
		t.Errorf("prefetch calls: series=%d indicator=%d, want 1 each (%v)", data.count("prefetch_series"), data.count("prefetch_indicator"), data.prefetched)
	}
	if want := fmt.Sprintf("series:%d:%d", symbols, liveBars); data.prefetched[0] != want {
		t.Errorf("prefetched %q, want %q", data.prefetched[0], want)
	}
	if n := len(store.alerts()); n != symbols {
		t.Errorf("alerts = %d, want %d", n, symbols)
	}
	round(svc)
	if data.count("prefetch_series") != 1 {
		t.Error("second round with nothing due prefetched again")
	}
}
