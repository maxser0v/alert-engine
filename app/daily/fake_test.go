package daily

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"alertengine/app/alerts"
	"alertengine/app/condition"
	"alertengine/app/rules"
	"alertengine/app/twelvedata"
)

// fakeData serves candles from evals/public_candles.json (or from set()).
type fakeData struct {
	mu         sync.Mutex
	series     map[string]twelvedata.Series
	ind        map[string][]twelvedata.Point // key: symbol|name
	earnings   map[string]json.RawMessage
	calls      map[string]int
	prefetched []string
}

func newFakeData() *fakeData {
	return &fakeData{
		series:   map[string]twelvedata.Series{},
		ind:      map[string][]twelvedata.Point{},
		earnings: map[string]json.RawMessage{},
		calls:    map[string]int{},
	}
}

// loadPublicCandles reads the public eval candles into a fake API.
func loadPublicCandles(t *testing.T) *fakeData {
	t.Helper()
	raw, err := os.ReadFile("../../evals/public_candles.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Candles map[string][]struct {
			Date  string  `json:"date"`
			Close float64 `json:"close"`
			RSI   float64 `json:"rsi_14"`
			SMA   float64 `json:"sma_20"`
		} `json:"candles"`
		Earnings map[string]json.RawMessage `json:"earnings"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	f := newFakeData()
	for symbol, rows := range file.Candles {
		sr := twelvedata.Series{ExchangeTimezone: "America/New_York", Type: "Common Stock"}
		switch symbol {
		case "SPY":
			sr.Type = "ETF"
		case "BTC/USD", "ETH/USD":
			sr.ExchangeTimezone, sr.Type = "UTC", "Digital Currency"
		case "EUR/USD", "GBP/USD":
			sr.ExchangeTimezone, sr.Type = "UTC", "Physical Currency"
		}
		var rsi, sma []twelvedata.Point
		for _, r := range rows {
			sr.Bars = append(sr.Bars, twelvedata.Bar{Date: r.Date, Close: r.Close})
			rsi = append(rsi, twelvedata.Point{Date: r.Date, Values: map[string]float64{"rsi": r.RSI}})
			sma = append(sma, twelvedata.Point{Date: r.Date, Values: map[string]float64{"sma": r.SMA}})
		}
		f.series[symbol] = sr
		f.ind[symbol+"|rsi"] = rsi
		f.ind[symbol+"|sma"] = sma
	}
	for symbol, e := range file.Earnings {
		f.earnings[symbol] = e
	}
	return f
}

func tail[T any](rows []T, n int) []T {
	if n < len(rows) {
		return rows[len(rows)-n:]
	}
	return rows
}

func (f *fakeData) count(call string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[call]
}

func (f *fakeData) TimeSeries(_ context.Context, symbol, _ string, n int) (twelvedata.Series, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls["series"]++
	sr, ok := f.series[symbol]
	if !ok {
		return twelvedata.Series{}, twelvedata.ErrNotFound
	}
	sr.Bars = tail(sr.Bars, n)
	return sr, nil
}

func (f *fakeData) Indicator(_ context.Context, symbol string, ref *condition.IndicatorRef, n int) ([]twelvedata.Point, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls["indicator"]++
	pts, ok := f.ind[symbol+"|"+ref.Name]
	if !ok {
		return nil, twelvedata.ErrNotFound
	}
	return tail(pts, n), nil
}

func (f *fakeData) Endpoint(_ context.Context, endpoint, symbol string) (json.RawMessage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls["endpoint"]++
	if endpoint != "earnings" || f.earnings[symbol] == nil {
		return nil, twelvedata.ErrNotFound
	}
	return f.earnings[symbol], nil
}

// fakeStore records what the engine enqueues.
type fakeStore struct {
	mu      sync.Mutex
	changes []alerts.Change
	states  map[string]map[string]condition.State
}

func (s *fakeStore) Enqueue(c alerts.Change) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.changes = append(s.changes, c)
}

func (s *fakeStore) LoadRuleStates(context.Context) (map[string]map[string]condition.State, error) {
	return s.states, nil
}

func (s *fakeStore) alerts() []alerts.Alert {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []alerts.Alert
	for _, c := range s.changes {
		if c.Alert != nil {
			out = append(out, *c.Alert)
		}
	}
	return out
}

// lastState is the newest state enqueued for a rule and symbol.
func (s *fakeStore) lastState(ruleID, symbol string) (condition.State, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := len(s.changes) - 1; i >= 0; i-- {
		if rs := s.changes[i].RuleState; rs != nil && rs.RuleID == ruleID && rs.Symbol == symbol {
			return rs.State, true
		}
	}
	return condition.State{}, false
}

// newRule compiles a condition the way the rules service does.
func newRule(t *testing.T, id string, symbols []string, cond string) *rules.Rule {
	t.Helper()
	c, err := condition.Parse(json.RawMessage(cond))
	if err != nil {
		t.Fatal(err)
	}
	return &rules.Rule{ID: id, UserID: "u1", Name: id, Symbols: symbols, Condition: json.RawMessage(cond), Kind: c.Kind(), Cond: c}
}

func at(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

func (f *fakeData) PrefetchTimeSeries(_ context.Context, symbols []string, _ string, n int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls["prefetch_series"]++
	f.prefetched = append(f.prefetched, fmt.Sprintf("series:%d:%d", len(symbols), n))
	return nil
}

func (f *fakeData) PrefetchIndicator(_ context.Context, symbols []string, ref *condition.IndicatorRef, n int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls["prefetch_indicator"]++
	f.prefetched = append(f.prefetched, fmt.Sprintf("%s:%d:%d", ref.Instance, len(symbols), n))
	return nil
}
