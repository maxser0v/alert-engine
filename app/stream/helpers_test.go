package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"alertengine/app/alerts"
	"alertengine/app/condition"
	"alertengine/app/rules"
)

// fakeStore records changes in memory like the repository would persist them.
type fakeStore struct {
	mu         sync.Mutex
	alerts     []alerts.Alert
	ruleStates map[string]map[string]condition.State
	symStates  map[string]json.RawMessage
	symWrites  map[string]int
	singles    int // changes enqueued one by one
	groups     int // EnqueueAll calls
}

func newFakeStore() *fakeStore {
	return &fakeStore{ruleStates: map[string]map[string]condition.State{}, symStates: map[string]json.RawMessage{}, symWrites: map[string]int{}}
}

func (f *fakeStore) Enqueue(c alerts.Change) {
	f.mu.Lock()
	f.singles++
	f.mu.Unlock()
	f.apply(c)
}

func (f *fakeStore) apply(c alerts.Change) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c.Alert != nil {
		f.alerts = append(f.alerts, *c.Alert)
	}
	if rs := c.RuleState; rs != nil {
		if f.ruleStates[rs.RuleID] == nil {
			f.ruleStates[rs.RuleID] = map[string]condition.State{}
		}
		st := rs.State
		st.Prev = slices.Clone(st.Prev)
		f.ruleStates[rs.RuleID][rs.Symbol] = st
	}
	if s := c.Symbol; s != nil {
		f.symWrites[s.Symbol]++
		if string(s.Data) == "null" {
			delete(f.symStates, s.Symbol)
		} else {
			f.symStates[s.Symbol] = slices.Clone(s.Data)
		}
	}
}

func (f *fakeStore) EnqueueAll(changes []alerts.Change) {
	f.mu.Lock()
	f.groups++
	f.mu.Unlock()
	for _, c := range changes {
		f.apply(c)
	}
}

func (f *fakeStore) Barrier(context.Context) error { return nil }

func (f *fakeStore) LoadRuleStates(context.Context) (map[string]map[string]condition.State, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]map[string]condition.State{}
	for id, bySym := range f.ruleStates {
		out[id] = map[string]condition.State{}
		for sym, st := range bySym {
			st.Prev = slices.Clone(st.Prev)
			out[id][sym] = st
		}
	}
	return out, nil
}

func (f *fakeStore) LoadSymbolStates(context.Context) (map[string]json.RawMessage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]json.RawMessage{}
	for k, v := range f.symStates {
		out[k] = slices.Clone(v)
	}
	return out, nil
}

func (f *fakeStore) alertList() []alerts.Alert {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.alerts)
}

var t0 = time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)

func newTestService(t *testing.T, store AlertStore, warm Warmer) *Service {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	svc := NewService(Config{
		Shards: 4, Alerts: store, Warmup: warm,
		Now:           func() time.Time { return t0.Add(30 * time.Minute) },
		SnapshotEvery: time.Hour,
	})
	svc.warmRetry = 10 * time.Millisecond
	svc.batchWait = 5 * time.Millisecond
	if err := svc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	return svc
}

func mkRule(t testing.TB, id, user string, symbols []string, cond string) *rules.Rule {
	t.Helper()
	c, err := condition.Parse(json.RawMessage(cond))
	if err != nil {
		t.Fatalf("parse %s: %v", cond, err)
	}
	return &rules.Rule{ID: id, UserID: user, Symbols: symbols, Condition: json.RawMessage(cond), Kind: c.Kind(), Cond: c}
}

func cmp(left, op, right string) string {
	return fmt.Sprintf(`{"left":%s,"op":%q,"right":%s}`, left, op, right)
}

func val(v float64) string { return fmt.Sprintf(`{"value":%v}`, v) }

const priceOp = `{"price":{}}`

func smaOp(interval string, period int) string {
	return fmt.Sprintf(`{"indicator":{"name":"sma","interval":%q,"time_period":%d}}`, interval, period)
}

func tick(sym string, offset time.Duration, price float64) Tick {
	return Tick{Symbol: sym, Price: price, Time: t0.Add(offset)}
}

// minuteTicks emits two ticks per minute; the second one is the minute's close.
func minuteTicks(sym string, firstMinute int, closes ...float64) []Tick {
	var out []Tick
	for i, c := range closes {
		m := time.Duration(firstMinute+i) * time.Minute
		out = append(out, tick(sym, m+10*time.Second, c-1), tick(sym, m+40*time.Second, c))
	}
	return out
}

// indicatorValue reads an indicator of a symbol from inside its shard.
func indicatorValue(svc *Service, symbol string, ref *condition.IndicatorRef) (v float64, ok bool) {
	svc.inspect(symbol, func(sym *symbolState) {
		if sym != nil {
			v, ok = sym.Indicator(ref)
		}
	})
	return v, ok
}

func mustEval(t *testing.T, svc *Service, ticks ...Tick) {
	t.Helper()
	if err := svc.Eval(context.Background(), ticks); err != nil {
		t.Fatalf("Eval: %v", err)
	}
}
