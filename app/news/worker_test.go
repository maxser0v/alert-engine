package news

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"alertengine/app/alerts"
	"alertengine/app/condition"
	"alertengine/app/rules"
	"alertengine/app/twelvedata"
)

// fakeFeed serves a fixed list of items per symbol and counts calls.
type fakeFeed struct {
	mu    sync.Mutex
	items map[string][]twelvedata.PressRelease
	calls map[string]int
}

func (f *fakeFeed) PressReleases(_ context.Context, symbol string, _ int) ([]twelvedata.PressRelease, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[symbol]++
	if f.items[symbol] == nil {
		return nil, twelvedata.ErrNotFound
	}
	return f.items[symbol], nil
}

// fakeStore records alerts and keeps the last state per (rule, symbol), like
// the real repository after a commit.
type fakeStore struct {
	mu     sync.Mutex
	alerts []alerts.Alert
	states map[string]map[string]condition.State
}

func (s *fakeStore) Enqueue(c alerts.Change) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c.Alert != nil {
		s.alerts = append(s.alerts, *c.Alert)
	}
	if rs := c.RuleState; rs != nil {
		if s.states[rs.RuleID] == nil {
			s.states[rs.RuleID] = map[string]condition.State{}
		}
		st := rs.State
		st.Seen = append([]string(nil), st.Seen...)
		s.states[rs.RuleID][rs.Symbol] = st
	}
}

func (s *fakeStore) LoadRuleStates(context.Context) (map[string]map[string]condition.State, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]map[string]condition.State{}
	for id, bySymbol := range s.states {
		out[id] = map[string]condition.State{}
		for sym, st := range bySymbol {
			out[id][sym] = st
		}
	}
	return out, nil
}

var created = time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)

func item(id string, at time.Time, title string) twelvedata.PressRelease {
	return twelvedata.PressRelease{ID: id, Title: title, Source: "Wire", PublishedAt: at}
}

func newsRule(t *testing.T, id, cond string, symbols ...string) *rules.Rule {
	t.Helper()
	c, err := condition.Parse(json.RawMessage(cond))
	if err != nil {
		t.Fatal(err)
	}
	return &rules.Rule{ID: id, UserID: "u1", Symbols: symbols, Kind: c.Kind(), CreatedAt: created, Cond: c, Condition: json.RawMessage(cond)}
}

const anyNews = `{"left":{"news":{}},"op":"gt","right":{"value":0}}`

func newTestService(t *testing.T, feed *fakeFeed, store *fakeStore, now *time.Time) *Service {
	t.Helper()
	svc := NewService(Config{Feed: feed, Alerts: store, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now: func() time.Time { return *now }, Poll: time.Minute, CreditsPerMinute: 600})
	loaded, err := store.LoadRuleStates(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	svc.states = loaded // what Start does, without the background worker
	return svc
}

func alertIDs(store *fakeStore) []string {
	store.mu.Lock()
	defer store.mu.Unlock()
	var ids []string
	for _, a := range store.alerts {
		ids = append(ids, a.News.ID)
	}
	return ids
}

func TestFiresOncePerItemAcrossPollsAndRestart(t *testing.T) {
	feed := &fakeFeed{calls: map[string]int{}, items: map[string][]twelvedata.PressRelease{"NVDA": {
		item("old", created.Add(-48*time.Hour), "Too old"),
		item("y1", created.Add(-2*time.Hour), "Yesterday evening"),
	}}}
	store := &fakeStore{states: map[string]map[string]condition.State{}}
	now := created.Add(time.Second)
	svc := newTestService(t, feed, store, &now)
	rule := newsRule(t, "r1", anyNews, "NVDA")
	svc.RuleAdded(rule)

	svc.round(context.Background(), true)
	if got := alertIDs(store); len(got) != 1 || got[0] != "y1" {
		t.Fatalf("first poll alerts = %v, want [y1] (old item is not fresh)", got)
	}

	now = now.Add(time.Minute)
	svc.round(context.Background(), false)
	if got := alertIDs(store); len(got) != 1 {
		t.Fatalf("repeat poll fired again: %v", got)
	}

	// Two new items in the same minute: one alert each, with distinct times.
	feed.items["NVDA"] = append(feed.items["NVDA"],
		item("n1", created.Add(time.Hour), "Item one"),
		item("n2", created.Add(time.Hour), "Item two"))
	now = now.Add(time.Minute)
	svc.round(context.Background(), false)
	got := alertIDs(store)
	if len(got) != 3 || got[1] != "n1" || got[2] != "n2" {
		t.Fatalf("alerts = %v, want [y1 n1 n2]", got)
	}
	if store.alerts[1].TriggeredAt.Equal(store.alerts[2].TriggeredAt) ||
		store.alerts[1].TriggeredAt.Truncate(time.Millisecond) != created.Add(time.Hour) {
		t.Fatalf("triggered_at %v and %v must differ and keep the publication time", store.alerts[1].TriggeredAt, store.alerts[2].TriggeredAt)
	}
	if v := store.alerts[1].Values["news"]; v != 1 || store.alerts[1].News.Title != "Item one" {
		t.Fatalf("alert = %+v", store.alerts[1])
	}

	// Restart: a new service loads the committed states and sees nothing new.
	restarted := newTestService(t, feed, store, &now)
	restarted.RuleAdded(rule)
	now = now.Add(time.Minute)
	restarted.round(context.Background(), false)
	if got := alertIDs(store); len(got) != 3 {
		t.Fatalf("after restart alerts = %v, want no repeats", got)
	}
}

func TestKeywordFilterAndUnknownSymbol(t *testing.T) {
	feed := &fakeFeed{calls: map[string]int{}, items: map[string][]twelvedata.PressRelease{"AAPL": {
		item("a", created.Add(time.Minute), "Apple opens a store"),
		item("b", created.Add(2*time.Minute), "Apple announces MERGER talks"),
	}}}
	store := &fakeStore{states: map[string]map[string]condition.State{}}
	now := created.Add(time.Hour)
	svc := newTestService(t, feed, store, &now)
	svc.RuleAdded(newsRule(t, "r1", `{"left":{"news":{"contains":"merger"}},"op":"gt","right":{"value":0}}`, "AAPL", "BTC/USD"))
	svc.round(context.Background(), true)
	if got := alertIDs(store); len(got) != 1 || got[0] != "b" {
		t.Fatalf("alerts = %v, want [b]", got)
	}
	// Both symbols got a state, so neither counts as new any more.
	if _, ok := store.states["r1"]["BTC/USD"]; !ok {
		t.Fatal("symbol without news has no state; it would be re-polled as new forever")
	}
	if seen := store.states["r1"]["AAPL"].Seen; len(seen) != 2 {
		t.Fatalf("seen = %v, want both items", seen)
	}
}

func TestPollsStaySpreadAndWithinBudget(t *testing.T) {
	feed := &fakeFeed{calls: map[string]int{}, items: map[string][]twelvedata.PressRelease{}}
	store := &fakeStore{states: map[string]map[string]condition.State{}}
	now := created
	svc := newTestService(t, feed, store, &now)
	svc.cfg.CreditsPerMinute = 8 // Poll 1m, 4 rounds per poll -> 2 symbols per round
	svc.RuleAdded(newsRule(t, "r1", anyNews, "A", "B", "C", "D", "E"))

	if jobs := svc.dueJobs(now, false); len(jobs) != 2 {
		t.Fatalf("first round polls %d symbols, want 2", len(jobs))
	}
	svc.round(context.Background(), false)
	svc.round(context.Background(), false)
	svc.round(context.Background(), false)
	if n := len(feed.calls); n != 5 {
		t.Fatalf("after 3 rounds %d of 5 symbols polled, want all", n)
	}
	// Every symbol has been polled within this Poll period: nothing is due.
	if jobs := svc.dueJobs(now.Add(30*time.Second), false); len(jobs) != 0 {
		t.Fatalf("%d symbols polled again within one Poll", len(jobs))
	}
	if jobs := svc.dueJobs(now.Add(time.Minute), false); len(jobs) != 2 {
		t.Fatalf("after one Poll %d symbols due, want 2 (budget)", len(jobs))
	}
}

func TestRemovedRuleStops(t *testing.T) {
	feed := &fakeFeed{calls: map[string]int{}, items: map[string][]twelvedata.PressRelease{"NVDA": {item("x", created, "x")}}}
	store := &fakeStore{states: map[string]map[string]condition.State{}}
	now := created
	svc := newTestService(t, feed, store, &now)
	rule := newsRule(t, "r1", anyNews, "NVDA")
	svc.RuleAdded(rule)
	svc.RuleRemoved(rule)
	svc.round(context.Background(), false)
	if feed.calls["NVDA"] != 0 || len(store.alerts) != 0 {
		t.Fatalf("removed rule still polled: calls %v alerts %v", feed.calls, store.alerts)
	}
	// Rules of other kinds are ignored.
	stream := newsRule(t, "r2", `{"left":{"price":{}},"op":"gt","right":{"value":0}}`, "NVDA")
	svc.RuleAdded(stream)
	if len(svc.rules) != 0 {
		t.Fatal("news engine took a stream rule")
	}
}
