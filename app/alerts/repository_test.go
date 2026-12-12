package alerts

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"alertengine/app/condition"
	"alertengine/platform/sqlite"
)

// testRepo is a repository with a running writer. Stop shuts it down and waits.
type testRepo struct {
	*Repository
	db   *sql.DB
	stop func()
}

func startRepo(t *testing.T, path string) *testRepo {
	t.Helper()
	db, err := sqlite.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	repo := NewRepository(db)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { repo.Start(ctx); close(done) }()
	tr := &testRepo{Repository: repo, db: db}
	var once sync.Once
	tr.stop = func() {
		once.Do(func() { cancel(); <-done; _ = db.Close() })
	}
	t.Cleanup(tr.stop)
	return tr
}

func (tr *testRepo) addRule(t *testing.T, ruleID, userID string) {
	t.Helper()
	_, err := tr.db.Exec(`INSERT INTO rules(rule_id, user_id, name, symbols, condition, kind, created_at)
		VALUES (?, ?, 'n', '[]', '{}', 'stream', 0)`, ruleID, userID)
	if err != nil {
		t.Fatal(err)
	}
}

func (tr *testRepo) barrier(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := tr.Barrier(ctx); err != nil {
		t.Fatalf("Barrier: %v", err)
	}
}

func testAlert(rule, symbol string, at time.Time) *Alert {
	return &Alert{RuleID: rule, Symbol: symbol, TriggeredAt: at, DetectedAt: at,
		Values: map[string]float64{"price": 1.5}}
}

func TestAlertAndStatesCommitTogether(t *testing.T) {
	ctx := context.Background()
	repo := startRepo(t, filepath.Join(t.TempDir(), "a.db"))
	repo.addRule(t, "r1", "u1")
	at := time.Date(2026, 12, 12, 15, 0, 0, 5, time.FixedZone("x", 7200))
	prev := []condition.Sample{{L: 1, R: 2, OK: true}}
	data := []byte(`{"last":1.5}`)

	c := Change{
		Alert:     testAlert("r1", "AAPL", at),
		RuleState: &RuleState{RuleID: "r1", Symbol: "AAPL", State: condition.State{Fired: true, Prev: prev, AsOf: at}},
		Symbol:    &SymbolState{Symbol: "AAPL", Data: data},
	}
	repo.Enqueue(c)
	// Mutating the caller's buffers after Enqueue must not change what is stored.
	prev[0].L = 99
	data[2] = 'X'
	c.Alert.Values["price"] = 99
	repo.barrier(t)

	got, err := repo.List(ctx, "u1", time.Time{})
	if err != nil || len(got) != 1 {
		t.Fatalf("List = %v, err %v; want 1 alert", got, err)
	}
	a := got[0]
	if len(a.ID) != 18 || a.ID[:2] != "a_" {
		t.Errorf("generated id = %q, want a_ + 16 hex", a.ID)
	}
	if a.Values["price"] != 1.5 || !a.TriggeredAt.Equal(at) || a.TriggeredAt.Location() != time.UTC {
		t.Errorf("alert = %+v", a)
	}
	states, err := repo.LoadRuleStates(ctx)
	if err != nil {
		t.Fatal(err)
	}
	st := states["r1"]["AAPL"]
	if !st.Fired || st.Prev[0].L != 1 || !st.AsOf.Equal(at) {
		t.Errorf("rule state = %+v", st)
	}
	symbols, err := repo.LoadSymbolStates(ctx)
	if err != nil || string(symbols["AAPL"]) != `{"last":1.5}` {
		t.Errorf("symbol states = %v, err %v", symbols, err)
	}
}

// A rule can fire, re-arm and fire again on ticks with the same timestamp:
// each firing is its own alert, so nothing may drop the second one.
func TestSameTriggerTimeStoresEveryFiring(t *testing.T) {
	repo := startRepo(t, filepath.Join(t.TempDir(), "a.db"))
	repo.addRule(t, "r1", "u1")
	at := time.Now()
	repo.Enqueue(Change{Alert: testAlert("r1", "AAPL", at)})
	repo.Enqueue(Change{Alert: testAlert("r1", "AAPL", at)})
	repo.barrier(t)
	repo.Enqueue(Change{Alert: testAlert("r1", "AAPL", at)}) // and in a later batch
	repo.barrier(t)

	got, _ := repo.List(context.Background(), "u1", time.Time{})
	if len(got) != 3 {
		t.Fatalf("%d alerts stored, want 3", len(got))
	}
}

func TestDeletedRuleGetsNoAlertsOrState(t *testing.T) {
	repo := startRepo(t, filepath.Join(t.TempDir(), "a.db"))
	repo.Enqueue(Change{
		Alert:     testAlert("gone", "AAPL", time.Now()),
		RuleState: &RuleState{RuleID: "gone", Symbol: "AAPL", State: condition.State{Fired: true}},
		Symbol:    &SymbolState{Symbol: "AAPL", Data: []byte(`{}`)},
	})
	repo.barrier(t)

	var alerts, states int
	if err := repo.db.QueryRow(`SELECT count(*) FROM alerts`).Scan(&alerts); err != nil {
		t.Fatal(err)
	}
	if err := repo.db.QueryRow(`SELECT count(*) FROM rule_state`).Scan(&states); err != nil {
		t.Fatal(err)
	}
	if alerts != 0 || states != 0 {
		t.Errorf("alerts=%d rule_state=%d for a missing rule, want 0 and 0", alerts, states)
	}
	symbols, _ := repo.LoadSymbolStates(context.Background())
	if len(symbols) != 1 {
		t.Errorf("symbol state must still be stored, got %v", symbols)
	}
}

func TestLastRuleStateInBatchWins(t *testing.T) {
	repo := startRepo(t, filepath.Join(t.TempDir(), "a.db"))
	repo.addRule(t, "r1", "u1")
	for i := 1; i <= 50; i++ {
		repo.Enqueue(Change{RuleState: &RuleState{RuleID: "r1", Symbol: "AAPL",
			State: condition.State{Fired: i%2 == 0, Prev: []condition.Sample{{L: float64(i), OK: true}}}}})
	}
	repo.barrier(t)

	states, err := repo.LoadRuleStates(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	st := states["r1"]["AAPL"]
	if st.Prev[0].L != 50 || !st.Fired {
		t.Errorf("state = %+v, want the 50th (L=50, fired)", st)
	}
}

func TestDataSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.db")
	first := startRepo(t, path)
	first.addRule(t, "r1", "u1")
	first.Enqueue(Change{
		Alert:     testAlert("r1", "AAPL", time.Unix(1000, 0)),
		RuleState: &RuleState{RuleID: "r1", Symbol: "AAPL", State: condition.State{Fired: true}},
		Symbol:    &SymbolState{Symbol: "AAPL", Data: []byte(`{"n":1}`)},
	})
	first.stop() // flushes on shutdown, like a clean exit

	second := startRepo(t, path)
	got, err := second.List(context.Background(), "u1", time.Time{})
	if err != nil || len(got) != 1 {
		t.Fatalf("after reopen: alerts = %v, err %v", got, err)
	}
	states, _ := second.LoadRuleStates(context.Background())
	symbols, _ := second.LoadSymbolStates(context.Background())
	if !states["r1"]["AAPL"].Fired || string(symbols["AAPL"]) != `{"n":1}` {
		t.Errorf("after reopen: states %v symbols %v", states, symbols)
	}
}

func TestListFiltersSortsAndIsNeverNil(t *testing.T) {
	ctx := context.Background()
	repo := startRepo(t, filepath.Join(t.TempDir(), "a.db"))
	repo.addRule(t, "r1", "u1")
	repo.addRule(t, "r2", "u2")
	base := time.Unix(5000, 0)
	for _, off := range []int{30, 10, 20} {
		repo.Enqueue(Change{Alert: testAlert("r1", "AAPL", base.Add(time.Duration(off)*time.Second))})
	}
	repo.Enqueue(Change{Alert: testAlert("r2", "AAPL", base)})
	repo.barrier(t)

	got, err := repo.List(ctx, "u1", base.Add(15*time.Second))
	if err != nil || len(got) != 2 || !got[0].DetectedAt.Equal(base.Add(20*time.Second)) {
		t.Fatalf("List = %+v, err %v; want the 20s and 30s alerts, oldest first", got, err)
	}
	none, err := repo.List(ctx, "u1", base.Add(time.Hour))
	if err != nil || none == nil || len(none) != 0 {
		t.Errorf("List after all = %#v, err %v; want empty non-nil", none, err)
	}
}

func TestFailedCommitReachesBarrierAndWriterSurvives(t *testing.T) {
	repo := startRepo(t, filepath.Join(t.TempDir(), "a.db"))
	repo.addRule(t, "r1", "u1")
	if _, err := repo.db.Exec(`DROP TABLE symbol_state`); err != nil {
		t.Fatal(err)
	}
	repo.Enqueue(Change{Symbol: &SymbolState{Symbol: "AAPL", Data: []byte(`{}`)}})
	if err := repo.Barrier(context.Background()); err == nil {
		t.Fatal("Barrier returned nil after a failed commit")
	}

	if _, err := repo.db.Exec(`CREATE TABLE symbol_state (symbol TEXT PRIMARY KEY, data TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	repo.Enqueue(Change{Alert: testAlert("r1", "AAPL", time.Now())})
	repo.barrier(t)
	if got, _ := repo.List(context.Background(), "u1", time.Time{}); len(got) != 1 {
		t.Errorf("writer did not recover: %d alerts", len(got))
	}
}

func TestEnqueueAfterStopDropsInsteadOfBlocking(t *testing.T) {
	repo := startRepo(t, filepath.Join(t.TempDir(), "a.db"))
	repo.stop()
	done := make(chan struct{})
	go func() { repo.Enqueue(Change{Symbol: &SymbolState{Symbol: "A"}}); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Enqueue blocked after the writer stopped")
	}
}

func TestThroughput(t *testing.T) {
	const total, workers = 20000, 8
	repo := startRepo(t, filepath.Join(t.TempDir(), "a.db"))
	repo.addRule(t, "r1", "u1")
	base := time.Unix(10000, 0)

	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := w; i < total; i += workers {
				at := base.Add(time.Duration(i) * time.Millisecond)
				repo.Enqueue(Change{
					Alert:     testAlert("r1", fmt.Sprintf("S%d", i%100), at),
					RuleState: &RuleState{RuleID: "r1", Symbol: "S1", State: condition.State{Fired: true}},
				})
			}
		}()
	}
	wg.Wait()
	repo.barrier(t)
	elapsed := time.Since(start)

	rate := float64(total) / elapsed.Seconds()
	t.Logf("committed %d changes in %v = %.0f changes/s", total, elapsed, rate)
	var n int
	if err := repo.db.QueryRow(`SELECT count(*) FROM alerts`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != total {
		t.Fatalf("%d alerts stored, want %d", n, total)
	}
	if !raceEnabled && rate < 10000 {
		t.Errorf("throughput %.0f changes/s, want >= 10000", rate)
	}
}

// BenchmarkWriter measures end-to-end changes/s: 8 producers enqueue an alert
// plus a rule state each, then one Barrier waits for the commit.
func BenchmarkWriter(b *testing.B) {
	db, err := sqlite.Open(filepath.Join(b.TempDir(), "bench.db"))
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(`INSERT INTO rules(rule_id, user_id, name, symbols, condition, kind, created_at)
		VALUES ('r1', 'u1', 'n', '[]', '{}', 'stream', 0)`); err != nil {
		b.Fatal(err)
	}
	repo := NewRepository(db)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { repo.Start(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	const workers = 8
	base := time.Unix(10000, 0)
	b.ResetTimer()
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := w; i < b.N; i += workers {
				at := base.Add(time.Duration(i) * time.Millisecond)
				repo.Enqueue(Change{
					Alert: &Alert{RuleID: "r1", Symbol: fmt.Sprintf("S%d", i%100), TriggeredAt: at, DetectedAt: at,
						Values: map[string]float64{"price": 1.5, "sma_20": 1.4}},
					RuleState: &RuleState{RuleID: "r1", Symbol: "S1",
						State: condition.State{Fired: true, Prev: []condition.Sample{{L: 1, R: 2, OK: true}}, AsOf: at}},
				})
			}
		}()
	}
	wg.Wait()
	if err := repo.Barrier(context.Background()); err != nil {
		b.Fatal(err)
	}
}

func TestNewsAndSeenRoundTrip(t *testing.T) {
	repo := startRepo(t, filepath.Join(t.TempDir(), "a.db"))
	repo.addRule(t, "r1", "u1")
	at := time.Date(2026, 12, 11, 15, 7, 0, 0, time.UTC)
	news := &News{ID: "B2", Title: "NVDA news", Source: "Wire", PublishedAt: at}
	alert := testAlert("r1", "NVDA", at)
	alert.News = news
	seen := []string{"A1", "B2"}
	repo.Enqueue(Change{Alert: alert, RuleState: &RuleState{RuleID: "r1", Symbol: "NVDA", State: condition.State{Seen: seen}}})
	news.Title, seen[0] = "changed after Enqueue", "changed" // Enqueue must have copied both
	repo.Enqueue(Change{Alert: testAlert("r1", "AAPL", at)})
	repo.barrier(t)

	got, err := repo.List(context.Background(), "u1", time.Time{})
	if err != nil || len(got) != 2 {
		t.Fatalf("alerts = %v, err %v", got, err)
	}
	byKey := map[string]Alert{got[0].Symbol: got[0], got[1].Symbol: got[1]}
	if n := byKey["NVDA"].News; n == nil || n.Title != "NVDA news" || !n.PublishedAt.Equal(at) {
		t.Errorf("news = %+v", n)
	}
	if byKey["AAPL"].News != nil {
		t.Errorf("price alert has news %+v", byKey["AAPL"].News)
	}
	states, _ := repo.LoadRuleStates(context.Background())
	if s := states["r1"]["NVDA"].Seen; len(s) != 2 || s[0] != "A1" {
		t.Errorf("seen = %v", s)
	}
}

// EnqueueAll is all or nothing: when one change of the group fails, none of
// the group's alerts or states is stored (an /eval/ticks request never lands
// half way).
func TestEnqueueAllCommitsAllOrNothing(t *testing.T) {
	ctx := context.Background()
	repo := startRepo(t, filepath.Join(t.TempDir(), "a.db"))
	repo.addRule(t, "r1", "u1")
	at := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	group := []Change{
		{Alert: testAlert("r1", "EVAL:A", at)},
		{RuleState: &RuleState{RuleID: "r1", Symbol: "EVAL:A", State: condition.State{Fired: true}}},
		{Symbol: &SymbolState{Symbol: "EVAL:A", Data: []byte(`{"n":1}`)}},
	}
	if _, err := repo.db.Exec(`DROP TABLE symbol_state`); err != nil {
		t.Fatal(err)
	}
	repo.EnqueueAll(group)
	if err := repo.Barrier(ctx); err == nil {
		t.Fatal("Barrier returned nil after a failed commit")
	}
	if got, _ := repo.List(ctx, "u1", time.Time{}); len(got) != 0 {
		t.Fatalf("alert stored without its symbol state: %+v", got)
	}
	if states, _ := repo.LoadRuleStates(ctx); len(states) != 0 {
		t.Fatalf("rule state stored without its symbol state: %+v", states)
	}

	if _, err := repo.db.Exec(`CREATE TABLE symbol_state (symbol TEXT PRIMARY KEY, data TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	repo.EnqueueAll(group)
	repo.barrier(t)
	got, _ := repo.List(ctx, "u1", time.Time{})
	syms, _ := repo.LoadSymbolStates(ctx)
	if len(got) != 1 || string(syms["EVAL:A"]) != `{"n":1}` {
		t.Fatalf("after recovery: %d alerts, symbols %v", len(got), syms)
	}
}
