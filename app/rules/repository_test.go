package rules

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"alertengine/platform/sqlite"
)

func newRule(id, user string, at time.Time) *Rule {
	return &Rule{
		ID:        id,
		UserID:    user,
		Name:      "rule " + id,
		Symbols:   []string{"AAPL", "EUR/USD"},
		Condition: json.RawMessage(`{"left":{"price":true},"op":">","right":1}`),
		Kind:      "stream",
		CreatedAt: at,
	}
}

func openRepo(t *testing.T) (*Repository, func(string) int) {
	t.Helper()
	db, err := sqlite.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	countStates := func(ruleID string) int {
		var n int
		if err := db.QueryRow(`SELECT count(*) FROM rule_state WHERE rule_id = ?`, ruleID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	return NewRepository(db), countStates
}

func TestCreateGetListRoundTrip(t *testing.T) {
	ctx := context.Background()
	repo, _ := openRepo(t)
	at := time.Date(2026, 12, 12, 10, 0, 0, 123456789, time.FixedZone("x", 3600))
	want := newRule("r1", "u1", at)
	if err := repo.Create(ctx, want); err != nil {
		t.Fatal(err)
	}

	got, err := repo.Get(ctx, "u1", "r1")
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != want.Name || got.Kind != want.Kind || string(got.Condition) != string(want.Condition) {
		t.Errorf("got %+v, want %+v", got, want)
	}
	if len(got.Symbols) != 2 || got.Symbols[1] != "EUR/USD" {
		t.Errorf("symbols = %v", got.Symbols)
	}
	if !got.CreatedAt.Equal(at) || got.CreatedAt.Location() != time.UTC {
		t.Errorf("created_at = %v (%v), want %v in UTC", got.CreatedAt, got.CreatedAt.Location(), at)
	}
}

func TestListAndAllAreOldestFirstAndUserScoped(t *testing.T) {
	ctx := context.Background()
	repo, _ := openRepo(t)
	base := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	for i, r := range []*Rule{
		newRule("r2", "u1", base.Add(2*time.Second)),
		newRule("r1", "u1", base.Add(1*time.Second)),
		newRule("r3", "u2", base),
	} {
		_ = i
		if err := repo.Create(ctx, r); err != nil {
			t.Fatal(err)
		}
	}

	mine, err := repo.List(ctx, "u1")
	if err != nil || len(mine) != 2 || mine[0].ID != "r1" || mine[1].ID != "r2" {
		t.Fatalf("List(u1) = %v, err %v; want r1, r2", ids(mine), err)
	}
	all, err := repo.All(ctx)
	if err != nil || len(all) != 3 || all[0].ID != "r3" {
		t.Fatalf("All = %v, err %v; want r3 first", ids(all), err)
	}
	none, err := repo.List(ctx, "nobody")
	if err != nil || none == nil || len(none) != 0 {
		t.Fatalf("List(nobody) = %#v, err %v; want empty non-nil", none, err)
	}
}

func TestUsersCannotSeeOrDeleteEachOthersRules(t *testing.T) {
	ctx := context.Background()
	repo, _ := openRepo(t)
	if err := repo.Create(ctx, newRule("r1", "u1", time.Now())); err != nil {
		t.Fatal(err)
	}

	if _, err := repo.Get(ctx, "u2", "r1"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Get by other user: err = %v, want ErrNotFound", err)
	}
	if err := repo.Delete(ctx, "u2", "r1"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Delete by other user: err = %v, want ErrNotFound", err)
	}
	if _, err := repo.Get(ctx, "u1", "r1"); err != nil {
		t.Errorf("rule must survive the other user's delete: %v", err)
	}
}

func TestDeleteRemovesRuleAndItsStates(t *testing.T) {
	ctx := context.Background()
	repo, countStates := openRepo(t)
	if err := repo.Create(ctx, newRule("r1", "u1", time.Now())); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.db.Exec(`INSERT INTO rule_state(rule_id, symbol, state) VALUES ('r1','AAPL','{}'),('r1','MSFT','{}')`); err != nil {
		t.Fatal(err)
	}

	if err := repo.Delete(ctx, "u1", "r1"); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Get(ctx, "u1", "r1"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Get after delete: err = %v, want ErrNotFound", err)
	}
	if n := countStates("r1"); n != 0 {
		t.Errorf("%d rule_state rows left, want 0", n)
	}
	if err := repo.Delete(ctx, "u1", "r1"); !errors.Is(err, ErrNotFound) {
		t.Errorf("second Delete: err = %v, want ErrNotFound", err)
	}
}

func ids(rs []*Rule) []string {
	out := make([]string, len(rs))
	for i, r := range rs {
		out[i] = r.ID
	}
	return out
}
