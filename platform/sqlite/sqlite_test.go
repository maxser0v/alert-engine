package sqlite

import (
	"database/sql"
	"path/filepath"
	"testing"
)

func TestOpenCreatesSchemaAndIsReopenable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "engine.db")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	var mode string
	if err := db.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil || mode != "wal" {
		t.Fatalf("journal_mode = %q, err %v; want wal", mode, err)
	}
	if _, err := db.Exec(`INSERT INTO symbol_state(symbol, data) VALUES ('A', '{}')`); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	db, err = Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = db.Close() }()
	var n int
	if err := db.QueryRow("SELECT count(*) FROM symbol_state").Scan(&n); err != nil || n != 1 {
		t.Fatalf("count = %d, err %v; want 1", n, err)
	}
}

func TestOpenAddsNewsColumnToOldDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	// The alerts table as the first version created it, without "news".
	if _, err := db.Exec(`CREATE TABLE alerts (alert_id TEXT PRIMARY KEY, user_id TEXT NOT NULL,
		rule_id TEXT NOT NULL, symbol TEXT NOT NULL, triggered_at INTEGER NOT NULL,
		detected_at INTEGER NOT NULL, vals TEXT NOT NULL, UNIQUE (rule_id, symbol, triggered_at))`); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	for range 2 { // the upgrade runs once and is a no-op afterwards
		db, err = Open(path)
		if err != nil {
			t.Fatalf("open old database: %v", err)
		}
		if _, err := db.Exec(`INSERT OR IGNORE INTO alerts VALUES ('a', 'u', 'r', 'S', 1, 1, '{}', '{"id":"x"}')`); err != nil {
			t.Fatalf("insert with news column: %v", err)
		}
		_ = db.Close()
	}
}
