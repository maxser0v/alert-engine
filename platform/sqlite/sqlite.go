// Package sqlite opens the engine's database and creates its schema.
package sqlite

import (
	"database/sql"
	_ "embed"
	"fmt"
	"net/url"

	_ "modernc.org/sqlite" // registers the "sqlite" driver
)

//go:embed schema.sql
var schema string

// Open opens (creating if needed) the SQLite database at path in WAL mode
// with synchronous=NORMAL (and no automatic checkpoints, see below) and applies the schema. The pragmas live in the
// DSN so every pooled connection gets them. Use a real file, not ":memory:",
// because each pooled connection would otherwise see its own empty database.
func Open(path string) (*sql.DB, error) {
	q := url.Values{}
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "synchronous(NORMAL)")
	q.Add("_pragma", "busy_timeout(5000)")
	// Only the alerts repository's background checkpointer checkpoints. An
	// automatic checkpoint inside Commit would stall the group-commit writer.
	q.Add("_pragma", "wal_autocheckpoint(0)")
	dsn := "file:" + path + "?" + q.Encode()

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", path, err)
	}
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("create schema in %s: %w", path, err)
	}
	return db, nil
}
