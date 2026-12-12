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
// with synchronous=NORMAL and applies the schema. The pragmas live in the
// DSN so every pooled connection gets them. Use a real file, not ":memory:",
// because each pooled connection would otherwise see its own empty database.
func Open(path string) (*sql.DB, error) {
	q := url.Values{}
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "synchronous(NORMAL)")
	q.Add("_pragma", "busy_timeout(5000)")
	dsn := "file:" + path + "?" + q.Encode()

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", path, err)
	}
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("create schema in %s: %w", path, err)
	}
	if err := addColumn(db, "alerts", "news", "TEXT"); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("upgrade schema in %s: %w", path, err)
	}
	return db, nil
}

// addColumn adds a column that schema.sql has but a database created by an
// older version lacks (CREATE TABLE IF NOT EXISTS leaves old tables alone).
func addColumn(db *sql.DB, table, column, typ string) error {
	rows, err := db.Query(`SELECT name FROM pragma_table_info(?)`, table)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return err
		}
		if name == column {
			return nil
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	_, err = db.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s %s`, table, column, typ))
	return err
}
