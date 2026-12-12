// Package sqlite opens the engine's database and creates its schema.
package sqlite

import (
	"database/sql"
	_ "embed"
	"fmt"
	"net/url"
	"regexp"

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
	// Upgrades for databases created by older versions, in this order: the
	// unique key must be gone before ALTER TABLE adds a column after it.
	if err := dropAlertsUniqueKey(db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("upgrade schema in %s: %w", path, err)
	}
	if err := addColumn(db, "alerts", "news", "TEXT"); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("upgrade schema in %s: %w", path, err)
	}
	return db, nil
}

// oldAlertsKey is the UNIQUE (rule_id, symbol, triggered_at) clause that
// databases created before it was dropped from schema.sql still have.
var oldAlertsKey = regexp.MustCompile(`,\s*UNIQUE\s*\(\s*rule_id\s*,\s*symbol\s*,\s*triggered_at\s*\)`)

// dropAlertsUniqueKey rebuilds an old alerts table without that key, which
// silently dropped a second firing on a tick with the same timestamp.
// SQLite cannot drop a constraint, so the table is copied: same columns,
// same rows, one transaction. A database without the key is left alone.
func dropAlertsUniqueKey(db *sql.DB) error {
	var create string
	if err := db.QueryRow(`SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'alerts'`).Scan(&create); err != nil {
		return err
	}
	if !oldAlertsKey.MatchString(create) {
		return nil
	}
	newCreate := oldAlertsKey.ReplaceAllString(create, "")
	newCreate = regexp.MustCompile(`(?i)^CREATE TABLE (IF NOT EXISTS )?"?alerts"?`).ReplaceAllString(newCreate, "CREATE TABLE alerts_new")
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // no-op after Commit
	for _, stmt := range []string{
		newCreate,
		`INSERT INTO alerts_new SELECT * FROM alerts`,
		`DROP TABLE alerts`,
		`ALTER TABLE alerts_new RENAME TO alerts`,
		`CREATE INDEX IF NOT EXISTS alerts_user_detected ON alerts (user_id, detected_at)`,
	} {
		if _, err := tx.Exec(stmt); err != nil {
			return fmt.Errorf("rebuild alerts without the unique key: %w", err)
		}
	}
	return tx.Commit()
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
