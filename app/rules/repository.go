package rules

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"alertengine/app/condition"
)

// Repository stores rules in SQLite.
type Repository struct{ db *sql.DB }

// NewRepository returns a rules repository on db.
func NewRepository(db *sql.DB) *Repository { return &Repository{db: db} }

const selectRules = `SELECT rule_id, user_id, name, symbols, condition, kind, created_at FROM rules`

// Create inserts a rule. ID, UserID and CreatedAt are already set.
func (r *Repository) Create(ctx context.Context, rule *Rule) error {
	symbols, err := json.Marshal(rule.Symbols)
	if err != nil {
		return err
	}
	_, err = r.db.ExecContext(ctx,
		`INSERT INTO rules (rule_id, user_id, name, symbols, condition, kind, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		rule.ID, rule.UserID, rule.Name, string(symbols), string(rule.Condition),
		string(rule.Kind), rule.CreatedAt.UnixNano())
	return err
}

// List returns a user's rules, oldest first. Cond is nil.
func (r *Repository) List(ctx context.Context, userID string) ([]*Rule, error) {
	return r.query(ctx, selectRules+` WHERE user_id = ? ORDER BY created_at, rowid`, userID)
}

// Get returns one rule of a user, or ErrNotFound. Cond is nil.
func (r *Repository) Get(ctx context.Context, userID, ruleID string) (*Rule, error) {
	found, err := r.query(ctx, selectRules+` WHERE user_id = ? AND rule_id = ?`, userID, ruleID)
	if err != nil {
		return nil, err
	}
	if len(found) == 0 {
		return nil, ErrNotFound
	}
	return found[0], nil
}

// Delete removes a user's rule and its rule_state rows, or returns ErrNotFound.
func (r *Repository) Delete(ctx context.Context, userID, ruleID string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, `DELETE FROM rules WHERE user_id = ? AND rule_id = ?`, userID, ruleID)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM rule_state WHERE rule_id = ?`, ruleID); err != nil {
		return err
	}
	return tx.Commit()
}

// All returns every rule of every user, oldest first. Cond is nil.
func (r *Repository) All(ctx context.Context) ([]*Rule, error) {
	return r.query(ctx, selectRules+` ORDER BY created_at, rowid`)
}

func (r *Repository) query(ctx context.Context, q string, args ...any) ([]*Rule, error) {
	rows, err := r.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	out := []*Rule{}
	for rows.Next() {
		rule, err := scanRule(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rule)
	}
	return out, rows.Err()
}

func scanRule(rows *sql.Rows) (*Rule, error) {
	var (
		rule             Rule
		symbols, cond    string
		kind             string
		createdAtNanosec int64
	)
	if err := rows.Scan(&rule.ID, &rule.UserID, &rule.Name, &symbols, &cond, &kind, &createdAtNanosec); err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(symbols), &rule.Symbols); err != nil {
		return nil, errors.New("rule " + rule.ID + ": bad symbols JSON: " + err.Error())
	}
	rule.Condition = json.RawMessage(cond)
	rule.Kind = condition.Kind(kind)
	rule.CreatedAt = time.Unix(0, createdAtNanosec).UTC()
	return &rule, nil
}
