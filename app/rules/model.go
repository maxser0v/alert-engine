package rules

import (
	"encoding/json"
	"errors"
	"time"

	"alertengine/app/condition"
)

// ErrNotFound is returned when a rule does not exist for that user.
var ErrNotFound = errors.New("rule not found")

// Rule is one user's alert rule.
type Rule struct {
	ID        string          `json:"rule_id"`
	UserID    string          `json:"user_id"`
	Name      string          `json:"name"`
	Symbols   []string        `json:"symbols"`
	Condition json.RawMessage `json:"condition"`
	Kind      condition.Kind  `json:"kind"`
	CreatedAt time.Time       `json:"created_at"`

	// Cond is the compiled condition. The service sets it; the repository
	// stores only the raw JSON.
	Cond *condition.Condition `json:"-"`
}

// Listener is told when rules appear and disappear. The stream and daily
// engines implement it and ignore rules of the other kind.
type Listener interface {
	RuleAdded(r *Rule)
	RuleRemoved(r *Rule)
}
