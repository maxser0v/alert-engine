package alerts

import (
	"encoding/json"
	"time"

	"alertengine/app/condition"
)

// Alert is one firing of a rule for one symbol.
type Alert struct {
	ID          string             `json:"alert_id"`
	UserID      string             `json:"-"`
	RuleID      string             `json:"rule_id"`
	Symbol      string             `json:"symbol"`
	TriggeredAt time.Time          `json:"triggered_at"`
	DetectedAt  time.Time          `json:"detected_at"`
	Values      map[string]float64 `json:"values"`
	// News is the news item that fired a news rule; nil for other rules.
	News *News `json:"news,omitempty"`
}

// News describes the news item behind an alert.
type News struct {
	ID          string    `json:"id"`
	Title       string    `json:"title"`
	Source      string    `json:"source,omitempty"`
	PublishedAt time.Time `json:"published_at"`
}

// RuleState is the persisted evaluation state of one rule for one symbol.
type RuleState struct {
	RuleID string
	Symbol string
	State  condition.State
}

// SymbolState is an engine's opaque per-symbol snapshot (candles, last tick).
type SymbolState struct {
	Symbol string
	Data   json.RawMessage
}

// Change is one unit of work for the group-commit writer. Any field may be
// nil. Everything enqueued together commits in the same transaction, so an
// alert and the state that records it can never be split by a crash.
type Change struct {
	Alert     *Alert
	RuleState *RuleState
	Symbol    *SymbolState
}
