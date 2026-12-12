package alerts

import (
	"encoding/json"
	"time"
)

// TimeFormat is how alert times are written: RFC 3339 in UTC with exactly
// three fractional digits, e.g. 2026-12-12T15:00:00.480Z. A fixed width
// matters because time.Time's default drops trailing zeros (".48Z") or
// writes nine digits, and Python's datetime.fromisoformat before 3.11
// rejects both.
const TimeFormat = "2006-01-02T15:04:05.000Z07:00"

// MarshalJSON writes the alert with fixed-width times. Every other field is
// written as its struct tag says.
func (a Alert) MarshalJSON() ([]byte, error) {
	type plain Alert // same fields, no MarshalJSON: avoids recursion
	return json.Marshal(struct {
		plain
		TriggeredAt string `json:"triggered_at"` // shadows plain.TriggeredAt
		DetectedAt  string `json:"detected_at"`  // shadows plain.DetectedAt
	}{
		plain:       plain(a),
		TriggeredAt: formatTime(a.TriggeredAt),
		DetectedAt:  formatTime(a.DetectedAt),
	})
}

func formatTime(t time.Time) string { return t.UTC().Format(TimeFormat) }
