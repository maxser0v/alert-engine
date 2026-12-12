package alerts

import (
	"encoding/json"
	"testing"
	"time"
)

func TestAlertJSONTimesHaveThreeFractionalDigits(t *testing.T) {
	cases := map[string]struct {
		at   time.Time
		want string
	}{
		"trailing zero kept":    {time.Date(2026, 12, 12, 15, 0, 0, 480_000_000, time.UTC), "2026-12-12T15:00:00.480Z"},
		"whole second":          {time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC), "2026-12-12T15:00:00.000Z"},
		"nanoseconds truncated": {time.Date(2026, 12, 12, 15, 4, 10, 12_345_678, time.UTC), "2026-12-12T15:04:10.012Z"},
		"converted to UTC":      {time.Date(2026, 12, 12, 16, 0, 0, 0, time.FixedZone("CET", 3600)), "2026-12-12T15:00:00.000Z"},
	}
	for name, tc := range cases {
		raw, err := json.Marshal(Alert{ID: "a1", RuleID: "r1", Symbol: "EVAL:A", TriggeredAt: tc.at, DetectedAt: tc.at,
			Values: map[string]float64{"price": 1.0852}})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		var got map[string]any
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got["triggered_at"] != tc.want || got["detected_at"] != tc.want {
			t.Errorf("%s: %s, want both times %s", name, raw, tc.want)
		}
		for _, key := range []string{"alert_id", "rule_id", "symbol", "values"} {
			if _, ok := got[key]; !ok {
				t.Errorf("%s: %s has no %q", name, raw, key)
			}
		}
		if _, ok := got["UserID"]; ok {
			t.Errorf("%s: %s leaks the user id", name, raw)
		}
	}
}
