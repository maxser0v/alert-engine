package daily

import "testing"

const statsJSON = `{"meta":{"symbol":"AAPL"},"statistics":{"valuations_metrics":{"trailing_pe":"31.25","market_capitalization":3.5e12,"nothing":null}}}`
const earningsJSON = `{"earnings":[{"date":"2026-11-02","surprise_prc":6.06,"eps_actual":2.1},{"date":"2026-07-30","surprise_prc":"n/a"}]}`
const incomeJSON = `{"meta":{},"income_statement":[{"sales":100},{"sales":90.5}]}`

func TestResolveField(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		path string
		want float64
		ok   bool
	}{
		{"array index 0", earningsJSON, "earnings.earnings.0.surprise_prc", 6.06, true},
		{"second element", incomeJSON, "income_statement.income_statement.1.sales", 90.5, true},
		{"nested object under endpoint key", statsJSON, "statistics.valuations_metrics.trailing_pe", 31.25, true},
		{"number in exponent form", statsJSON, "statistics.valuations_metrics.market_capitalization", 3.5e12, true},
		{"null", statsJSON, "statistics.valuations_metrics.nothing", 0, false},
		{"missing key", statsJSON, "statistics.valuations_metrics.forward_pe", 0, false},
		{"index out of range", earningsJSON, "earnings.earnings.5.surprise_prc", 0, false},
		{"non-numeric string", earningsJSON, "earnings.earnings.1.surprise_prc", 0, false},
		{"points at an object", earningsJSON, "earnings.earnings.0", 0, false},
		{"key used as index", earningsJSON, "earnings.earnings.first.surprise_prc", 0, false},
		{"negative index", earningsJSON, "earnings.earnings.-1.surprise_prc", 0, false},
		{"empty response", ``, "earnings.earnings.0.surprise_prc", 0, false},
		{"not json", `<html>`, "earnings.earnings.0.surprise_prc", 0, false},
	}
	for _, tc := range tests {
		got, ok := resolveField([]byte(tc.raw), tc.path)
		if ok != tc.ok || got != tc.want {
			t.Errorf("%s: got %v, %v; want %v, %v", tc.name, got, ok, tc.want, tc.ok)
		}
	}
}

func TestSplitField(t *testing.T) {
	endpoint, rest := splitField("earnings.earnings.0.surprise_prc")
	if endpoint != "earnings" || len(rest) != 3 || rest[2] != "surprise_prc" {
		t.Errorf("got %q %v", endpoint, rest)
	}
}
