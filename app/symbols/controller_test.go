package symbols

import (
	"testing"

	"alertengine/app/twelvedata"
)

func TestRank(t *testing.T) {
	found := []twelvedata.Instrument{
		{Symbol: "EUR/UAH", Exchange: "PHYSICAL CURRENCY", Type: "Physical Currency"},
		{Symbol: "XEUR/USD", Exchange: "OTHER", Type: "Other"},
		{Symbol: "EUR/USD", Exchange: "PHYSICAL CURRENCY", Type: "Physical Currency"},
		{Symbol: "AAPL", Exchange: "XETR", Type: "Common Stock"},
		{Symbol: "AAPL", Exchange: "NASDAQ", Type: "Common Stock"},
	}
	got := Rank("eur/usd", found, 3)
	if len(got) != 3 {
		t.Fatalf("got %d suggestions, want 3", len(got))
	}
	if got[0].Symbol != "EUR/USD" || got[1].Symbol != "EUR/UAH" {
		t.Fatalf("order = %v, want EUR/USD then EUR/UAH first", got)
	}

	got = Rank("AAP", found, 8)
	if got[0].Symbol != "AAPL" || got[0].Exchange != "NASDAQ" {
		t.Fatalf("first = %+v, want AAPL on NASDAQ", got[0])
	}
	seen := map[string]bool{}
	for _, s := range got {
		if seen[s.Symbol] {
			t.Fatalf("duplicate symbol %s", s.Symbol)
		}
		seen[s.Symbol] = true
	}
}
