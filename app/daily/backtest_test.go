package daily

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"alertengine/app/twelvedata"
)

var publicNow = at("2026-12-12T12:00:00Z")

type publicCase struct {
	ID   string `json:"id"`
	Rule struct {
		Symbols   []string        `json:"symbols"`
		Condition json.RawMessage `json:"condition"`
	} `json:"rule"`
	Days     int `json:"days"`
	Expected []struct {
		Symbol string `json:"symbol"`
		Date   string `json:"date"`
	} `json:"expected"`
}

func TestBacktestPublicCases(t *testing.T) {
	raw, err := os.ReadFile("../../evals/public_cases.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Daily        []publicCase `json:"daily"`
		Fundamentals []publicCase `json:"fundamentals"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	svc := NewService(Config{Data: loadPublicCandles(t), Alerts: &fakeStore{}, Now: func() time.Time { return publicNow }})
	for _, tc := range append(file.Daily, file.Fundamentals...) {
		t.Run(tc.ID, func(t *testing.T) {
			rule := newRule(t, tc.ID, tc.Rule.Symbols, string(tc.Rule.Condition))
			got, err := svc.Backtest(context.Background(), rule, tc.Days)
			if err != nil {
				t.Fatal(err)
			}
			var want, have []string
			for _, e := range tc.Expected {
				want = append(want, e.Date+" "+e.Symbol)
			}
			for _, a := range got {
				have = append(have, a.TriggeredAt+" "+a.Symbol)
			}
			if !slices.Equal(want, have) && !sameSet(want, have) {
				t.Errorf("alerts = %v, want %v", have, want)
			}
		})
	}
}

// sameSet compares ignoring order: the public cases do not promise an order.
func sameSet(a, b []string) bool {
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}

func TestBacktestSortedByDateThenSymbolAndNeverNil(t *testing.T) {
	svc := NewService(Config{Data: loadPublicCandles(t), Alerts: &fakeStore{}, Now: func() time.Time { return publicNow }})
	rule := newRule(t, "r", []string{"MSFT", "AAPL", "SPY"}, `{"left":{"price":{}},"op":"crosses_below","right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}}`)
	got, err := svc.Backtest(context.Background(), rule, 30)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i < len(got); i++ {
		a, b := got[i-1], got[i]
		if a.TriggeredAt > b.TriggeredAt || (a.TriggeredAt == b.TriggeredAt && a.Symbol >= b.Symbol) {
			t.Fatalf("not sorted at %d: %v then %v", i, a, b)
		}
	}
	if len(got[0].Values) != 2 {
		t.Errorf("values = %v, want price and sma", got[0].Values)
	}

	never := newRule(t, "n", []string{"AAPL"}, `{"left":{"price":{}},"op":"gt","right":{"value":1000}}`)
	got, err = svc.Backtest(context.Background(), never, 30)
	if err != nil || got == nil || len(got) != 0 {
		t.Errorf("got %v, %v; want empty non-nil slice", got, err)
	}
}

func TestBacktestUnknownSymbolIsInputError(t *testing.T) {
	svc := NewService(Config{Data: loadPublicCandles(t), Alerts: &fakeStore{}, Now: func() time.Time { return publicNow }})
	rule := newRule(t, "r", []string{"NOPE"}, `{"left":{"price":{}},"op":"gt","right":{"value":1}}`)
	_, err := svc.Backtest(context.Background(), rule, 30)
	var input *InputError
	if !errors.As(err, &input) || !strings.Contains(input.Msg, "NOPE") {
		t.Fatalf("err = %v, want InputError naming NOPE", err)
	}
}

func TestBacktestOtherErrorsAreNotInputErrors(t *testing.T) {
	data := loadPublicCandles(t)
	svc := NewService(Config{Data: failingData{data}, Alerts: &fakeStore{}, Now: func() time.Time { return publicNow }})
	rule := newRule(t, "r", []string{"AAPL"}, `{"left":{"price":{}},"op":"gt","right":{"value":1}}`)
	_, err := svc.Backtest(context.Background(), rule, 30)
	var input *InputError
	if err == nil || errors.As(err, &input) {
		t.Fatalf("err = %v, want a non-input error", err)
	}
}

type failingData struct{ *fakeData }

func (failingData) TimeSeries(context.Context, string, string, int) (twelvedata.Series, error) {
	return twelvedata.Series{}, errors.New("boom")
}

// A condition that is already true the day before the window must not fire
// on the window's first day; with no earlier candle it does.
func TestBacktestStateStartsBeforeWindow(t *testing.T) {
	svc := NewService(Config{Data: loadPublicCandles(t), Alerts: &fakeStore{}, Now: func() time.Time { return publicNow }})
	rule := newRule(t, "r", []string{"AAPL"}, `{"left":{"price":{}},"op":"gt","right":{"value":1}}`)
	got, err := svc.Backtest(context.Background(), rule, 5)
	if err != nil || len(got) != 0 {
		t.Fatalf("days=5: got %v, %v; want none (already true before the window)", got, err)
	}
	got, err = svc.Backtest(context.Background(), rule, 500)
	if err != nil || len(got) != 1 {
		t.Fatalf("days=500: got %v, %v; want one alert on the first candle", got, err)
	}
}

func TestClosedBars(t *testing.T) {
	bars := []twelvedata.Bar{{Date: "2026-12-10"}, {Date: "2026-12-11"}, {Date: "2026-12-12"}}
	dates := func(bs []twelvedata.Bar) []string {
		var out []string
		for _, b := range bs {
			out = append(out, b.Date)
		}
		return out
	}
	crypto := symbolMeta{crypto: true, loc: loadZone("UTC")}
	stock := symbolMeta{loc: loadZone("America/New_York")}
	tests := []struct {
		name string
		meta symbolMeta
		now  string
		want []string
	}{
		{"crypto today is open", crypto, "2026-12-12T23:59:00Z", []string{"2026-12-10", "2026-12-11"}},
		{"crypto closes at 00:00 UTC", crypto, "2026-12-13T00:00:00Z", []string{"2026-12-10", "2026-12-11", "2026-12-12"}},
		{"stock before 16:30 New York", stock, "2026-12-12T21:00:00Z", []string{"2026-12-10", "2026-12-11"}},
		{"stock after 16:30 New York", stock, "2026-12-12T21:30:00Z", []string{"2026-12-10", "2026-12-11", "2026-12-12"}},
		{"stock before close, same local day", stock, "2026-12-11T20:00:00Z", []string{"2026-12-10"}},
	}
	for _, tc := range tests {
		got := dates(closedBars(bars, tc.meta, at(tc.now)))
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestMetaOf(t *testing.T) {
	if !metaOf("BTC/USD", twelvedata.Series{}).crypto {
		t.Error("symbol with / should be crypto/forex")
	}
	if !metaOf("XAU", twelvedata.Series{Type: "Physical Currency"}).crypto {
		t.Error("currency type should be crypto/forex")
	}
	if metaOf("AAPL", twelvedata.Series{Type: "Common Stock"}).crypto {
		t.Error("stock is not crypto")
	}
}

func TestExpectedClosed(t *testing.T) {
	stock := symbolMeta{loc: loadZone("America/New_York")}
	crypto := symbolMeta{crypto: true, loc: loadZone("UTC")}
	tests := []struct {
		meta symbolMeta
		now  string
		want string
	}{
		{stock, "2026-12-14T15:00:00Z", "2026-12-11"}, // Monday 10:00 ET: Friday's candle
		{stock, "2026-12-14T21:45:00Z", "2026-12-14"}, // Monday 16:45 ET: today's
		{stock, "2026-12-12T15:00:00Z", "2026-12-11"}, // Saturday
		{crypto, "2026-12-12T12:00:00Z", "2026-12-11"},
	}
	for _, tc := range tests {
		if got := tc.meta.expectedClosed(at(tc.now)); got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.now, got, tc.want)
		}
	}
}
