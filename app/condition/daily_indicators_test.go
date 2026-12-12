package condition

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

func dailyCond(indicator string) json.RawMessage {
	return json.RawMessage(`{"left":{"indicator":` + indicator + `},"op":"gt","right":{"value":1}}`)
}

func TestDailyIndicatorsAreChecked(t *testing.T) {
	bad := map[string]string{
		`{"name":"vibes","interval":"1day"}`:                      "not a Twelve Data indicator",
		`{"name":"rsi","interval":"1day","time_periood":50}`:      `unknown parameter "time_periood"`,
		`{"name":"rsi","interval":"1day","time_period":0}`:        "at least 1",
		`{"name":"rsi","interval":"1day","time_period":"abc"}`:    "whole number",
		`{"name":"rsi","interval":"1day","time_period":1.5}`:      "whole number",
		`{"name":"rsi","interval":"1day","output":"macd_signal"}`: "not an output of rsi",
		`{"name":"macd","interval":"1day","output":"signal"}`:     "use one of macd, macd_hist, macd_signal",
		`{"name":"bbands","interval":"1day","ma_type":"XYZ"}`:     "not allowed",
		`{"name":"aroon","interval":"1day"}`:                      "several outputs",
		`{"name":"bbands","interval":"1day","sd":0}`:              "at least",
	}
	for ind, want := range bad {
		_, err := Parse(dailyCond(ind))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want it to contain %q", ind, err, want)
		}
	}
}

func TestDailyIndicatorOutputs(t *testing.T) {
	cases := map[string]string{
		`{"name":"rsi","interval":"1day","time_period":14}`:         "",
		`{"name":"macd","interval":"1day"}`:                         "",
		`{"name":"macd","interval":"1day","output":"macd_signal"}`:  "macd_signal",
		`{"name":"bbands","interval":"1day","ma_type":"ema"}`:       "upper_band",
		`{"name":"bbands","interval":"1day","output":"lower_band"}`: "lower_band",
		`{"name":"stoch","interval":"1day"}`:                        "slow_k",
		`{"name":"aroon","interval":"1day","output":"aroon_up"}`:    "aroon_up",
		`{"name":"dpo","interval":"1day","centered":true}`:          "",
	}
	for ind, want := range cases {
		c, err := Parse(dailyCond(ind))
		if err != nil {
			t.Errorf("%s: %v", ind, err)
			continue
		}
		ref := c.Indicators()[0]
		if ref.Output != want {
			t.Errorf("%s: output %q, want %q", ind, ref.Output, want)
		}
		if ind == `{"name":"bbands","interval":"1day","ma_type":"ema"}` && ref.Params["ma_type"] != "EMA" {
			t.Errorf("ma_type not canonical: %q", ref.Params["ma_type"])
		}
	}
}

// TestPublicCasesStillParse: every public eval rule is still accepted.
func TestPublicCasesStillParse(t *testing.T) {
	raw, err := os.ReadFile("../../evals/public_cases.json")
	if err != nil {
		t.Skip(err)
	}
	var cases map[string]json.RawMessage
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for _, sec := range []string{"daily", "fundamentals", "stream"} {
		var list []struct {
			ID   string `json:"id"`
			Rule struct {
				Condition json.RawMessage `json:"condition"`
			} `json:"rule"`
		}
		if err := json.Unmarshal(cases[sec], &list); err != nil {
			t.Fatal(err)
		}
		for _, c := range list {
			if _, err := Parse(c.Rule.Condition); err != nil {
				t.Errorf("%s: %v", c.ID, err)
			}
		}
	}
}

// Without "output" a multi-line indicator reads its first line, as the task
// spec says: macd for macd, upper_band for bbands.
func TestStreamIndicatorOutputs(t *testing.T) {
	cases := map[string]string{
		`{"name":"macd","interval":"5min"}`:                         "macd",
		`{"name":"bbands","interval":"5min"}`:                       "upper_band",
		`{"name":"bbands","interval":"1min","output":"lower_band"}`: "lower_band",
	}
	for ind, want := range cases {
		c, err := Parse(dailyCond(ind))
		if err != nil {
			t.Errorf("%s: %v", ind, err)
			continue
		}
		if got := c.Indicators()[0].Output; got != want {
			t.Errorf("%s: output %q, want %q", ind, got, want)
		}
	}
	if _, err := Parse(dailyCond(`{"name":"bbands","interval":"5min","output":"top"}`)); err == nil {
		t.Error("unknown output accepted")
	}
}
