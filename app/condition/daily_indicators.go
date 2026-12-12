package condition

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// twelvedata_indicators.json is Twelve Data's own catalogue
// (GET /technical_indicators): every indicator, its parameters and outputs.
// 1day rules read indicators straight from the API, so they are checked
// against it at creation instead of failing later on backtest or never firing.
//
//go:embed twelvedata_indicators.json
var apiIndicatorsJSON []byte

type apiParam struct {
	Type  string   `json:"type"` // int, float, string or bool
	Min   *float64 `json:"min"`
	Max   *float64 `json:"max"`
	Range []any    `json:"range"` // allowed values of a string parameter
}

type apiIndicator struct {
	Params  map[string]apiParam `json:"params"`
	Outputs []string            `json:"outputs"`
}

var apiIndicators = func() map[string]apiIndicator {
	var m map[string]apiIndicator
	if err := json.Unmarshal(apiIndicatorsJSON, &m); err != nil {
		panic("condition: bad twelvedata_indicators.json: " + err.Error())
	}
	return m
}()

// dailyDefaultOutputs picks the output of a multi-line indicator when the
// rule names none, the same line as on the stream (bbands → upper_band, as the task spec says).
// Other multi-line indicators must name their output.
var dailyDefaultOutputs = map[string]string{
	"bbands":   "upper_band",
	"keltner":  "middle_line",
	"macdext":  "macd",
	"stoch":    "slow_k",
	"stochf":   "fast_k",
	"stochrsi": "fast_k",
}

// checkDaily validates a 1day indicator against the API catalogue and
// returns the output to read ("" = the indicator's only value). String
// parameters are rewritten to the API's spelling.
func checkDaily(path, name, output string, params map[string]string) (string, error) {
	spec, ok := apiIndicators[name]
	if !ok {
		return "", fmt.Errorf("%s.name: %q is not a Twelve Data indicator; e.g. rsi, sma, ema, macd, bbands, stoch, adx, atr (see /technical_indicators)", path, name)
	}
	for k, v := range params {
		p, ok := spec.Params[k]
		if !ok {
			return "", fmt.Errorf("%s: unknown parameter %q for %s; use %s", path, k, name, listOrNone(keys(spec.Params)))
		}
		canon, err := p.check(v)
		if err != nil {
			return "", fmt.Errorf("%s.%s: %v", path, k, err)
		}
		params[k] = canon
	}
	switch {
	case output != "":
		if !contains(spec.Outputs, output) {
			return "", fmt.Errorf("%s.output: %q is not an output of %s; use one of %s", path, output, name, strings.Join(spec.Outputs, ", "))
		}
		return output, nil
	case len(spec.Outputs) <= 1 || contains(spec.Outputs, name):
		return "", nil
	case dailyDefaultOutputs[name] != "":
		return dailyDefaultOutputs[name], nil
	default:
		return "", fmt.Errorf("%s.output: %s has several outputs; name one of %s", path, name, strings.Join(spec.Outputs, ", "))
	}
}

func (p apiParam) check(v string) (string, error) {
	switch p.Type {
	case "int":
		n, err := strconv.Atoi(v)
		if err != nil {
			return "", fmt.Errorf("must be a whole number")
		}
		return v, p.checkRange(float64(n))
	case "float":
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return "", fmt.Errorf("must be a number")
		}
		return v, p.checkRange(f)
	case "bool":
		if v != "true" && v != "false" {
			return "", fmt.Errorf("must be true or false")
		}
		return v, nil
	}
	if len(p.Range) == 0 {
		return v, nil
	}
	allowed := make([]string, 0, len(p.Range))
	for _, r := range p.Range {
		s := fmt.Sprint(r)
		if strings.EqualFold(s, v) {
			return s, nil
		}
		allowed = append(allowed, s)
	}
	return "", fmt.Errorf("%q is not allowed; use one of %s", v, strings.Join(allowed, ", "))
}

func (p apiParam) checkRange(f float64) error {
	if p.Min != nil && f < *p.Min {
		return fmt.Errorf("must be at least %v", *p.Min)
	}
	if p.Max != nil && f > *p.Max {
		return fmt.Errorf("must be at most %v", *p.Max)
	}
	return nil
}

func keys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func listOrNone(names []string) string {
	if len(names) == 0 {
		return "no parameters"
	}
	return strings.Join(names, ", ")
}
