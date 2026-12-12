package condition

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Operand is one side of a comparison.
//
// To add an operand, write its type and parser here and add one entry to
// operandParsers. If it needs a new kind of data, add a method to Env (or,
// for data only one engine has, an optional interface such as NewsEnv).
type Operand interface {
	// Key names the operand in an alert's values, e.g. "price" or "rsi(5min,time_period=14)".
	Key() string
	// Eval returns the operand's value, or false when there is none yet.
	Eval(env Env) (float64, bool)
}

type operandParser func(path string, body json.RawMessage) (Operand, error)

var operandParsers = map[string]operandParser{
	"value":     parseValue,
	"price":     parsePrice,
	"indicator": parseIndicator,
	"field":     parseField,
	"news":      parseNews,
}

// OperandNames lists the supported operands, sorted.
func OperandNames() []string {
	names := make([]string, 0, len(operandParsers))
	for n := range operandParsers {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// --- value ---

type constant float64

func (c constant) Key() string              { return strconv.FormatFloat(float64(c), 'f', -1, 64) }
func (c constant) Eval(Env) (float64, bool) { return float64(c), true }

func parseValue(path string, body json.RawMessage) (Operand, error) {
	var n json.Number
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&n); err != nil {
		return nil, fmt.Errorf(`%s: must be a number, e.g. {"value": 1.085}`, path)
	}
	f, err := n.Float64()
	if err != nil {
		return nil, fmt.Errorf("%s: %q is not a valid number", path, n.String())
	}
	return constant(f), nil
}

// --- price ---

type price struct{}

func (price) Key() string                  { return "price" }
func (price) Eval(env Env) (float64, bool) { return env.Price() }

func parsePrice(path string, body json.RawMessage) (Operand, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil || len(obj) != 0 {
		return nil, fmt.Errorf(`%s: takes no parameters; write {"price": {}}`, path)
	}
	return price{}, nil
}

// --- field ---

type field struct{ path string }

func (f field) Key() string                  { return f.path }
func (f field) Eval(env Env) (float64, bool) { return env.Field(f.path) }

var fieldPattern = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[A-Za-z0-9_]+)+$`)

func parseField(path string, body json.RawMessage) (Operand, error) {
	var s string
	if err := json.Unmarshal(body, &s); err != nil {
		return nil, fmt.Errorf(`%s: must be a string "<endpoint>.<path>", e.g. "statistics.valuations_metrics.trailing_pe"`, path)
	}
	if !fieldPattern.MatchString(s) {
		return nil, fmt.Errorf(`%s: %q is not "<endpoint>.<path>"; use dot-separated keys and array indexes, e.g. "earnings.earnings.0.surprise_prc"`, path, s)
	}
	return field{path: s}, nil
}

// --- news ---

// NewsItem is one news item (a press release) a news rule is evaluated on.
type NewsItem struct {
	ID          string
	Title       string
	Source      string
	PublishedAt time.Time
}

// NewsEnv is the Env of the news engine: each evaluation is one news item.
// Other engines have no news, so news operands read as missing there.
type NewsEnv interface {
	News() NewsItem
}

// news is 1 when the item being evaluated matches the filter, else 0. A news
// rule is written as a comparison, e.g. {"left": {"news": {}}, "op": "gt",
// "right": {"value": 0}}, and fires once per matching item.
type news struct {
	contains string // lower-case substring of the title; "" = any item
}

func (n news) Key() string {
	if n.contains == "" {
		return "news"
	}
	return "news(contains=" + n.contains + ")"
}

func (n news) Eval(env Env) (float64, bool) {
	ne, ok := env.(NewsEnv)
	if !ok {
		return 0, false
	}
	if strings.Contains(strings.ToLower(ne.News().Title), n.contains) {
		return 1, true
	}
	return 0, true
}

func parseNews(path string, body json.RawMessage) (Operand, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil || obj == nil {
		return nil, fmt.Errorf(`%s: must be an object: {} for any news item, or {"contains": "earnings"} to match words in the title`, path)
	}
	n := news{}
	for k, raw := range obj {
		if k != "contains" {
			return nil, fmt.Errorf(`%s: unknown parameter %q; the only parameter is "contains", e.g. {"contains": "earnings"}`, path, k)
		}
		var s string
		if err := json.Unmarshal(raw, &s); err != nil || strings.TrimSpace(s) == "" || len(s) > 100 {
			return nil, fmt.Errorf(`%s.contains: must be a non-empty string of at most 100 characters, e.g. "earnings"`, path)
		}
		n.contains = strings.ToLower(strings.TrimSpace(s))
	}
	return n, nil
}

// --- indicator ---

// DailyInterval is the interval of daily rules.
const DailyInterval = "1day"

// Intervals supported by the engine, in order. Stream indicators are built
// from ticks; 1day indicators come from the API.
var supportedIntervals = []string{"1min", "5min", "15min", "30min", "1h", DailyInterval}

var intervalDurations = map[string]time.Duration{
	"1min":  time.Minute,
	"5min":  5 * time.Minute,
	"15min": 15 * time.Minute,
	"30min": 30 * time.Minute,
	"1h":    time.Hour,
}

// IntervalDuration returns the candle length of an intraday interval.
func IntervalDuration(interval string) (time.Duration, bool) {
	d, ok := intervalDurations[interval]
	return d, ok
}

// streamSpec describes an indicator the engine computes itself from ticks.
type streamSpec struct {
	defaults map[string]string
	ints     []string // integer parameters
	floats   []string // positive number parameters
	outputs  []string // first one is the default
}

var streamSpecs = map[string]streamSpec{
	"sma":    {defaults: map[string]string{"time_period": "9"}, ints: []string{"time_period"}, outputs: []string{"sma"}},
	"ema":    {defaults: map[string]string{"time_period": "9"}, ints: []string{"time_period"}, outputs: []string{"ema"}},
	"rsi":    {defaults: map[string]string{"time_period": "14"}, ints: []string{"time_period"}, outputs: []string{"rsi"}},
	"roc":    {defaults: map[string]string{"time_period": "9"}, ints: []string{"time_period"}, outputs: []string{"roc"}},
	"macd":   {defaults: map[string]string{"fast_period": "12", "slow_period": "26", "signal_period": "9"}, ints: []string{"fast_period", "slow_period", "signal_period"}, outputs: []string{"macd", "macd_signal", "macd_hist"}},
	"bbands": {defaults: map[string]string{"time_period": "20", "sd": "2", "ma_type": "SMA"}, ints: []string{"time_period"}, floats: []string{"sd"}, outputs: []string{"middle_band", "upper_band", "lower_band"}},
}

// StreamIndicatorNames lists the indicators available on intraday intervals.
func StreamIndicatorNames() []string {
	names := make([]string, 0, len(streamSpecs))
	for n := range streamSpecs {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// IndicatorRef identifies one indicator value a rule reads.
type IndicatorRef struct {
	Name     string            // e.g. "rsi"
	Interval string            // e.g. "5min" or "1day"
	Params   map[string]string // API parameters, defaults filled in for stream indicators
	Output   string            // which value to read, e.g. "macd_signal"; "" = the API's only/first value
	Instance string            // one computation: name, interval and params
	Key      string            // Instance plus output
}

type indicator struct{ ref IndicatorRef }

func (i *indicator) Key() string                  { return i.ref.Key }
func (i *indicator) Eval(env Env) (float64, bool) { return env.Indicator(&i.ref) }

var indicatorName = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

func parseIndicator(path string, body json.RawMessage) (Operand, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil || obj == nil {
		return nil, fmt.Errorf(`%s: must be an object, e.g. {"name": "rsi", "interval": "5min", "time_period": 14}`, path)
	}
	name, err := stringParam(obj, "name")
	if err != nil || name == "" {
		return nil, fmt.Errorf(`%s.name: required string, e.g. "rsi"`, path)
	}
	name = strings.ToLower(name)
	if !indicatorName.MatchString(name) {
		return nil, fmt.Errorf("%s.name: %q is not an indicator name", path, name)
	}
	interval, err := stringParam(obj, "interval")
	if err != nil || interval == "" {
		return nil, fmt.Errorf(`%s.interval: required string, one of %s`, path, strings.Join(supportedIntervals, ", "))
	}
	if interval != DailyInterval {
		if _, ok := intervalDurations[interval]; !ok {
			return nil, fmt.Errorf("%s.interval: unsupported interval %q; use one of %s", path, interval, strings.Join(supportedIntervals, ", "))
		}
	}
	output, err := stringParam(obj, "output")
	if err != nil {
		return nil, fmt.Errorf("%s.output: must be a string", path)
	}

	params := map[string]string{}
	for k, raw := range obj {
		if k == "name" || k == "interval" || k == "output" {
			continue
		}
		v, err := scalar(raw)
		if err != nil {
			return nil, fmt.Errorf("%s.%s: must be a number or a string", path, k)
		}
		params[k] = v
	}

	if interval != DailyInterval {
		spec, ok := streamSpecs[name]
		if !ok {
			return nil, fmt.Errorf("%s.name: %q is not available on intraday intervals; use one of %s, or interval %q", path, name, strings.Join(StreamIndicatorNames(), ", "), DailyInterval)
		}
		if err := spec.check(path, params); err != nil {
			return nil, err
		}
		if output == "" {
			output = spec.outputs[0]
		}
		if !contains(spec.outputs, output) {
			return nil, fmt.Errorf("%s.output: %q is not an output of %s; use one of %s", path, output, name, strings.Join(spec.outputs, ", "))
		}
	} else if output, err = checkDaily(path, name, output, params); err != nil {
		return nil, err
	}

	ref := IndicatorRef{Name: name, Interval: interval, Params: params, Output: output}
	ref.Instance = instanceKey(name, interval, params)
	ref.Key = ref.Instance
	if output != "" && output != name {
		ref.Key += "." + output
	}
	return &indicator{ref: ref}, nil
}

func (s streamSpec) check(path string, params map[string]string) error {
	for k, v := range s.defaults {
		if _, ok := params[k]; !ok {
			params[k] = v
		}
	}
	for k, v := range params {
		switch {
		case contains(s.ints, k):
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 || n > 1000 {
				return fmt.Errorf("%s.%s: must be a whole number from 1 to 1000", path, k)
			}
		case contains(s.floats, k):
			f, err := strconv.ParseFloat(v, 64)
			if err != nil || f <= 0 {
				return fmt.Errorf("%s.%s: must be a positive number", path, k)
			}
		case k == "ma_type":
			if strings.ToUpper(v) != "SMA" {
				return fmt.Errorf(`%s.ma_type: only "SMA" is supported on intraday intervals`, path)
			}
			params[k] = "SMA"
		case k == "series_type":
			if v != "close" {
				return fmt.Errorf(`%s.series_type: only "close" is supported on intraday intervals`, path)
			}
		default:
			allowed := append(append([]string{}, s.ints...), s.floats...)
			if _, ok := s.defaults["ma_type"]; ok {
				allowed = append(allowed, "ma_type")
			}
			allowed = append(allowed, "series_type", "output")
			sort.Strings(allowed)
			return fmt.Errorf("%s: unknown parameter %q; use %s", path, k, strings.Join(allowed, ", "))
		}
	}
	if fast, slow := params["fast_period"], params["slow_period"]; fast != "" && slow != "" {
		f, _ := strconv.Atoi(fast)
		sl, _ := strconv.Atoi(slow)
		if f >= sl {
			return fmt.Errorf("%s: fast_period must be smaller than slow_period", path)
		}
	}
	return nil
}

func instanceKey(name, interval string, params map[string]string) string {
	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(name)
	b.WriteString("(")
	b.WriteString(interval)
	for _, k := range keys {
		b.WriteString(",")
		b.WriteString(k)
		b.WriteString("=")
		b.WriteString(params[k])
	}
	b.WriteString(")")
	return b.String()
}

func stringParam(obj map[string]json.RawMessage, key string) (string, error) {
	raw, ok := obj[key]
	if !ok {
		return "", nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", err
	}
	return s, nil
}

// scalar turns a JSON number or string into its canonical string form.
func scalar(raw json.RawMessage) (string, error) {
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s, nil
	}
	var b bool
	if err := json.Unmarshal(raw, &b); err == nil {
		return strconv.FormatBool(b), nil
	}
	var n json.Number
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&n); err != nil {
		return "", err
	}
	f, err := n.Float64()
	if err != nil {
		return "", err
	}
	return strconv.FormatFloat(f, 'f', -1, 64), nil
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}
