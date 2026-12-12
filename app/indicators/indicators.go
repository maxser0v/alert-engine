// Package indicators computes price indicators incrementally from candle
// closes. Each indicator keeps O(period) state and follows TA-Lib, which is
// what Twelve Data uses.
package indicators

import (
	"fmt"
	"strconv"
)

// Indicator is fed one closed candle at a time.
type Indicator interface {
	// Update adds the close of one closed candle.
	Update(close float64)
	// Value returns an output (e.g. "rsi", "macd_signal", "upper_band"),
	// or false until enough candles have been seen.
	Value(output string) (float64, bool)
}

// maxWarmup caps WarmupBars so huge periods cannot ask for endless history.
const maxWarmup = 5000

// New builds an indicator from its name and canonical params (as in
// condition.IndicatorRef.Params, defaults already filled in).
func New(name string, params map[string]string) (Indicator, error) {
	p, err := newParams(name, params)
	if err != nil {
		return nil, err
	}
	switch name {
	case "sma":
		return newSMA(p.int("time_period")), nil
	case "ema":
		return newEMA(p.int("time_period")), nil
	case "rsi":
		return newRSI(p.int("time_period")), nil
	case "roc":
		return newROC(p.int("time_period")), nil
	case "macd":
		return newMACD(p.int("fast_period"), p.int("slow_period"), p.int("signal_period")), nil
	default: // "bbands"; newParams rejected every other name
		return newBBands(p.int("time_period"), p.float("sd")), nil
	}
}

// WarmupBars is how many closed candles to replay before the values match
// Twelve Data's within 0.5%. Unknown names or bad params return 0.
func WarmupBars(name string, params map[string]string) int {
	p, err := newParams(name, params)
	if err != nil {
		return 0
	}
	var bars int
	switch name {
	case "sma", "bbands":
		bars = p.int("time_period")
	case "roc":
		bars = p.int("time_period") + 1
	case "ema", "rsi":
		bars = max(10*p.int("time_period"), 100)
	case "macd":
		bars = max(10*(p.int("slow_period")+p.int("signal_period")), 200)
	}
	return min(bars, maxWarmup)
}

// spec lists the accepted params of one indicator and their defaults.
type spec struct {
	ints   map[string]int
	floats map[string]float64
	// ignored params are accepted but have no effect.
	ignored []string
}

var specs = map[string]spec{
	"sma":    {ints: map[string]int{"time_period": 9}, ignored: []string{"series_type"}},
	"ema":    {ints: map[string]int{"time_period": 9}, ignored: []string{"series_type"}},
	"rsi":    {ints: map[string]int{"time_period": 14}, ignored: []string{"series_type"}},
	"roc":    {ints: map[string]int{"time_period": 9}, ignored: []string{"series_type"}},
	"macd":   {ints: map[string]int{"fast_period": 12, "slow_period": 26, "signal_period": 9}, ignored: []string{"series_type"}},
	"bbands": {ints: map[string]int{"time_period": 20}, floats: map[string]float64{"sd": 2}, ignored: []string{"series_type", "ma_type"}},
}

// params holds validated numeric params with defaults applied.
type params struct {
	ints   map[string]int
	floats map[string]float64
}

func (p params) int(name string) int       { return p.ints[name] }
func (p params) float(name string) float64 { return p.floats[name] }

func newParams(name string, given map[string]string) (params, error) {
	s, ok := specs[name]
	if !ok {
		return params{}, fmt.Errorf("unknown indicator %q", name)
	}
	p := params{ints: map[string]int{}, floats: map[string]float64{}}
	for k, v := range s.ints {
		p.ints[k] = v
	}
	for k, v := range s.floats {
		p.floats[k] = v
	}
	for k, v := range given {
		if err := p.set(s, name, k, v); err != nil {
			return params{}, err
		}
	}
	return p, nil
}

func (p params) set(s spec, name, key, value string) error {
	if _, ok := s.ints[key]; ok {
		n, err := strconv.Atoi(value)
		if err != nil || n < 1 {
			return fmt.Errorf("%s.%s: must be a whole number >= 1, got %q", name, key, value)
		}
		p.ints[key] = n
		return nil
	}
	if _, ok := s.floats[key]; ok {
		f, err := strconv.ParseFloat(value, 64)
		if err != nil || f <= 0 {
			return fmt.Errorf("%s.%s: must be a positive number, got %q", name, key, value)
		}
		p.floats[key] = f
		return nil
	}
	for _, ig := range s.ignored {
		if ig == key {
			return nil
		}
	}
	return fmt.Errorf("%s: unknown param %q", name, key)
}
