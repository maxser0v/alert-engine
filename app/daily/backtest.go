package daily

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"alertengine/app/condition"
	"alertengine/app/rules"
)

const (
	// backtestConcurrency bounds parallel symbol loads; the client limits
	// credits, this only keeps the number of open requests sane.
	backtestConcurrency = 4
	// backtestMargin is extra history fetched beyond the window so the day
	// before it, and holes in the API's data, are covered.
	backtestMargin = 15
)

// BacktestAlert is one firing a rule would have had on a past daily candle.
type BacktestAlert struct {
	Symbol      string             `json:"symbol"`
	TriggeredAt string             `json:"triggered_at"` // the candle's date, e.g. "2026-11-11"
	Values      map[string]float64 `json:"values"`
}

// Backtest replays r over the last `days` closed daily candles of each of its
// symbols and returns what would have fired, sorted by date then symbol.
//
// A fresh state starts on the candle just before the window, so a crossing
// on the first day has a previous value; alerts are reported only inside the
// window. A condition that is already true on that earlier candle counts as
// fired before the window and does not fire on its first day.
func (s *Service) Backtest(ctx context.Context, r *rules.Rule, days int) ([]BacktestAlert, error) {
	cond := r.Cond
	if cond == nil {
		var err error
		if cond, err = condition.Parse(r.Condition); err != nil {
			return nil, &InputError{Msg: err.Error()}
		}
	}
	symbols := uniqueSymbols(r.Symbols)
	if len(symbols) > 1 {
		wanted := make(map[string][]*condition.Condition, len(symbols))
		for _, symbol := range symbols {
			wanted[symbol] = []*condition.Condition{cond}
		}
		s.prefetch(ctx, wanted, days+backtestMargin)
	}
	perSymbol := make([][]BacktestAlert, len(symbols))
	errs := make([]error, len(symbols))

	var wg sync.WaitGroup
	slots := make(chan struct{}, backtestConcurrency)
	for i, symbol := range symbols {
		wg.Add(1)
		slots <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			perSymbol[i], errs[i] = s.backtestSymbol(ctx, symbol, cond, days)
		}()
	}
	wg.Wait()

	out := []BacktestAlert{}
	for i := range symbols {
		if errs[i] != nil {
			return nil, errs[i]
		}
		out = append(out, perSymbol[i]...)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].TriggeredAt != out[j].TriggeredAt {
			return out[i].TriggeredAt < out[j].TriggeredAt
		}
		return out[i].Symbol < out[j].Symbol
	})
	return out, nil
}

func (s *Service) backtestSymbol(ctx context.Context, symbol string, cond *condition.Condition, days int) ([]BacktestAlert, error) {
	d, err := s.loadSymbol(ctx, symbol, []*condition.Condition{cond}, days+backtestMargin)
	if err != nil {
		return nil, err
	}
	bars := d.bars
	var st condition.State
	if len(bars) > days {
		// The candle before the window only seeds the state.
		cond.Step(dayEnv{d: d, bar: bars[len(bars)-days-1]}, &st)
		bars = bars[len(bars)-days:]
	}
	var out []BacktestAlert
	for _, bar := range bars {
		env := dayEnv{d: d, bar: bar}
		if fire, _ := cond.Step(env, &st); fire {
			out = append(out, BacktestAlert{Symbol: symbol, TriggeredAt: barDate(bar), Values: cond.Values(env)})
		}
	}
	return out, nil
}

func uniqueSymbols(symbols []string) []string {
	seen := make(map[string]bool, len(symbols))
	out := make([]string, 0, len(symbols))
	for _, s := range symbols {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

// intradayInterval returns the first non-daily interval the condition reads,
// or "" if it can be replayed on daily candles.
func intradayInterval(c *condition.Condition) string {
	for _, interval := range c.Intervals() {
		if interval != condition.DailyInterval {
			return interval
		}
	}
	return ""
}

func backtestUnsupported(interval string) error {
	return fmt.Errorf("backtest replays daily candles, but this rule uses %s indicators; use interval %q to backtest it", interval, condition.DailyInterval)
}
