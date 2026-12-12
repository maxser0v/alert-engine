package daily

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"alertengine/app/condition"
	"alertengine/app/twelvedata"
)

const (
	dateLayout = "2006-01-02"
	// stockCloseDelay is when we trust a US stock's daily candle for today to
	// be final: the exchange closes at 16:00 local time, the API needs a bit.
	stockCloseHour, stockCloseMinute = 16, 30
	defaultExchangeZone              = "America/New_York"
)

// symbolMeta is what the worker needs to know about a symbol's trading calendar.
type symbolMeta struct {
	crypto bool // trades every calendar day; candles close at 00:00 UTC
	loc    *time.Location
}

// symbolData is everything one symbol's rules read: closed candles, the
// indicator series and the resolved fundamentals fields.
type symbolData struct {
	meta       symbolMeta
	bars       []twelvedata.Bar                         // closed candles only, oldest first
	indicators map[string]map[string]map[string]float64 // instance -> date -> output -> value
	fields     map[string]float64                       // path -> value; unresolvable paths are absent
}

// loadSymbol fetches what conds need for one symbol: size daily candles, the
// same number of rows of each distinct indicator, and each fundamentals
// endpoint once.
func (s *Service) loadSymbol(ctx context.Context, symbol string, conds []*condition.Condition, size int) (*symbolData, error) {
	series, err := s.cfg.Data.TimeSeries(ctx, symbol, condition.DailyInterval, size)
	if err != nil {
		if isClientError(err) {
			return nil, &InputError{Msg: fmt.Sprintf("symbol %q: Twelve Data has no daily data for it (%v)", symbol, err)}
		}
		return nil, fmt.Errorf("time_series %s: %w", symbol, err)
	}
	d := &symbolData{
		meta:       metaOf(symbol, series),
		indicators: map[string]map[string]map[string]float64{},
		fields:     map[string]float64{},
	}
	d.bars = closedBars(series.Bars, d.meta, s.cfg.Now())

	refs, paths := needs(conds)
	for _, ref := range refs {
		if err := s.loadIndicator(ctx, d, symbol, ref, size); err != nil {
			return nil, err
		}
	}
	if err := s.loadFields(ctx, d, symbol, paths); err != nil {
		return nil, err
	}
	return d, nil
}

// prefetch warms the client cache for many symbols at once: one batched
// time-series request, and one per distinct indicator over the symbols whose
// conditions read it. Failures only cost the saving; single calls still work.
func (s *Service) prefetch(ctx context.Context, wanted map[string][]*condition.Condition, size int) {
	symbols := make([]string, 0, len(wanted))
	for symbol := range wanted {
		symbols = append(symbols, symbol)
	}
	sort.Strings(symbols)
	if err := s.cfg.Data.PrefetchTimeSeries(ctx, symbols, condition.DailyInterval, size); err != nil {
		s.cfg.Logger.Warn("daily prefetch of time series failed", "symbols", len(symbols), "err", err)
	}

	refs := map[string]*condition.IndicatorRef{}
	bySymbols := map[string][]string{}
	for _, symbol := range symbols {
		instances, _ := needs(wanted[symbol])
		for _, ref := range instances {
			refs[ref.Instance] = ref
			bySymbols[ref.Instance] = append(bySymbols[ref.Instance], symbol)
		}
	}
	for instance, ref := range refs {
		if err := s.cfg.Data.PrefetchIndicator(ctx, bySymbols[instance], ref, size); err != nil {
			s.cfg.Logger.Warn("daily prefetch of indicator failed", "indicator", instance, "symbols", len(bySymbols[instance]), "err", err)
		}
	}
}

// needs lists the distinct indicator computations and field paths of conds.
func needs(conds []*condition.Condition) (refs []*condition.IndicatorRef, paths []string) {
	seenRef := map[string]bool{}
	seenPath := map[string]bool{}
	for _, c := range conds {
		for _, ref := range c.Indicators() {
			// Outputs of one computation (macd, macd_signal) share one API call.
			if !seenRef[ref.Instance] {
				seenRef[ref.Instance] = true
				refs = append(refs, ref)
			}
		}
		for _, p := range c.Fields() {
			if !seenPath[p] {
				seenPath[p] = true
				paths = append(paths, p)
			}
		}
	}
	return refs, paths
}

func (s *Service) loadIndicator(ctx context.Context, d *symbolData, symbol string, ref *condition.IndicatorRef, size int) error {
	points, err := s.cfg.Data.Indicator(ctx, symbol, ref, size)
	if err != nil {
		if isClientError(err) {
			return &InputError{Msg: fmt.Sprintf("indicator %s for %q: %v", ref.Instance, symbol, err)}
		}
		return fmt.Errorf("indicator %s %s: %w", ref.Instance, symbol, err)
	}
	byDate := make(map[string]map[string]float64, len(points))
	for _, p := range points {
		date := p.Date
		if date == "" {
			date = p.Time.UTC().Format(dateLayout)
		}
		byDate[date] = p.Values
	}
	d.indicators[ref.Instance] = byDate
	return nil
}

// loadFields calls each fundamentals endpoint once and resolves every path.
// A path with no numeric value is simply left out: comparisons with it are false.
func (s *Service) loadFields(ctx context.Context, d *symbolData, symbol string, paths []string) error {
	endpoints := map[string][]byte{}
	for _, path := range paths {
		endpoint, _ := splitField(path)
		raw, done := endpoints[endpoint]
		if !done {
			var err error
			raw, err = s.cfg.Data.Endpoint(ctx, endpoint, symbol)
			switch {
			case err == nil:
			case isClientError(err):
				raw = nil // e.g. earnings for an ETF: the path does not exist
			default:
				return fmt.Errorf("%s %s: %w", endpoint, symbol, err)
			}
			endpoints[endpoint] = raw
		}
		if v, ok := resolveField(raw, path); ok {
			d.fields[path] = v
		}
	}
	return nil
}

// isClientError reports whether the API said "no such thing" (4xx other than
// the rate limit) as opposed to failing.
func isClientError(err error) bool {
	if errors.Is(err, twelvedata.ErrNotFound) {
		return true
	}
	// 401/403 are our key's problem and 429 is the credit limit: those are
	// upstream failures, not a bad symbol or indicator in the user's rule.
	var api *twelvedata.APIError
	if !errors.As(err, &api) {
		return false
	}
	switch api.Code {
	case 401, 403, 429:
		return false
	}
	return api.Code >= 400 && api.Code < 500
}

// metaOf decides how a symbol's calendar works from its name and the API's type.
func metaOf(symbol string, s twelvedata.Series) symbolMeta {
	typ := strings.ToLower(s.Type)
	crypto := strings.Contains(symbol, "/") ||
		strings.Contains(typ, "currency") || strings.Contains(typ, "crypto") || strings.Contains(typ, "digital")
	return symbolMeta{crypto: crypto, loc: loadZone(s.ExchangeTimezone)}
}

func loadZone(name string) *time.Location {
	if name == "" {
		name = defaultExchangeZone
	}
	if loc, err := time.LoadLocation(name); err == nil {
		return loc
	}
	return time.FixedZone("EST", -5*3600)
}

// guessMeta is used before the first fetch: only the symbol name is known.
func guessMeta(symbol string) symbolMeta {
	return symbolMeta{crypto: strings.Contains(symbol, "/"), loc: loadZone("")}
}

func barDate(b twelvedata.Bar) string {
	if b.Date != "" {
		return b.Date
	}
	return b.Time.UTC().Format(dateLayout)
}

// closedBars drops the candle that is still forming. Crypto and forex candles
// close at 00:00 UTC; a stock's candle for today is final from 16:30 exchange
// time (it never exists on weekends, so no weekday check is needed).
func closedBars(bars []twelvedata.Bar, m symbolMeta, now time.Time) []twelvedata.Bar {
	today := m.today(now)
	afterClose := m.afterClose(now)
	closed := make([]twelvedata.Bar, 0, len(bars))
	for _, b := range bars {
		date := barDate(b)
		if date < today || (date == today && afterClose) {
			closed = append(closed, b)
		}
	}
	return closed
}

// today is the calendar date that matters for the symbol: UTC for crypto and
// forex, the exchange's local date for stocks.
func (m symbolMeta) today(now time.Time) string {
	if m.crypto {
		return now.UTC().Format(dateLayout)
	}
	return now.In(m.loc).Format(dateLayout)
}

// afterClose says whether today's candle is already final (never for crypto).
func (m symbolMeta) afterClose(now time.Time) bool {
	if m.crypto {
		return false
	}
	local := now.In(m.loc)
	return local.Hour() > stockCloseHour || (local.Hour() == stockCloseHour && local.Minute() >= stockCloseMinute)
}

// expectedClosed is the date of the newest candle that should exist by now.
func (m symbolMeta) expectedClosed(now time.Time) string {
	if m.crypto {
		return now.UTC().AddDate(0, 0, -1).Format(dateLayout)
	}
	local := now.In(m.loc)
	day := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC)
	if !isWeekday(day) || !m.afterClose(now) {
		day = day.AddDate(0, 0, -1)
		for !isWeekday(day) {
			day = day.AddDate(0, 0, -1)
		}
	}
	return day.Format(dateLayout)
}

func isWeekday(t time.Time) bool {
	return t.Weekday() != time.Saturday && t.Weekday() != time.Sunday
}

// dayEnv is the condition Env for one symbol on one closed candle.
type dayEnv struct {
	d   *symbolData
	bar twelvedata.Bar
}

func (e dayEnv) Price() (float64, bool) { return e.bar.Close, true }

func (e dayEnv) Field(path string) (float64, bool) {
	v, ok := e.d.fields[path]
	return v, ok
}

// Indicator reads the value on the candle's date. The API names the value
// after the indicator ("rsi") or by output ("macd_signal"); see pickValue.
func (e dayEnv) Indicator(ref *condition.IndicatorRef) (float64, bool) {
	values, ok := e.d.indicators[ref.Instance][barDate(e.bar)]
	if !ok {
		return 0, false
	}
	return pickValue(values, ref)
}

// pickValue chooses the number to read from one indicator row: the requested
// output, else the key named like the indicator, else the only key. If several
// keys remain and none matches, the first in sorted order is used (stable, if
// arbitrary; no indicator we know of does this).
func pickValue(values map[string]float64, ref *condition.IndicatorRef) (float64, bool) {
	if ref.Output != "" {
		v, ok := values[ref.Output]
		return v, ok
	}
	if v, ok := values[ref.Name]; ok {
		return v, true
	}
	if len(values) == 0 {
		return 0, false
	}
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return values[keys[0]], true
}
