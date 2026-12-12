package daily

import (
	"context"
	"slices"
	"sync"
	"time"

	"alertengine/app/alerts"
	"alertengine/app/condition"
	"alertengine/app/rules"
	"alertengine/app/twelvedata"
)

const (
	// liveBars is how many candles and indicator rows a live refresh reads:
	// enough to catch up after a few days offline.
	liveBars = 40
	// missRetry is how long to wait before asking again when the newest
	// candle has not appeared yet (holiday, late data).
	missRetry = time.Hour
	// refreshWorkers bounds symbols refreshed in parallel; the client's credit
	// limiter caps the real request rate.
	refreshWorkers = 8
)

// Start loads the persisted rule states and starts the worker. It returns
// after startup; call it before rules are added.
func (s *Service) Start(ctx context.Context) error {
	if err := s.loadStates(ctx); err != nil {
		return err
	}
	go s.run(ctx)
	return nil
}

func (s *Service) loadStates(ctx context.Context) error {
	loaded, err := s.cfg.Alerts.LoadRuleStates(ctx)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for ruleID, bySymbol := range loaded {
		s.states[ruleID] = bySymbol
	}
	return nil
}

// RuleAdded starts running a daily rule. It never blocks: the worker seeds
// the rule on its next round, which the nudge below starts right away.
func (s *Service) RuleAdded(r *rules.Rule) {
	if r.Kind != condition.KindDaily || r.Cond == nil {
		return
	}
	s.mu.Lock()
	s.rules[r.ID] = r
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default: // a round is already pending
	}
}

// RuleRemoved stops running a rule and forgets its state.
func (s *Service) RuleRemoved(r *rules.Rule) {
	s.mu.Lock()
	delete(s.rules, r.ID)
	delete(s.states, r.ID)
	s.mu.Unlock()
}

func (s *Service) run(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.Poll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-s.wake:
		}
		s.round(ctx)
	}
}

// job is one symbol to refresh and the rules that need its data.
type job struct {
	symbol string
	rules  []*rules.Rule
}

// round refreshes every symbol that has a rule needing a new candle. It first
// warms the client cache with batched requests, then refreshes symbols on a
// bounded pool so one slow symbol (fundamentals are one call each) does not
// hold up the rest.
func (s *Service) round(ctx context.Context) {
	started := time.Now()
	now := s.cfg.Now()
	jobs := s.dueJobs(now)
	if len(jobs) == 0 {
		return
	}
	wanted := make(map[string][]*condition.Condition, len(jobs))
	for _, j := range jobs {
		for _, r := range j.rules {
			wanted[j.symbol] = append(wanted[j.symbol], r.Cond)
		}
	}
	s.prefetch(ctx, wanted, liveBars)

	var wg sync.WaitGroup
	slots := make(chan struct{}, refreshWorkers)
	for _, j := range jobs {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		slots <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			s.refresh(ctx, j, now)
		}()
	}
	wg.Wait()
	s.cfg.Logger.Info("daily round", "symbols", len(jobs), "took", time.Since(started).Round(time.Millisecond))
}

// dueJobs lists, per symbol, the rules that are new (no state yet, evaluated
// at once) or behind the newest expected candle (evaluated unless a recent
// miss told us to wait).
func (s *Service) dueJobs(now time.Time) []job {
	s.mu.Lock()
	defer s.mu.Unlock()
	bySymbol := map[string]*job{}
	var order []*job
	for _, r := range s.rules {
		for _, symbol := range uniqueSymbols(r.Symbols) {
			if !s.needsEvaluation(r, symbol, now) {
				continue
			}
			j := bySymbol[symbol]
			if j == nil {
				j = &job{symbol: symbol}
				bySymbol[symbol] = j
				order = append(order, j)
			}
			j.rules = append(j.rules, r)
		}
	}
	jobs := make([]job, len(order))
	for i, j := range order {
		jobs[i] = *j
	}
	return jobs
}

// needsEvaluation must be called with s.mu held.
func (s *Service) needsEvaluation(r *rules.Rule, symbol string, now time.Time) bool {
	st, seen := s.states[r.ID][symbol]
	if !seen {
		return true
	}
	if now.Before(s.retryAt[symbol]) {
		return false
	}
	return st.AsOf.Format(dateLayout) < s.metaFor(symbol).expectedClosed(now)
}

func (s *Service) metaFor(symbol string) symbolMeta {
	if m, ok := s.meta[symbol]; ok {
		return m
	}
	return guessMeta(symbol)
}

// refresh fetches one symbol once for all its due rules and evaluates them.
func (s *Service) refresh(ctx context.Context, j job, now time.Time) {
	conds := make([]*condition.Condition, len(j.rules))
	for i, r := range j.rules {
		conds[i] = r.Cond
	}
	d, err := s.loadSymbol(ctx, j.symbol, conds, liveBars)
	if err != nil {
		s.cfg.Logger.Warn("daily refresh failed", "symbol", j.symbol, "err", err)
		s.setRetry(j.symbol, now.Add(s.failureRetry(err)))
		return
	}
	s.noteCalendar(j.symbol, d, now)
	for _, r := range j.rules {
		s.evaluate(r, j.symbol, d)
	}
}

func (s *Service) failureRetry(err error) time.Duration {
	if _, bad := err.(*InputError); bad {
		return missRetry // the symbol or indicator will not fix itself soon
	}
	return s.cfg.Poll
}

func (s *Service) setRetry(symbol string, at time.Time) {
	s.mu.Lock()
	s.retryAt[symbol] = at
	s.mu.Unlock()
}

// noteCalendar remembers the symbol's calendar and, if the newest expected
// candle is still missing, waits an hour before the next attempt.
func (s *Service) noteCalendar(symbol string, d *symbolData, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.meta[symbol] = d.meta
	delete(s.retryAt, symbol)
	if len(d.bars) == 0 || barDate(d.bars[len(d.bars)-1]) < d.meta.expectedClosed(now) {
		s.retryAt[symbol] = now.Add(missRetry)
	}
}

// evaluate steps one rule through the candles it has not seen. A rule with no
// state yet looks at the last two: the first only seeds the previous values
// (crosses_* needs them) and the second may fire, so a rule that is already
// true when created fires once, like a stream rule would.
func (s *Service) evaluate(r *rules.Rule, symbol string, d *symbolData) {
	s.mu.Lock()
	st, seen := s.states[r.ID][symbol]
	s.mu.Unlock()
	st.Prev = slices.Clone(st.Prev) // Step updates Prev in place; keep the stored copy intact

	bars := d.bars
	if seen {
		asOf := st.AsOf.Format(dateLayout)
		i := 0
		for i < len(bars) && barDate(bars[i]) <= asOf {
			i++
		}
		bars = bars[i:]
	} else if len(bars) > 2 {
		bars = bars[len(bars)-2:]
	}
	if len(bars) == 0 {
		return
	}

	for i, bar := range bars {
		env := dayEnv{d: d, bar: bar}
		fire, _ := r.Cond.Step(env, &st)
		if !seen && i == 0 && len(bars) > 1 {
			st.Fired = false // the seed candle is context, not an event
			continue
		}
		st.AsOf = barTime(bar)
		if fire {
			s.emit(r, symbol, bar, r.Cond.Values(env), st)
		}
	}
	st.AsOf = barTime(bars[len(bars)-1])
	s.cfg.Alerts.Enqueue(alerts.Change{RuleState: &alerts.RuleState{RuleID: r.ID, Symbol: symbol, State: st}})

	s.mu.Lock()
	if s.rules[r.ID] == r { // not removed while we were fetching
		if s.states[r.ID] == nil {
			s.states[r.ID] = map[string]condition.State{}
		}
		s.states[r.ID][symbol] = st
	}
	s.mu.Unlock()
}

// emit queues one alert together with the state that records it, so a crash
// can never keep one without the other.
func (s *Service) emit(r *rules.Rule, symbol string, bar twelvedata.Bar, values map[string]float64, st condition.State) {
	s.cfg.Alerts.Enqueue(alerts.Change{
		Alert: &alerts.Alert{
			UserID:      r.UserID,
			RuleID:      r.ID,
			Symbol:      symbol,
			TriggeredAt: barTime(bar),
			DetectedAt:  s.cfg.Now().UTC(),
			Values:      values,
		},
		RuleState: &alerts.RuleState{RuleID: r.ID, Symbol: symbol, State: st},
	})
}

// barTime is the candle's date at 00:00 UTC.
func barTime(b twelvedata.Bar) time.Time {
	t, err := time.Parse(dateLayout, barDate(b))
	if err != nil {
		return b.Time.UTC()
	}
	return t
}
