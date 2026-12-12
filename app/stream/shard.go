package stream

import (
	"encoding/json"
	"slices"
	"sort"
	"time"

	"alertengine/app/alerts"
	"alertengine/app/condition"
	"alertengine/app/rules"
	"alertengine/app/twelvedata"
)

type msgKind uint8

const (
	msgTick msgKind = iota
	msgBatch
	msgAddRule
	msgRemoveRule
	msgWarm
	msgSnapshot
	msgCall
	msgRestore
)

// msg is everything a shard receives. Ticks, the hot path, travel by value;
// the rare messages carry their payload in arg.
type msg struct {
	kind msgKind
	tick Tick
	arg  any
}

type batchMsg struct {
	ticks   []Tick
	done    chan struct{}
	changes []alerts.Change // what the batch wrote, committed together by Eval
}

type addRuleMsg struct {
	rule     *rules.Rule
	symbol   string
	snapshot json.RawMessage  // symbol snapshot to restore; set only for the symbol's first rule
	state    *condition.State // persisted rule state, if any
}

type restoreMsg struct {
	symbol   string
	snapshot json.RawMessage
}

type removeRuleMsg struct{ ruleID string }

type warmResult struct {
	symbol   string
	interval string
	ser      *series // identity check: the series may be gone by now
	n        int
	bars     []twelvedata.Bar
	err      error
}

// ruleEntry is one rule on one symbol with its evaluation state.
type ruleEntry struct {
	rule  *rules.Rule
	state condition.State
	dirty bool // state moved since it was last enqueued
}

// symbolState is everything one shard knows about one symbol. Only the
// owning shard goroutine touches it. It is also the condition.Env.
type symbolState struct {
	name       string
	live       bool
	lastTime   time.Time // moment of the latest tick
	lastMinute time.Time // candle time of the latest non-correction tick
	price      float64
	hasPrice   bool

	series   []*series
	restored map[string]seriesSnapshot // persisted series not yet attached
	entries  []*ruleEntry

	dirty     bool      // eval symbols: snapshot needed
	lastSaved time.Time // live symbols: when candles were last saved
	touched   bool      // scratch flag while a batch runs
}

func (s *symbolState) Price() (float64, bool) { return s.price, s.hasPrice }

func (s *symbolState) Indicator(ref *condition.IndicatorRef) (float64, bool) {
	ser := s.find(ref.Interval)
	if ser == nil {
		return 0, false
	}
	in := ser.insts[ref.Instance]
	if in == nil || in.ind == nil {
		return 0, false
	}
	return in.ind.Value(ref.Output)
}

func (s *symbolState) Field(string) (float64, bool) { return 0, false }

func (s *symbolState) find(interval string) *series {
	for _, ser := range s.series {
		if ser.interval == interval {
			return ser
		}
	}
	return nil
}

// symbolSnapshot is the persisted form of a symbol.
type symbolSnapshot struct {
	LastTime  time.Time                 `json:"last_time"`
	LastPrice float64                   `json:"last_price"`
	HasPrice  bool                      `json:"has_price"`
	Series    map[string]seriesSnapshot `json:"series"`
}

// shard owns a set of symbols. Nothing else touches their state, so the
// tick path needs no locks.
type shard struct {
	svc     *Service
	in      chan msg
	symbols map[string]*symbolState
	pending *[]alerts.Change // set while an eval batch runs; see enqueue
}

func newShard(svc *Service, queue int) *shard {
	return &shard{svc: svc, in: make(chan msg, queue), symbols: map[string]*symbolState{}}
}

func (sh *shard) run() {
	for {
		select {
		case <-sh.svc.stopped:
			return
		case m := <-sh.in:
			sh.handle(m)
		}
	}
}

func (sh *shard) handle(m msg) {
	switch m.kind {
	case msgTick:
		if sym := sh.symbols[m.tick.Symbol]; sym != nil {
			sh.onTick(sym, m.tick)
		}
	case msgBatch:
		sh.onBatch(m.arg.(*batchMsg))
	case msgAddRule:
		sh.addRule(m.arg.(*addRuleMsg))
	case msgRemoveRule:
		sh.removeRule(m.arg.(*removeRuleMsg).ruleID)
	case msgWarm:
		sh.onWarm(m.arg.(*warmResult))
	case msgRestore:
		r := m.arg.(*restoreMsg)
		sh.symbols[r.symbol] = sh.newSymbol(r.symbol, r.snapshot)
	case msgCall:
		m.arg.(func(*shard))(sh)
	case msgSnapshot:
		for _, sym := range sh.symbols {
			sh.flush(sym)
		}
	}
}

// onBatch applies eval ticks in order and collects what they changed
// (alerts, rule states, snapshots of the symbols they touched) in b.changes,
// which Eval commits in one transaction.
func (sh *shard) onBatch(b *batchMsg) {
	sh.pending = &b.changes
	defer func() { sh.pending = nil }()
	var touched []*symbolState
	for _, t := range b.ticks {
		sym := sh.symbols[t.Symbol]
		if sym == nil {
			sym = sh.newSymbol(t.Symbol, nil) // eval symbols exist without rules
			sh.symbols[t.Symbol] = sym
		}
		sh.onTick(sym, t)
		if !sym.touched {
			sym.touched = true
			touched = append(touched, sym)
		}
	}
	for _, sym := range touched {
		sym.touched = false
		sh.flush(sym)
	}
	close(b.done)
}

// onTick is the hot path: candles first, then every rule on the symbol.
// A tick for an older minute than the latest one is a correction: it fixes
// the close of a closed candle (and the indicators built on it) but is not
// the current price.
func (sh *shard) onTick(sym *symbolState, t Tick) {
	if !sym.lastTime.IsZero() && t.Time.Before(sym.lastTime) {
		return // duplicate or out-of-order live tick
	}
	minute := t.Minute
	if minute.IsZero() {
		minute = t.Time
	}
	correction := !sym.lastMinute.IsZero() && minute.Before(sym.lastMinute)
	sym.lastTime, sym.dirty = t.Time, true
	if !correction {
		sym.lastMinute, sym.price, sym.hasPrice = minute, t.Price, true
	}
	for _, ser := range sym.series {
		if ser.update(minute, t.Price) {
			ser.rebuildInstances(sh.svc.cfg.Logger)
		}
	}
	for _, e := range sym.entries {
		sh.step(sym, e, t)
	}
}

func (sh *shard) step(sym *symbolState, e *ruleEntry, t Tick) {
	if sh.awaitingWarmup(sym, e.rule) {
		return // state stays as it was until the indicators have history
	}
	fire, changed := e.rule.Cond.Step(sym, &e.state)
	e.state.AsOf = t.Time
	if !changed {
		e.dirty = true // previous values moved; saved with the next snapshot
		return
	}
	e.dirty = false
	ch := alerts.Change{RuleState: ruleState(e, sym.name)}
	if fire {
		ch.Alert = &alerts.Alert{
			UserID:      e.rule.UserID,
			RuleID:      e.rule.ID,
			Symbol:      sym.name,
			TriggeredAt: t.Time,
			DetectedAt:  sh.svc.cfg.Now(),
			Values:      e.rule.Cond.Values(sym),
		}
	}
	sh.enqueue(ch)
}

// awaitingWarmup reports whether a live symbol still waits for its first
// /time_series warm-up on an interval the rule reads. Such a rule is not
// evaluated yet: its indicators would read as missing, which counts as
// false, so Step would reset Fired and drop the previous values crosses_*
// needs. After a restart that meant a second alert for a condition that had
// already fired, or a missed crossing, as soon as the warm-up landed.
func (sh *shard) awaitingWarmup(sym *symbolState, r *rules.Rule) bool {
	if !sym.live || sh.svc.cfg.Warmup == nil {
		return false
	}
	for _, interval := range r.Cond.Intervals() {
		if ser := sym.find(interval); ser != nil && ser.warmWant > 0 && ser.warmHave == 0 {
			return true
		}
	}
	return false
}

// ruleState builds the change payload. Prev is shared: the alerts store copies
// what it keeps when the change is enqueued.
func ruleState(e *ruleEntry, symbol string) *alerts.RuleState {
	return &alerts.RuleState{
		RuleID: e.rule.ID,
		Symbol: symbol,
		State:  condition.State{Fired: e.state.Fired, Prev: e.state.Prev, AsOf: e.state.AsOf},
	}
}

// flush enqueues the symbol snapshot and every rule state that moved.
func (sh *shard) flush(sym *symbolState) {
	if sym.live {
		sh.flushLive(sym)
	} else if sym.dirty {
		sym.dirty = false
		sh.enqueueSymbol(sym.name, sym.snapshot())
	}
	for _, e := range sym.entries {
		if e.dirty {
			e.dirty = false
			sh.enqueue(alerts.Change{RuleState: ruleState(e, sym.name)})
		}
	}
}

func (sh *shard) enqueueSymbol(name string, data json.RawMessage) {
	sh.enqueue(alerts.Change{Symbol: &alerts.SymbolState{Symbol: name, Data: data}})
}

// enqueue hands a change to the writer, or to the running eval batch, whose
// changes commit together. A buffered rule state gets its own copy of Prev:
// the rule keeps stepping (and rewriting Prev) before the batch is encoded.
func (sh *shard) enqueue(c alerts.Change) {
	if sh.pending != nil {
		if rs := c.RuleState; rs != nil {
			cp := *rs
			cp.State.Prev = slices.Clone(rs.State.Prev)
			c.RuleState = &cp
		}
		*sh.pending = append(*sh.pending, c)
		return
	}
	sh.svc.cfg.Alerts.Enqueue(c)
}

// flushLive saves a live symbol's candles at most once a minute, and only when
// one closed since the last save. That keeps writes small, while a restart
// still finds indicators ready (warm-up then fills the downtime gap).
func (sh *shard) flushLive(sym *symbolState) {
	now := sh.svc.cfg.Now()
	if !sym.lastSaved.IsZero() && now.Sub(sym.lastSaved) < liveSaveEvery {
		return
	}
	for _, ser := range sym.series {
		if ser.unsaved {
			sym.lastSaved = now
			sh.enqueueSymbol(sym.name, sym.snapshot())
			return
		}
	}
}

// snapshot serialises the symbol. Eval symbols keep every candle, since that
// is their only history. Live symbols keep what warm-up needs: warm-up
// rebuilds the rest from the API.
func (sym *symbolState) snapshot() json.RawMessage {
	snap := symbolSnapshot{
		LastTime: sym.lastTime, LastPrice: sym.price, HasPrice: sym.hasPrice,
		Series: make(map[string]seriesSnapshot, len(sym.series)),
	}
	for _, ser := range sym.series {
		keep := 0
		if sym.live {
			keep = ser.warmWant
		}
		snap.Series[ser.interval] = ser.snapshot(keep)
	}
	data, _ := json.Marshal(snap) // plain numbers and times: cannot fail
	return data
}

func (sh *shard) addRule(a *addRuleMsg) {
	sym := sh.symbols[a.symbol]
	if sym == nil {
		sym = sh.newSymbol(a.symbol, a.snapshot)
		sh.symbols[a.symbol] = sym
	}
	e := &ruleEntry{rule: a.rule}
	if a.state != nil {
		e.state = *a.state
	}
	sym.entries = append(sym.entries, e)
	for _, ref := range a.rule.Cond.Indicators() {
		sh.ensureInstance(sym, ref)
	}
}

func (sh *shard) newSymbol(name string, raw json.RawMessage) *symbolState {
	sym := &symbolState{name: name, live: !isEval(name)}
	if len(raw) > 0 {
		sh.restoreSnapshot(sym, raw)
	}
	if !sym.live {
		// Eval symbols keep every interval's candles, so a rule added later
		// finds real history to replay.
		for _, interval := range evalIntervals {
			sh.ensureSeries(sym, interval)
		}
	}
	return sym
}

func (sh *shard) restoreSnapshot(sym *symbolState, raw json.RawMessage) {
	var snap symbolSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		sh.svc.cfg.Logger.Warn("ignoring unreadable symbol snapshot", "symbol", sym.name, "err", err)
		return
	}
	sym.lastTime, sym.price, sym.hasPrice = snap.LastTime, snap.LastPrice, snap.HasPrice
	sym.restored = snap.Series
}

// ensureSeries returns the symbol's series for an interval, creating it (and
// restoring its persisted candles) when new.
func (sh *shard) ensureSeries(sym *symbolState, interval string) *series {
	if ser := sym.find(interval); ser != nil {
		return ser
	}
	dur, ok := condition.IntervalDuration(interval)
	if !ok {
		return nil
	}
	ser := newSeries(interval, dur)
	if snap, ok := sym.restored[interval]; ok {
		ser.restore(snap)
		delete(sym.restored, interval)
	}
	sym.series = append(sym.series, ser)
	return ser
}

func (sh *shard) ensureInstance(sym *symbolState, ref *condition.IndicatorRef) {
	ser := sh.ensureSeries(sym, ref.Interval)
	if ser == nil || ser.insts[ref.Instance] != nil {
		return
	}
	in := newInstance(ref, sh.svc.cfg.Logger)
	ser.insts[ref.Instance] = in
	ser.recalcWarm()
	in.replay(&ser.ring, sh.svc.cfg.Logger)
	sh.maybeWarm(sym, ser)
}

func (sh *shard) removeRule(ruleID string) {
	for name, sym := range sh.symbols {
		kept := sym.entries[:0]
		for _, e := range sym.entries {
			if e.rule.ID != ruleID {
				kept = append(kept, e)
			}
		}
		if len(kept) == len(sym.entries) {
			continue
		}
		clear(sym.entries[len(kept):])
		sym.entries = kept
		if len(kept) == 0 && sym.live {
			delete(sh.symbols, name)
			sh.enqueueSymbol(name, json.RawMessage("null")) // forget the persisted snapshot
			continue
		}
		sym.prune()
	}
}

// prune drops series and indicators no remaining rule reads.
func (sym *symbolState) prune() {
	needed := map[string]map[string]bool{}
	for _, e := range sym.entries {
		for _, ref := range e.rule.Cond.Indicators() {
			if needed[ref.Interval] == nil {
				needed[ref.Interval] = map[string]bool{}
			}
			needed[ref.Interval][ref.Instance] = true
		}
	}
	kept := sym.series[:0]
	for _, ser := range sym.series {
		want := needed[ser.interval]
		if want == nil && sym.live {
			continue
		}
		for key := range ser.insts {
			if !want[key] {
				delete(ser.insts, key)
			}
		}
		ser.recalcWarm()
		kept = append(kept, ser)
	}
	clear(sym.series[len(kept):])
	sym.series = kept
}

// maybeWarm starts a /time_series fetch when a live series lacks history.
func (sh *shard) maybeWarm(sym *symbolState, ser *series) {
	if !sym.live || sh.svc.cfg.Warmup == nil || ser.fetching || ser.warmWant == 0 || ser.warmHave >= ser.warmWant {
		return
	}
	ser.fetching = true
	sh.svc.queueWarm(warmRequest{sh: sh, symbol: sym.name, ser: ser, n: ser.warmWant}, 0)
}

func (sh *shard) onWarm(w *warmResult) {
	sym := sh.symbols[w.symbol]
	if sym == nil || sym.find(w.interval) != w.ser {
		return // the rules are gone
	}
	ser := w.ser
	if w.err != nil {
		ser.attempt++
		sh.svc.cfg.Logger.Warn("warm-up failed, will retry", "symbol", w.symbol, "interval", w.interval, "attempt", ser.attempt, "err", w.err)
		sh.svc.queueWarm(warmRequest{sh: sh, symbol: w.symbol, ser: ser, n: w.n}, sh.svc.retryWait(ser.attempt))
		return
	}
	ser.fetching, ser.attempt, ser.warmHave = false, 0, w.n
	if sh.mergeWarm(sym, ser, w.bars) && ser.gapTries < maxGapTries {
		ser.gapTries++
		ser.fetching = true
		sh.svc.queueWarm(warmRequest{sh: sh, symbol: w.symbol, ser: ser, n: w.n}, sh.svc.gapWait(sh.svc.cfg.Now(), ser.dur))
		return
	}
	ser.gapTries = 0
	sh.maybeWarm(sym, ser) // an indicator may have been added meanwhile
}

// mergeWarm puts API history in front of the closes seen live. Bars of the
// still-open candle are dropped; own closes newer than the last API bar stay.
// It reports a gap: the API lacks bars between its last one and our own
// candles (or the current candle), so a later fetch should fill them.
func (sh *shard) mergeWarm(sym *symbolState, ser *series, bars []twelvedata.Bar) (gap bool) {
	cutoff := sh.svc.cfg.Now().Truncate(ser.dur)
	if ser.hasOpen && ser.openStart.After(cutoff) {
		cutoff = ser.openStart
	}
	sort.Slice(bars, func(i, j int) bool { return bars[i].Time.Before(bars[j].Time) })
	var merged []closedCandle
	for _, b := range bars {
		start := b.Time.Truncate(ser.dur)
		if !start.Before(cutoff) {
			continue
		}
		c := closedCandle{start: start.Unix(), close: b.Close}
		if n := len(merged); n > 0 && merged[n-1].start >= c.start {
			continue
		}
		merged = append(merged, c)
	}
	if len(merged) == 0 {
		return false
	}
	lastAPI := merged[len(merged)-1].start
	next := cutoff.Unix() // where the next candle starts if we own none
	for i := 0; i < ser.ring.len(); i++ {
		if c := ser.ring.at(i); c.start > lastAPI {
			if len(merged) > 0 && merged[len(merged)-1].start == lastAPI {
				next = c.start
			}
			merged = append(merged, c)
		}
	}
	ser.ring.reset(merged)
	ser.rebuildInstances(sh.svc.cfg.Logger)
	ser.unsaved = true
	return lastAPI+int64(ser.dur/time.Second) < next
}
