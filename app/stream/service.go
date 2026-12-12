// Package stream runs stream rules: it builds candles and indicators from
// ticks (live or eval), checks the rules of a tick's symbol and records
// alerts through the alerts store.
package stream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"alertengine/app/alerts"
	"alertengine/app/condition"
	"alertengine/app/rules"
	"alertengine/app/twelvedata"
)

const (
	evalPrefix      = "EVAL:"
	shardQueue      = 8192
	defaultSnapshot = 2 * time.Second
	warmRetryBase   = 30 * time.Second
	warmRetryMax    = 5 * time.Minute
	batchWindow     = 250 * time.Millisecond
	maxBatchSymbols = 120
	liveSaveEvery   = time.Minute
	gapSlack        = 5 * time.Second
	defaultMaxLive  = 500
	maxGapTries     = 3
)

// Tick is one price update. It matches twelvedata.Tick field for field.
// Time is the moment of the price (triggered_at). Minute is the time the
// price belongs to for candles; zero means Time, as for eval ticks. A Minute
// older than the symbol's latest corrects a closed candle's close.
type Tick struct {
	Symbol string
	Price  float64
	Time   time.Time
	Minute time.Time
}

// AlertStore is what the service needs from the alerts repository.
type AlertStore interface {
	Enqueue(alerts.Change)
	// EnqueueAll commits the changes in one transaction (all or nothing).
	EnqueueAll([]alerts.Change)
	Barrier(ctx context.Context) error
	LoadRuleStates(ctx context.Context) (map[string]map[string]condition.State, error)
	LoadSymbolStates(ctx context.Context) (map[string]json.RawMessage, error)
}

// Warmer fetches candle history to warm indicators up on live symbols.
type Warmer interface {
	// TimeSeriesBatch fetches up to 120 symbols in one call (one credit). Symbols
	// that failed are in the error map; the last error is for the whole call.
	TimeSeriesBatch(ctx context.Context, symbols []string, interval string, outputsize int) (map[string]twelvedata.Series, map[string]error, error)
}

// Config wires the service.
type Config struct {
	Shards        int // default runtime.NumCPU()
	Alerts        AlertStore
	Warmup        Warmer // nil: no warm-up
	Logger        *slog.Logger
	Now           func() time.Time
	SnapshotEvery time.Duration // default 2s
	// MaxLiveSymbols caps the WebSocket subscription: 0 means the default of
	// 500 (the key's limit), a negative value means no cap.
	MaxLiveSymbols int
}

// ValidationError is a rejected /eval/ticks request: the caller's mistake.
type ValidationError struct{ Msg string }

func (e *ValidationError) Error() string { return e.Msg }

// symbolEntry is the service-side record of a symbol that has stream rules.
type symbolEntry struct{ rules int }

// Service routes ticks to shards. It implements rules.Listener.
type Service struct {
	cfg    Config
	shards []*shard

	ctx         context.Context
	stopped     chan struct{} // closed when the service context ends
	warmRetry   time.Duration
	batchWait   time.Duration // how long the batcher collects warm-up requests
	gapWait     func(now time.Time, interval time.Duration) time.Duration
	warmCh      chan warmRequest
	capWarnedAt time.Time // when the live-symbol cap warning was last logged
	capActive   bool      // symbols are being dropped

	ruleMu   sync.Mutex      // serialises RuleAdded/RuleRemoved, so shards see them in order
	evalMu   sync.Mutex      // serialises Eval calls
	evalTurn <-chan struct{} // closed once the latest Eval handed its changes to the writer (guarded by evalMu)

	mu            sync.Mutex // guards everything below
	symbols       map[string]*symbolEntry
	evalLast      map[string]time.Time // newest accepted tick of every EVAL: symbol, rules or not
	ruleSymbols   map[string][]string
	pendingStates map[string]map[string]condition.State // loaded at Start, handed over lazily
	pendingSnaps  map[string]json.RawMessage
	onChange      func()
}

// NewService builds a service; Start brings it to life.
func NewService(cfg Config) *Service {
	if cfg.Shards <= 0 {
		cfg.Shards = runtime.NumCPU()
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.MaxLiveSymbols == 0 {
		cfg.MaxLiveSymbols = defaultMaxLive
	}
	if cfg.SnapshotEvery <= 0 {
		cfg.SnapshotEvery = defaultSnapshot
	}
	firstTurn := make(chan struct{})
	close(firstTurn)
	s := &Service{
		evalTurn:      firstTurn,
		cfg:           cfg,
		stopped:       make(chan struct{}),
		warmRetry:     warmRetryBase,
		batchWait:     batchWindow,
		gapWait:       nextBarWait,
		warmCh:        make(chan warmRequest, 4096),
		symbols:       map[string]*symbolEntry{},
		evalLast:      map[string]time.Time{},
		ruleSymbols:   map[string][]string{},
		pendingStates: map[string]map[string]condition.State{},
		pendingSnaps:  map[string]json.RawMessage{},
	}
	for i := 0; i < cfg.Shards; i++ {
		s.shards = append(s.shards, newShard(s, shardQueue))
	}
	return s
}

// Start loads the persisted states and runs the shards and the snapshot loop
// until ctx is done. Call it before rules are added.
func (s *Service) Start(ctx context.Context) error {
	states, err := s.cfg.Alerts.LoadRuleStates(ctx)
	if err != nil {
		return fmt.Errorf("load rule states: %w", err)
	}
	snaps, err := s.cfg.Alerts.LoadSymbolStates(ctx)
	if err != nil {
		return fmt.Errorf("load symbol states: %w", err)
	}
	s.ctx = ctx
	go func() {
		<-ctx.Done()
		close(s.stopped)
	}()
	for _, sh := range s.shards {
		go sh.run()
	}
	s.restore(states, snaps)
	go s.snapshotLoop()
	if s.cfg.Warmup != nil {
		go s.runWarmBatcher()
	}
	return nil
}

// restore hands persisted state back: eval symbols go to their shards at
// once (they live without rules), live symbols wait for their first rule.
func (s *Service) restore(states map[string]map[string]condition.State, snaps map[string]json.RawMessage) {
	s.mu.Lock()
	s.pendingStates = states
	for symbol, raw := range snaps {
		if len(raw) == 0 || string(raw) == "null" {
			continue
		}
		if isEval(symbol) {
			s.evalLast[symbol] = snapshotLastTime(raw)
		} else {
			s.pendingSnaps[symbol] = raw
		}
	}
	s.mu.Unlock()
	for symbol := range snaps {
		if raw := snaps[symbol]; isEval(symbol) && string(raw) != "null" && len(raw) > 0 {
			s.send(s.shardFor(symbol), msg{kind: msgRestore, arg: &restoreMsg{symbol: symbol, snapshot: raw}})
		}
	}
}

// snapshotLoop asks every shard to persist what moved, so a crash loses at
// most one interval of candle and previous-value state.
func (s *Service) snapshotLoop() {
	tick := time.NewTicker(s.cfg.SnapshotEvery)
	defer tick.Stop()
	for {
		select {
		case <-s.stopped:
			return
		case <-tick.C:
			for _, sh := range s.shards {
				s.send(sh, msg{kind: msgSnapshot})
			}
		}
	}
}

// send queues a message for a shard, blocking when it is full (backpressure).
// It reports false when the service has stopped.
func (s *Service) send(sh *shard, m msg) bool {
	select {
	case sh.in <- m:
		return true
	case <-s.stopped:
		return false
	}
}

func (s *Service) shardFor(symbol string) *shard {
	h := uint32(2166136261) // FNV-1a
	for i := 0; i < len(symbol); i++ {
		h ^= uint32(symbol[i])
		h *= 16777619
	}
	return s.shards[h%uint32(len(s.shards))]
}

// overCap reports whether rule counts can change which symbols make the cap.
func (s *Service) overCap() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cfg.MaxLiveSymbols > 0 && len(s.symbols) > s.cfg.MaxLiveSymbols
}

func isEval(symbol string) bool { return strings.HasPrefix(symbol, evalPrefix) }

// RuleAdded starts watching a stream rule on each of its symbols. Nothing is
// evaluated now: the first check happens on the next tick.
func (s *Service) RuleAdded(r *rules.Rule) {
	if r.Kind != condition.KindStream || r.Cond == nil {
		return
	}
	s.ruleMu.Lock()
	defer s.ruleMu.Unlock()
	if _, dup := s.ruleSymbols[r.ID]; dup {
		return
	}
	symbols := uniqueSymbols(r.Symbols)
	changed := false
	for _, symbol := range symbols {
		add, live := s.register(r.ID, symbol)
		s.send(s.shardFor(symbol), msg{kind: msgAddRule, arg: add(r)})
		changed = changed || live || s.overCap()
	}
	s.mu.Lock()
	s.ruleSymbols[r.ID] = symbols
	s.mu.Unlock()
	if changed {
		s.notifySymbolsChanged()
	}
}

// register counts the rule on the symbol and returns a builder of the shard
// message plus whether the symbol is a new live symbol.
func (s *Service) register(ruleID, symbol string) (func(*rules.Rule) *addRuleMsg, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.symbols[symbol]
	var snapshot json.RawMessage
	first := e == nil
	if first {
		e = &symbolEntry{}
		s.symbols[symbol] = e
		snapshot = s.pendingSnaps[symbol]
		delete(s.pendingSnaps, symbol)
	}
	e.rules++
	var state *condition.State
	if st, ok := s.pendingStates[ruleID][symbol]; ok {
		state = &st
		delete(s.pendingStates[ruleID], symbol)
	}
	return func(r *rules.Rule) *addRuleMsg {
		return &addRuleMsg{rule: r, symbol: symbol, snapshot: snapshot, state: state}
	}, first && !isEval(symbol)
}

func snapshotLastTime(raw json.RawMessage) time.Time {
	if len(raw) == 0 {
		return time.Time{}
	}
	var head struct {
		LastTime time.Time `json:"last_time"`
	}
	_ = json.Unmarshal(raw, &head) // unreadable: treated as no history
	return head.LastTime
}

func uniqueSymbols(in []string) []string {
	out := make([]string, 0, len(in))
	for _, sym := range in {
		if sym != "" && !slices.Contains(out, sym) {
			out = append(out, sym)
		}
	}
	return out
}

// RuleRemoved drops the rule; a symbol without rules loses its state.
func (s *Service) RuleRemoved(r *rules.Rule) {
	s.ruleMu.Lock()
	defer s.ruleMu.Unlock()
	s.mu.Lock()
	symbols, ok := s.ruleSymbols[r.ID]
	delete(s.ruleSymbols, r.ID)
	delete(s.pendingStates, r.ID)
	changed := false
	for _, symbol := range symbols {
		e := s.symbols[symbol]
		if e == nil {
			continue
		}
		if e.rules--; e.rules <= 0 {
			delete(s.symbols, symbol)
			delete(s.pendingSnaps, symbol)
			changed = changed || !isEval(symbol)
		}
	}
	changed = changed || len(s.symbols) > s.cfg.MaxLiveSymbols && s.cfg.MaxLiveSymbols > 0
	s.mu.Unlock()
	if !ok {
		return
	}
	for _, symbol := range symbols {
		s.send(s.shardFor(symbol), msg{kind: msgRemoveRule, arg: &removeRuleMsg{ruleID: r.ID}})
	}
	if changed {
		s.notifySymbolsChanged()
	}
}

// Push handles one live tick. It blocks when the shard is saturated rather
// than dropping the tick.
func (s *Service) Push(t Tick) {
	if math.IsNaN(t.Price) || math.IsInf(t.Price, 0) || t.Symbol == "" {
		return
	}
	if t.Time.IsZero() {
		t.Time = s.cfg.Now()
	}
	s.send(s.shardFor(t.Symbol), msg{kind: msgTick, tick: t})
}

// LiveSymbols lists the symbols the WebSocket must deliver: the ones with
// the most rules first, capped to Config.MaxLiveSymbols, then sorted by name.
// Symbols over the cap are polled over REST instead (OverflowSymbols).
func (s *Service) LiveSymbols() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.rankedLocked()
	if limit := s.cfg.MaxLiveSymbols; limit > 0 && len(out) > limit {
		s.warnCapped(len(out)-limit, limit)
		out = out[:limit]
	} else if s.capActive {
		s.capActive = false
		s.cfg.Logger.Info("all live symbols fit the WebSocket limit again")
	}
	slices.Sort(out)
	return out
}

// OverflowSymbols lists the live symbols that do not fit the WebSocket cap,
// sorted by name. RunPoller fetches their prices over REST.
func (s *Service) OverflowSymbols() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.rankedLocked()
	limit := s.cfg.MaxLiveSymbols
	if limit <= 0 || len(out) <= limit {
		return nil
	}
	out = out[limit:]
	slices.Sort(out)
	return out
}

// rankedLocked returns the live (non-eval) symbols with the most rules
// first, ties by name. Call with s.mu held.
func (s *Service) rankedLocked() []string {
	out := make([]string, 0, len(s.symbols))
	for symbol := range s.symbols {
		if !isEval(symbol) {
			out = append(out, symbol)
		}
	}
	slices.SortFunc(out, func(a, b string) int {
		if ra, rb := s.symbols[a].rules, s.symbols[b].rules; ra != rb {
			return rb - ra
		}
		return strings.Compare(a, b)
	})
	return out
}

// warnCapped logs the dropped-symbols warning at most once a minute, so bulk
// rule creation does not flood the log. Call with s.mu held.
func (s *Service) warnCapped(dropped, limit int) {
	s.capActive = true
	now := s.cfg.Now()
	if !s.capWarnedAt.IsZero() && now.Sub(s.capWarnedAt) < time.Minute {
		return
	}
	s.capWarnedAt = now
	s.cfg.Logger.Warn("more live symbols than the WebSocket allows; the least used are polled over REST instead", "limit", limit, "dropped", dropped)
}

// OnSymbolsChanged registers the function called (asynchronously) whenever
// LiveSymbols changes.
func (s *Service) OnSymbolsChanged(fn func()) {
	s.mu.Lock()
	s.onChange = fn
	s.mu.Unlock()
}

func (s *Service) notifySymbolsChanged() {
	s.mu.Lock()
	fn := s.onChange
	s.mu.Unlock()
	if fn != nil {
		go fn()
	}
}

// Eval applies eval ticks exactly like live ones and returns after their
// alerts and states are committed. It is all or nothing: a request with any
// invalid tick changes nothing, and the alerts, rule states and symbol
// snapshots it produces commit in one transaction, so a kill -9 never keeps
// half a request (a retry would then repeat its alerts).
//
// The mutex covers validation and dispatch only. Dispatch order is the
// validation order, and every shard handles its messages in order, so each
// symbol sees its ticks in timestamp order even when requests overlap.
// Requests also hand their changes to the writer in that order (each waits
// for the previous one's turn), so a later snapshot is never overwritten by
// an earlier one. Waiting and the commit barrier happen outside the mutex.
func (s *Service) Eval(ctx context.Context, ticks []Tick) error {
	batches, prev, turn, err := s.acceptAndDispatch(ticks)
	if err != nil {
		return err
	}
	defer close(turn)
	if !s.waitBatches(batches) {
		return errors.New("engine is shutting down")
	}
	var changes []alerts.Change
	for _, b := range batches {
		changes = append(changes, b.changes...)
	}
	select {
	case <-prev:
	case <-s.stopped:
		return errors.New("engine is shutting down")
	}
	s.cfg.Alerts.EnqueueAll(changes)
	return s.cfg.Alerts.Barrier(ctx)
}

// acceptAndDispatch validates and dispatches a request. turn is closed once
// the request has handed its changes to the writer; prev is the previous
// request's turn.
func (s *Service) acceptAndDispatch(ticks []Tick) (batches []*batchMsg, prev <-chan struct{}, turn chan struct{}, err error) {
	s.evalMu.Lock()
	defer s.evalMu.Unlock()
	if err := s.acceptTicks(ticks); err != nil {
		return nil, nil, nil, err
	}
	perShard := map[*shard][]Tick{}
	for _, t := range ticks {
		sh := s.shardFor(t.Symbol)
		perShard[sh] = append(perShard[sh], t)
	}
	batches, ok := s.dispatch(perShard)
	if !ok {
		return nil, nil, nil, errors.New("engine is shutting down")
	}
	turn = make(chan struct{})
	prev, s.evalTurn = s.evalTurn, turn
	return batches, prev, turn, nil
}

// dispatch hands each shard its ticks. Each batch's done channel closes when
// the shard has processed its part and collected its changes.
func (s *Service) dispatch(perShard map[*shard][]Tick) ([]*batchMsg, bool) {
	var batches []*batchMsg
	for sh, ticks := range perShard {
		b := &batchMsg{ticks: ticks, done: make(chan struct{})}
		if !s.send(sh, msg{kind: msgBatch, arg: b}) {
			return nil, false
		}
		batches = append(batches, b)
	}
	return batches, true
}

func (s *Service) waitBatches(batches []*batchMsg) bool {
	dones := make([]chan struct{}, len(batches))
	for i, b := range batches {
		dones[i] = b.done
	}
	return s.wait(dones)
}

func (s *Service) wait(dones []chan struct{}) bool {
	for _, done := range dones {
		select {
		case <-done:
		case <-s.stopped:
			return false
		}
	}
	return true
}

// inspect runs fn on the symbol's state inside its shard goroutine and waits
// (tests read state this way, without racing the shard).
func (s *Service) inspect(symbol string, fn func(*symbolState)) {
	done := make(chan struct{})
	call := func(sh *shard) {
		fn(sh.symbols[symbol])
		close(done)
	}
	if s.send(s.shardFor(symbol), msg{kind: msgCall, arg: call}) {
		<-done
	}
}

// sync waits until every tick queued so far has been processed (tests).
func (s *Service) sync() {
	perShard := map[*shard][]Tick{}
	for _, sh := range s.shards {
		perShard[sh] = nil
	}
	if batches, ok := s.dispatch(perShard); ok {
		s.waitBatches(batches)
	}
}

// acceptTicks validates the whole request, then records the newest time per
// symbol. Nothing is recorded when any tick is invalid.
func (s *Service) acceptTicks(ticks []Tick) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	newest := map[string]time.Time{}
	for i, t := range ticks {
		if !isEval(t.Symbol) {
			return invalidf("ticks[%d]: symbol %q is not an EVAL: symbol; /eval/ticks only accepts symbols starting with %q", i, t.Symbol, evalPrefix)
		}
		if math.IsNaN(t.Price) || math.IsInf(t.Price, 0) {
			return invalidf("ticks[%d]: price must be a finite number", i)
		}
		prev, seen := newest[t.Symbol]
		if !seen {
			prev = s.evalLast[t.Symbol]
		}
		if t.Time.Before(prev) {
			return invalidf("ticks[%d]: %s timestamp %s is before the previous tick %s", i, t.Symbol, fmtTime(t.Time), fmtTime(prev))
		}
		newest[t.Symbol] = t.Time
	}
	for symbol, last := range newest {
		s.evalLast[symbol] = last
	}
	return nil
}

func invalidf(format string, args ...any) error {
	return &ValidationError{Msg: fmt.Sprintf(format, args...)}
}

func fmtTime(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z07:00") }
