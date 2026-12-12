package stream

import (
	"log/slog"
	"time"

	"alertengine/app/condition"
	"alertengine/app/indicators"
)

const (
	// minRingSize is how many closed candles a series keeps at least.
	minRingSize = 1000
	// maxWarmBars caps one /time_series request (and the ring).
	maxWarmBars = 5000
	// warmExtra is added to an indicator's warm-up so the first values are settled.
	warmExtra = 5
)

// evalIntervals are the candle lengths eval symbols always build.
var evalIntervals = []string{"1min", "5min", "15min", "30min", "1h"}

// closedCandle is a finished candle: its start (unix seconds) and its close.
// Only closes matter, every stream indicator is built from them.
type closedCandle struct {
	start int64
	close float64
}

// candleRing keeps the newest closed candles, oldest first, in a fixed budget.
type candleRing struct {
	buf  []closedCandle
	head int // index of the oldest candle once the buffer is full
	max  int
}

func (r *candleRing) len() int { return len(r.buf) }

// at returns the i-th candle counted from the oldest.
func (r *candleRing) at(i int) closedCandle { return r.buf[(r.head+i)%len(r.buf)] }

func (r *candleRing) last() (closedCandle, bool) {
	if len(r.buf) == 0 {
		return closedCandle{}, false
	}
	return r.at(len(r.buf) - 1), true
}

func (r *candleRing) push(c closedCandle) {
	if len(r.buf) < r.max {
		r.buf = append(r.buf, c)
		return
	}
	r.buf[r.head] = c
	r.head = (r.head + 1) % len(r.buf)
}

// ordered returns a copy of the candles, oldest first.
func (r *candleRing) ordered() []closedCandle {
	out := make([]closedCandle, len(r.buf))
	for i := range out {
		out[i] = r.at(i)
	}
	return out
}

// grow raises the capacity; it never shrinks.
func (r *candleRing) grow(max int) {
	if max <= r.max {
		return
	}
	r.buf = r.ordered()
	r.head = 0
	r.max = max
}

// reset replaces the content with candles (oldest first), keeping the newest max.
func (r *candleRing) reset(candles []closedCandle) {
	if len(candles) > r.max {
		candles = candles[len(candles)-r.max:]
	}
	r.buf = append([]closedCandle(nil), candles...)
	r.head = 0
}

// instance is one indicator computation (e.g. rsi on 5min with period 14),
// shared by every rule that reads it.
type instance struct {
	name   string
	params map[string]string
	warm   int
	ind    indicators.Indicator // nil if it could not be built
}

func newInstance(ref *condition.IndicatorRef, log *slog.Logger) *instance {
	in := &instance{name: ref.Name, params: ref.Params}
	in.warm = indicators.WarmupBars(ref.Name, ref.Params)
	in.build(log)
	return in
}

func (in *instance) build(log *slog.Logger) {
	ind, err := indicators.New(in.name, in.params)
	if err != nil {
		log.Error("cannot build indicator", "name", in.name, "err", err)
		in.ind = nil
		return
	}
	in.ind = ind
}

// replay builds the indicator again from the ring.
func (in *instance) replay(r *candleRing, log *slog.Logger) {
	in.build(log)
	if in.ind == nil {
		return
	}
	for i := 0; i < r.len(); i++ {
		in.ind.Update(r.at(i).close)
	}
}

// series is the candle state of one symbol at one interval: the open candle,
// the ring of closed ones and the indicators fed by closes.
type series struct {
	interval string
	dur      time.Duration

	hasOpen   bool
	openStart time.Time
	openClose float64

	ring  candleRing
	insts map[string]*instance // by IndicatorRef.Instance

	// Warm-up bookkeeping (live symbols only).
	warmWant int  // bars the indicators need
	warmHave int  // bars asked in the last successful fetch
	fetching bool // a fetch (or its retry sleep) is in flight
	attempt  int  // failed fetches in a row
	gapTries int  // re-fetches made to fill missing newest bars
	unsaved  bool // a candle closed (or history merged) since the last save
}

func newSeries(interval string, dur time.Duration) *series {
	return &series{interval: interval, dur: dur, insts: map[string]*instance{}, ring: candleRing{max: minRingSize}}
}

// update feeds one tick. A candle closes when the first tick of a later
// interval arrives; empty intervals in between get no candle.
func (s *series) update(t time.Time, price float64) {
	start := t.Truncate(s.dur)
	switch {
	case !s.hasOpen:
		s.hasOpen, s.openStart = true, start
	case start.After(s.openStart):
		s.closeOpen()
		s.openStart = start
	case start.Before(s.openStart):
		return
	}
	s.openClose = price
}

func (s *series) closeOpen() {
	c := closedCandle{start: s.openStart.Unix(), close: s.openClose}
	if last, ok := s.ring.last(); ok && last.start >= c.start {
		return // a warm-up merge already holds this candle
	}
	s.ring.push(c)
	s.unsaved = true
	for _, in := range s.insts {
		if in.ind != nil {
			in.ind.Update(c.close)
		}
	}
}

// recalcWarm recomputes how many bars the indicators need and sizes the ring.
func (s *series) recalcWarm() {
	need := 0
	for _, in := range s.insts {
		need = max(need, in.warm)
	}
	if need > 0 {
		need = min(need+warmExtra, maxWarmBars)
	}
	s.warmWant = need
	s.ring.grow(max(minRingSize, need))
}

func (s *series) rebuildInstances(log *slog.Logger) {
	for _, in := range s.insts {
		in.replay(&s.ring, log)
	}
}

// seriesSnapshot is the persisted form of a series.
type seriesSnapshot struct {
	HasOpen   bool      `json:"has_open"`
	OpenStart time.Time `json:"open_start"`
	OpenClose float64   `json:"open_close"`
	Starts    []int64   `json:"starts"`
	Closes    []float64 `json:"closes"`
}

// snapshot copies the open candle and the newest keep closed ones (all when keep <= 0).
func (s *series) snapshot(keep int) seriesSnapshot {
	s.unsaved = false
	n := s.ring.len()
	skip := 0
	if keep > 0 && n > keep {
		skip = n - keep
	}
	snap := seriesSnapshot{
		HasOpen: s.hasOpen, OpenStart: s.openStart, OpenClose: s.openClose,
		Starts: make([]int64, 0, n-skip), Closes: make([]float64, 0, n-skip),
	}
	for i := skip; i < n; i++ {
		c := s.ring.at(i)
		snap.Starts = append(snap.Starts, c.start)
		snap.Closes = append(snap.Closes, c.close)
	}
	return snap
}

func (s *series) restore(snap seriesSnapshot) {
	s.hasOpen, s.openStart, s.openClose = snap.HasOpen, snap.OpenStart, snap.OpenClose
	if len(snap.Starts) != len(snap.Closes) {
		return
	}
	candles := make([]closedCandle, len(snap.Starts))
	for i := range candles {
		candles[i] = closedCandle{start: snap.Starts[i], close: snap.Closes[i]}
	}
	s.ring.reset(candles)
}
