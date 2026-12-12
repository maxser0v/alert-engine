// Package condition parses rule conditions, validates them and evaluates them
// against market data. It has no I/O: the stream engine, the daily engine and
// the backtest all evaluate rules through the same Step function.
package condition

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Kind says which engine runs a rule.
type Kind string

const (
	// KindStream rules run on every tick of the live stream (and on eval ticks).
	KindStream Kind = "stream"
	// KindDaily rules run once per closed daily candle; they use 1day
	// indicators or fundamentals fields.
	KindDaily Kind = "daily"
	// KindNews rules run once per news item of a symbol; they read news
	// operands and constants only.
	KindNews Kind = "news"
)

const (
	maxDepth       = 32
	maxComparisons = 256
)

// Env gives an operand the data for one symbol at one evaluation point:
// a live tick, an eval tick or one daily candle in a backtest.
type Env interface {
	// Price is the latest tick price (stream) or the daily close (daily rules).
	Price() (float64, bool)
	// Indicator is the indicator value on the latest closed candle.
	Indicator(ref *IndicatorRef) (float64, bool)
	// Field is a fundamentals value, e.g. "earnings.earnings.0.surprise_prc".
	Field(path string) (float64, bool)
}

// Sample is the pair of operand values one comparison saw at one evaluation.
type Sample struct {
	L  float64 `json:"l"`
	R  float64 `json:"r"`
	OK bool    `json:"ok"`
}

// State is everything a rule remembers between evaluations for one symbol.
// It is persisted so a restart neither repeats nor invents alerts.
type State struct {
	// Fired is true while the condition is true. A rule alerts only on the
	// step that turns Fired from false to true.
	Fired bool `json:"fired"`
	// Prev holds the previous values of every comparison, for crosses_*.
	Prev []Sample `json:"prev"`
	// AsOf is the time of the tick or candle last evaluated. Step does not
	// set it; engines do, so after a restart they know what was already seen.
	AsOf time.Time `json:"as_of"`
	// Seen holds the IDs of the latest news items already evaluated, oldest
	// first (news rules only). Items can share a timestamp or show up late,
	// so a time alone cannot tell old items from new ones.
	Seen []string `json:"seen,omitempty"`

	results []bool
}

// Condition is a parsed and validated rule condition.
type Condition struct {
	root        *node
	comparisons []*comparison
	operands    []Operand
	kind        Kind
	indicators  []*IndicatorRef
	fields      []string
	intervals   []string
}

type node struct {
	all []*node
	any []*node
	cmp int // index into comparisons; -1 for all/any nodes
}

type comparison struct {
	left  Operand
	right Operand
	op    Operator
}

// Parse validates a condition and compiles it. Errors name the exact place
// to fix, e.g. `condition.all[1].op: unknown operator "between"; ...`.
func Parse(raw json.RawMessage) (*Condition, error) {
	p := &parser{seen: map[string]bool{}}
	root, err := p.node("condition", raw, 0)
	if err != nil {
		return nil, err
	}
	c := &Condition{
		root:        root,
		comparisons: p.comparisons,
		operands:    p.operands,
		indicators:  p.indicators,
		fields:      p.fields,
	}
	if err := c.classify(); err != nil {
		return nil, err
	}
	return c, nil
}

// Kind says whether the rule runs on the stream or on daily candles.
func (c *Condition) Kind() Kind { return c.kind }

// Indicators lists the distinct indicators the condition reads.
func (c *Condition) Indicators() []*IndicatorRef { return c.indicators }

// Fields lists the distinct fundamentals paths the condition reads.
func (c *Condition) Fields() []string { return c.fields }

// Intervals lists the distinct indicator intervals the condition reads.
func (c *Condition) Intervals() []string { return c.intervals }

// Backtestable reports whether the rule can be replayed on daily candles:
// it must not read intraday indicators or news.
func (c *Condition) Backtestable() bool {
	if c.kind == KindNews {
		return false
	}
	for _, ref := range c.indicators {
		if ref.Interval != DailyInterval {
			return false
		}
	}
	return true
}

// Step evaluates the condition once and updates st. fire is true only when
// the condition turns true (it was false or never evaluated before); changed
// is true when st.Fired flipped, so the caller knows to persist the state.
//
// Every comparison is evaluated on every step (no short-circuit), so the
// previous values that crosses_* needs are always current.
func (c *Condition) Step(env Env, st *State) (fire, changed bool) {
	n := len(c.comparisons)
	if len(st.Prev) != n {
		st.Prev = make([]Sample, n)
	}
	if len(st.results) != n {
		st.results = make([]bool, n)
	}
	for i, cmp := range c.comparisons {
		l, okL := cmp.left.Eval(env)
		r, okR := cmp.right.Eval(env)
		cur := Sample{L: l, R: r, OK: okL && okR}
		st.results[i] = cur.OK && cmp.op.Test(st.Prev[i], cur)
		st.Prev[i] = cur
	}
	now := c.root.eval(st.results)
	fire = now && !st.Fired
	changed = now != st.Fired
	st.Fired = now
	return fire, changed
}

// Values returns the current value of every non-constant operand, for the
// alert's "values". Call it only when a rule fires.
func (c *Condition) Values(env Env) map[string]float64 {
	out := make(map[string]float64, len(c.operands))
	for _, op := range c.operands {
		if v, ok := op.Eval(env); ok {
			out[op.Key()] = v
		}
	}
	return out
}

func (n *node) eval(results []bool) bool {
	switch {
	case n.cmp >= 0:
		return results[n.cmp]
	case n.all != nil:
		for _, child := range n.all {
			if !child.eval(results) {
				return false
			}
		}
		return true
	default:
		for _, child := range n.any {
			if child.eval(results) {
				return true
			}
		}
		return false
	}
}

func (c *Condition) classify() error {
	if c.readsNews() {
		for _, op := range c.operands {
			if _, isNews := op.(news); !isNews {
				return fmt.Errorf("condition: a news rule compares news operands with constants only, but it also reads %s; put that in a separate rule", op.Key())
			}
		}
		c.kind = KindNews
		return nil
	}
	intraday := ""
	daily := len(c.fields) > 0
	seen := map[string]bool{}
	for _, ref := range c.indicators {
		if !seen[ref.Interval] {
			seen[ref.Interval] = true
			c.intervals = append(c.intervals, ref.Interval)
		}
		if ref.Interval == DailyInterval {
			daily = true
		} else if intraday == "" {
			intraday = ref.Interval
		}
	}
	sort.Strings(c.intervals)
	if daily && intraday != "" {
		return fmt.Errorf("condition: mixes intraday indicators (%s) with daily data (1day indicators or fields); split it into two rules", intraday)
	}
	c.kind = KindStream
	if daily {
		c.kind = KindDaily
	}
	return nil
}

func (c *Condition) readsNews() bool {
	for _, op := range c.operands {
		if _, isNews := op.(news); isNews {
			return true
		}
	}
	return false
}

type parser struct {
	comparisons []*comparison
	operands    []Operand
	indicators  []*IndicatorRef
	fields      []string
	seen        map[string]bool
}

func (p *parser) node(path string, raw json.RawMessage, depth int) (*node, error) {
	if depth > maxDepth {
		return nil, fmt.Errorf("%s: nested deeper than %d levels", path, maxDepth)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, fmt.Errorf(`%s: must be an object: {"all": [...]}, {"any": [...]} or {"left": ..., "op": ..., "right": ...}`, path)
	}
	_, hasAll := obj["all"]
	_, hasAny := obj["any"]
	_, hasLeft := obj["left"]
	_, hasOp := obj["op"]
	_, hasRight := obj["right"]
	isCmp := hasLeft || hasOp || hasRight
	kinds := 0
	for _, b := range []bool{hasAll, hasAny, isCmp} {
		if b {
			kinds++
		}
	}
	if kinds != 1 {
		return nil, fmt.Errorf(`%s: use exactly one of "all", "any", or a comparison with "left", "op" and "right"`, path)
	}
	allowed := map[string]bool{"all": true, "any": true, "left": true, "op": true, "right": true}
	for k := range obj {
		if !allowed[k] {
			return nil, fmt.Errorf(`%s: unknown key %q; a condition has "all", "any", or "left"/"op"/"right"`, path, k)
		}
	}

	if hasAll || hasAny {
		key := "all"
		if hasAny {
			key = "any"
		}
		var items []json.RawMessage
		if err := json.Unmarshal(obj[key], &items); err != nil {
			return nil, fmt.Errorf("%s.%s: must be an array of conditions", path, key)
		}
		if len(items) == 0 {
			return nil, fmt.Errorf("%s.%s: must list at least one condition", path, key)
		}
		children := make([]*node, 0, len(items))
		for i, item := range items {
			child, err := p.node(fmt.Sprintf("%s.%s[%d]", path, key, i), item, depth+1)
			if err != nil {
				return nil, err
			}
			children = append(children, child)
		}
		if hasAll {
			return &node{all: children, cmp: -1}, nil
		}
		return &node{any: children, cmp: -1}, nil
	}

	for _, side := range []struct {
		key string
		has bool
	}{{"left", hasLeft}, {"op", hasOp}, {"right", hasRight}} {
		if !side.has {
			return nil, fmt.Errorf(`%s: missing %q; a comparison needs "left", "op" and "right"`, path, side.key)
		}
	}
	var opName string
	if err := json.Unmarshal(obj["op"], &opName); err != nil {
		return nil, fmt.Errorf("%s.op: must be a string, one of %s", path, strings.Join(OperatorNames(), ", "))
	}
	op, ok := operators[opName]
	if !ok {
		return nil, fmt.Errorf("%s.op: unknown operator %q; use one of %s", path, opName, strings.Join(OperatorNames(), ", "))
	}
	left, err := p.operand(path+".left", obj["left"])
	if err != nil {
		return nil, err
	}
	right, err := p.operand(path+".right", obj["right"])
	if err != nil {
		return nil, err
	}
	if len(p.comparisons) >= maxComparisons {
		return nil, fmt.Errorf("%s: more than %d comparisons in one rule", path, maxComparisons)
	}
	p.comparisons = append(p.comparisons, &comparison{left: left, right: right, op: op})
	return &node{cmp: len(p.comparisons) - 1}, nil
}

func (p *parser) operand(path string, raw json.RawMessage) (Operand, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || len(obj) != 1 {
		return nil, fmt.Errorf("%s: must be an object with exactly one key, one of %s", path, strings.Join(OperandNames(), ", "))
	}
	for name, body := range obj {
		parse, ok := operandParsers[name]
		if !ok {
			return nil, fmt.Errorf("%s: unknown operand %q; use one of %s", path, name, strings.Join(OperandNames(), ", "))
		}
		op, err := parse(path+"."+name, body)
		if err != nil {
			return nil, err
		}
		p.register(op)
		return op, nil
	}
	return nil, fmt.Errorf("%s: empty operand", path)
}

// register records the data an operand needs, once per distinct operand.
func (p *parser) register(op Operand) {
	if _, isConst := op.(constant); isConst {
		return
	}
	if p.seen[op.Key()] {
		return
	}
	p.seen[op.Key()] = true
	p.operands = append(p.operands, op)
	switch o := op.(type) {
	case *indicator:
		p.indicators = append(p.indicators, &o.ref)
	case field:
		p.fields = append(p.fields, o.path)
	}
}
