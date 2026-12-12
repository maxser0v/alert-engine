package condition

import (
	"encoding/json"
	"strings"
	"testing"
)

type fakeEnv struct {
	price      float64
	hasPrice   bool
	indicators map[string]float64
	fields     map[string]float64
}

func (e *fakeEnv) Price() (float64, bool) { return e.price, e.hasPrice }
func (e *fakeEnv) Indicator(ref *IndicatorRef) (float64, bool) {
	v, ok := e.indicators[ref.Key]
	return v, ok
}
func (e *fakeEnv) Field(path string) (float64, bool) {
	v, ok := e.fields[path]
	return v, ok
}

func mustParse(t *testing.T, s string) *Condition {
	t.Helper()
	c, err := Parse(json.RawMessage(s))
	if err != nil {
		t.Fatalf("Parse(%s): %v", s, err)
	}
	return c
}

// run feeds prices one by one and returns the indexes of the steps that fired.
func run(c *Condition, prices []float64) []int {
	var st State
	var fired []int
	for i, p := range prices {
		fire, _ := c.Step(&fakeEnv{price: p, hasPrice: true}, &st)
		if fire {
			fired = append(fired, i)
		}
	}
	return fired
}

func TestStepEdges(t *testing.T) {
	tests := []struct {
		name   string
		cond   string
		prices []float64
		want   []int
	}{
		{"always true fires once", `{"left":{"price":{}},"op":"gt","right":{"value":0}}`, []float64{1, 2, 3}, []int{0}},
		{"always false never fires", `{"left":{"price":{}},"op":"lt","right":{"value":0}}`, []float64{1, 2}, nil},
		{"no previous tick is not a crossing", `{"left":{"price":{}},"op":"crosses_above","right":{"value":0}}`, []float64{1, 2, 3}, nil},
		{"crossing needs strictly above", `{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}`, []float64{9, 10, 11, 9, 12}, []int{2, 4}},
		{"crosses below", `{"left":{"price":{}},"op":"crosses_below","right":{"value":10}}`, []float64{11, 10, 9, 11, 9}, []int{2, 4}},
		{"re-arms only after false", `{"left":{"price":{}},"op":"gt","right":{"value":10}}`, []float64{11, 12, 9, 11}, []int{0, 3}},
		{"any with one true branch", `{"any":[{"left":{"price":{}},"op":"gt","right":{"value":0}},{"left":{"price":{}},"op":"lt","right":{"value":0}}]}`, []float64{1, 2}, []int{0}},
		{"crossing inside all is evaluated even when another branch is false",
			`{"all":[{"left":{"price":{}},"op":"gt","right":{"value":100}},{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}]}`,
			[]float64{9, 11, 9, 200}, []int{3}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(mustParse(t, tt.cond), tt.prices)
			if len(got) != len(tt.want) {
				t.Fatalf("fired at %v, want %v", got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Fatalf("fired at %v, want %v", got, tt.want)
				}
			}
		})
	}
}

func TestMissingValueBreaksCrossing(t *testing.T) {
	c := mustParse(t, `{"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"name":"sma","interval":"1min","time_period":3}}}`)
	key := c.Indicators()[0].Key
	var st State
	steps := []*fakeEnv{
		{price: 9, hasPrice: true}, // indicator not warmed up
		{price: 11, hasPrice: true, indicators: map[string]float64{key: 10}}, // first full sample: not a crossing
		{price: 9, hasPrice: true, indicators: map[string]float64{key: 10}},
		{price: 11, hasPrice: true, indicators: map[string]float64{key: 10}}, // crossing
	}
	var fired []int
	for i, env := range steps {
		if fire, _ := c.Step(env, &st); fire {
			fired = append(fired, i)
		}
	}
	if len(fired) != 1 || fired[0] != 3 {
		t.Fatalf("fired at %v, want [3]", fired)
	}
}

func TestParseErrors(t *testing.T) {
	tests := []struct {
		cond string
		want string
	}{
		{`{"left":{"indicator":{"name":"rsi","interval":"13min","time_period":14}},"op":"lt","right":{"value":30}}`, `unsupported interval "13min"`},
		{`{"left":{"price":{}},"op":"between","right":{"value":1}}`, `unknown operator "between"`},
		{`{"left":{"vibes":{}},"op":"gt","right":{"value":1}}`, `unknown operand "vibes"`},
		{`{"left":{"price":{}},"op":"gt"}`, `missing "right"`},
		{`{"all":[]}`, "at least one condition"},
		{`{"all":[{"left":{"price":{}},"op":"gt","right":{"value":"x"}}]}`, "condition.all[0].right.value: must be a number"},
		{`{"left":{"indicator":{"name":"stoch","interval":"5min"}},"op":"gt","right":{"value":1}}`, "not available on intraday intervals"},
		{`{"all":[{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"gt","right":{"value":1}},{"left":{"field":"statistics.x.y"},"op":"gt","right":{"value":1}}]}`, "mixes intraday"},
		{`{"left":{"indicator":{"name":"macd","interval":"5min","output":"nope"}},"op":"gt","right":{"value":0}}`, `"nope" is not an output of macd`},
	}
	for _, tt := range tests {
		_, err := Parse(json.RawMessage(tt.cond))
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("Parse(%s) error = %v, want it to contain %q", tt.cond, err, tt.want)
		}
	}
}

func TestKindAndRefs(t *testing.T) {
	c := mustParse(t, `{"all":[{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"lt","right":{"value":5}},{"left":{"price":{}},"op":"crosses_below","right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}}]}`)
	if c.Kind() != KindDaily || !c.Backtestable() {
		t.Fatalf("kind = %s, backtestable = %v", c.Kind(), c.Backtestable())
	}
	if got := c.Indicators()[0].Key; got != "sma(1day,time_period=20)" {
		t.Fatalf("indicator key = %q", got)
	}
	s := mustParse(t, `{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"lt","right":{"value":30}}`)
	if s.Kind() != KindStream || s.Backtestable() {
		t.Fatalf("stream rule: kind = %s, backtestable = %v", s.Kind(), s.Backtestable())
	}
	if got := s.Indicators()[0].Key; got != "rsi(5min,time_period=14)" {
		t.Fatalf("defaults not filled: %q", got)
	}
}

type newsEnv struct {
	fakeEnv
	item NewsItem
}

func (e *newsEnv) News() NewsItem { return e.item }

func TestNewsOperand(t *testing.T) {
	c := mustParse(t, `{"any":[
		{"left":{"news":{"contains":"Earnings"}},"op":"gt","right":{"value":0}},
		{"left":{"news":{"contains":"merger"}},"op":"gt","right":{"value":0}}]}`)
	if c.Kind() != KindNews || c.Backtestable() {
		t.Fatalf("kind = %s, backtestable = %v", c.Kind(), c.Backtestable())
	}
	for _, tt := range []struct {
		title string
		want  bool
	}{
		{"ACME reports third-quarter EARNINGS", true},
		{"ACME and Beta announce merger", true},
		{"ACME opens a new office", false},
	} {
		var st State
		fire, _ := c.Step(&newsEnv{item: NewsItem{Title: tt.title}}, &st)
		if fire != tt.want {
			t.Errorf("title %q: fire = %v, want %v", tt.title, fire, tt.want)
		}
	}
	// Engines without news see the operand as missing: never true.
	var st State
	if fire, _ := c.Step(&fakeEnv{}, &st); fire {
		t.Fatal("news rule fired without news")
	}
	if got := c.Values(&newsEnv{item: NewsItem{Title: "merger"}}); got["news(contains=merger)"] != 1 || got["news(contains=earnings)"] != 0 {
		t.Fatalf("values = %v", got)
	}
}

func TestNewsParseErrors(t *testing.T) {
	tests := []struct {
		cond string
		want string
	}{
		{`{"left":{"news":{"keyword":"x"}},"op":"gt","right":{"value":0}}`, `unknown parameter "keyword"`},
		{`{"left":{"news":{"contains":""}},"op":"gt","right":{"value":0}}`, "condition.left.news.contains: must be a non-empty string"},
		{`{"left":{"news":"earnings"},"op":"gt","right":{"value":0}}`, "condition.left.news: must be an object"},
		{`{"all":[{"left":{"news":{}},"op":"gt","right":{"value":0}},{"left":{"price":{}},"op":"gt","right":{"value":1}}]}`, "also reads price"},
	}
	for _, tt := range tests {
		_, err := Parse(json.RawMessage(tt.cond))
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("Parse(%s) error = %v, want it to contain %q", tt.cond, err, tt.want)
		}
	}
}
