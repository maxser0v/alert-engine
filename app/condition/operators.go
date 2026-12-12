package condition

import "sort"

// Operator compares the two operand values of one comparison. prev is what
// the comparison saw at the previous evaluation (prev.OK is false when there
// was none, or when an operand had no value); cur always has both values.
//
// To add an operator, add one entry to operators.
type Operator struct {
	Name string
	Test func(prev, cur Sample) bool
}

var operators = map[string]Operator{
	"gt":  {Name: "gt", Test: func(_, c Sample) bool { return c.L > c.R }},
	"gte": {Name: "gte", Test: func(_, c Sample) bool { return c.L >= c.R }},
	"lt":  {Name: "lt", Test: func(_, c Sample) bool { return c.L < c.R }},
	"lte": {Name: "lte", Test: func(_, c Sample) bool { return c.L <= c.R }},
	// crosses_above: on the previous evaluation left <= right, now left > right.
	// No previous value is not a crossing.
	"crosses_above": {Name: "crosses_above", Test: func(p, c Sample) bool {
		return p.OK && p.L <= p.R && c.L > c.R
	}},
	// crosses_below: on the previous evaluation left >= right, now left < right.
	"crosses_below": {Name: "crosses_below", Test: func(p, c Sample) bool {
		return p.OK && p.L >= p.R && c.L < c.R
	}},
}

// OperatorNames lists the supported operators, sorted.
func OperatorNames() []string {
	names := make([]string, 0, len(operators))
	for n := range operators {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}
