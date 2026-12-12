package daily

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
)

// splitField splits "earnings.earnings.0.surprise_prc" into the endpoint to
// call ("earnings") and the path inside its response.
func splitField(path string) (endpoint string, rest []string) {
	parts := strings.Split(path, ".")
	return parts[0], parts[1:]
}

// resolveField reads the number a field path points at in the endpoint's JSON.
//
// The path after the endpoint name is looked up first ("earnings" returns
// {"earnings": [...]}, so "earnings.earnings.0.x" means root -> earnings -> 0
// -> x). Some endpoints wrap their data under a key named like the endpoint
// with other keys beside it ("statistics" returns {"meta":..., "statistics":
// {...}}); for those the full path, endpoint name included, is tried second.
// Numbers and numeric strings are accepted; anything else counts as missing.
func resolveField(raw []byte, path string) (float64, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	var root any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&root); err != nil {
		return 0, false
	}
	parts := strings.Split(path, ".")
	if v, ok := number(walk(root, parts[1:])); ok {
		return v, true
	}
	return number(walk(root, parts))
}

// walk follows keys through objects and decimal indexes through arrays.
func walk(node any, keys []string) any {
	for _, key := range keys {
		switch n := node.(type) {
		case map[string]any:
			node = n[key]
		case []any:
			i, err := strconv.Atoi(key)
			if err != nil || i < 0 || i >= len(n) {
				return nil
			}
			node = n[i]
		default:
			return nil
		}
	}
	return node
}

func number(v any) (float64, bool) {
	switch n := v.(type) {
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f, err == nil
	}
	return 0, false
}
