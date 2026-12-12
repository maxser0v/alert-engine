package httpx

import (
	"strings"
	"testing"
)

func TestDecodeJSONRejectsTrailingData(t *testing.T) {
	var v map[string]any
	for _, ok := range []string{`{"a":1}`, "{\"a\":1}\n  \t"} {
		if err := DecodeJSON(strings.NewReader(ok), &v); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	for _, bad := range []string{`{"a":1}}`, `{"a":1} garbage`, `{"a":1}{"b":2}`, `{"a":1`, ``} {
		if err := DecodeJSON(strings.NewReader(bad), &v); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
