package rules

import (
	"strings"
	"testing"
)

func TestCleanSymbolsAcceptsAnyEvalName(t *testing.T) {
	long := "EVAL:385994e7-cc0b-4fbc-96a3-c3b9263b1b56" // 41 characters
	got, err := cleanSymbols([]string{long, "EVAL:a b/c+d", "EVAL:Ünï", " aapl "})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{long, "EVAL:a b/c+d", "EVAL:Ünï", "AAPL"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("got %q, want %q", got, want)
	}
	for _, bad := range []string{"EVAL:", "EVAL:" + strings.Repeat("x", maxEvalSymbol), "EVAL:a\x00b", "AAPL+", strings.Repeat("A", 33)} {
		if _, err := cleanSymbols([]string{bad}); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
