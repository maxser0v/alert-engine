package twelvedata

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
)

func TestPricesBatchesAndSkipsUnknown(t *testing.T) {
	var calls atomic.Int32
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		syms := strings.Split(r.URL.Query().Get("symbol"), ",")
		if len(syms) == 1 {
			writeBody(t, w, `{"price":"2.5"}`)
			return
		}
		parts := make([]string, 0, len(syms))
		for i, s := range syms {
			if s == "BAD" {
				parts = append(parts, `"BAD":{"code":404,"message":"symbol not found","status":"error"}`)
				continue
			}
			parts = append(parts, fmt.Sprintf(`%q:{"price":"%d.5"}`, s, i+1))
		}
		writeBody(t, w, "{"+strings.Join(parts, ",")+"}")
	}, 100)

	symbols := []string{"BAD"}
	for i := range 120 {
		symbols = append(symbols, fmt.Sprintf("S%03d", i))
	}
	// 121 symbols: one call of 120, then a single-symbol call.
	got, err := c.Prices(context.Background(), symbols)
	if err != nil {
		t.Fatal(err)
	}
	if n := calls.Load(); n != 2 {
		t.Fatalf("want 2 calls (120 + 1), got %d", n)
	}
	if _, ok := got["BAD"]; ok || len(got) != 120 {
		t.Fatalf("want 120 prices without BAD, got %d", len(got))
	}
	if got["S000"] != 2.5 || got["S119"] != 2.5 {
		t.Fatalf("S000 %v (batch), S119 %v (single)", got["S000"], got["S119"])
	}
}
