package twelvedata

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// Prices returns the latest price of each symbol from /price, up to 120
// symbols per call (one credit each call). It is never cached: the point is
// a fresh price. Symbols the API does not know are left out of the result.
func (c *Client) Prices(ctx context.Context, symbols []string) (map[string]float64, error) {
	out := map[string]float64{}
	for len(symbols) > 0 {
		n := min(len(symbols), maxBatch)
		batch := symbols[:n]
		symbols = symbols[n:]
		q := url.Values{}
		q.Set("symbol", strings.Join(batch, ","))
		body, err := c.get(ctx, "price", q, 0)
		if err != nil {
			return out, err
		}
		if err := parsePrices(body, batch, out); err != nil {
			return out, err
		}
	}
	return out, nil
}

// parsePrices reads a /price response into out. One symbol answers
// {"price":"1.08"}; several answer {"EUR/USD":{"price":"1.08"}, ...}, with an
// error object in place of the price for an unknown symbol.
func parsePrices(body []byte, batch []string, out map[string]float64) error {
	type entry struct {
		Price string `json:"price"`
	}
	if len(batch) == 1 {
		var e entry
		if err := json.Unmarshal(body, &e); err != nil {
			return fmt.Errorf("twelvedata: bad price response: %w", err)
		}
		if p, err := strconv.ParseFloat(e.Price, 64); err == nil && p > 0 {
			out[batch[0]] = p
		}
		return nil
	}
	var all map[string]entry
	if err := json.Unmarshal(body, &all); err != nil {
		return fmt.Errorf("twelvedata: bad price response: %w", err)
	}
	for sym, e := range all {
		if p, err := strconv.ParseFloat(e.Price, 64); err == nil && p > 0 {
			out[sym] = p
		}
	}
	return nil
}
