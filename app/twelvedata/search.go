package twelvedata

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"time"
)

// searchTTL: the symbol list changes rarely, so a search is cached for a day.
const searchTTL = 24 * time.Hour

// Instrument is one /symbol_search match.
type Instrument struct {
	Symbol   string `json:"symbol"`
	Name     string `json:"instrument_name"`
	Exchange string `json:"exchange"`
	Type     string `json:"instrument_type"`
	Country  string `json:"country"`
	Currency string `json:"currency"`
}

// SymbolSearch returns up to outputsize instruments whose symbol or name
// matches query, as Twelve Data ranks them.
func (c *Client) SymbolSearch(ctx context.Context, query string, outputsize int) ([]Instrument, error) {
	q := url.Values{}
	q.Set("symbol", query)
	q.Set("outputsize", fmt.Sprint(outputsize))
	body, err := c.get(ctx, "symbol_search", q, searchTTL)
	if err != nil {
		return nil, err
	}
	var out struct {
		Data []Instrument `json:"data"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("twelvedata: symbol_search: %w", err)
	}
	return out.Data, nil
}
