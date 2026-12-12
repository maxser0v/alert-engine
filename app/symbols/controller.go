// Package symbols serves symbol suggestions for the rule builder.
package symbols

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"alertengine/app/twelvedata"
	"alertengine/platform/httpx"
)

// searchTimeout keeps typing responsive: if the credit budget is spent for
// this minute, the UI gets no suggestions instead of waiting for the next one.
const searchTimeout = 5 * time.Second

// Searcher is the part of the Twelve Data client this package uses.
type Searcher interface {
	SymbolSearch(ctx context.Context, query string, outputsize int) ([]twelvedata.Instrument, error)
}

// Controller serves GET /symbols/search.
type Controller struct{ search Searcher }

// NewController returns the symbols HTTP controller.
func NewController(s Searcher) *Controller { return &Controller{search: s} }

// Register mounts the symbols routes.
func (c *Controller) Register(r gin.IRouter) {
	r.GET("/symbols/search", c.searchSymbols)
}

// Suggestion is one entry of the search response.
type Suggestion struct {
	Symbol   string `json:"symbol"`
	Name     string `json:"name"`
	Exchange string `json:"exchange"`
	Type     string `json:"type"`
}

func (c *Controller) searchSymbols(ctx *gin.Context) {
	q := strings.TrimSpace(ctx.Query("q"))
	if q == "" || len(q) > 32 {
		httpx.Error(ctx, http.StatusBadRequest, "q: must be 1 to 32 characters")
		return
	}
	reqCtx, cancel := context.WithTimeout(ctx.Request.Context(), searchTimeout)
	defer cancel()
	found, err := c.search.SymbolSearch(reqCtx, strings.ToUpper(q), 30)
	switch {
	case errors.Is(err, twelvedata.ErrNotFound):
		found = nil
	case errors.Is(err, context.DeadlineExceeded):
		httpx.Error(ctx, http.StatusServiceUnavailable, "symbol search is busy (Twelve Data credits used up this minute); try again shortly")
		return
	case err != nil:
		httpx.Error(ctx, http.StatusBadGateway, "symbol search failed: "+err.Error())
		return
	}
	ctx.JSON(http.StatusOK, gin.H{"symbols": Rank(q, found, 8)})
}

// Rank keeps one entry per symbol and orders them: exact match, then symbols
// starting with q, then the rest; within each, US listings and common
// instrument types first, keeping Twelve Data's order otherwise.
func Rank(q string, found []twelvedata.Instrument, limit int) []Suggestion {
	q = strings.ToUpper(q)
	best := map[string]twelvedata.Instrument{}
	var order []string
	for _, in := range found {
		prev, seen := best[in.Symbol]
		if !seen {
			order = append(order, in.Symbol)
			best[in.Symbol] = in
		} else if listingScore(in) > listingScore(prev) {
			best[in.Symbol] = in
		}
	}
	score := func(sym string) int {
		in := best[sym]
		s := listingScore(in)
		switch {
		case in.Symbol == q:
			s += 100
		case strings.HasPrefix(in.Symbol, q):
			s += 50
		}
		return s
	}
	// Stable insertion sort: lists are at most 30 entries.
	for i := 1; i < len(order); i++ {
		for j := i; j > 0 && score(order[j]) > score(order[j-1]); j-- {
			order[j], order[j-1] = order[j-1], order[j]
		}
	}
	out := make([]Suggestion, 0, min(limit, len(order)))
	for _, sym := range order[:min(limit, len(order))] {
		in := best[sym]
		out = append(out, Suggestion{Symbol: in.Symbol, Name: in.Name, Exchange: in.Exchange, Type: in.Type})
	}
	return out
}

// listingScore prefers the listings traders here mostly watch.
func listingScore(in twelvedata.Instrument) int {
	s := 0
	switch in.Type {
	case "Common Stock", "ETF", "Physical Currency", "Digital Currency", "Index":
		s += 10
	}
	switch in.Exchange {
	case "NASDAQ", "NYSE", "PHYSICAL CURRENCY", "Coinbase Pro", "Binance":
		s += 5
	}
	return s
}
