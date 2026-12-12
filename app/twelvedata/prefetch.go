package twelvedata

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// prefetch loads the symbols that are not yet fresh in the cache, maxBatch per
// HTTP call, and stores each symbol's result under its single-call cache key.
// queryFor builds the single-symbol query (and its TTL) for a symbol.
func (c *Client) prefetch(ctx context.Context, endpoint string, symbols []string, queryFor func(sym string) (url.Values, time.Duration, error)) error {
	var todo []string
	keys := map[string]string{}
	var ttl time.Duration
	seen := map[string]bool{}
	for _, sym := range symbols {
		if sym == "" || seen[sym] {
			continue
		}
		seen[sym] = true
		q, t, err := queryFor(sym)
		if err != nil {
			return err
		}
		key := endpoint + "?" + q.Encode()
		if _, ok := c.cache.get(key); ok {
			continue
		}
		todo = append(todo, sym)
		keys[sym], ttl = key, t
	}
	for len(todo) > 0 {
		n := min(len(todo), maxBatch)
		if err := c.prefetchBatch(ctx, endpoint, todo[:n], keys, ttl, queryFor); err != nil {
			return err
		}
		todo = todo[n:]
	}
	return nil
}

func (c *Client) prefetchBatch(ctx context.Context, endpoint string, batch []string, keys map[string]string, ttl time.Duration, queryFor func(string) (url.Values, time.Duration, error)) error {
	q, _, err := queryFor(strings.Join(batch, ","))
	if err != nil {
		return err
	}
	body, err := c.fetch(ctx, endpoint, q)
	if len(batch) == 1 {
		// With one symbol the API answers in the plain single-symbol shape.
		if err == nil {
			c.cache.put(keys[batch[0]], cacheEntry{body: body, expires: c.limit.now().Add(ttl)})
			return nil
		}
		if errors.Is(err, ErrNotFound) {
			c.cache.put(keys[batch[0]], cacheEntry{err: err, expires: c.limit.now().Add(notFoundTTL)})
			return nil
		}
		return err
	}
	if err != nil {
		return err
	}
	var results map[string]json.RawMessage
	if err := json.Unmarshal(body, &results); err != nil {
		return errors.New("twelvedata: bad batch response")
	}
	for _, sym := range batch {
		raw, ok := results[sym]
		if !ok {
			continue
		}
		c.cacheBatchItem(keys[sym], raw, ttl)
	}
	return nil
}

// cacheBatchItem stores one symbol's part of a batch response. Failures that
// say nothing about the symbol (rate limit, auth, server errors) are not cached.
func (c *Client) cacheBatchItem(key string, raw json.RawMessage, ttl time.Duration) {
	apiErr := parseAPIError(http.StatusOK, raw)
	if apiErr == nil {
		c.cache.put(key, cacheEntry{body: raw, expires: c.limit.now().Add(ttl)})
		return
	}
	switch apiErr.Code {
	case http.StatusTooManyRequests, http.StatusUnauthorized, http.StatusForbidden:
		return
	}
	if apiErr.Code < 400 || apiErr.Code >= 500 {
		return
	}
	c.cache.put(key, cacheEntry{err: classify(apiErr), expires: c.limit.now().Add(notFoundTTL)})
}

// TimeSeriesBatch returns bars for many symbols using batch calls (at most
// maxBatch symbols, 1 credit each). Nothing is cached, so it suits intraday
// warm-up that must be fresh. Per-symbol failures land in the second map,
// classified like single calls (ErrNotFound etc.); the last value is a failure
// of a whole call, in which case the maps hold what earlier calls delivered.
func (c *Client) TimeSeriesBatch(ctx context.Context, symbols []string, interval string, outputsize int) (map[string]Series, map[string]error, error) {
	results := map[string]Series{}
	failures := map[string]error{}
	var todo []string
	seen := map[string]bool{}
	for _, sym := range symbols {
		if sym != "" && !seen[sym] {
			seen[sym] = true
			todo = append(todo, sym)
		}
	}
	for len(todo) > 0 {
		n := min(len(todo), maxBatch)
		if err := c.seriesBatch(ctx, todo[:n], interval, outputsize, results, failures); err != nil {
			return results, failures, err
		}
		todo = todo[n:]
	}
	return results, failures, nil
}

func (c *Client) seriesBatch(ctx context.Context, batch []string, interval string, outputsize int, results map[string]Series, failures map[string]error) error {
	q, _ := timeSeriesQuery(strings.Join(batch, ","), interval, outputsize)
	body, err := c.fetch(ctx, "time_series", q)
	if len(batch) == 1 {
		// One symbol: the API answers in the plain single-symbol shape.
		var apiErr *APIError
		if errors.Is(err, ErrNotFound) || errors.As(err, &apiErr) && apiErr.Code != http.StatusTooManyRequests {
			failures[batch[0]] = err
			return nil
		}
		if err != nil {
			return err
		}
		storeSeries(batch[0], body, results, failures)
		return nil
	}
	if err != nil {
		return err
	}
	var items map[string]json.RawMessage
	if err := json.Unmarshal(body, &items); err != nil {
		return errors.New("twelvedata: bad batch response")
	}
	for _, sym := range batch {
		raw, ok := items[sym]
		if !ok {
			failures[sym] = errors.New("twelvedata: symbol missing from batch response")
			continue
		}
		if apiErr := parseAPIError(http.StatusOK, raw); apiErr != nil {
			failures[sym] = classify(apiErr)
			continue
		}
		storeSeries(sym, raw, results, failures)
	}
	return nil
}

func storeSeries(sym string, body []byte, results map[string]Series, failures map[string]error) {
	s, err := parseSeries(body)
	if err != nil {
		failures[sym] = err
		return
	}
	results[sym] = s
}
