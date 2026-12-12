// Package twelvedata talks to the Twelve Data REST and WebSocket APIs.
package twelvedata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"alertengine/app/condition"
)

const (
	maxBatch       = 120 // symbols per batch call; still 1 credit
	defaultBaseURL = "https://api.twelvedata.com"
	dailyTTL       = 10 * time.Minute
	// Fundamentals must be no older than a day. Each entry lives 20–23 h at
	// random, so symbols fetched together don't all expire (and burn credits)
	// at the same moment.
	fundamentalMinTTL = 20 * time.Hour
	fundamentalJitter = 3 * time.Hour
	notFoundTTL       = time.Hour
	maxAttempts       = 3
)

// ErrNoAPIKey means the server was started without TWELVEDATA_API_KEY.
var ErrNoAPIKey = errors.New("TWELVEDATA_API_KEY is not set on this server, so it cannot fetch market data; restart it with the key")

// ErrNotFound means Twelve Data has no such symbol or data.
var ErrNotFound = errors.New("twelvedata: not found")

// APIError is an error reported by Twelve Data in the response body.
type APIError struct {
	Code    int
	Message string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("twelvedata: error %d: %s", e.Code, e.Message)
}

// Bar is one candle. Date is "2006-01-02" for daily bars.
type Bar struct {
	Time  time.Time
	Date  string
	Open  float64
	High  float64
	Low   float64
	Close float64
}

// Series is a time series, oldest bar first.
type Series struct {
	Bars             []Bar
	ExchangeTimezone string
	Type             string // e.g. "Common Stock", "Digital Currency", "Physical Currency"
}

// Point is one row of an indicator series, e.g. Values["rsi"].
type Point struct {
	Time   time.Time
	Date   string
	Values map[string]float64
}

// Client is a credit-limited, caching REST client. Safe for concurrent use.
type Client struct {
	apiKey  string
	baseURL string
	http    *http.Client
	logger  *slog.Logger
	limit   *limiter
	cache   *cache
	flights flights

	requests    atomic.Int64 // HTTP calls made (credits spent)
	rateLimited atomic.Int64 // 429 answers received
}

// Stats are counters for /healthz.
type Stats struct {
	CreditsThisMinute int   `json:"credits_this_minute"`
	Requests          int64 `json:"requests_total"`
	RateLimited       int64 `json:"rate_limited_total"`
}

// Stats returns the client's counters.
func (c *Client) Stats() Stats {
	return Stats{CreditsThisMinute: c.limit.usedThisMinute(), Requests: c.requests.Load(), RateLimited: c.rateLimited.Load()}
}

// NewClient builds a client that spends at most creditsPerMinute credits per
// wall-clock minute. An empty baseURL means the real API.
func NewClient(apiKey, baseURL string, creditsPerMinute int, logger *slog.Logger) *Client {
	if baseURL == "" {
		baseURL = defaultBaseURL
	}
	if logger == nil {
		logger = slog.Default()
	}
	l := newLimiter(creditsPerMinute)
	return &Client{
		apiKey:  apiKey,
		baseURL: strings.TrimRight(baseURL, "/"),
		http:    &http.Client{Timeout: 20 * time.Second},
		logger:  logger,
		limit:   l,
		cache:   newCache(func() time.Time { return l.now() }),
	}
}

// CreditsUsed is the number of credits spent in the current minute.
func (c *Client) CreditsUsed() (thisMinute int) { return c.limit.usedThisMinute() }

// timeSeriesQuery builds the single-symbol request. TimeSeries and the batch
// prefetch both use it, so their cache keys match exactly.
func timeSeriesQuery(symbol, interval string, outputsize int) (q url.Values, ttl time.Duration) {
	q = url.Values{}
	q.Set("symbol", symbol)
	q.Set("interval", interval)
	q.Set("outputsize", strconv.Itoa(outputsize))
	return q, addTimezone(q, interval)
}

// indicatorQuery builds the single-symbol indicator request (see timeSeriesQuery).
func indicatorQuery(symbol string, ref *condition.IndicatorRef, outputsize int) (q url.Values, ttl time.Duration, err error) {
	if !endpointName.MatchString(ref.Name) {
		return nil, 0, fmt.Errorf("twelvedata: invalid indicator name %q", ref.Name)
	}
	q = url.Values{}
	for k, v := range ref.Params {
		q.Set(k, v)
	}
	q.Set("symbol", symbol)
	q.Set("interval", ref.Interval)
	q.Set("outputsize", strconv.Itoa(outputsize))
	return q, addTimezone(q, ref.Interval), nil
}

// TimeSeries returns up to outputsize bars, oldest first. Intraday bars are
// requested in UTC; daily bars are dated in the exchange's timezone.
func (c *Client) TimeSeries(ctx context.Context, symbol, interval string, outputsize int) (Series, error) {
	q, ttl := timeSeriesQuery(symbol, interval, outputsize)
	body, err := c.get(ctx, "time_series", q, ttl)
	if err != nil {
		return Series{}, err
	}
	return parseSeries(body)
}

// Indicator returns an indicator series from the API, oldest first.
func (c *Client) Indicator(ctx context.Context, symbol string, ref *condition.IndicatorRef, outputsize int) ([]Point, error) {
	q, ttl, err := indicatorQuery(symbol, ref, outputsize)
	if err != nil {
		return nil, err
	}
	body, err := c.get(ctx, ref.Name, q, ttl)
	if err != nil {
		return nil, err
	}
	return parseIndicator(body)
}

// PrefetchTimeSeries fetches bars for many symbols in batch calls (at most
// maxBatch symbols, 1 credit each) and caches every symbol's result under the
// key a single TimeSeries(ctx, symbol, interval, outputsize) call uses, so
// those calls are then free. Symbols already fresh in the cache are skipped.
// Intraday intervals are never cached, so for them this does nothing.
func (c *Client) PrefetchTimeSeries(ctx context.Context, symbols []string, interval string, outputsize int) error {
	if _, ttl := timeSeriesQuery("", interval, outputsize); ttl == 0 {
		return nil
	}
	return c.prefetch(ctx, "time_series", symbols, func(sym string) (url.Values, time.Duration, error) {
		q, ttl := timeSeriesQuery(sym, interval, outputsize)
		return q, ttl, nil
	})
}

// PrefetchIndicator is PrefetchTimeSeries for Indicator(ctx, symbol, ref, outputsize).
func (c *Client) PrefetchIndicator(ctx context.Context, symbols []string, ref *condition.IndicatorRef, outputsize int) error {
	return c.prefetch(ctx, ref.Name, symbols, func(sym string) (url.Values, time.Duration, error) {
		return indicatorQuery(sym, ref, outputsize)
	})
}

// Endpoint returns the raw JSON of a fundamentals endpoint such as
// "earnings" or "statistics" for a symbol. ErrNotFound if the API has none.
func (c *Client) Endpoint(ctx context.Context, endpoint, symbol string) (json.RawMessage, error) {
	if !endpointName.MatchString(endpoint) {
		return nil, fmt.Errorf("twelvedata: invalid endpoint %q", endpoint)
	}
	q := url.Values{}
	q.Set("symbol", symbol)
	body, err := c.get(ctx, endpoint, q, fundamentalMinTTL+rand.N(fundamentalJitter))
	if err != nil {
		return nil, err
	}
	return json.RawMessage(body), nil
}

var endpointName = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

// addTimezone asks for UTC on intraday data only (daily dates are exchange
// dates) and returns the cache TTL for the interval; 0 means do not cache.
func addTimezone(q url.Values, interval string) time.Duration {
	if interval == "1day" {
		return dailyTTL
	}
	q.Set("timezone", "UTC")
	return 0
}

// get serves from cache, joins identical in-flight requests, else fetches.
func (c *Client) get(ctx context.Context, endpoint string, q url.Values, ttl time.Duration) ([]byte, error) {
	key := endpoint + "?" + q.Encode()
	if e, ok := c.cache.get(key); ok {
		return e.body, e.err
	}
	return c.flights.do(ctx, key, func() ([]byte, error) {
		body, err := c.fetch(ctx, endpoint, q)
		switch {
		case err == nil && ttl > 0:
			c.cache.put(key, cacheEntry{body: body, expires: c.limit.now().Add(ttl)})
		case errors.Is(err, ErrNotFound):
			c.cache.put(key, cacheEntry{err: err, expires: c.limit.now().Add(notFoundTTL)})
		}
		return body, err
	})
}

// fetch makes the HTTP call, retrying on 429 (after the minute rolls) and once
// on network errors.
func (c *Client) fetch(ctx context.Context, endpoint string, q url.Values) ([]byte, error) {
	if c.apiKey == "" && endpoint != "symbol_search" { // symbol search works without a key
		return nil, ErrNoAPIKey
	}
	networkRetried := false
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := c.limit.reserve(ctx); err != nil {
			return nil, err
		}
		c.requests.Add(1)
		status, body, err := c.roundTrip(ctx, endpoint, q)
		if err != nil {
			if ctx.Err() != nil || networkRetried {
				return nil, err
			}
			networkRetried = true
			lastErr = err
			attempt-- // a network retry does not use up a rate-limit attempt
			continue
		}
		apiErr := parseAPIError(status, body)
		if apiErr == nil {
			return body, nil
		}
		if apiErr.Code != http.StatusTooManyRequests {
			return nil, classify(apiErr)
		}
		c.rateLimited.Add(1)
		c.logger.Warn("twelvedata rate limited, waiting for next minute", "endpoint", endpoint)
		c.limit.exhaust()
		lastErr = apiErr
	}
	return nil, lastErr
}

func (c *Client) roundTrip(ctx context.Context, endpoint string, q url.Values) (int, []byte, error) {
	full := url.Values{}
	for k, v := range q {
		full[k] = v
	}
	full.Set("apikey", c.apiKey)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/"+endpoint+"?"+full.Encode(), nil)
	if err != nil {
		return 0, nil, errors.New("twelvedata: bad request URL")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, c.redact(err)
	}
	defer func() { _ = resp.Body.Close() }() // body already read; close error is not actionable
	body, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return 0, nil, c.redact(err)
	}
	return resp.StatusCode, body, nil
}

// redact strips the URL (which carries the API key) from transport errors.
func (c *Client) redact(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		err = ue.Err
	}
	msg := err.Error()
	if c.apiKey != "" {
		msg = strings.ReplaceAll(msg, c.apiKey, "REDACTED")
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return errors.New("twelvedata: request failed: " + msg)
}

// parseAPIError returns the API's error, or nil if the response is a success.
// Twelve Data reports most errors as HTTP 200 with {"status":"error","code":..}.
func parseAPIError(status int, body []byte) *APIError {
	var e struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Status  string `json:"status"`
	}
	_ = json.Unmarshal(body, &e)
	if e.Status == "error" || e.Code >= 400 {
		if e.Code == 0 {
			e.Code = status
		}
		return &APIError{Code: e.Code, Message: e.Message}
	}
	if status == http.StatusTooManyRequests {
		return &APIError{Code: status, Message: "rate limited"}
	}
	if status >= 400 {
		return &APIError{Code: status, Message: truncate(string(body), 200)}
	}
	return nil
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}

var notFoundText = regexp.MustCompile(`(?i)not found|is not available|invalid symbol|symbol.*missing`)

// classify wraps "no such data" errors in ErrNotFound; errors.As still finds the APIError.
func classify(e *APIError) error {
	if e.Code == http.StatusNotFound || notFoundText.MatchString(e.Message) {
		return fmt.Errorf("%w: %w", ErrNotFound, e)
	}
	return e
}

// parseTime reads "2026-12-11" or "2026-12-11 15:04:00" as UTC.
func parseTime(s string) (time.Time, error) {
	if len(s) <= 10 {
		return time.Parse("2006-01-02", s)
	}
	return time.Parse("2006-01-02 15:04:05", s)
}

func parseSeries(body []byte) (Series, error) {
	var r struct {
		Meta struct {
			ExchangeTimezone string `json:"exchange_timezone"`
			Type             string `json:"type"`
		} `json:"meta"`
		Values []struct {
			Datetime string `json:"datetime"`
			Open     string `json:"open"`
			High     string `json:"high"`
			Low      string `json:"low"`
			Close    string `json:"close"`
		} `json:"values"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return Series{}, fmt.Errorf("twelvedata: bad time_series response: %w", err)
	}
	s := Series{ExchangeTimezone: r.Meta.ExchangeTimezone, Type: r.Meta.Type}
	for _, v := range r.Values {
		t, err := parseTime(v.Datetime)
		if err != nil {
			continue
		}
		o, e1 := strconv.ParseFloat(v.Open, 64)
		h, e2 := strconv.ParseFloat(v.High, 64)
		l, e3 := strconv.ParseFloat(v.Low, 64)
		cl, e4 := strconv.ParseFloat(v.Close, 64)
		if e1 != nil || e2 != nil || e3 != nil || e4 != nil {
			continue
		}
		s.Bars = append(s.Bars, Bar{Time: t, Date: v.Datetime[:10], Open: o, High: h, Low: l, Close: cl})
	}
	sort.SliceStable(s.Bars, func(i, j int) bool { return s.Bars[i].Time.Before(s.Bars[j].Time) })
	return s, nil
}

func parseIndicator(body []byte) ([]Point, error) {
	var r struct {
		Values []map[string]any `json:"values"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, fmt.Errorf("twelvedata: bad indicator response: %w", err)
	}
	var points []Point
	for _, row := range r.Values {
		dt, _ := row["datetime"].(string)
		t, err := parseTime(dt)
		if err != nil {
			continue
		}
		p := Point{Time: t, Date: dt[:10], Values: map[string]float64{}}
		for k, raw := range row {
			if k == "datetime" {
				continue
			}
			if f, ok := toFloat(raw); ok {
				p.Values[k] = f
			}
		}
		points = append(points, p)
	}
	sort.SliceStable(points, func(i, j int) bool { return points[i].Time.Before(points[j].Time) })
	return points, nil
}

func toFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case string:
		f, err := strconv.ParseFloat(x, 64)
		return f, err == nil
	case float64:
		return x, true
	}
	return 0, false
}
