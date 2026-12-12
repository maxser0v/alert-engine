package twelvedata

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"alertengine/app/condition"
)

const secretKey = "SECRETKEY123"

// fakeClock is a manual clock: sleeping just moves time forward.
type fakeClock struct {
	mu     sync.Mutex
	t      time.Time
	sleeps []time.Duration
}

func (f *fakeClock) now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.t
}

func (f *fakeClock) sleep(_ context.Context, d time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sleeps = append(f.sleeps, d)
	f.t = f.t.Add(d)
	return nil
}

func newTestClient(t *testing.T, h http.HandlerFunc, perMinute int) (*Client, *fakeClock) {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	c := NewClient(secretKey, srv.URL, perMinute, slog.New(slog.NewTextHandler(io.Discard, nil)))
	clock := &fakeClock{t: time.Date(2026, 12, 12, 12, 0, 30, 0, time.UTC)}
	c.limit.now, c.limit.sleep = clock.now, clock.sleep
	return c, clock
}

const dailyBody = `{"meta":{"symbol":"AAPL","interval":"1day","exchange_timezone":"America/New_York","type":"Common Stock"},
"values":[{"datetime":"2026-12-11","open":"11","high":"13","low":"10","close":"12.5","volume":"5"},
{"datetime":"2026-12-10","open":"10","high":"12","low":"9","close":"11","volume":"5"}],"status":"ok"}`

func TestTimeSeriesParsing(t *testing.T) {
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("apikey") != secretKey || q.Get("symbol") != "AAPL" || q.Get("outputsize") != "2" || q.Has("timezone") {
			t.Errorf("bad query %s", r.URL.RawQuery)
		}
		writeBody(t, w, dailyBody)
	}, 10)
	s, err := c.TimeSeries(context.Background(), "AAPL", "1day", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Bars) != 2 || s.Bars[0].Date != "2026-12-10" || s.Bars[1].Close != 12.5 {
		t.Fatalf("bars %+v", s.Bars)
	}
	if s.ExchangeTimezone != "America/New_York" || s.Type != "Common Stock" {
		t.Fatalf("meta %+v", s)
	}
	if !s.Bars[1].Time.Equal(time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("time %v", s.Bars[1].Time)
	}
}

func TestIntradayUsesUTCAndIsNotCached(t *testing.T) {
	var hits atomic.Int32
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Query().Get("timezone") != "UTC" {
			t.Errorf("no timezone: %s", r.URL.RawQuery)
		}
		writeBody(t, w, `{"meta":{},"values":[{"datetime":"2026-12-11 15:04:00","open":"1","high":"2","low":"1","close":"1.5"}]}`)
	}, 10)
	for i := 0; i < 2; i++ {
		s, err := c.TimeSeries(context.Background(), "EUR/USD", "5min", 1)
		if err != nil || !s.Bars[0].Time.Equal(time.Date(2026, 12, 11, 15, 4, 0, 0, time.UTC)) || s.Bars[0].Date != "2026-12-11" {
			t.Fatalf("%v %+v", err, s)
		}
	}
	if hits.Load() != 2 {
		t.Fatalf("hits %d", hits.Load())
	}
}

func TestIndicatorMACDRows(t *testing.T) {
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/macd" || r.URL.Query().Get("fast_period") != "12" || r.URL.Query().Get("interval") != "1day" {
			t.Errorf("bad request %s", r.URL.String())
		}
		writeBody(t, w, `{"meta":{},"values":[{"datetime":"2026-12-11","macd":"1.5","macd_signal":"1.0","macd_hist":"0.5"},
{"datetime":"2026-12-10","macd":"1.1","macd_signal":"0.9","macd_hist":"bad"}],"status":"ok"}`)
	}, 10)
	ref := &condition.IndicatorRef{Name: "macd", Interval: "1day", Params: map[string]string{"fast_period": "12"}}
	pts, err := c.Indicator(context.Background(), "AAPL", ref, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(pts) != 2 || pts[0].Date != "2026-12-10" || pts[1].Values["macd_signal"] != 1.0 || pts[1].Values["macd_hist"] != 0.5 {
		t.Fatalf("%+v", pts)
	}
	if _, ok := pts[0].Values["macd_hist"]; ok {
		t.Fatal("unparsable value should be skipped")
	}
	if _, err := c.Indicator(context.Background(), "AAPL", &condition.IndicatorRef{Name: "../x"}, 1); err == nil {
		t.Fatal("bad name accepted")
	}
}

func TestLimiterWaitsForNextMinute(t *testing.T) {
	var hits atomic.Int32
	c, clock := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		writeBody(t, w, dailyBody)
	}, 2)
	for _, sym := range []string{"A", "B", "C"} {
		if _, err := c.TimeSeries(context.Background(), sym, "1day", 2); err != nil {
			t.Fatal(err)
		}
	}
	if len(clock.sleeps) != 1 || clock.sleeps[0] != 30*time.Second {
		t.Fatalf("sleeps %v", clock.sleeps)
	}
	if hits.Load() != 3 || c.CreditsUsed() != 1 {
		t.Fatalf("hits %d used %d", hits.Load(), c.CreditsUsed())
	}
}

func Test429WaitsAndRetries(t *testing.T) {
	var hits atomic.Int32
	c, clock := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch hits.Add(1) {
		case 1:
			w.WriteHeader(http.StatusTooManyRequests)
		case 2:
			writeBody(t, w, `{"code":429,"message":"limit","status":"error"}`)
		default:
			writeBody(t, w, dailyBody)
		}
	}, 100)
	if _, err := c.TimeSeries(context.Background(), "AAPL", "1day", 2); err != nil {
		t.Fatal(err)
	}
	if hits.Load() != 3 || len(clock.sleeps) != 2 {
		t.Fatalf("hits %d sleeps %v", hits.Load(), clock.sleeps)
	}
}

func Test429GivesUpAfterThreeAttempts(t *testing.T) {
	var hits atomic.Int32
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
	}, 100)
	_, err := c.TimeSeries(context.Background(), "AAPL", "1day", 2)
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Code != 429 || hits.Load() != 3 {
		t.Fatalf("err %v hits %d", err, hits.Load())
	}
}

func TestErrorJSON(t *testing.T) {
	var hits atomic.Int32
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		switch r.URL.Query().Get("symbol") {
		case "BAD":
			writeBody(t, w, `{"code":404,"message":"**symbol** not found: BAD","status":"error"}`)
		case "ETF":
			writeBody(t, w, `{"code":400,"message":"symbol ETF is not available for earnings","status":"error"}`)
		default:
			writeBody(t, w, `{"code":400,"message":"bad param","status":"error"}`)
		}
	}, 100)
	ctx := context.Background()
	_, err := c.Endpoint(ctx, "earnings", "BAD")
	var apiErr *APIError
	if !errors.Is(err, ErrNotFound) || !errors.As(err, &apiErr) || apiErr.Code != 404 {
		t.Fatalf("404: %v", err)
	}
	if _, err = c.Endpoint(ctx, "earnings", "ETF"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("not available: %v", err)
	}
	_, err = c.Endpoint(ctx, "earnings", "X")
	if errors.Is(err, ErrNotFound) || !errors.As(err, &apiErr) || apiErr.Code != 400 {
		t.Fatalf("400: %v", err)
	}
	// ErrNotFound is cached: no further HTTP call.
	before := hits.Load()
	if _, err = c.Endpoint(ctx, "earnings", "BAD"); !errors.Is(err, ErrNotFound) || hits.Load() != before {
		t.Fatalf("not cached: %v", err)
	}
	if _, err = c.Endpoint(ctx, "Bad/Path", "X"); err == nil {
		t.Fatal("bad endpoint accepted")
	}
}

func TestCacheHitAvoidsSecondCall(t *testing.T) {
	var hits atomic.Int32
	c, clock := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		writeBody(t, w, dailyBody)
	}, 100)
	for i := 0; i < 3; i++ {
		if _, err := c.TimeSeries(context.Background(), "AAPL", "1day", 2); err != nil {
			t.Fatal(err)
		}
	}
	if hits.Load() != 1 {
		t.Fatalf("hits %d", hits.Load())
	}
	if err := clock.sleep(context.Background(), 11*time.Minute); err != nil { // TTL expired
		t.Fatal(err)
	}
	if _, err := c.TimeSeries(context.Background(), "AAPL", "1day", 2); err != nil || hits.Load() != 2 {
		t.Fatalf("err %v hits %d", err, hits.Load())
	}
}

func TestConcurrentIdenticalCallsShareOneRequest(t *testing.T) {
	var hits atomic.Int32
	release := make(chan struct{})
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		<-release
		writeBody(t, w, dailyBody)
	}, 100)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := c.TimeSeries(context.Background(), "AAPL", "5min", 2); err != nil {
				t.Error(err)
			}
		}()
	}
	time.Sleep(100 * time.Millisecond)
	close(release)
	wg.Wait()
	if hits.Load() != 1 {
		t.Fatalf("hits %d", hits.Load())
	}
}

func TestAPIKeyNeverInErrors(t *testing.T) {
	// Unreachable server: transport error contains the URL in net/http.
	c := NewClient(secretKey, "http://127.0.0.1:1", 100, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, err := c.TimeSeries(context.Background(), "AAPL", "5min", 2)
	if err == nil || strings.Contains(err.Error(), secretKey) {
		t.Fatalf("err %v", err)
	}
	c2, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		writeBody(t, w, `{"code":401,"message":"bad apikey","status":"error"}`)
	}, 100)
	_, err = c2.TimeSeries(context.Background(), "AAPL", "5min", 2)
	if err == nil || strings.Contains(err.Error(), secretKey) {
		t.Fatalf("err %v", err)
	}
}

func TestCacheIsBounded(t *testing.T) {
	c := newCache(time.Now)
	for i := 0; i < maxCacheEntries+10; i++ {
		c.put(string(rune('a'+i%26))+strings.Repeat("x", i), cacheEntry{expires: time.Now().Add(time.Hour)})
	}
	if len(c.entries) != maxCacheEntries {
		t.Fatalf("entries %d", len(c.entries))
	}
}

func writeBody(t *testing.T, w http.ResponseWriter, body string) {
	t.Helper()
	if _, err := io.WriteString(w, body); err != nil {
		t.Error(err)
	}
}

// batchHandler answers /time_series with the batch shape for comma lists.
func batchHandler(t *testing.T, hits *atomic.Int32, sizes *[]int, mu *sync.Mutex) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		syms := strings.Split(r.URL.Query().Get("symbol"), ",")
		mu.Lock()
		*sizes = append(*sizes, len(syms))
		mu.Unlock()
		if len(syms) == 1 {
			if syms[0] == "BAD" {
				writeBody(t, w, `{"code":404,"message":"**symbol** not found: BAD","status":"error"}`)
				return
			}
			writeBody(t, w, dailyBody)
			return
		}
		parts := make([]string, 0, len(syms))
		for _, s := range syms {
			switch s {
			case "BAD":
				parts = append(parts, `"BAD":{"code":400,"message":"**symbol** not found: BAD","status":"error"}`)
			case "LIMITED":
				parts = append(parts, `"LIMITED":{"code":429,"message":"limit","status":"error"}`)
			default:
				parts = append(parts, `"`+s+`":`+dailyBody)
			}
		}
		writeBody(t, w, "{"+strings.Join(parts, ",")+"}")
	}
}

func TestPrefetchTimeSeriesBatches(t *testing.T) {
	var hits atomic.Int32
	var sizes []int
	var mu sync.Mutex
	c, _ := newTestClient(t, batchHandler(t, &hits, &sizes, &mu), 100)
	var syms []string
	for i := 0; i < 250; i++ {
		syms = append(syms, "S"+strconv.Itoa(i))
	}
	syms = append(syms, "BAD", "LIMITED")
	ctx := context.Background()
	if err := c.PrefetchTimeSeries(ctx, syms, "1day", 40); err != nil {
		t.Fatal(err)
	}
	if hits.Load() != 3 || c.Stats().Requests != 3 || c.CreditsUsed() != 3 {
		t.Fatalf("hits %d sizes %v requests %d", hits.Load(), sizes, c.Stats().Requests)
	}
	s, err := c.TimeSeries(ctx, "S7", "1day", 40)
	if err != nil || len(s.Bars) != 2 || hits.Load() != 3 {
		t.Fatalf("err %v hits %d", err, hits.Load())
	}
	if _, err := c.TimeSeries(ctx, "BAD", "1day", 40); !errors.Is(err, ErrNotFound) || hits.Load() != 3 {
		t.Fatalf("BAD: %v hits %d", err, hits.Load())
	}
	// A per-symbol rate limit is not cached: the single call goes to the API.
	if _, err := c.TimeSeries(ctx, "LIMITED", "1day", 40); err != nil || hits.Load() != 4 {
		t.Fatalf("LIMITED: %v hits %d", err, hits.Load())
	}
}

func TestPrefetchSkipsCachedAndHandlesSingle(t *testing.T) {
	var hits atomic.Int32
	var sizes []int
	var mu sync.Mutex
	c, _ := newTestClient(t, batchHandler(t, &hits, &sizes, &mu), 100)
	ctx := context.Background()
	if err := c.PrefetchTimeSeries(ctx, []string{"A"}, "1day", 40); err != nil {
		t.Fatal(err)
	}
	if err := c.PrefetchTimeSeries(ctx, []string{"A", "B", "A"}, "1day", 40); err != nil {
		t.Fatal(err)
	}
	if len(sizes) != 2 || sizes[0] != 1 || sizes[1] != 1 {
		t.Fatalf("sizes %v", sizes) // B alone: A is cached and duplicates are dropped
	}
	if err := c.PrefetchTimeSeries(ctx, []string{"A", "B"}, "1day", 40); err != nil || hits.Load() != 2 {
		t.Fatalf("err %v hits %d", err, hits.Load())
	}
	if err := c.PrefetchTimeSeries(ctx, []string{"X", "Y"}, "5min", 40); err != nil || hits.Load() != 2 {
		t.Fatalf("intraday should do nothing: %v", err)
	}
}

func TestPrefetchIndicatorKeyMatchesSingleCall(t *testing.T) {
	var hits atomic.Int32
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		writeBody(t, w, `{"A":{"values":[{"datetime":"2026-12-11","rsi":"55.5"}],"status":"ok"},"B":{"values":[{"datetime":"2026-12-11","rsi":"45"}],"status":"ok"}}`)
	}, 100)
	ref := &condition.IndicatorRef{Name: "rsi", Interval: "1day", Params: map[string]string{"time_period": "14"}}
	if err := c.PrefetchIndicator(context.Background(), []string{"A", "B"}, ref, 40); err != nil {
		t.Fatal(err)
	}
	pts, err := c.Indicator(context.Background(), "B", ref, 40)
	if err != nil || hits.Load() != 1 || pts[0].Values["rsi"] != 45 {
		t.Fatalf("err %v hits %d pts %+v", err, hits.Load(), pts)
	}
}

func TestPrefetchBatchErrorReturned(t *testing.T) {
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		writeBody(t, w, `{"code":401,"message":"bad key","status":"error"}`)
	}, 100)
	if err := c.PrefetchTimeSeries(context.Background(), []string{"A", "B"}, "1day", 40); err == nil {
		t.Fatal("expected error")
	}
}

func TestTimeSeriesBatch(t *testing.T) {
	var hits atomic.Int32
	var sizes []int
	var mu sync.Mutex
	c, _ := newTestClient(t, batchHandler(t, &hits, &sizes, &mu), 100)
	var syms []string
	for i := 0; i < 130; i++ {
		syms = append(syms, "S"+strconv.Itoa(i))
	}
	syms = append(syms, "BAD", "S1")
	res, fails, err := c.TimeSeriesBatch(context.Background(), syms, "5min", 10)
	if err != nil {
		t.Fatal(err)
	}
	if hits.Load() != 2 || c.Stats().Requests != 2 || len(res) != 130 || len(res["S5"].Bars) != 2 {
		t.Fatalf("hits %d sizes %v results %d", hits.Load(), sizes, len(res))
	}
	if !errors.Is(fails["BAD"], ErrNotFound) || len(fails) != 1 {
		t.Fatalf("fails %v", fails)
	}
	// Not cached: a second call hits the API again. One symbol uses the plain shape.
	res, _, err = c.TimeSeriesBatch(context.Background(), []string{"A"}, "5min", 10)
	if err != nil || len(res["A"].Bars) != 2 || hits.Load() != 3 {
		t.Fatalf("single: %v hits %d", err, hits.Load())
	}
	_, fails, err = c.TimeSeriesBatch(context.Background(), []string{"BAD"}, "5min", 10)
	if err != nil || fails["BAD"] == nil {
		t.Fatalf("single error: %v %v", err, fails)
	}
}

func TestTimeSeriesBatchWholeCallError(t *testing.T) {
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		writeBody(t, w, `{"code":401,"message":"bad key","status":"error"}`)
	}, 100)
	if _, _, err := c.TimeSeriesBatch(context.Background(), []string{"A", "B"}, "5min", 10); err == nil {
		t.Fatal("expected error")
	}
}

func TestPressReleases(t *testing.T) {
	var calls atomic.Int32
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		q := r.URL.Query()
		if r.URL.Path != "/press_releases" || q.Get("symbol") != "NVDA" || q.Get("outputsize") != "10" {
			t.Errorf("unexpected request %s", r.URL)
		}
		_, _ = io.WriteString(w, `{"pagination":{"current_page":1,"per_page":10},"press_releases":[
			{"id":"B2","datetime":"2026-12-11T15:07:00Z","title":"Faruqi &amp; Faruqi on NVDA","source":"Faruqi"},
			{"id":"A1","datetime":"2026-12-10T13:00:00Z","title":"Older item","source":"X","body":"<p>long</p>"},
			{"id":"","datetime":"2026-12-10T13:00:00Z","title":"no id"}],"status":"ok"}`)
	}, 100)
	for range 2 {
		got, err := c.PressReleases(context.Background(), "NVDA", 50)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 2 || got[0].ID != "A1" || got[1].Title != "Faruqi & Faruqi on NVDA" || !got[1].PublishedAt.Equal(time.Date(2026, 12, 11, 15, 7, 0, 0, time.UTC)) {
			t.Fatalf("got %+v", got)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("calls = %d, want 2 (press releases are never cached)", calls.Load())
	}
}
