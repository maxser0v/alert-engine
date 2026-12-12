package twelvedata

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

type wsMsg struct {
	Action string `json:"action"`
	Params struct {
		Symbols string `json:"symbols"`
	} `json:"params"`
}

// wsServer records client messages per connection. onConn runs for each new
// connection (with its number, from 1) after the first client message.
type wsServer struct {
	srv   *httptest.Server
	msgs  chan wsMsg
	conns atomic.Int32
}

func newWSServer(t *testing.T, onConn func(n int, c *websocket.Conn, ctx context.Context) (keepOpen bool)) *wsServer {
	t.Helper()
	s := &wsServer{msgs: make(chan wsMsg, 100)}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("apikey") != secretKey {
			http.Error(w, "no key", http.StatusUnauthorized)
			return
		}
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		n := int(s.conns.Add(1))
		ctx := r.Context()
		first := true
		for {
			_, data, err := c.Read(ctx)
			if err != nil {
				return
			}
			var m wsMsg
			if err := json.Unmarshal(data, &m); err != nil {
				t.Errorf("bad client message %q: %v", data, err)
				return
			}
			if m.Action == "heartbeat" {
				continue
			}
			s.msgs <- m
			if first {
				first = false
				if onConn != nil && !onConn(n, c, ctx) {
					return
				}
			}
		}
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *wsServer) url() string { return "ws" + strings.TrimPrefix(s.srv.URL, "http") }

func (s *wsServer) next(t *testing.T) wsMsg {
	t.Helper()
	select {
	case m := <-s.msgs:
		return m
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for client message")
		return wsMsg{}
	}
}

func startStream(t *testing.T, url string, onTick func(Tick)) (*Stream, func()) {
	t.Helper()
	st := NewStream(secretKey, url, onTick, slog.New(slog.NewTextHandler(io.Discard, nil)))
	st.minBackoff, st.maxBackoff = 20*time.Millisecond, 100*time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := st.Run(ctx); err != nil {
			t.Error(err)
		}
	}()
	return st, func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("Run did not return after cancel")
		}
	}
}

func TestStreamSubscribesAndDeliversTicks(t *testing.T) {
	srv := newWSServer(t, func(n int, c *websocket.Conn, ctx context.Context) bool {
		if err := c.Write(ctx, websocket.MessageText, []byte(`{"event":"subscribe-status","status":"ok","success":[],"fails":[{"symbol":"X"}]}`)); err != nil {
			return false
		}
		if err := c.Write(ctx, websocket.MessageText, []byte(`{"event":"price","symbol":"BTC/USD","timestamp":1765537200,"price":43000.5}`)); err != nil {
			return false
		}
		if err := c.Write(ctx, websocket.MessageText, []byte(`{"event":"price","symbol":"BTC/USD","timestamp":1765537201,"price":0}`)); err != nil {
			return false
		}
		if err := c.Write(ctx, websocket.MessageText, []byte(`{"event":"price","symbol":"BTC/USD","price":"abc"}`)); err != nil {
			return false
		}
		return true
	})
	ticks := make(chan Tick, 10)
	st, stop := startStream(t, srv.url(), func(tk Tick) { ticks <- tk })
	defer stop()
	st.SetSymbols([]string{"BTC/USD", "EUR/USD"}) // before/after Run start both work

	m := srv.next(t)
	if m.Action != "subscribe" || m.Params.Symbols != "BTC/USD,EUR/USD" {
		t.Fatalf("first message %+v", m)
	}
	tk := <-ticks
	// The provider time is long past (a stale stamp), so the receive time is used (see tickTime).
	if tk.Symbol != "BTC/USD" || tk.Price != 43000.5 || time.Since(tk.Time) > time.Minute {
		t.Fatalf("tick %+v", tk)
	}
	select {
	case extra := <-ticks:
		t.Fatalf("bad tick delivered: %+v", extra)
	case <-time.After(100 * time.Millisecond):
	}
	if ok, last := st.Status(); !ok || last.IsZero() {
		t.Fatalf("status %v %v", ok, last)
	}
}

func TestStreamIdleWithoutSymbols(t *testing.T) {
	srv := newWSServer(t, nil)
	_, stop := startStream(t, srv.url(), func(Tick) {})
	defer stop()
	time.Sleep(150 * time.Millisecond)
	if srv.conns.Load() != 0 {
		t.Fatal("connected without symbols")
	}
}

func TestStreamReconnectsAndResubscribes(t *testing.T) {
	srv := newWSServer(t, func(n int, c *websocket.Conn, ctx context.Context) bool {
		return n > 1 // drop the first connection right after its subscribe
	})
	st, stop := startStream(t, srv.url(), func(Tick) {})
	defer stop()
	st.SetSymbols([]string{"AAPL"})
	for i := 0; i < 2; i++ {
		if m := srv.next(t); m.Action != "subscribe" || m.Params.Symbols != "AAPL" {
			t.Fatalf("connection %d: %+v", i+1, m)
		}
	}
	if srv.conns.Load() != 2 {
		t.Fatalf("conns %d", srv.conns.Load())
	}
}

func TestStreamSetSymbolsSendsDiff(t *testing.T) {
	srv := newWSServer(t, nil)
	st, stop := startStream(t, srv.url(), func(Tick) {})
	defer stop()
	st.SetSymbols([]string{"AAPL", "EUR/USD"})
	srv.next(t) // initial subscribe
	waitConnected(t, st)

	st.SetSymbols([]string{"AAPL", "MSFT"})
	got := map[string]string{}
	for i := 0; i < 2; i++ {
		m := srv.next(t)
		got[m.Action] = m.Params.Symbols
	}
	if got["subscribe"] != "MSFT" || got["unsubscribe"] != "EUR/USD" {
		t.Fatalf("diff %v", got)
	}
}

func TestStreamChunksLargeSubscribe(t *testing.T) {
	srv := newWSServer(t, nil)
	st, stop := startStream(t, srv.url(), func(Tick) {})
	defer stop()
	var syms []string
	for i := 0; i < 150; i++ {
		syms = append(syms, "S"+string(rune('A'+i/26))+string(rune('a'+i%26)))
	}
	st.SetSymbols(syms)
	a, b := srv.next(t), srv.next(t)
	if n := len(strings.Split(a.Params.Symbols, ",")); n != 100 {
		t.Fatalf("first chunk %d", n)
	}
	if n := len(strings.Split(b.Params.Symbols, ",")); n != 50 {
		t.Fatalf("second chunk %d", n)
	}
}

func waitConnected(t *testing.T, st *Stream) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if ok, _ := st.Status(); ok {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("never connected")
}

func TestTickTimeUsesReceiveTimeInsideProviderMinute(t *testing.T) {
	minute := time.Date(2026, 12, 12, 9, 13, 0, 0, time.UTC)
	tests := []struct {
		name     string
		received time.Time
		want     time.Time
	}{
		{"inside the minute", minute.Add(28337 * time.Millisecond), minute.Add(28337 * time.Millisecond)},
		{"clock behind provider", minute.Add(-2 * time.Second), minute},
		{"just after the minute", minute.Add(61 * time.Second), minute.Add(time.Minute - time.Millisecond)},
		{"stale provider stamp", minute.Add(92 * time.Second), minute.Add(92 * time.Second)},
	}
	for _, tt := range tests {
		if got := tickTime(minute.Unix(), tt.received); !got.Equal(tt.want) {
			t.Errorf("%s: got %s, want %s", tt.name, got, tt.want)
		}
	}
	if got := tickTime(0, minute); !got.Equal(minute) {
		t.Errorf("no provider time: got %s", got)
	}
}

func TestStreamTracksRefusedSymbols(t *testing.T) {
	srv := newWSServer(t, func(n int, c *websocket.Conn, ctx context.Context) bool {
		msg := `{"event":"subscribe-status","status":"error","success":[{"symbol":"AAPL"}],"fails":[{"symbol":"EUR/SOS","message":"no credits"},{"symbol":"ABC","message":"no credits"}]}`
		return c.Write(ctx, websocket.MessageText, []byte(msg)) == nil
	})
	st, stop := startStream(t, srv.url(), func(Tick) {})
	defer stop()
	st.SetSymbols([]string{"AAPL", "EUR/SOS", "ABC"})
	srv.next(t)
	deadline := time.Now().Add(5 * time.Second)
	for len(st.Refused()) != 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := strings.Join(st.Refused(), ","); got != "ABC,EUR/SOS" {
		t.Fatalf("refused %q", got)
	}
	st.SetSymbols([]string{"AAPL", "ABC"}) // EUR/SOS no longer wanted
	if got := strings.Join(st.Refused(), ","); got != "ABC" {
		t.Fatalf("refused after unsubscribe %q", got)
	}
}

func TestStreamRetriesRefusedSymbols(t *testing.T) {
	srv := newWSServer(t, func(n int, c *websocket.Conn, ctx context.Context) bool {
		msg := `{"event":"subscribe-status","status":"error","success":[],"fails":[{"symbol":"EUR/USD","message":"no credits"}]}`
		return c.Write(ctx, websocket.MessageText, []byte(msg)) == nil
	})
	st := NewStream(secretKey, srv.url(), func(Tick) {}, nil)
	st.retryEvery = 50 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = st.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	st.SetSymbols([]string{"EUR/USD"})
	if m := srv.next(t); m.Action != "subscribe" {
		t.Fatalf("first message %+v", m)
	}
	// Refused; without a reconnect the client must ask again by itself.
	if m := srv.next(t); m.Action != "subscribe" || m.Params.Symbols != "EUR/USD" {
		t.Fatalf("retry message %+v", m)
	}
}
