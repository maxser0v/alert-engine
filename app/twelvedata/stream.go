package twelvedata

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

const (
	defaultStreamURL  = "wss://ws.twelvedata.com/v1/quotes/price"
	symbolsPerMessage = 100
	heartbeatEvery    = 10 * time.Second
	writeTimeout      = 5 * time.Second
	dialTimeout       = 10 * time.Second
)

// Tick is one real-time price.
type Tick struct {
	Symbol string
	Price  float64
	Time   time.Time
}

// Stream keeps one WebSocket to Twelve Data alive and reports every price.
// It stays disconnected (no credits used) while no symbols are wanted.
type Stream struct {
	apiKey string
	url    string
	onTick func(Tick)
	logger *slog.Logger

	// tunables, fields so tests can shorten them
	minBackoff  time.Duration
	maxBackoff  time.Duration
	idleTimeout time.Duration
	retryEvery  time.Duration // how often refused symbols are asked for again

	writeMu sync.Mutex // serialises writes; always taken before releasing mu

	mu        sync.Mutex
	desired   map[string]struct{}
	conn      *websocket.Conn // non-nil while connected
	lastTick  time.Time
	refused   map[string]struct{} // symbols the server refused (e.g. out of WS credits)
	wake      chan struct{}       // signalled when symbols appear
	closeConn context.CancelFunc
}

// NewStream builds a stream. An empty url means the real endpoint.
func NewStream(apiKey, url string, onTick func(Tick), logger *slog.Logger) *Stream {
	if url == "" {
		url = defaultStreamURL
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Stream{
		apiKey: apiKey, url: url, onTick: onTick, logger: logger,
		minBackoff: 500 * time.Millisecond, maxBackoff: 5 * time.Second, idleTimeout: 30 * time.Second,
		retryEvery: 30 * time.Second,
		desired:    map[string]struct{}{}, refused: map[string]struct{}{}, wake: make(chan struct{}, 1),
	}
}

// Status reports whether the socket is up and when the last price arrived.
func (s *Stream) Status() (connected bool, lastTick time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conn != nil, s.lastTick
}

// SetSymbols replaces the wanted symbol set; while connected it sends the
// difference. Safe before Run and from any goroutine.
func (s *Stream) SetSymbols(symbols []string) {
	next := make(map[string]struct{}, len(symbols))
	for _, sym := range symbols {
		if sym = strings.TrimSpace(sym); sym != "" {
			next[sym] = struct{}{}
		}
	}

	s.mu.Lock()
	var added, removed []string
	for sym := range next {
		if _, ok := s.desired[sym]; !ok {
			added = append(added, sym)
		}
	}
	for sym := range s.desired {
		if _, ok := next[sym]; !ok {
			removed = append(removed, sym)
		}
	}
	s.desired = next
	for _, sym := range removed {
		delete(s.refused, sym)
	}
	conn := s.conn
	if len(next) > 0 && len(added) > 0 {
		select {
		case s.wake <- struct{}{}:
		default:
		}
	}
	if conn != nil && len(next) == 0 && s.closeConn != nil {
		s.closeConn() // nothing to watch: drop the socket to save credits
		s.mu.Unlock()
		return
	}
	if conn == nil || (len(added) == 0 && len(removed) == 0) {
		s.mu.Unlock()
		return
	}
	s.writeMu.Lock()
	s.mu.Unlock()
	defer s.writeMu.Unlock()
	s.send(conn, "unsubscribe", removed)
	s.send(conn, "subscribe", added)
}

// Run connects, reads and reconnects until ctx is done.
func (s *Stream) Run(ctx context.Context) error {
	backoff := s.minBackoff
	for {
		if err := s.waitForSymbols(ctx); err != nil {
			return nil
		}
		gotData, err := s.session(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if s.symbolCount() == 0 {
			backoff = s.minBackoff
			continue
		}
		s.logger.Warn("twelvedata stream disconnected, reconnecting", "err", err, "in", backoff)
		if gotData {
			backoff = s.minBackoff
		}
		if sleepCtx(ctx, backoff) != nil {
			return nil
		}
		if backoff *= 2; backoff > s.maxBackoff {
			backoff = s.maxBackoff
		}
	}
}

func (s *Stream) symbolCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.desired)
}

func (s *Stream) waitForSymbols(ctx context.Context) error {
	for s.symbolCount() == 0 {
		select {
		case <-s.wake:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// session runs one connection until it fails. gotData says whether any
// message arrived, which resets the reconnect backoff.
func (s *Stream) session(ctx context.Context) (gotData bool, err error) {
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()

	dialCtx, dialCancel := context.WithTimeout(sctx, dialTimeout)
	conn, _, err := websocket.Dial(dialCtx, s.dialURL(), nil)
	dialCancel()
	if err != nil {
		return false, errors.New("dial failed: " + s.scrub(err.Error()))
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(4 << 20)

	s.mu.Lock()
	s.conn = conn
	s.closeConn = cancel
	clear(s.refused) // the whole set is subscribed again below
	initial := s.desiredList()
	s.writeMu.Lock()
	s.mu.Unlock()
	s.send(conn, "subscribe", initial)
	s.writeMu.Unlock()

	defer func() {
		s.mu.Lock()
		s.conn, s.closeConn = nil, nil
		s.mu.Unlock()
	}()

	go s.heartbeat(sctx, conn, cancel)
	return s.readLoop(sctx, conn)
}

func (s *Stream) readLoop(ctx context.Context, conn *websocket.Conn) (gotData bool, err error) {
	for {
		rctx, cancel := context.WithTimeout(ctx, s.idleTimeout)
		_, data, err := conn.Read(rctx)
		cancel()
		if err != nil {
			return gotData, errors.New("read failed: " + s.scrub(err.Error()))
		}
		gotData = true
		s.handle(data)
	}
}

func (s *Stream) heartbeat(ctx context.Context, conn *websocket.Conn, stop context.CancelFunc) {
	t := time.NewTicker(heartbeatEvery)
	defer t.Stop()
	retry := time.NewTicker(s.retryEvery)
	defer retry.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.writeMu.Lock()
			err := writeJSON(conn, map[string]any{"action": "heartbeat"})
			s.writeMu.Unlock()
			if err != nil {
				stop()
				return
			}
		case <-retry.C:
			s.retryRefused(conn)
		}
	}
}

// retryRefused asks again for symbols the server refused that are still
// wanted. Slots free up when another connection on the same key goes away,
// e.g. the old process after a kill -9 and restart, and without this the
// refused symbols would only come back on the next reconnect.
func (s *Stream) retryRefused(conn *websocket.Conn) {
	s.mu.Lock()
	var again []string
	for sym := range s.refused {
		if _, ok := s.desired[sym]; ok {
			again = append(again, sym)
		}
	}
	s.writeMu.Lock()
	s.mu.Unlock()
	defer s.writeMu.Unlock()
	if len(again) > 0 {
		s.logger.Info("twelvedata stream retrying refused symbols", "count", len(again))
		s.send(conn, "subscribe", again)
	}
}

type message struct {
	Event     string                    `json:"event"`
	Symbol    string                    `json:"symbol"`
	Timestamp int64                     `json:"timestamp"`
	Price     json.Number               `json:"price"`
	Status    string                    `json:"status"`
	Fails     []struct{ Symbol string } `json:"fails"`
	Success   []struct{ Symbol string } `json:"success"`
}

func (s *Stream) handle(data []byte) {
	var m message
	if err := json.Unmarshal(data, &m); err != nil {
		return
	}
	switch m.Event {
	case "price":
		price, err := m.Price.Float64()
		if err != nil || price <= 0 || m.Symbol == "" {
			return
		}
		now := time.Now()
		s.mu.Lock()
		s.lastTick = now
		s.mu.Unlock()
		s.onTick(Tick{Symbol: m.Symbol, Price: price, Time: tickTime(m.Timestamp, now)})
	case "subscribe-status":
		s.recordSubscribeStatus(m)
	}
}

// send writes subscribe/unsubscribe messages in chunks. Caller holds writeMu.
func (s *Stream) send(conn *websocket.Conn, action string, symbols []string) {
	sort.Strings(symbols)
	for len(symbols) > 0 {
		n := min(len(symbols), symbolsPerMessage)
		msg := map[string]any{"action": action, "params": map[string]string{"symbols": strings.Join(symbols[:n], ",")}}
		if err := writeJSON(conn, msg); err != nil {
			_ = conn.CloseNow() // the read loop notices and reconnects
			return
		}
		symbols = symbols[n:]
	}
}

func writeJSON(conn *websocket.Conn, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
	defer cancel()
	return conn.Write(ctx, websocket.MessageText, data)
}

// desiredList copies the wanted set. Caller holds mu.
func (s *Stream) desiredList() []string {
	out := make([]string, 0, len(s.desired))
	for sym := range s.desired {
		out = append(out, sym)
	}
	return out
}

func (s *Stream) dialURL() string {
	u, err := url.Parse(s.url)
	if err != nil {
		return s.url
	}
	q := u.Query()
	q.Set("apikey", s.apiKey)
	u.RawQuery = q.Encode()
	return u.String()
}

// scrub keeps the API key out of logged errors.
func (s *Stream) scrub(msg string) string {
	if s.apiKey == "" {
		return msg
	}
	return strings.ReplaceAll(msg, s.apiKey, "REDACTED")
}

// tickTime picks the time of a live price. Twelve Data stamps stream prices
// with the start of their minute (every price received at 09:13:28–09:13:34
// carried 09:13:00), so the receive time is the precise one:
//   - inside the provider's minute: the receive time;
//   - up to lateGrace after that minute: the end of that minute, so a price
//     that was in flight at the boundary stays in its own candle;
//   - later than that: the provider's stamp is stale (BCH/USD prices arrived
//     ~90 s behind their stamp), so the receive time again;
//   - before the provider's stamp (our clock is behind): the provider's stamp.
func tickTime(providerUnix int64, received time.Time) time.Time {
	const lateGrace = 2 * time.Second
	received = received.UTC()
	if providerUnix <= 0 {
		return received
	}
	provider := time.Unix(providerUnix, 0).UTC()
	age := received.Sub(provider)
	switch {
	case age < 0:
		return provider
	case age < time.Minute:
		return received
	case age < time.Minute+lateGrace:
		return provider.Add(time.Minute - time.Millisecond)
	default:
		return received
	}
}

// Refused returns, sorted, the symbols the server declined to subscribe,
// typically because the key's WebSocket credits are used up. A symbol leaves
// the list once it is subscribed successfully or no longer wanted.
func (s *Stream) Refused() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.refused))
	for sym := range s.refused {
		out = append(out, sym)
	}
	sort.Strings(out)
	return out
}

// recordSubscribeStatus updates the refused set and logs one line per message.
func (s *Stream) recordSubscribeStatus(m message) {
	s.mu.Lock()
	for _, ok := range m.Success {
		delete(s.refused, ok.Symbol)
	}
	for _, f := range m.Fails {
		if _, wanted := s.desired[f.Symbol]; wanted {
			s.refused[f.Symbol] = struct{}{}
		}
	}
	s.mu.Unlock()
	if len(m.Fails) > 0 {
		s.logger.Warn("twelvedata stream subscribe refused", "count", len(m.Fails), "first", m.Fails[0].Symbol)
	}
}
