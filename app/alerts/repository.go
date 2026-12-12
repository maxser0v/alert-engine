package alerts

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"alertengine/app/condition"
)

const (
	queueSize    = 65536
	maxBatchSize = 5000
)

// errStopped is returned to Barrier callers once the writer has finished.
var errStopped = errors.New("alerts writer stopped")

// queued is one item on the writer's queue: a change or a barrier marker.
// Changes are already serialized by Enqueue, so the writer only binds values.
// The writer answers a marker after the commit that included it.
type queued struct {
	alert     *alertRow
	ruleState *ruleStateRow
	symbol    *symbolRow
	barrier   chan error
	group     []queued // changes that must commit together (EnqueueAll)
}

type alertRow struct {
	id, ruleID, symbol  string
	triggered, detected int64 // unix nanoseconds
	vals                string
	news                sql.NullString // the news item behind a news alert, as JSON
}

type ruleStateRow struct{ ruleID, symbol, state string }

type symbolRow struct{ symbol, data string }

// Repository stores alerts and evaluation state. Writes go through one
// group-commit writer goroutine, so SQLite sees a single writer doing a few
// large transactions instead of thousands of tiny ones.
type Repository struct {
	db      *sql.DB
	log     *slog.Logger
	queue   chan queued
	stopped chan struct{} // closed when Start has returned

	// The writer goroutine's own connection and its prepared statements.
	// Only the writer touches them.
	conn  *sql.Conn
	stmts *statements
}

// NewRepository returns an alerts repository on db.
func NewRepository(db *sql.DB) *Repository {
	return &Repository{
		db:      db,
		log:     slog.Default().With("component", "alerts"),
		queue:   make(chan queued, queueSize),
		stopped: make(chan struct{}),
	}
}

// Start runs the group-commit writer until ctx is done, then commits what is
// still queued and returns. It blocks: call it in its own goroutine.
func (r *Repository) Start(ctx context.Context) {
	defer close(r.stopped)
	defer r.closeWriterConn()
	for {
		select {
		case <-ctx.Done():
			r.flushRemaining()
			return
		case first := <-r.queue:
			r.commit(r.collect(first))
		}
	}
}

// collect gathers the first item plus everything already queued. Under load
// the queue fills while the previous commit runs, so batches grow by
// themselves. It never waits for more: a timed window that held deep batches
// back for up to 20 ms made /eval/ticks ~20% slower at 8 clients (each client
// waits for its commit), so it was removed.
func (r *Repository) collect(first queued) []queued {
	batch := []queued{first}
	for len(batch) < maxBatchSize {
		select {
		case it := <-r.queue:
			batch = append(batch, it)
		default:
			return batch
		}
	}
	return batch
}

// flushRemaining commits whatever is left in the queue at shutdown.
func (r *Repository) flushRemaining() {
	for len(r.queue) > 0 {
		select {
		case first := <-r.queue:
			r.commit(r.collect(first))
		default:
			return
		}
	}
}

// Enqueue queues a change for the next commit. Serializing it here, on the
// caller's goroutine, is also the copy: callers may reuse their buffers.
// It blocks while the queue is full and never drops, except after the writer
// has stopped (the process is shutting down), when it logs and drops.
func (r *Repository) Enqueue(c Change) {
	it := r.encode(c)
	select {
	case r.queue <- it:
	case <-r.stopped:
		r.log.Warn("change dropped: writer already stopped")
	}
}

// EnqueueAll queues changes that commit in one transaction, all or none:
// a crash can never keep part of them. /eval/ticks uses it so a request's
// alerts, rule states and symbol snapshots land together.
func (r *Repository) EnqueueAll(changes []Change) {
	if len(changes) == 0 {
		return
	}
	group := make([]queued, len(changes))
	for i, c := range changes {
		group[i] = r.encode(c)
	}
	select {
	case r.queue <- queued{group: group}:
	case <-r.stopped:
		r.log.Warn("changes dropped: writer already stopped", "count", len(changes))
	}
}

// encode turns a change into ready-to-bind values. A value that cannot be
// encoded (NaN or Inf in JSON) is logged at Error: an alert then keeps empty
// values rather than being lost, and a rule state is skipped.
func (r *Repository) encode(c Change) queued {
	var it queued
	if a := c.Alert; a != nil {
		values := a.Values
		if values == nil {
			values = map[string]float64{}
		}
		vals, err := json.Marshal(values)
		if err != nil {
			r.log.Error("alert values not encodable, storing none", "rule_id", a.RuleID, "err", err)
			vals = []byte("{}")
		}
		id := a.ID
		if id == "" {
			id = newAlertID()
		}
		var news sql.NullString
		if a.News != nil {
			if raw, err := json.Marshal(a.News); err != nil {
				r.log.Error("alert news not encodable, storing none", "rule_id", a.RuleID, "err", err)
			} else {
				news = sql.NullString{String: string(raw), Valid: true}
			}
		}
		it.alert = &alertRow{id: id, ruleID: a.RuleID, symbol: a.Symbol,
			triggered: a.TriggeredAt.UTC().UnixNano(), detected: a.DetectedAt.UTC().UnixNano(),
			vals: string(vals), news: news}
	}
	if rs := c.RuleState; rs != nil {
		if state, err := json.Marshal(rs.State); err != nil {
			r.log.Error("rule state not encodable, skipped", "rule_id", rs.RuleID, "symbol", rs.Symbol, "err", err)
		} else {
			it.ruleState = &ruleStateRow{ruleID: rs.RuleID, symbol: rs.Symbol, state: string(state)}
		}
	}
	if s := c.Symbol; s != nil {
		it.symbol = &symbolRow{symbol: s.Symbol, data: string(s.Data)}
	}
	return it
}

// Barrier returns once every change enqueued before the call is committed.
// It returns the commit error if that commit failed.
func (r *Repository) Barrier(ctx context.Context) error {
	done := make(chan error, 1)
	select {
	case r.queue <- queued{barrier: done}:
	case <-ctx.Done():
		return ctx.Err()
	case <-r.stopped:
		return errStopped
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// commit writes a batch in one transaction and answers its barriers.
// A failure is logged and handed to the waiting barriers; the writer goes on.
func (r *Repository) commit(batch []queued) {
	err := r.write(batch)
	if err != nil {
		r.log.Error("commit failed", "items", len(batch), "err", err)
	}
	for _, it := range batch {
		if it.barrier != nil {
			it.barrier <- err // buffered, never blocks
		}
	}
}

// write runs one batch as BEGIN ... COMMIT on the writer's own connection.
func (r *Repository) write(batch []queued) error {
	ctx := context.Background() // the final flush runs after Start's ctx is done
	if err := r.ensureWriterConn(ctx); err != nil {
		return err
	}
	if _, err := r.conn.ExecContext(ctx, "BEGIN"); err != nil {
		r.closeWriterConn() // connection looks broken: reconnect and re-prepare next time
		return err
	}
	if err := r.execBatch(ctx, batch); err != nil {
		if _, rbErr := r.conn.ExecContext(ctx, "ROLLBACK"); rbErr != nil {
			r.closeWriterConn()
		}
		return err
	}
	if _, err := r.conn.ExecContext(ctx, "COMMIT"); err != nil {
		if _, rbErr := r.conn.ExecContext(ctx, "ROLLBACK"); rbErr != nil {
			r.closeWriterConn()
		}
		return err
	}
	return nil
}

func (r *Repository) execBatch(ctx context.Context, batch []queued) error {
	st := r.stmts
	ruleStates := map[[2]string]*ruleStateRow{} // last state per (rule, symbol) wins
	symbolStates := map[string]*symbolRow{}
	var items []queued
	for _, it := range batch {
		if it.group != nil {
			items = append(items, it.group...)
		} else {
			items = append(items, it)
		}
	}
	for _, it := range items {
		if a := it.alert; a != nil {
			// Arguments: id, symbol, triggered, detected, vals, news, rule_id.
			if _, err := st.alert.ExecContext(ctx, a.id, a.symbol, a.triggered, a.detected, a.vals, a.news, a.ruleID); err != nil {
				return err
			}
		}
		if s := it.ruleState; s != nil {
			ruleStates[[2]string{s.ruleID, s.symbol}] = s
		}
		if s := it.symbol; s != nil {
			symbolStates[s.symbol] = s
		}
	}
	for _, s := range ruleStates {
		if _, err := st.ruleState.ExecContext(ctx, s.ruleID, s.symbol, s.state, s.ruleID); err != nil {
			return err
		}
	}
	for _, s := range symbolStates {
		if _, err := st.symbolState.ExecContext(ctx, s.symbol, s.data); err != nil {
			return err
		}
	}
	return nil
}

// ensureWriterConn opens the writer's connection and prepares the statements
// once; they live until the connection breaks or the writer stops.
func (r *Repository) ensureWriterConn(ctx context.Context) error {
	if r.stmts != nil {
		return nil
	}
	conn, err := r.db.Conn(ctx)
	if err != nil {
		return err
	}
	stmts, err := prepareStatements(ctx, conn)
	if err != nil {
		_ = conn.Close()
		return err
	}
	r.conn, r.stmts = conn, stmts
	return nil
}

func (r *Repository) closeWriterConn() {
	if r.stmts != nil {
		r.stmts.close()
		r.stmts = nil
	}
	if r.conn != nil {
		_ = r.conn.Close()
		r.conn = nil
	}
}

type statements struct {
	alert, ruleState, symbolState *sql.Stmt
}

func prepareStatements(ctx context.Context, conn *sql.Conn) (*statements, error) {
	s := &statements{}
	var err error
	// The user comes from the rule row, and no row means the rule was deleted:
	// then nothing is inserted.
	s.alert, err = conn.PrepareContext(ctx, `INSERT INTO alerts
		(alert_id, user_id, rule_id, symbol, triggered_at, detected_at, vals, news)
		SELECT ?, user_id, rule_id, ?, ?, ?, ?, ? FROM rules WHERE rule_id = ?`)
	if err != nil {
		return nil, err
	}
	s.ruleState, err = conn.PrepareContext(ctx, `INSERT INTO rule_state (rule_id, symbol, state)
		SELECT ?, ?, ? WHERE EXISTS (SELECT 1 FROM rules WHERE rule_id = ?)
		ON CONFLICT (rule_id, symbol) DO UPDATE SET state = excluded.state`)
	if err != nil {
		s.close()
		return nil, err
	}
	s.symbolState, err = conn.PrepareContext(ctx, `INSERT INTO symbol_state (symbol, data) VALUES (?, ?)
		ON CONFLICT (symbol) DO UPDATE SET data = excluded.data`)
	if err != nil {
		s.close()
		return nil, err
	}
	return s, nil
}

func (s *statements) close() {
	for _, st := range []*sql.Stmt{s.alert, s.ruleState, s.symbolState} {
		if st != nil {
			_ = st.Close()
		}
	}
}

// newAlertID returns "a_" plus 16 random hex characters. crypto/rand.Read
// never returns an error (Go 1.24+), so there is none to handle.
func newAlertID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "a_" + hex.EncodeToString(b[:])
}

// List returns a user's alerts with detected_at >= since, oldest first.
func (r *Repository) List(ctx context.Context, userID string, since time.Time) ([]Alert, error) {
	rows, err := r.db.QueryContext(ctx,
		`SELECT alert_id, rule_id, symbol, triggered_at, detected_at, vals, news FROM alerts
		 WHERE user_id = ? AND detected_at >= ? ORDER BY detected_at, alert_id`,
		userID, since.UTC().UnixNano())
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	out := []Alert{}
	for rows.Next() {
		var (
			a                   Alert
			triggered, detected int64
			vals                string
			news                sql.NullString
		)
		if err := rows.Scan(&a.ID, &a.RuleID, &a.Symbol, &triggered, &detected, &vals, &news); err != nil {
			return nil, err
		}
		a.UserID = userID
		a.TriggeredAt = time.Unix(0, triggered).UTC()
		a.DetectedAt = time.Unix(0, detected).UTC()
		if err := json.Unmarshal([]byte(vals), &a.Values); err != nil {
			return nil, fmt.Errorf("alert %s: bad values JSON: %w", a.ID, err)
		}
		if news.Valid {
			a.News = &News{}
			if err := json.Unmarshal([]byte(news.String), a.News); err != nil {
				return nil, fmt.Errorf("alert %s: bad news JSON: %w", a.ID, err)
			}
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// LoadRuleStates returns every persisted rule state, keyed by rule ID then symbol.
func (r *Repository) LoadRuleStates(ctx context.Context) (map[string]map[string]condition.State, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT rule_id, symbol, state FROM rule_state`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	out := map[string]map[string]condition.State{}
	for rows.Next() {
		var ruleID, symbol, raw string
		if err := rows.Scan(&ruleID, &symbol, &raw); err != nil {
			return nil, err
		}
		var st condition.State
		if err := json.Unmarshal([]byte(raw), &st); err != nil {
			return nil, fmt.Errorf("rule state %s/%s: %w", ruleID, symbol, err)
		}
		if out[ruleID] == nil {
			out[ruleID] = map[string]condition.State{}
		}
		out[ruleID][symbol] = st
	}
	return out, rows.Err()
}

// LoadSymbolStates returns every persisted symbol snapshot, keyed by symbol.
func (r *Repository) LoadSymbolStates(ctx context.Context) (map[string]json.RawMessage, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT symbol, data FROM symbol_state`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	out := map[string]json.RawMessage{}
	for rows.Next() {
		var symbol, data string
		if err := rows.Scan(&symbol, &data); err != nil {
			return nil, err
		}
		out[symbol] = json.RawMessage(data)
	}
	return out, rows.Err()
}
