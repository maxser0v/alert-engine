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
	"maps"
	"slices"
	"time"

	"alertengine/app/condition"
)

const (
	queueSize    = 65536
	maxBatchSize = 5000

	checkpointEvery = time.Second
	walLimitBytes   = 64 << 20 // above this the checkpointer truncates the WAL
	warnEvery       = time.Minute
)

// errStopped is returned to Barrier callers once the writer has finished.
var errStopped = errors.New("alerts writer stopped")

// queued is one item on the writer's queue: either a change or a barrier
// marker. The writer answers a marker after the commit that included it.
type queued struct {
	change  Change
	barrier chan error
}

// Repository stores alerts and evaluation state. Writes go through one
// group-commit writer goroutine, so SQLite sees a single writer doing a few
// large transactions instead of thousands of tiny ones.
type Repository struct {
	db      *sql.DB
	log     *slog.Logger
	queue   chan queued
	stopped chan struct{} // closed when Start has returned

	// Checkpointer settings; tests shrink them.
	checkpointEvery time.Duration
	walLimit        int64
}

// NewRepository returns an alerts repository on db.
func NewRepository(db *sql.DB) *Repository {
	return &Repository{
		db:      db,
		log:     slog.Default().With("component", "alerts"),
		queue:   make(chan queued, queueSize),
		stopped: make(chan struct{}),

		checkpointEvery: checkpointEvery,
		walLimit:        walLimitBytes,
	}
}

// Start runs the group-commit writer until ctx is done, then commits what is
// still queued and returns. It blocks: call it in its own goroutine.
// It also runs the WAL checkpointer, because sqlite.Open turns automatic
// checkpoints off.
func (r *Repository) Start(ctx context.Context) {
	defer close(r.stopped)
	checkpointerDone := make(chan struct{})
	go func() {
		defer close(checkpointerDone)
		r.runCheckpointer(ctx)
	}()
	for {
		select {
		case <-ctx.Done():
			r.flushRemaining()
			<-checkpointerDone
			if err := r.checkpoint("TRUNCATE"); err != nil { // leave a small WAL behind on clean exit
				r.log.Warn("final wal checkpoint failed", "err", err)
			}
			return
		case first := <-r.queue:
			r.commit(r.collect(first))
		}
	}
}

// collect gathers the first item plus everything already queued. Under load
// the queue fills while the previous commit runs, so batches grow by themselves.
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

// Enqueue queues a change for the next commit. It copies everything it
// keeps (State.Prev, Values, Data), so callers may reuse their buffers.
// It blocks while the queue is full and never drops, except after the writer
// has stopped (the process is shutting down), when it logs and drops.
func (r *Repository) Enqueue(c Change) {
	select {
	case r.queue <- queued{change: copyChange(c)}:
	case <-r.stopped:
		r.log.Warn("change dropped: writer already stopped")
	}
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

func copyChange(c Change) Change {
	if c.Alert != nil {
		a := *c.Alert
		a.Values = maps.Clone(a.Values)
		c.Alert = &a
	}
	if c.RuleState != nil {
		s := *c.RuleState
		s.State.Prev = slices.Clone(s.State.Prev)
		c.RuleState = &s
	}
	if c.Symbol != nil {
		s := *c.Symbol
		s.Data = slices.Clone(s.Data)
		c.Symbol = &s
	}
	return c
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

func (r *Repository) write(batch []queued) error {
	tx, err := r.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	stmts, err := prepareStatements(tx)
	if err != nil {
		return err
	}
	defer stmts.close()

	ruleStates := map[[2]string]RuleState{} // last state per (rule, symbol) wins
	symbolStates := map[string]SymbolState{}
	for _, it := range batch {
		c := it.change
		if c.Alert != nil {
			if err := stmts.insertAlert(c.Alert); err != nil {
				return err
			}
		}
		if c.RuleState != nil {
			ruleStates[[2]string{c.RuleState.RuleID, c.RuleState.Symbol}] = *c.RuleState
		}
		if c.Symbol != nil {
			symbolStates[c.Symbol.Symbol] = *c.Symbol
		}
	}
	for _, s := range ruleStates {
		if err := stmts.upsertRuleState(s); err != nil {
			return err
		}
	}
	for _, s := range symbolStates {
		if err := stmts.upsertSymbolState(s); err != nil {
			return err
		}
	}
	return tx.Commit()
}

type statements struct {
	alert, ruleState, symbolState *sql.Stmt
}

func prepareStatements(tx *sql.Tx) (*statements, error) {
	s := &statements{}
	var err error
	// The user comes from the rule row, and no row means the rule was deleted:
	// then nothing is inserted. OR IGNORE drops repeats of (rule, symbol, triggered_at).
	s.alert, err = tx.Prepare(`INSERT OR IGNORE INTO alerts
		(alert_id, user_id, rule_id, symbol, triggered_at, detected_at, vals)
		SELECT ?, user_id, rule_id, ?, ?, ?, ? FROM rules WHERE rule_id = ?`)
	if err != nil {
		return nil, err
	}
	s.ruleState, err = tx.Prepare(`INSERT INTO rule_state (rule_id, symbol, state)
		SELECT ?, ?, ? WHERE EXISTS (SELECT 1 FROM rules WHERE rule_id = ?)
		ON CONFLICT (rule_id, symbol) DO UPDATE SET state = excluded.state`)
	if err != nil {
		s.close()
		return nil, err
	}
	s.symbolState, err = tx.Prepare(`INSERT INTO symbol_state (symbol, data) VALUES (?, ?)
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

func (s *statements) insertAlert(a *Alert) error {
	id := a.ID
	if id == "" {
		var err error
		if id, err = newAlertID(); err != nil {
			return err
		}
	}
	values := a.Values
	if values == nil {
		values = map[string]float64{}
	}
	vals, err := json.Marshal(values)
	if err != nil {
		return fmt.Errorf("alert values: %w", err)
	}
	_, err = s.alert.Exec(id, a.Symbol, a.TriggeredAt.UTC().UnixNano(),
		a.DetectedAt.UTC().UnixNano(), string(vals), a.RuleID)
	return err
}

func (s *statements) upsertRuleState(rs RuleState) error {
	state, err := json.Marshal(rs.State)
	if err != nil {
		return fmt.Errorf("rule state: %w", err)
	}
	_, err = s.ruleState.Exec(rs.RuleID, rs.Symbol, string(state), rs.RuleID)
	return err
}

func (s *statements) upsertSymbolState(ss SymbolState) error {
	_, err := s.symbolState.Exec(ss.Symbol, string(ss.Data))
	return err
}

func newAlertID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "a_" + hex.EncodeToString(b[:]), nil
}

// List returns a user's alerts with detected_at >= since, oldest first.
func (r *Repository) List(ctx context.Context, userID string, since time.Time) ([]Alert, error) {
	rows, err := r.db.QueryContext(ctx,
		`SELECT alert_id, rule_id, symbol, triggered_at, detected_at, vals FROM alerts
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
		)
		if err := rows.Scan(&a.ID, &a.RuleID, &a.Symbol, &triggered, &detected, &vals); err != nil {
			return nil, err
		}
		a.UserID = userID
		a.TriggeredAt = time.Unix(0, triggered).UTC()
		a.DetectedAt = time.Unix(0, detected).UTC()
		if err := json.Unmarshal([]byte(vals), &a.Values); err != nil {
			return nil, fmt.Errorf("alert %s: bad values JSON: %w", a.ID, err)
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

// runCheckpointer moves WAL pages into the main database file every second.
// PASSIVE never blocks writers. If the WAL has grown past walLimit anyway
// (long readers can hold a passive checkpoint back), it truncates it once.
func (r *Repository) runCheckpointer(ctx context.Context) {
	ticker := time.NewTicker(r.checkpointEvery)
	defer ticker.Stop()
	var lastWarn time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			walBytes, err := r.passiveCheckpoint(ctx)
			if err == nil && walBytes > r.walLimit {
				err = r.checkpoint("TRUNCATE")
			}
			if err != nil && ctx.Err() == nil && time.Since(lastWarn) >= warnEvery {
				lastWarn = time.Now()
				r.log.Warn("wal checkpoint failed", "err", err)
			}
		}
	}
}

// passiveCheckpoint runs a PASSIVE checkpoint and returns the WAL size in bytes.
func (r *Repository) passiveCheckpoint(ctx context.Context) (int64, error) {
	var busy, logFrames, checkpointed int64
	err := r.db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(PASSIVE)").Scan(&busy, &logFrames, &checkpointed)
	if err != nil {
		return 0, err
	}
	var pageSize int64
	if err := r.db.QueryRowContext(ctx, "PRAGMA page_size").Scan(&pageSize); err != nil {
		return 0, err
	}
	return logFrames * pageSize, nil
}

// checkpoint runs a blocking checkpoint mode such as TRUNCATE. Callers log the error.
func (r *Repository) checkpoint(mode string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var busy, logFrames, checkpointed int64
	err := r.db.QueryRowContext(ctx, "PRAGMA wal_checkpoint("+mode+")").Scan(&busy, &logFrames, &checkpointed)
	if err == nil && busy != 0 {
		err = errors.New("checkpoint blocked by a reader or writer")
	}
	return err
}
