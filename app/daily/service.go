// Package daily runs rules on closed daily candles: the live worker that
// evaluates each new day's candle, and the backtest that replays past days.
// Both go through the same data loading and condition.Step code.
package daily

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	// The exchange timezone of a symbol is an IANA name; embed the database so
	// it resolves on minimal containers too.
	_ "time/tzdata"

	"alertengine/app/alerts"
	"alertengine/app/condition"
	"alertengine/app/rules"
	"alertengine/app/twelvedata"
)

// MarketData is the part of the Twelve Data client the daily engine uses.
type MarketData interface {
	TimeSeries(ctx context.Context, symbol, interval string, outputsize int) (twelvedata.Series, error)
	Indicator(ctx context.Context, symbol string, ref *condition.IndicatorRef, outputsize int) ([]twelvedata.Point, error)
	Endpoint(ctx context.Context, endpoint, symbol string) (json.RawMessage, error)
	// Prefetch methods fetch many symbols in one batched call and fill the
	// client's cache, so the single-symbol calls above then cost nothing.
	// The outputsize must equal the one the later single calls use.
	PrefetchTimeSeries(ctx context.Context, symbols []string, interval string, outputsize int) error
	PrefetchIndicator(ctx context.Context, symbols []string, ref *condition.IndicatorRef, outputsize int) error
}

// AlertStore is the part of the alerts repository the daily engine uses.
type AlertStore interface {
	Enqueue(alerts.Change)
	LoadRuleStates(ctx context.Context) (map[string]map[string]condition.State, error)
}

// Config wires a Service.
type Config struct {
	Data   MarketData
	Alerts AlertStore
	Logger *slog.Logger
	Now    func() time.Time
	// Poll is how often the worker looks for new closed candles (default 5m).
	Poll time.Duration
}

// Service evaluates daily rules live and replays them for backtests.
type Service struct {
	cfg Config

	mu      sync.Mutex
	rules   map[string]*rules.Rule                // live daily rules by rule ID
	states  map[string]map[string]condition.State // rule ID -> symbol -> state
	meta    map[string]symbolMeta                 // what we learned about a symbol's calendar
	retryAt map[string]time.Time                  // symbol -> earliest next fetch after a miss
	wake    chan struct{}                         // nudges the worker when a rule is added
}

// NewService returns a Service; call Start before adding rules.
func NewService(cfg Config) *Service {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Poll <= 0 {
		cfg.Poll = 5 * time.Minute
	}
	return &Service{
		cfg:     cfg,
		rules:   map[string]*rules.Rule{},
		states:  map[string]map[string]condition.State{},
		meta:    map[string]symbolMeta{},
		retryAt: map[string]time.Time{},
		wake:    make(chan struct{}, 1),
	}
}

// InputError is a failure caused by what the caller asked for (an unknown
// symbol, an indicator the API rejects), so the controller answers 400.
type InputError struct{ Msg string }

func (e *InputError) Error() string { return e.Msg }
