// Package news runs news rules: it polls each symbol's press releases (the
// API's news feed) and fires a rule once for every new item that matches it.
package news

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"alertengine/app/alerts"
	"alertengine/app/condition"
	"alertengine/app/rules"
	"alertengine/app/twelvedata"
)

// Feed is the part of the Twelve Data client the news engine uses.
type Feed interface {
	PressReleases(ctx context.Context, symbol string, limit int) ([]twelvedata.PressRelease, error)
}

// AlertStore is the part of the alerts repository the news engine uses.
type AlertStore interface {
	Enqueue(alerts.Change)
	LoadRuleStates(ctx context.Context) (map[string]map[string]condition.State, error)
}

// Config wires a Service.
type Config struct {
	Feed   Feed
	Alerts AlertStore
	Logger *slog.Logger
	Now    func() time.Time
	// Poll is how often each symbol is checked for news (default 2m).
	Poll time.Duration
	// CreditsPerMinute caps the credits news polling spends (default 60).
	// With more symbols than that allows, each is polled less often.
	CreditsPerMinute int
}

// Service keeps the live news rules and their per-symbol state.
type Service struct {
	cfg Config

	mu         sync.Mutex
	rules      map[string]*rules.Rule                // live news rules by rule ID
	states     map[string]map[string]condition.State // rule ID -> symbol -> state
	lastPolled map[string]time.Time                  // symbol -> last fetch attempt
	wake       chan struct{}                         // nudges the worker when a rule is added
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
		cfg.Poll = 2 * time.Minute
	}
	if cfg.CreditsPerMinute <= 0 {
		cfg.CreditsPerMinute = 60
	}
	return &Service{
		cfg:        cfg,
		rules:      map[string]*rules.Rule{},
		states:     map[string]map[string]condition.State{},
		lastPolled: map[string]time.Time{},
		wake:       make(chan struct{}, 1),
	}
}

// Start loads the persisted rule states and starts the worker. It returns
// after startup; call it before rules are added.
func (s *Service) Start(ctx context.Context) error {
	loaded, err := s.cfg.Alerts.LoadRuleStates(ctx)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.states = loaded
	s.mu.Unlock()
	go s.run(ctx)
	return nil
}

// RuleAdded starts running a news rule; its symbols are polled right away.
func (s *Service) RuleAdded(r *rules.Rule) {
	if r.Kind != condition.KindNews || r.Cond == nil {
		return
	}
	s.mu.Lock()
	s.rules[r.ID] = r
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default: // a round is already pending
	}
}

// RuleRemoved stops running a rule and forgets its state.
func (s *Service) RuleRemoved(r *rules.Rule) {
	s.mu.Lock()
	delete(s.rules, r.ID)
	delete(s.states, r.ID)
	s.mu.Unlock()
}
