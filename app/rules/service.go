package rules

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"alertengine/app/condition"
)

const (
	maxSymbols    = 500
	maxNameLength = 200
)

// ValidationError is a rule the caller must fix; its text says how.
type ValidationError struct{ msg string }

func (e *ValidationError) Error() string { return e.msg }

func invalid(format string, args ...any) error {
	return &ValidationError{msg: fmt.Sprintf(format, args...)}
}

// CreateInput is the body of POST /users/{user_id}/rules.
type CreateInput struct {
	Name      string          `json:"name"`
	Symbols   []string        `json:"symbols"`
	Condition json.RawMessage `json:"condition"`
}

// Service validates rules, stores them and tells the engines about them.
type Service struct {
	repo      *Repository
	listeners []Listener
	logger    *slog.Logger
}

// NewService returns a rules service that notifies listeners of every change.
func NewService(repo *Repository, logger *slog.Logger, listeners ...Listener) *Service {
	return &Service{repo: repo, listeners: listeners, logger: logger}
}

// Load hands every stored rule to the engines. Call once at startup, after
// the engines have started.
func (s *Service) Load(ctx context.Context) error {
	all, err := s.repo.All(ctx)
	if err != nil {
		return err
	}
	loaded := 0
	for _, r := range all {
		if err := compile(r); err != nil {
			// A rule stored by an older version that no longer validates:
			// keep it listed but do not run it.
			s.logger.Warn("stored rule does not compile; skipping", "rule_id", r.ID, "err", err)
			continue
		}
		s.notifyAdded(r)
		loaded++
	}
	s.logger.Info("rules loaded", "count", loaded)
	return nil
}

// Create validates and stores a new rule, then starts running it.
func (s *Service) Create(ctx context.Context, userID string, in CreateInput) (*Rule, error) {
	symbols, err := cleanSymbols(in.Symbols)
	if err != nil {
		return nil, err
	}
	if len(in.Name) > maxNameLength {
		return nil, invalid("name: at most %d characters", maxNameLength)
	}
	if len(in.Condition) == 0 || string(in.Condition) == "null" {
		return nil, invalid(`condition: required, e.g. {"left": {"price": {}}, "op": "gt", "right": {"value": 1.085}}`)
	}
	cond, err := condition.Parse(in.Condition)
	if err != nil {
		return nil, &ValidationError{msg: err.Error()}
	}
	r := &Rule{
		ID:        newID("r_"),
		UserID:    userID,
		Name:      strings.TrimSpace(in.Name),
		Symbols:   symbols,
		Condition: in.Condition,
		Kind:      cond.Kind(),
		CreatedAt: time.Now().UTC(),
		Cond:      cond,
	}
	if err := s.repo.Create(ctx, r); err != nil {
		return nil, err
	}
	s.notifyAdded(r)
	return r, nil
}

// List returns a user's rules, oldest first.
func (s *Service) List(ctx context.Context, userID string) ([]*Rule, error) {
	return s.repo.List(ctx, userID)
}

// Get returns one compiled rule of a user, or ErrNotFound.
func (s *Service) Get(ctx context.Context, userID, ruleID string) (*Rule, error) {
	r, err := s.repo.Get(ctx, userID, ruleID)
	if err != nil {
		return nil, err
	}
	if err := compile(r); err != nil {
		return nil, err
	}
	return r, nil
}

// Delete stops a rule and removes it, or returns ErrNotFound.
func (s *Service) Delete(ctx context.Context, userID, ruleID string) error {
	r, err := s.Get(ctx, userID, ruleID)
	if err != nil {
		return err
	}
	// Stop the engines first so no new alert is produced; the alert writer
	// also refuses alerts for rules that no longer exist.
	for _, l := range s.listeners {
		l.RuleRemoved(r)
	}
	return s.repo.Delete(ctx, userID, ruleID)
}

func (s *Service) notifyAdded(r *Rule) {
	for _, l := range s.listeners {
		l.RuleAdded(r)
	}
}

func compile(r *Rule) error {
	if r.Cond != nil {
		return nil
	}
	cond, err := condition.Parse(r.Condition)
	if err != nil {
		return err
	}
	r.Cond = cond
	r.Kind = cond.Kind()
	return nil
}

var symbolPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9/:._\-]{0,31}$`)

// maxEvalSymbol caps EVAL: symbols. They never reach Twelve Data, so any
// name /eval/ticks accepts (a uuid, a slash, unicode) is allowed here too.
const maxEvalSymbol = 256

func validSymbol(s string) bool {
	if rest, ok := strings.CutPrefix(s, "EVAL:"); ok {
		return rest != "" && len(s) <= maxEvalSymbol && utf8.ValidString(s) &&
			!strings.ContainsFunc(s, unicode.IsControl)
	}
	return symbolPattern.MatchString(s)
}

func cleanSymbols(in []string) ([]string, error) {
	if len(in) == 0 {
		return nil, invalid(`symbols: list at least one symbol, e.g. ["EUR/USD"]`)
	}
	if len(in) > maxSymbols {
		return nil, invalid("symbols: at most %d symbols per rule", maxSymbols)
	}
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for i, s := range in {
		s = strings.TrimSpace(s)
		if !validSymbol(s) {
			return nil, invalid(`symbols[%d]: %q is not a symbol; use a ticker like "AAPL", "EUR/USD" or "BTC/USD" (letters, digits and / : . _ -, at most 32 characters), or "EVAL:<name>" (at most %d bytes)`, i, s, maxEvalSymbol)
		}
		if !strings.HasPrefix(s, "EVAL:") {
			s = strings.ToUpper(s)
		}
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out, nil
}

func newID(prefix string) string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return prefix + hex.EncodeToString(b)
}
