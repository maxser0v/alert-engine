package news

import (
	"context"
	"errors"
	"hash/fnv"
	"slices"
	"sync"
	"time"

	"alertengine/app/alerts"
	"alertengine/app/condition"
	"alertengine/app/rules"
	"alertengine/app/twelvedata"
)

const (
	// pageSize is how many of the newest items one poll reads (the API's
	// maximum; still one credit).
	pageSize = 10
	// maxSeen is how many item IDs a rule remembers per symbol. Polls read
	// only the newest pageSize items, so an ID that has dropped out of this
	// list can never come back.
	maxSeen = 5 * pageSize
	// freshWindow: on a rule's first poll, items published up to this long
	// before the rule was created still count as fresh news.
	freshWindow = 24 * time.Hour
	// pollWorkers bounds symbols fetched in parallel; the client's credit
	// limiter caps the real request rate.
	pollWorkers = 4
)

// roundsPerPoll: the worker runs a round this many times per Poll period,
// so polls of many symbols spread over the period instead of bursting.
const roundsPerPoll = 4

func (s *Service) run(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.Poll / roundsPerPoll)
	defer ticker.Stop()
	for {
		onlyNew := false
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-s.wake:
			onlyNew = true // a rule was added: poll just its unseen symbols now
		}
		s.round(ctx, onlyNew)
	}
}

// job is one symbol to poll and the news rules that watch it.
type job struct {
	symbol string
	rules  []*rules.Rule
}

// round polls the symbols that are due, on a small pool.
func (s *Service) round(ctx context.Context, onlyNew bool) {
	jobs := s.dueJobs(s.cfg.Now(), onlyNew)
	var wg sync.WaitGroup
	slots := make(chan struct{}, pollWorkers)
	for _, j := range jobs {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		slots <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			s.poll(ctx, j)
		}()
	}
	wg.Wait()
}

// dueJobs lists the symbols to poll now: first those with a rule that has
// never seen them, then (unless onlyNew) those polled longest ago, at most
// the credits news may spend in one round. A symbol is not polled again
// within one Poll period.
func (s *Service) dueJobs(now time.Time, onlyNew bool) []job {
	s.mu.Lock()
	defer s.mu.Unlock()
	bySymbol := map[string]*job{}
	fresh := map[string]bool{}
	for _, r := range s.rules {
		for _, symbol := range r.Symbols {
			j := bySymbol[symbol]
			if j == nil {
				j = &job{symbol: symbol}
				bySymbol[symbol] = j
			}
			if !slices.Contains(j.rules, r) {
				j.rules = append(j.rules, r)
			}
			if _, known := s.states[r.ID][symbol]; !known {
				fresh[symbol] = true
			}
		}
	}
	var due []job
	for symbol, j := range bySymbol {
		if fresh[symbol] || (!onlyNew && now.Sub(s.lastPolled[symbol]) >= s.cfg.Poll) {
			due = append(due, *j)
		}
	}
	slices.SortFunc(due, func(a, b job) int {
		if fresh[a.symbol] != fresh[b.symbol] {
			if fresh[a.symbol] {
				return -1
			}
			return 1
		}
		return s.lastPolled[a.symbol].Compare(s.lastPolled[b.symbol])
	})
	budget := max(1, int(float64(s.cfg.CreditsPerMinute)*s.cfg.Poll.Minutes()/roundsPerPoll))
	if len(due) > budget {
		due = due[:budget]
	}
	for _, j := range due {
		s.lastPolled[j.symbol] = now
	}
	return due
}

// poll fetches one symbol's newest items once for all its rules.
func (s *Service) poll(ctx context.Context, j job) {
	items, err := s.cfg.Feed.PressReleases(ctx, j.symbol, pageSize)
	if errors.Is(err, twelvedata.ErrNotFound) {
		items, err = nil, nil // no news for this symbol: the rule simply never fires
	}
	if err != nil {
		if ctx.Err() == nil {
			s.cfg.Logger.Warn("news poll failed", "symbol", j.symbol, "err", err)
		}
		return
	}
	for _, r := range j.rules {
		s.evaluate(r, j.symbol, items)
	}
}

// evaluate runs a rule on every item it has not seen yet, oldest first. Each
// item is its own event: the rule fires for every matching item and re-arms
// right after it. The item IDs go into the rule's state, committed together
// with each alert, so neither a restart nor a repeat poll fires an item twice.
// On the rule's first poll, items published long before it existed are only
// marked as seen.
func (s *Service) evaluate(r *rules.Rule, symbol string, items []twelvedata.PressRelease) {
	s.mu.Lock()
	st, known := s.states[r.ID][symbol]
	s.mu.Unlock()
	st.Prev = slices.Clone(st.Prev) // Step updates Prev in place; keep the stored copy intact
	st.Seen = slices.Clone(st.Seen)

	changed := !known
	freshFrom := r.CreatedAt.Add(-freshWindow)
	for _, item := range items {
		if slices.Contains(st.Seen, item.ID) {
			continue
		}
		changed = true
		st.Seen = append(st.Seen, item.ID)
		if len(st.Seen) > maxSeen {
			st.Seen = st.Seen[len(st.Seen)-maxSeen:]
		}
		if !known && item.PublishedAt.Before(freshFrom) {
			continue
		}
		env := itemEnv{item: item}
		fire, _ := r.Cond.Step(env, &st)
		st.Fired = false
		if item.PublishedAt.After(st.AsOf) {
			st.AsOf = item.PublishedAt
		}
		if fire {
			s.emit(r, symbol, item, r.Cond.Values(env), st)
		}
	}
	if !changed {
		return
	}
	s.cfg.Alerts.Enqueue(alerts.Change{RuleState: &alerts.RuleState{RuleID: r.ID, Symbol: symbol, State: st}})

	s.mu.Lock()
	if s.rules[r.ID] == r { // not removed while we were fetching
		if s.states[r.ID] == nil {
			s.states[r.ID] = map[string]condition.State{}
		}
		s.states[r.ID][symbol] = st
	}
	s.mu.Unlock()
}

// emit queues one alert together with the state that records its item.
func (s *Service) emit(r *rules.Rule, symbol string, item twelvedata.PressRelease, values map[string]float64, st condition.State) {
	s.cfg.Alerts.Enqueue(alerts.Change{
		Alert: &alerts.Alert{
			UserID:      r.UserID,
			RuleID:      r.ID,
			Symbol:      symbol,
			TriggeredAt: triggerTime(item),
			DetectedAt:  s.cfg.Now().UTC(),
			Values:      values,
			News:        &alerts.News{ID: item.ID, Title: item.Title, Source: item.Source, PublishedAt: item.PublishedAt},
		},
		RuleState: &alerts.RuleState{RuleID: r.ID, Symbol: symbol, State: st},
	})
}

// triggerTime is the item's publication time plus a sub-millisecond offset
// derived from its ID. Several releases often share one minute, and the
// alerts table keeps one alert per (rule, symbol, triggered_at); the offset
// keeps them apart and is the same on every poll.
func triggerTime(item twelvedata.PressRelease) time.Time {
	h := fnv.New32a()
	_, _ = h.Write([]byte(item.ID))
	return item.PublishedAt.Add(time.Duration(h.Sum32() % uint32(time.Millisecond)))
}

// itemEnv is the condition Env for one news item. News rules read news
// operands only, so the market-data methods have nothing to return.
type itemEnv struct{ item twelvedata.PressRelease }

func (e itemEnv) Price() (float64, bool)                            { return 0, false }
func (e itemEnv) Indicator(*condition.IndicatorRef) (float64, bool) { return 0, false }
func (e itemEnv) Field(string) (float64, bool)                      { return 0, false }

func (e itemEnv) News() condition.NewsItem {
	return condition.NewsItem{ID: e.item.ID, Title: e.item.Title, Source: e.item.Source, PublishedAt: e.item.PublishedAt}
}
