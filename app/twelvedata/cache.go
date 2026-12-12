package twelvedata

import (
	"context"
	"sync"
	"time"
)

const maxCacheEntries = 20000

type cacheEntry struct {
	body    []byte
	err     error
	expires time.Time
}

// cache is a bounded TTL cache; when full the oldest inserted key is dropped.
type cache struct {
	mu      sync.Mutex
	entries map[string]cacheEntry
	order   []string // insertion order, each key once
	now     func() time.Time
}

func newCache(now func() time.Time) *cache {
	return &cache{entries: map[string]cacheEntry{}, now: now}
}

func (c *cache) get(key string) (cacheEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok || !c.now().Before(e.expires) {
		return cacheEntry{}, false
	}
	return e, true
}

func (c *cache) put(key string, e cacheEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.entries[key]; !exists {
		if len(c.order) >= maxCacheEntries {
			delete(c.entries, c.order[0])
			c.order = c.order[1:]
		}
		c.order = append(c.order, key)
	}
	c.entries[key] = e
}

// flight is one in-progress request that identical callers wait on.
type flight struct {
	done chan struct{}
	body []byte
	err  error
}

// flights de-duplicates concurrent identical requests (a tiny singleflight).
type flights struct {
	mu sync.Mutex
	m  map[string]*flight
}

// do runs fn once per key at a time; other callers wait for its result.
// A waiter whose leader was cancelled retries instead of inheriting the cancel.
func (f *flights) do(ctx context.Context, key string, fn func() ([]byte, error)) ([]byte, error) {
	for {
		f.mu.Lock()
		if f.m == nil {
			f.m = map[string]*flight{}
		}
		if fl, ok := f.m[key]; ok {
			f.mu.Unlock()
			select {
			case <-fl.done:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			if fl.err != nil && ctx.Err() == nil && isContextErr(fl.err) {
				continue
			}
			return fl.body, fl.err
		}
		fl := &flight{done: make(chan struct{})}
		f.m[key] = fl
		f.mu.Unlock()

		fl.body, fl.err = fn()
		f.mu.Lock()
		delete(f.m, key)
		f.mu.Unlock()
		close(fl.done)
		return fl.body, fl.err
	}
}

func isContextErr(err error) bool {
	return err == context.Canceled || err == context.DeadlineExceeded
}
