package stream

import (
	"context"
	"time"
)

// Feed is the live price source (the Twelve Data WebSocket).
type Feed interface {
	SetSymbols([]string)
	Run(ctx context.Context) error
}

// RunWorker keeps the feed subscribed to exactly the symbols that have
// stream rules, and runs it until ctx is done.
func RunWorker(ctx context.Context, svc *Service, feed Feed) error {
	svc.OnSymbolsChanged(func() { feed.SetSymbols(svc.LiveSymbols()) })
	feed.SetSymbols(svc.LiveSymbols())
	return feed.Run(ctx)
}

// PollEvery is how often RunPoller fetches prices for symbols the WebSocket
// cannot take. With up to 120 symbols per credit, 120 polled symbols cost
// 6 credits a minute.
const PollEvery = 10 * time.Second

// PriceSource fetches the latest prices of many symbols at once (REST /price).
type PriceSource interface {
	Prices(ctx context.Context, symbols []string) (map[string]float64, error)
}

// RunPoller covers the symbols the WebSocket does not deliver: those over
// the key's symbol cap, plus any the server refused (extra, may be nil).
// Every PollEvery it fetches their prices and pushes them as ticks through
// the same shards as WebSocket prices. A tick's Minute is the minute it was
// fetched in, the same as the WebSocket stamps a price.
func RunPoller(ctx context.Context, svc *Service, src PriceSource, extra func() []string, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		symbols := svc.OverflowSymbols()
		if extra != nil {
			symbols = append(symbols, extra()...)
		}
		if len(symbols) == 0 {
			continue
		}
		prices, err := src.Prices(ctx, symbols)
		if err != nil && ctx.Err() == nil {
			svc.cfg.Logger.Warn("polling prices failed", "symbols", len(symbols), "err", err)
		}
		now := svc.cfg.Now().UTC()
		for sym, price := range prices {
			svc.Push(Tick{Symbol: sym, Price: price, Time: now, Minute: now.Truncate(time.Minute)})
		}
	}
}
