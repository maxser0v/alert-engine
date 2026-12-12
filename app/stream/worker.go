package stream

import "context"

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
