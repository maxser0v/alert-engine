package twelvedata

import "context"

type backgroundKey struct{}

// Background marks ctx as background work (daily refresh, warm-up). It may
// use only the credits left after the share reserved for user requests, so
// a user's backtest never waits a minute behind a bulk refresh.
func Background(ctx context.Context) context.Context {
	return context.WithValue(ctx, backgroundKey{}, true)
}

func isBackground(ctx context.Context) bool {
	b, _ := ctx.Value(backgroundKey{}).(bool)
	return b
}

// ReserveForRequests keeps n credits of every minute for user requests
// (calls whose context is not marked with Background).
func (c *Client) ReserveForRequests(n int) {
	c.limit.mu.Lock()
	defer c.limit.mu.Unlock()
	c.limit.reserved = max(0, min(n, c.limit.perMinute-1))
}
