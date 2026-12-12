package stream

import (
	"errors"
	"time"
)

// warmRequest asks for the history of one live series.
type warmRequest struct {
	sh     *shard
	symbol string
	ser    *series
	n      int
}

// queueWarm hands a request to the batcher after a pause. It never blocks the
// caller (a shard), so a slow batcher cannot deadlock with its own deliveries.
func (s *Service) queueWarm(r warmRequest, wait time.Duration) {
	time.AfterFunc(wait, func() {
		select {
		case s.warmCh <- r:
		case <-s.stopped:
		}
	})
}

// retryWait is the pause before warm-up retry number attempt (1-based):
// 30 s, 60 s, ... up to 5 min.
func (s *Service) retryWait(attempt int) time.Duration {
	return min(s.warmRetry<<min(attempt-1, 10), max(warmRetryMax, s.warmRetry))
}

// nextBarWait waits for the next interval boundary plus a few seconds:
// Twelve Data publishes a bar shortly after its interval ends.
func nextBarWait(now time.Time, interval time.Duration) time.Duration {
	return now.Truncate(interval).Add(interval + gapSlack).Sub(now)
}

// runWarmBatcher collects warm-up requests for a short window, then fetches
// each interval's symbols with as few /time_series calls as possible.
func (s *Service) runWarmBatcher() {
	for {
		var first warmRequest
		select {
		case first = <-s.warmCh:
		case <-s.stopped:
			return
		}
		pending := map[string][]warmRequest{first.ser.interval: {first}}
		timer := time.NewTimer(s.batchWait)
	collect:
		for len(pending[first.ser.interval]) < maxBatchSymbols {
			select {
			case r := <-s.warmCh:
				pending[r.ser.interval] = append(pending[r.ser.interval], r)
				if len(pending[r.ser.interval]) >= maxBatchSymbols {
					break collect
				}
			case <-timer.C:
				break collect
			case <-s.stopped:
				return
			}
		}
		timer.Stop()
		for interval, reqs := range pending {
			s.fetchGroup(interval, reqs)
		}
	}
}

// fetchGroup fetches one interval's requests, 120 symbols per call, with the
// largest outputsize asked, and delivers each symbol's result to its shard.
func (s *Service) fetchGroup(interval string, reqs []warmRequest) {
	for len(reqs) > 0 {
		chunk := reqs[:min(len(reqs), maxBatchSymbols)]
		reqs = reqs[len(chunk):]
		symbols := make([]string, 0, len(chunk))
		n := 0
		for _, r := range chunk {
			symbols = append(symbols, r.symbol)
			n = max(n, r.n)
		}
		data, perSymbol, err := s.cfg.Warmup.TimeSeriesBatch(s.ctx, symbols, interval, n)
		for _, r := range chunk {
			res := &warmResult{symbol: r.symbol, interval: interval, ser: r.ser, n: r.n}
			switch series, ok := data[r.symbol]; {
			case perSymbol[r.symbol] != nil:
				res.err = perSymbol[r.symbol]
			case err != nil:
				res.err = err
			case !ok:
				res.err = errors.New("no data returned for symbol")
			default:
				res.bars = series.Bars
			}
			s.send(r.sh, msg{kind: msgWarm, arg: res})
		}
	}
}
