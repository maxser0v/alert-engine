package stream

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// BenchmarkPush: 1000 rules over 100 symbols; reports ticks per second.
func BenchmarkPush(b *testing.B) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc := NewService(Config{Alerts: newFakeStore(), SnapshotEvery: time.Hour})
	if err := svc.Start(ctx); err != nil {
		b.Fatal(err)
	}
	symbols := make([]string, 100)
	for i := range symbols {
		symbols[i] = fmt.Sprintf("SYM%03d", i)
	}
	for i := 0; i < 1000; i++ {
		sym := symbols[i%len(symbols)]
		cond := cmp(priceOp, "crosses_above", val(100+float64(i%7)))
		switch i % 3 {
		case 1:
			cond = cmp(priceOp, "gt", smaOp("1min", 5))
		case 2:
			cond = `{"all":[` + cmp(priceOp, "gt", val(99)) + `,` + cmp(priceOp, "lt", smaOp("5min", 3)) + `]}`
		}
		svc.RuleAdded(mkRule(b, fmt.Sprintf("r%d", i), "u", []string{sym}, cond))
	}
	b.ResetTimer()
	start := time.Now()
	for i := 0; i < b.N; i++ {
		sym := symbols[i%len(symbols)]
		step := time.Duration(i/len(symbols)) * 500 * time.Millisecond
		svc.Push(Tick{Symbol: sym, Price: 100 + float64((i*7)%13)/2, Time: t0.Add(step)})
	}
	svc.sync()
	b.ReportMetric(float64(b.N)/time.Since(start).Seconds(), "ticks/s")
}
