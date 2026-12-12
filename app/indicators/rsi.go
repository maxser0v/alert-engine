package indicators

// rsi is Wilder's relative strength index. The first average gain/loss is
// the simple mean of the first n changes (n+1 closes); after that
// avg = (prev*(n-1) + current) / n.
type rsi struct {
	n        int
	prev     float64
	closes   int // closes seen
	gainSum  float64
	lossSum  float64
	avgGain  float64
	avgLoss  float64
	hasValue bool
}

func newRSI(n int) *rsi { return &rsi{n: n} }

func (r *rsi) Update(close float64) {
	r.closes++
	if r.closes == 1 {
		r.prev = close
		return
	}
	gain, loss := 0.0, 0.0
	if change := close - r.prev; change > 0 {
		gain = change
	} else {
		loss = -change
	}
	r.prev = close

	nf := float64(r.n)
	switch {
	case r.closes-1 < r.n: // still collecting the first n changes
		r.gainSum += gain
		r.lossSum += loss
	case r.closes-1 == r.n:
		r.avgGain = (r.gainSum + gain) / nf
		r.avgLoss = (r.lossSum + loss) / nf
		r.hasValue = true
	default:
		r.avgGain = (r.avgGain*(nf-1) + gain) / nf
		r.avgLoss = (r.avgLoss*(nf-1) + loss) / nf
	}
}

func (r *rsi) Value(output string) (float64, bool) {
	if output != "rsi" || !r.hasValue {
		return 0, false
	}
	// As TA-Lib: 100·gain/(gain+loss), and 0 when both are (near) zero, so a
	// flat price gives 0, not 50.
	total := r.avgGain + r.avgLoss
	if total > -1e-8 && total < 1e-8 {
		return 0, true
	}
	return 100 * r.avgGain / total, true
}
