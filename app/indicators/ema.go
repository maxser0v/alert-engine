package indicators

// ema is an exponential moving average, alpha = 2/(n+1), seeded with the
// SMA of the first n values (TA-Lib). It is also the building block of macd.
type ema struct {
	n     int
	alpha float64
	seen  int
	sum   float64 // sum of the first n values, used for the seed
	value float64
}

func newEMA(n int) *ema { return &ema{n: n, alpha: 2 / float64(n+1)} }

func (e *ema) ready() bool { return e.seen >= e.n }

// add feeds one value and reports whether the average has a value yet.
func (e *ema) add(x float64) bool {
	e.seen++
	switch {
	case e.seen < e.n:
		e.sum += x
	case e.seen == e.n:
		e.sum += x
		e.value = e.sum / float64(e.n)
	default:
		e.value += e.alpha * (x - e.value)
	}
	return e.ready()
}

func (e *ema) Update(close float64) { e.add(close) }

func (e *ema) Value(output string) (float64, bool) {
	if output != "ema" || !e.ready() {
		return 0, false
	}
	return e.value, true
}
