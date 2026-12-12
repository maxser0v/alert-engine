package indicators

// bbands: middle = SMA(n); upper/lower = middle +/- sd * population std dev
// over the same window.
type bbands struct {
	sd     float64
	window *ring
}

func newBBands(n int, sd float64) *bbands { return &bbands{sd: sd, window: newRing(n)} }

func (b *bbands) Update(close float64) { b.window.push(close) }

func (b *bbands) Value(output string) (float64, bool) {
	if !b.window.full() {
		return 0, false
	}
	middle := b.window.mean()
	switch output {
	case "middle_band":
		return middle, true
	case "upper_band":
		return middle + b.sd*b.window.stdDev(), true
	case "lower_band":
		return middle - b.sd*b.window.stdDev(), true
	}
	return 0, false
}
