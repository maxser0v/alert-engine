package indicators

// roc is the rate of change: (close / close_n_ago - 1) * 100.
type roc struct {
	n      int
	window *ring // n+1 closes, so the oldest one is n bars back
	last   float64
}

func newROC(n int) *roc { return &roc{n: n, window: newRing(n + 1)} }

func (r *roc) Update(close float64) {
	r.window.push(close)
	r.last = close
}

func (r *roc) Value(output string) (float64, bool) {
	if output != "roc" || !r.window.full() {
		return 0, false
	}
	// After a push into a full ring the oldest value sits at next.
	base := r.window.oldest()
	if base == 0 {
		return 0, false
	}
	return (r.last/base - 1) * 100, true
}
