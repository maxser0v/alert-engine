package indicators

// sma is the mean of the last n closes.
type sma struct{ window *ring }

func newSMA(n int) *sma { return &sma{window: newRing(n)} }

func (s *sma) Update(close float64) { s.window.push(close) }

func (s *sma) Value(output string) (float64, bool) {
	if output != "sma" || !s.window.full() {
		return 0, false
	}
	return s.window.mean(), true
}
