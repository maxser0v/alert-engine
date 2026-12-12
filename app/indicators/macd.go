package indicators

// macd follows TA-Lib (what Twelve Data uses): macd = ema(fast) - ema(slow),
// signal = ema(signal_period) of the macd values, hist = macd - signal.
//
// TA-Lib lines the two EMAs up: the fast EMA starts slow-fast closes late, so
// both are seeded on the same close (the fast one with the SMA of the fast
// closes just before it). All three outputs appear together, once the signal
// has its first value: after slow+signal-1 closes.
type macd struct {
	fast, slow, signal *ema
	fastStart          int // closes skipped before the fast EMA starts
	closes             int
	macd               float64
}

func newMACD(fast, slow, signal int) *macd {
	return &macd{fast: newEMA(fast), slow: newEMA(slow), signal: newEMA(signal), fastStart: slow - fast}
}

func (m *macd) Update(close float64) {
	m.closes++
	if m.closes > m.fastStart {
		m.fast.add(close)
	}
	if m.slow.add(close) {
		m.macd = m.fast.value - m.slow.value
		m.signal.add(m.macd)
	}
}

func (m *macd) Value(output string) (float64, bool) {
	if !m.signal.ready() {
		return 0, false
	}
	switch output {
	case "macd":
		return m.macd, true
	case "macd_signal":
		return m.signal.value, true
	case "macd_hist":
		return m.macd - m.signal.value, true
	}
	return 0, false
}
