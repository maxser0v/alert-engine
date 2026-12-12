package indicators

// macd = ema(fast) - ema(slow); signal = ema(signal_period) of the macd
// values; hist = macd - signal. macd exists once the slow EMA does, the
// signal needs signal_period macd values on top of that.
type macd struct {
	fast, slow, signal *ema
	macd               float64
}

func newMACD(fast, slow, signal int) *macd {
	return &macd{fast: newEMA(fast), slow: newEMA(slow), signal: newEMA(signal)}
}

func (m *macd) Update(close float64) {
	fastReady := m.fast.add(close)
	slowReady := m.slow.add(close)
	if fastReady && slowReady {
		m.macd = m.fast.value - m.slow.value
		m.signal.add(m.macd)
	}
}

func (m *macd) Value(output string) (float64, bool) {
	switch output {
	case "macd":
		return m.macd, m.fast.ready() && m.slow.ready()
	case "macd_signal":
		return m.signal.value, m.signal.ready()
	case "macd_hist":
		if !m.signal.ready() {
			return 0, false
		}
		return m.macd - m.signal.value, true
	}
	return 0, false
}
