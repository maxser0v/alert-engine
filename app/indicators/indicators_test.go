package indicators

import (
	"encoding/json"
	"math"
	"os"
	"sort"
	"testing"
)

func mustNew(t *testing.T, name string, params map[string]string) Indicator {
	t.Helper()
	ind, err := New(name, params)
	if err != nil {
		t.Fatalf("New(%s): %v", name, err)
	}
	return ind
}

func feed(ind Indicator, closes ...float64) {
	for _, c := range closes {
		ind.Update(c)
	}
}

func want(t *testing.T, ind Indicator, output string, expected float64) {
	t.Helper()
	got, ok := ind.Value(output)
	if !ok {
		t.Fatalf("%s: no value", output)
	}
	if math.Abs(got-expected) > 1e-9*math.Max(1, math.Abs(expected)) {
		t.Fatalf("%s = %v, want %v", output, got, expected)
	}
}

func wantNone(t *testing.T, ind Indicator, output string) {
	t.Helper()
	if v, ok := ind.Value(output); ok {
		t.Fatalf("%s = %v, want no value yet", output, v)
	}
}

func TestSMA(t *testing.T) {
	ind := mustNew(t, "sma", map[string]string{"time_period": "5"})
	feed(ind, 1, 2, 3, 4)
	wantNone(t, ind, "sma")
	feed(ind, 5)
	want(t, ind, "sma", 3)
	feed(ind, 6) // window 2..6
	want(t, ind, "sma", 4)
	wantNone(t, ind, "bogus")
}

func TestSMANoDrift(t *testing.T) {
	ind := mustNew(t, "sma", map[string]string{"time_period": "7"})
	for i := 0; i < 100000; i++ {
		ind.Update(1e6 + float64(i%13)*0.1)
	}
	// last 7 values: i = 99993..99999
	var sum float64
	for i := 99993; i < 100000; i++ {
		sum += 1e6 + float64(i%13)*0.1
	}
	want(t, ind, "sma", sum/7)
}

func TestEMASeedAndStep(t *testing.T) {
	ind := mustNew(t, "ema", map[string]string{"time_period": "3"})
	feed(ind, 2, 4)
	wantNone(t, ind, "ema")
	feed(ind, 6) // seed = SMA(2,4,6) = 4
	want(t, ind, "ema", 4)
	feed(ind, 10) // alpha 0.5: 4 + 0.5*(10-4) = 7
	want(t, ind, "ema", 7)
}

// Wilder's classic 14-period RSI example data (StockCharts).
var wilderCloses = []float64{
	44.34, 44.09, 44.15, 43.61, 44.33, 44.83, 45.10, 45.42, 45.84, 46.08,
	45.89, 46.03, 45.61, 46.28, 46.28, 46.00, 46.03, 46.41, 46.22, 45.64,
}

func TestRSIWilderExample(t *testing.T) {
	ind := mustNew(t, "rsi", map[string]string{"time_period": "14"})
	feed(ind, wilderCloses[:14]...) // 13 changes: not enough
	wantNone(t, ind, "rsi")
	feed(ind, wilderCloses[14]) // 14 changes
	got, ok := ind.Value("rsi")
	if !ok || math.Abs(got-70.46) > 0.1 {
		t.Fatalf("first RSI = %v (%v), want about 70.46", got, ok)
	}
	// Second value uses Wilder smoothing; StockCharts shows 66.25 to 66.4.
	ind.Update(wilderCloses[15])
	got, _ = ind.Value("rsi")
	if math.Abs(got-66.3) > 0.2 {
		t.Fatalf("second RSI = %v, want about 66.3", got)
	}
}

func TestRSIHandChecked(t *testing.T) {
	ind := mustNew(t, "rsi", map[string]string{"time_period": "2"})
	feed(ind, 10, 12, 11) // changes +2, -1: avgGain 1, avgLoss 0.5, RS 2
	want(t, ind, "rsi", 100-100/3.0)
	ind.Update(13) // +2: avgGain (1+2)/2=1.5, avgLoss 0.25, RS 6
	want(t, ind, "rsi", 100-100/7.0)
}

func TestRSIEdges(t *testing.T) {
	up := mustNew(t, "rsi", map[string]string{"time_period": "2"})
	feed(up, 1, 2, 3)
	want(t, up, "rsi", 100)
	flat := mustNew(t, "rsi", map[string]string{"time_period": "2"})
	feed(flat, 5, 5, 5)
	want(t, flat, "rsi", 0) // TA-Lib: no movement at all is 0, not 50
}

func TestROC(t *testing.T) {
	ind := mustNew(t, "roc", map[string]string{"time_period": "3"})
	feed(ind, 100, 101, 102)
	wantNone(t, ind, "roc")
	feed(ind, 110)
	want(t, ind, "roc", 10)
	feed(ind, 90.9) // vs 101
	want(t, ind, "roc", (90.9/101-1)*100)
}

func TestMACD(t *testing.T) {
	ind := mustNew(t, "macd", map[string]string{"fast_period": "2", "slow_period": "3", "signal_period": "2"})
	feed(ind, 1, 2, 3)
	// TA-Lib lines the EMAs up: slow seed (1+2+3)/3=2, fast starts one close
	// late with seed (2+3)/2=2.5, macd 0.5; no output until the signal exists.
	for _, out := range []string{"macd", "macd_signal", "macd_hist"} {
		wantNone(t, ind, out)
	}
	feed(ind, 6)
	// fast 2.5+2/3*3.5, slow 2+0.5*4=4 ; signal seed = mean of the two macd values
	macd2 := 2.5 + 2.0/3*3.5 - 4
	want(t, ind, "macd", macd2)
	want(t, ind, "macd_signal", (0.5+macd2)/2)
	want(t, ind, "macd_hist", macd2-(0.5+macd2)/2)
}

// TestMACDDefaultsStartAtTALibLookback: with 12/26/9 the first output is on
// close 34 (lookback 33), the fast EMA seeded on closes 15..26.
func TestMACDDefaultsStartAtTALibLookback(t *testing.T) {
	ind := mustNew(t, "macd", map[string]string{"fast_period": "12", "slow_period": "26", "signal_period": "9"})
	closes := make([]float64, 40)
	for i := range closes {
		closes[i] = 100 + float64((i*7)%11) - float64(i%3)
	}
	for i, c := range closes {
		ind.Update(c)
		if _, ok := ind.Value("macd"); ok != (i >= 33) {
			t.Fatalf("close %d: macd ready = %v", i+1, ok)
		}
	}
	// Reference computed the TA-Lib way.
	emaFrom := func(xs []float64, n, start int) []float64 { // value at index start+n-1 onwards
		out := make([]float64, len(xs))
		sum := 0.0
		for i := start; i < start+n; i++ {
			sum += xs[i]
		}
		out[start+n-1] = sum / float64(n)
		k := 2 / float64(n+1)
		for i := start + n; i < len(xs); i++ {
			out[i] = out[i-1] + k*(xs[i]-out[i-1])
		}
		return out
	}
	fast, slow := emaFrom(closes, 12, 14), emaFrom(closes, 26, 0)
	line := make([]float64, len(closes))
	for i := 25; i < len(closes); i++ {
		line[i] = fast[i] - slow[i]
	}
	signal := emaFrom(line, 9, 25)
	want(t, ind, "macd", line[39])
	want(t, ind, "macd_signal", signal[39])
	want(t, ind, "macd_hist", line[39]-signal[39])
}

func TestBBands(t *testing.T) {
	ind := mustNew(t, "bbands", map[string]string{"time_period": "4", "sd": "2", "ma_type": "SMA"})
	feed(ind, 2, 4, 4, 6)
	// mean 4, population variance (4+0+0+4)/4 = 2
	std := math.Sqrt(2)
	want(t, ind, "middle_band", 4)
	want(t, ind, "upper_band", 4+2*std)
	want(t, ind, "lower_band", 4-2*std)
	wantNone(t, ind, "sma")
}

func TestNewRejectsBadInput(t *testing.T) {
	bad := []struct {
		name   string
		params map[string]string
	}{
		{"nope", nil},
		{"rsi", map[string]string{"bogus": "1"}},
		{"rsi", map[string]string{"time_period": "0"}},
		{"rsi", map[string]string{"time_period": "x"}},
		{"bbands", map[string]string{"sd": "-1"}},
	}
	for _, c := range bad {
		if _, err := New(c.name, c.params); err == nil {
			t.Errorf("New(%s, %v): want error", c.name, c.params)
		}
	}
	if _, err := New("rsi", map[string]string{"time_period": "14", "series_type": "close"}); err != nil {
		t.Errorf("series_type should be accepted: %v", err)
	}
}

func TestWarmupBars(t *testing.T) {
	cases := []struct {
		name   string
		params map[string]string
		want   int
	}{
		{"sma", map[string]string{"time_period": "20"}, 20},
		{"bbands", map[string]string{"time_period": "20"}, 20},
		{"roc", map[string]string{"time_period": "9"}, 10},
		{"ema", map[string]string{"time_period": "9"}, 100},
		{"rsi", map[string]string{"time_period": "14"}, 140},
		{"rsi", map[string]string{"time_period": "1000"}, 5000},
		{"macd", nil, 350},
		{"macd", map[string]string{"slow_period": "5", "signal_period": "5"}, 200},
	}
	for _, c := range cases {
		if got := WarmupBars(c.name, c.params); got != c.want {
			t.Errorf("WarmupBars(%s, %v) = %d, want %d", c.name, c.params, got, c.want)
		}
	}
}

// TestAgainstTwelveData feeds the daily closes from the public eval data and
// compares with the API's own sma_20 and rsi_14.
func TestAgainstTwelveData(t *testing.T) {
	raw, err := os.ReadFile("../../evals/public_candles.json")
	if err != nil {
		t.Skipf("no eval data: %v", err)
	}
	var file struct {
		Candles map[string][]struct {
			Date  string  `json:"date"`
			Close float64 `json:"close"`
			RSI   float64 `json:"rsi_14"`
			SMA   float64 `json:"sma_20"`
		} `json:"candles"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	symbols := make([]string, 0, len(file.Candles))
	for s := range file.Candles {
		symbols = append(symbols, s)
	}
	sort.Strings(symbols)

	var maxSMA, maxRSI float64
	for _, sym := range symbols {
		rows := file.Candles[sym]
		sort.Slice(rows, func(i, j int) bool { return rows[i].Date < rows[j].Date })
		sma := mustNew(t, "sma", map[string]string{"time_period": "20"})
		rsi := mustNew(t, "rsi", map[string]string{"time_period": "14"})
		for i, r := range rows {
			sma.Update(r.Close)
			rsi.Update(r.Close)
			if got, ok := sma.Value("sma"); ok {
				e := math.Abs(got-r.SMA) / math.Abs(r.SMA)
				maxSMA = math.Max(maxSMA, e)
				if e > 1e-5 { // the API rounds to ~6 significant digits
					t.Errorf("%s %s sma = %v, api %v", sym, r.Date, got, r.SMA)
				}
			}
			// The rows start mid-history, so our seed differs from the API's
			// and the gap shrinks by (13/14) per row; judge only the last rows.
			if got, ok := rsi.Value("rsi"); ok && i >= len(rows)-6 {
				e := math.Abs(got-r.RSI) / r.RSI
				maxRSI = math.Max(maxRSI, e)
				if e > 0.03 {
					t.Errorf("%s %s rsi = %v, api %v", sym, r.Date, got, r.RSI)
				}
			}
		}
	}
	t.Logf("max relative error: sma_20 %.2e, rsi_14 (last 6 rows) %.2e", maxSMA, maxRSI)
}

func benchIndicator(b *testing.B, name string) {
	ind, err := New(name, map[string]string{})
	if err != nil {
		b.Fatal(err)
	}
	outputs := map[string]string{"sma": "sma", "ema": "ema", "rsi": "rsi", "roc": "roc", "macd": "macd_signal", "bbands": "upper_band"}
	out := outputs[name]
	for i := 0; i < 500; i++ {
		ind.Update(100 + float64(i%17))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ind.Update(100 + float64(i%17))
		ind.Value(out)
	}
}

func BenchmarkSMA(b *testing.B)    { benchIndicator(b, "sma") }
func BenchmarkEMA(b *testing.B)    { benchIndicator(b, "ema") }
func BenchmarkRSI(b *testing.B)    { benchIndicator(b, "rsi") }
func BenchmarkROC(b *testing.B)    { benchIndicator(b, "roc") }
func BenchmarkMACD(b *testing.B)   { benchIndicator(b, "macd") }
func BenchmarkBBands(b *testing.B) { benchIndicator(b, "bbands") }
