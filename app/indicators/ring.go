package indicators

import "math"

// ring keeps the last cap values and their running sum.
type ring struct {
	buf   []float64
	next  int // slot the next value goes into (also the oldest value once full)
	count int
	sum   float64
	age   int // pushes since the sum was last recomputed from scratch
}

func newRing(size int) *ring { return &ring{buf: make([]float64, size)} }

func (r *ring) full() bool { return r.count == len(r.buf) }

func (r *ring) push(x float64) {
	if r.full() {
		r.sum -= r.buf[r.next]
	} else {
		r.count++
	}
	r.buf[r.next] = x
	r.sum += x
	r.next = (r.next + 1) % len(r.buf)

	// A running sum drifts by a few ulps per update; rebuild it once per lap.
	r.age++
	if r.age >= len(r.buf) {
		r.age = 0
		r.sum = 0
		for _, v := range r.buf[:r.count] {
			r.sum += v
		}
	}
}

// oldest is the value that the next push will evict (valid when full).
func (r *ring) oldest() float64 { return r.buf[r.next] }

func (r *ring) mean() float64 { return r.sum / float64(r.count) }

// stdDev is the population standard deviation of the stored values,
// computed in two passes to avoid cancellation.
func (r *ring) stdDev() float64 {
	mean := r.mean()
	var ss float64
	for _, v := range r.buf[:r.count] {
		d := v - mean
		ss += d * d
	}
	return math.Sqrt(ss / float64(r.count))
}
