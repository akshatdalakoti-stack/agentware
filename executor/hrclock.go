package executor

import "time"

var monoStart = time.Now()

// monoNanos reads Go's monotonic clock.
func monoNanos() int64 { return int64(time.Since(monoStart)) }

// ClockFloorNanos estimates the cost of one pair of high-resolution clock
// readings. Every timed policy call includes one such pair, so the reported
// overhead per call is inflated by roughly this amount.
func ClockFloorNanos() float64 {
	const n = 100000
	start := hrNanos()
	for i := 0; i < n; i++ {
		a := hrNanos()
		_ = hrNanos() - a
	}
	return float64(hrNanos()-start) / n
}
