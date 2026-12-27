// Package ratelimit provides lock-free request admission and blocking
// bandwidth limits for concurrent transfers.
//
// Limiter implements the generic cell rate algorithm (GCRA), the token bucket
// expressed as one theoretical arrival time. The whole state is one atomic
// int64. There is no refill goroutine, no timer and no allocation. A request
// costs one clock read and one compare-and-swap.
package ratelimit

import (
	"math"
	"math/bits"
	"sync/atomic"
	"time"
)

// Burst is the tolerance: a limiter set to r units per second admits a burst
// of up to r units, one second's worth, before it spaces requests out.
const Burst = time.Second

// Limiter is one GCRA bucket. The zero value is ready to use. The rate is
// supplied on every call, so sessions sharing a limiter need no shared
// configuration, and a changed rate takes effect on the next call.
type Limiter struct {
	tat atomic.Int64 // theoretical arrival time, in clock nanoseconds
}

// cost is the time n units occupy at rate units per second, saturating.
func cost(n, rate int64) int64 {
	if n <= 0 || rate <= 0 {
		return 0
	}
	hi, lo := bits.Mul64(uint64(n), uint64(time.Second))
	if hi >= uint64(rate) {
		return 1<<63 - 1
	}
	q, _ := bits.Div64(hi, lo, uint64(rate))
	if q > 1<<62 {
		return 1 << 62
	}
	return int64(q)
}

// Take admits n units at now (nanoseconds on a monotonic clock) if the
// bucket has room, and reports whether it did. A refused call changes
// nothing.
func (l *Limiter) Take(now, n, rate int64) bool {
	c := cost(n, rate)
	if c > int64(Burst) {
		return false
	}
	for {
		tat := l.tat.Load()
		base := max(tat, now)
		if base-now > int64(Burst)-c {
			return false
		}
		next := base + c
		if l.tat.CompareAndSwap(tat, next) {
			return true
		}
	}
}

// Charge records n units already consumed at now, whether or not the bucket
// had room. Units charged past the burst are debt that later Take and Ready
// calls must wait out. This is how a byte rate is enforced when the bytes are
// known only after the request ran.
func (l *Limiter) Charge(now, n, rate int64) {
	c := cost(n, rate)
	if c == 0 {
		return
	}
	for {
		tat := l.tat.Load()
		base := max(tat, now)
		var next int64
		if base > math.MaxInt64-c {
			next = math.MaxInt64
		} else {
			next = base + c
		}
		if l.tat.CompareAndSwap(tat, next) {
			return
		}
	}
}

// Ready reports whether the bucket is within its burst at now: whether any
// debt from Charge has been worked off.
func (l *Limiter) Ready(now int64) bool {
	return l.tat.Load()-now <= int64(Burst)
}

// clockBase anchors Now so it stays monotonic.
var clockBase = time.Now()

// Now is the limiter clock: monotonic nanoseconds since process start.
func Now() int64 { return int64(time.Since(clockBase)) }
