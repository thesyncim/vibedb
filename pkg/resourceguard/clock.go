package resourceguard

import (
	"sync"
	"sync/atomic"
	"time"
)

const (
	// coarseClockTick is the update cadence of the shared monotonic coarse
	// clock used by hot-path admission checks whose SampleInterval is at least
	// coarseClockMinInterval. A 10ms tick is <=4% of the 250ms default sample
	// interval while eliminating per-request clock_gettime/vDSO overhead.
	coarseClockTick        = 10 * time.Millisecond
	coarseClockMinInterval = 25 * time.Millisecond
)

var (
	clockEpoch     = time.Now()
	coarseClockRef struct {
		_      [128]byte
		micros atomic.Int64
		_      [120]byte
	}
	coarseClockOnce sync.Once
)

// monotonicMicros returns strictly non-decreasing microseconds since package
// initialization using Go's monotonic clock (immune to NTP wall-clock steps).
func monotonicMicros() int64 {
	us := time.Since(clockEpoch).Microseconds()
	if us < 1 {
		return 1
	}
	return us
}

// ensureCoarseClock synchronously seeds the coarse clock and starts its single
// process-wide background ticker once.
func ensureCoarseClock() {
	coarseClockOnce.Do(func() {
		coarseClockRef.micros.Store(monotonicMicros())
		go func() {
			ticker := time.NewTicker(coarseClockTick)
			defer ticker.Stop()
			for range ticker.C {
				coarseClockRef.micros.Store(monotonicMicros())
			}
		}()
	})
}

// coarseNowMicros returns the latest cached monotonic microsecond reading via
// a single L1-cached atomic load (zero syscalls, zero allocations, zero writes).
func coarseNowMicros() int64 {
	return coarseClockRef.micros.Load()
}
