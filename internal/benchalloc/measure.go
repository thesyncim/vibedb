// Package benchalloc reports unrounded process allocation counters for
// benchmarks that need to detect less than one allocation per operation.
package benchalloc

import (
	"runtime"
	"sync"
	"testing"
)

// Run preserves first-use costs in normal mode. Warm mode primes reusable
// buffers and measures one whole batch, including any runtime activity.
func Run(b *testing.B, warm bool, run func()) {
	b.ReportAllocs()
	if !warm {
		for b.Loop() {
			run()
		}
		return
	}
	for range 5 {
		run()
	}
	measure(b, func() {
		for range b.N {
			run()
		}
	})
}

// Concurrent runs n independent streams, each with b.N operations. One
// barrier starts the entire timed batch so the harness does not allocate
// channel waiters between transactions. The timer includes joining workers.
func Concurrent(b *testing.B, n int, run func(int) error) {
	b.ReportAllocs()
	start := make(chan struct{})
	var ready, workers sync.WaitGroup
	errs := make([]error, n)
	ready.Add(n)
	for i := range n {
		workers.Go(func() {
			for range 5 {
				if errs[i] = run(i); errs[i] != nil {
					break
				}
			}
			ready.Done()
			<-start
			if errs[i] != nil {
				return
			}
			for range b.N {
				if errs[i] = run(i); errs[i] != nil {
					return
				}
			}
		})
	}
	ready.Wait()
	measure(b, func() { close(start); workers.Wait() })
	for _, err := range errs {
		if err != nil {
			b.Fatal(err)
		}
	}
}

func measure(b *testing.B, batch func()) {
	var before, after runtime.MemStats
	threads, _ := runtime.ThreadCreateProfile(nil)
	runtime.ReadMemStats(&before)
	b.ResetTimer()
	batch()
	b.StopTimer()
	runtime.ReadMemStats(&after)
	// Report net runtime thread growth alongside the full process totals.
	// Scheduler allocations remain included in both allocation counters.
	current, _ := runtime.ThreadCreateProfile(nil)
	b.ReportMetric(float64(current-threads), "net-threads/batch")
	b.ReportMetric(float64(after.TotalAlloc-before.TotalAlloc), "bytes/batch")
	b.ReportMetric(float64(after.Mallocs-before.Mallocs), "allocs/batch")
}
