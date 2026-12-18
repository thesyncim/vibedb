// Package benchalloc reports unrounded process allocation counters for
// benchmarks that need to detect less than one allocation per operation.
package benchalloc

import (
	"runtime"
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
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	b.ResetTimer()
	for range b.N {
		run()
	}
	b.StopTimer()
	runtime.ReadMemStats(&after)
	b.ReportMetric(float64(after.TotalAlloc-before.TotalAlloc), "bytes/batch")
	b.ReportMetric(float64(after.Mallocs-before.Mallocs), "allocs/batch")
}
