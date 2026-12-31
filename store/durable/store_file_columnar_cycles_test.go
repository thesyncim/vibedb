package durable

import (
	"runtime"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
)

// BenchmarkOverflowReadCycles reports process-wide deltas over the entire
// timed interval. Run with -cpu=1 and a fixed iteration count in isolation.
// No GC settings change. Pages, output and the reader working set are warm.
func BenchmarkOverflowReadCycles(b *testing.B) {
	const rows = columnbatch.MaxBatchRows
	for _, name := range []string{"KeyMiss", "Mixed"} {
		b.Run(name, func(b *testing.B) {
			tbl, keys, a := overflowLeaseFixture(b, rows)
			var point, projected, full columnbatch.Batch
			empty, last := []int{}, []int{63}
			lookup := func(i int) {
				ok, err := tbl.GetColumnarInto(keys[(i*997)%rows], empty, &point)
				if err != nil || !ok || point.Rows != 1 {
					b.Fatalf("point %d: %v %v", i, ok, err)
				}
			}
			lookup(0)
			keySlot := -1
			for i := range tbl.overflowDir {
				if e := tbl.overflowDir[i].Load(); e != nil && e.cachedKeyBlock.Load() != nil {
					keySlot = i
					break
				}
			}
			if keySlot < 0 {
				b.Fatal("missing cached keys")
			}
			scan := func(cols []int, dst *columnbatch.Batch, check int) {
				n := 0
				err := tbl.ScanColumnarInto(cols, dst, func(batch *columnbatch.Batch) error {
					if batch.Cols[check].I64[batch.Rows-1] != int64(rows-1)*100+63 {
						b.Fatal("wrong last value")
					}
					n += batch.Rows
					return nil
				})
				if err != nil || n != rows {
					b.Fatalf("scan: %d %v", n, err)
				}
			}
			mixed := name == "Mixed"
			run := func(i int) {
				tbl.replaceOverflowDir(keySlot, nil)
				lookup(i)
				if e := tbl.overflowDir[keySlot].Load(); e == nil || e.cachedKeyBlock.Load() == nil {
					b.Fatal("missing key admission")
				}
				if mixed {
					if i%128 == 0 {
						scan(nil, &full, 63)
					} else {
						scan(last, &projected, 0)
					}
				}
			}
			for i := range 16 {
				run(i)
			}
			var before, after runtime.MemStats
			b.ReportAllocs()
			start := a.Stats()
			runtime.ReadMemStats(&before)
			b.ResetTimer()
			for i := range b.N {
				run(i)
			}
			b.StopTimer()
			runtime.ReadMemStats(&after)
			end := a.Stats()
			b.ReportMetric(float64(end.TotalAllocs-start.TotalAllocs), "lease-acquires")
			b.ReportMetric(float64(end.TotalFrees-start.TotalFrees), "lease-frees")
			b.ReportMetric(float64(end.LiveBytes), "leased-B")
			b.ReportMetric(float64(end.MappedBytes), "mapped-B")
			b.ReportMetric(float64(after.NumGC-before.NumGC), "gc-cycles")
			b.ReportMetric(float64(after.Mallocs-before.Mallocs), "heap-allocs")
			b.ReportMetric(float64(after.TotalAlloc-before.TotalAlloc), "heap-B")
			b.ReportMetric(float64(tbl.state.Load().fileEnd), "file-B")
			checkOverflowReleased(b, tbl, a)
		})
	}
}

// BenchmarkOverflowMultiChunk gathers the full stripe once for all chunks.
// It exercises a larger working set than the 4,096-row projection benchmark.
func BenchmarkOverflowMultiChunk(b *testing.B) {
	for _, tc := range []struct {
		name string
		rows int
	}{{"8192", 8192}, {"16384", 16384}} {
		b.Run(tc.name, func(b *testing.B) {
			tbl, _, a := overflowLeaseFixture(b, tc.rows)
			run := fullOverflowScan(b, tbl, tc.rows)
			run()
			b.ReportAllocs()
			start := a.Stats()
			for b.Loop() {
				run()
			}
			end := a.Stats()
			b.ReportMetric(float64(end.TotalAllocs-start.TotalAllocs), "lease-acquires")
			b.ReportMetric(float64(end.TotalFrees-start.TotalFrees), "lease-frees")
			b.ReportMetric(float64(end.LiveBytes), "leased-B")
			b.ReportMetric(float64(end.MappedBytes), "mapped-B")
			b.ReportMetric(float64(tbl.state.Load().fileEnd), "file-B")
			checkOverflowReleased(b, tbl, a)
		})
	}
}

func fullOverflowScan(tb testing.TB, tbl *Table, rows int) func() {
	var dst columnbatch.Batch
	return func() {
		n := 0
		err := tbl.ScanColumnarInto(nil, &dst, func(batch *columnbatch.Batch) error {
			if batch.Cols[63].I64[0] != int64(n)*100+63 {
				tb.Fatal("bad chunk")
			}
			n += batch.Rows
			return nil
		})
		if err != nil || n != rows {
			tb.Fatalf("rows=%d err=%v", n, err)
		}
	}
}
