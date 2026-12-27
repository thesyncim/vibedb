package query

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

func BenchmarkBatchColumnNumbers(b *testing.B) {
	for _, shape := range []string{"dense", "nullable", "decimal"} {
		raws := make([]vibejson.RawValue, 4096)
		integer := []byte("12345")
		for i := range raws {
			if shape == "dense" || i%17 != 0 {
				raws[i].Src = integer
			}
		}
		if shape == "decimal" {
			raws[511].Src = []byte("3.14")
		}
		for _, cancel := range []*CancelFlag{nil, {}} {
			b.Run(fmt.Sprintf("%s/cancel=%t", shape, cancel != nil), func(b *testing.B) {
				dst, err := numericRawsCancelable(numColumn{}, raws, cancel)
				if err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				for b.Loop() {
					dst, err = numericRawsCancelable(dst, raws, cancel)
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func buildColumnBatchBenchSegment(tb testing.TB, rows int) *store.Segment {
	tb.Helper()
	seg := &store.Segment{ShapeTapes: true, Options: document.IndexOptions{HashKeys: true}}
	for i := range rows {
		amount := int64((i%1000)*13 - 2500)
		qty := int64((i % 97) + 1)
		doc := fmt.Sprintf(`{"id":%d,"amount":%d,"qty":%d}`, i, amount, qty)
		if _, err := seg.Append([]byte(doc)); err != nil {
			tb.Fatalf("append doc %d: %v", i, err)
		}
	}
	return seg
}

func BenchmarkSQLVectorizedColumnBatchAggregate(b *testing.B) {
	for _, rows := range []int{10_000, 100_000} {
		seg := buildColumnBatchBenchSegment(b, rows)
		src := FromSegment(seg)

		b.Run(fmt.Sprintf("UnfilteredSumMinMaxAvgCount_%dk", rows/1000), func(b *testing.B) {
			stmt, err := PrepareStatement(`SELECT SUM(amount), MIN(amount), MAX(amount), AVG(amount), COUNT(amount), COUNT(*) FROM docs`)
			if err != nil {
				b.Fatalf("PrepareStatement: %v", err)
			}
			defer stmt.Release()

			var exec Exec
			exec.Options.Workers = 1
			exec.Options.MemoryBytes = 256 << 20
			defer exec.Release()

			cur, err := stmt.RunInto(&exec, src, nil)
			if err != nil {
				b.Fatalf("warmup RunInto: %v", err)
			}
			if n := countCursorRows(&cur); n != 1 {
				b.Fatalf("unexpected row count: got %d, want 1", n)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				cur, err := stmt.RunInto(&exec, src, nil)
				if err != nil {
					b.Fatalf("RunInto: %v", err)
				}
				if countCursorRows(&cur) != 1 {
					b.Fatal("unexpected row count")
				}
			}
		})

		b.Run(fmt.Sprintf("FilteredSumMinMaxAvg_%dk", rows/1000), func(b *testing.B) {
			stmt, err := PrepareStatement(`SELECT SUM(amount), MIN(amount), MAX(amount), AVG(amount) FROM docs WHERE amount >= 1000 AND qty <= 50`)
			if err != nil {
				b.Fatalf("PrepareStatement: %v", err)
			}
			defer stmt.Release()

			var exec Exec
			exec.Options.Workers = 1
			exec.Options.MemoryBytes = 256 << 20
			defer exec.Release()

			cur, err := stmt.RunInto(&exec, src, nil)
			if err != nil {
				b.Fatalf("warmup RunInto: %v", err)
			}
			if n := countCursorRows(&cur); n != 1 {
				b.Fatalf("unexpected row count: got %d, want 1", n)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				cur, err := stmt.RunInto(&exec, src, nil)
				if err != nil {
					b.Fatalf("RunInto: %v", err)
				}
				if countCursorRows(&cur) != 1 {
					b.Fatal("unexpected row count")
				}
			}
		})
	}
}

func BenchmarkSQLVectorizedColumnBatchFilter(b *testing.B) {
	for _, rows := range []int{10_000, 100_000} {
		seg := buildColumnBatchBenchSegment(b, rows)
		src := FromSegment(seg)

		b.Run(fmt.Sprintf("RangeFilterCount_%dk", rows/1000), func(b *testing.B) {
			stmt, err := PrepareStatement(`SELECT COUNT(*) FROM docs WHERE amount >= 1000 AND amount <= 8000 AND qty > 10`)
			if err != nil {
				b.Fatalf("PrepareStatement: %v", err)
			}
			defer stmt.Release()

			var exec Exec
			exec.Options.Workers = 1
			exec.Options.MemoryBytes = 256 << 20
			defer exec.Release()

			cur, err := stmt.RunInto(&exec, src, nil)
			if err != nil {
				b.Fatalf("warmup RunInto: %v", err)
			}
			if n := countCursorRows(&cur); n != 1 {
				b.Fatalf("unexpected row count: got %d, want 1", n)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				cur, err := stmt.RunInto(&exec, src, nil)
				if err != nil {
					b.Fatalf("RunInto: %v", err)
				}
				if countCursorRows(&cur) != 1 {
					b.Fatal("unexpected row count")
				}
			}
		})

		b.Run(fmt.Sprintf("SelectiveFilterProject_%dk", rows/1000), func(b *testing.B) {
			stmt, err := PrepareStatement(`SELECT id FROM docs WHERE amount > 10000 AND qty >= 90`)
			if err != nil {
				b.Fatalf("PrepareStatement: %v", err)
			}
			defer stmt.Release()

			var exec Exec
			exec.Options.Workers = 1
			exec.Options.MemoryBytes = 256 << 20
			defer exec.Release()

			cur, err := stmt.RunInto(&exec, src, nil)
			if err != nil {
				b.Fatalf("warmup RunInto: %v", err)
			}
			want := countCursorRows(&cur)
			if want == 0 {
				b.Fatal("expected non-empty selective projection")
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				cur, err := stmt.RunInto(&exec, src, nil)
				if err != nil {
					b.Fatalf("RunInto: %v", err)
				}
				if countCursorRows(&cur) != want {
					b.Fatal("unexpected row count")
				}
			}
		})
	}
}
