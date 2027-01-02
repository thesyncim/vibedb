package query

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/store/durable"
)

func BenchmarkColumnarDistinctStripes(b *testing.B) {
	for _, tc := range []struct{ card, rows int }{
		{64, 80000}, {1000, 80000}, {1500, 80000}, {2500, 80000}, {8192, 262144}, {250003, 262144},
	} {
		b.Run(fmt.Sprintf("rows%d/card%d", tc.rows, tc.card), func(b *testing.B) {
			snap, cleanup := buildSKUOnlyTable(b, tc.rows, 4096, tc.card)
			defer cleanup()
			snaps := []*durable.Snapshot{snap}
			var ex Exec
			defer ex.Release()
			run := func() int64 {
				n, ok, err := columnarCountDistinctBytesDirect(&ex, snaps, 1, nil, 4)
				if err != nil || !ok {
					b.Fatalf("count=(%d,%v,%v)", n, ok, err)
				}
				return n
			}
			want := run()
			if want <= 0 {
				b.Fatal("no counted values")
			}
			b.ReportAllocs()
			for b.Loop() {
				if got := run(); got != want {
					b.Fatalf("count=%d want %d", got, want)
				}
			}
		})
	}
}
