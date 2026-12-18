package query

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/benchalloc"
	"github.com/thesyncim/vibedb/store"
)

// Keep every reader live until all of them have started producing results.
// This makes contention for scratch deterministic regardless of scheduling.
func BenchmarkGroupOverlapWarm(b *testing.B) {
	for _, owners := range []int{1, 4, 8, 16, 32, 64} {
		for _, spill := range []bool{false, true} {
			b.Run(fmt.Sprintf("owners=%d/spill=%t", owners, spill), func(b *testing.B) {
				type reader struct {
					stmt  *Statement
					e     Exec
					a     AggregatePages
					pages [5]store.Segment
					rows  int
				}
				const n = 257
				readers := make([]reader, owners)
				for i := range readers {
					r := &readers[i]
					stmt, err := PrepareStatement("SELECT g,COUNT(*),SUM(n) FROM docs GROUP BY g")
					if err != nil {
						b.Fatal(err)
					}
					r.stmt = stmt
					defer stmt.Release()
					defer r.e.Release()
					defer r.a.Close()
					if spill {
						r.e.Options.IntermediateBytes = 16 << 10
					}
					for j := range n {
						if _, err := r.pages[j/64].Append([]byte(fmt.Sprintf(`{"g":%d,"n":%d}`, j+i*n, j))); err != nil {
							b.Fatal(err)
						}
					}
				}
				next := func(i int) bool {
					r := &readers[i]
					c, ok, err := r.a.Next(r.stmt, &r.e, &r.pages[0], nil, 16)
					if err != nil {
						b.Fatal(err)
					}
					if !ok {
						return false
					}
					for c.Next() {
						g, _ := c.Cell(0).Int64()
						sum, _ := c.Cell(2).Int64()
						if g != int64(i*n+r.rows) || sum != int64(r.rows) {
							b.Fatal(i, r.rows, g, sum)
						}
						r.rows++
					}
					return true
				}
				benchalloc.Run(b, true, func() {
					for i := range readers {
						r := &readers[i]
						r.rows = 0
						r.a.EnableGroupSpill()
						for j := range r.pages {
							if err := r.a.Add(r.stmt, &r.e, &r.pages[j], nil); err != nil {
								b.Fatal(err)
							}
						}
						if !next(i) || (r.e.Stats.SpillRuns > 0) != spill {
							b.Fatal(i, r.e.Stats)
						}
					}
					for i := range readers {
						r := &readers[i]
						for next(i) {
						}
						if err := r.a.Close(); err != nil || r.rows != n {
							b.Fatal(err, r.rows)
						}
					}
				})
			})
		}
	}
}

func TestGroupWindowOwnershipAcrossPasses(t *testing.T) {
	var b groupBatch
	if err := b.prepare(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer b.file.close()
	b.stopWriting()
	if b.file.first != nil || b.file.window != nil || b.file.buf != nil {
		t.Fatal("released write window still reachable")
	}
	var other portalFile
	other.startBlock()
	defer other.close()
	if err := b.prepare(""); err != nil {
		t.Fatal(err)
	}
	if b.file.window == other.window || b.file.window != b.file.first {
		t.Fatal("write window not exclusively owned")
	}
	b.stopWriting()
}
