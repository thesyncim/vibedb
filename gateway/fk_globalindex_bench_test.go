package gateway

import (
	"fmt"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
)

func BenchmarkExtractDistinctFKTuples(b *testing.B) {
	ptrs := []vibejson.CompiledPointer{}
	p, err := vibejson.CompilePointer("/customer_id")
	if err != nil {
		b.Fatal(err)
	}
	ptrs = append(ptrs, p)
	for _, n := range []int{1, 8, 16, 64} {
		b.Run(fmt.Sprintf("docs=%d", n), func(b *testing.B) {
			docs := make([][]byte, n)
			for i := range docs {
				docs[i] = fmt.Appendf(nil, `{"id":%d,"customer_id":%d,"status":"ok"}`, i, i%max(1, n/2))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				distinct, tuples, err := extractDistinctFKTuples(docs, ptrs)
				if err != nil || len(distinct) == 0 || len(tuples) != len(distinct) {
					b.Fatalf("distinct=%d err=%v", len(distinct), err)
				}
			}
		})
	}
}

func BenchmarkDistributedResultHeaderAgg(b *testing.B) {
	sel, err := sqlast.Parse("SELECT sum(amount) FROM orders")
	if err != nil {
		b.Fatal(err)
	}
	col := &sel.Columns[0]
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		h := distributedResultHeader(col)
		if h != "sum(amount)" {
			b.Fatalf("got %q", h)
		}
	}
}

func BenchmarkCapturedUniqueClaims(b *testing.B) {
	idx := &preparedGlobalIndex{}
	idx.program.metadata.Name = "idx_email"
	idx.program.metadata.Flags = IndexUnique
	for _, n := range []int{4, 16} {
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			entries := make([][]byte, n)
			for i := range entries {
				entries[i] = fmt.Appendf(nil, "user%04d@example.com", i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				c := capturedUniqueClaims{table: "users", rows: n}
				for i := range entries {
					if err := c.take(idx, entries[i]); err != nil {
						b.Fatal(err)
					}
				}
				if err := c.free(idx, []byte("absent@example.com")); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
