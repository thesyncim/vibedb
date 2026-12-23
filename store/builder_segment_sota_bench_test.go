package store

import "testing"

var storeSOTABenchSink int

func BenchmarkStorePostingsWhereExistsSingleShape(b *testing.B) {
	seg := Segment{ShapeTapes: true, Postings: true}
	for range 1024 {
		if _, err := seg.Append([]byte(`{"kind":"a","tenant":"t1","n":1}`)); err != nil {
			b.Fatal(err)
		}
	}
	dst := make([]int, 0, 1024)
	b.ReportAllocs()
	b.ResetTimer()
	sum := 0
	for range b.N {
		dst = seg.AppendWhereExists(dst[:0], "kind")
		sum += len(dst)
	}
	storeSOTABenchSink = sum
}

func BenchmarkStoreNormalizeWriteTables2(b *testing.B) {
	db := &Database{}
	tb, err := db.CreateTable("b", Options{})
	if err != nil {
		b.Fatal(err)
	}
	ta, err := db.CreateTable("a", Options{})
	if err != nil {
		b.Fatal(err)
	}
	in := []*Table{tb, ta}
	dst := make([]*Table, 0, 4)
	b.ReportAllocs()
	b.ResetTimer()
	sum := 0
	for range b.N {
		out, err := orderTxnTableRefs(dst[:0], in)
		if err != nil {
			b.Fatal(err)
		}
		sum += len(out)
	}
	storeSOTABenchSink = sum
}
