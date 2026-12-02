package durable

import "testing"

// BenchmarkFilePrimaryCurrentScan drains a freshly opened 100,000-row store
// with RangeRawCurrent. No write is pending, so every pass takes the rooted
// scan that checks the rows it drained against the root's document count.
func BenchmarkFilePrimaryCurrentScan(b *testing.B) {
	const documents = 100_000
	built, _, _ := buildFilePrimaryCorpus(b, documents)
	options := Options{Backend: BackendPortable, ResidentBytes: 128 << 20}
	file := createPrimaryPointFile(b, built, options, "current-scan-bench.vibe")
	collection, err := Open(file, options)
	if err != nil {
		b.Fatal(err)
	}
	defer collection.Close()
	visited := 0
	var scratch []byte
	visit := func(_, value []byte) error {
		visited++
		return nil
	}
	if scratch, err = collection.RangeRawCurrentBuffer(scratch, visit); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if scratch, err = collection.RangeRawCurrentBuffer(scratch, visit); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if visited != (b.N+1)*documents {
		b.Fatalf("visited %d documents", visited)
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*documents), "ns/doc")
}
