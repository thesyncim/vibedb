package durable

import (
	"encoding/json"
	"fmt"
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/store"
)

// BenchmarkTinSearchSealedVsHeap compares the sealed generation build
// against an open heap index over the same snapshot documents: TinSearch
// runs the packed readers end to end, heap Score the open ones. Both sides
// parse once and reuse outputs; key mapping is outside the timer.
func BenchmarkTinSearchSealedVsHeap(b *testing.B) {
	db, err := OpenDatabase(b.TempDir(), DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	options := testDatabaseOptions()
	options.Indexes = []store.IndexDefinition{
		{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin},
	}
	docs, err := db.CreateCollection("docs", options)
	if err != nil {
		b.Fatal(err)
	}
	const n = 2000
	for i := 0; i < n; i++ {
		body := "common filler words here"
		if i%7 == 0 {
			body += " selective selective selective"
		}
		if i%170 == 0 {
			body += " needle"
		}
		value, err := json.Marshal(map[string]string{"body": body})
		if err != nil {
			b.Fatal(err)
		}
		mustPut(b, docs, string(rune('a'+i/676))+string(rune('a'+i/26%26))+string(rune('a'+i%26)), string(value))
	}
	snap, err := docs.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Close()
	var texts []string
	if err := snap.RangeRaw(func(_, value []byte) error {
		var doc struct {
			Body string `json:"body"`
		}
		if err := json.Unmarshal(value, &doc); err != nil {
			return err
		}
		texts = append(texts, doc.Body)
		return nil
	}); err != nil {
		b.Fatal(err)
	}
	heap := tin.NewIndex()
	for i, text := range texts {
		heap.Add(tin.DocID(i), text)
	}
	queries := []string{"common", "needle AND common", `"filler words"`}
	build, err := snap.TinBuildForPath("/body")
	if err != nil {
		b.Fatal(err)
	}
	parsed := make([]tin.Query, len(queries))
	for i, input := range queries {
		q, err := build.Index().ParseTINQL(input)
		if err != nil {
			b.Fatal(err)
		}
		parsed[i] = q
	}
	// sealed-score vs heap-score is the layout A/B: pre-parsed queries,
	// reused outputs, no key mapping — only the readers differ.
	b.Run("sealed-score", func(b *testing.B) {
		var out []tin.Scored
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, q := range parsed {
				out = build.Index().Score(q, 0, out[:0])
			}
		}
	})
	b.Run("heap-score", func(b *testing.B) {
		var out []tin.Scored
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, q := range parsed {
				out = heap.Score(q, 0, out[:0])
			}
		}
	})
	// sealed-tinsearch is the API cost on top: parse plus key mapping.
	b.Run("sealed-tinsearch", func(b *testing.B) {
		var out []TinHit
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, input := range queries {
				var err error
				out, err = tinSearchInto(docs, snap, "/body", input, out[:0])
				if err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}

// tinSearchInto is the TinSearch body appending into out for benchmarks.
// The huge topK disables truncation so both sides retrieve every hit.
func tinSearchInto(c *Collection, snap *Snapshot, path, tinql string, out []TinHit) ([]TinHit, error) {
	hits, err := c.TinSearch(snap, path, tinql, 1000000)
	if err != nil {
		return out, err
	}
	return append(out, hits...), nil
}

// BenchmarkTinSearchStreamingOnDiskVsFullHeap measures heap residency and warm
// Top-10 BM25 query latency on a reopened durable collection backed by the
// streaming on-disk "tinF" v2 SealedReader vs a full-heap hydrated tin.Index.
func BenchmarkTinSearchStreamingOnDiskVsFullHeap(b *testing.B) {
	dir := b.TempDir()
	db1, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		b.Fatal(err)
	}
	options := testDatabaseOptions()
	options.Indexes = []store.IndexDefinition{
		{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin},
	}
	docs1, err := db1.CreateCollection("docs", options)
	if err != nil {
		b.Fatal(err)
	}
	const n = 4000
	for i := 0; i < n; i++ {
		var body string
		switch {
		case i < 20:
			body = fmt.Sprintf("zipf zipf zipf zipf zipf luxury timepiece common filler %04d", i)
		case i%13 == 0:
			body = fmt.Sprintf("zipf zipf luxury archive words common filler %04d", i)
		default:
			body = fmt.Sprintf("zipf ordinary filler padding words here more words common %04d", i)
		}
		value, err := json.Marshal(map[string]string{"body": body})
		if err != nil {
			b.Fatal(err)
		}
		mustPut(b, docs1, fmt.Sprintf("doc-%05d", i), string(value))
	}
	snap1, err := docs1.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	if _, err := docs1.TinSearch(snap1, "/body", "zipf", 10); err != nil {
		b.Fatal(err)
	}
	if err := snap1.Close(); err != nil {
		b.Fatal(err)
	}
	if err := db1.Close(); err != nil {
		b.Fatal(err)
	}

	// Reopen cleanly to measure streaming on-disk SealedReader residency & latency.
	db2, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		b.Fatal(err)
	}
	defer db2.Close()
	docs2, ok := db2.Collection("docs")
	if !ok {
		b.Fatal("missing docs after reopen")
	}
	snap2, err := docs2.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer snap2.Close()

	// Trigger sidecar open via one streaming query.
	if _, err := docs2.TinSearch(snap2, "/body", "zipf", 10); err != nil {
		b.Fatal(err)
	}
	build := docs2.tinBuilds[snap2.Generation()]
	sr := build.readers["body_tin"]
	if sr == nil || build.indexes["body_tin"] != nil {
		b.Fatalf("expected streaming SealedReader with nil in-memory index")
	}

	hZipf, _ := tin.FoldTerm("zipf")
	qTerm := tin.Query{Op: tin.OpTerm, Term: hZipf}

	b.Run("streaming-on-disk-topk10", func(b *testing.B) {
		var scratch tin.SealedReadScratch
		out := make([]tin.Scored, 0, 16)
		out, stats, err := sr.TopKTerm(hZipf, 1.0, 10, &scratch, out[:0])
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, _, err = sr.TopKTerm(hZipf, 1.0, 10, &scratch, out[:0])
			if err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(sr.RAMBytes()), "ram-bytes")
		b.ReportMetric(float64(sr.FileSize()), "file-bytes")
		b.ReportMetric(float64(stats.BlocksSkipped), "blocks-skipped/op")
		_ = out
	})

	b.Run("streaming-on-disk-tinsearch", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			hits, err := docs2.TinSearch(snap2, "/body", "zipf", 10)
			if err != nil || len(hits) != 10 {
				b.Fatalf("TinSearch err=%v len=%d", err, len(hits))
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(sr.RAMBytes()), "ram-bytes")
	})

	// Now materialize the full in-memory *tin.Index and measure heap delta + query latency.
	runtime.GC()
	var mBefore, mAfter runtime.MemStats
	runtime.ReadMemStats(&mBefore)
	ix, err := build.ensureIndex("body_tin")
	if err != nil {
		b.Fatal(err)
	}
	runtime.GC()
	runtime.ReadMemStats(&mAfter)
	var hydratedDelta uint64
	if mAfter.HeapAlloc > mBefore.HeapAlloc {
		hydratedDelta = mAfter.HeapAlloc - mBefore.HeapAlloc
	}

	b.Run("full-heap-hydrated-topk10", func(b *testing.B) {
		out := make([]tin.Scored, 0, 16)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out = ix.Score(qTerm, 10, out[:0])
		}
		b.StopTimer()
		b.ReportMetric(float64(hydratedDelta), "hydrated-heap-bytes")
		_ = out
	})
}
