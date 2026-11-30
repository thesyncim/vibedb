package durable

import (
	"fmt"
	"math/rand"
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

// BenchmarkTinLayeredResidentHeap measures the Go heap the tin builds of a
// reopened collection retain after N single-row writes, each followed by a
// query (one derived generation per write): tin-heap-bytes is HeapAlloc
// with the builds cached minus HeapAlloc once the cache and the pending
// save and compaction are dropped, so the page cache and the store itself
// are excluded; saves counts durable sidecar rewrites and scratch-bytes
// totals what compactions wrote. Each iteration runs the whole scenario; run with
// -benchtime=1x.
func BenchmarkTinLayeredResidentHeap(b *testing.B) {
	for _, corpus := range []int{4000, 100000} {
		for _, writes := range []int{1, 100, 1000} {
			b.Run(fmt.Sprintf("docs=%d/writes=%d", corpus, writes), func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					benchTinResidentHeap(b, corpus, writes)
				}
			})
		}
	}
}

func benchTinResidentBody(i, v int) string {
	if i%13 == 0 {
		return fmt.Sprintf(`{"body":"zipf zipf luxury archive words common filler %06d v%d"}`, i, v)
	}
	return fmt.Sprintf(`{"body":"zipf ordinary filler padding words here more words common %06d v%d"}`, i, v)
}

func benchTinResidentHeap(b *testing.B, corpus, writes int) {
	b.StopTimer()
	dir := b.TempDir()
	options := Options{Backend: BackendPortable}
	collOptions := options
	collOptions.Indexes = []store.IndexDefinition{{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin}}
	db, err := OpenDatabase(dir, DatabaseOptions{Options: options})
	if err != nil {
		b.Fatal(err)
	}
	c, err := db.CreateCollection("docs", collOptions)
	if err != nil {
		b.Fatal(err)
	}
	for start := 0; start < corpus; start += 64 {
		if err := c.Update(func(w *WriteBatch) error {
			for i := start; i < start+64 && i < corpus; i++ {
				if err := w.Put([]byte(fmt.Sprintf("doc-%07d", i)), []byte(benchTinResidentBody(i, 0))); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
	search := func(c *Collection, q string) {
		s, err := c.Snapshot()
		if err != nil {
			b.Fatal(err)
		}
		defer s.Close()
		if _, err := c.TinSearch(s, "/body", q, 10); err != nil {
			b.Fatal(err)
		}
	}
	search(c, "zipf")
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
	db, err = OpenDatabase(dir, DatabaseOptions{Options: options})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	c, _ = db.Collection("docs")
	search(c, "zipf")
	rng := rand.New(rand.NewSource(1))
	b.StartTimer()
	for w := 0; w < writes; w++ {
		i := rng.Intn(corpus)
		mustPut(b, c, fmt.Sprintf("doc-%07d", i), benchTinResidentBody(i, w+1))
		search(c, "luxury")
	}
	b.StopTimer()
	waitTinSidecarSaverIdle(c)
	waitTinCompactorIdle(c)
	runtime.GC()
	runtime.GC()
	var with, without runtime.MemStats
	runtime.ReadMemStats(&with)
	c.tinMu.Lock()
	c.tinBuilds = nil
	c.tinMu.Unlock()
	c.tinSaver.mu.Lock()
	c.tinSaver.pending = nil
	c.tinSaver.mu.Unlock()
	c.tinCompactor.mu.Lock()
	c.tinCompactor.closed = true
	scratchBytes := c.tinCompactor.written
	c.tinCompactor.mu.Unlock()
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&without)
	saves, _, _ := c.tinSidecarSaveStats()
	b.ReportMetric(float64(int64(with.HeapAlloc)-int64(without.HeapAlloc)), "tin-heap-bytes")
	b.ReportMetric(float64(saves), "saves")
	b.ReportMetric(float64(c.tinCompactions), "compactions")
	b.ReportMetric(float64(scratchBytes), "scratch-bytes")
}
