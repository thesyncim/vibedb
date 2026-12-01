package durable

import (
	"fmt"
	"math"
	"math/rand"
	"runtime"
	"testing"
	"time"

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
	db, c, search := openTinResidentBench(b, corpus)
	defer db.Close()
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
	c.releaseTinCacheLocked()
	c.tinMu.Unlock()
	c.tinSaver.mu.Lock()
	if c.tinSaver.pending != nil {
		c.tinSaver.pending.build.release()
	}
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

// BenchmarkTinCompactionPeakHeap measures the Go heap one compaction of a
// layered build adds while it streams a reopened collection's base minus
// dead plus delta into a scratch base. Background compaction and saves are
// held off while writes grow the delta; the compaction then runs
// synchronously. A derivation declines past 50% changed leaves, so the
// largest delta stays under half the corpus.
// peak-heap-bytes is the highest sampled HeapAlloc during the compaction
// minus HeapAlloc before it; alloc-bytes is everything the compaction
// allocated (an upper bound on what it adds at once); delta-rows is the
// layered build's delta plus dead rows. Run with -benchtime=1x.
func BenchmarkTinCompactionPeakHeap(b *testing.B) {
	for _, corpus := range []int{100000} {
		for _, writes := range []int{10, 40, 160} {
			b.Run(fmt.Sprintf("docs=%d/writes=%d", corpus, writes), func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					benchTinCompactionPeakHeap(b, corpus, writes)
				}
			})
		}
	}
}

func benchTinCompactionPeakHeap(b *testing.B, corpus, writes int) {
	b.StopTimer()
	tinCompactRowsOverride = math.MaxInt / 8
	defer func() { tinCompactRowsOverride = 0 }()
	db, c, search := openTinResidentBench(b, corpus)
	defer db.Close()
	// Saves would fold the delta too: hold them off so it grows with the
	// writes.
	waitTinSidecarSaverIdle(c)
	c.tinSaver.mu.Lock()
	c.tinSaver.closed = true
	c.tinSaver.mu.Unlock()
	// Distinct leaves: each write re-indexes its whole leaf.
	stride := max(1, corpus/writes)
	for w := 0; w < writes; w++ {
		i := (w * stride) % corpus
		mustPut(b, c, fmt.Sprintf("doc-%07d", i), benchTinResidentBody(i, w+1))
		search(c, "luxury")
	}
	snap, err := c.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	build, err := c.tinBuild(snap)
	_ = snap.Close()
	if err != nil {
		b.Fatal(err)
	}
	l := build.layers["body_tin"]
	if l == nil {
		b.Fatal("the build is not layered")
	}
	deltaRows := l.DeltaDocs() + l.DeadDocs()
	runtime.GC()
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	stop := make(chan struct{})
	peak := make(chan uint64)
	go func() {
		var ms runtime.MemStats
		high := uint64(0)
		for {
			runtime.ReadMemStats(&ms)
			high = max(high, ms.HeapAlloc)
			select {
			case <-stop:
				peak <- high
				return
			default:
			}
			time.Sleep(200 * time.Microsecond)
		}
	}()
	b.StartTimer()
	if err := c.compactTinBuild(c.tinSidecarPath, build); err != nil {
		b.Fatal(err)
	}
	b.StopTimer()
	close(stop)
	high := <-peak
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	b.ReportMetric(float64(int64(high)-int64(before.HeapAlloc)), "peak-heap-bytes")
	b.ReportMetric(float64(after.TotalAlloc-before.TotalAlloc), "alloc-bytes")
	b.ReportMetric(float64(deltaRows), "delta-rows")
}

// openTinResidentBench writes corpus documents under one tin index, builds
// and saves the sidecar, and reopens: the first query loads the sidecar.
func openTinResidentBench(b *testing.B, corpus int) (*Database, *Collection, func(*Collection, string)) {
	b.Helper()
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
	c, _ = db.Collection("docs")
	search(c, "zipf")
	return db, c, search
}
