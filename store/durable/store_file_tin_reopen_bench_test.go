package durable

import (
	"fmt"
	"io"
	"math"
	"os"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/store"
)

type benchCountingReaderAt struct {
	r     io.ReaderAt
	bytes int64
	calls int64
}

func (c *benchCountingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	n, err := c.r.ReadAt(p, off)
	c.bytes += int64(n)
	c.calls++
	return n, err
}

func benchReopenDocBody(i int) string {
	var sb strings.Builder
	sb.Grow(320)
	sb.WriteString(`{"body":"`)
	// Realistic mix of high-frequency, medium-frequency, and per-doc terms with
	// positions so the embedded .tinF posting section dominates the sidecar size.
	fmt.Fprintf(&sb,
		"distributed storage engine durable fulltext search index blockmax wand postings "+
			"collection snapshot generation bucket_%03d shard_%02d category_%02d topic_%03d "+
			"article document paragraph section chapter summary review archive record entry "+
			"token_%04d unique_%06d",
		i%256, i%32, i%64, i%512, i%4096, i,
	)
	if i%17 == 0 {
		sb.WriteString(" luxury vintage timepiece sapphire chronometer")
	}
	if i%29 == 0 {
		sb.WriteString(" telemetry pipeline compaction verification checksum")
	}
	sb.WriteString(`"}`)
	return sb.String()
}

func setupTinReopenBenchFixture(b *testing.B, corpus int) (*Database, *Collection, *tinSidecarSave, *tinSnapshotBuild) {
	b.Helper()
	dir := b.TempDir()
	options := Options{Backend: BackendPortable}
	collOptions := options
	collOptions.Indexes = []store.IndexDefinition{
		{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin},
	}
	db, err := OpenDatabase(dir, DatabaseOptions{Options: options})
	if err != nil {
		b.Fatal(err)
	}
	c, err := db.CreateCollection("docs", collOptions)
	if err != nil {
		_ = db.Close()
		b.Fatal(err)
	}
	for start := 0; start < corpus; start += 32 {
		if err := c.Update(func(w *WriteBatch) error {
			for i := start; i < start+32 && i < corpus; i++ {
				if err := w.Put([]byte(fmt.Sprintf("doc-%07d", i)), []byte(benchReopenDocBody(i))); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = db.Close()
			b.Fatal(err)
		}
	}
	snap, err := c.Snapshot()
	if err != nil {
		_ = db.Close()
		b.Fatal(err)
	}
	if _, err := c.TinSearch(snap, "/body", "luxury", 10); err != nil {
		_ = snap.Close()
		_ = db.Close()
		b.Fatal(err)
	}
	_ = snap.Close()
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}

	// Reopen cleanly from the durable sidecar, hold off background saver/compactor,
	// and apply a small delta so we have both a durable sidecar and a layered build.
	db, err = OpenDatabase(dir, DatabaseOptions{Options: options})
	if err != nil {
		b.Fatal(err)
	}
	c, ok := db.Collection("docs")
	if !ok {
		_ = db.Close()
		b.Fatal("missing docs collection after reopen")
	}
	waitTinSidecarSaverIdle(c)
	waitTinCompactorIdle(c)
	c.tinSaver.mu.Lock()
	c.tinSaver.closed = true
	c.tinSaver.mu.Unlock()

	snap0, err := c.Snapshot()
	if err != nil {
		_ = db.Close()
		b.Fatal(err)
	}
	baseBuild, err := c.tinBuild(snap0)
	if err != nil {
		_ = snap0.Close()
		_ = db.Close()
		b.Fatal(err)
	}
	storeID := snap0.state.root.StoreID
	if !baseBuild.acquire() {
		_ = snap0.Close()
		_ = db.Close()
		b.Fatal("failed to retain base build")
	}
	_ = snap0.Close()
	b.Cleanup(func() { baseBuild.release() })

	save := &tinSidecarSave{
		path:    c.tinSidecarPath,
		storeID: storeID,
		build:   baseBuild,
	}

	// Derive one layered build for compactTinBuild benchmarking.
	if err := c.Update(func(w *WriteBatch) error {
		for i := 0; i < 16; i++ {
			idx := (i * (corpus / 16)) % corpus
			if err := w.Put([]byte(fmt.Sprintf("doc-%07d", idx)), []byte(benchReopenDocBody(idx+corpus))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = db.Close()
		b.Fatal(err)
	}
	snap1, err := c.Snapshot()
	if err != nil {
		_ = db.Close()
		b.Fatal(err)
	}
	layered, err := c.tinBuild(snap1)
	if err != nil {
		_ = snap1.Close()
		_ = db.Close()
		b.Fatal(err)
	}
	if !layered.acquire() {
		_ = snap1.Close()
		_ = db.Close()
		b.Fatal("failed to retain layered build")
	}
	_ = snap1.Close()
	b.Cleanup(func() { layered.release() })
	if len(layered.layers) == 0 {
		_ = db.Close()
		b.Fatal("expected layered build after small update")
	}
	return db, c, save, layered
}

// BenchmarkTinSidecarReopenAndCompact measures self-written reopen paths
// (installTinSidecar and compactTinBuild) alongside cold full-CRC open and
// per-section .tinF bytes read.
func BenchmarkTinSidecarReopenAndCompact(b *testing.B) {
	prevOverride := tinCompactRowsOverride
	tinCompactRowsOverride = math.MaxInt / 8
	b.Cleanup(func() { tinCompactRowsOverride = prevOverride })

	for _, corpus := range []int{5000, 10000} {
		b.Run(fmt.Sprintf("docs=%d", corpus), func(b *testing.B) {
			db, c, save, layered := setupTinReopenBenchFixture(b, corpus)
			defer db.Close()

			fi, err := os.Stat(save.path)
			if err != nil {
				b.Fatal(err)
			}
			sec := save.build.readerSections["body_tin"]
			if sec.length <= 0 {
				b.Fatalf("expected non-empty body_tin section, got %+v", sec)
			}

			b.Run("installTinSidecar", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					c.installTinSidecar(save)
				}
				b.StopTimer()
				b.ReportMetric(float64(fi.Size()), "sidecar-bytes")
				b.ReportMetric(float64(sec.length), "tinF-bytes")
			})

			b.Run("coldOpenTinBase", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					opened, err := c.openTinBase(save.path, save.storeID, save.build.paths)
					if err != nil {
						b.Fatal(err)
					}
					opened.release()
				}
				b.StopTimer()
				b.ReportMetric(float64(fi.Size()), "sidecar-bytes")
				b.ReportMetric(float64(sec.length), "tinF-bytes")
			})

			b.Run("compactTinBuild", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if err := c.compactTinBuild(c.tinSidecarPath, layered); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(sec.length), "tinF-bytes")
			})

			f, err := os.Open(save.path)
			if err != nil {
				b.Fatal(err)
			}
			defer f.Close()

			b.Run("tinFSectionOpen-FullCRC", func(b *testing.B) {
				b.ReportAllocs()
				var totalBytes, totalCalls int64
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					cr := &benchCountingReaderAt{r: io.NewSectionReader(f, sec.off, sec.length)}
					if _, err := tin.OpenSealedAt(cr, sec.length); err != nil {
						b.Fatal(err)
					}
					totalBytes += cr.bytes
					totalCalls += cr.calls
				}
				b.StopTimer()
				b.ReportMetric(float64(totalBytes)/float64(b.N), "read-bytes/op")
				b.ReportMetric(float64(totalCalls)/float64(b.N), "preads/op")
			})

			b.Run("tinFSectionOpen-SkipFileCRC", func(b *testing.B) {
				b.ReportAllocs()
				var totalBytes, totalCalls int64
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					cr := &benchCountingReaderAt{r: io.NewSectionReader(f, sec.off, sec.length)}
					if _, err := tin.OpenSealedAtWithOptions(cr, sec.length, tin.OpenSealedOptions{SkipFileCRC: true}); err != nil {
						b.Fatal(err)
					}
					totalBytes += cr.bytes
					totalCalls += cr.calls
				}
				b.StopTimer()
				b.ReportMetric(float64(totalBytes)/float64(b.N), "read-bytes/op")
				b.ReportMetric(float64(totalCalls)/float64(b.N), "preads/op")
			})
		})
	}
}
