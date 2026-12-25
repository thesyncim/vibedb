package durable

import (
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// TestWaitingRowsMatchModel runs random batches and single writes over wide
// leaves and over leaves of exactly 256 rows. The table must hold what a map
// holds after every phase, after a flush and after it is opened again.
func TestWaitingRowsMatchModel(t *testing.T) {
	for _, loaded := range []int{256, 9000} {
		t.Run(fmt.Sprint(loaded), func(t *testing.T) {
			r := rand.New(rand.NewSource(int64(loaded)))
			key := func(i int) string { return fmt.Sprintf("%08d", i) }
			value := func() []byte { return fmt.Appendf(nil, `{"n":%d,"s":"user%d"}`, r.Intn(1000), r.Intn(100000)) }
			model := make(map[string]string)
			var records []PrimaryBulkRecord
			for i := range loaded {
				v := value()
				records = append(records, PrimaryBulkRecord{Key: key(i * 10), Value: v})
				model[key(i*10)] = string(v)
			}
			f, err := os.Create(filepath.Join(t.TempDir(), "x"))
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			options := Options{Backend: BackendPortable, Durability: DurabilitySync, MaxDocumentBytes: 64 << 10, MaxBatchDocuments: 256, MaxBatchBytes: 1 << 20}
			if _, err := CreateFromRecords(records, f, options); err != nil {
				t.Fatal(err)
			}
			c, err := Open(f, options)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { c.Close() }()
			check := func(when string) {
				t.Helper()
				want := slices.Sorted(maps.Keys(model))
				at := 0
				if err := c.RangeRawCurrent(func(k, v []byte) error {
					if at == len(want) || string(k) != want[at] || string(v) != model[want[at]] {
						return fmt.Errorf("row %d is %s %s", at, k, v)
					}
					at++
					return nil
				}); err != nil || at != len(want) {
					t.Fatalf("%s: %d of %d rows: %v", when, at, len(want), err)
				}
			}
			for step := range 240 {
				// Inserts, updates and deletes in one batch, some keys twice in a
				// short time so that waiting rows get replaced and deleted.
				n := []int{1, 5, 64, 200}[step%4]
				batch := make(map[string]string)
				for range n {
					k := key(r.Intn(loaded * 10))
					if r.Intn(4) == 0 {
						k = key(r.Intn(40) * 10)
					}
					batch[k] = ""
					if r.Intn(5) != 0 {
						batch[k] = string(value())
					}
				}
				write := func(put func(k, v []byte) error, remove func(k []byte) error) error {
					for _, k := range slices.Sorted(maps.Keys(batch)) {
						var err error
						if batch[k] == "" {
							err = remove([]byte(k))
						} else {
							err = put([]byte(k), []byte(batch[k]))
						}
						if err != nil {
							return err
						}
					}
					return nil
				}
				if n == 1 {
					err = write(func(k, v []byte) error { _, err := c.Put(k, v); return err },
						func(k []byte) error { _, err := c.Delete(k); return err })
				} else {
					err = c.Update(func(w *WriteBatch) error { return write(w.Put, w.Delete) })
				}
				if err != nil {
					t.Fatalf("step %d: %v", step, err)
				}
				for k, v := range batch {
					if model[k] = v; v == "" {
						delete(model, k)
					}
					got, found, err := c.AppendRaw(nil, []byte(k))
					if err != nil || found != (v != "") || string(got) != v {
						t.Fatalf("step %d: %s reads %s, %v, %v", step, k, got, found, err)
					}
				}
				if step%40 == 39 {
					check(fmt.Sprint("step ", step))
				}
			}
			if err := c.Flush(); err != nil {
				t.Fatal(err)
			}
			check("flush")
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			if c, err = Open(f, options); err != nil {
				t.Fatal(err)
			}
			check("open again")
		})
	}
}

// BenchmarkWaitingRows measures random batches of 64 small rows inserted into
// empty, 20,000-row, and 200,000-row bulk-loaded tables.
func BenchmarkWaitingRows(b *testing.B) {
	for _, loaded := range []int{0, 20_000, 200_000} {
		b.Run(fmt.Sprintf("loaded=%d", loaded), func(b *testing.B) {
			const batchSize = 64
			const batches = 64
			r := rand.New(rand.NewSource(42))
			key := func(i int) string { return fmt.Sprintf("%08d", i) }
			value := func() []byte { return fmt.Appendf(nil, `{"n":%d,"s":"user%d"}`, r.Intn(1000), r.Intn(100000)) }
			var records []PrimaryBulkRecord
			if loaded > 0 {
				records = make([]PrimaryBulkRecord, loaded)
				for i := range loaded {
					records[i] = PrimaryBulkRecord{Key: key(i * 10), Value: value()}
				}
			}
			maxKey := max(loaded, 20_000) * 10
			keys := make([][][]byte, batches)
			vals := make([][][]byte, batches)
			rawBytes := 0
			for bi := range batches {
				keys[bi] = make([][]byte, batchSize)
				vals[bi] = make([][]byte, batchSize)
				for j := range batchSize {
					keys[bi][j] = fmt.Appendf(nil, "%08d", r.Intn(maxKey))
					vals[bi][j] = value()
					rawBytes += len(keys[bi][j]) + len(vals[bi][j])
				}
			}
			f, err := os.Create(filepath.Join(b.TempDir(), "bench.vjc"))
			if err != nil {
				b.Fatal(err)
			}
			defer f.Close()
			options := Options{
				Backend:            BackendPortable,
				Durability:         DurabilityBufferedVisible,
				RecoveryJournal:    true,
				CheckpointStrength: CheckpointPowerSafe,
				MaxDocumentBytes:   64 << 10,
				MaxBatchDocuments:  256,
				MaxBatchBytes:      1 << 20,
			}
			var c *Table
			if loaded == 0 {
				c, err = Create(f, options)
				if err != nil {
					b.Fatal(err)
				}
			} else {
				if _, err := CreateFromRecords(records, f, options); err != nil {
					b.Fatal(err)
				}
				c, err = Open(f, options)
				if err != nil {
					b.Fatal(err)
				}
			}
			defer c.Close()
			baseSplits := c.primaryLeafSplitRequired.Load()
			baseFolds := c.primaryUnifiedOverlay.folded.Load()
			baseFile := int64(0)
			if info, statErr := f.Stat(); statErr == nil {
				baseFile = info.Size()
			}
			var steadyNS int64
			steadyRows := 0
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				bi := i % batches
				var t0 time.Time
				if i >= 16 {
					t0 = time.Now()
				}
				if err := c.Update(func(w *WriteBatch) error {
					for j := range batchSize {
						if err := w.Put(keys[bi][j], vals[bi][j]); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					b.Fatal(err)
				}
				if i >= 16 {
					steadyNS += time.Since(t0).Nanoseconds()
					steadyRows += batchSize
				}
			}
			b.StopTimer()
			splits := c.primaryLeafSplitRequired.Load() - baseSplits
			folds := c.primaryUnifiedOverlay.folded.Load() - baseFolds
			endFile := baseFile
			if info, statErr := f.Stat(); statErr == nil {
				endFile = info.Size()
			}
			totalRows := float64(b.N * batchSize)
			avgRowBytes := float64(rawBytes) / float64(batches*batchSize)
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/totalRows, "ns/row")
			if steadyRows > 0 {
				b.ReportMetric(float64(steadyNS)/float64(steadyRows), "steady_ns/row")
			}
			b.ReportMetric(float64(splits)/float64(b.N), "splits/batch")
			b.ReportMetric(float64(folds), "foldedGen")
			b.ReportMetric(float64(c.primaryUnifiedOverlay.bucketCount.Load()), "waitBuckets")
			b.ReportMetric(float64(c.primaryUnifiedOverlay.count.Load()), "waitRows")
			b.ReportMetric(float64(endFile-baseFile)/(totalRows*avgRowBytes), "fileGrowth/raw")
			b.ReportMetric(float64(c.primaryRouter.Load().Len()), "leaves")
		})
	}
}

// TestWaitingRowsZeroAllocs pins warm zero-allocation behavior on the waiting-row
// slot allocator and bucket change extractor.
func TestWaitingRowsZeroAllocs(t *testing.T) {
	overlay := newTestPrimaryUnifiedOverlay(1<<20, primaryUnifiedOverlayBuckets)
	bucket := storeio.BucketID(7)
	// Seed 64 waiting rows into the bucket.
	muts := make([]primaryUnifiedOverlayBatchMutation, 64)
	for i := range muts {
		muts[i] = primaryUnifiedOverlayBatchMutation{
			bucket:          bucket,
			hash:            uint64(i)*0x9e3779b97f4a7c15 + 1,
			key:             fmt.Appendf(nil, "%08d", i*10),
			value:           fmt.Appendf(nil, `{"n":%d,"s":"user%d"}`, i, i),
			rawDelta:        32,
			countDelta:      1,
			kind:            primaryUnifiedOverlayPut,
			stableSlot:      uint8(i),
			fixedLeafBytes:  overlay.maxLeafBytes,
			reservationWide: true,
		}
	}
	prepared, err := overlay.prepareBatch(1, muts)
	if err != nil {
		t.Fatal(err)
	}
	overlay.publishBatch(&prepared)

	var chosen [4]uint64
	allocs := alloctest.PerRun(50, func() {
		slot, ok := overlay.chooseLargeUnindexedSlotWithAdditional(bucket, 0x1234, chosen)
		if !ok {
			t.Fatal("expected free slot")
		}
		_ = slot
	})
	if allocs != 0 {
		t.Fatalf("chooseLargeUnindexedSlotWithAdditional allocs/run = %.2f, want 0", allocs)
	}

	changes := make([]storeio.CompactPrimaryChange, 0, 128)
	changes, err = overlay.appendBucketChanges(changes[:0], bucket, 2)
	if err != nil || len(changes) != 64 {
		t.Fatalf("warm appendBucketChanges: len=%d err=%v", len(changes), err)
	}
	allocs = alloctest.PerRun(50, func() {
		changes, err = overlay.appendBucketChanges(changes[:0], bucket, 2)
		if err != nil || len(changes) != 64 {
			t.Fatalf("appendBucketChanges: len=%d err=%v", len(changes), err)
		}
	})
	if allocs != 0 {
		t.Fatalf("appendBucketChanges allocs/run = %.2f, want 0", allocs)
	}
}
