package durable

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestWaitingRowsPerLeafFoldIsolatesOtherBuckets(t *testing.T) {
	overlay := newTestPrimaryUnifiedOverlay(1<<20, primaryUnifiedOverlayBuckets)
	bucketA := storeio.BucketID(11)
	bucketB := storeio.BucketID(22)
	keyA := []byte("00000010")
	keyB := []byte("00000020")

	putOne := func(b storeio.BucketID, hash uint64, key, val []byte, gen uint64, slot uint8) {
		t.Helper()
		mut := []primaryUnifiedOverlayBatchMutation{{
			bucket:          b,
			hash:            hash,
			key:             key,
			value:           val,
			rawDelta:        len(val),
			countDelta:      1,
			kind:            primaryUnifiedOverlayPut,
			stableSlot:      slot,
			fixedLeafBytes:  overlay.maxLeafBytes,
			reservationWide: true,
		}}
		prep, err := overlay.prepareBatch(gen, mut)
		if err != nil {
			t.Fatal(err)
		}
		overlay.publishBatch(&prep)
	}

	putOne(bucketA, 101, keyA, []byte(`{"v":1}`), 2, 0)
	putOne(bucketB, 202, keyB, []byte(`{"v":9}`), 2, 0)
	if overlay.bucketCount.Load() != 2 {
		t.Fatalf("bucketCount=%d, want 2", overlay.bucketCount.Load())
	}

	// Fold only bucketA at generation 2.
	overlay.markBucketFolded(bucketA, 2)
	if overlay.pendingBucket(bucketA) {
		t.Fatal("bucketA must not remain pending after markBucketFolded")
	}
	if !overlay.pendingBucket(bucketB) {
		t.Fatal("bucketB must remain pending after folding bucketA")
	}
	if overlay.bucketCount.Load() != 1 {
		t.Fatalf("bucketCount=%d, want 1", overlay.bucketCount.Load())
	}

	// Newer reader at gen 3: bucketA is skipped, bucketB is still visible.
	if _, disp, _ := overlay.lookup(bucketA, 101, keyA, 3); disp != primaryUnifiedOverlayMissing {
		t.Fatalf("gen 3 bucketA disp=%v, want missing", disp)
	}
	if got, disp, _ := overlay.lookup(bucketB, 202, keyB, 3); disp != primaryUnifiedOverlayValue || string(got) != `{"v":9}` {
		t.Fatalf("gen 3 bucketB disp=%v got=%q", disp, got)
	}
	// Concurrent older reader at gen 2 still observes bucketA.
	if got, disp, _ := overlay.lookup(bucketA, 101, keyA, 2); disp != primaryUnifiedOverlayValue || string(got) != `{"v":1}` {
		t.Fatalf("gen 2 bucketA disp=%v got=%q", disp, got)
	}

	// Re-activate bucketA at gen 4, then fold it again at gen 5 while both
	// gen 2 and gen 4 snapshots remain readable.
	putOne(bucketA, 101, keyA, []byte(`{"v":2}`), 4, 0)
	if overlay.bucketCount.Load() != 2 || !overlay.pendingBucket(bucketA) {
		t.Fatalf("re-activated bucketA: bucketCount=%d pending=%v", overlay.bucketCount.Load(), overlay.pendingBucket(bucketA))
	}
	overlay.markBucketFolded(bucketA, 5)
	if got, disp, _ := overlay.lookup(bucketA, 101, keyA, 2); disp != primaryUnifiedOverlayValue || string(got) != `{"v":1}` {
		t.Fatalf("gen 2 after second fold: disp=%v got=%q", disp, got)
	}
	if got, disp, _ := overlay.lookup(bucketA, 101, keyA, 4); disp != primaryUnifiedOverlayValue || string(got) != `{"v":2}` {
		t.Fatalf("gen 4 after second fold: disp=%v got=%q", disp, got)
	}
	if _, disp, _ := overlay.lookup(bucketA, 101, keyA, 6); disp != primaryUnifiedOverlayMissing {
		t.Fatalf("gen 6 after second fold: disp=%v, want missing", disp)
	}
	// Folding bucketB drains the overlay completely.
	overlay.markBucketFolded(bucketB, 6)
	if overlay.hasPending() || overlay.bucketCount.Load() != 0 {
		t.Fatalf("expected empty pending set: hasPending=%v bucketCount=%d", overlay.hasPending(), overlay.bucketCount.Load())
	}
}

func TestWaitingRowsFoldZeroAllocs(t *testing.T) {
	overlay := newTestPrimaryUnifiedOverlay(1<<20, primaryUnifiedOverlayBuckets)
	bucket := storeio.BucketID(33)
	key := []byte("00000033")
	val := []byte(`{"n":33,"s":"zero"}`)
	const hash = uint64(333)
	mut := []primaryUnifiedOverlayBatchMutation{{
		bucket:          bucket,
		hash:            hash,
		key:             key,
		value:           val,
		rawDelta:        len(val),
		countDelta:      1,
		kind:            primaryUnifiedOverlayPut,
		stableSlot:      0,
		fixedLeafBytes:  overlay.maxLeafBytes,
		reservationWide: true,
	}}
	// Warm once so foldInline/bucket directory are populated.
	prep, err := overlay.prepareBatch(1, mut)
	if err != nil {
		t.Fatal(err)
	}
	overlay.publishBatch(&prep)
	overlay.markBucketFolded(bucket, 2)

	allocs := alloctest.PerRun(50, func() {
		_, disp, _ := overlay.lookup(bucket, hash, key, 3)
		if disp != primaryUnifiedOverlayMissing {
			t.Fatal("expected folded miss")
		}
		_, disp, _ = overlay.lookup(bucket, hash, key, 1)
		if disp != primaryUnifiedOverlayValue {
			t.Fatal("expected pre-fold hit")
		}
		if got := overlay.bucketStaleBefore(bucket, 3); got != 2 {
			t.Fatalf("bucketStaleBefore(3)=%d, want 2", got)
		}
	})
	if allocs != 0 {
		t.Fatalf("lookup/bucketStaleBefore allocs/run = %.2f, want 0", allocs)
	}

	// Verify markBucketFolded within foldInline capacity allocates 0.
	prep, err = overlay.prepareBatch(4, mut)
	if err != nil {
		t.Fatal(err)
	}
	overlay.publishBatch(&prep)
	foldAllocs := alloctest.PerRun(1, func() {
		overlay.markBucketFolded(bucket, 5)
	})
	if foldAllocs != 0 {
		t.Fatalf("markBucketFolded allocs/run = %.2f, want 0", foldAllocs)
	}
}

func TestWaitingRowsPerLeafFoldConcurrentReaders(t *testing.T) {
	const loaded = 9000
	r := rand.New(rand.NewSource(99))
	key := func(i int) string { return fmt.Sprintf("%08d", i) }
	value := func() []byte { return fmt.Appendf(nil, `{"n":%d,"s":"user%d"}`, r.Intn(1000), r.Intn(100000)) }
	records := make([]PrimaryBulkRecord, loaded)
	for i := range loaded {
		records[i] = PrimaryBulkRecord{Key: key(i * 10), Value: value()}
	}
	f, err := os.Create(filepath.Join(t.TempDir(), "concurrent.vjc"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	opts := Options{
		Backend:           BackendPortable,
		Durability:        DurabilitySync,
		MaxDocumentBytes:  64 << 10,
		MaxBatchDocuments: 256,
		MaxBatchBytes:     1 << 20,
	}
	if _, err := CreateFromRecords(records, f, opts); err != nil {
		t.Fatal(err)
	}
	c, err := Open(f, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	var stop atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for readerID := range 2 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(1000 + id)))
			var buf []byte
			for !stop.Load() {
				snap, sErr := c.Snapshot()
				if sErr != nil {
					errCh <- sErr
					return
				}
				k := fmt.Appendf(nil, "%08d", rng.Intn(loaded*10))
				var found bool
				buf, found, sErr = snap.AppendRaw(buf[:0], k)
				snap.Close()
				if sErr != nil {
					errCh <- sErr
					return
				}
				_ = found
			}
		}(readerID)
	}
	// Hammer random batches across waiting leaves and full-leaf splits.
	for step := range 120 {
		batchSize := []int{1, 16, 64, 128}[step%4]
		if err := c.Update(func(w *WriteBatch) error {
			for range batchSize {
				k := key(r.Intn(loaded * 10))
				if r.Intn(6) == 0 {
					if err := w.Delete([]byte(k)); err != nil {
						return err
					}
				} else {
					if err := w.Put([]byte(k), value()); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("step %d: %v", step, err)
		}
	}
	stop.Store(true)
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}
}

// BenchmarkWaitingRowsFullLeafBurst fills 97 leaves with waiting rows, then
// hammers one leaf until it forces a rewrite/split while checking how many
// unrelated waiting buckets remain untouched in RAM.
func BenchmarkWaitingRowsFullLeafBurst(b *testing.B) {
	const loaded = 200_000
	r := rand.New(rand.NewSource(7))
	key := func(i int) string { return fmt.Sprintf("%08d", i) }
	value := func() []byte { return fmt.Appendf(nil, `{"n":%d,"s":"user%d"}`, r.Intn(1000), r.Intn(100000)) }
	records := make([]PrimaryBulkRecord, loaded)
	for i := range loaded {
		records[i] = PrimaryBulkRecord{Key: key(i * 10), Value: value()}
	}
	f, err := os.Create(filepath.Join(b.TempDir(), "burst.vjc"))
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	opts := Options{
		Backend:            BackendPortable,
		Durability:         DurabilityBufferedVisible,
		RecoveryJournal:    true,
		CheckpointStrength: CheckpointPowerSafe,
		MaxDocumentBytes:   64 << 10,
		MaxBatchDocuments:  256,
		MaxBatchBytes:      1 << 20,
	}
	if _, err := CreateFromRecords(records, f, opts); err != nil {
		b.Fatal(err)
	}
	c, err := Open(f, opts)
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	// Seed random batches so leaves split and hold waiting rows.
	for range 32 {
		if err := c.Update(func(w *WriteBatch) error {
			for range 64 {
				if err := w.Put(fmt.Appendf(nil, "%08d", r.Intn(loaded*10)), value()); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
	const hotLeafBatch = 64
	hotKeys := make([][][]byte, 64)
	hotVals := make([][][]byte, 64)
	for bi := range hotKeys {
		hotKeys[bi] = make([][]byte, hotLeafBatch)
		hotVals[bi] = make([][]byte, hotLeafBatch)
		for j := range hotLeafBatch {
			// Fresh distinct keys clustered into the very first leaf range
			// (0..10000), forcing leaf 0 to fold/split while leaves 1..96 wait.
			id := bi*hotLeafBatch + j
			hotKeys[bi][j] = fmt.Appendf(nil, "%08d", id*2+1)
			hotVals[bi][j] = fmt.Appendf(nil, `{"n":%d,"s":"hot%08d"}`, id, id)
		}
	}
	beforeBuckets := c.primaryUnifiedOverlay.bucketCount.Load()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bi := i % len(hotKeys)
		if err := c.Update(func(w *WriteBatch) error {
			for j := range hotLeafBatch {
				if err := w.Put(hotKeys[bi][j], hotVals[bi][j]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	afterBuckets := c.primaryUnifiedOverlay.bucketCount.Load()
	b.ReportMetric(float64(beforeBuckets), "bucketsBefore")
	b.ReportMetric(float64(afterBuckets), "bucketsAfter")
	b.ReportMetric(float64(c.primaryRouter.Load().Len()), "leaves")
}

func TestWaitingRowsSplitFoldByteBudgetAndZeroAllocs(t *testing.T) {
	const arenaBytes = 512 << 10
	overlay := newTestPrimaryUnifiedOverlay(arenaBytes, primaryUnifiedOverlayBuckets)
	if overlay.waitingByteLimit == 0 || overlay.waitingByteLimit > arenaBytes {
		t.Fatalf("waitingByteLimit=%d outside (0, %d]", overlay.waitingByteLimit, arenaBytes)
	}
	bucketA := storeio.BucketID(1)
	bucketB := storeio.BucketID(2)
	bigVal := make([]byte, 3964) // matches #1178 inline limit
	for i := range bigVal {
		bigVal[i] = 'a'
	}
	put := func(b storeio.BucketID, id int, gen uint64) {
		t.Helper()
		key := fmt.Appendf(nil, "%08d", id)
		mut := []primaryUnifiedOverlayBatchMutation{{
			bucket:          b,
			hash:            uint64(id)*0x9e3779b97f4a7c15 + 1,
			key:             key,
			value:           bigVal,
			rawDelta:        len(bigVal),
			countDelta:      1,
			kind:            primaryUnifiedOverlayPut,
			stableSlot:      uint8(id % 256),
			fixedLeafBytes:  overlay.maxLeafBytes,
			reservationWide: true,
		}}
		prep, err := overlay.prepareBatch(gen, mut)
		if err != nil {
			t.Fatal(err)
		}
		overlay.publishBatch(&prep)
	}
	// Fill until waitingBytesExceeded triggers well before record cap (32768).
	count := 0
	for !overlay.waitingBytesExceeded() && count < 200 {
		b := bucketA
		if count%2 == 1 {
			b = bucketB
		}
		put(b, count, uint64(count+1))
		count++
	}
	if !overlay.waitingBytesExceeded() || count >= 200 {
		t.Fatalf("expected byte budget cap to trigger on 3964B docs: exceeded=%v count=%d waiting=%d limit=%d",
			overlay.waitingBytesExceeded(), count, overlay.waitingBytes.Load(), overlay.waitingByteLimit)
	}
	beforeA := overlay.bucketWaitingBytes(bucketA)
	beforeB := overlay.bucketWaitingBytes(bucketB)
	if beforeA+beforeB != overlay.waitingBytes.Load() {
		t.Fatalf("waitingBytes mismatch: A=%d B=%d total=%d", beforeA, beforeB, overlay.waitingBytes.Load())
	}
	overlay.markBucketFolded(bucketA, uint64(count+1))
	if got := overlay.waitingBytes.Load(); got != beforeB {
		t.Fatalf("after folding A: waitingBytes=%d, want %d", got, beforeB)
	}
	if overlay.waitingBytesExceeded() {
		t.Fatal("folding bucketA should relieve waitingBytesExceeded")
	}

	// Warm zero-alloc gate on byte-budget checks and pending-parent topology check.
	// Attach a real compact leaf (no overflow rows) matching #1283's volatileRef admission check.
	f, err := os.Create(filepath.Join(t.TempDir(), "pending.vjc"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	tbl, err := Create(f, Options{
		Backend:            BackendPortable,
		Durability:         DurabilityBufferedVisible,
		RecoveryJournal:    true,
		CheckpointStrength: CheckpointPowerSafe,
		InlineValueBytes:   3964,
		MaxDocumentBytes:   64 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()
	if _, err := tbl.Put([]byte("k"), []byte(`{"a":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}
	route, ok := tbl.primaryRouter.Load().RouteAtRank(0)
	if !ok {
		t.Fatal("expected primary route after Flush")
	}
	tbl.primaryPendingParents = []filePrimaryPendingParent{
		{resident: route, volatileRef: route.Ref},
	}
	defer func() { tbl.primaryPendingParents = nil }()
	allocs := alloctest.PerRun(50, func() {
		_ = overlay.waitingBytesExceeded()
		_ = overlay.bucketWaitingBytes(bucketB)
		_ = overlay.nearFull()
		if !tbl.canAbsorbOverlayIntoBatchTopology(route.Bucket) {
			t.Fatal("expected single pending parent on source to be absorbable")
		}
	})
	if allocs != 0 {
		t.Fatalf("byte-budget/pending-parent checks allocs/run = %.2f, want 0", allocs)
	}
}

func BenchmarkWaitingRowsLargeDocs(b *testing.B) {
	const loaded = 1000
	bigDoc := func(i int) []byte {
		pad := make([]byte, 3900)
		for j := range pad {
			pad[j] = byte('a' + (i+j)%26)
		}
		return fmt.Appendf(nil, `{"id":%d,"p":"%s"}`, i, pad)
	}
	records := make([]PrimaryBulkRecord, loaded)
	for i := range loaded {
		records[i] = PrimaryBulkRecord{Key: fmt.Sprintf("%08d", i*10), Value: bigDoc(i)}
	}
	f, err := os.Create(filepath.Join(b.TempDir(), "largedocs.vjc"))
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	opts := Options{
		Backend:            BackendPortable,
		Durability:         DurabilityBufferedVisible,
		RecoveryJournal:    true,
		CheckpointStrength: CheckpointPowerSafe,
		InlineValueBytes:   3964,
		MaxDocumentBytes:   64 << 10,
		MaxBatchDocuments:  256,
		MaxBatchBytes:      2 << 20,
	}
	if _, err := CreateFromRecords(records, f, opts); err != nil {
		b.Fatal(err)
	}
	c, err := Open(f, opts)
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	var peakWaiting int64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := c.Update(func(w *WriteBatch) error {
			for j := range 16 {
				id := (i*16 + j) % (loaded * 10)
				if err := w.Put(fmt.Appendf(nil, "%08d", id), bigDoc(id)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
		if w := c.primaryUnifiedOverlay.waitingBytes.Load(); w > peakWaiting {
			peakWaiting = w
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(peakWaiting), "peakWaitB")
	b.ReportMetric(float64(c.primaryUnifiedOverlay.waitingByteLimit), "waitLimitB")
}

func TestWaitingRowsUnindexedPendingParentSplitVerify(t *testing.T) {
	const loaded = 9000
	r := rand.New(rand.NewSource(17))
	records := make([]PrimaryBulkRecord, loaded)
	for i := range loaded {
		records[i] = PrimaryBulkRecord{
			Key:   fmt.Sprintf("%08d", i*10),
			Value: fmt.Appendf(nil, `{"n":%d,"s":"user%d"}`, r.Intn(1000), r.Intn(100000)),
		}
	}
	f, err := os.Create(filepath.Join(t.TempDir(), "verify.vjc"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	opts := Options{
		Backend:            BackendPortable,
		Durability:         DurabilityBufferedVisible,
		RecoveryJournal:    true,
		CheckpointStrength: CheckpointPowerSafe,
		MaxDocumentBytes:   64 << 10,
		MaxBatchDocuments:  256,
		MaxBatchBytes:      1 << 20,
	}
	if _, err := CreateFromRecords(records, f, opts); err != nil {
		t.Fatal(err)
	}
	c, err := Open(f, opts)
	if err != nil {
		t.Fatal(err)
	}
	// Trigger pending-parent splits on leaf 0 while other leaves wait.
	for i := range 24 {
		if err := c.Update(func(w *WriteBatch) error {
			for j := range 64 {
				id := i*64 + j
				if err := w.Put(fmt.Appendf(nil, "%08d", id*2+1), fmt.Appendf(nil, `{"n":%d,"s":"hot%08d"}`, id, id)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	report, err := Verify(f)
	if err != nil {
		t.Fatal(err)
	}
	if !report.OK() {
		t.Fatalf("verify findings after unindexed pending-parent split: %+v", report.Findings)
	}
}
