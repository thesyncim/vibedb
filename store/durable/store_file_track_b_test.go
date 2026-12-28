package durable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

func TestLazyExactIndexOpenAndOnDemandOverlaySlabs(t *testing.T) {
	opts := Options{
		Backend:       BackendPortable,
		ResidentBytes: 64 << 20,
		Durability:    DurabilityBufferedVisible,
		Indexes: []store.IndexDefinition{
			{Name: "country", Paths: []string{"/country"}},
			{Name: "country_active", Paths: []string{"/country", "/active"}},
		},
	}
	path, opts := buildTrackBIndexedFile(t, t.TempDir(), 2_000, opts)

	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	// 1. Open must validate ExactIndexRoot + catalog eagerly while leaving
	// live table, term leaves, and all 7 overlay slabs unmaterialized.
	coll, err := Open(file, opts)
	if err != nil {
		t.Fatal(err)
	}
	if coll.primaryEpoch == nil {
		t.Fatal("indexed table opened without primaryEpoch")
	}
	if coll.primaryEpoch.hydrated.Load() {
		t.Fatal("Open eagerly hydrated exact-index leaves")
	}
	if coll.primaryExactReady.Load() {
		t.Fatal("Open eagerly marked primaryExactReady")
	}
	if coll.primaryEpoch.live != nil {
		t.Fatal("Open eagerly built primaryEpoch.live")
	}
	for i := range coll.primaryEpoch.exact {
		if coll.primaryEpoch.exact[i].leaves != nil {
			t.Fatalf("Open eagerly hydrated index %d leaves", i)
		}
		if len(coll.primaryEpoch.exact[i].catalog) == 0 {
			t.Fatalf("Open did not validate/record index %d catalog refs", i)
		}
	}
	if coll.primaryEpoch.overlayAllocated() {
		t.Fatal("Open eagerly allocated primaryExactEpoch overlay slabs")
	}

	// 2. Point reads, full scans, and IndexProbeMemoryBound must NOT hydrate.
	got, found, err := coll.AppendRaw(nil, []byte("k000042"))
	if err != nil || !found || len(got) == 0 {
		t.Fatalf("AppendRaw found=%v err=%v", found, err)
	}
	snap, err := coll.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	bound, err := snap.IndexProbeMemoryBound()
	if err != nil {
		t.Fatal(err)
	}
	if bound.MaskCount == 0 {
		t.Fatal("unhydrated IndexProbeMemoryBound reported MaskCount == 0 for populated store")
	}
	scanned := 0
	if err := snap.RangeRaw(func(_, _ []byte) error {
		scanned++
		return nil
	}); err != nil || scanned != 2_000 {
		t.Fatalf("RangeRaw scanned=%d err=%v", scanned, err)
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	if coll.primaryEpoch.hydrated.Load() || coll.primaryEpoch.overlayAllocated() {
		t.Fatal("point reads / RangeRaw / IndexProbeMemoryBound hydrated exact index or overlay")
	}

	// 3. Closing an untouched opened table must NOT hydrate.
	epochBeforeClose := coll.primaryEpoch
	if err := coll.Close(); err != nil {
		t.Fatal(err)
	}
	if epochBeforeClose.hydrated.Load() || epochBeforeClose.overlayAllocated() {
		t.Fatal("Close on untouched indexed table hydrated exact index")
	}

	// 4. Reopen and issue first exact-index probe: hydrates leaves + live,
	// while keeping overlay slabs nil (read-only path).
	coll, err = Open(file, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer coll.Close()

	needle := primaryExactTestNeedle(t, `"c042"`)
	snap, err = coll.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var ws IndexWorkspace
	masks := make([]store.Mask, 0, 128)
	masks, err = snap.AppendIndexMasksInto(masks[:0], &ws, "country", needle)
	if err != nil || primaryExactMaskRows(masks) != 10 {
		t.Fatalf("first exact probe rows=%d err=%v, want 10", primaryExactMaskRows(masks), err)
	}
	if !coll.primaryEpoch.hydrated.Load() || !coll.primaryExactReady.Load() {
		t.Fatal("first exact probe did not hydrate exact index")
	}
	if coll.primaryEpoch.overlayAllocated() {
		t.Fatal("read-only exact probe allocated write overlay slabs")
	}
	// Warm exact probe must stay 0 allocs/op (single atomic ready load).
	allocs := alloctest.PerRun(100, func() {
		var runErr error
		masks, runErr = snap.AppendIndexMasksInto(masks[:0], &ws, "country", needle)
		if runErr != nil {
			panic(runErr)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm exact probe allocated %.2f times, want 0", allocs)
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}

	// 5. First indexed write allocates overlay slabs lazily and updates postings.
	if _, err := coll.Put(
		[]byte("k000042"),
		[]byte(`{"country":"c999","active":true,"region":"r00","row":42,"pad":"0123456789abcdef"}`),
	); err != nil {
		t.Fatal(err)
	}
	if !coll.primaryEpoch.overlayAllocated() {
		t.Fatal("first indexed write did not materialize overlay slabs")
	}
	if gotKeys := primaryExactTestKeys(t, coll, "country", primaryExactTestNeedle(t, `"c999"`)); !slices.Equal(gotKeys, []string{"k000042"}) {
		t.Fatalf("post-write c999 keys = %v", gotKeys)
	}
	if err := coll.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := coll.Close(); err != nil {
		t.Fatal(err)
	}
	verifyReport, err := Verify(file)
	if err != nil {
		t.Fatal(err)
	}
	if !verifyReport.OK() {
		t.Fatalf("Verify findings after lazy-open write: %+v", verifyReport.Findings)
	}
}

func TestLazyExactIndexConcurrentHydrationAndCloseRace(t *testing.T) {
	opts := Options{
		Backend:       BackendPortable,
		ResidentBytes: 64 << 20,
		Durability:    DurabilityBufferedVisible,
		Indexes: []store.IndexDefinition{
			{Name: "country", Paths: []string{"/country"}},
			{Name: "country_active", Paths: []string{"/country", "/active"}},
		},
	}
	path, opts := buildTrackBIndexedFile(t, t.TempDir(), 1_500, opts)
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	coll, err := Open(file, opts)
	if err != nil {
		t.Fatal(err)
	}
	if coll.primaryEpoch.hydrated.Load() {
		t.Fatal("expected unhydrated exact epoch right after Open")
	}

	// Capture a snapshot BEFORE hydration and BEFORE any writes.
	snap0, err := coll.Snapshot()
	if err != nil {
		t.Fatal(err)
	}

	// Race 8 concurrent exact-index readers (including snap0) against 2 writers.
	const readers = 8
	const writers = 2
	var start sync.WaitGroup
	var wg sync.WaitGroup
	start.Add(1)
	wg.Add(readers + writers)

	needle42 := primaryExactTestNeedle(t, `"c042"`)
	needle07 := primaryExactTestNeedle(t, `"c007"`)

	for r := range readers {
		go func(id int) {
			defer wg.Done()
			start.Wait()
			var ws IndexWorkspace
			var masks []store.Mask
			for iter := range 16 {
				s := snap0
				owned := false
				if id != 0 || iter%2 == 1 {
					var sErr error
					s, sErr = coll.Snapshot()
					if sErr != nil {
						t.Errorf("reader %d snapshot: %v", id, sErr)
						return
					}
					owned = true
				}
				var mErr error
				masks, mErr = s.AppendIndexMasksInto(masks[:0], &ws, "country", needle42)
				if mErr != nil {
					t.Errorf("reader %d probe: %v", id, mErr)
					if owned {
						_ = s.Close()
					}
					return
				}
				rows := 0
				if err := s.RangeMasksRaw(masks, func(_, _ []byte) error {
					rows++
					return nil
				}); err != nil {
					t.Errorf("reader %d RangeMasksRaw: %v", id, err)
				}
				if id == 0 && !owned && rows == 0 {
					t.Errorf("pre-write snap0 saw 0 rows for c042")
				}
				_, _, rErr := s.AppendIndexRangeCandidateMasksInto(
					masks[:0], &ws, "country",
					store.IndexRange{
						HasLower: true, Lower: needle07, LowerInclusive: true,
						HasUpper: true, Upper: needle42, UpperInclusive: true,
					},
				)
				if rErr != nil {
					t.Errorf("reader %d range probe: %v", id, rErr)
				}
				if owned {
					_ = s.Close()
				}
			}
		}(r)
	}

	for w := range writers {
		go func(id int) {
			defer wg.Done()
			start.Wait()
			for i := range 25 {
				key := fmt.Appendf(nil, "new-%d-%03d", id, i)
				doc := fmt.Appendf(
					nil,
					`{"country":"c%03d","active":true,"region":"r01","row":%d,"pad":"0123456789abcdef"}`,
					(id*50+i)%200, 10000+id*100+i,
				)
				if _, err := coll.Put(key, doc); err != nil {
					t.Errorf("writer %d put %d: %v", id, i, err)
					return
				}
			}
		}(w)
	}

	start.Done()
	wg.Wait()

	// Verify snap0 STILL reads the pre-write exact count cleanly.
	var ws IndexWorkspace
	snap0Masks, err := snap0.AppendIndexMasksInto(nil, &ws, "country", needle42)
	if err != nil {
		t.Fatal(err)
	}
	if got := primaryExactMaskRows(snap0Masks); got != 8 {
		// 1500 rows with row%200 == 42 -> rows 42,242,442,642,842,1042,1242,1442 = 8 rows.
		t.Fatalf("snap0 c042 rows = %d, want 8", got)
	}
	if err := snap0.Close(); err != nil {
		t.Fatal(err)
	}
	if err := coll.Close(); err != nil {
		t.Fatal(err)
	}

	// Also verify Close while an unhydrated snapshot is actively probing does
	// not race c.cache teardown (generation lease keeps cache pinned).
	coll2, err := Open(file, opts)
	if err != nil {
		t.Fatal(err)
	}
	pinSnap, err := coll2.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var closeErr atomic.Pointer[error]
	var closeWG sync.WaitGroup
	closeWG.Add(1)
	go func() {
		defer closeWG.Done()
		err := coll2.Close()
		closeErr.Store(&err)
	}()
	// Probe on pinSnap concurrently with Close(): lease pins c.cache.
	if _, probeErr := pinSnap.AppendIndexMasks(nil, "country", needle42); probeErr != nil {
		t.Fatalf("pinned snapshot probe during Close: %v", probeErr)
	}
	closeWG.Wait()
	if err := pinSnap.Close(); err != nil {
		t.Fatal(err)
	}
	// Retry final Close after pinSnap releases its lease.
	if err := coll2.Close(); err != nil {
		t.Fatalf("final Close after snapshot release: %v", err)
	}
}

func TestPrimaryEpochPoolCapsSlabRetention(t *testing.T) {
	coll := &Table{
		primaryEpochPool: make([]*primaryExactEpoch, 0, primaryEpochPoolMaxSlabRetained),
	}
	epochs := make([]*primaryExactEpoch, 5)
	for i := range epochs {
		ep := newPrimaryExactEpoch(1)
		ep.ensureOverlayLocked()
		if !ep.overlayAllocated() {
			t.Fatalf("epoch %d overlay not allocated", i)
		}
		epochs[i] = ep
		coll.returnPrimaryExactEpochLocked(ep)
	}
	if got := len(coll.primaryEpochPool); got != primaryEpochPoolMaxSlabRetained {
		t.Fatalf("primaryEpochPool len = %d, want capped at %d",
			got, primaryEpochPoolMaxSlabRetained)
	}
	for i := 0; i < primaryEpochPoolMaxSlabRetained; i++ {
		if !epochs[i].overlayAllocated() {
			t.Fatalf("pooled epoch %d lost warm overlay slabs", i)
		}
	}
	for i := primaryEpochPoolMaxSlabRetained; i < len(epochs); i++ {
		if epochs[i].overlayAllocated() {
			t.Fatalf("excess retired epoch %d retained overlay slabs", i)
		}
	}
}

func TestIdleTableLazyScratchAndOverflowRetireShrink(t *testing.T) {
	opts := Options{
		Backend:          BackendPortable,
		ResidentBytes:    64 << 20,
		Durability:       DurabilityBufferedVisible,
		InlineValueBytes: 256,
		MaxDocumentBytes: 32 << 10,
	}
	file, err := os.CreateTemp(t.TempDir(), "idle-scratch-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	coll, err := Create(file, opts)
	if err != nil {
		t.Fatal(err)
	}
	checkIdle := func(phase string, c *Table) {
		t.Helper()
		if c.primaryPendingOverflowRetire != nil {
			t.Fatalf("%s: primaryPendingOverflowRetire eagerly allocated cap=%d",
				phase, cap(c.primaryPendingOverflowRetire))
		}
		if c.journalDeltaDescs != nil {
			t.Fatalf("%s: journalDeltaDescs eagerly allocated cap=%d",
				phase, cap(c.journalDeltaDescs))
		}
		if c.freeScratchBlock != nil {
			t.Fatalf("%s: freeScratchBlock eagerly allocated bytes=%d",
				phase, c.freeScratchBlock.Len())
		}
		if c.freeAllocMark != nil {
			t.Fatalf("%s: freeAllocMark eagerly allocated len=%d",
				phase, len(c.freeAllocMark))
		}
		if c.overflowPageScratch != nil || c.overflowValueScratch != nil {
			t.Fatalf("%s: overflow scratch eagerly allocated", phase)
		}
		if st := c.Stats(); st.FreeScratchCapacityBytes != 0 || st.FreeScratchExternalBytes != 0 {
			t.Fatalf("%s: Stats reported non-zero idle free scratch: %+v", phase, st)
		}
	}
	checkIdle("Create", coll)
	if err := coll.Close(); err != nil {
		t.Fatal(err)
	}

	coll, err = Open(file, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer coll.Close()
	checkIdle("Open", coll)

	// Write and flush an overflow document so it becomes a durable overflow chain.
	big1 := fmt.Appendf(nil, `{"v":1,"pad":%q}`, strings.Repeat("a", 8<<10))
	big2 := fmt.Appendf(nil, `{"v":2,"pad":%q}`, strings.Repeat("b", 8<<10))
	if _, err := coll.Put([]byte("ov-key"), big1); err != nil {
		t.Fatal(err)
	}
	if err := coll.Flush(); err != nil {
		t.Fatal(err)
	}
	// Overwriting the durable overflow value retires its chain lazily into a
	// small initial queue (not 65,536 entries!).
	if _, err := coll.Put([]byte("ov-key"), big2); err != nil {
		t.Fatal(err)
	}
	if len(coll.primaryPendingOverflowRetire) == 0 {
		t.Fatal("expected durable overflow retirement to be queued")
	}
	if cap(coll.primaryPendingOverflowRetire) >= 1024 {
		t.Fatalf("lazy primaryPendingOverflowRetire over-allocated cap=%d",
			cap(coll.primaryPendingOverflowRetire))
	}
	// Grow beyond shrink threshold and verify checkpoint drain shrinks it back.
	coll.writer.Lock()
	if err := coll.ensurePrimaryPendingOverflowRetireCapacityLocked(
		primaryPendingOverflowRetireShrinkThreshold + 64,
	); err != nil {
		coll.writer.Unlock()
		t.Fatal(err)
	}
	coll.writer.Unlock()
	if cap(coll.primaryPendingOverflowRetire) <= primaryPendingOverflowRetireShrinkThreshold {
		t.Fatal("expected capacity above shrink threshold")
	}
	if err := coll.Flush(); err != nil {
		t.Fatal(err)
	}
	if coll.primaryPendingOverflowRetire != nil {
		t.Fatalf("drained excess primaryPendingOverflowRetire was not shrunk: cap=%d",
			cap(coll.primaryPendingOverflowRetire))
	}

	// Verify freeScratchBlock starts small and grows cleanly across tiers.
	coll.writer.Lock()
	if err := coll.ensureFreeScratchCapacityLocked(1, 1); err != nil {
		coll.writer.Unlock()
		t.Fatal(err)
	}
	initialBlockBytes := coll.freeScratchBlock.Len()
	if err := coll.ensureFreeScratchCapacityLocked(
		fileFreeScratchInitialFenced*2, fileFreeScratchInitialImage*2,
	); err != nil {
		coll.writer.Unlock()
		t.Fatal(err)
	}
	grownBlockBytes := coll.freeScratchBlock.Len()
	coll.writer.Unlock()
	if grownBlockBytes <= initialBlockBytes {
		t.Fatalf("freeScratchBlock did not grow: initial=%d grown=%d",
			initialBlockBytes, grownBlockBytes)
	}
	if st := coll.Stats(); st.FreeScratchCapacityBytes != uint64(grownBlockBytes) {
		t.Fatalf("Stats FreeScratchCapacityBytes=%d want %d",
			st.FreeScratchCapacityBytes, grownBlockBytes)
	}
}

func TestRepackBoundedStreamingAndExactArenaPrealloc(t *testing.T) {
	// Verify ceiling math: min(default 16 MiB, ResidentBytes/2).
	if got := repackBulkArenaCeiling(Options{}); got != 16<<20 {
		t.Fatalf("default ceiling = %d, want %d", got, 16<<20)
	}
	if got := repackBulkArenaCeiling(Options{ResidentBytes: 8 << 20}); got != 4<<20 {
		t.Fatalf("8MiB resident ceiling = %d, want %d", got, 4<<20)
	}
	if got := repackBulkArenaCeiling(Options{ResidentBytes: 128 << 20}); got != 16<<20 {
		t.Fatalf("128MiB resident ceiling = %d, want %d", got, 16<<20)
	}

	// Build an indexed inline store (~250 KiB payload), then force the bulk
	// ceiling down to 64 KiB so Repack MUST bypass the whole-DB in-RAM arena
	// and stream cleanly through the bounded WriteBatch path.
	opts := Options{
		Backend:       BackendPortable,
		ResidentBytes: 64 << 20,
		Durability:    DurabilityBufferedVisible,
		Indexes: []store.IndexDefinition{
			{Name: "country", Paths: []string{"/country"}},
		},
	}
	dir := t.TempDir()
	srcPath, opts := buildTrackBIndexedFile(t, dir, 2_500, opts)

	prevCap := repackBulkArenaMaxBytes
	repackBulkArenaMaxBytes = 64 << 10
	defer func() { repackBulkArenaMaxBytes = prevCap }()

	srcFile, err := os.OpenFile(srcPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer srcFile.Close()
	outPath := filepath.Join(dir, "streamed_repack.vibe")
	outFile, err := os.OpenFile(outPath, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer outFile.Close()

	report, err := Repack(srcFile, outFile, opts)
	if err != nil {
		t.Fatalf("bounded streaming Repack: %v", err)
	}
	if report.Documents != 2_500 {
		t.Fatalf("Repack documents = %d, want 2500", report.Documents)
	}

	verifyReport, err := Verify(outFile)
	if err != nil {
		t.Fatal(err)
	}
	if !verifyReport.OK() {
		t.Fatalf("streamed Repack failed Verify: %+v", verifyReport.Findings)
	}

	reopened, err := Open(outFile, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := reopened.Len(); got != 2_500 {
		t.Fatalf("reopened Len = %d, want 2500", got)
	}
	keys := primaryExactTestKeys(t, reopened, "country", primaryExactTestNeedle(t, `"c042"`))
	if len(keys) == 0 {
		t.Fatal("streamed Repack lost exact index postings")
	}
	got, found, err := reopened.AppendRaw(nil, []byte("k000042"))
	if err != nil || !found || !bytes.Contains(got, []byte(`"c042"`)) {
		t.Fatalf("reopened AppendRaw k000042 = (%q, %v, %v)", got, found, err)
	}
}

func TestPrimaryMutationCombinerPooledZeroAllocAndBufferCap(t *testing.T) {
	// All input is borrowed. Both small and oversized slices must be detached
	// without modifying caller memory. Inspect before handing ownership back.
	for _, n := range []int{8, 64<<10 + 128} {
		key := bytes.Repeat([]byte("k"), n)
		value := bytes.Repeat([]byte("v"), n)
		req := acquirePrimaryMutationRequestBorrowed(primaryMutationPut, key, value)
		done := req.done
		req.nextWake = req
		req.err = ErrClosed
		if !req.reset() || req.key != nil || req.value != nil || req.nextWake != nil || req.err != nil || req.done != done {
			t.Fatalf("reset retained caller state or lost signal channel for %d-byte slices", n)
		}
		if !bytes.Equal(key, bytes.Repeat([]byte("k"), n)) || !bytes.Equal(value, bytes.Repeat([]byte("v"), n)) {
			t.Fatal("reset changed borrowed buffers")
		}
		req.release()
	}

	// Verify warm submitPrimaryMutation + takePrimaryMutationGroup + signal
	// runs at 0 allocs/op.
	combiner := newPrimaryMutationCombiner(64, 64, 1<<20)
	coll := &Table{mutationCombiner: combiner}
	combiner.mu.Lock()
	combiner.running = true
	combiner.mu.Unlock()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			combiner.mu.Lock()
			for len(combiner.queue) == 0 && !combiner.closed {
				combiner.mu.Unlock()
				select {
				case <-stop:
					return
				default:
					runtime.Gosched()
				}
				combiner.mu.Lock()
			}
			if combiner.closed {
				combiner.mu.Unlock()
				return
			}
			combiner.mu.Unlock()
			group := coll.takePrimaryMutationGroup()
			for i, r := range group {
				group[i] = nil
				r.created = true
				r.signal()
			}
		}
	}()

	key := []byte("zero-alloc-key-01")
	val := []byte(`{"writer":1,"ok":true}`)
	for range 16 {
		if _, _, err := coll.submitPrimaryMutation(primaryMutationPut, key, val); err != nil {
			t.Fatal(err)
		}
	}
	allocs := alloctest.PerRun(200, func() {
		created, _, err := coll.submitPrimaryMutation(primaryMutationPut, key, val)
		if err != nil || !created {
			panic(fmt.Sprintf("submit failed: created=%v err=%v", created, err))
		}
	})
	close(stop)
	for _, pending := range combiner.stop() {
		pending.err = ErrClosed
		pending.signal()
	}
	wg.Wait()
	// Go's race detector intentionally discards 25% of sync.Pool.Put entries to
	// expose use-after-put bugs, so assert strict 0 allocs/op on non-race runs.
	if !raceDetectorEnabled && allocs != 0 {
		t.Fatalf("warm submitPrimaryMutation allocated %.2f allocs/op, want 0", allocs)
	}

	// Verify concurrent submitPrimaryMutation racing with combiner.stop()
	// cleanly returns ErrClosed with zero races or panics.
	combiner2 := newPrimaryMutationCombiner(32, 16, 1<<20)
	coll2 := &Table{mutationCombiner: combiner2}
	combiner2.mu.Lock()
	combiner2.running = true
	combiner2.mu.Unlock()

	const submitters = 16
	var subWG sync.WaitGroup
	subWG.Add(submitters)
	for i := range submitters {
		go func(id int) {
			defer subWG.Done()
			k := fmt.Appendf(nil, "close-race-%02d", id)
			v := []byte(`{"x":1}`)
			_, _, err := coll2.submitPrimaryMutation(primaryMutationPut, k, v)
			if !errors.Is(err, ErrClosed) {
				t.Errorf("submitter %d err = %v, want ErrClosed", id, err)
			}
		}(i)
	}
	// Let some submitters enter queue, then stop and signal all pending.
	for range 50 {
		runtime.Gosched()
	}
	for _, pending := range combiner2.stop() {
		pending.err = ErrClosed
		pending.signal()
	}
	subWG.Wait()
}

func TestPooledScratchDetachesBorrowedRows(t *testing.T) {
	// A shorter final step must also release borrowed views in the unused tail.
	key := []byte("caller")
	records := []storeio.CommonPrimaryLeafRecord{{Key: key}, {Key: key}}
	ws := ingestWorkspace{
		records: records[:1], headKey: key, headValue: key,
		bulkSegLens: []uint16{1}, bulkHeadLens: []uint16{1},
	}
	if !ws.recycle() || cap(ws.records) != len(records) || len(ws.records) != 0 ||
		ws.headKey != nil || ws.headValue != nil || ws.bulkSegLens != nil || ws.bulkHeadLens != nil ||
		records[0].Key != nil || records[1].Key != nil {
		t.Fatal("ingest retained a borrowed view or discarded small scratch")
	}
	ws.arena = make([]byte, 0, ingestPoolMaxArenaBytes+1)
	if ws.recycle() {
		t.Fatal("oversized ingest arena accepted")
	}

	merged := [][]byte{key, key}
	s := columnarMergeScratch{
		merged:   merged[:1],
		existing: make([][]byte, 0, storeio.ColumnarPrimaryLeafMaxRows+1),
	}
	if !s.reset() || s.existing != nil || cap(s.merged) != len(merged) || len(s.merged) != 0 ||
		merged[0] != nil || merged[1] != nil {
		t.Fatal("columnar merge retained borrowed keys or oversized scratch")
	}
	if string(key) != "caller" {
		t.Fatal("reset changed the caller's key")
	}
}
