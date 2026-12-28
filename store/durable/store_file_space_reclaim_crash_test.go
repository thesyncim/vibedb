package durable

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestInlineSpaceReclaimOverwriteChurnNoManualFlush(t *testing.T) {
	path := filepath.Join(t.TempDir(), "churn_noflush.vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Durability:    DurabilityBufferedVisible,
		Backend:       BackendPortable,
		ResidentBytes: 32 << 20,
	}
	c, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}

	const nKeys = 1000
	const batchSize = 50
	const rounds = 20
	wantDocs := make(map[string][]byte, nKeys)
	for rev := 0; rev <= rounds; rev++ {
		for start := 0; start < nKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					k := fmt.Sprintf("key-%06d", i)
					doc := makeUniqueDoc(i, rev)
					if err := b.Put([]byte(k), doc); err != nil {
						return err
					}
					if rev == rounds {
						wantDocs[k] = doc
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	finalSize := statFileSize(t, f)
	t.Logf("OverwriteChurnNoManualFlush (20x, 1000 keys, 0 Flush): final=%d", finalSize)
	if finalSize > 2<<20 {
		t.Fatalf("file grew unbounded without manual Flush: %d bytes", finalSize)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	verifyAndReopen(t, path, opts, wantDocs)
}

func TestInlineSpaceReclaimActiveSnapshotSafety(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap_safe.vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Durability:    DurabilityBufferedVisible,
		Backend:       BackendPortable,
		ResidentBytes: 32 << 20,
	}
	c, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}

	const nKeys = 3000
	const keepKeys = 300
	const batchSize = 50
	for start := 0; start < nKeys; start += batchSize {
		if err := c.Update(func(b *WriteBatch) error {
			for i := start; i < start+batchSize; i++ {
				if err := b.Put([]byte(fmt.Sprintf("key-%06d", i)), makeUniqueDoc(i, 0)); err != nil {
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
	peakSize := statFileSize(t, f)

	// Pin a snapshot BEFORE bulk deleting 90% of documents.
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}

	var stopReader atomic.Bool
	var readerErr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stopReader.Load() {
			count := 0
			if err := snap.RangeRaw(func(_, _ []byte) error {
				count++
				return nil
			}); err != nil {
				readerErr = fmt.Errorf("snapshot scan error: %w", err)
				return
			}
			if count != nKeys {
				readerErr = fmt.Errorf("snapshot saw %d docs, want %d", count, nKeys)
				return
			}
		}
	}()

	for start := keepKeys; start < nKeys; start += batchSize {
		if err := c.Update(func(b *WriteBatch) error {
			for i := start; i < start+batchSize; i++ {
				if err := b.Delete([]byte(fmt.Sprintf("key-%06d", i))); err != nil {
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
	sizeWhilePinned := statFileSize(t, f)
	if sizeWhilePinned < peakSize {
		t.Fatalf("file truncated while active snapshot was pinned: peak=%d pinned=%d", peakSize, sizeWhilePinned)
	}

	stopReader.Store(true)
	wg.Wait()
	if readerErr != nil {
		_ = snap.Close()
		t.Fatal(readerErr)
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}

	// Now that the snapshot is released, the next Flush reclaims and truncates.
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	// Trigger one lightweight write + Flush if no dirty overlay existed.
	if _, err := c.Put([]byte("key-000000"), makeUniqueDoc(0, 1)); err != nil {
		t.Fatal(err)
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	afterReleaseSize := statFileSize(t, f)
	t.Logf("ActiveSnapshotSafety: peak=%d whilePinned=%d afterRelease=%d", peakSize, sizeWhilePinned, afterReleaseSize)
	if afterReleaseSize >= peakSize/2 {
		t.Fatalf("expected >50%% shrink after snapshot release: peak=%d afterRelease=%d", peakSize, afterReleaseSize)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	vf, err := os.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	report, err := Verify(vf)
	_ = vf.Close()
	if err != nil || !report.OK() {
		t.Fatalf("Verify after snapshot-safe reclaim: err=%v findings=%+v", err, report.Findings)
	}
}

func TestInlineSpaceReclaimFaultDeviceCrashSafety(t *testing.T) {
	opts := Options{
		Durability:    DurabilityBufferedVisible,
		Backend:       BackendPortable,
		ResidentBytes: 32 << 20,
	}

	runWorkload := func(plan storeio.FaultPlan) (crashedPath string, commits int, faulted bool) {
		fc := &faultController{plan: plan}
		prev := storeCommitterFactory
		storeCommitterFactory = fc.factory()
		defer func() { storeCommitterFactory = prev }()

		path := filepath.Join(t.TempDir(), "crash.vjc")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		c, err := Create(f, opts)
		if err != nil {
			_ = f.Close()
			return path, 0, fc.device != nil && fc.device.Faulted()
		}

		const nKeys = 1500
		const keepKeys = 150
		const batchSize = 50
		for start := 0; start < nKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					if err := b.Put([]byte(fmt.Sprintf("key-%06d", i)), makeUniqueDoc(i, 0)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				break
			}
		}
		_ = c.Flush()
		if fc.device.Faulted() {
			_ = c.Close()
			_ = f.Close()
			return path, fc.device.Commits(), true
		}

		for start := keepKeys; start < nKeys; start += batchSize {
			if err := c.Update(func(b *WriteBatch) error {
				for i := start; i < start+batchSize; i++ {
					if err := b.Delete([]byte(fmt.Sprintf("key-%06d", i))); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				break
			}
		}
		_ = c.Flush()
		commits = fc.device.Commits()
		faulted = fc.device.Faulted()
		_ = c.Close()
		_ = f.Close()
		return path, commits, faulted
	}

	// Probe pass: discover total commit ordinals (bulk delete + empty leaf
	// reclaim + tail leaf relocation + tail trim + dual-root truncate).
	_, totalCommits, _ := runWorkload(storeio.FaultPlan{})
	if totalCommits < 4 {
		t.Fatalf("expected >=4 device commits in bulk-delete reclaim workload, got %d", totalCommits)
	}

	phases := []storeio.FaultPhase{
		storeio.FaultAfterDataWrite,
		storeio.FaultAfterBarrier,
		storeio.FaultTornRoot,
		storeio.FaultAfterRootWrite,
		storeio.FaultAfterFinalSync,
	}

	// Inject crashes across the last 10 commits (covering the delete fold,
	// empty-leaf removals, tail relocation, tail trim, and dual-root advance).
	startOrdinal := max(1, totalCommits-10)
	checked := 0
	for ordinal := startOrdinal; ordinal < totalCommits; ordinal++ {
		for _, phase := range phases {
			plan := storeio.FaultPlan{
				Commit: ordinal,
				Phase:  phase,
			}
			crashedPath, _, faulted := runWorkload(plan)
			if !faulted {
				continue
			}
			checked++
			// Verify crashed image offline.
			vf, err := os.OpenFile(crashedPath, os.O_RDONLY, 0)
			if err != nil {
				t.Fatalf("ordinal=%d phase=%v open verify: %v", ordinal, phase, err)
			}
			report, err := Verify(vf)
			_ = vf.Close()
			if err != nil || !report.OK() {
				t.Fatalf("ordinal=%d phase=%v Verify failed: err=%v findings=%+v", ordinal, phase, err, report.Findings)
			}
			// Reopen with durable.Open and scan all docs.
			rf, err := os.OpenFile(crashedPath, os.O_RDWR, 0)
			if err != nil {
				t.Fatalf("ordinal=%d phase=%v reopen: %v", ordinal, phase, err)
			}
			reopened, err := Open(rf, opts)
			if err != nil {
				_ = rf.Close()
				t.Fatalf("ordinal=%d phase=%v Open failed: %v", ordinal, phase, err)
			}
			snap, err := reopened.Snapshot()
			if err != nil {
				_ = reopened.Close()
				_ = rf.Close()
				t.Fatalf("ordinal=%d phase=%v Snapshot failed: %v", ordinal, phase, err)
			}
			if err := snap.RangeRaw(func(_, _ []byte) error { return nil }); err != nil {
				_ = snap.Close()
				_ = reopened.Close()
				_ = rf.Close()
				t.Fatalf("ordinal=%d phase=%v RangeRaw failed: %v", ordinal, phase, err)
			}
			_ = snap.Close()
			if err := reopened.Close(); err != nil {
				_ = rf.Close()
				t.Fatalf("ordinal=%d phase=%v Close failed: %v", ordinal, phase, err)
			}
			_ = rf.Close()
		}
	}
	t.Logf("FaultDeviceCrashSafety: verified %d crash points across ordinals %d..%d (total=%d)", checked, startOrdinal, totalCommits, totalCommits)
	if checked == 0 {
		t.Fatal("no crash points were exercised")
	}
}

func TestInlineSpaceReclaimOverflowPrefixFaultDeviceCrashSafety(t *testing.T) {
	opts := Options{
		Durability:    DurabilityBufferedVisible,
		Backend:       BackendPortable,
		ResidentBytes: 32 << 20,
		OpaqueValues:  true,
	}

	runWorkload := func(plan storeio.FaultPlan) (crashedPath string, commits int, faulted bool) {
		fc := &faultController{plan: plan}
		prev := storeCommitterFactory
		storeCommitterFactory = fc.factory()
		defer func() { storeCommitterFactory = prev }()

		path := filepath.Join(t.TempDir(), "overflow_crash.vjc")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		c, err := Create(f, opts)
		if err != nil {
			_ = f.Close()
			return path, 0, fc.device != nil && fc.device.Faulted()
		}

		const nKeys = 80
		const delKeys = 70
		for i := 0; i < nKeys; i++ {
			// Deterministic incompressible 8 KiB blob so each overflow value occupies
			// multi-quantum extents and drives multi-commit tail relocation under LZ4.
			blob := make([]byte, 8192)
			x := uint64(i+1)*0x9e3779b97f4a7c15 ^ 0x5a5a5a5a5a5a5a5a
			for j := 0; j < len(blob); j += 8 {
				x ^= x >> 12
				x ^= x << 25
				x ^= x >> 27
				v := x * 0x2545f4914f6cdd1d
				blob[j] = byte(v)
				blob[j+1] = byte(v >> 8)
				blob[j+2] = byte(v >> 16)
				blob[j+3] = byte(v >> 24)
				blob[j+4] = byte(v >> 32)
				blob[j+5] = byte(v >> 40)
				blob[j+6] = byte(v >> 48)
				blob[j+7] = byte(v >> 56)
			}
			if _, err := c.Put([]byte(fmt.Sprintf("blob-%06d", i)), blob); err != nil {
				break
			}
		}
		_ = c.Flush()
		if fc.device.Faulted() {
			_ = c.Close()
			_ = f.Close()
			return path, fc.device.Commits(), true
		}

		for i := 0; i < delKeys; i++ {
			if _, err := c.Delete([]byte(fmt.Sprintf("blob-%06d", i))); err != nil {
				break
			}
		}
		_ = c.Flush()
		commits = fc.device.Commits()
		faulted = fc.device.Faulted()
		_ = c.Close()
		_ = f.Close()
		return path, commits, faulted
	}

	_, totalCommits, _ := runWorkload(storeio.FaultPlan{})
	if totalCommits < 6 {
		t.Fatalf("expected >=6 device commits in overflow prefix-delete workload, got %d", totalCommits)
	}

	phases := []storeio.FaultPhase{
		storeio.FaultAfterDataWrite,
		storeio.FaultAfterBarrier,
		storeio.FaultTornRoot,
		storeio.FaultAfterRootWrite,
		storeio.FaultAfterFinalSync,
	}

	// Cover the final 8 commits: overflow relocation, free-log low-end fold,
	// tail trim, and dual-root advance before ftruncate.
	startOrdinal := max(1, totalCommits-8)
	checked := 0
	for ordinal := startOrdinal; ordinal < totalCommits; ordinal++ {
		for _, phase := range phases {
			crashedPath, _, faulted := runWorkload(storeio.FaultPlan{
				Commit: ordinal,
				Phase:  phase,
			})
			if !faulted {
				continue
			}
			checked++
			vf, err := os.OpenFile(crashedPath, os.O_RDONLY, 0)
			if err != nil {
				t.Fatalf("ordinal=%d phase=%v open verify: %v", ordinal, phase, err)
			}
			report, err := Verify(vf)
			_ = vf.Close()
			if err != nil || !report.OK() {
				t.Fatalf("ordinal=%d phase=%v Verify failed: err=%v findings=%+v", ordinal, phase, err, report.Findings)
			}
			rf, err := os.OpenFile(crashedPath, os.O_RDWR, 0)
			if err != nil {
				t.Fatalf("ordinal=%d phase=%v reopen: %v", ordinal, phase, err)
			}
			reopened, err := Open(rf, opts)
			if err != nil {
				_ = rf.Close()
				t.Fatalf("ordinal=%d phase=%v Open failed: %v", ordinal, phase, err)
			}
			snap, err := reopened.Snapshot()
			if err != nil {
				_ = reopened.Close()
				_ = rf.Close()
				t.Fatalf("ordinal=%d phase=%v Snapshot failed: %v", ordinal, phase, err)
			}
			if err := snap.RangeRaw(func(_, _ []byte) error { return nil }); err != nil {
				_ = snap.Close()
				_ = reopened.Close()
				_ = rf.Close()
				t.Fatalf("ordinal=%d phase=%v RangeRaw failed: %v", ordinal, phase, err)
			}
			_ = snap.Close()
			if err := reopened.Close(); err != nil {
				_ = rf.Close()
				t.Fatalf("ordinal=%d phase=%v Close failed: %v", ordinal, phase, err)
			}
			_ = rf.Close()
		}
	}
	t.Logf("OverflowPrefixFaultDeviceCrashSafety: verified %d crash points across ordinals %d..%d (total=%d)", checked, startOrdinal, totalCommits, totalCommits)
	if checked == 0 {
		t.Fatal("no overflow crash points were exercised")
	}
}

// TestInlineSpaceReclaimTailTrimToEmptyPreservesFreeSetMirror verifies that
// when TrimTailFreeExtent trims the last reusable extent during a metadata-only
// root advance (leaving liveCount == 0, retireScratch == 0, and
// reclaimer.PendingCount() == 0) while on-disk free-log pages still exist,
// foldFreeLog records those retired free-log pages on disk rather than
// publishing an empty free log that disagrees with in-memory reclaimer state.
func TestInlineSpaceReclaimTailTrimToEmptyPreservesFreeSetMirror(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trim-to-empty.vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	opts := testFileStoreOptions()
	opts.Durability = DurabilityAsyncVisible
	opts.ResidentBytes = 8 << 20
	opts.BufferCount = 1024
	opts.MaxRetiredExtents = 1024
	c, err := Create(f, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	// Grow the file past tailReclaimMinFileBytes (512 KiB) so tail reclaim
	// activates and produces on-disk free-log segments/index/delta pages.
	for i := range 20 {
		if _, err := c.Put([]byte(fmt.Sprintf("k-%02d", i)), makeUniqueDoc(i, 0)); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	// Spill past InlineFreeDeltaCapacity so on-disk free-log pages exist before
	// forcing a fold (otherwise foldFreeLog keeps small sets inline). Deleting
	// every other external (>InlineValueBytes) doc creates >InlineFreeDeltaCapacity
	// non-contiguous free extents that cannot coalesce.
	const spillDocs = 2 * (storeio.InlineFreeDeltaCapacity + 16)
	spillPad := bytes.Repeat([]byte("s"), opts.InlineValueBytes+64)
	for i := range spillDocs {
		doc := fmt.Appendf(nil, `{"spill":%d,"pad":%q}`, i, spillPad)
		if _, err := c.Put([]byte(fmt.Sprintf("spill-%03d", i)), doc); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < spillDocs; i += 2 {
		if _, err := c.Delete([]byte(fmt.Sprintf("spill-%03d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	// Force a fold so free-log pages exist on disk.
	c.writer.Lock()
	c.freeFoldRequired = true
	c.writer.Unlock()
	if _, err := c.Put([]byte("k-00"), makeUniqueDoc(0, 1)); err != nil {
		t.Fatal(err)
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	// Arrange a deterministic state with:
	// - non-empty on-disk free-log pages (c.freeSegments / c.freeIndexPages / c.freeDeltaPages)
	// - reclaimer.PendingCount() == 0
	// - exactly one reusable extent sitting at the file tail (>= 64 KiB) above all live pages
	// Then call advanceFreeReclaimRootLocked() directly so TrimTailFreeExtent
	// trims that sole reusable extent (liveCount == 0).
	c.writer.Lock()
	st := c.state.Load()
	if err := c.refreshReusable(st); err != nil {
		c.writer.Unlock()
		t.Fatal(err)
	}
	// Drain any pending retirements by advancing twice if needed.
	for range 3 {
		if c.reclaimer.PendingCount() == 0 {
			break
		}
		// Force a small no-op fold/advance only if pending > 0.
		c.writer.Unlock()
		if _, err := c.Put([]byte("k-01"), makeUniqueDoc(1, 2)); err != nil {
			t.Fatal(err)
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		c.writer.Lock()
		st = c.state.Load()
		if err := c.refreshReusable(st); err != nil {
			c.writer.Unlock()
			t.Fatal(err)
		}
	}
	// Ensure we have on-disk free-log pages and a single tail extent >= 64 KiB
	// with fileEnd >= tailReclaimMinFileBytes.
	if len(c.freeSegments) == 0 && len(c.freeIndexPages) == 0 && len(c.freeDeltaPages) == 0 {
		c.writer.Unlock()
		t.Fatal("expected on-disk free-log pages before tail trim")
	}
	// Clear pending retirements and replace reusable with a single synthetic
	// tail extent above all live pages by extending state.fileEnd cleanly.
	tailLen := uint64(tailReclaimMinBytes)
	baseEnd := max(st.fileEnd, uint64(tailReclaimMinFileBytes))
	newFileEnd := baseEnd + tailLen
	_, _ = c.reclaimer.AppendReusable(make([]storeio.FreeExtent, 0, 1024), st.root.Generation+100, st.root.Generation+100, 1024)
	c.reusable = append(c.reusable[:0], storeio.FreeExtent{
		Offset:            baseEnd,
		Length:            tailLen,
		RetiredGeneration: 1,
	})
	if err := c.rebuildReusableIndex(); err != nil {
		c.writer.Unlock()
		t.Fatal(err)
	}
	if err := f.Truncate(int64(newFileEnd)); err != nil {
		c.writer.Unlock()
		t.Fatal(err)
	}
	nextState := *st
	nextState.fileEnd = newFileEnd
	c.state.Store(&nextState)
	t.Logf("before trim: gen=%d fileEnd=%d segs=%d idx=%d delta=%d reusable=%+v pending=%d",
		nextState.root.Generation, nextState.fileEnd,
		len(c.freeSegments), len(c.freeIndexPages), len(c.freeDeltaPages),
		c.reusable, c.reclaimer.PendingCount())
	if err := c.advanceFreeReclaimRootLocked(); err != nil {
		c.writer.Unlock()
		t.Fatalf("advanceFreeReclaimRootLocked: %v", err)
	}
	afterSt := c.state.Load()
	t.Logf("after trim: gen=%d fileEnd=%d segs=%d idx=%d delta=%d reusable=%+v pending=%d",
		afterSt.root.Generation, afterSt.fileEnd,
		len(c.freeSegments), len(c.freeIndexPages), len(c.freeDeltaPages),
		c.reusable, c.reclaimer.PendingCount())
	c.writer.Unlock()

	assertFreeSetMirror(t, c, "after tail trim to empty")
}

// deterministicIncompressibleBytes fills an n-byte slice with deterministic
// high-entropy xorshift64* bytes that do not compress under LZ4 overflow page
// compression.
func deterministicIncompressibleBytes(seed uint64, n int) []byte {
	out := make([]byte, n)
	x := seed*0x9e3779b97f4a7c15 ^ 0x5a5a5a5a5a5a5a5a
	if x == 0 {
		x = 0x2545f4914f6cdd1d
	}
	i := 0
	for ; i+8 <= n; i += 8 {
		x ^= x >> 12
		x ^= x << 25
		x ^= x >> 27
		v := x * 0x2545f4914f6cdd1d
		out[i] = byte(v)
		out[i+1] = byte(v >> 8)
		out[i+2] = byte(v >> 16)
		out[i+3] = byte(v >> 24)
		out[i+4] = byte(v >> 32)
		out[i+5] = byte(v >> 40)
		out[i+6] = byte(v >> 48)
		out[i+7] = byte(v >> 56)
	}
	if i < n {
		x ^= x >> 12
		x ^= x << 25
		x ^= x >> 27
		v := x * 0x2545f4914f6cdd1d
		for ; i < n; i++ {
			out[i] = byte(v)
			v >>= 8
		}
	}
	return out
}

// deterministicIncompressibleASCII fills an n-byte slice with deterministic
// 64-symbol JSON-safe ASCII characters that do not shrink by a quantum under
// LZ4 overflow page compression.
func deterministicIncompressibleASCII(seed uint64, n int) []byte {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	out := make([]byte, n)
	x := seed*0x9e3779b97f4a7c15 ^ 0x5a5a5a5a5a5a5a5a
	if x == 0 {
		x = 0x2545f4914f6cdd1d
	}
	for i := 0; i < n; {
		x ^= x >> 12
		x ^= x << 25
		x ^= x >> 27
		v := x * 0x2545f4914f6cdd1d
		for shift := 0; shift < 60 && i < n; shift += 6 {
			out[i] = alphabet[(v>>shift)&63]
			i++
		}
	}
	return out
}

// TestInlineSpaceReclaimSingleCommitTailTrimCrashSafety tears a single commit
// that actually lowers FileEnd via TrimTailFreeExtent + AllocateLow +
// foldFreeLog on a >512 KiB store at every changed page and root write cut,
// verifying every torn image recovers cleanly and every advertised free byte
// is provably dead.
func TestInlineSpaceReclaimSingleCommitTailTrimCrashSafety(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tail-trim-crash.vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	opts := testFileStoreOptions()
	opts.Durability = DurabilityAsyncVisible
	opts.ResidentBytes = 8 << 20
	opts.BufferCount = 1024
	opts.MaxRetiredExtents = 1024
	c, recorder := createRecordedStore(t, f, opts)
	defer c.Close()

	// Insert enough keys with 8 KiB payloads to exceed 512 KiB, then delete
	// the high-offset tail keys so a large trailing free extent forms.
	const nKeys = 40
	const keepKeys = 10
	for i := range nKeys {
		key := fmt.Sprintf("key-%02d", i)
		doc := []byte(fmt.Sprintf(`{"id":%d,"pad":%q}`, i, deterministicIncompressibleASCII(uint64(i+1)^0x12345678, 16<<10)))
		if _, err := c.Put([]byte(key), doc); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	// Delete the tail keys without calling Flush (which would run multi-commit
	// reclaimTrailingSpaceLocked); instead wait for the delete commits to be
	// physically durable and advance once so the deleted tail extents enter
	// c.reusable, then tear ONE single advanceFreeReclaimRootLocked commit that
	// trims the tail.
	for i := keepKeys; i < nKeys; i++ {
		key := fmt.Sprintf("key-%02d", i)
		if _, err := c.Delete([]byte(key)); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.waitPublished(c.Generation()); err != nil {
		t.Fatal(err)
	}

	c.writer.Lock()
	// Lift pending tail retirements and relocate any high-offset tail leaf
	// down into low holes so a >=64 KiB trailing reusable extent forms, then
	// capture and tear ONE single advanceFreeReclaimRootLocked commit that
	// trims the tail.
	for range 6 {
		st := c.state.Load()
		if err := c.refreshReusable(st); err != nil {
			c.writer.Unlock()
			t.Fatal(err)
		}
		if c.trailingReusableBytesLocked(st.fileEnd) >= tailReclaimMinBytes &&
			!c.hasHighFreeLogPagesLocked(st.fileEnd) {
			break
		}
		c.relocateTailLeavesLocked()
		st = c.state.Load()
		if err := c.refreshReusable(st); err != nil {
			c.writer.Unlock()
			t.Fatal(err)
		}
		if c.trailingReusableBytesLocked(st.fileEnd) >= tailReclaimMinBytes &&
			!c.hasHighFreeLogPagesLocked(st.fileEnd) {
			break
		}
		if err := c.advanceFreeReclaimRootLocked(); err != nil {
			c.writer.Unlock()
			t.Fatal(err)
		}
	}
	beforeFileEnd := c.state.Load().fileEnd
	commits := recorder.capture(t, c, func() {
		defer c.writer.Unlock()
		if err := c.advanceFreeReclaimRootLocked(); err != nil {
			t.Fatalf("tail-trim commit: %v", err)
		}
	})
	afterFileEnd := c.state.Load().fileEnd
	if len(commits) != 1 {
		t.Fatalf("tail-trim advance issued %d device commits, want 1", len(commits))
	}
	if afterFileEnd >= beforeFileEnd {
		t.Fatalf("expected TrimTailFreeExtent to lower fileEnd: before=%d after=%d", beforeFileEnd, afterFileEnd)
	}
	torn := tearDeviceCommits(t, opts, commits,
		fmt.Sprintf("tail-trim(%d->%d)", beforeFileEnd, afterFileEnd))
	t.Logf("tore %d images for single tail-trim commit (fileEnd %d -> %d)", torn, beforeFileEnd, afterFileEnd)
}

func BenchmarkInlineSpaceReclaimOverwriteCommit(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench.vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	c, err := Create(f, Options{
		Durability:    DurabilityBufferedVisible,
		Backend:       BackendPortable,
		ResidentBytes: 32 << 20,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()

	const nKeys = 1000
	keys := make([][]byte, nKeys)
	for i := range nKeys {
		keys[i] = []byte(fmt.Sprintf("key-%06d", i))
	}
	for start := 0; start < nKeys; start += 50 {
		if err := c.Update(func(wb *WriteBatch) error {
			for i := start; i < start+50; i++ {
				if err := wb.Put(keys[i], makeUniqueDoc(i, 0)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
	if err := c.Flush(); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		idx := (i * 50) % nKeys
		rev := i + 1
		if err := c.Update(func(wb *WriteBatch) error {
			for j := 0; j < 50; j++ {
				k := (idx + j) % nKeys
				if err := wb.Put(keys[k], makeUniqueDoc(k, rev)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
		if (i+1)%20 == 0 {
			if err := c.Flush(); err != nil {
				b.Fatal(err)
			}
		}
	}
}
