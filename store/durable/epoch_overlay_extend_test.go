package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

func TestEpochOverlayRAMFoldExtendsLineagePastPressure(t *testing.T) {
	prev := pageio.DefaultWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	path := filepath.Join(t.TempDir(), "epoch_extend.db")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Durability:      DurabilitySync,
		RecoveryJournal: true,
		Indexes:         []store.IndexDefinition{{Name: "by_grp", Paths: []string{"/grp"}}},
	}
	tbl, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer tbl.Close()

	// Seed sequentially to activate primaryTailSplit on the rightmost leaf.
	const seedN = 1024
	for base := 0; base < seedN; base += 128 {
		entries := make([]TypedInsertEntry, 128)
		pub := make([]bool, 128)
		errs := make([]error, 128)
		before := tbl.Generation()
		for j := range 128 {
			id := int64(base + j + 1)
			entries[j] = TypedInsertEntry{
				Key:    orderedkey.AppendInt64Ascending(nil, id),
				Doc:    fmt.Appendf(nil, `{"grp":%d,"id":%d,"val":%d}`, (id%64)+1, id, id*3),
				Before: before,
			}
		}
		tbl.SubmitTypedInsertBatch(entries, pub, errs)
		for j := range 128 {
			if !pub[j] || errs[j] != nil {
				t.Fatalf("seed[%d]: pub=%v err=%v", base+j, pub[j], errs[j])
			}
		}
	}

	// Pin a snapshot before triggering RAM epoch folds so we verify older
	// generation isolation through retired epochs.
	midSnap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer midSnap.Close()

	// Insert enough unique high-cardinality groups across sequential waves to
	// overflow the 8192-record exact overlay and force at least one in-RAM fold
	// while staying inside the same primaryTailSplit lineage.
	// Using a fresh grp per row guarantees distinct term entries & records.
	if tbl.primaryEpoch != nil {
		// Pre-fill overlay record count just below capacity via real inserts
		// with unique terms so prepareLineageExactLocked hits overlay pressure
		// cleanly on a subsequent split wave.
	}
	barBefore := tbl.primaryOverlayBarrierFolds.Load()
	const waveCount = 12
	const waveRows = 256
	maxTail := 0
	if tbl.primaryTailSplit != nil {
		maxTail = len(tbl.primaryTailSplit.leaves)
	}
	sawEpochSwap := false
	initialEpoch := tbl.primaryEpoch
	sawRebaseAfterSwap := false
	var nextID int64 = seedN + 1
	for wave := range waveCount {
		entries := make([]TypedInsertEntry, waveRows)
		pub := make([]bool, waveRows)
		errs := make([]error, waveRows)
		before := tbl.Generation()
		for i := range waveRows {
			id := nextID
			nextID++
			// Unique string term per row maximizes overlay term bytes & entries.
			grp := fmt.Sprintf("grp-%05d-%05d", wave, id)
			entries[i] = TypedInsertEntry{
				Key:    orderedkey.AppendInt64Ascending(nil, id),
				Doc:    fmt.Appendf(nil, `{"grp":"%s","id":%d,"val":%d}`, grp, id, id*5),
				Before: before,
			}
		}
		tbl.SubmitTypedInsertBatch(entries, pub, errs)
		for i := range waveRows {
			if !pub[i] || errs[i] != nil {
				t.Fatalf("wave=%d[%d]: pub=%v err=%v", wave, i, pub[i], errs[i])
			}
		}
		if tbl.primaryTailSplit != nil && len(tbl.primaryTailSplit.leaves) > maxTail {
			maxTail = len(tbl.primaryTailSplit.leaves)
		}
		if tbl.primaryEpoch != initialEpoch {
			sawEpochSwap = true
			if tbl.primaryEpoch != nil && tbl.primaryEpoch.mayHaveRebase.Load() {
				sawRebaseAfterSwap = true
			}
		}
	}
	totalDocs := uint64(nextID - 1)
	barFolds := tbl.primaryOverlayBarrierFolds.Load() - barBefore
	t.Logf("totalDocs=%d maxTail=%d barFolds=%d sawEpochSwap=%v sawRebaseAfterSwap=%v",
		totalDocs, maxTail, barFolds, sawEpochSwap, sawRebaseAfterSwap)
	if !sawEpochSwap {
		t.Fatalf("expected at least one in-RAM epoch fold swap during high-cardinality burst")
	}
	if sawRebaseAfterSwap {
		t.Fatalf("expected non-rebasing split diffs to keep mayHaveRebase=false after epoch fold")
	}
	if barFolds != 0 {
		t.Fatalf("expected 0 barrier folds during extended lineage burst, got %d", barFolds)
	}

	// Verify midSnap still sees only the seeded rows.
	if got := midSnap.state.root.DocumentCount; got != seedN {
		t.Fatalf("midSnap DocumentCount = %d, want %d", got, seedN)
	}
	oldNeedle := primaryExactTestNeedle(t, "1")
	oldKeys := primaryExactSnapshotKeys(t, midSnap, "by_grp", oldNeedle)
	if len(oldKeys) != seedN/64 {
		t.Fatalf("midSnap by_grp=1 count = %d, want %d", len(oldKeys), seedN/64)
	}

	// Verify latest snapshot sees all rows and exact index entries.
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if got := snap.state.root.DocumentCount; got != totalDocs {
		snap.Close()
		t.Fatalf("DocumentCount = %d, want %d", got, totalDocs)
	}
	wantSeedGrp1 := make([]string, 0, seedN/64)
	for id := int64(64); id <= seedN; id += 64 {
		wantSeedGrp1 = append(wantSeedGrp1, string(orderedkey.AppendInt64Ascending(nil, id)))
	}
	if got := primaryExactSnapshotKeys(t, snap, "by_grp", oldNeedle); !slices.Equal(got, wantSeedGrp1) {
		snap.Close()
		t.Fatalf("latest by_grp=1 mismatch: got %d keys, want %d", len(got), len(wantSeedGrp1))
	}
	for _, check := range []struct {
		wave int
		id   int64
	}{
		{0, seedN + 1},
		{waveCount / 2, seedN + (waveCount/2)*waveRows + 17},
		{waveCount - 1, nextID - 1},
	} {
		needle := primaryExactTestNeedle(t, fmt.Sprintf("%q", fmt.Sprintf("grp-%05d-%05d", check.wave, check.id)))
		want := []string{string(orderedkey.AppendInt64Ascending(nil, check.id))}
		if got := primaryExactSnapshotKeys(t, snap, "by_grp", needle); !slices.Equal(got, want) {
			snap.Close()
			t.Fatalf("wave=%d id=%d exact lookup mismatch: got %d keys", check.wave, check.id, len(got))
		}
	}
	snap.Close()
}

func TestEpochOverlayRAMFoldCrashReplay(t *testing.T) {
	prev := pageio.DefaultWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	dir := t.TempDir()
	path := filepath.Join(dir, "crash_epoch.db")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Durability:      DurabilitySync,
		RecoveryJournal: true,
		Indexes:         []store.IndexDefinition{{Name: "by_grp", Paths: []string{"/grp"}}},
	}
	tbl, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}

	var nextID int64 = 1
	for wave := range 10 {
		entries := make([]TypedInsertEntry, 256)
		pub := make([]bool, 256)
		errs := make([]error, 256)
		before := tbl.Generation()
		for i := range 256 {
			id := nextID
			nextID++
			entries[i] = TypedInsertEntry{
				Key:    orderedkey.AppendInt64Ascending(nil, id),
				Doc:    fmt.Appendf(nil, `{"grp":"g-%d","id":%d,"val":%d}`, id, id, wave*1000+i),
				Before: before,
			}
		}
		tbl.SubmitTypedInsertBatch(entries, pub, errs)
		for i := range 256 {
			if !pub[i] || errs[i] != nil {
				t.Fatalf("wave=%d[%d]: pub=%v err=%v", wave, i, pub[i], errs[i])
			}
		}
	}
	totalDocs := uint64(nextID - 1)

	// Explicitly trigger an in-RAM epoch fold before copying the raw DB + WAL
	// without calling Close().
	tbl.writer.Lock()
	if !tbl.primaryEpoch.overlayEmpty() {
		folded, fErr := tbl.foldPrimaryExactEpochInRAMLocked(tbl.state.Load().root.Generation)
		if fErr != nil || !folded {
			tbl.writer.Unlock()
			t.Fatalf("foldPrimaryExactEpochInRAMLocked folded=%v err=%v", folded, fErr)
		}
	}
	tbl.writer.Unlock()

	crashDir := t.TempDir()
	crashDB := filepath.Join(crashDir, "crash_epoch.db")
	dbBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(crashDB, dbBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	jBytes, err := os.ReadFile(RecoveryJournalPath(path))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(RecoveryJournalPath(crashDB), jBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}

	rf, err := os.OpenFile(crashDB, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(rf, opts)
	if err != nil {
		_ = rf.Close()
		t.Fatal(err)
	}
	defer reopened.Close()
	snap, err := reopened.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	if got := snap.state.root.DocumentCount; got != totalDocs {
		t.Fatalf("reopened DocumentCount = %d, want %d", got, totalDocs)
	}
	for _, id := range []int64{1, 513, 1280, int64(totalDocs)} {
		needle := primaryExactTestNeedle(t, fmt.Sprintf("%q", fmt.Sprintf("g-%d", id)))
		want := []string{string(orderedkey.AppendInt64Ascending(nil, id))}
		if got := primaryExactSnapshotKeys(t, snap, "by_grp", needle); !slices.Equal(got, want) {
			t.Fatalf("reopened id=%d by_grp mismatch: got %v want %v", id, got, want)
		}
	}
}

func TestPreparePrimaryExactNewBucketMatchesAndAvoidsRebase(t *testing.T) {
	dir := t.TempDir()
	const seedN = 512
	docs := make(map[string][]byte, seedN)
	for i := range seedN {
		docs[fmt.Sprintf("k%06d", i)] = fmt.Appendf(nil, `{"group":%d,"id":%d}`, i%32, i)
	}
	tbl := buildIndexedPrimaryFile(t, dir, "new-bucket-*", docs, primaryExactOverlayTestOptions("/group"))
	defer tbl.Close()

	// Allocate an unused bucket ID for testing.
	var emptyBucket storeio.BucketID = 999999
	rows := []storeio.CommonPrimaryLeafRecord{
		{Key: []byte("z-new-1"), Value: storeio.CommonPrimaryLeafValue{Inline: []byte(`{"group":77,"id":9001}`)}},
		{Key: []byte("z-new-2"), Value: storeio.CommonPrimaryLeafValue{Inline: []byte(`{"group":78,"id":9002}`)}},
	}
	placeCompactSlots(rows)
	hdr := storeio.CommonPrimaryLeafHeader{StoreID: tbl.storeID, Generation: tbl.Generation() + 1, Bucket: emptyBucket}
	img, err := storeio.EncodeBestCompactPrimaryStripe(tbl.primaryLeafScratch, hdr, tbl.storeID, rows, tbl.primaryUnifiedBuilder)
	if err != nil {
		t.Fatal(err)
	}

	tbl.writer.Lock()
	defer tbl.writer.Unlock()
	if err := tbl.ensurePrimaryExactHydratedLocked(); err != nil {
		t.Fatal(err)
	}
	epoch := tbl.primaryEpoch
	bounds := tbl.primaryLeafBounds(tbl.state.Load())
	prepared := primaryExactPrepared{
		active:         true,
		gen:            tbl.Generation() + 1,
		termRecordMark: epoch.termRecordN,
		tileRecordMark: epoch.tileRecordN,
	}
	ok, checkpoint, err := tbl.preparePrimaryExactNewBucket(
		epoch, &prepared, img, emptyBucket, tbl.Generation()+1, bounds,
	)
	if err != nil || !ok || checkpoint {
		tbl.unwindPrimaryExactPrepared(&prepared)
		t.Fatalf("preparePrimaryExactNewBucket ok=%v checkpoint=%v err=%v", ok, checkpoint, err)
	}
	if epoch.mayHaveRebase.Load() {
		tbl.unwindPrimaryExactPrepared(&prepared)
		t.Fatalf("preparePrimaryExactNewBucket unexpectedly set mayHaveRebase=true")
	}
	if prepared.tileRecordsAdded != 1 || prepared.termRecordsAdded != 2 {
		tbl.unwindPrimaryExactPrepared(&prepared)
		t.Fatalf("unexpected records added: tile=%d term=%d, want 1 and 2",
			prepared.tileRecordsAdded, prepared.termRecordsAdded)
	}
	tbl.unwindPrimaryExactPrepared(&prepared)
}

func TestMultiSplitWaveStaysInLineageAndPreservesExactIndex(t *testing.T) {
	prev := pageio.DefaultWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pageio.SetDefaultWALSyncMethod(prev) })

	path := filepath.Join(t.TempDir(), "multisplit_lineage.db")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Durability:      DurabilitySync,
		RecoveryJournal: true,
		Indexes:         []store.IndexDefinition{{Name: "by_grp", Paths: []string{"/grp"}}},
	}
	tbl, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer tbl.Close()

	// Seed sequentially so primaryTailSplit has multiple leaves right at the tail.
	const seedN = 1536
	for base := 0; base < seedN; base += 128 {
		entries := make([]TypedInsertEntry, 128)
		pub := make([]bool, 128)
		errs := make([]error, 128)
		before := tbl.Generation()
		for j := range 128 {
			id := int64(base + j + 1)
			entries[j] = TypedInsertEntry{
				Key:    orderedkey.AppendInt64Ascending(nil, id),
				Doc:    fmt.Appendf(nil, `{"grp":%d,"id":%d}`, (id%32)+1, id),
				Before: before,
			}
		}
		tbl.SubmitTypedInsertBatch(entries, pub, errs)
		for j := range 128 {
			if !pub[j] || errs[j] != nil {
				t.Fatalf("seed[%d]: pub=%v err=%v", base+j, pub[j], errs[j])
			}
		}
	}
	if tbl.primaryTailSplit == nil || len(tbl.primaryTailSplit.leaves) < 4 {
		t.Fatalf("expected active lineage with >=4 leaves, got %v", tbl.primaryTailSplit)
	}
	startTail := len(tbl.primaryTailSplit.leaves)
	barBefore := tbl.primaryOverlayBarrierFolds.Load()

	// Force multiple leaves inside the lineage to overflow in the same batch.
	// Spreading 1024 strictly newer rows across 8 disjoint sub-ranges triggers
	// splitsN >= 2 in a single stageMultiLeafLineageSplitLocked call, verifying
	// the atomic ReplaceTablets path.
	const extraN = 1024
	for wave := range 4 {
		entries := make([]TypedInsertEntry, 256)
		pub := make([]bool, 256)
		errs := make([]error, 256)
		before := tbl.Generation()
		for i := range 256 {
			id := int64(seedN + (i%8)*256 + wave*32 + (i / 8) + 1)
			entries[i] = TypedInsertEntry{
				Key:    orderedkey.AppendInt64Ascending(nil, id),
				Doc:    fmt.Appendf(nil, `{"grp":%d,"id":%d}`, (id%32)+1, id),
				Before: before,
			}
		}
		tbl.SubmitTypedInsertBatch(entries, pub, errs)
		for i := range 256 {
			if !pub[i] || errs[i] != nil {
				t.Fatalf("wave=%d[%d]: pub=%v err=%v", wave, i, pub[i], errs[i])
			}
		}
	}
	if tbl.primaryTailSplit == nil || len(tbl.primaryTailSplit.leaves) <= startTail {
		t.Fatalf("expected lineage to stay active and grow past %d leaves, got %v", startTail, tbl.primaryTailSplit)
	}
	if got := tbl.primaryOverlayBarrierFolds.Load() - barBefore; got != 0 {
		t.Fatalf("unexpected barrier folds during multi-split wave: %d", got)
	}
	if tbl.primaryEpoch != nil && tbl.primaryEpoch.mayHaveRebase.Load() {
		t.Fatalf("expected mayHaveRebase=false across non-rebasing multi-split lineage")
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	if got := snap.state.root.DocumentCount; got != seedN+extraN {
		t.Fatalf("DocumentCount = %d, want %d", got, seedN+extraN)
	}
	for grp := int64(1); grp <= 32; grp += 7 {
		needle := primaryExactTestNeedle(t, fmt.Sprintf("%d", grp))
		gotKeys := primaryExactSnapshotKeys(t, snap, "by_grp", needle)
		if len(gotKeys) != (seedN+extraN)/32 {
			t.Fatalf("by_grp=%d count = %d, want %d", grp, len(gotKeys), (seedN+extraN)/32)
		}
	}
}
