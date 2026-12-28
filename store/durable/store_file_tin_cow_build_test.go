package durable

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// TestTinSaveSnapshotBuildPureInsertsNilRemap verifies that saveTinSnapshotBuild
// skips allocating a remap table on pure-insert/update layered builds
// (nOrds == liveRows), produces an exact sidecar on disk, and survives reopen
// plus Verify().
func TestTinSaveSnapshotBuildPureInsertsNilRemap(t *testing.T) {
	setTinCompactRows(t, math.MaxInt/8)
	dir := t.TempDir()
	db, c := openReopenedLayeredFixture(t, dir, 1500)
	c.stopTinSaver()
	c.tinCompactor.mu.Lock()
	c.tinCompactor.closed = true
	c.tinCompactor.mu.Unlock()

	// Warm sidecar base.
	_ = tinSearchKeys(t, c, "apple")

	// Pure inserts + in-place updates targeting a small subset of leaves so
	// the derivation stays layered (zero deletes -> nOrds == liveRows).
	for i := 0; i < 100; i++ {
		mustPut(t, c, fmt.Sprintf("doc-%05d", 90000+i), fmt.Sprintf(`{"body":"pureinsert token%03d gem","title":"puretitle %03d"}`, i, i))
	}
	for i := 0; i < 20; i++ {
		mustPut(t, c, fmt.Sprintf("doc-%05d", i), fmt.Sprintf(`{"body":"pureupdate token%03d luxury","title":"pureupdtitle %03d"}`, i, i))
	}

	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	snapClosed := false
	defer func() {
		if !snapClosed {
			_ = snap.Close()
		}
	}()
	build, err := c.tinBuild(snap)
	if err != nil {
		t.Fatal(err)
	}
	if build.layerCount != 2 {
		t.Fatalf("expected 2 layered views, got %d", build.layerCount)
	}
	if build.numOrdinals() != build.liveRows || build.liveRows != 1600 {
		t.Fatalf("expected pure-insert nOrds==liveRows==1600, got %d/%d", build.numOrdinals(), build.liveRows)
	}
	if build.keyAppended.len() != 100 || tinTableLen(build.deltaKeyToOrdinal) != 100 {
		t.Fatalf("expected 100 appended keys & delta ordinals, got %d/%d", build.keyAppended.len(), tinTableLen(build.deltaKeyToOrdinal))
	}

	// Explicitly persist via saveTinSnapshotBuild (taking the nil remap path).
	storeID := snap.state.root.StoreID
	if err := saveTinSnapshotBuild(c.tinSidecarPath, storeID, build); err != nil {
		t.Fatalf("saveTinSnapshotBuild pure inserts: %v", err)
	}

	// Open the saved sidecar directly and verify ordinal + bucket metadata parity.
	opened, openedFile, err := openTinSnapshotBuild(c.tinSidecarPath, storeID, build.paths)
	if err != nil {
		t.Fatalf("openTinSnapshotBuild: %v", err)
	}
	if opened.keys.len() != 1600 || opened.liveRows != 1600 {
		_ = openedFile.Close()
		t.Fatalf("opened keys/liveRows = %d/%d, want 1600/1600", opened.keys.len(), opened.liveRows)
	}
	for o := 0; o < 1600; o++ {
		wantKey := build.keyAt(uint64(o))
		if !bytes.Equal(opened.keys.at(o), wantKey) {
			_ = openedFile.Close()
			t.Fatalf("opened.keys[%d] = %q, want %q", o, opened.keys.at(o), wantKey)
		}
		if ord, ok := opened.ordinalOf(wantKey); !ok || ord != uint64(o) {
			_ = openedFile.Close()
			t.Fatalf("opened.ordinalOf(%q) = (%d, %v), want (%d, true)", wantKey, ord, ok, o)
		}
	}
	if opened.numLeafRefs() != build.numLeafRefs() {
		_ = openedFile.Close()
		t.Fatalf("opened leafRefs = %d, want %d", opened.numLeafRefs(), build.numLeafRefs())
	}
	_ = openedFile.Close()

	_ = snap.Close()
	snapClosed = true
	primaryPath := c.file.Name()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify primary file + persisted .tin sidecar integrity.
	f, err := os.Open(primaryPath)
	if err != nil {
		t.Fatal(err)
	}
	report, err := Verify(f)
	_ = f.Close()
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if !report.OK() || report.TinSidecarCheck != "checked" {
		t.Fatalf("Verify failed: OK=%v sidecar=%q findings=%+v", report.OK(), report.TinSidecarCheck, report.Findings)
	}

	// Reopen database and confirm zero full builds + bit-identical parity across all queries.
	db2, c2 := openLayeredTinDatabase(t, dir)
	defer db2.Close()
	reSnap, err := c2.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer reSnap.Close()
	assertLayeredDurableParity(t, c2, reSnap, "reopened-pure-inserts", true)
	if c2.tinFullBuilds != 0 {
		t.Fatalf("reopen full builds = %d, want 0", c2.tinFullBuilds)
	}
	hits, err := c2.TinSearch(reSnap, "/body", "pureinsert", 200)
	if err != nil || len(hits) != 100 {
		t.Fatalf("TinSearch(pureinsert) = %d hits err=%v, want 100", len(hits), err)
	}
	hits, err = c2.TinSearch(reSnap, "/body", "pureupdate", 50)
	if err != nil || len(hits) != 20 {
		t.Fatalf("TinSearch(pureupdate) = %d hits err=%v, want 20", len(hits), err)
	}
}

// TestTinCOWBucketRemovalAndRecreate verifies COW deltaLeafRefs and
// deltaBucketKeys when deleting all rows in a bucket removes/merges a primary
// leaf and subsequent inserts repopulate that key range.
func TestTinCOWBucketRemovalAndRecreate(t *testing.T) {
	setTinCompactRows(t, math.MaxInt/8)
	dir := t.TempDir()
	db, c := openReopenedLayeredFixture(t, dir, 1200)
	c.stopTinSaver()
	c.tinCompactor.mu.Lock()
	c.tinCompactor.closed = true
	c.tinCompactor.mu.Unlock()

	baseSnap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer baseSnap.Close()
	base, err := c.tinBuild(baseSnap)
	if err != nil {
		t.Fatal(err)
	}
	// Pick one middle bucket from base and delete all its keys in one batch so
	// the primary leaf empties/reclaims and shrinks the router bucket set.
	var targetBucket storeio.BucketID
	var targetKeys [][]byte
	for b, ks := range base.baseBucketKeys {
		if len(ks) > 0 && len(ks) < 300 {
			targetBucket = b
			targetKeys = ks
			break
		}
	}
	if len(targetKeys) == 0 {
		t.Fatal("setup: could not find non-empty base bucket")
	}
	for _, k := range targetKeys {
		if _, err := c.Delete(k); err != nil {
			t.Fatal(err)
		}
	}
	snap1, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap1.Close()
	assertLayeredDurableParity(t, c, snap1, "after-bucket-delete", true)

	// Re-insert half the deleted keys with fresh text and verify parity, save, and reopen.
	for i := 0; i < len(targetKeys); i += 2 {
		mustPut(t, c, string(targetKeys[i]), fmt.Sprintf(`{"body":"revivedbucket apple %d","title":"revivedtitle %d"}`, i, i))
	}
	snap2, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap2.Close()
	assertLayeredDurableParity(t, c, snap2, "after-bucket-revive", true)

	gen2, err := c.tinBuild(snap2)
	if err != nil {
		t.Fatal(err)
	}
	copyPath := filepath.Join(dir, "bucket_revive.tin")
	if err := saveTinSnapshotBuild(copyPath, snap2.state.root.StoreID, gen2); err != nil {
		t.Fatalf("saveTinSnapshotBuild: %v", err)
	}
	opened, f, err := openTinSnapshotBuild(copyPath, snap2.state.root.StoreID, gen2.paths)
	if err != nil {
		t.Fatalf("openTinSnapshotBuild: %v", err)
	}
	_ = f.Close()
	if opened.liveRows != gen2.liveRows || opened.numLeafRefs() != gen2.numLeafRefs() {
		t.Fatalf("opened rows/leaves = %d/%d, want %d/%d", opened.liveRows, opened.numLeafRefs(), gen2.liveRows, gen2.numLeafRefs())
	}
	_ = targetBucket
	_ = db
}

// TestTinCOWAmortizedFlattenOnHeavyGrowth verifies that growing a small base
// well past its amortized flattening threshold keeps every ordinal, slot, and
// search result exact without losing any prior snapshot state.
func TestTinCOWAmortizedFlattenOnHeavyGrowth(t *testing.T) {
	dir := t.TempDir()
	opts := Options{Backend: BackendPortable}
	collOpts := opts
	collOpts.Indexes = []store.IndexDefinition{
		{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin},
	}
	db, err := OpenDatabase(dir, DatabaseOptions{Options: opts})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	c, err := db.CreateTable("docs", collOpts)
	if err != nil {
		t.Fatal(err)
	}
	c.stopTinSaver()
	c.tinCompactor.mu.Lock()
	c.tinCompactor.closed = true
	c.tinCompactor.mu.Unlock()

	// Seed 200 rows so the initial base is small.
	for i := 0; i < 200; i++ {
		mustPut(t, c, fmt.Sprintf("k-%05d", i), fmt.Sprintf(`{"body":"seeddoc item%05d"}`, i))
	}
	snap0, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap0.Close()
	if _, err := c.tinBuild(snap0); err != nil {
		t.Fatal(err)
	}

	// Insert 1300 rows in batches of 50 (triggering incremental derivation past
	// len(base)/2 + 1024 so copyOrdinals runs its amortized flatten path).
	next := 200
	for step := 0; step < 26; step++ {
		if err := c.Update(func(w *WriteBatch) error {
			for j := 0; j < 50; j++ {
				id := next + j
				if err := w.Put([]byte(fmt.Sprintf("k-%05d", id)), []byte(fmt.Sprintf(`{"body":"growdoc item%05d"}`, id))); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		next += 50
		s, err := c.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.TinSearch(s, "/body", "growdoc", 5); err != nil {
			_ = s.Close()
			t.Fatal(err)
		}
		_ = s.Close()
	}

	finalSnap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer finalSnap.Close()
	hits, err := c.TinSearch(finalSnap, "/body", "growdoc", 2000)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1300 {
		t.Fatalf("growdoc hits = %d, want 1300", len(hits))
	}
	seedHits, err := c.TinSearch(snap0, "/body", "seeddoc", 300)
	if err != nil || len(seedHits) != 200 {
		t.Fatalf("snap0 seeddoc hits = %d err=%v, want 200", len(seedHits), err)
	}
}

// TestTinCOWOrdinalTableOverlayEdges directly tests every COW overlay branch:
// removing a base bucket, removing a delta-only bucket, re-creating a removed
// base bucket, relocating a key across buckets, and reverting a slot override
// back to its base slot.
func TestTinCOWOrdinalTableOverlayEdges(t *testing.T) {
	k0, k1, k2 := []byte("k0"), []byte("k1"), []byte("k2")
	ref1 := storeio.PageRef{Offset: 100, LogicalID: 1, Generation: 1, Length: 4096, Kind: 1}
	ref2 := storeio.PageRef{Offset: 200, LogicalID: 2, Generation: 1, Length: 4096, Kind: 1}
	ref1v2 := storeio.PageRef{Offset: 300, LogicalID: 1, Generation: 2, Length: 4096, Kind: 1}
	ref3 := storeio.PageRef{Offset: 400, LogicalID: 3, Generation: 2, Length: 4096, Kind: 1}
	ref2v2 := storeio.PageRef{Offset: 500, LogicalID: 2, Generation: 3, Length: 4096, Kind: 1}

	baseKeyToOrd := bytemap.NewTable[uint64](3)
	baseKeyToOrd.Put(k0, 0)
	baseKeyToOrd.Put(k1, 1)
	baseKeyToOrd.Put(k2, 2)
	base := &tinSnapshotBuild{
		keys:             tinKeySlabFromSlices(k0, k1, k2),
		slots:            &tinSlotMap{slots: []TinSlotHit{{Chunk: 4, Bit: 0}, {Chunk: 4, Bit: 1}, {Chunk: 8, Bit: 0}}, rows: 3},
		baseKeyToOrdinal: baseKeyToOrd,
		leafRefs: map[storeio.BucketID]storeio.PageRef{
			1: ref1, 2: ref2,
		},
		leafRefCount: 2,
		baseBucketKeys: map[storeio.BucketID][][]byte{
			1: {k0, k1}, 2: {k2},
		},
		liveRows: 3,
	}

	buildFrom := func(parent *tinSnapshotBuild, diff *tinLeafDiff) (*tinSnapshotBuild, []uint64) {
		tbl := parent.copyOrdinals()
		var killed []uint64
		if err := tbl.applyKeys(parent, diff,
			func(ord uint64) { killed = append(killed, ord) },
			func(_ *tinUpdatedRow, _ uint64, _ bool) error { return nil },
		); err != nil {
			t.Fatalf("applyKeys: %v", err)
		}
		return &tinSnapshotBuild{
			keys:              tbl.baseKeys,
			keyOverrides:      tbl.keyOverrides,
			keyAppended:       tbl.keyAppended,
			slots:             tbl.slotMap(),
			baseKeyToOrdinal:  tbl.baseKeyToOrdinal,
			deltaKeyToOrdinal: tbl.deltaKeyToOrdinal,
			leafRefs:          tbl.baseLeafRefs,
			deltaLeafRefs:     tbl.deltaLeafRefs,
			leafRefCount:      tbl.leafRefCount,
			baseBucketKeys:    tbl.baseBucketKeys,
			deltaBucketKeys:   tbl.deltaBucketKeys,
			liveRows:          tbl.liveRows,
		}, killed
	}

	// Step 1: Remove base bucket 2 (relocating k2 to bucket 1!), add delta bucket 3 with k3.
	k3 := []byte("k3")
	gen1, killed1 := buildFrom(base, &tinLeafDiff{
		curLeafCount:   2,
		removedBuckets: []storeio.BucketID{2},
		changedRoutes: []storeio.ResidentPrimaryRoute{
			{Bucket: 1, Ref: ref1v2},
			{Bucket: 3, Ref: ref3},
		},
		newKeySet: func() *bytemap.Set {
			s := bytemap.NewSet(3)
			s.Add([]byte("k0"))
			s.Add([]byte("k2"))
			s.Add([]byte("k3"))
			return s
		}(),
		newBucketKeys: map[storeio.BucketID][][]byte{
			1: {k0, k2},
			3: {k3},
		},
		updatedRows: []tinUpdatedRow{
			{key: k0, slot: TinSlotHit{Chunk: 4, Bit: 0}}, // unchanged slot!
			{key: k2, slot: TinSlotHit{Chunk: 4, Bit: 2}}, // moved slot from bucket 2 -> bucket 1
			{key: k3, slot: TinSlotHit{Chunk: 12, Bit: 0}},
		},
	})
	if len(killed1) != 1 || killed1[0] != 1 {
		t.Fatalf("gen1 killed = %v, want [1] (k1 deleted, k2 relocated)", killed1)
	}
	if gen1.numLeafRefs() != 2 {
		t.Fatalf("gen1 numLeafRefs = %d, want 2", gen1.numLeafRefs())
	}
	if _, ok := gen1.leafRefAt(2); ok {
		t.Fatal("gen1 still resolves removed base bucket 2")
	}
	if got := gen1.bucketKeysAt(2); got != nil {
		t.Fatalf("gen1 bucketKeysAt(2) = %v, want nil", got)
	}
	if gotRef, ok := gen1.leafRefAt(3); !ok || gotRef != ref3 {
		t.Fatalf("gen1 leafRefAt(3) = (%+v, %v), want (%+v, true)", gotRef, ok, ref3)
	}
	if ord, ok := gen1.ordinalOf(k2); !ok || ord != 2 {
		t.Fatalf("gen1 relocated k2 ordinal = (%d, %v), want (2, true)", ord, ok)
	}
	if s, ok := gen1.slots.slotAt(2); !ok || s != (TinSlotHit{Chunk: 4, Bit: 2}) {
		t.Fatalf("gen1 slotAt(2) = (%+v, %v), want {4 2}", s, ok)
	}
	// k0's slot did not change, so slotOverrides must NOT contain ordinal 0.
	if _, has0 := gen1.slots.overrides[0]; has0 {
		t.Fatal("gen1 unnecessarily stored unchanged slot for ordinal 0 in slotOverrides")
	}
	seenLeaves := map[storeio.BucketID]storeio.PageRef{}
	gen1.forEachLeafRef(func(b storeio.BucketID, ref storeio.PageRef) { seenLeaves[b] = ref })
	if len(seenLeaves) != 2 || seenLeaves[1] != ref1v2 || seenLeaves[3] != ref3 {
		t.Fatalf("gen1 forEachLeafRef = %+v, want {1:ref1v2 3:ref3}", seenLeaves)
	}

	// Step 2: Remove delta-only bucket 3 (deleting k3), revive removed base bucket 2
	// moving k2 back to its exact original base slot {8, 0}.
	gen2, killed2 := buildFrom(gen1, &tinLeafDiff{
		curLeafCount:   2,
		removedBuckets: []storeio.BucketID{3},
		changedRoutes: []storeio.ResidentPrimaryRoute{
			{Bucket: 1, Ref: ref1}, // reverted ref1
			{Bucket: 2, Ref: ref2v2},
		},
		newKeySet: func() *bytemap.Set {
			s := bytemap.NewSet(2)
			s.Add([]byte("k0"))
			s.Add([]byte("k2"))
			return s
		}(),
		newBucketKeys: map[storeio.BucketID][][]byte{
			1: {k0},
			2: {k2},
		},
		updatedRows: []tinUpdatedRow{
			{key: k0, slot: TinSlotHit{Chunk: 4, Bit: 0}},
			{key: k2, slot: TinSlotHit{Chunk: 8, Bit: 0}}, // reverted to baseSlots[2]!
		},
	})
	if len(killed2) != 1 || killed2[0] != 3 {
		t.Fatalf("gen2 killed = %v, want [3] (k3)", killed2)
	}
	if _, leaked := gen2.deltaLeafRefs[3]; leaked {
		t.Fatal("gen2 leaked removed delta-only bucket 3 in deltaLeafRefs")
	}
	if _, leaked := gen2.deltaBucketKeys[3]; leaked {
		t.Fatal("gen2 leaked removed delta-only bucket 3 in deltaBucketKeys")
	}
	if gen2.deltaKeyToOrdinal != nil && gen2.deltaKeyToOrdinal.Has([]byte("k3")) {
		t.Fatal("gen2 leaked removed delta-only key k3 in deltaKeyToOrdinal")
	}
	if gotRef, ok := gen2.leafRefAt(2); !ok || gotRef != ref2v2 {
		t.Fatalf("gen2 revived bucket 2 ref = (%+v, %v), want (%+v, true)", gotRef, ok, ref2v2)
	}
	if gen2.slots.overrides != nil {
		t.Fatalf("gen2 slotOverrides = %+v, want nil after k2 reverted to base slot", gen2.slots.overrides)
	}
	if s, ok := gen2.slots.slotAt(2); !ok || s != (TinSlotHit{Chunk: 8, Bit: 0}) {
		t.Fatalf("gen2 slotAt(2) = (%+v, %v), want {8 0}", s, ok)
	}
	// Verify base was completely untouched by both derivations.
	if base.deltaKeyToOrdinal != nil || base.deltaBucketKeys != nil || base.deltaLeafRefs != nil {
		t.Fatal("base deltas mutated")
	}
	if ord, ok := base.ordinalOf(k1); !ok || ord != 1 {
		t.Fatalf("base ordinalOf(k1) = (%d, %v), want (1, true)", ord, ok)
	}
}

func BenchmarkTinDerivedSingleWrite(b *testing.B) {
	const corpus = 20000

	b.Run("Update20k", func(b *testing.B) {
		tinCompactRowsOverride = math.MaxInt / 8
		defer func() { tinCompactRowsOverride = 0 }()
		db, c, _ := openTinResidentBench(b, corpus)
		defer db.Close()
		c.waitTinSidecarSaverIdle()
		c.tinSaver.mu.Lock()
		c.tinSaver.closed = true
		c.tinSaver.mu.Unlock()
		c.tinCompactor.mu.Lock()
		c.tinCompactor.closed = true
		c.tinCompactor.mu.Unlock()

		baseSnap, err := c.Snapshot()
		if err != nil {
			b.Fatal(err)
		}
		defer baseSnap.Close()
		base, err := c.tinBuild(baseSnap)
		if err != nil {
			b.Fatal(err)
		}
		paths, err := baseSnap.compileTinPaths()
		if err != nil {
			b.Fatal(err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			mustPut(b, c, "doc-0000042", benchTinResidentBody(42, i+1))
			snap, err := c.Snapshot()
			if err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
			derived, ok, err := snap.buildTinSnapshotIncremental(base, paths)
			b.StopTimer()
			if err != nil || !ok {
				b.Fatalf("buildTinSnapshotIncremental: ok=%v err=%v", ok, err)
			}
			derived.release()
			_ = snap.Close()
		}
	})

	b.Run("Insert20k", func(b *testing.B) {
		tinCompactRowsOverride = math.MaxInt / 8
		defer func() { tinCompactRowsOverride = 0 }()
		db, c, _ := openTinResidentBench(b, corpus)
		defer db.Close()
		c.waitTinSidecarSaverIdle()
		c.tinSaver.mu.Lock()
		c.tinSaver.closed = true
		c.tinSaver.mu.Unlock()
		c.tinCompactor.mu.Lock()
		c.tinCompactor.closed = true
		c.tinCompactor.mu.Unlock()

		baseSnap, err := c.Snapshot()
		if err != nil {
			b.Fatal(err)
		}
		defer baseSnap.Close()
		base, err := c.tinBuild(baseSnap)
		if err != nil {
			b.Fatal(err)
		}
		paths, err := baseSnap.compileTinPaths()
		if err != nil {
			b.Fatal(err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			mustPut(b, c, "doc-0000042-new", benchTinResidentBody(999999, i+1))
			snap, err := c.Snapshot()
			if err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
			derived, ok, err := snap.buildTinSnapshotIncremental(base, paths)
			b.StopTimer()
			if err != nil || !ok {
				b.Fatalf("buildTinSnapshotIncremental: ok=%v err=%v", ok, err)
			}
			derived.release()
			_ = snap.Close()
			if _, err := c.Delete([]byte("doc-0000042-new")); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Retained4Gens20k", func(b *testing.B) {
		tinCompactRowsOverride = math.MaxInt / 8
		defer func() { tinCompactRowsOverride = 0 }()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			db, c, search := openTinResidentBench(b, corpus)
			c.waitTinSidecarSaverIdle()
			c.tinSaver.mu.Lock()
			c.tinSaver.closed = true
			c.tinSaver.mu.Unlock()
			c.tinCompactor.mu.Lock()
			c.tinCompactor.closed = true
			c.tinCompactor.mu.Unlock()

			b.StartTimer()
			mustPut(b, c, "doc-0000042", benchTinResidentBody(42, 1))
			search(c, "luxury")
			mustPut(b, c, "doc-9999001", benchTinResidentBody(9999001, 2))
			search(c, "luxury")
			if _, err := c.Delete([]byte("doc-0001000")); err != nil {
				b.Fatal(err)
			}
			search(c, "luxury")
			mustPut(b, c, fmt.Sprintf("doc-%07d", 5000), benchTinResidentBody(5000, 3))
			search(c, "luxury")
			b.StopTimer()

			c.tinMu.Lock()
			cachedGens := len(c.tinBuilds)
			c.tinMu.Unlock()
			if cachedGens != maxDurableTinCacheGenerations {
				b.Fatalf("cachedGens = %d, want %d", cachedGens, maxDurableTinCacheGenerations)
			}

			runtime.GC()
			runtime.GC()
			var with, without runtime.MemStats
			runtime.ReadMemStats(&with)
			c.tinMu.Lock()
			c.releaseTinCacheLocked()
			c.tinMu.Unlock()
			runtime.GC()
			runtime.GC()
			runtime.ReadMemStats(&without)
			b.ReportMetric(float64(int64(with.HeapAlloc)-int64(without.HeapAlloc)), "tin-heap-bytes")
			_ = db.Close()
		}
	})
}
