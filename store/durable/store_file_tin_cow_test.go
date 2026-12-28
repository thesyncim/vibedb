package durable

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"reflect"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

// TestTinCOWSharedMapsAndOdeltaPerDerivation10k verifies that across a 10k-row
// table, derived generations share baseKeyToOrdinal, baseBucketKeys (and
// untouched bucket slices), and leafRefs COW with O(delta) per-derivation
// overlays across single-row updates, inserts, deletes, concurrent readers on
// older snapshots, compaction, and reopen.
func TestTinCOWSharedMapsAndOdeltaPerDerivation10k(t *testing.T) {
	setTinCompactRows(t, math.MaxInt/8)
	dir := t.TempDir()
	opts := Options{Backend: BackendPortable}
	collOpts := opts
	collOpts.Indexes = []store.IndexDefinition{
		{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin},
		{Name: "title_tin", Paths: []string{"/title"}, Kind: store.IndexTin},
	}
	db, err := OpenDatabase(dir, DatabaseOptions{Options: opts})
	if err != nil {
		t.Fatal(err)
	}
	c, err := db.CreateTable("docs", collOpts)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}

	const initialRows = 10000
	for start := 0; start < initialRows; start += 64 {
		if err := c.Update(func(w *WriteBatch) error {
			for i := start; i < start+64 && i < initialRows; i++ {
				if err := w.Put(
					[]byte(fmt.Sprintf("doc-%05d", i)),
					[]byte(layeredDoc(i, 0)),
				); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	initSnap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := initSnap.TinBuildForPath("/body"); err != nil {
		t.Fatal(err)
	}
	_ = initSnap.Close()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = OpenDatabase(dir, DatabaseOptions{Options: opts})
	if err != nil {
		t.Fatal(err)
	}
	c, ok := db.Table("docs")
	if !ok {
		_ = db.Close()
		t.Fatal("reopened database lost docs")
	}
	closed := false
	t.Cleanup(func() {
		if !closed {
			_ = db.Close()
		}
		if open, _, _, forced := c.tinBaseFileStats(); open != 0 || forced != 0 {
			t.Errorf("after Close: %d base files open, %d force-closed", open, forced)
		}
	})
	c.stopTinSaver()
	c.tinCompactor.mu.Lock()
	c.tinCompactor.closed = true
	c.tinCompactor.mu.Unlock()

	baseSnap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	base, err := c.tinBuild(baseSnap)
	if err != nil {
		t.Fatal(err)
	}
	if base.readerCount == 0 || tinTableLen(base.baseKeyToOrdinal) != initialRows {
		t.Fatalf("setup: expected reopened base with %d rows, got readers=%d map=%d",
			initialRows, base.readerCount, tinTableLen(base.baseKeyToOrdinal))
	}
	baseKeyMapPtr := base.baseKeyToOrdinal
	baseBucketMapPtr := reflect.ValueOf(base.baseBucketKeys).UnsafePointer()
	baseLeafMapPtr := reflect.ValueOf(base.leafRefs).UnsafePointer()

	// Gen 1: single-row update (no key additions or deletions).
	mustPut(t, c, "doc-00042", `{"body":"uniqueupdateone apple","title":"uniqueupdateone title"}`)
	snap1, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	gen1, err := c.tinBuild(snap1)
	if err != nil {
		t.Fatal(err)
	}
	if gen1.baseKeyToOrdinal != baseKeyMapPtr ||
		reflect.ValueOf(gen1.baseBucketKeys).UnsafePointer() != baseBucketMapPtr ||
		reflect.ValueOf(gen1.leafRefs).UnsafePointer() != baseLeafMapPtr {
		t.Fatal("gen1 did not share immutable base maps COW")
	}
	if tinTableLen(gen1.deltaKeyToOrdinal) != 0 {
		t.Fatalf("gen1 update allocated deltaKeyToOrdinal of len %d, want 0", tinTableLen(gen1.deltaKeyToOrdinal))
	}
	if len(gen1.deltaBucketKeys) == 0 || len(gen1.deltaBucketKeys) > 2 {
		t.Fatalf("gen1 deltaBucketKeys len = %d, want 1..2", len(gen1.deltaBucketKeys))
	}
	if len(gen1.deltaLeafRefs) != len(gen1.deltaBucketKeys) {
		t.Fatalf("gen1 deltaLeafRefs=%d != deltaBucketKeys=%d", len(gen1.deltaLeafRefs), len(gen1.deltaBucketKeys))
	}
	// Verify every untouched bucket shares the exact same [][]byte backing slice.
	untouchedChecked := 0
	for b, baseSlice := range base.baseBucketKeys {
		if _, mutated := gen1.deltaBucketKeys[b]; mutated {
			continue
		}
		gotSlice := gen1.bucketKeysAt(b)
		if len(gotSlice) != len(baseSlice) || (len(baseSlice) > 0 && &gotSlice[0] != &baseSlice[0]) {
			t.Fatalf("untouched bucket %d did not share base [][]byte slice", b)
		}
		untouchedChecked++
	}
	if untouchedChecked < 10 {
		t.Fatalf("expected many untouched shared buckets across 10k rows, checked %d", untouchedChecked)
	}

	// Gen 2: single-row insert (adds 1 entry to deltaKeyToOrdinal).
	mustPut(t, c, "doc-99999", `{"body":"uniqueinserttwo sapphire","title":"uniqueinserttwo title"}`)
	snap2, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	gen2, err := c.tinBuild(snap2)
	if err != nil {
		t.Fatal(err)
	}
	if gen2.baseKeyToOrdinal != baseKeyMapPtr ||
		reflect.ValueOf(gen2.baseBucketKeys).UnsafePointer() != baseBucketMapPtr ||
		reflect.ValueOf(gen2.leafRefs).UnsafePointer() != baseLeafMapPtr {
		t.Fatal("gen2 did not share immutable base maps COW")
	}
	if tinTableLen(gen2.deltaKeyToOrdinal) != 1 {
		t.Fatalf("gen2 deltaKeyToOrdinal len = %d, want 1", tinTableLen(gen2.deltaKeyToOrdinal))
	}
	if ord, ok := gen2.ordinalOf([]byte("doc-99999")); !ok || ord != uint64(initialRows) {
		t.Fatalf("gen2 ordinalOf(doc-99999) = (%d, %v), want (%d, true)", ord, ok, initialRows)
	}
	if _, ok := base.ordinalOf([]byte("doc-99999")); ok {
		t.Fatal("base saw gen2 inserted key")
	}
	if _, ok := gen1.ordinalOf([]byte("doc-99999")); ok {
		t.Fatal("gen1 saw gen2 inserted key")
	}

	// Gen 3: single-row delete of an existing base key (adds 1 tombstone to deltaKeyToOrdinal).
	if _, err := c.Delete([]byte("doc-05000")); err != nil {
		t.Fatal(err)
	}
	snap3, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	gen3, err := c.tinBuild(snap3)
	if err != nil {
		t.Fatal(err)
	}
	if gen3.baseKeyToOrdinal != baseKeyMapPtr ||
		reflect.ValueOf(gen3.baseBucketKeys).UnsafePointer() != baseBucketMapPtr ||
		reflect.ValueOf(gen3.leafRefs).UnsafePointer() != baseLeafMapPtr {
		t.Fatal("gen3 did not share immutable base maps COW")
	}
	if tinTableLen(gen3.deltaKeyToOrdinal) != 2 {
		t.Fatalf("gen3 deltaKeyToOrdinal len = %d, want 2", tinTableLen(gen3.deltaKeyToOrdinal))
	}
	if ord, ok := gen3.deltaKeyToOrdinal.Get([]byte("doc-05000")); !ok || ord != tinOrdinalDeleted {
		t.Fatalf("gen3 tombstone = (%d, %v), want (tinOrdinalDeleted, true)", ord, ok)
	}
	if gen3.deltaKeyToOrdinal == gen2.deltaKeyToOrdinal {
		t.Fatal("gen3 mutated gen2 deltaKeyToOrdinal map in place")
	}
	if _, ok := gen3.ordinalOf([]byte("doc-05000")); ok {
		t.Fatal("gen3 still resolves deleted doc-05000")
	}
	for label, bld := range map[string]*tinSnapshotBuild{"base": base, "gen1": gen1, "gen2": gen2} {
		if ord, ok := bld.ordinalOf([]byte("doc-05000")); !ok || !bytes.Equal(bld.keyAt(ord), []byte("doc-05000")) {
			t.Fatalf("%s lost doc-05000 after gen3 delete: ord=%d ok=%v", label, ord, ok)
		}
	}

	// Concurrent readers across all 4 pinned generations while another goroutine
	// drives compaction and further derivations (verifies zero data races under -race).
	snaps := []*Snapshot{baseSnap, snap1, snap2, snap3}
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for gIdx, s := range snaps {
		for r := 0; r < 2; r++ {
			wg.Add(1)
			go func(genIdx int, snap *Snapshot) {
				defer wg.Done()
				for iter := 0; iter < 15; iter++ {
					hits, err := c.TinSearch(snap, "/body", "uniqueupdateone", 10)
					if err != nil {
						errCh <- fmt.Errorf("gen%d search update: %w", genIdx, err)
						return
					}
					wantUpdate := 0
					if genIdx >= 1 {
						wantUpdate = 1
					}
					if len(hits) != wantUpdate {
						errCh <- fmt.Errorf("gen%d uniqueupdateone hits=%d want=%d", genIdx, len(hits), wantUpdate)
						return
					}
					hits2, err := c.TinSearch(snap, "/body", "uniqueinserttwo", 10)
					if err != nil {
						errCh <- fmt.Errorf("gen%d search insert: %w", genIdx, err)
						return
					}
					wantInsert := 0
					if genIdx >= 2 {
						wantInsert = 1
					}
					if len(hits2) != wantInsert {
						errCh <- fmt.Errorf("gen%d uniqueinserttwo hits=%d want=%d", genIdx, len(hits2), wantInsert)
						return
					}
					if _, err := c.TinSearch(snap, "/body", "apple AND gem", 10); err != nil {
						errCh <- fmt.Errorf("gen%d search apple AND gem: %w", genIdx, err)
						return
					}
				}
			}(gIdx, s)
		}
	}

	// Compact gen3 concurrently with readers on older snapshots.
	if err := c.compactTinBuild(c.tinSidecarPath, gen3); err != nil {
		t.Fatalf("compactTinBuild(gen3): %v", err)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Verify compacted build flattened all delta overlays cleanly and reclaimed the dead ordinal.
	c.tinMu.Lock()
	compacted := c.tinBuilds[gen3.generation]
	if compacted != nil {
		compacted.acquire()
	}
	c.tinMu.Unlock()
	if compacted == nil {
		t.Fatal("expected compacted build for gen3 in cache")
	}
	if compacted.deltaKeyToOrdinal != nil || compacted.deltaBucketKeys != nil || compacted.deltaLeafRefs != nil ||
		compacted.keyOverrides != nil || compacted.keyAppended.len() != 0 ||
		compacted.slots.overrides != nil || compacted.slots.appended != nil {
		t.Fatalf("compacted build retained unflattened deltas: k2o=%d bk=%d lr=%d ko=%d ka=%d so=%d sa=%d",
			tinTableLen(compacted.deltaKeyToOrdinal), len(compacted.deltaBucketKeys), len(compacted.deltaLeafRefs),
			len(compacted.keyOverrides), compacted.keyAppended.len(),
			len(compacted.slots.overrides), len(compacted.slots.appended))
	}
	if compacted.liveRows != initialRows || compacted.numOrdinals() != initialRows {
		t.Fatalf("compacted rows/ords = %d/%d, want %d/%d", compacted.liveRows, compacted.numOrdinals(), initialRows, initialRows)
	}
	if _, ok := compacted.ordinalOf([]byte("doc-05000")); ok {
		t.Fatal("compacted build still maps deleted doc-05000")
	}
	if ord, ok := compacted.ordinalOf([]byte("doc-99999")); !ok || !bytes.Equal(compacted.keyAt(ord), []byte("doc-99999")) {
		t.Fatalf("compacted build lost doc-99999: ord=%d ok=%v", ord, ok)
	}
	// Persist compacted build and reopen.
	if err := saveTinSnapshotBuild(c.tinSidecarPath, snap3.state.root.StoreID, compacted); err != nil {
		t.Fatalf("saveTinSnapshotBuild(compacted): %v", err)
	}
	compacted.release()

	_ = baseSnap.Close()
	_ = snap1.Close()
	_ = snap2.Close()
	_ = snap3.Close()
	primaryPath := c.file.Name()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	closed = true

	// Verify primary + .tin sidecar integrity on disk.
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

	db2, err := OpenDatabase(dir, DatabaseOptions{Options: opts})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	c2, ok := db2.Table("docs")
	if !ok {
		t.Fatal("second reopen lost docs")
	}
	reSnap, err := c2.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer reSnap.Close()
	hits, err := c2.TinSearch(reSnap, "/body", "uniqueinserttwo", 10)
	if err != nil || len(hits) != 1 || hits[0].Key != "doc-99999" {
		t.Fatalf("reopened TinSearch(uniqueinserttwo) = %+v err=%v", hits, err)
	}
	hits, err = c2.TinSearch(reSnap, "/body", "uniqueupdateone", 10)
	if err != nil || len(hits) != 1 || hits[0].Key != "doc-00042" {
		t.Fatalf("reopened TinSearch(uniqueupdateone) = %+v err=%v", hits, err)
	}
	if c2.tinFullBuilds != 0 {
		t.Fatalf("reopen performed %d full builds, want 0", c2.tinFullBuilds)
	}
}

// TestTinCOWDeleteReinsertAcrossGenerations exercises delete -> re-insert ->
// update -> delete -> re-insert of both base keys (tombstone sentinel in
// deltaKeyToOrdinal) and delta-only keys across both layered and heap builds.
func TestTinCOWDeleteReinsertAcrossGenerations(t *testing.T) {
	for _, layered := range []bool{true, false} {
		name := "heap"
		if layered {
			name = "layered"
		}
		t.Run(name, func(t *testing.T) {
			setTinCompactRows(t, math.MaxInt/8)
			dir := t.TempDir()
			var db *Database
			var c *Table
			if layered {
				db, c = openReopenedLayeredFixture(t, dir, 1000)
				c.stopTinSaver()
			} else {
				db, c = openLayeredTinDatabase(t, dir)
				t.Cleanup(func() { _ = db.Close() })
				for i := 0; i < 1000; i++ {
					mustPut(t, c, fmt.Sprintf("doc-%05d", i), layeredDoc(i, 0))
				}
				c.stopTinSaver()
			}
			c.tinCompactor.mu.Lock()
			c.tinCompactor.closed = true
			c.tinCompactor.mu.Unlock()

			// Give doc-00042 a unique token in base if heap; for layered, use its initial build.
			snap0, err := c.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snap0.Close()
			base, err := c.tinBuild(snap0)
			if err != nil {
				t.Fatal(err)
			}
			ord0, ok := base.ordinalOf([]byte("doc-00042"))
			if !ok {
				t.Fatal("setup: doc-00042 missing from base")
			}

			// Gen 1: delete base key doc-00042 -> tombstone sentinel in deltaKeyToOrdinal.
			if _, err := c.Delete([]byte("doc-00042")); err != nil {
				t.Fatal(err)
			}
			snap1, err := c.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snap1.Close()
			gen1, err := c.tinBuild(snap1)
			if err != nil {
				t.Fatal(err)
			}
			if ord, ok := gen1.deltaKeyToOrdinal.Get([]byte("doc-00042")); !ok || ord != tinOrdinalDeleted {
				t.Fatalf("gen1 tombstone = (%d, %v), want (tinOrdinalDeleted, true)", ord, ok)
			}
			if _, ok := gen1.ordinalOf([]byte("doc-00042")); ok {
				t.Fatal("gen1 still resolved deleted doc-00042")
			}
			assertLayeredDurableParity(t, c, snap1, "gen1-delete", layered)

			// Gen 2: re-insert doc-00042 -> overrides tombstone sentinel with new ordinal.
			mustPut(t, c, "doc-00042", `{"body":"sapphire phoenix","title":"sapphire title"}`)
			snap2, err := c.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snap2.Close()
			gen2, err := c.tinBuild(snap2)
			if err != nil {
				t.Fatal(err)
			}
			ord1, ok := gen2.ordinalOf([]byte("doc-00042"))
			if !ok || ord1 == ord0 || ord1 < uint64(gen2.keys.len()) {
				t.Fatalf("gen2 re-inserted ordinal = (%d, %v), want >= %d and != %d", ord1, ok, gen2.keys.len(), ord0)
			}
			if gen2.keyAt(ord0) != nil || !bytes.Equal(gen2.keyAt(ord1), []byte("doc-00042")) {
				t.Fatalf("gen2 keyAt(ord0)=%q keyAt(ord1)=%q", gen2.keyAt(ord0), gen2.keyAt(ord1))
			}
			assertLayeredDurableParity(t, c, snap2, "gen2-reinsert", layered)

			// Gen 3: update re-inserted doc-00042 -> retains ord1.
			mustPut(t, c, "doc-00042", `{"body":"emerald dragon","title":"emerald title"}`)
			snap3, err := c.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snap3.Close()
			gen3, err := c.tinBuild(snap3)
			if err != nil {
				t.Fatal(err)
			}
			if gotOrd, ok := gen3.ordinalOf([]byte("doc-00042")); !ok || gotOrd != ord1 {
				t.Fatalf("gen3 updated ordinal = (%d, %v), want (%d, true)", gotOrd, ok, ord1)
			}
			assertLayeredDurableParity(t, c, snap3, "gen3-update-reinserted", layered)

			// Gen 4: delete doc-00042 a second time -> restores tombstone sentinel in deltaKeyToOrdinal.
			if _, err := c.Delete([]byte("doc-00042")); err != nil {
				t.Fatal(err)
			}
			snap4, err := c.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snap4.Close()
			gen4, err := c.tinBuild(snap4)
			if err != nil {
				t.Fatal(err)
			}
			if ord, ok := gen4.deltaKeyToOrdinal.Get([]byte("doc-00042")); !ok || ord != tinOrdinalDeleted {
				t.Fatalf("gen4 second delete tombstone = (%d, %v), want (tinOrdinalDeleted, true)", ord, ok)
			}
			if _, ok := gen4.ordinalOf([]byte("doc-00042")); ok {
				t.Fatal("gen4 still resolved twice-deleted doc-00042")
			}
			if gen4.keyAt(ord1) != nil {
				t.Fatalf("gen4 keyAt(ord1) = %q, want nil", gen4.keyAt(ord1))
			}
			assertLayeredDurableParity(t, c, snap4, "gen4-delete-again", layered)

			// Gen 5: re-insert doc-00042 a third time + insert & delete a delta-only key.
			mustPut(t, c, "doc-00042", `{"body":"obsidian griffin","title":"obsidian title"}`)
			mustPut(t, c, "doc-delta-only", `{"body":"topaz sphinx","title":"topaz title"}`)
			snap5, err := c.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snap5.Close()
			gen5, err := c.tinBuild(snap5)
			if err != nil {
				t.Fatal(err)
			}
			ord2, ok := gen5.ordinalOf([]byte("doc-00042"))
			if !ok || ord2 <= ord1 {
				t.Fatalf("gen5 third ordinal = (%d, %v), want > %d", ord2, ok, ord1)
			}
			if _, ok := gen5.ordinalOf([]byte("doc-delta-only")); !ok {
				t.Fatal("gen5 missing doc-delta-only")
			}
			assertLayeredDurableParity(t, c, snap5, "gen5-reinsert-third", layered)

			// Gen 6: delete delta-only key -> must be removed from deltaKeyToOrdinal without leaving a tombstone.
			if _, err := c.Delete([]byte("doc-delta-only")); err != nil {
				t.Fatal(err)
			}
			snap6, err := c.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snap6.Close()
			gen6, err := c.tinBuild(snap6)
			if err != nil {
				t.Fatal(err)
			}
			if _, present := gen6.deltaKeyToOrdinal.Get([]byte("doc-delta-only")); present {
				t.Fatalf("gen6 left stale tombstone for non-base key doc-delta-only")
			}
			if _, ok := gen6.ordinalOf([]byte("doc-delta-only")); ok {
				t.Fatal("gen6 still resolved deleted doc-delta-only")
			}
			assertLayeredDurableParity(t, c, snap6, "gen6-delete-delta-only", layered)

			// Older pinned snapshots must remain completely consistent (they may have
			// been evicted from the 4-generation cache, so pass onDisk=false).
			assertLayeredDurableParity(t, c, snap0, "snap0-unchanged", false)
			assertLayeredDurableParity(t, c, snap2, "snap2-unchanged", false)

			// Compact gen6 and verify parity after compaction.
			if err := c.compactTinBuild(c.tinSidecarPath, gen6); err != nil {
				t.Fatalf("compactTinBuild(gen6): %v", err)
			}
			snap6b, err := c.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snap6b.Close()
			assertLayeredDurableParity(t, c, snap6b, "gen6-compacted", true)
			_ = db
		})
	}
}
