package durable

import (
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// TestPrimaryOverlayFoldHidesRecordsAnEarlierFoldConsumed pins the lower
// fold boundary. With a snapshot held open the overlay arena cannot be
// recycled, so records an earlier fold consumed stay in it. A later fold that
// keeps the visible generation must not make them readable again: here the
// row was rewritten and then deleted after its record was consumed, and a
// snapshot opened and closed afterwards must leave the live read finding no
// row.
func TestPrimaryOverlayFoldHidesRecordsAnEarlierFoldConsumed(t *testing.T) {
	for _, sizes := range [][2]int{{40, 220}, {40, 40}, {220, 40}, {220, 220}} {
		t.Run(fmt.Sprintf("first-%d-second-%d", sizes[0], sizes[1]), func(t *testing.T) {
			_, members, _, group := newCheckpointGroupTestStore(t, 1024)
			member := members[1:]
			collection := member[0].Table
			document := func(n, padding int) string {
				return fmt.Sprintf(`{"n":%d,"p":"%s"}`, n, strings.Repeat("x", padding))
			}
			overlayAbsorbTestUpdate(t, group, 1, member, []string{"k"}, []string{document(1, sizes[0])})
			held, err := SnapshotTables(member)
			if err != nil {
				t.Fatal(err)
			}
			defer held.Close()
			overlayAbsorbTestUpdate(t, group, 2, member, []string{"k"}, []string{document(2, sizes[1])})
			overlayAbsorbTestUpdate(t, group, 3, member, []string{"k"}, []string{""})
			if got, found := collectionDoc(t, collection, "k"); found {
				t.Fatalf("after the delete: k = %.24q", got)
			}
			var transient DatabaseSnapshot
			if err := SnapshotTablesInto(&transient, member); err != nil {
				t.Fatal(err)
			}
			if err := transient.Close(); err != nil {
				t.Fatal(err)
			}
			if got, found := collectionDoc(t, collection, "k"); found {
				t.Fatalf("after a snapshot opened and closed: deleted k = %.24q", got)
			}
			if contains, err := collection.ContainsKey([]byte("k")); err != nil || contains {
				t.Fatalf("after a snapshot opened and closed: ContainsKey(k) = %t, %v", contains, err)
			}
			// The writer resolves the current row through the same lookup: a
			// reinsert must see the row absent and the new value must win.
			overlayAbsorbTestUpdate(t, group, 4, member, []string{"k"}, []string{document(4, sizes[0])})
			if got, found := collectionDoc(t, collection, "k"); !found || got != document(4, sizes[0]) {
				t.Fatalf("after reinsert: k = %.24q, %t", got, found)
			}
		})
	}
}

func TestPrimaryOverlayLookupHidesRecordsAcrossMultipleFolds(t *testing.T) {
	overlay := newTestPrimaryUnifiedOverlay(1<<20, primaryUnifiedOverlayBuckets)
	publish := func(bucket storeio.BucketID, hash, gen uint64, key, value string) {
		t.Helper()
		prepared, err := overlay.prepare(
			bucket, hash, gen, []byte(key), []byte(value),
			len(value), 1, primaryUnifiedOverlayPut, 0,
		)
		if err != nil {
			t.Fatalf("prepare gen=%d: %v", gen, err)
		}
		overlay.publish(prepared)
	}

	// Fold 1 consumes gen=2.
	publish(1, 11, 2, "k", "v1")
	overlay.markFolded(2, false)

	// Imagine a COW delete of "k" at gen=3 while a reader is at gen=3,
	// followed by two more non-recycling folds at gen=4 and gen=5.
	publish(1, 22, 4, "other4", "a")
	overlay.markFolded(4, false)
	publish(1, 33, 5, "other5", "b")
	overlay.markFolded(5, false)

	// Reader at gen=3 must not see the gen=2 record that Fold 1 already consumed.
	if got, disp, _ := overlay.lookup(1, 11, []byte("k"), 3); disp != primaryUnifiedOverlayMissing {
		t.Fatalf("gen=3 resurrected folded gen=2 record: disp=%d val=%q", disp, got)
	}
	// Reader at gen=2 still sees the gen=2 record that Fold 1 consumed.
	if got, disp, _ := overlay.lookup(1, 11, []byte("k"), 2); disp != primaryUnifiedOverlayValue || string(got) != "v1" {
		t.Fatalf("gen=2 lookup = (%q, %d), want (v1, value)", got, disp)
	}
	// Reader at gen=4 sees gen=4 record, not gen=2.
	if got, disp, _ := overlay.lookup(1, 22, []byte("other4"), 4); disp != primaryUnifiedOverlayValue || string(got) != "a" {
		t.Fatalf("gen=4 lookup = (%q, %d), want (a, value)", got, disp)
	}
	if got, disp, _ := overlay.lookup(1, 11, []byte("k"), 4); disp != primaryUnifiedOverlayMissing {
		t.Fatalf("gen=4 resurrected folded gen=2 record: disp=%d val=%q", disp, got)
	}

	// Stress >64 non-recycling folds to exercise overflow fold boundary history.
	for i := uint64(0); i < 80; i++ {
		gen := 10 + i*2
		publish(1, 100+i, gen, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
		overlay.markFolded(gen, false)
	}
	// At gen=11 (between fold 10 and fold 12), gen=10 must stay hidden.
	if got, disp, _ := overlay.lookup(1, 100, []byte("k0"), 11); disp != primaryUnifiedOverlayMissing {
		t.Fatalf("gen=11 resurrected folded gen=10 record: disp=%d val=%q", disp, got)
	}
	// At gen=10, gen=10 is still visible for a reader at that fold cut.
	if got, disp, _ := overlay.lookup(1, 100, []byte("k0"), 10); disp != primaryUnifiedOverlayValue || string(got) != "v0" {
		t.Fatalf("gen=10 lookup = (%q, %d), want (v0, value)", got, disp)
	}
	// At gen=169 (between fold 168 and next), gen=168 must stay hidden.
	if got, disp, _ := overlay.lookup(1, 179, []byte("k79"), 169); disp != primaryUnifiedOverlayMissing {
		t.Fatalf("gen=169 resurrected folded gen=168 record: disp=%d val=%q", disp, got)
	}
	// At gen=168, gen=168 is visible.
	if got, disp, _ := overlay.lookup(1, 179, []byte("k79"), 168); disp != primaryUnifiedOverlayValue || string(got) != "v79" {
		t.Fatalf("gen=168 lookup = (%q, %d), want (v79, value)", got, disp)
	}
}

func TestPrimaryOverlayLookupPendingHidesFoldedRecords(t *testing.T) {
	overlay := newTestPrimaryUnifiedOverlay(1<<20, primaryUnifiedOverlayBuckets)
	publish := func(bucket storeio.BucketID, hash, gen uint64, key, value string, slot uint8) {
		t.Helper()
		prepared, err := overlay.prepare(
			bucket, hash, gen, []byte(key), []byte(value),
			len(value), 1, primaryUnifiedOverlayPut, slot,
		)
		if err != nil {
			t.Fatalf("prepare gen=%d: %v", gen, err)
		}
		overlay.publish(prepared)
	}

	publish(1, 245, 130, "a", "va", 245)
	if got, disp, slot, _ := overlay.lookupPending(1, 245, []byte("a")); disp != primaryUnifiedOverlayValue || string(got) != "va" || slot != 245 {
		t.Fatalf("before fold: lookupPending = (%q, %d, %d), want (va, value, 245)", got, disp, slot)
	}

	// Non-recycling global fold at gen=130 clears the bucket directory while
	// retaining gen=130 in o.heads for historical readers at gen=130.
	overlay.markFolded(130, false)
	if got, disp, slot, _ := overlay.lookupPending(1, 245, []byte("a")); disp != primaryUnifiedOverlayMissing {
		t.Fatalf("after markFolded(130, false): lookupPending resurrected folded record (%q, %d, %d)", got, disp, slot)
	}
	if got, disp, slot := overlay.lookup(1, 245, []byte("a"), 130); disp != primaryUnifiedOverlayValue || string(got) != "va" || slot != 245 {
		t.Fatalf("historical reader at gen=130: lookup = (%q, %d, %d), want (va, value, 245)", got, disp, slot)
	}
	// A subsequent wide-leaf allocation sees an empty bucket directory and may
	// legitimately reuse slot 245 for another key; writers see only pending records.
	if newSlot, ok := overlay.chooseLargeUnindexedSlotWithAdditional(1, 245, [4]uint64{}); !ok || newSlot != 245 {
		t.Fatalf("chooseLargeUnindexedSlotWithAdditional after fold = (%d, %v), want (245, true)", newSlot, ok)
	}

	// Per-bucket fold hides folded records for bucket 1 while preserving pending
	// records in bucket 2.
	publish(1, 10, 131, "b1", "v1", 10)
	publish(2, 11, 131, "b2", "v2", 11)
	overlay.markBucketFolded(1, 131)
	if _, disp, _, _ := overlay.lookupPending(1, 10, []byte("b1")); disp != primaryUnifiedOverlayMissing {
		t.Fatalf("after markBucketFolded(1, 131): bucket 1 still visible disp=%d", disp)
	}
	if got, disp, slot, _ := overlay.lookupPending(2, 11, []byte("b2")); disp != primaryUnifiedOverlayValue || string(got) != "v2" || slot != 11 {
		t.Fatalf("after markBucketFolded(1, 131): bucket 2 lookupPending = (%q, %d, %d), want (v2, value, 11)", got, disp, slot)
	}
	if allocs := alloctest.PerRun(50, func() {
		_, _, _, _ = overlay.lookupPending(2, 11, []byte("b2"))
	}); allocs != 0 {
		t.Fatalf("lookupPending allocs/run = %.2f, want 0", allocs)
	}
}
