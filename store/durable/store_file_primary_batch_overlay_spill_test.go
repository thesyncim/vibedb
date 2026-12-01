package durable

import (
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// TestPrimaryBatchTopologyFoldsOverlayBeforeMacroSpill saturates one tablet's
// routing space with ascending long keys, then keeps appending two-row batches
// so the split of the tail leaf finds that leaf with a pending row overlay and
// nothing else pending — the state in which batch topology absorbs the overlay
// into the split. When the tablet cannot route the replacement leaves, the
// topology spills its two trailing leaves into a sibling tablet instead, and
// the tail leaf is one of them. Every acknowledged row must survive that
// spill, and the collection must keep flushing.
//
// A collection with a tin index and no exact index keeps the 256-slot leaf
// geometry and still absorbs, so it reaches the spill from that state.
func TestPrimaryBatchTopologyFoldsOverlayBeforeMacroSpill(t *testing.T) {
	if testing.Short() {
		t.Skip("saturating a tablet's routing space is omitted from short tests")
	}
	kind := indexedSplitKinds[1]
	options := indexedSplitOptions(kind)
	options.ResidentBytes = 256 << 20
	collection, file := createIndexedSplitCollection(t, options)
	closed := false
	defer func() {
		if !closed {
			_ = collection.Close()
		}
	}()

	// Fences are the shortest separating prefix, so a long shared prefix makes
	// every fence long and exhausts the byte-packed anchors before the tablet's
	// 4096 local identities.
	prefix := strings.Repeat("k", 200)
	key := func(id int) []byte { return fmt.Appendf(nil, "%s-%09d", prefix, id) }
	doc := func(id int) []byte {
		return fmt.Appendf(nil, `{"body":"%s common","id":%d}`,
			indexedSplitWords[id%len(indexedSplitWords)], id)
	}
	ref := make(map[string]string)
	put := func(first, count int) {
		t.Helper()
		if err := collection.Update(func(batch *WriteBatch) error {
			for id := first; id < first+count; id++ {
				if err := batch.Put(key(id), doc(id)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("Update at row %d: %v", first, err)
		}
		for id := first; id < first+count; id++ {
			ref[string(key(id))] = string(doc(id))
		}
	}
	// assertTail reads the newest rows back one by one: these are the rows the
	// tail leaf and its overlay hold.
	assertTail := func(next int, when string) {
		t.Helper()
		lost := 0
		for id := max(0, next-1024); id < next; id++ {
			got, found, err := collection.AppendRaw(nil, key(id))
			if err != nil || !found || string(got) != ref[string(key(id))] {
				lost++
			}
		}
		if lost != 0 {
			t.Fatalf("%s: %d of the newest acknowledged rows are lost", when, lost)
		}
	}
	// tailRows is the tail leaf's published row count plus its pending overlay
	// rows: the next key routes there because keys ascend.
	tailRows := func(next int) (storeio.BucketID, int) {
		t.Helper()
		router := collection.primaryRouter.Load()
		route, ok := router.Route(key(next))
		if !ok {
			t.Fatalf("row %d has no route", next)
		}
		lease, err := router.AcquireLeaf(collection.cache, route)
		if err != nil {
			t.Fatal(err)
		}
		defer lease.Release()
		stripe, ok := storeio.AdmittedCompactPrimaryStripe(
			lease.Page(), collection.storeID, route.Bucket,
		)
		if !ok {
			t.Fatal("tail leaf is not an admitted compact stripe")
		}
		_, pending := collection.primaryUnifiedOverlay.pendingBucketDeltas(
			route.Bucket,
		)
		return route.Bucket, stripe.Len() + pending
	}

	const (
		limit = 400_000
		// nearFull is close enough to the 256 stable slots that the rows a
		// leaf still accepts all fit its row overlay.
		nearFull = 240
	)
	next := 0
	var flushed storeio.BucketID
	flushedAny := false
	for {
		if next >= limit {
			t.Fatalf("%d rows reached no macro spill (stats %+v)",
				next, collection.Stats())
		}
		// Large batches fill the tablet quickly. Near saturation, two-row
		// batches reach the tail leaf through the row overlay; one physical
		// flush per tail leaf, taken when it is nearly full, leaves the split
		// that follows with a pending overlay and nothing else pending.
		count := 64
		if collection.primaryRouter.Load().Len() >= 3600 {
			count = 2
			bucket, rows := tailRows(next)
			if rows >= nearFull && (!flushedAny || bucket != flushed) {
				if err := flushPhysicalForTest(collection); err != nil {
					t.Fatalf("physical flush at row %d: %v", next, err)
				}
				flushed, flushedAny = bucket, true
			}
		}
		overlay := collection.primaryUnifiedOverlay
		absorbable := overlay.hasPending() && overlay.bucketCount.Load() == 1 &&
			len(collection.primaryPendingParents) == 0
		before := collection.Stats().PrimaryMacroSplits
		put(next, count)
		next += count
		if collection.Stats().PrimaryMacroSplits == before {
			continue
		}
		if !absorbable {
			t.Fatalf("macro spill at row %d was not reached from an absorbing batch", next)
		}
		assertTail(next, "after macro spill")
		if err := flushPhysicalForTest(collection); err != nil {
			t.Fatalf("physical flush after macro spill at row %d: %v", next, err)
		}
		assertTail(next, "after macro spill and physical flush")
		break
	}
	// Keep appending through the sibling tablet the spill created.
	for more := 0; more < 64; more++ {
		put(next, 2)
		next += 2
	}

	// The whole reference set, not only the tail.
	if got := snapshotCollectionContent(t, collection); !mapsEqual(got, ref) {
		t.Fatalf("content holds %d keys, reference has %d", len(got), len(ref))
	}
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	hits, err := collection.TinSearch(
		snapshot, "/body", indexedSplitWords[0], len(ref)+1,
	)
	_ = snapshot.Close()
	if err != nil {
		t.Fatal(err)
	}
	want := (next + len(indexedSplitWords) - 1) / len(indexedSplitWords)
	if len(hits) != want {
		t.Fatalf("tin word %q resolves %d keys, reference has %d",
			indexedSplitWords[0], len(hits), want)
	}

	closed = true
	if err := collection.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	report, err := Verify(file)
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if !report.OK() {
		t.Fatalf("verify findings: %+v", report.Findings)
	}
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	if got := snapshotCollectionContent(t, reopened); !mapsEqual(got, ref) {
		t.Fatalf("reopen: content holds %d keys, reference has %d", len(got), len(ref))
	}
}
