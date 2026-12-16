package durable

import (
	"crypto/sha256"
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
// spill, and the table must keep flushing.
//
// A table with a tin index and no exact index keeps the 256-slot leaf
// geometry and still absorbs, so it reaches the spill from that state.
//
// Saturating a tablet takes several hundred thousand rows, so this end-to-end form runs
// only in the ordinary durable unit shard. Short mode and the race detector
// run TestPrimaryBatchTopologySpillFoldsAbsorbedOverlay, which drives the
// same two steps on a three-leaf tablet.
func TestPrimaryBatchTopologyFoldsOverlayBeforeMacroSpill(t *testing.T) {
	if indexedSplitSampled() {
		t.Skip("saturating a tablet's routing space is omitted from short and race runs")
	}
	kind := indexedSplitKinds[1]
	options := indexedSplitOptions(kind)
	options.ResidentBytes = 256 << 20
	collection, file := createIndexedSplitTable(t, options)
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
	// A repeated prefix and a small vocabulary now compress into full
	// 256-row stripes. Give each row independent payload bytes so the
	// byte limit forces splits before the routing space is exhausted.
	doc := func(id int) []byte {
		digest := sha256.Sum256(key(id))
		return fmt.Appendf(nil, `{"body":"%s common","digest":"%x","id":%d}`,
			indexedSplitWords[id%len(indexedSplitWords)], digest[:], id)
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
			if want := ref[string(key(id))]; err != nil || !found || string(got) != want {
				if lost == 0 {
					t.Logf("%s row %d: found=%t err=%v got %q want %q", when, id, found, err, got, want)
				}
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
		limit = 600_000
		// nearFull is close enough to the 256 stable slots that the rows a
		// leaf still accepts all fit its row overlay.
		nearFull = 240
	)
	next := 0
	var flushed storeio.BucketID
	flushedAny := false
	for {
		if next >= limit {
			t.Fatalf("%d rows reached no macro spill (%d routed leaves)",
				next, collection.primaryRouter.Load().Len())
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
	if got := snapshotTableContent(t, collection); !mapsEqual(got, ref) {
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
	if got := snapshotTableContent(t, reopened); !mapsEqual(got, ref) {
		t.Fatalf("reopen: content holds %d keys, reference has %d", len(got), len(ref))
	}
}

// TestPrimaryBatchTopologySpillFoldsAbsorbedOverlay drives, on a three-leaf
// tablet, the two steps batch topology takes when an absorbing split meets a
// tablet it cannot route: the spill requested while the batch means to absorb
// the tail leaf's pending overlay, then the spill the re-planned attempt
// requests with nothing left to absorb. The first must fold the overlay and
// publish no spill; the second moves the tail leaf into a sibling tablet.
// Every acknowledged row must be readable after each step.
//
// TestPrimaryBatchTopologyFoldsOverlayBeforeMacroSpill reaches the same state
// through Update alone by saturating a tablet; this form is cheap enough for
// short and race runs.
func TestPrimaryBatchTopologySpillFoldsAbsorbedOverlay(t *testing.T) {
	kind := indexedSplitKinds[1]
	options := indexedSplitOptions(kind)
	collection, file := createIndexedSplitTable(t, options)
	closed := false
	defer func() {
		if !closed {
			_ = collection.Close()
		}
	}()

	const (
		seeded  = 704
		overlay = 8
		total   = 800
	)
	ids := indexedSplitIDs("ascending", total, total, 0)
	ref := make(map[string]string, total)
	put := func(first, count int) {
		t.Helper()
		if err := putIndexedSplitBatch(collection, ids[first:first+count], ref); err != nil {
			t.Fatalf("Update at row %d: %v", first, err)
		}
	}
	assertRows := func(when string) {
		t.Helper()
		for key, want := range ref {
			got, found, err := collection.AppendRaw(nil, []byte(key))
			if err != nil || !found || string(got) != want {
				t.Fatalf("%s: acknowledged row %s is lost (found=%v, err=%v)",
					when, key, found, err)
			}
		}
	}

	// Batches above the insert-overlay bound build several 256-slot leaves; the
	// physical flush leaves nothing pending.
	for first := 0; first < seeded; first += 64 {
		put(first, 64)
	}
	if err := flushPhysicalForTest(collection); err != nil {
		t.Fatal(err)
	}
	if leaves := collection.primaryRouter.Load().Len(); leaves < 3 {
		t.Fatalf("seed built %d leaves, want at least three", leaves)
	}
	// Two-row batches reach the tail leaf through the row overlay.
	for first := seeded; first < seeded+overlay; first += 2 {
		put(first, 2)
	}
	pending := collection.primaryUnifiedOverlay
	if !pending.hasPending() || pending.bucketCount.Load() != 1 ||
		len(collection.primaryPendingParents) != 0 {
		t.Fatalf("tail leaf is not in the absorbing state: overlay buckets %d, pending parents %d",
			pending.bucketCount.Load(), len(collection.primaryPendingParents))
	}

	tail := indexedSplitKey(ids[seeded+overlay-1])
	spill := func(absorb bool) error {
		collection.writer.Lock()
		defer collection.writer.Unlock()
		state := collection.state.Load()
		route, err := collection.currentPrimaryResidentRoute(state, tail)
		if err != nil {
			return err
		}
		if absorb && !collection.canAbsorbOverlayIntoBatchTopology(route.Bucket) {
			return fmt.Errorf("batch topology would not absorb the tail leaf's overlay")
		}
		var path filePrimaryMutationPath
		if err := collection.acquirePrimaryRoutingPath(
			&path, state, tail, route,
		); err != nil {
			return err
		}
		defer path.Release()
		leaves, err := collection.enumeratePathTabletLeaves(&path)
		if err != nil {
			return err
		}
		if at := structuralIndexOfBucket(leaves, route.Bucket); at < len(leaves)-2 {
			return fmt.Errorf("tail leaf is rank %d of %d, not one of the two spilled", at, len(leaves))
		}
		return collection.spillPrimaryBatchTopologyTablet(state, &path, leaves, absorb)
	}

	before := collection.Stats().PrimaryMacroSplits
	if err := spill(true); err != nil {
		t.Fatalf("spill while absorbing: %v", err)
	}
	if got := collection.Stats().PrimaryMacroSplits; got != before {
		t.Fatalf("spill while absorbing published %d macro spills, want the overlay folded first",
			got-before)
	}
	if pending.hasPending() {
		t.Fatal("spill while absorbing left the row overlay pending")
	}
	assertRows("after the fold")

	if err := spill(false); err != nil {
		t.Fatalf("spill after the fold: %v", err)
	}
	if got := collection.Stats().PrimaryMacroSplits; got != before+1 {
		t.Fatalf("spill after the fold published %d macro spills, want 1", got-before)
	}
	assertRows("after the macro spill")

	// The sibling tablet keeps accepting the batch path.
	for first := seeded + overlay; first < total; first += 2 {
		put(first, 2)
	}
	closed = true
	assertIndexedSplitDurable(t, collection, file, options, kind, ref)
}
