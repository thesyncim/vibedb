package durable

import (
	"errors"
	"slices"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// Bounded structural transactions split full leaves, reclaim empty leaves, and
// spill a saturated tablet into a small sibling. Common leaf edits use localized
// anchor COW; the bounded whole-tablet routing fallback repacks only metadata.
// Macro spill re-encodes two leaves and publishes both tablet handles through
// one catalog/state-root generation. Exact-index posting repairs share that
// atomic publication.
const (
	// primaryStructuralRetryLimit bounds split re-attempts after a full leaf.
	// A lexical-median split of a full leaf leaves both halves with ample
	// slack, so one split makes room; the small bound only guards a pathological
	// placement cycle rather than looping forever.
	primaryStructuralRetryLimit = 16

	// primaryLeafMergeBudgetPerFold bounds opportunistic inline sibling leaf
	// merges performed at the end of one fold/checkpoint so delete bursts
	// reclaim sparse leaves incrementally on the write path without stalling.
	primaryLeafMergeBudgetPerFold = 8

	// primaryLeafEmptyReclaimBudgetPerFold bounds opportunistic inline empty
	// leaf removals performed at the end of one fold/checkpoint.
	primaryLeafEmptyReclaimBudgetPerFold = 64

	// primaryLeafMergeMaxExtent limits merge candidates to leaves at or below
	// 8 KiB so large active leaves are never considered underfilled.
	primaryLeafMergeMaxExtent = 8 << 10
)

var errPrimaryLeafMergeAborted = errors.New("vibedb: primary leaf merge skipped")

// ErrPrimaryMacroSplitRequired reports that sibling publication cannot proceed
// because the tablet identity namespace or selected catalog node is exhausted.
// It is counted in Stats.PrimaryMacroSplitRequired.
var ErrPrimaryMacroSplitRequired = errors.New(
	"vibedb: primary macro-tablet split required",
)

type primaryStructuralKind uint8

const (
	structuralSplit primaryStructuralKind = iota
	structuralEmptyReclaim
	structuralMacroSplit
	structuralMerge
	structuralIngest
)

// structuralLeaf is one enumerated current leaf of a tablet: its stable
// identity plus the physical handle, anchor page, and lexical fence needed to
// re-encode the tablet. fence is an owned copy because the source anchor page is
// retired in the same transaction.
type structuralLeaf struct {
	bucket  storeio.BucketID
	localID uint16
	pageID  uint8
	fence   []byte
	ref     storeio.PageRef
	zone    storeio.BucketZone
}

// structuralRepairPostingsHook repairs the exact-index postings for rows a
// structural transaction removes from the tablet. A split reassigns slots within
// re-encoded leaves; every such leaf's new posting contribution is captured in
// encodeStructuralLeaf as it is fitted. What that capture cannot see is an
// emptied bucket that vanishes entirely, so this hook records it.
// prepareStructuralExactLocked then drops the removed and re-encoded buckets'
// tiles and merges the captured contributions,
// and stagePrimaryExactPagesLocked writes the result inside the same bounded
// transaction that rebuilds the tablet, so the postings and the graph publish in
// one atomic generation.
func (c *Table) structuralRepairPostingsHook(removed []storeio.BucketID) {
	if !c.primaryExactActive() {
		return
	}
	for _, bucket := range removed {
		c.recordStructuralRemovedBucketLocked(bucket)
	}
}

func updateMaxU64(dst *atomic.Uint64, value uint64) {
	for {
		current := dst.Load()
		if value <= current || dst.CompareAndSwap(current, value) {
			return
		}
	}
}

func (c *Table) recordStructuralLatency(
	kind primaryStructuralKind, start time.Time,
) {
	ns := uint64(time.Since(start).Nanoseconds())
	switch kind {
	case structuralSplit:
		c.primaryLeafSplits.Add(1)
		updateMaxU64(&c.primarySplitMaxNS, ns)
	case structuralEmptyReclaim:
		c.primaryEmptyReclaims.Add(1)
		updateMaxU64(&c.primaryEmptyReclaimMaxNS, ns)
	case structuralMacroSplit:
		c.primaryMacroSplits.Add(1)
	case structuralMerge:
		c.primaryLeafMerges.Add(1)
	}
}

// flushPendingForStructural materializes any buffered pending parents so the
// sealed graph a structural transaction rebuilds reflects every acknowledged
// mutation for the tablet. This is the "flush the tablet's pending parents"
// hook the split path requires; flushing all pending parents is a safe superset.
func (c *Table) flushPendingForStructural() error {
	if c.deviceSilentStructuralLane() {
		prev := c.primaryStructuralActive
		c.primaryStructuralActive = true
		defer func() { c.primaryStructuralActive = prev }()
		// The structural transaction needs every acknowledged edit as a real
		// page, but not a durable root: materialize device-silently and let the
		// recorded primaryCheckpointBase carry the retirement baseline (see
		// deviceSilentStructuralLane).
		return c.materializePrimaryParentsLocked(primaryMaterializationStructural)
	}
	if c.deferredCanonicalLane() {
		prev := c.primaryStructuralActive
		c.primaryStructuralActive = true
		defer func() { c.primaryStructuralActive = prev }()
		// Full checkpoint (materialize + device flush), for two reasons. First, the
		// structural transaction rebuilds the tablet from the published graph and
		// then rebuilds the resident router from it, so every acknowledged canonical
		// edit must already be a real page or it is lost. Second, and load-bearing
		// for the retirement accounting: this advances durableState to a clean,
		// fully-durable baseline *before* the structural transaction retires any of
		// that baseline's pages. If the structural transaction then aborts, or a
		// structural attempt commits nothing, durableState still names live
		// pages -- never ones a half-done structural attempt already retired. The
		// commit itself finishes the job by flushing again afterward so durableState
		// advances past the structural generation too (see commitPrimaryStructural).
		//
		// Both deferred-canonical lanes need this: buffered-visible and the
		// journal-backed synchronous lane run the committer in manual-checkpoint
		// mode, so both leave durableState behind a plain inline publish. The sync
		// lane's per-mutation durability comes from its journal, but the durable
		// *root* it recovers from still lags until a checkpoint folds it forward.
		return c.checkpointBufferedLocked()
	}
	return nil
}

// enumerateTabletLeaves walks a tablet's anchor pages in lexical order and
// copies each current leaf's identity, handle, and fence. The first leaf's
// fence is the empty tablet floor.
func (c *Table) enumeratePathTabletLeaves(
	path *filePrimaryMutationPath,
) ([]structuralLeaf, error) {
	if path != nil && path.directLeaf {
		return []structuralLeaf{{
			bucket:  path.leafRoute.Bucket,
			localID: 0,
			ref:     path.leafRoute.Ref,
		}}, nil
	}
	return c.enumerateTabletLeaves(&path.tablet)
}

func (c *Table) enumerateTabletLeaves(
	tablet *storeio.GlobalTabletCatalogTabletRootView,
) ([]structuralLeaf, error) {
	return c.enumerateTabletLeavesInto(tablet, nil)
}

func (c *Table) enumerateTabletLeavesInto(tablet *storeio.GlobalTabletCatalogTabletRootView, scratch *primaryBatchSplitScratch) ([]structuralLeaf, error) {
	anchorCount := tablet.AnchorCount()
	// One allocation owns the leaf descriptors and one normally owns every
	// flattened fence. Anchor images are prefix-compressed, so adversarial long
	// shared prefixes can outgrow this initial arena; append then grows it
	// geometrically rather than allocating one object per leaf. Each fence slice
	// remains owned even if a later growth moves the current arena, which is
	// load-bearing because this structural transaction retires the source pages.
	var leaves []structuralLeaf
	var fenceArena []byte
	if scratch != nil {
		leaves = scratch.leaves[:0]
		fenceArena = scratch.arena[:0]
	} else {
		leaves = make([]structuralLeaf, 0, anchorCount*storeio.SegmentedTabletRouterRowsPerPage)
		fenceArena = make([]byte, 0, anchorCount*storeio.SegmentedTabletRouterAnchorPageBytes)
	}
	for anchorRank := 0; anchorRank < anchorCount; anchorRank++ {
		route, ok := tablet.AnchorAt(anchorRank)
		if !ok {
			return nil, storeio.ErrGlobalTabletCatalogCorrupt
		}
		lease, err := c.cache.Acquire(route.Ref)
		if err != nil {
			return nil, err
		}
		anchor := storeio.AdmittedGlobalTabletCatalogAnchor(
			lease.Page(), tablet, route.PageID,
		)
		count := anchor.Count()
		for rank := 0; rank < count; rank++ {
			r, rok := anchor.RouteAt(rank, 0)
			fenceAt := len(fenceArena)
			var fok bool
			fenceArena, fok = anchor.AppendFenceAt(fenceArena, rank)
			_, localID, lok := storeio.SplitTabletLocalIdentityBucket(
				uint32(r.Bucket),
			)
			if !rok || !fok || !lok {
				lease.Release()
				return nil, storeio.ErrSegmentedTabletRouterCorrupt
			}
			leaves = append(leaves, structuralLeaf{
				bucket: r.Bucket, localID: uint16(localID), pageID: r.PageID,
				fence: fenceArena[fenceAt:], ref: r.Ref, zone: r.Zone,
			})
		}
		lease.Release()
	}
	if len(leaves) == 0 || len(leaves[0].fence) != 0 {
		return nil, storeio.ErrSegmentedTabletRouterCorrupt
	}
	return leaves, nil
}

// structuralFreeLocalID returns the smallest local ID not currently bound in
// the tablet, or false when all 4096 are live (a macro-tablet split trigger).
func structuralFreeLocalID(leaves []structuralLeaf) (uint16, bool) {
	var used [storeio.TabletLocalIdentityLocalCount / 64]uint64
	for i := range leaves {
		id := leaves[i].localID
		used[id>>6] |= uint64(1) << (id & 63)
	}
	for id := 0; id < storeio.TabletLocalIdentityLocalCount; id++ {
		if used[id>>6]&(uint64(1)<<uint(id&63)) == 0 {
			return uint16(id), true
		}
	}
	return 0, false
}

// appendStructuralFreeLocalIDs appends count distinct unused local IDs in the
// tablet to dst, or reports false when fewer than count remain.
func appendStructuralFreeLocalIDs(dst []uint16, leaves []structuralLeaf, count int) ([]uint16, bool) {
	if count <= 0 {
		return dst, true
	}
	var used [storeio.TabletLocalIdentityLocalCount / 64]uint64
	for i := range leaves {
		id := leaves[i].localID
		used[id>>6] |= uint64(1) << (id & 63)
	}
	start := len(dst)
	dst = slices.Grow(dst, count)
	for id := 0; id < storeio.TabletLocalIdentityLocalCount && len(dst)-start < count; id++ {
		if used[id>>6]&(uint64(1)<<uint(id&63)) == 0 {
			dst = append(dst, uint16(id))
		}
	}
	if len(dst)-start < count {
		return dst[:start], false
	}
	return dst, true
}

// structuralFreeLocalIDs returns count distinct unused local IDs in the tablet,
// or false when fewer than count remain.
func structuralFreeLocalIDs(leaves []structuralLeaf, count int) ([]uint16, bool) {
	if count <= 0 {
		return nil, true
	}
	return appendStructuralFreeLocalIDs(make([]uint16, 0, count), leaves, count)
}

// splitLeafNeedsMoreParts reports whether splitting rows into parts equal
// slices produces any slice at or below CommonPrimaryLeafWideSlots that
// overflows the wide-class hash-slot placement (e.g. splitting a ~490-row
// compact stripe into two ~245-row halves that saturate stash slots).
func (c *Table) splitLeafNeedsMoreParts(
	rows []storeio.CommonPrimaryLeafRecord, parts int,
) bool {
	for p := range parts {
		start := len(rows) * p / parts
		end := len(rows) * (p + 1) / parts
		chunk := rows[start:end]
		if len(chunk) <= storeio.CommonPrimaryLeafWideSlots {
			if err := storeio.PlaceCommonPrimaryLeafRecords(
				storeio.CommonPrimaryLeafWide, c.storeID, chunk,
			); errors.Is(err, storeio.ErrCommonPrimaryLeafFull) ||
				errors.Is(err, storeio.ErrCommonPrimaryLeafNeedsWide) {
				return true
			}
		}
	}
	return false
}

// structuralIndexOfBucket returns the enumeration index of bucket, or -1.
func structuralIndexOfBucket(
	leaves []structuralLeaf, bucket storeio.BucketID,
) int {
	for i := range leaves {
		if leaves[i].bucket == bucket {
			return i
		}
	}
	return -1
}

// appendLeafRecords appends a leaf's rows in lexical order to dst as
// build-and-mutate records. Keys and inline bytes borrow the leaf page, so the
// caller must keep the page leased through the re-encode.
func appendLeafRecords(
	dst []storeio.CommonPrimaryLeafRecord, leaf *storeio.CommonPrimaryLeafView,
) []storeio.CommonPrimaryLeafRecord {
	it := leaf.AllRows()
	for {
		row, ok := it.Next()
		if !ok {
			break
		}
		dst = append(dst, storeio.CommonPrimaryLeafRecord{
			Key: row.Key, Value: row.Value,
		})
	}
	return dst
}

// fitStructuralLeaf places and encodes rows into the sole VCS1 grammar and
// returns the planner-selected extent. Splits may assign fresh
// stable slots because their exact-index contribution is rebuilt in the same
// structural publication.
func (c *Table) fitStructuralLeaf(
	tx *storeio.WriteTransaction,
	generation uint64,
	bucket storeio.BucketID,
	rows []storeio.CommonPrimaryLeafRecord,
) (int, error) {
	if c.isColumnar() {
		return c.fitColumnarStructuralLeaf(generation, bucket, rows)
	}
	if len(rows) <= storeio.CommonPrimaryLeafWideSlots {
		placeCompactSlots(rows)
	}
	image, err := storeio.EncodeBestCompactPrimaryStripe(
		c.primaryLeafScratch,
		storeio.CommonPrimaryLeafHeader{
			StoreID: c.storeID, Generation: generation, Bucket: bucket,
		},
		c.storeID, rows, c.primaryUnifiedBuilder,
	)
	if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
		return 0, errors.Join(
			ErrPrimaryLeafSplitRequired, storeio.ErrCommonPrimaryLeafFull,
		)
	}
	if err != nil {
		return 0, err
	}
	return len(image), nil
}

// encodeStructuralLeaf fits rows for bucket, allocates one leaf page of the
// chosen extent, copies the encoded image, and stages it.
func (c *Table) encodeStructuralLeaf(
	tx *storeio.WriteTransaction,
	generation uint64,
	bucket storeio.BucketID,
	rows []storeio.CommonPrimaryLeafRecord,
) (storeio.PageRef, error) {
	return c.encodeStructuralLeafExact(tx, generation, bucket, rows, true)
}

func (c *Table) encodeStructuralLeafExact(tx *storeio.WriteTransaction, generation uint64, bucket storeio.BucketID, rows []storeio.CommonPrimaryLeafRecord, capture bool) (storeio.PageRef, error) {
	extent, err := c.fitStructuralLeaf(tx, generation, bucket, rows)
	if err != nil {
		return storeio.PageRef{}, err
	}
	return c.stageFittedStructuralLeaf(tx, bucket, extent, capture)
}

// stageStructuralLeaf stages image as the new page of bucket.
func (c *Table) stageStructuralLeaf(tx *storeio.WriteTransaction, bucket storeio.BucketID, image []byte) (storeio.PageRef, error) {
	logicalID, ok := storeio.CommonPrimaryLeafLogicalID(bucket)
	if !ok {
		return storeio.PageRef{}, storeio.ErrCommonPrimaryLeafCorrupt
	}
	page, err := tx.Allocate(storeio.PagePrimaryLeaf, uint32(len(image)), logicalID)
	if err != nil {
		return storeio.PageRef{}, err
	}
	copy(page.Bytes(), image)
	if err := page.Stage(); err != nil {
		return storeio.PageRef{}, err
	}
	return page.Ref(), nil
}

func (c *Table) stageFittedStructuralLeaf(tx *storeio.WriteTransaction, bucket storeio.BucketID, extent int, capture bool) (storeio.PageRef, error) {
	if capture {
		// Capture this re-encoded leaf's exact-index contribution from the fitted
		// image before the scratch is reused, so the structural transaction can
		// rebuild the affected postings atomically with the tablet.
		if err := c.accumulateStructuralLeafLocked(
			bucket, c.primaryLeafScratch[:extent],
			storeio.CommonPrimaryLeafBounds{
				FileEnd:           tx.FileEnd(),
				NextLogicalID:     tx.NextLogicalID(),
				AllocationQuantum: uint32(c.options.PageSize),
			},
		); err != nil {
			return storeio.PageRef{}, err
		}
	}
	return c.stageStructuralLeaf(tx, bucket, c.primaryLeafScratch[:extent])
}

// structuralLeafStager stages the new leaf page(s) of a structural transaction
// inside tx and returns the tablet's final leaf set in lexical order (leaf 0
// with the empty floor) plus every leaf page superseded or removed.
type structuralLeafStager func(tx *storeio.WriteTransaction) (
	finalLeaves []storeio.SegmentedTabletRouterLeaf,
	retiredLeaves []storeio.PageRef,
	localized *primaryLocalizedLeafSplit,
	err error,
)

type primaryLocalizedLeafSplit struct {
	remove       bool
	macro        *primaryMacroTabletSplit
	plan         storeio.GlobalTabletCatalogLeafSplitPlan
	partition    *primaryLocalizedLeafPartition
	resident     storeio.ResidentPrimaryRoute
	route        storeio.SegmentedTabletRouterRoute
	leftRef      storeio.PageRef
	rightRef     storeio.PageRef
	rightBucket  storeio.BucketID
	rightLocalID uint16
	rightFence   []byte
}

type primaryLocalizedLeafPartition struct {
	plan   storeio.GlobalTabletCatalogLeafPartitionPlan
	leaves []storeio.SegmentedTabletRouterLeaf
}

type primaryMacroTabletSplit struct {
	tabletID uint32
	floor    []byte
	leaves   []storeio.SegmentedTabletRouterLeaf
}

type primaryCatalogStructuralResult struct {
	root              storeio.PageRef
	allocatedLeaves   uint32
	allocatedBranches uint32
}

// deviceSilentStructuralLane reports whether a structural transaction (leaf
// split, partition, removal or tablet spill) may publish without a device
// flush and without certifying its checkpoint group. It holds for a
// buffered-visible table with no recovery journal: a WAL-backed checkpoint
// group member, whose redo is the external replicated log and whose recovery
// root is the one named by checkpoint.roots, or a plain buffered table, whose
// unflushed suffix is not durable by contract. Neither has a local redo
// stream that must stay aligned with physical generations, so a structural
// generation is an ordinary in-memory copy-on-write publication: its new
// pages land in extents no selectable durable root references, and the
// extents it retires stay fenced from reuse by effectiveRecoveryFloor until
// the next durable root. A journal-backed lane still flushes, because its
// redo is recycled against physical roots.
func (c *Table) deviceSilentStructuralLane() bool {
	return c.buffered() && !c.journalEnabled() && !c.options.RecoveryJournal
}
