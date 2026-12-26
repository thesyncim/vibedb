package durable

import (
	"bytes"
	"errors"
	"fmt"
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
	if scratch != nil && anchorCount == 1 {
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

// stageNewPrimaryTablet encodes one freshly allocated sibling tablet. Its leaf
// handles are already staged in tx; this routine creates only the compact
// bounded routing set (anchors, dense locator, and tablet root).
func (c *Table) stageNewPrimaryTablet(
	tx *storeio.WriteTransaction,
	generation uint64,
	tabletID uint32,
	leaves []storeio.SegmentedTabletRouterLeaf,
) (storeio.PageRef, uint64, error) {
	if tx == nil || len(leaves) == 0 || len(leaves[0].Fence) != 0 {
		return storeio.PageRef{}, 0, storeio.ErrInvalidWrite
	}
	layout, layoutErr := storeio.PlanTabletLayout(leaves)
	pageCount := layout.PageCount()
	if layoutErr != nil {
		return storeio.PageRef{}, 0, layoutErr
	}
	if pageCount == 0 || pageCount > storeio.SegmentedTabletRouterMaxPages {
		return storeio.PageRef{}, 0, ErrPrimaryMacroSplitRequired
	}
	var smallPages [4]storeio.TransactionPage
	anchorPages := smallPages[:]
	if pageCount > len(anchorPages) {
		anchorPages = make([]storeio.TransactionPage, pageCount)
	}
	var smallRefs [4]storeio.PageRef
	anchorRefs := smallRefs[:]
	if pageCount > len(anchorRefs) {
		anchorRefs = make([]storeio.PageRef, pageCount)
	} else {
		anchorRefs = anchorRefs[:pageCount]
	}
	for pageID := range pageCount {
		logicalID, ok := storeio.GlobalTabletCatalogAnchorLogicalID(
			tabletID, uint8(pageID),
		)
		if !ok {
			return storeio.PageRef{}, 0, ErrPrimaryMacroSplitRequired
		}
		page, err := tx.Allocate(
			storeio.PagePrimaryAnchor,
			storeio.SegmentedTabletRouterAnchorPageBytes,
			logicalID,
		)
		if err != nil {
			return storeio.PageRef{}, 0, err
		}
		anchorPages[pageID], anchorRefs[pageID] = page, page.Ref()
	}
	locatorLogical, ok := storeio.GlobalTabletCatalogLocatorLogicalID(tabletID)
	if !ok {
		return storeio.PageRef{}, 0, ErrPrimaryMacroSplitRequired
	}
	locatorPage, err := tx.Allocate(
		storeio.PagePrimaryLocator, storeio.GlobalTabletCatalogLocatorBytes,
		locatorLogical,
	)
	if err != nil {
		return storeio.PageRef{}, 0, err
	}
	tabletLogical, ok := storeio.GlobalTabletCatalogTabletRootLogicalID(tabletID)
	if !ok {
		return storeio.PageRef{}, 0, ErrPrimaryMacroSplitRequired
	}
	tabletPage, err := tx.Allocate(
		storeio.PageTabletRoute, storeio.GlobalTabletCatalogTabletBytes,
		tabletLogical,
	)
	if err != nil {
		return storeio.PageRef{}, 0, err
	}

	const locatorEnd = storeio.SegmentedTabletRouterRootBytes + storeio.SegmentedTabletRouterLocatorBytes
	anchorBytes := pageCount * storeio.SegmentedTabletRouterAnchorPageBytes
	rawBuf := make([]byte, locatorEnd+anchorBytes)
	rawRoot := rawBuf[:storeio.SegmentedTabletRouterRootBytes:storeio.SegmentedTabletRouterRootBytes]
	rawLocator := rawBuf[storeio.SegmentedTabletRouterRootBytes:locatorEnd:locatorEnd]
	rawAnchors := rawBuf[locatorEnd : locatorEnd+anchorBytes : locatorEnd+anchorBytes]
	if _, _, _, _, err := layout.Encode(
		rawRoot, rawLocator, rawAnchors,
		storeio.SegmentedTabletRouterHeader{
			StoreID: c.storeID, TabletID: tabletID, Generation: generation,
			AnchorKind: storeio.PagePrimaryAnchor, LeafKind: storeio.PagePrimaryLeaf,
		},
		anchorRefs,
	); err != nil {
		return storeio.PageRef{}, 0, err
	}
	for pageID := range pageCount {
		start := pageID * storeio.SegmentedTabletRouterAnchorPageBytes
		copy(anchorPages[pageID].Bytes(),
			rawAnchors[start:start+storeio.SegmentedTabletRouterAnchorPageBytes])
		if err := anchorPages[pageID].Stage(); err != nil {
			return storeio.PageRef{}, 0, err
		}
	}
	locatorEntries, err := storeio.BuildGlobalTabletCatalogLocatorEntries(
		rawLocator, leaves,
	)
	if err != nil {
		return storeio.PageRef{}, 0, err
	}
	bounds := c.primaryMutationBounds(tx)
	if _, err := storeio.EncodeGlobalTabletCatalogLocatorPage(
		locatorPage.Bytes(), c.storeID, generation, tabletID,
		generation, bounds, locatorEntries,
	); err != nil {
		return storeio.PageRef{}, 0, err
	}
	if err := locatorPage.Stage(); err != nil {
		return storeio.PageRef{}, 0, err
	}
	if _, err := storeio.EncodeGlobalTabletCatalogTabletRoot(
		tabletPage.Bytes(),
		storeio.PageHeader{
			StoreID: c.storeID, Generation: generation,
			LogicalID: tabletLogical, PageSize: storeio.GlobalTabletCatalogTabletBytes,
			PayloadLength: storeio.GlobalTabletCatalogRootHeader +
				storeio.SegmentedTabletRouterRootBytes,
			Kind: storeio.PageTabletRoute,
		},
		bounds, locatorPage.Ref(), rawRoot,
	); err != nil {
		return storeio.PageRef{}, 0, err
	}
	if err := tabletPage.Stage(); err != nil {
		return storeio.PageRef{}, 0, err
	}
	bytes := uint64(storeio.GlobalTabletCatalogLocatorBytes +
		storeio.GlobalTabletCatalogTabletBytes +
		pageCount*storeio.SegmentedTabletRouterAnchorPageBytes)
	return tabletPage.Ref(), bytes, nil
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

func (c *Table) stagePrimaryStructuralCatalog(
	tx *storeio.WriteTransaction,
	state *fileStoreState,
	path *filePrimaryMutationPath,
	generation uint64,
	tabletRef storeio.PageRef,
	macro *primaryMacroTabletSplit,
	macroTabletRef storeio.PageRef,
) (primaryCatalogStructuralResult, error) {
	var result primaryCatalogStructuralResult
	catalogPage, err := tx.AllocateNear(
		storeio.PagePrimaryCatalog, storeio.GlobalTabletCatalogNodeBytes,
		path.catalogLease.Header().LogicalID, path.catalogRef.Offset,
	)
	if err != nil {
		return result, err
	}
	bounds := c.primaryMutationBounds(tx)
	var catalogSplit *storeio.GlobalTabletCatalogNodeSplitResult
	var catalogRight storeio.TransactionPage
	if macro == nil {
		_, err = path.catalog.RewriteHandle(
			catalogPage.Bytes(), generation, bounds,
			path.tabletRoute.ID, tabletRef,
		)
	} else {
		if path.catalog.Count() >= storeio.GlobalTabletCatalogMinimumNodeFanout {
			err = storeio.ErrGlobalTabletCatalogNoSpace
		} else {
			_, err = path.catalog.InsertChildReplacing(
				catalogPage.Bytes(), generation, bounds,
				macro.floor, macro.tabletID, macroTabletRef,
				[]storeio.GlobalTabletCatalogNodeHandleRewrite{{
					ID: path.tabletRoute.ID, Ref: tabletRef,
				}},
			)
		}
		if errors.Is(err, storeio.ErrGlobalTabletCatalogNoSpace) {
			if c.primaryNextCatalogLeafID >= storeio.GlobalTabletCatalogMaxLeafPages {
				c.primaryMacroSplitRequired.Add(1)
				return result, errors.Join(ErrPrimaryMacroSplitRequired, err)
			}
			rightLogical, ok := storeio.GlobalTabletCatalogCatalogLeafLogicalID(
				c.primaryNextCatalogLeafID,
			)
			if !ok {
				return result, ErrPrimaryMacroSplitRequired
			}
			catalogRight, err = tx.Allocate(
				storeio.PagePrimaryCatalog, storeio.GlobalTabletCatalogNodeBytes,
				rightLogical,
			)
			if err != nil {
				return result, err
			}
			bounds = c.primaryMutationBounds(tx)
			split, splitErr := path.catalog.SplitInsertChildReplacing(
				catalogPage.Bytes(), catalogRight.Bytes(), generation, bounds,
				macro.floor, macro.tabletID, macroTabletRef,
				[]storeio.GlobalTabletCatalogNodeHandleRewrite{{
					ID: path.tabletRoute.ID, Ref: tabletRef,
				}},
				c.primaryNextCatalogLeafID,
			)
			if splitErr != nil {
				return result, splitErr
			}
			catalogSplit = &split
			result.allocatedLeaves = 1
			err = nil
		}
	}
	if err != nil {
		return result, err
	}
	if err := catalogPage.Stage(); err != nil {
		return result, err
	}
	if catalogSplit != nil {
		if err := catalogRight.Stage(); err != nil {
			return result, err
		}
	}

	childID := path.catalogRoute.ID
	childRef := catalogPage.Ref()
	var parentFloor []byte
	var parentID uint32
	var parentRef storeio.PageRef
	if catalogSplit != nil {
		parentFloor = catalogSplit.PromotedFloor
		parentID = c.primaryNextCatalogLeafID
		parentRef = catalogRight.Ref()
	}
	if path.hasBranch {
		branchPage, allocateErr := tx.AllocateNear(
			storeio.PagePrimaryCatalog, storeio.GlobalTabletCatalogNodeBytes,
			path.branchLease.Header().LogicalID, path.branchRef.Offset,
		)
		if allocateErr != nil {
			return result, allocateErr
		}
		bounds = c.primaryMutationBounds(tx)
		var branchSplit *storeio.GlobalTabletCatalogNodeSplitResult
		var branchRight storeio.TransactionPage
		if catalogSplit == nil {
			_, err = path.branch.RewriteHandle(
				branchPage.Bytes(), generation, bounds,
				path.catalogRoute.ID, catalogPage.Ref(),
			)
		} else {
			if path.branch.Count() >= storeio.GlobalTabletCatalogMinimumNodeFanout {
				err = storeio.ErrGlobalTabletCatalogNoSpace
			} else {
				_, err = path.branch.InsertChildReplacing(
					branchPage.Bytes(), generation, bounds,
					parentFloor, parentID, parentRef,
					[]storeio.GlobalTabletCatalogNodeHandleRewrite{{
						ID: path.catalogRoute.ID, Ref: catalogPage.Ref(),
					}},
				)
			}
			if errors.Is(err, storeio.ErrGlobalTabletCatalogNoSpace) {
				if c.primaryNextCatalogBranchID >= storeio.GlobalTabletCatalogMaxBranchPages {
					c.primaryMacroSplitRequired.Add(1)
					return result, errors.Join(ErrPrimaryMacroSplitRequired, err)
				}
				rightLogical, ok := storeio.GlobalTabletCatalogCatalogBranchLogicalID(
					c.primaryNextCatalogBranchID,
				)
				if !ok {
					return result, ErrPrimaryMacroSplitRequired
				}
				branchRight, err = tx.Allocate(
					storeio.PagePrimaryCatalog, storeio.GlobalTabletCatalogNodeBytes,
					rightLogical,
				)
				if err != nil {
					return result, err
				}
				bounds = c.primaryMutationBounds(tx)
				split, splitErr := path.branch.SplitInsertChildReplacing(
					branchPage.Bytes(), branchRight.Bytes(), generation, bounds,
					parentFloor, parentID, parentRef,
					[]storeio.GlobalTabletCatalogNodeHandleRewrite{{
						ID: path.catalogRoute.ID, Ref: catalogPage.Ref(),
					}},
					c.primaryNextCatalogBranchID,
				)
				if splitErr != nil {
					return result, splitErr
				}
				branchSplit = &split
				result.allocatedBranches = 1
				err = nil
			}
		}
		if err != nil {
			return result, err
		}
		if err := branchPage.Stage(); err != nil {
			return result, err
		}
		childID, childRef = path.rootRoute.ID, branchPage.Ref()
		parentFloor = nil
		if branchSplit != nil {
			if err := branchRight.Stage(); err != nil {
				return result, err
			}
			parentFloor = branchSplit.PromotedFloor
			parentID = c.primaryNextCatalogBranchID
			parentRef = branchRight.Ref()
		}
	}

	rootLength := state.root.PrimaryRoot.Length
	if len(parentFloor) > 0 {
		rootLength = storeio.GlobalTabletCatalogRootBytes
	}
	rootPage, err := tx.AllocateNear(
		storeio.PagePrimaryCatalog, rootLength,
		state.root.PrimaryRoot.LogicalID, state.root.PrimaryRoot.Offset,
	)
	if err != nil {
		return result, err
	}
	bounds = c.primaryMutationBounds(tx)
	if len(parentFloor) == 0 {
		_, err = path.root.RewriteHandle(
			rootPage.Bytes(), generation, bounds, childID, childRef,
		)
	} else if !path.hasBranch &&
		path.root.Count() >= storeio.GlobalTabletCatalogMinimumNodeFanout {
		// Promote at the certified minimum node fanout. Twenty-eight adversarial
		// 255-byte floors plus the triggering sibling divide into two 8 KiB
		// branches, avoiding an unbounded full-root repartition later.
		err = storeio.ErrGlobalTabletCatalogNoSpace
	} else {
		_, err = path.root.InsertChildReplacing(
			rootPage.Bytes(), generation, bounds,
			parentFloor, parentID, parentRef,
			[]storeio.GlobalTabletCatalogNodeHandleRewrite{{
				ID: childID, Ref: childRef,
			}},
		)
	}
	if errors.Is(err, storeio.ErrGlobalTabletCatalogNoSpace) && !path.hasBranch {
		if c.primaryNextCatalogBranchID > storeio.GlobalTabletCatalogMaxBranchPages-2 {
			c.primaryMacroSplitRequired.Add(1)
			return result, errors.Join(ErrPrimaryMacroSplitRequired, err)
		}
		leftID := c.primaryNextCatalogBranchID
		rightID := leftID + 1
		leftLogical, leftOK := storeio.GlobalTabletCatalogCatalogBranchLogicalID(leftID)
		rightLogical, rightOK := storeio.GlobalTabletCatalogCatalogBranchLogicalID(rightID)
		if !leftOK || !rightOK {
			return result, ErrPrimaryMacroSplitRequired
		}
		leftBranch, allocateErr := tx.Allocate(
			storeio.PagePrimaryCatalog, storeio.GlobalTabletCatalogNodeBytes,
			leftLogical,
		)
		if allocateErr != nil {
			return result, allocateErr
		}
		rightBranch, allocateErr := tx.Allocate(
			storeio.PagePrimaryCatalog, storeio.GlobalTabletCatalogNodeBytes,
			rightLogical,
		)
		if allocateErr != nil {
			return result, allocateErr
		}
		bounds = c.primaryMutationBounds(tx)
		_, err = path.root.PromoteRootInsertChildReplacing(
			rootPage.Bytes(), leftBranch.Bytes(), rightBranch.Bytes(),
			generation, bounds,
			parentFloor, parentID, parentRef,
			[]storeio.GlobalTabletCatalogNodeHandleRewrite{{
				ID: childID, Ref: childRef,
			}},
			leftID, leftBranch.Ref(), rightID, rightBranch.Ref(),
		)
		if err == nil {
			if err = leftBranch.Stage(); err == nil {
				err = rightBranch.Stage()
			}
			result.allocatedBranches = 2
		}
	}
	if err != nil {
		if errors.Is(err, storeio.ErrGlobalTabletCatalogNoSpace) {
			c.primaryMacroSplitRequired.Add(1)
			return result, errors.Join(ErrPrimaryMacroSplitRequired, err)
		}
		return result, err
	}
	if err := rootPage.Stage(); err != nil {
		return result, err
	}
	result.root = rootPage.Ref()
	return result, nil
}

// commitPrimaryStructural runs one bounded structural transaction: it stages the
// caller's new leaves, rebuilds the tablet's anchor pages/locator/root from
// finalLeaves, rewrites the catalog path and state root, retires predecessors,
// publishes one generation, and installs a bounded resident-router path copy.
func (c *Table) commitPrimaryStructural(
	state *fileStoreState,
	path *filePrimaryMutationPath,
	kind primaryStructuralKind,
	stage structuralLeafStager,
) error {
	return c.commitPrimaryStructuralWithCountDelta(state, path, kind, 0, nil, nil, nil, stage)
}

// commitPrimaryStructuralPart runs the same transaction as one part of a
// checkpoint. base is the last checkpoint state.
func (c *Table) commitPrimaryStructuralPart(
	base *fileStoreState, path *filePrimaryMutationPath, part *structuralPart, stage structuralLeafStager,
) error {
	return c.commitPrimaryStructuralWithCountDelta(base, path, structuralSplit, 0, nil, nil, part, stage)
}

// A synced journal publishes the new root and router under one snapshot
// gate. A lease older than a complete tablet replacement cannot reference
// its fresh cells. Other tablets can still share cells with that snapshot.
// This proof never permits page retirement. Recheck under the reader fence.
func (c *Table) columnarRoutesPrivate(tablet uint32) bool {
	if !c.syncJournalLane() || c.anyActiveReadEpochs() {
		return false
	}
	since := c.primaryRouter.Load().TabletPrivateSince(tablet)
	return since != 0 && !c.leases.AnyAtOrAfter(since)
}

// A previous router stopped being visible when the current router was
// installed. Only leases older than that installation can retain it. Direct
// reads can have an unconfirmed pin, so any active epoch vetoes rotation.
func (c *Table) previousColumnarRouter(tablet uint32) *storeio.ResidentPrimaryRouter {
	current := c.primaryRouter.Load()
	previous := current.PreviousTabletRouter(tablet)
	if previous == nil || c.anyActiveReadEpochs() || c.leases.Minimum(current.Generation()) < current.TabletPrivateSince(tablet) {
		return nil
	}
	return previous
}

func (c *Table) commitPrimaryStructuralWithCountDelta(
	state *fileStoreState,
	path *filePrimaryMutationPath,
	kind primaryStructuralKind,
	docCountDelta int64,
	routerScratch []byte,
	edits *columnarStage,
	part *structuralPart,
	stage structuralLeafStager,
) (err error) {
	silent := c.deviceSilentStructuralLane()
	if !silent {
		if err := c.checkpointGroupPhysicalFence(); err != nil {
			return err
		}
	}
	if err := c.settleHeldLocked(); err != nil {
		return err
	}
	start := time.Now()
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return storeio.ErrGenerationOrder
	}
	tabletID := path.tabletID()

	txBase := state
	txFileEnd := state.fileEnd
	txNextLogicalID := state.root.NextLogicalID
	// Memory-only leaves extend the visible file end past the last byte written.
	// Allocating from the visible end would publish a root whose file end names
	// space no write ever reaches, and that root is rejected at the next open.
	if c.absorbOverlayStructuralPendingParent {
		if base := c.primaryCheckpointBaseState(); base != nil {
			txBase = base
			txFileEnd = base.fileEnd
		}
	}
	if err := c.refreshReusableFor(
		txBase, c.options.maxTransactionPages, c.options.freeFoldLimit,
	); err != nil {
		return err
	}
	tx, err := c.beginWriteTransaction(
		c.options.maxTransactionPages,
		storeio.WriteTransactionOptions{
			StoreID: c.storeID, Generation: generation,
			PageSize:         uint32(c.options.PageSize),
			FileEnd:          txFileEnd,
			NextLogicalID:    txNextLogicalID,
			Reusable:         c.reusable,
			ReuseJournal:     c.reuseJournal,
			ReusableIndex:    &c.freeExtentIndex,
			ReusablePromoter: c.reusableExtentPromoter(),
		},
	)
	if err != nil {
		return err
	}
	abort := true
	retirementReserved := false
	defer func() {
		if abort {
			if retirementReserved {
				_ = c.reclaimer.CancelRetiredGeneration(
					state.root.Generation,
				)
			}
			err = errors.Join(err, tx.Abort())
		}
	}()
	c.retireScratch = c.retireScratch[:0]
	c.retireRefScratch = c.retireRefScratch[:0]
	c.structuralCountDelta = 0
	c.resetStructuralExactLocked()
	defer c.resetStructuralExactLocked()

	finalLeaves, retiredLeaves, localized, err := stage(tx)
	if err != nil {
		return err
	}
	macro := (*primaryMacroTabletSplit)(nil)
	if localized != nil {
		macro = localized.macro
	}
	isLocalized := localized != nil && macro == nil
	var nextRouter *storeio.ResidentPrimaryRouter
	if !isLocalized && (len(finalLeaves) == 0 || len(finalLeaves[0].Fence) != 0) {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	var layout *storeio.TabletLayout
	pageCount := 0
	if !isLocalized {
		if edits != nil {
			layout = &edits.layout
		} else {
			planned, planErr := storeio.PlanTabletLayout(finalLeaves)
			if planErr != nil {
				return planErr
			}
			layout = &planned
		}
		pageCount = layout.PageCount()
	}
	if !isLocalized && (pageCount == 0 || pageCount > storeio.SegmentedTabletRouterMaxPages) {
		c.primaryMacroSplitRequired.Add(1)
		return ErrPrimaryMacroSplitRequired
	}
	var updates storeio.TabletUpdates
	var stable, reuse, rotate bool
	if !isLocalized && macro == nil && edits != nil {
		updates, stable = edits.prepare(c.primaryRouter.Load(), tabletID, generation)
		reuse = stable && (!c.anyActiveReaders() || c.columnarRoutesPrivate(tabletID))
		if stable && !reuse && c.syncJournalLane() {
			if previous := c.previousColumnarRouter(tabletID); previous != nil {
				// The spare may be several rewrites behind. Validate and refresh
				// every handle, even when this particular edit was sparse.
				updates, rotate = previous.PrepareTabletUpdates(tabletID, finalLeaves, generation)
				if rotate {
					nextRouter = previous
				}
			}
		}
	}
	if !isLocalized && !reuse && !rotate && part == nil {
		tablets := []storeio.ResidentPrimaryTabletReplacement{{
			TabletID: tabletID,
			Leaves:   finalLeaves,
		}}
		if macro != nil {
			tablets = append(tablets, storeio.ResidentPrimaryTabletReplacement{
				TabletID: macro.tabletID,
				Floor:    macro.floor,
				Leaves:   macro.leaves,
			})
		}
		nextRouter, err = c.primaryRouter.Load().ReplaceTablets(
			tabletID, tablets, generation,
		)
		if err != nil {
			return err
		}
	}

	var catalogResult primaryCatalogStructuralResult
	var structuralRoutingStaged, structuralRoutingRetired uint64
	if path.directLeaf {
		if macro != nil || len(finalLeaves) == 0 {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		if len(finalLeaves) == 1 &&
			finalLeaves[0].Ref.Length <= storeio.DirectPrimaryLeafMaxBytes {
			if finalLeaves[0].LocalID != 0 ||
				finalLeaves[0].Ref.Kind != storeio.PagePrimaryLeaf ||
				finalLeaves[0].Ref.LogicalID != storeio.PrimaryLeafLogicalIDBase {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			catalogResult = primaryCatalogStructuralResult{
				root: finalLeaves[0].Ref,
			}
		} else {
			promotedRoot, promoteErr := storeio.PromotePrimaryLeavesToCatalog(
				tx, finalLeaves,
			)
			if promoteErr != nil {
				return promoteErr
			}
			catalogResult = primaryCatalogStructuralResult{
				root:            promotedRoot,
				allocatedLeaves: 1,
			}
		}
		for _, ref := range retiredLeaves {
			if err := c.appendPrimaryRetirement(state, ref); err != nil {
				return err
			}
		}
		goto stageStructuralExactAndState
	}

	{
		oldLocator, ok := path.tablet.LocatorRef()
		if !ok {
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		locatorLogical, ok := storeio.GlobalTabletCatalogLocatorLogicalID(tabletID)
		if !ok {
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		locatorPage, err := tx.AllocateNear(
			storeio.PagePrimaryLocator, storeio.GlobalTabletCatalogLocatorBytes,
			locatorLogical, oldLocator.Offset,
		)
		if err != nil {
			return err
		}
		tabletPage, err := tx.AllocateNear(
			storeio.PageTabletRoute, storeio.GlobalTabletCatalogTabletBytes,
			path.tabletRoute.Ref.LogicalID, path.tabletRoute.Ref.Offset,
		)
		if err != nil {
			return err
		}
		// Whole-tablet rebuilds remain the fallback for batch topology and removing
		// the only row in an anchor. Localized edits rewrite exactly the selected
		// anchor (plus one new anchor only for the scalar split path when its exact
		// encoded-byte capacity requires it), locator, and segmented root.
		var oldAnchorRefs []storeio.PageRef
		var singleOldAnchor [1]storeio.PageRef
		var smallOldAnchors [4]storeio.PageRef
		var rawRoot []byte
		if isLocalized {
			singleOldAnchor[0] = path.anchorRoute.Ref
			oldAnchorRefs = singleOldAnchor[:]
			leftLogical, logicalOK := storeio.GlobalTabletCatalogAnchorLogicalID(
				tabletID, path.anchorRoute.PageID,
			)
			if !logicalOK {
				return storeio.ErrGlobalTabletCatalogCorrupt
			}
			leftAnchor, allocErr := tx.AllocateNear(
				storeio.PagePrimaryAnchor,
				storeio.SegmentedTabletRouterAnchorPageBytes,
				leftLogical, path.anchorRoute.Ref.Offset,
			)
			if allocErr != nil {
				return allocErr
			}
			var rightAnchor storeio.TransactionPage
			var rightPage []byte
			needsNewAnchor := false
			if localized.partition == nil && !localized.remove {
				if localized.plan.RequiresTabletRebuild() {
					return storeio.ErrSegmentedTabletRouterNoSpace
				}
				needsNewAnchor = localized.plan.NeedsNewAnchor()
			}
			if needsNewAnchor {
				newPageID := uint8(path.tablet.AnchorCount())
				rightLogical, rightOK := storeio.GlobalTabletCatalogAnchorLogicalID(
					tabletID, newPageID,
				)
				if !rightOK {
					c.primaryMacroSplitRequired.Add(1)
					return ErrPrimaryMacroSplitRequired
				}
				rightAnchor, allocErr = tx.Allocate(
					storeio.PagePrimaryAnchor,
					storeio.SegmentedTabletRouterAnchorPageBytes,
					rightLogical,
				)
				if allocErr != nil {
					return allocErr
				}
			}
			locatorLease, acquireErr := c.cache.Acquire(oldLocator)
			if acquireErr != nil {
				return acquireErr
			}
			bounds := storeio.GlobalTabletCatalogBounds{
				StoreID: c.storeID, SelectedRootGeneration: state.root.Generation,
				FileEnd: state.fileEnd, NextLogicalID: state.root.NextLogicalID,
			}
			locatorView, openErr := storeio.OpenGlobalTabletCatalogLocator(
				locatorLease.Page(), oldLocator, bounds,
			)
			if openErr != nil {
				locatorLease.Release()
				return openErr
			}
			if len(c.primaryRootScratch) >= storeio.SegmentedTabletRouterRootBytes {
				rawRoot = c.primaryRootScratch[:storeio.SegmentedTabletRouterRootBytes]
			} else {
				rawRoot = make([]byte, storeio.SegmentedTabletRouterRootBytes)
			}
			if localized.partition != nil {
				_, err = path.tablet.InsertLeafPartition(
					rawRoot, locatorPage.Bytes(), leftAnchor.Bytes(), generation,
					localized.route, localized.partition.leaves, leftAnchor.Ref(),
					&locatorView, &path.anchor,
				)
			} else if localized.remove {
				_, err = path.tablet.RemoveLeaf(
					rawRoot, locatorPage.Bytes(), leftAnchor.Bytes(), generation,
					localized.route, leftAnchor.Ref(), &locatorView, &path.anchor,
				)
			} else {
				var localizedResult storeio.SegmentedTabletRouterLeafSplitResult
				localizedResult, err = path.tablet.InsertSplitLeaf(
					rawRoot, locatorPage.Bytes(), leftAnchor.Bytes(), rightAnchor.Bytes(),
					generation, localized.route, localized.leftRef,
					localized.rightLocalID, localized.rightFence, localized.rightRef,
					leftAnchor.Ref(), rightAnchor.Ref(), &locatorView, &path.anchor,
				)
				rightPage = localizedResult.RightPage
			}
			locatorLease.Release()
			if err != nil {
				return err
			}
			if err := leftAnchor.Stage(); err != nil {
				return err
			}
			if len(rightPage) != 0 {
				if err := rightAnchor.Stage(); err != nil {
					return err
				}
			}
			structuralRoutingStaged = uint64(
				storeio.GlobalTabletCatalogLocatorBytes +
					storeio.GlobalTabletCatalogTabletBytes +
					storeio.SegmentedTabletRouterAnchorPageBytes,
			)
			if len(rightPage) != 0 {
				structuralRoutingStaged += storeio.SegmentedTabletRouterAnchorPageBytes
			}
			structuralRoutingRetired = uint64(
				oldLocator.Length + path.tabletRoute.Ref.Length + path.anchorRoute.Ref.Length,
			)
			if err := locatorPage.Stage(); err != nil {
				return err
			}
			if localized.remove {
				nextRouter, err = c.primaryRouter.Load().RemoveLeaf(
					localized.resident, generation,
				)
			} else if localized.partition != nil {
				nextRouter, err = c.primaryRouter.Load().SplitLeafPartition(
					localized.resident, localized.partition.leaves, generation,
				)
			} else {
				nextRouter, err = c.primaryRouter.Load().SplitLeaf(
					localized.resident, localized.leftRef,
					localized.rightBucket, localized.rightFence,
					localized.rightRef, generation,
				)
			}
			if err != nil {
				return err
			}
		} else {
			// Allocate every anchor page (COW copies of the live stable IDs, fresh
			// for any trailing IDs), then encode the complete bounded tablet.
			anchorCount := path.tablet.AnchorCount()
			if anchorCount <= len(smallOldAnchors) {
				oldAnchorRefs = smallOldAnchors[:anchorCount]
			} else {
				oldAnchorRefs = make([]storeio.PageRef, anchorCount)
			}
			for rank := 0; rank < anchorCount; rank++ {
				route, routeOK := path.tablet.AnchorAt(rank)
				if !routeOK || int(route.PageID) >= len(oldAnchorRefs) {
					return storeio.ErrGlobalTabletCatalogCorrupt
				}
				oldAnchorRefs[route.PageID] = route.Ref
			}
			var smallPages [4]storeio.TransactionPage
			anchorPages := smallPages[:]
			if pageCount > len(anchorPages) {
				anchorPages = make([]storeio.TransactionPage, pageCount)
			}
			var smallRefs [4]storeio.PageRef
			anchorRefs := smallRefs[:]
			if pageCount > len(anchorRefs) {
				anchorRefs = make([]storeio.PageRef, pageCount)
			} else {
				anchorRefs = anchorRefs[:pageCount]
			}
			for pageID := 0; pageID < pageCount; pageID++ {
				logicalID, logicalOK := storeio.GlobalTabletCatalogAnchorLogicalID(
					tabletID, uint8(pageID),
				)
				if !logicalOK {
					return storeio.ErrGlobalTabletCatalogCorrupt
				}
				var page storeio.TransactionPage
				var allocErr error
				if pageID < len(oldAnchorRefs) && oldAnchorRefs[pageID] != (storeio.PageRef{}) {
					page, allocErr = tx.AllocateNear(
						storeio.PagePrimaryAnchor,
						storeio.SegmentedTabletRouterAnchorPageBytes,
						logicalID, oldAnchorRefs[pageID].Offset,
					)
				} else {
					page, allocErr = tx.Allocate(
						storeio.PagePrimaryAnchor,
						storeio.SegmentedTabletRouterAnchorPageBytes,
						logicalID,
					)
				}
				if allocErr != nil {
					return allocErr
				}
				anchorPages[pageID] = page
				anchorRefs[pageID] = page.Ref()
			}
			header := storeio.SegmentedTabletRouterHeader{
				StoreID: c.storeID, TabletID: tabletID, Generation: generation,
				AnchorKind: storeio.PagePrimaryAnchor, LeafKind: storeio.PagePrimaryLeaf,
			}
			// The leaf stager has copied every image into transaction pages.
			// Reuse its encode buffer until the tablet root is sealed below.
			const locatorEnd = storeio.SegmentedTabletRouterRootBytes + storeio.SegmentedTabletRouterLocatorBytes
			n := locatorEnd + pageCount*storeio.SegmentedTabletRouterAnchorPageBytes
			if len(routerScratch) < n {
				routerScratch = make([]byte, n)
			}
			rawRoot = routerScratch[:storeio.SegmentedTabletRouterRootBytes:storeio.SegmentedTabletRouterRootBytes]
			rawLocator := routerScratch[storeio.SegmentedTabletRouterRootBytes:locatorEnd:locatorEnd]
			rawAnchors := routerScratch[locatorEnd:n:n]
			if _, _, _, _, err := layout.Encode(
				rawRoot, rawLocator, rawAnchors, header, anchorRefs,
			); err != nil {
				return err
			}
			for pageID := 0; pageID < pageCount; pageID++ {
				offset := pageID * storeio.SegmentedTabletRouterAnchorPageBytes
				copy(anchorPages[pageID].Bytes(), rawAnchors[offset:offset+storeio.SegmentedTabletRouterAnchorPageBytes])
				if err := anchorPages[pageID].Stage(); err != nil {
					return err
				}
			}
			var entries [8]storeio.GlobalTabletCatalogLocatorEntry
			locatorEntries, err := storeio.BuildGlobalTabletCatalogLocatorEntriesInto(
				entries[:0], rawLocator, finalLeaves,
			)
			if err != nil {
				return err
			}
			bounds := c.primaryMutationBounds(tx)
			if _, err := storeio.EncodeGlobalTabletCatalogLocatorPage(
				locatorPage.Bytes(), c.storeID, generation, tabletID,
				generation, bounds, locatorEntries,
			); err != nil {
				return err
			}
			if err := locatorPage.Stage(); err != nil {
				return err
			}
			structuralRoutingStaged = uint64(
				storeio.GlobalTabletCatalogLocatorBytes + storeio.GlobalTabletCatalogTabletBytes +
					pageCount*storeio.SegmentedTabletRouterAnchorPageBytes,
			)
			structuralRoutingRetired = uint64(oldLocator.Length + path.tabletRoute.Ref.Length)
			for _, ref := range oldAnchorRefs {
				structuralRoutingRetired += uint64(ref.Length)
			}
		}
		bounds := c.primaryMutationBounds(tx)
		if _, err := storeio.EncodeGlobalTabletCatalogTabletRoot(
			tabletPage.Bytes(),
			storeio.PageHeader{
				StoreID: c.storeID, Generation: generation,
				LogicalID: tabletPage.Ref().LogicalID,
				PageSize:  storeio.GlobalTabletCatalogTabletBytes,
				PayloadLength: storeio.GlobalTabletCatalogRootHeader +
					storeio.SegmentedTabletRouterRootBytes,
				Kind: storeio.PageTabletRoute,
			},
			bounds, locatorPage.Ref(), rawRoot,
		); err != nil {
			return err
		}
		if err := tabletPage.Stage(); err != nil {
			return err
		}
		var macroTabletRef storeio.PageRef
		if macro != nil {
			var macroBytes uint64
			macroTabletRef, macroBytes, err = c.stageNewPrimaryTablet(
				tx, generation, macro.tabletID, macro.leaves,
			)
			if err != nil {
				return err
			}
			structuralRoutingStaged += macroBytes
		}

		catalogResult, err = c.stagePrimaryStructuralCatalog(
			tx, state, path, generation, tabletPage.Ref(), macro, macroTabletRef,
		)
		if err != nil {
			return err
		}

		for _, ref := range retiredLeaves {
			if err := c.appendPrimaryRetirement(state, ref); err != nil {
				return err
			}
		}
		for _, ref := range oldAnchorRefs {
			if err := c.appendPrimaryRetirement(state, ref); err != nil {
				return err
			}
		}
		for _, ref := range [...]storeio.PageRef{
			oldLocator, path.tabletRoute.Ref, path.catalogRef,
		} {
			if err := c.appendPrimaryRetirement(state, ref); err != nil {
				return err
			}
		}
		if path.hasBranch {
			if err := c.appendPrimaryRetirement(state, path.branchRef); err != nil {
				return err
			}
		}
		if err := c.appendPrimaryRetirement(
			state, state.root.PrimaryRoot,
		); err != nil {
			return err
		}
	}

stageStructuralExactAndState:
	// Rebuild the affected exact-index postings from the leaves this transaction
	// re-encoded (captured in encodeStructuralLeaf) and the buckets it removed,
	// and stage them as durable pages in this same transaction so the postings
	// and the rearranged tablet publish in one atomic generation.
	var preparedExact primaryExactPrepared
	if part == nil {
		if preparedExact, err = c.prepareStructuralExactLocked(generation); err != nil {
			return err
		}
	}
	var exactRoot storeio.PageRef
	if preparedExact.active {
		exactRoot, err = c.stagePrimaryExactPagesLocked(
			tx, state, generation, preparedExact.epoch.exact,
		)
		if err != nil {
			return err
		}
	}

	freeLog, err := c.syncFreeLogFor(tx, state, c.options.freeFoldLimit)
	if err != nil {
		return fmt.Errorf(
			"vibedb: persist structural reusable extents: %w", err,
		)
	}
	nextDocCount := state.root.DocumentCount
	docCountDelta += c.structuralCountDelta
	c.structuralCountDelta = 0
	if docCountDelta > 0 {
		nextDocCount += uint64(docCountDelta)
	} else if docCountDelta < 0 {
		dec := uint64(-docCountDelta)
		if dec > nextDocCount {
			nextDocCount = 0
		} else {
			nextDocCount -= dec
		}
	}
	value, err := c.primaryStateValue(
		tx, state, generation, catalogResult.root,
		freeLog.head, freeLog.inline,
		nextDocCount,
	)
	if err != nil {
		return err
	}
	nextInline := *freeLog.inline
	if preparedExact.active {
		value.root.ExactIndexRoot = exactRoot
	}
	partCut := uint64(0)
	if part != nil {
		value.root.DocumentCount = part.storedRows
		value.root.Options |= storeio.StateOptionPartialFold
		var ok bool
		if partCut, ok = packFileLogicalCut(part.visible.Generation, 0); !ok || generation > part.visible.Generation {
			return storeio.ErrGenerationOrder
		}
	}
	if err := c.reserveFileRetirements(); err != nil {
		return fmt.Errorf(
			"vibedb: reserve structural retirements: %w", err,
		)
	}
	retirementReserved = true

	c.snapshotGate.Lock()
	c.beginReaderFence()
	retiring := !c.anyActiveReaders()
	// A reader may have acquired the previous root during staging.
	if (reuse && !retiring && !c.columnarRoutesPrivate(tabletID)) || (rotate && c.previousColumnarRouter(tabletID) != nextRouter) {
		rotate = false
		reuse = false
		nextRouter, err = c.primaryRouter.Load().ReplaceTablets(tabletID, []storeio.ResidentPrimaryTabletReplacement{{TabletID: tabletID, Leaves: finalLeaves}}, generation)
		if err != nil {
			c.endReaderFence()
			c.snapshotGate.Unlock()
			return err
		}
	}

	absorbedStart := len(c.retirementAbsorbed)
	if retiring {
		absorbed := c.retirementAbsorbed
		var extracted []storeio.FreeExtent
		extracted, err = tx.PublishInlineRetiring(
			value.root, nextInline,
			c.retireRefScratch, c.retireScratch,
			c.neverDurableRetirementOutput(),
		)
		c.retirementAbsorbed = absorbed[:len(extracted)]
	} else {
		err = tx.PublishInline(value.root, nextInline)
	}
	if err != nil {
		clear(c.retirementAbsorbed[absorbedStart:])
		c.retirementAbsorbed =
			c.retirementAbsorbed[:absorbedStart]
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return err
	}
	abort = false
	c.installPrimaryExactResidentLocked(preparedExact)
	if c.absorbOverlayStructuralPendingParent {
		c.primaryPendingParents = c.primaryPendingParents[:0]
		c.primaryPendingParentsNonEmpty.Store(false)
		c.retirePrimaryVolatileRefLocked(c.absorbOverlayStructuralVolatile)
		c.absorbOverlayStructuralPendingParent = false
		c.absorbOverlayStructuralVolatile = storeio.PageRef{}
	}
	if c.absorbOverlayOnStructural {
		if c.absorbOverlayStructuralSingle {
			c.overlay().markBucketFolded(c.absorbOverlayStructuralBucket, generation)
			c.absorbOverlayStructuralSingle = false
			c.absorbOverlayStructuralBucket = 0
		} else {
			c.foldOverlayLocked(generation, !retiring)
		}
		c.absorbOverlayOnStructural = false
	}
	var nextState *fileStoreState
	if part != nil {
		root := value.root
		root.DocumentCount = part.visible.DocumentCount
		nextState = c.nextFileState(root, value.fileEnd, value.freeHead)
	} else if edits != nil && c.synchronous() && c.checkpointGroup.Load() == nil {
		c.visibilityMu.Lock()
		nextState = c.columnarStateLocked(value, retiring)
		c.visibilityMu.Unlock()
	} else {
		nextState = c.nextFileState(value.root, value.fileEnd, value.freeHead)
	}
	if part != nil {
		c.publishStructuralPart(nextState, part, partCut)
	} else {
		c.pageValidator.update(nextState)
		if reuse || rotate {
			updates.Publish()
		}
		if nextRouter != nil {
			if stable && c.syncJournalLane() {
				nextRouter.RotateTabletRouter(c.primaryRouter.Load(), tabletID)
			}
			c.primaryRouter.Store(nextRouter)
		}
		if kind != structuralIngest && edits == nil && docCountDelta == 0 {
			c.declareSameRows(generation)
		}
		c.publishFileState(nextState)
	}
	if retiring {
		c.cache.MarkUnreachable(c.retireRefScratch)
		c.extractNeverDurableRetirements(absorbedStart)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	// A reader may still need the old version on disk. Drop only clean,
	// unpinned cache entries after opening the gate. The retirement queue
	// continues protecting the physical extents until the last reader exits.
	if !retiring && edits != nil && c.syncJournalLane() && c.checkpointGroup.Load() == nil {
		// The writer's path still pins the superseded leaf and its parents.
		// All borrowed routes have been consumed. Other leases remain intact.
		path.Release()
		// Reusing the router already proved no lease holds this root.
		c.trimColumnarFrames(!reuse && c.leases.Pins(state.retentionGeneration()))
	}
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline
	c.primaryStructuralRoutingStaged.Add(structuralRoutingStaged)
	c.primaryStructuralRoutingRetired.Add(structuralRoutingRetired)

	if macro != nil {
		c.primaryNextTabletID = macro.tabletID + 1
	}
	if catalogResult.allocatedLeaves != 0 {
		c.primaryNextCatalogLeafID += catalogResult.allocatedLeaves
		c.primaryCatalogLeafSplits.Add(uint64(catalogResult.allocatedLeaves))
	}
	if catalogResult.allocatedBranches != 0 {
		c.primaryNextCatalogBranchID += catalogResult.allocatedBranches
		c.primaryCatalogBranchSplits.Add(uint64(catalogResult.allocatedBranches))
	}
	if kind == structuralSplit && !isLocalized && !path.directLeaf {
		c.primaryTabletRoutingRebuilds.Add(1)
	}
	c.recordStructuralLatency(kind, start)
	if part != nil {
		return nil // The caller flushes.
	}

	// A deferred-canonical structural transaction is a checkpoint, not a volatile
	// edit. Ordinary deferred-canonical mutations copy-on-write into memory-only
	// virtual extents and defer every real retirement to the next materialize; a
	// structural transaction instead allocates and retires REAL durable-graph pages
	// (anchors, locator, tablet root, catalog path, and the primary root). If it
	// only PublishInline'd like an ordinary put, durableState — the crash-recovery
	// baseline — would stay behind still referencing the pages this transaction
	// just retired, and the next materialize would load that stale base and retire
	// its root a second time (the "overlapping retired extent" defect); the
	// following structural transaction, re-planning against that stale durable
	// root, would also stage a tablet root the fresh bounds reject ("cacheable
	// tablet-root identity"). Flushing here advances durableState past the
	// structural generation so its retirements are durably superseded and never
	// re-collected. This holds for both deferred-canonical lanes: buffered-visible
	// and the journal-backed synchronous lane both run the committer in
	// manual-checkpoint mode and both publish structural pages inline, so both must
	// force the durable root forward here — the sync lane's journal makes each
	// mutation durable but does not by itself advance the recovered root. Structural
	// transactions are amortized rare (one per full/empty leaf), so this device
	// flush is not on the steady-state mutation path.
	if silent || c.runsFlushing {
		// The structural generation is published but not durable. Record it as
		// the checkpoint base, exactly as a device-silent materialize does, so
		// the next materialize derives from this cut (its FileEnd, its root and
		// its retirement generation) rather than from the stale durableState.
		// Every extent retired here stays fenced by effectiveRecoveryFloor
		// until a later durable root no longer names it.
		c.primaryCheckpointBase = nextState
		return nil
	}
	// Sorted ingest inside a redo-owned window is the exception: it publishes
	// only structural generations, no ordinary mutation runs between them,
	// and IngestSorted flushes the last one before it returns. The caller's
	// redo log covers a crash before that flush.
	if c.deferredCanonicalLane() && !(kind == structuralIngest && c.ingestDeferFlush) {
		return c.flushPublishedPhysicalLocked()
	}
	return nil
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

// structuralSplitPrimaryLeaf splits the leaf routed by keyBytes at its lexical
// median into two leaves: the left keeps the source BucketID, the right takes a
// freshly allocated local ID. It flushes buffered pending parents first, then
// commits one bounded structural transaction. The caller retries the original
// mutation, which then routes into whichever half has room.
func (c *Table) structuralSplitPrimaryLeaf(keyBytes []byte) (retErr error) {
	// On the standalone journal-backed synchronous lane, defer the checkpoint
	// device flush from flushPendingForStructural so the pre-split fold and
	// the structural split commit share one terminal DataBarrier + RootSync +
	// JournalHeaderSync barrier instead of paying two back-to-back F_FULLFSYNC
	// sequences. The recovery journal still covers a crash before the terminal
	// barrier, and the defer flushes on any early return or abort.
	coalesced := c.deferredCanonicalLane() && c.journalEnabled() && c.checkpointGroup.Load() == nil && !c.deferTopologyRecycle
	if coalesced {
		if err := c.checkpointGroupPhysicalFence(); err != nil {
			return err
		}
		if failure := c.PersistenceError(); failure != nil {
			return failure
		}
		prev := c.primaryStructuralActive
		c.primaryStructuralActive = true
		err := c.materializePrimaryParentsLocked(primaryMaterializationStructural)
		c.primaryStructuralActive = prev
		if err != nil {
			return err
		}
		defer func() {
			if c.committer.PublishedGeneration() > c.committer.DurableGeneration() {
				if flushErr := c.flushPublishedPhysicalLocked(); retErr == nil && flushErr != nil {
					retErr = flushErr
				}
			}
		}()
	} else if err := c.flushPendingForStructural(); err != nil {
		return err
	}
	state := c.state.Load()
	if state == nil {
		return ErrClosed
	}
	route, err := c.currentPrimaryResidentRoute(state, keyBytes)
	if err != nil {
		return err
	}
	var path filePrimaryMutationPath
	if err := c.acquirePrimaryRoutingPath(
		&path, state, keyBytes, route,
	); err != nil {
		return err
	}
	defer path.Release()
	current, err := c.enumeratePathTabletLeaves(&path)
	if err != nil {
		return err
	}
	sourceIndex := structuralIndexOfBucket(current, route.Bucket)
	if sourceIndex < 0 {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	if _, ok := structuralFreeLocalID(current); !ok {
		if c.isColumnar() {
			return c.structuralSplitColumnarMacroTablet(state, &path, current)
		}
		return c.structuralSplitPrimaryMacroTablet(state, &path, current)
	}
	tabletID := path.tabletID()
	generation := state.root.Generation + 1
	commitErr := c.commitPrimaryStructural(
		state, &path, structuralSplit,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
			*primaryLocalizedLeafSplit, error,
		) {
			var rows []storeio.CommonPrimaryLeafRecord
			if c.isColumnar() {
				var decErr error
				rows, decErr = c.decodeColumnarLeafRecords(&path.leafLease, route.Bucket)
				if decErr != nil {
					return nil, nil, nil, decErr
				}
			} else {
				stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
					path.leafLease.Header(), path.leafLease.Payload(), c.storeID, route.Bucket,
				)
				if !ok {
					return nil, nil, nil, storeio.ErrCommonPrimaryLeafCorrupt
				}
				if c.primaryExactActive() {
					// The left half keeps the source bucket: capture its
					// pre-split contribution so the commit diffs old against
					// new. The right half is a fresh bucket.
					if err := c.captureStructuralOldLocked(
						route.Bucket, path.leafLease.Page(),
						storeio.CommonPrimaryLeafBounds{
							FileEnd:           tx.FileEnd(),
							NextLogicalID:     tx.NextLogicalID(),
							AllocationQuantum: uint32(c.options.PageSize),
						},
					); err != nil {
						return nil, nil, nil, err
					}
					c.structuralExactOldReady = true
				}
				var renderErr error
				rows, renderErr = stripe.RenderRecordsWithScratch(
					c.primaryLeafMutationScratch,
				)
				if renderErr != nil {
					return nil, nil, nil, renderErr
				}
			}
			if len(rows) < 2 {
				return nil, nil, nil, fmt.Errorf(
					"%w: split needs at least two rows", storeio.ErrInvalidWrite,
				)
			}
			parts := 2
			for parts < len(rows) && c.splitLeafNeedsMoreParts(rows, parts) {
				parts++
			}
			if parts > 2 {
				var idStack [16]uint16
				extraLocalIDs, ok := appendStructuralFreeLocalIDs(idStack[:0], current, parts-1)
				if !ok {
					c.primaryMacroSplitRequired.Add(1)
					return nil, nil, nil, ErrPrimaryMacroSplitRequired
				}
				replacements := make([]storeio.SegmentedTabletRouterLeaf, 0, parts)
				for p := range parts {
					start := len(rows) * p / parts
					end := len(rows) * (p + 1) / parts
					var (
						localID uint16
						bucket  storeio.BucketID
						fence   []byte
						zone    storeio.BucketZone
					)
					if p == 0 {
						localID = current[sourceIndex].localID
						bucket = route.Bucket
						fence = current[sourceIndex].fence
						zone = current[sourceIndex].zone
					} else {
						localID = extraLocalIDs[p-1]
						bucketU, bucketOK := storeio.MakeTabletLocalIdentityBucket(
							tabletID, uint32(localID),
						)
						if !bucketOK {
							return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
						}
						bucket = storeio.BucketID(bucketU)
						fenceScratch := make([]byte, len(rows[start].Key))
						var fenceErr error
						fence, fenceErr = storeio.ShortestPrimaryFence(
							fenceScratch, rows[start-1].Key, rows[start].Key,
						)
						if fenceErr != nil {
							return nil, nil, nil, fenceErr
						}
					}
					partRef, encErr := c.encodeStructuralLeaf(
						tx, generation, bucket, rows[start:end],
					)
					if encErr != nil {
						return nil, nil, nil, encErr
					}
					replacements = append(replacements, storeio.SegmentedTabletRouterLeaf{
						LocalID: localID, Fence: fence, Ref: partRef, Zone: zone,
					})
				}
				final := make(
					[]storeio.SegmentedTabletRouterLeaf, 0, len(current)+parts-1,
				)
				for at := range current {
					if at != sourceIndex {
						final = append(final, storeio.SegmentedTabletRouterLeaf{
							LocalID: current[at].localID, Fence: current[at].fence,
							Ref: current[at].ref, Zone: current[at].zone,
						})
						continue
					}
					final = append(final, replacements...)
				}
				return final, []storeio.PageRef{current[sourceIndex].ref}, nil, nil
			}
			median := len(rows) / 2
			if len(rows) >= primarySplitFullLeafRows && bytes.Compare(keyBytes, rows[len(rows)-1].Key) > 0 {
				// Keys that keep growing never come back to this leaf, so
				// leave it nearly full.
				median = len(rows) - len(rows)/16
			}
			rightLocalID, ok := structuralFreeLocalID(current)
			if !ok {
				c.primaryMacroSplitRequired.Add(1)
				return nil, nil, nil, ErrPrimaryMacroSplitRequired
			}
			rightBucketU, ok := storeio.MakeTabletLocalIdentityBucket(
				tabletID, uint32(rightLocalID),
			)
			if !ok {
				return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
			}
			rightBucket := storeio.BucketID(rightBucketU)
			var fenceBuf [128]byte
			var fenceScratch []byte
			if len(rows[median].Key) <= len(fenceBuf) {
				fenceScratch = fenceBuf[:len(rows[median].Key)]
			} else {
				fenceScratch = make([]byte, len(rows[median].Key))
			}
			rightFence, fenceErr := storeio.ShortestPrimaryFence(
				fenceScratch, rows[median-1].Key, rows[median].Key,
			)
			if fenceErr != nil {
				return nil, nil, nil, fenceErr
			}
			var splitPlan storeio.GlobalTabletCatalogLeafSplitPlan
			requiresRebuild := path.directLeaf
			if !path.directLeaf {
				var geometryErr error
				splitPlan, geometryErr = path.tablet.PlanLeafSplit(
					&path.anchor, path.leafRoute, rightFence,
				)
				if geometryErr != nil {
					return nil, nil, nil, geometryErr
				}
				requiresRebuild = splitPlan.RequiresTabletRebuild()
			}
			leftRef, encErr := c.encodeStructuralLeaf(
				tx, generation, route.Bucket, rows[:median],
			)
			if encErr != nil {
				return nil, nil, nil, encErr
			}
			rightRef, encErr := c.encodeStructuralLeaf(
				tx, generation, rightBucket, rows[median:],
			)
			if encErr != nil {
				return nil, nil, nil, encErr
			}
			// A byte-full selected anchor normally spills into a fresh anchor. When
			// all 16 stable IDs already exist, or the two prospective halves and new
			// root floor cannot remain localized, rebuild this tablet's bounded
			// routing set so exact byte packing can choose every boundary together.
			if requiresRebuild {
				final := make(
					[]storeio.SegmentedTabletRouterLeaf, 0, len(current)+1,
				)
				for at := range current {
					if at != sourceIndex {
						final = append(final, storeio.SegmentedTabletRouterLeaf{
							LocalID: current[at].localID, Fence: current[at].fence,
							Ref: current[at].ref, Zone: current[at].zone,
						})
						continue
					}
					final = append(final,
						storeio.SegmentedTabletRouterLeaf{
							LocalID: current[at].localID, Fence: current[at].fence,
							Ref: leftRef, Zone: current[at].zone,
						},
						storeio.SegmentedTabletRouterLeaf{
							LocalID: rightLocalID, Fence: rightFence, Ref: rightRef,
						},
					)
				}
				return final, []storeio.PageRef{current[sourceIndex].ref}, nil, nil
			}
			// A split re-encodes both halves; their new posting contributions were
			// captured above. The parent edit is localized after this callback.
			return nil, []storeio.PageRef{current[sourceIndex].ref},
				&primaryLocalizedLeafSplit{
					plan:     splitPlan,
					resident: route, route: path.leafRoute,
					leftRef: leftRef, rightRef: rightRef,
					rightBucket: rightBucket, rightLocalID: rightLocalID,
					rightFence: rightFence,
				}, nil
		},
	)
	if errors.Is(commitErr, storeio.ErrSegmentedTabletRouterNoSpace) ||
		(!path.directLeaf && len(current) >= 3 && errors.Is(commitErr, ErrPrimaryMacroSplitRequired)) {
		// Exact whole-tablet packing can still exhaust all sixteen byte-packed
		// anchors while LocalIDs remain, or a multi-way split can need more
		// LocalIDs than remain in the tablet. Spill bounded trailing metadata
		// into a sibling, then let the caller retry the original leaf mutation.
		return c.structuralSplitPrimaryMacroTablet(state, &path, current)
	}
	return commitErr
}

// primaryMacroSpillLeaves bounds how many leaves one macro split re-encodes.
// Each moved leaf frees one local identity, so the fixed cost of the commit is
// paid once per this many later splits while the rewrite stays independent of
// tablet cardinality.
const primaryMacroSpillLeaves = 128

// structuralSplitPrimaryMacroTablet creates one right sibling and moves up to
// primaryMacroSpillLeaves trailing leaves into it.
func (c *Table) structuralSplitPrimaryMacroTablet(
	state *fileStoreState,
	path *filePrimaryMutationPath,
	current []structuralLeaf,
) error {
	spillLeaves := max(2, min(len(current)/2, primaryMacroSpillLeaves))
	for spillLeaves > 2 && c.structuralTxExceedsBudget(
		spillLeaves, spillLeaves, 2*(storeio.SegmentedTabletRouterMaxPages+2),
	) {
		spillLeaves /= 2
	}
	if state == nil || path == nil || len(current) < spillLeaves+1 ||
		c.primaryNextTabletID >= storeio.TabletLocalIdentityTabletCount {
		c.primaryMacroSplitRequired.Add(1)
		return ErrPrimaryMacroSplitRequired
	}
	newTabletID := c.primaryNextTabletID
	moveAt := len(current) - spillLeaves
	floor := bytes.Clone(current[moveAt].fence)
	if len(floor) == 0 {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	generation := state.root.Generation + 1
	return c.commitPrimaryStructural(
		state, path, structuralMacroSplit,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
			*primaryLocalizedLeafSplit, error,
		) {
			left := make(
				[]storeio.SegmentedTabletRouterLeaf, 0, moveAt,
			)
			for at := 0; at < moveAt; at++ {
				left = append(left, storeio.SegmentedTabletRouterLeaf{
					LocalID: current[at].localID, Fence: current[at].fence,
					Ref: current[at].ref, Zone: current[at].zone,
				})
			}
			right := make(
				[]storeio.SegmentedTabletRouterLeaf, 0, spillLeaves,
			)
			retired := make([]storeio.PageRef, 0, spillLeaves)
			removedBuckets := make([]storeio.BucketID, 0, spillLeaves)
			for rank := 0; rank < spillLeaves; rank++ {
				source := current[moveAt+rank]
				lease, err := c.cache.Acquire(source.ref)
				if err != nil {
					return nil, nil, nil, err
				}
				stripe, ok := lease.CompactPrimaryStripe(c.storeID, source.bucket)
				if !ok {
					lease.Release()
					return nil, nil, nil, storeio.ErrCommonPrimaryLeafCorrupt
				}
				rows, renderErr := stripe.RenderRecordsWithScratch(
					c.primaryLeafMutationScratch,
				)
				if renderErr != nil {
					lease.Release()
					return nil, nil, nil, renderErr
				}
				bucketU, bucketOK := storeio.MakeTabletLocalIdentityBucket(
					newTabletID, uint32(rank),
				)
				if !bucketOK {
					lease.Release()
					return nil, nil, nil, ErrPrimaryMacroSplitRequired
				}
				ref, encodeErr := c.encodeStructuralLeaf(
					tx, generation, storeio.BucketID(bucketU), rows,
				)
				if encodeErr == nil && c.primaryExactActive() {
					// The source bucket vanishes with its rows relocated:
					// capture its pre-move contribution for the retraction
					// records before releasing the lease.
					encodeErr = c.captureStructuralOldLocked(
						source.bucket, lease.Page(),
						storeio.CommonPrimaryLeafBounds{
							FileEnd:           tx.FileEnd(),
							NextLogicalID:     tx.NextLogicalID(),
							AllocationQuantum: uint32(c.options.PageSize),
						},
					)
				}
				lease.Release()
				if encodeErr != nil {
					return nil, nil, nil, encodeErr
				}
				var leafFloor []byte
				if rank != 0 {
					leafFloor = source.fence
				}
				right = append(right, storeio.SegmentedTabletRouterLeaf{
					LocalID: uint16(rank), Fence: leafFloor,
					Ref: ref, Zone: source.zone,
				})
				retired = append(retired, source.ref)
				removedBuckets = append(removedBuckets, source.bucket)
			}
			if c.primaryExactActive() {
				c.structuralExactOldReady = true
			}
			c.structuralRepairPostingsHook(removedBuckets)
			return left, retired, &primaryLocalizedLeafSplit{
				macro: &primaryMacroTabletSplit{
					tabletID: newTabletID, floor: floor, leaves: right,
				},
			}, nil
		},
	)
}

// structuralRemoveEmptyPrimaryLeaf removes the routed leaf after its last row
// was deleted. Non-empty leaf compaction is handled by the unified fold/repack
// planner, which sees the canonical encoded size for the whole dirty leaf.
func (c *Table) structuralRemoveEmptyPrimaryLeaf(keyBytes []byte) error {
	empty, err := c.primaryLeafEmpty(keyBytes)
	if err != nil {
		return fmt.Errorf("inspect primary leaf: %w", err)
	}
	if !empty {
		return nil
	}
	if err := c.flushPendingForStructural(); err != nil {
		return fmt.Errorf("flush before empty-leaf reclaim: %w", err)
	}
	state := c.state.Load()
	if state == nil {
		return ErrClosed
	}
	route, err := c.currentPrimaryResidentRoute(state, keyBytes)
	if err != nil {
		return err
	}
	var path filePrimaryMutationPath
	if err := c.acquirePrimaryRoutingPath(
		&path, state, keyBytes, route,
	); err != nil {
		return fmt.Errorf("acquire empty-leaf path: %w", err)
	}
	defer path.Release()
	current, err := c.enumeratePathTabletLeaves(&path)
	if err != nil {
		return fmt.Errorf("enumerate empty-leaf tablet: %w", err)
	}
	sourceIndex := structuralIndexOfBucket(current, route.Bucket)
	if sourceIndex < 0 {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		path.leafLease.Header(), path.leafLease.Payload(), c.storeID, route.Bucket,
	)
	if !ok {
		return storeio.ErrCommonPrimaryLeafCorrupt
	}
	if stripe.Len() != 0 || len(current) <= 1 {
		return nil
	}
	if err := c.commitRemoveEmptyLeaf(
		state, &path, route, current, sourceIndex,
	); err != nil {
		return fmt.Errorf("remove empty primary leaf: %w", err)
	}
	c.removePrimaryEmptyLeaf()
	return nil
}

// primaryLeafEmpty checks the resident compact image plus its pending overlay
// without flushing. Most deletes leave a non-empty leaf and stop here.
func (c *Table) primaryLeafEmpty(keyBytes []byte) (bool, error) {
	logical, valid := c.writerLogicalView()
	if !valid {
		return false, storeio.ErrGenerationOrder
	}
	if logical.state == nil {
		return false, ErrClosed
	}
	state := logical.planningState()
	route, err := c.currentPrimaryResidentRoute(&state, keyBytes)
	if err != nil {
		return false, nil
	}
	lease, err := c.primaryRouter.Load().AcquireLeaf(c.cache, route)
	if err != nil {
		return false, err
	}
	view, ok := lease.CompactPrimaryStripe(c.storeID, route.Bucket)
	if !ok {
		lease.Release()
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	sealedRows := view.Len()
	lease.Release()
	_, rowDelta := c.overlay().pendingBucketDeltas(route.Bucket)
	live := sealedRows + rowDelta
	if live < 0 {
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	return live == 0, nil
}

// commitRemoveEmptyLeaf drops an empty leaf from the tablet, moving no rows and
// freeing its local ID. The new leftmost leaf inherits the empty tablet floor.
func (c *Table) commitRemoveEmptyLeaf(
	state *fileStoreState,
	path *filePrimaryMutationPath,
	resident storeio.ResidentPrimaryRoute,
	current []structuralLeaf,
	sourceIndex int,
) error {
	return c.commitPrimaryStructural(
		state, path, structuralEmptyReclaim,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
			*primaryLocalizedLeafSplit, error,
		) {
			// The emptied bucket vanishes; drop its (already empty) postings.
			c.structuralRepairPostingsHook(
				[]storeio.BucketID{current[sourceIndex].bucket},
			)
			if path.anchor.Count() > 1 {
				return nil, []storeio.PageRef{current[sourceIndex].ref},
					&primaryLocalizedLeafSplit{
						remove: true, resident: resident, route: path.leafRoute,
					}, nil
			}
			final := make(
				[]storeio.SegmentedTabletRouterLeaf, 0, len(current)-1,
			)
			for i := range current {
				if i == sourceIndex {
					continue
				}
				fence := current[i].fence
				if len(final) == 0 {
					fence = nil
				}
				final = append(final, storeio.SegmentedTabletRouterLeaf{
					LocalID: current[i].localID, Fence: fence,
					Ref: current[i].ref, Zone: current[i].zone,
				})
			}
			return final, []storeio.PageRef{current[sourceIndex].ref}, nil, nil
		},
	)
}

// putPrimaryWithSplit is the primary Put entry point. It attempts the ordinary
// mutation and, when the routed leaf is full, performs the bounded split
// structural transaction and retries. A lexical-median split makes room, so the
// retry succeeds; the small bound guards against a pathological placement loop.
func (c *Table) putPrimaryWithSplit(
	key []byte, src []byte,
) (created bool, err error) {
	var pendingSplitFence bool
	var retrySynced bool
	defer func() {
		if !pendingSplitFence {
			return
		}
		if fenceErr := c.finishPendingSplitFence(retrySynced); fenceErr != nil {
			err = errors.Join(err, fenceErr)
		}
	}()
	for attempt := 0; ; attempt++ {
		syncsBefore := uint64(0)
		if pendingSplitFence {
			syncsBefore = c.journalStrictSyncs.Load()
		}
		created, err = c.putPrimary(key, src)
		if pendingSplitFence && err == nil && c.journalStrictSyncs.Load() > syncsBefore {
			retrySynced = true
		}
		if !errors.Is(err, ErrPrimaryLeafSplitRequired) {
			if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
				return created, fmt.Errorf(
					"put primary attempt %d without split signal: %w", attempt, err,
				)
			}
			return created, err
		}
		if attempt >= primaryStructuralRetryLimit {
			return false, err
		}
		if pendingSplitFence {
			if fenceErr := c.finishPendingSplitFence(false); fenceErr != nil {
				return false, errors.Join(err, fenceErr)
			}
			pendingSplitFence = false
			retrySynced = false
		}
		orderHeader := c.syncJournalLane() && !c.journalBypass && c.journalPowerSafe
		ordered, splitErr := c.splitPrimaryLeafForKeyOrderHeader(key, orderHeader)
		if ordered {
			pendingSplitFence = true
		}
		if splitErr != nil {
			return false, errors.Join(
				err, fmt.Errorf("split primary after attempt %d: %w", attempt, splitErr),
			)
		}
	}
}

func (c *Table) finishPendingSplitFence(synced bool) error {
	c.writer.Lock()
	defer c.writer.Unlock()
	generation := c.pendingSplitFence
	if generation == 0 {
		return nil
	}
	c.pendingSplitFence = 0
	if c.PersistenceError() != nil {
		return nil
	}
	if !synced && c.journal != nil {
		if err := c.journal.Sync(true); err != nil {
			return c.poisonJournal(err)
		}
	}
	if err := c.punchNewPhysicalGenerationLocked(generation); err != nil {
		return err
	}
	return c.truncateTailIfSafeLocked()
}

// splitPrimaryLeafForKey runs one split structural transaction for the leaf
// routed by key under the single-writer lock, waiting for durability when
// synchronous.
func (c *Table) splitPrimaryLeafForKey(key []byte) (err error) {
	_, err = c.splitPrimaryLeafForKeyOrderHeader(key, false)
	return err
}

func (c *Table) splitPrimaryLeafForKeyOrderHeader(key []byte, orderHeader bool) (ordered bool, err error) {
	c.writer.Lock()
	var generation uint64
	defer func() {
		// The journal-backed sync lane makes no chain-fence acknowledgement: a
		// structural rewrite changes no logical key/value, so recovery
		// reconstructs it by replaying the triggering Put/Delete through the
		// ordinary mutation path. A synchronous store without an open journal
		// still waits on the root fence.
		wait := generation != 0 && c.chainFenceSync()
		if wait {
			c.durabilityWait.Add(1)
		}
		c.writer.Unlock()
		if wait {
			err = errors.Join(err, c.waitPublished(generation))
			c.durabilityWait.Done()
		}
	}()
	if c.closed {
		return false, ErrClosed
	}
	if failure := c.PersistenceError(); failure != nil {
		return false, failure
	}
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return false, ErrClosed
	}
	before := state.root.Generation
	prevOrder := c.orderSplitHeader
	if orderHeader {
		c.orderSplitHeader = true
	}
	// key is borrowed for the call; structuralSplitPrimaryLeaf copies it where
	// it persists, so pass it directly with no scratch round-trip.
	splitErr := c.structuralSplitPrimaryLeaf(key)
	c.orderSplitHeader = prevOrder
	ordered = c.pendingSplitFence != 0
	if splitErr != nil {
		return ordered, splitErr
	}
	if after := c.state.Load(); after != nil && after.root.Generation > before {
		generation = after.root.Generation
	}
	return ordered, nil
}

// deletePrimaryWithEmptyReclaim is the primary Delete entry point. When the
// routed compact stripe exceeds the raw mutation envelope (e.g. > 256 rows on
// an unindexed direct or routed leaf), it performs the bounded split structural
// transaction and retries. After a successful delete empties a leaf, it
// best-effort removes that leaf without affecting the already-published delete
// if structural cleanup fails.
func (c *Table) deletePrimaryWithEmptyReclaim(
	key []byte,
) (deleted bool, err error) {
	for attempt := 0; ; attempt++ {
		deleted, err = c.deletePrimary(key)
		if !errors.Is(err, ErrPrimaryLeafSplitRequired) {
			if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
				return deleted, fmt.Errorf(
					"delete primary attempt %d without split signal: %w", attempt, err,
				)
			}
			break
		}
		if attempt >= primaryStructuralRetryLimit {
			return false, err
		}
		if splitErr := c.splitPrimaryLeafForKey(key); splitErr != nil {
			return false, errors.Join(
				err, fmt.Errorf("split primary before delete after attempt %d: %w", attempt, splitErr),
			)
		}
	}
	if err != nil || !deleted {
		return deleted, err
	}
	// VCS1 Delete marks the resident route before returning when its pending
	// row count reaches zero. Healthy fixed-live-set churn therefore avoids a
	// second writer-lock acquisition, route lookup, and leaf admission entirely;
	// only eager empty-leaf removal pays post-delete structural hygiene.
	if c.primaryEmptyLeaves.Load() == 0 {
		return true, nil
	}
	_ = c.removeEmptyPrimaryLeafForKey(key)
	return deleted, nil
}

// removeEmptyPrimaryLeafForKey removes the leaf routed by key under the
// single-writer lock, waiting for durability when synchronous.
func (c *Table) removeEmptyPrimaryLeafForKey(key []byte) (err error) {
	c.writer.Lock()
	var generation uint64
	defer func() {
		// The journal-backed sync lane makes no chain-fence acknowledgement: a
		// structural rewrite changes no logical key/value, so recovery
		// reconstructs it by replaying the triggering Put/Delete through the
		// ordinary mutation path. A synchronous store without an open journal
		// still waits on the root fence.
		wait := generation != 0 && c.chainFenceSync()
		if wait {
			c.durabilityWait.Add(1)
		}
		c.writer.Unlock()
		if wait {
			err = errors.Join(err, c.waitPublished(generation))
			c.durabilityWait.Done()
		}
	}()
	if c.closed {
		return ErrClosed
	}
	if failure := c.PersistenceError(); failure != nil {
		return failure
	}
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return ErrClosed
	}
	before := state.root.Generation
	// key is borrowed for the call; structuralRemoveEmptyPrimaryLeaf copies it
	// where it persists, so pass it directly.
	if err := c.structuralRemoveEmptyPrimaryLeaf(key); err != nil {
		return err
	}
	if after := c.state.Load(); after != nil && after.root.Generation > before {
		generation = after.root.Generation
	}
	return nil
}

// primaryLeafIsUnderfilled reports whether a non-empty compact leaf that just
// shrank from deletes is below 37.5% payload utilization in the smallest (4 KiB)
// extent class, so two adjacent underfilled leaves combine into one <=75%-full
// 4 KiB leaf and strictly save physical space.
func primaryLeafIsUnderfilled(rows, payloadBytes, extentBytes int) bool {
	if rows <= 0 || extentBytes <= 0 || extentBytes > primaryLeafMergeMaxExtent {
		return false
	}
	return payloadBytes*8 <= extentBytes*3
}

// reclaimEmptyPrimaryLeavesLocked removes up to
// primaryLeafEmptyReclaimBudgetPerFold leaves that became empty during the
// preceding batch or overlay fold. Best-effort: a skipped or failed removal
// leaves the already-durable fold intact.
func (c *Table) reclaimEmptyPrimaryLeavesLocked() {
	count := c.primaryEmptyCount
	c.primaryEmptyCount = 0
	if count == 0 || c.closed || c.isColumnar() {
		return
	}
	prev := c.primaryStructuralActive
	c.primaryStructuralActive = true
	defer func() { c.primaryStructuralActive = prev }()
	for i := 0; i < count; i++ {
		key := c.primaryEmptyKeys[i]
		if len(key) == 0 {
			continue
		}
		_ = c.structuralRemoveEmptyPrimaryLeaf(key)
	}
}

func (c *Table) recordUnderfilledPrimaryLeafLocked(key []byte) {
	if len(key) == 0 || c.primaryUnderfilledCount >= primaryLeafMergeBudgetPerFold {
		return
	}
	slot := c.primaryUnderfilledCount
	c.primaryUnderfilledKeys[slot] = append(c.primaryUnderfilledKeys[slot][:0], key...)
	c.primaryUnderfilledCount++
}

// mergeUnderfilledPrimaryLeavesLocked performs at most
// primaryLeafMergeBudgetPerFold opportunistic inline sibling merges for leaves
// that just shrank below the underfill threshold during the preceding fold.
// Errors are best-effort: a skipped or failed merge leaves the already-durable
// fold intact.
func (c *Table) mergeUnderfilledPrimaryLeavesLocked() {
	count := c.primaryUnderfilledCount
	c.primaryUnderfilledCount = 0
	if count == 0 || c.closed || c.isColumnar() {
		return
	}
	if state := c.state.Load(); state != nil && state.root.IndexCount != 0 {
		// On indexed tables, every structural leaf merge re-encodes
		// and fsyncs all secondary exact indexes. Compact leaves already
		// shrink their physical extent class dynamically on rewrite, so
		// skip non-empty sibling merges here to avoid multi-index rebuild
		// stalls during delete churn.
		return
	}
	prev := c.primaryStructuralActive
	c.primaryStructuralActive = true
	defer func() { c.primaryStructuralActive = prev }()
	for i := 0; i < count; i++ {
		key := c.primaryUnderfilledKeys[i]
		if len(key) == 0 {
			continue
		}
		_, _ = c.structuralMergeUnderfilledPrimaryLeaf(key)
	}
}

// structuralMergeUnderfilledPrimaryLeaf merges the underfilled leaf routed by
// keyBytes with its smaller adjacent sibling in the same tablet when the
// combined rows fit cleanly into one leaf with strictly smaller physical extent
// than the two separate leaves. The caller holds writer and has already
// materialized and flushed the overlay.
func (c *Table) structuralMergeUnderfilledPrimaryLeaf(
	keyBytes []byte,
) (bool, error) {
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return false, ErrClosed
	}
	route, err := c.currentPrimaryResidentRoute(state, keyBytes)
	if err != nil {
		return false, nil
	}
	var path filePrimaryMutationPath
	if err := c.acquirePrimaryRoutingPath(
		&path, state, keyBytes, route,
	); err != nil {
		return false, err
	}
	defer path.Release()
	current, err := c.enumeratePathTabletLeaves(&path)
	if err != nil {
		return false, err
	}
	if len(current) < 2 {
		return false, nil
	}
	sourceIndex := structuralIndexOfBucket(current, route.Bucket)
	if sourceIndex < 0 {
		return false, storeio.ErrSegmentedTabletRouterCorrupt
	}

	// Pick the smaller adjacent sibling in the same tablet.
	leftIdx, rightIdx := -1, -1
	if sourceIndex > 0 && sourceIndex+1 < len(current) {
		if current[sourceIndex-1].ref.Length <= current[sourceIndex+1].ref.Length {
			leftIdx, rightIdx = sourceIndex-1, sourceIndex
		} else {
			leftIdx, rightIdx = sourceIndex, sourceIndex+1
		}
	} else if sourceIndex > 0 {
		leftIdx, rightIdx = sourceIndex-1, sourceIndex
	} else {
		leftIdx, rightIdx = sourceIndex, sourceIndex+1
	}

	left := current[leftIdx]
	right := current[rightIdx]
	leftLease, err := c.cache.Acquire(left.ref)
	if err != nil {
		return false, err
	}
	defer leftLease.Release()
	rightLease, err := c.cache.Acquire(right.ref)
	if err != nil {
		return false, err
	}
	defer rightLease.Release()

	leftStripe, leftOK := leftLease.CompactPrimaryStripe(c.storeID, left.bucket)
	rightStripe, rightOK := rightLease.CompactPrimaryStripe(c.storeID, right.bucket)
	if !leftOK || !rightOK {
		return false, nil
	}
	leftRowsCount := leftStripe.Len()
	rightRowsCount := rightStripe.Len()
	if leftRowsCount == 0 || rightRowsCount == 0 ||
		leftRowsCount+rightRowsCount > storeio.CommonPrimaryLeafWideSlots {
		return false, nil
	}
	leftPayload := int(leftLease.Header().PayloadLength)
	rightPayload := int(rightLease.Header().PayloadLength)
	if !primaryLeafIsUnderfilled(leftRowsCount, leftPayload, int(left.ref.Length)) &&
		!primaryLeafIsUnderfilled(rightRowsCount, rightPayload, int(right.ref.Length)) {
		return false, nil
	}
	// Combined payload must stay comfortably below the max leaf extent (< 75%)
	// so we never merge two leaves only to trigger an immediate split.
	if leftPayload+rightPayload > (storeio.CommonPrimaryLeafMaxExtentBytes*3)/4 {
		return false, nil
	}

	generation := state.root.Generation + 1
	commitErr := c.commitPrimaryStructural(
		state, &path, structuralMerge,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
			*primaryLocalizedLeafSplit, error,
		) {
			if c.primaryExactActive() {
				if err := c.captureStructuralOldLocked(
					left.bucket, leftLease.Page(),
					storeio.CommonPrimaryLeafBounds{
						FileEnd:           tx.FileEnd(),
						NextLogicalID:     tx.NextLogicalID(),
						AllocationQuantum: uint32(c.options.PageSize),
					},
				); err != nil {
					return nil, nil, nil, err
				}
				c.structuralExactOldReady = true
				c.structuralRepairPostingsHook([]storeio.BucketID{right.bucket})
			}

			leftRows, renderErr := leftStripe.RenderRecordsWithScratch(
				c.primaryLeafMutationScratch,
			)
			if renderErr != nil {
				return nil, nil, nil, renderErr
			}
			// Copy leftRows' keys and inline values out of c.primaryLeafMutationScratch
			// before reusing the scratch to render rightStripe.
			leftBytes := 0
			for i := range leftRows {
				leftBytes += len(leftRows[i].Key)
				if !leftRows[i].Value.IsOverflow() {
					leftBytes += len(leftRows[i].Value.Inline)
				}
			}
			leftArena := make([]byte, 0, leftBytes)
			mergedRows := make(
				[]storeio.CommonPrimaryLeafRecord, 0, leftRowsCount+rightRowsCount,
			)
			for i := range leftRows {
				rec := leftRows[i]
				kStart := len(leftArena)
				leftArena = append(leftArena, rec.Key...)
				rec.Key = leftArena[kStart:len(leftArena):len(leftArena)]
				if !rec.Value.IsOverflow() {
					vStart := len(leftArena)
					leftArena = append(leftArena, rec.Value.Inline...)
					rec.Value.Inline = leftArena[vStart:len(leftArena):len(leftArena)]
				}
				mergedRows = append(mergedRows, rec)
			}
			rightRows, renderErr := rightStripe.RenderRecordsWithScratch(
				c.primaryLeafMutationScratch,
			)
			if renderErr != nil {
				return nil, nil, nil, renderErr
			}
			mergedRows = append(mergedRows, rightRows...)

			mergedRef, encErr := c.encodeStructuralLeaf(
				tx, generation, left.bucket, mergedRows,
			)
			if encErr != nil {
				if errors.Is(encErr, storeio.ErrCommonPrimaryLeafFull) {
					return nil, nil, nil, errPrimaryLeafMergeAborted
				}
				return nil, nil, nil, encErr
			}
			// Only commit the merge when it strictly saves physical extent bytes.
			if uint64(mergedRef.Length) >= uint64(left.ref.Length)+uint64(right.ref.Length) {
				return nil, nil, nil, errPrimaryLeafMergeAborted
			}

			final := make(
				[]storeio.SegmentedTabletRouterLeaf, 0, len(current)-1,
			)
			for at := range current {
				if at == rightIdx {
					continue
				}
				ref := current[at].ref
				if at == leftIdx {
					ref = mergedRef
				}
				final = append(final, storeio.SegmentedTabletRouterLeaf{
					LocalID: current[at].localID, Fence: current[at].fence,
					Ref: ref, Zone: current[at].zone,
				})
			}
			return final, []storeio.PageRef{left.ref, right.ref}, nil, nil
		},
	)
	if errors.Is(commitErr, errPrimaryLeafMergeAborted) {
		return false, nil
	}
	if commitErr != nil {
		return false, commitErr
	}
	return true, nil
}

// Keep a small window of replaced pages warm for the newest snapshot.
// Intermediate writes still shed clean frames immediately. Older snapshots
// can reload from disk under the normal extent retirement rules.
func (c *Table) trimColumnarFrames(keepPrevious bool) {
	durable := c.committer.DurableGeneration()
	var keep []storeio.PageRef
	if pub := c.columnarCuts.Load(); pub != nil && keepPrevious {
		for i, ref := range pub.retained {
			if ref.Generation == 0 {
				break
			}
			c.cache.Invalidate(ref)
			pub.retained[i] = storeio.PageRef{}
		}
		keep = pub.retained[:0]
	}
	for _, ref := range c.retireRefScratch {
		if ref.Generation > durable {
			continue
		}
		if len(keep) < cap(keep) {
			keep = append(keep, ref)
			continue
		}
		c.cache.Invalidate(ref)
	}
}
