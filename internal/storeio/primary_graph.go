package storeio

import (
	"bytes"
	"fmt"
	"unsafe"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// PrimaryGraphRecord is one immutable key/value row supplied to
// BuildPrimaryGraph. Both strings are zero-copy immutable views borrowed until
// the builder returns; their compact headers bound bulk-planning allocation.
type PrimaryGraphRecord struct {
	Key   string
	Value string
}

// BorrowPrimaryGraphRecord forms one immutable, allocation-free descriptor.
// The caller must keep key/value live and unchanged through graph construction.
func BorrowPrimaryGraphRecord(key, value []byte) PrimaryGraphRecord {
	return PrimaryGraphRecord{Key: byteview.String(key), Value: byteview.String(value)}
}

func (r PrimaryGraphRecord) keyBytes() []byte   { return byteview.Bytes(r.Key) }
func (r PrimaryGraphRecord) valueBytes() []byte { return byteview.Bytes(r.Value) }

// PrimaryGraphPlacement is the posting-stable location assigned to one input
// record by the bottom-up builder: the leaf's stable BucketID and the row's
// stable slot within it (see VisitPrimaryLeafPostingRows for the per-class slot
// model). Exact-index posting tiles are keyed by this placement.
type PrimaryGraphPlacement struct {
	Bucket BucketID
	Slot   uint8
}

type primaryLeafPlan struct {
	first int
	last  int
	class CommonPrimaryLeafClass
	// payload is the exact validated compact stripe produced while selecting
	// extent. Small payloads are retained to prevent graph construction from
	// parsing and encoding the same immutable rows a second time; large ones
	// are rebuilt directly from the source descriptors without another copy.
	payload []byte
	// extent is the planner-selected physical page size.
	extent int
}

// The adaptive retention ceiling preserves the established CPU/memory balance:
// retain an encoded payload only while it costs no more than the mutation-row
// representation the direct graph path replaced. It is intentionally
// architecture-sized rather than an on-disk format constant.
const primaryLeafPlanRecordBytes = int(unsafe.Sizeof(CommonPrimaryLeafRecord{}))

// PrimaryGraphPlan is one immutable, exact compact-leaf plan shared by bulk
// reservation, optional exact-index sizing, and graph construction. It borrows
// records and their byte slices until the build finishes; callers must not
// mutate them. Reusing the plan prevents each phase from re-encoding every
// candidate leaf solely to rediscover identical boundaries.
type PrimaryGraphPlan struct {
	storeID   [16]byte
	records   []PrimaryGraphRecord
	leaves    []primaryLeafPlan
	pages     int
	placed    bool
	summaries []vibejson.CompiledPointer
}

// PlanPrimaryGraph computes exact compact leaf boundaries and total graph page
// count. placed selects <=256-row leaves with stable uint8 posting slots for an
// exact secondary index; false permits the 4,096-row unindexed scan layout.
func PlanPrimaryGraph(
	storeID [16]byte,
	records []PrimaryGraphRecord,
	placed bool,
) (PrimaryGraphPlan, error) {
	return planPrimaryGraph(
		storeID, records, placed, CommonPrimaryLeafMaxExtentBytes, nil,
	)
}

// PlanPrimaryGraphSummarized is PlanPrimaryGraph with compact stripe min/max
// paths in canonical catalog order. The plan owns a copy of the compiled
// pointers so its retained payloads and any later rebuild use one definition.
func PlanPrimaryGraphSummarized(
	storeID [16]byte,
	records []PrimaryGraphRecord,
	placed bool,
	summaries []vibejson.CompiledPointer,
) (PrimaryGraphPlan, error) {
	return planPrimaryGraph(
		storeID, records, placed, CommonPrimaryLeafMaxExtentBytes, summaries,
	)
}

func planPrimaryGraph(
	storeID [16]byte,
	records []PrimaryGraphRecord,
	placed bool,
	maxExtent int,
	summaries []vibejson.CompiledPointer,
) (PrimaryGraphPlan, error) {
	if err := validatePrimaryGraphRecords(storeID, records); err != nil {
		return PrimaryGraphPlan{}, err
	}
	maxRows := CompactPrimaryStripeMaxRows
	if placed {
		maxRows = CommonPrimaryLeafWideSlots
	}
	leaves, err := planCompactPrimaryLeavesSummarized(
		storeID, records, maxRows, maxExtent, summaries,
	)
	if err != nil {
		return PrimaryGraphPlan{}, err
	}
	if len(leaves) == 1 && leaves[0].extent <= DirectPrimaryLeafMaxBytes &&
		len(records) <= directPrimaryLeafMaxBulkRecords {
		return PrimaryGraphPlan{
			storeID:   storeID,
			records:   records,
			leaves:    leaves,
			summaries: summaries,
			pages:     1,
			placed:    placed,
		}, nil
	}
	pages, err := primaryGraphPageCountForLeaves(len(leaves))
	if err != nil {
		return PrimaryGraphPlan{}, err
	}
	// Row-count sizing is a lower bound for anchor pages. Qualify the exact
	// compressed fence layout before reserving the build transaction.
	for first := 0; first < len(leaves); first += TabletLocalIdentityLocalCount {
		last := min(first+TabletLocalIdentityLocalCount, len(leaves))
		routerLeaves := make([]SegmentedTabletRouterLeaf, last-first)
		for rank := range routerLeaves {
			routerLeaves[rank].LocalID = uint16(rank)
			if rank == 0 {
				continue
			}
			left := records[leaves[first+rank-1].last-1].Key
			right := records[leaves[first+rank].first].Key
			fence, err := ShortestPrimaryFence(make([]byte, len(right)), []byte(left), []byte(right))
			if err != nil {
				return PrimaryGraphPlan{}, err
			}
			routerLeaves[rank].Fence = fence
		}
		_, count, err := PlanSegmentedTabletRouterAnchors(routerLeaves)
		if err != nil {
			return PrimaryGraphPlan{}, err
		}
		pages += count - (len(routerLeaves)+SegmentedTabletRouterRowsPerPage-1)/SegmentedTabletRouterRowsPerPage
	}
	return PrimaryGraphPlan{
		storeID: storeID, records: records, leaves: leaves,
		pages: pages, placed: placed,
		summaries: append([]vibejson.CompiledPointer(nil), summaries...),
	}, nil
}

// PageCount is the exact number of transaction pages Build will stage.
func (p *PrimaryGraphPlan) PageCount() int {
	if p == nil {
		return 0
	}
	return p.pages
}

// LeafSpans returns the planned ordered leaves for exact-index sizing.
func (p *PrimaryGraphPlan) LeafSpans() ([]PrimaryGraphLeafSpan, error) {
	if p == nil || !p.placed || len(p.leaves) == 0 {
		return nil, fmt.Errorf("%w: primary graph span plan", ErrInvalidWrite)
	}
	spans := make([]PrimaryGraphLeafSpan, len(p.leaves))
	for rank := range p.leaves {
		tabletID := uint32(rank / TabletLocalIdentityLocalCount)
		localID := uint32(rank % TabletLocalIdentityLocalCount)
		bucket, ok := MakeTabletLocalIdentityBucket(tabletID, localID)
		if !ok {
			return nil, fmt.Errorf("%w: primary leaf identity", ErrInvalidWrite)
		}
		spans[rank] = PrimaryGraphLeafSpan{
			Bucket: BucketID(bucket), First: p.leaves[rank].first,
			Last: p.leaves[rank].last, Ordinal: true,
		}
	}
	return spans, nil
}

type primaryBuiltLeaf struct {
	firstKey []byte
	lastKey  []byte
	ref      PageRef
}

type primaryCatalogChild struct {
	floor []byte
	id    uint32
	ref   PageRef
}

// ShortestPrimaryFence returns the shortest prefix of rightMin that is
// strictly greater than leftMax. The caller owns dst and the result aliases it.
func ShortestPrimaryFence(dst, leftMax, rightMin []byte) ([]byte, error) {
	if bytes.Compare(leftMax, rightMin) >= 0 {
		return nil, fmt.Errorf("%w: overlapping primary ranges", ErrInvalidWrite)
	}
	common := 0
	for common < len(leftMax) && common < len(rightMin) &&
		leftMax[common] == rightMin[common] {
		common++
	}
	length := common + 1
	if length > len(rightMin) || len(dst) < length {
		return nil, fmt.Errorf("%w: primary fence destination", ErrInvalidWrite)
	}
	copy(dst, rightMin[:length])
	return dst[:length], nil
}

// BuildPrimaryGraph deterministically stages one complete ordered primary
// graph in tx. Records must be strictly bytewise lexical and contain inline
// non-empty values. Every leaf uses the compact stripe grammar.
//
// The function stages leaves, segmented tablet pages, and catalog levels in
// bottom-up order. It does not publish tx or modify a StateRoot; the returned
// PagePrimaryCatalog reference is suitable for StateRoot.PrimaryRoot.
func BuildPrimaryGraph(
	tx *WriteTransaction,
	records []PrimaryGraphRecord,
) (PageRef, error) {
	return buildPrimaryGraphPlaced(tx, records, nil)
}

// BuildPrimaryGraphPlaced is BuildPrimaryGraph with caller-owned placement
// output: placements must have exactly one element per input record, and each
// receives the posting-stable location the builder assigned that row. It is the
// entry the ordered-primary exact-index build uses to key posting tiles.

// EmptyPrimaryGraphPageCount is the exact number of transaction pages
// BuildEmptyPrimaryGraph stages: one direct empty leaf (4 KiB). A creation
// transaction reserves this plus its exact-index root when configured.
const (
	EmptyPrimaryGraphPageCount = 1
	// DirectPrimaryLeafMaxBytes is the maximum single-leaf extent size that
	// stays published directly in StateRoot.PrimaryRoot without allocating a
	// GlobalTabletCatalog + TabletRouter hierarchy. Keeping small/empty stores
	// (<= 8 KiB leaf) direct keeps total disk footprint at 12-24 KiB even mid-COW;
	// growing past 8 KiB or splitting to >= 2 leaves promotes seamlessly to a
	// full GlobalTabletCatalog.
	DirectPrimaryLeafMaxBytes       = 8 << 10
	directPrimaryLeafMaxBulkRecords = 256
)

// BuildEmptyPrimaryGraphSummarized stages a valid ordered primary graph that
// holds no documents as a single direct 4 KiB PagePrimaryLeaf (tablet 0,
// local 0) spanning the entire key range, with the compact summary catalog
// already embedded. The returned PagePrimaryLeaf reference is suitable for
// StateRoot.PrimaryRoot; once a table grows past one leaf, structural
// splits promote it seamlessly to a full GlobalTabletCatalog.
func BuildEmptyPrimaryGraphSummarized(
	tx *WriteTransaction,
	summaries []vibejson.CompiledPointer,
) (PageRef, error) {
	if tx == nil || !tx.active || tx.options.PageSize != physicalPageQuantum ||
		tx.options.StoreID == ([16]byte{}) || tx.options.Generation == 0 ||
		tx.nextID < PrimaryFirstDynamicLogicalID {
		return PageRef{}, fmt.Errorf("%w: empty primary graph transaction", ErrInvalidWrite)
	}
	bucket, ok := MakeTabletLocalIdentityBucket(0, 0)
	logicalID, logicalOK := CommonPrimaryLeafLogicalID(BucketID(bucket))
	if !ok || !logicalOK {
		return PageRef{}, fmt.Errorf("%w: empty primary leaf identity", ErrInvalidWrite)
	}
	page, err := tx.Allocate(
		PagePrimaryLeaf, CommonPrimaryLeafNarrowBytes, logicalID,
	)
	if err != nil {
		return PageRef{}, err
	}
	builder := NewUnifiedPrimaryLeafBuilder()
	if err := builder.SetCompactPrimarySummaries(summaries); err != nil {
		return PageRef{}, err
	}
	if _, err := EncodeCompactPrimaryStripe(
		page.Bytes(),
		CommonPrimaryLeafHeader{
			StoreID: tx.options.StoreID, Generation: tx.options.Generation,
			Bucket: BucketID(bucket), PageSize: CommonPrimaryLeafNarrowBytes,
		},
		nil,
		builder,
	); err != nil {
		return PageRef{}, err
	}
	if err := page.Stage(); err != nil {
		return PageRef{}, err
	}
	return page.Ref(), nil
}

// PromotePrimaryLeavesToCatalog builds a canonical single-tablet
// GlobalTabletCatalog (anchor pages + locator + tablet root + catalog leaf +
// catalog root) wrapping already-staged tablet-0 leaves. Callers use it when a
// direct-leaf PrimaryRoot splits into >= 2 leaves.
func PromotePrimaryLeavesToCatalog(
	tx *WriteTransaction,
	leaves []SegmentedTabletRouterLeaf,
) (PageRef, error) {
	if tx == nil || !tx.active || tx.options.PageSize != physicalPageQuantum ||
		tx.options.StoreID == ([16]byte{}) || tx.options.Generation == 0 ||
		tx.nextID < PrimaryFirstDynamicLogicalID ||
		len(leaves) < 1 || len(leaves) > TabletLocalIdentityLocalCount {
		return PageRef{}, fmt.Errorf("%w: promote primary leaves to catalog", ErrInvalidWrite)
	}
	sink := transactionPrimaryGraphSink{tx: tx}
	const tabletID = uint32(0)
	_, anchorPagesCount, err := PlanSegmentedTabletRouterAnchors(leaves)
	if err != nil {
		return PageRef{}, err
	}
	if anchorPagesCount == 0 || anchorPagesCount > SegmentedTabletRouterMaxPages {
		return PageRef{}, fmt.Errorf("%w: promote primary anchor count", ErrInvalidWrite)
	}
	anchorPages := make([]PrimaryGraphBuildPage, anchorPagesCount)
	anchorRefs := make([]PageRef, anchorPagesCount)
	for pageID := 0; pageID < anchorPagesCount; pageID++ {
		anchorLogical, ok := GlobalTabletCatalogAnchorLogicalID(tabletID, uint8(pageID))
		if !ok {
			return PageRef{}, fmt.Errorf("%w: promote primary anchor identity", ErrInvalidWrite)
		}
		page, err := sink.AllocatePage(
			PagePrimaryAnchor, SegmentedTabletRouterAnchorPageBytes, anchorLogical,
		)
		if err != nil {
			return PageRef{}, err
		}
		anchorPages[pageID] = page
		anchorRefs[pageID] = page.Ref()
	}
	locatorLogical, locatorOK := GlobalTabletCatalogLocatorLogicalID(tabletID)
	routeLogical, routeOK := GlobalTabletCatalogTabletRootLogicalID(tabletID)
	if !locatorOK || !routeOK {
		return PageRef{}, fmt.Errorf("%w: promote primary tablet identity", ErrInvalidWrite)
	}
	locatorPage, err := sink.AllocatePage(
		PagePrimaryLocator, GlobalTabletCatalogLocatorBytes, locatorLogical,
	)
	if err != nil {
		return PageRef{}, err
	}
	routePage, err := sink.AllocatePage(
		PageTabletRoute, GlobalTabletCatalogTabletBytes, routeLogical,
	)
	if err != nil {
		return PageRef{}, err
	}
	rawRoot := make([]byte, SegmentedTabletRouterRootBytes)
	rawLocator := make([]byte, SegmentedTabletRouterLocatorBytes)
	rawAnchors := make([]byte, anchorPagesCount*SegmentedTabletRouterAnchorPageBytes)
	header := SegmentedTabletRouterHeader{
		StoreID: sink.StoreIdentity(), TabletID: tabletID,
		Generation: sink.BuildGeneration(),
		AnchorKind: PagePrimaryAnchor, LeafKind: PagePrimaryLeaf,
	}
	if _, _, _, _, err := EncodeSegmentedTabletRouter(
		rawRoot, rawLocator, rawAnchors, header, anchorRefs, leaves,
	); err != nil {
		return PageRef{}, err
	}
	for pageID := range anchorPages {
		start := pageID * SegmentedTabletRouterAnchorPageBytes
		copy(
			anchorPages[pageID].Bytes(),
			rawAnchors[start:start+SegmentedTabletRouterAnchorPageBytes],
		)
		if err := anchorPages[pageID].Stage(); err != nil {
			return PageRef{}, err
		}
	}
	locatorEntries, err := BuildGlobalTabletCatalogLocatorEntries(rawLocator, leaves)
	if err != nil {
		return PageRef{}, err
	}
	bounds := primaryCatalogBounds(sink)
	if _, err := EncodeGlobalTabletCatalogLocator(
		locatorPage.Bytes(),
		PageHeader{
			StoreID: sink.StoreIdentity(), Generation: sink.BuildGeneration(),
			LogicalID: locatorLogical,
			PageSize:  GlobalTabletCatalogLocatorBytes,
			PayloadLength: GlobalTabletCatalogLocatorHeader +
				globalTabletCatalogPackedBytes,
			Kind: PagePrimaryLocator,
		},
		bounds, tabletID, sink.BuildGeneration(), locatorEntries,
	); err != nil {
		return PageRef{}, err
	}
	if err := locatorPage.Stage(); err != nil {
		return PageRef{}, err
	}
	if _, err := EncodeGlobalTabletCatalogTabletRoot(
		routePage.Bytes(),
		PageHeader{
			StoreID: sink.StoreIdentity(), Generation: sink.BuildGeneration(),
			LogicalID: routeLogical, PageSize: GlobalTabletCatalogTabletBytes,
			PayloadLength: GlobalTabletCatalogRootHeader +
				SegmentedTabletRouterRootBytes,
			Kind: PageTabletRoute,
		},
		bounds, locatorPage.Ref(), rawRoot,
	); err != nil {
		return PageRef{}, err
	}
	if err := routePage.Stage(); err != nil {
		return PageRef{}, err
	}
	return buildPrimaryCatalog(sink, []primaryCatalogChild{{
		floor: nil, id: tabletID, ref: routePage.Ref(),
	}})
}

func buildPrimaryGraphPlaced(
	tx *WriteTransaction,
	records []PrimaryGraphRecord,
	placements []PrimaryGraphPlacement,
) (PageRef, error) {
	if tx == nil || !tx.active || tx.options.PageSize != physicalPageQuantum ||
		tx.options.StoreID == ([16]byte{}) ||
		tx.options.Generation == 0 ||
		tx.nextID < PrimaryFirstDynamicLogicalID ||
		len(records) == 0 {
		return PageRef{}, fmt.Errorf("%w: primary graph transaction or input", ErrInvalidWrite)
	}
	plan, err := planPrimaryGraph(
		tx.options.StoreID, records, placements != nil,
		min(tx.committer.bufferSize, CommonPrimaryLeafMaxExtentBytes), nil,
	)
	if err != nil {
		return PageRef{}, err
	}
	return BuildPlannedPrimaryGraph(tx, &plan, placements)
}

// BuildPlannedPrimaryGraph stages a plan returned by PlanPrimaryGraph without
// repeating compact leaf planning. The transaction's store identity and page
// capacity must match the plan; placements must match its placed mode.
func BuildPlannedPrimaryGraph(
	tx *WriteTransaction,
	plan *PrimaryGraphPlan,
	placements []PrimaryGraphPlacement,
) (PageRef, error) {
	if tx == nil || !tx.active || plan == nil ||
		tx.options.PageSize != physicalPageQuantum ||
		tx.options.StoreID != plan.storeID || tx.options.Generation == 0 ||
		tx.nextID < PrimaryFirstDynamicLogicalID || len(plan.records) == 0 ||
		plan.pages == 0 || plan.placed != (placements != nil) ||
		placements != nil && len(placements) != len(plan.records) {
		return PageRef{}, fmt.Errorf("%w: planned primary graph input", ErrInvalidWrite)
	}
	for i := range plan.leaves {
		if plan.leaves[i].extent > tx.committer.bufferSize {
			return PageRef{}, fmt.Errorf("%w: planned primary graph extent", ErrInvalidWrite)
		}
	}
	sink := transactionPrimaryGraphSink{tx: tx}
	return BuildPlannedPrimaryGraphToSink(sink, plan, placements)
}

// BuildPlannedPrimaryGraphToSink emits an already planned graph through a
// bounded allocation sink. Online compaction uses the incremental planner and
// reserved sink; creation uses the transaction adapter above.
func BuildPlannedPrimaryGraphToSink(
	sink PrimaryGraphBuildSink,
	plan *PrimaryGraphPlan,
	placements []PrimaryGraphPlacement,
) (PageRef, error) {
	if sink == nil || plan == nil || sink.StoreIdentity() != plan.storeID ||
		sink.BuildGeneration() == 0 || sink.BuildNextLogicalID() < PrimaryFirstDynamicLogicalID ||
		len(plan.records) == 0 || plan.pages == 0 || plan.placed != (placements != nil) ||
		placements != nil && len(placements) != len(plan.records) {
		return PageRef{}, fmt.Errorf("%w: planned primary graph sink", ErrInvalidWrite)
	}
	for i := range plan.leaves {
		if plan.leaves[i].extent > sink.MaxBuildPageBytes() {
			return PageRef{}, fmt.Errorf("%w: planned sink extent", ErrInvalidWrite)
		}
	}
	built, err := buildPrimaryLeaves(
		sink, plan.records, plan.leaves, placements, plan.summaries,
	)
	if err != nil {
		return PageRef{}, err
	}
	if len(built) == 1 && built[0].ref.Length <= DirectPrimaryLeafMaxBytes &&
		len(plan.records) <= directPrimaryLeafMaxBulkRecords {
		return built[0].ref, nil
	}
	tablets, err := buildPrimaryTablets(sink, built)
	if err != nil {
		return PageRef{}, err
	}
	return buildPrimaryCatalog(sink, tablets)
}

// PrimaryGraphPageCount returns the exact number of transaction pages
// BuildPrimaryGraph will stage for records. Bulk callers use it to
// reserve one bounded commit without guessing from document count or average
// value width.

// PrimaryGraphPlacedPageCount is the exact graph-page count for a build that
// also emits uint8 ordinal placements for exact-index posting tiles.

func validatePrimaryGraphRecords(
	storeID [16]byte,
	records []PrimaryGraphRecord,
) error {
	if storeID == ([16]byte{}) || len(records) == 0 {
		return fmt.Errorf("%w: primary graph input", ErrInvalidWrite)
	}
	for at := range records {
		if len(records[at].Key) == 0 ||
			len(records[at].Key) > CommonPrimaryLeafMaxKeyBytes ||
			len(records[at].Value) == 0 ||
			at != 0 && records[at-1].Key >= records[at].Key {
			return fmt.Errorf("%w: non-canonical primary records", ErrInvalidWrite)
		}
	}
	return nil
}

func primaryGraphPageCountForLeaves(leafCount int) (int, error) {
	if leafCount < 1 {
		return 0, fmt.Errorf("%w: primary leaf count", ErrInvalidWrite)
	}
	if leafCount > TabletLocalIdentityTabletCount*TabletLocalIdentityLocalCount {
		return 0, fmt.Errorf("%w: primary leaf namespace exhausted", ErrInvalidWrite)
	}
	tabletCount := (leafCount + TabletLocalIdentityLocalCount - 1) /
		TabletLocalIdentityLocalCount
	anchorCount := (leafCount + SegmentedTabletRouterRowsPerPage - 1) /
		SegmentedTabletRouterRowsPerPage
	leafFanout := GlobalTabletCatalogWorstCaseFanout(
		GlobalTabletCatalogNodeBytes, CommonPrimaryLeafMaxKeyBytes,
	)
	rootFanout := GlobalTabletCatalogWorstCaseFanout(
		GlobalTabletCatalogRootBytes, CommonPrimaryLeafMaxKeyBytes,
	)
	if leafFanout == 0 || rootFanout == 0 {
		return 0, fmt.Errorf("%w: primary catalog geometry", ErrInvalidWrite)
	}
	catalogLeaves := (tabletCount + leafFanout - 1) / leafFanout
	catalogBranches := 0
	rootChildren := catalogLeaves
	if catalogLeaves > rootFanout {
		catalogBranches = (catalogLeaves + leafFanout - 1) / leafFanout
		rootChildren = catalogBranches
	}
	if catalogLeaves > GlobalTabletCatalogMaxLeafPages ||
		catalogBranches > GlobalTabletCatalogMaxBranchPages ||
		rootChildren > rootFanout {
		return 0, fmt.Errorf("%w: primary catalog capacity", ErrInvalidWrite)
	}
	return leafCount + anchorCount + 2*tabletCount +
		catalogLeaves + catalogBranches + 1, nil
}

// PrimaryGraphLeafSpan describes one planned primary leaf without staging it:
// the input record range it will hold, the bucket it will own, and whether
// its compact stripe assigns posting slots by row ordinal. Bulk
// reservation uses it to bound the spanned exact-index page set before the
// build transaction opens.
type PrimaryGraphLeafSpan struct {
	Bucket  BucketID
	First   int
	Last    int
	Ordinal bool
}

// PrimaryGraphLeafSpans plans the leaves BuildPrimaryGraph will stage for
// records — identical planning, no staging.

// planCompactPrimaryLeaves packs records into the largest compact stripe that
// fits the configured row and extent bounds. There is no fallback format.
func planCompactPrimaryLeaves(
	storeID [16]byte,
	records []PrimaryGraphRecord,
	maxRows, maxExtent int,
) ([]primaryLeafPlan, error) {
	return planCompactPrimaryLeavesSummarized(
		storeID, records, maxRows, maxExtent, nil,
	)
}

func planCompactPrimaryLeavesSummarized(
	storeID [16]byte,
	records []PrimaryGraphRecord,
	maxRows, maxExtent int,
	summaries []vibejson.CompiledPointer,
) ([]primaryLeafPlan, error) {
	if storeID == ([16]byte{}) || maxRows < 1 ||
		maxRows > CompactPrimaryStripeMaxRows ||
		maxExtent < int(physicalPageQuantum) || maxExtent > CommonPrimaryLeafMaxExtentBytes {
		return nil, fmt.Errorf("%w: compact primary plan geometry", ErrInvalidWrite)
	}
	var plans []primaryLeafPlan
	builder := NewUnifiedPrimaryLeafBuilder()
	if err := builder.SetCompactPrimarySummaries(summaries); err != nil {
		return nil, err
	}
	countHint := 0
	for first := 0; first < len(records); {
		hi := min(maxRows, len(records)-first)
		window := records[first : first+hi]
		placed := maxRows <= CommonPrimaryLeafWideSlots
		if err := prepareCompactPrimaryGraphStripe(window, placed, builder); err != nil {
			return nil, err
		}
		builtCount := 0
		var builtPayload []byte
		fits := func(count int) (int, bool, error) {
			// A failed larger probe may have reused the builder's payload backing
			// array before returning. Invalidate the preceding borrowed result so
			// final selection rebuilds it rather than retaining mutated scratch.
			builtCount = 0
			payload, err := buildPreparedCompactPrimaryGraphStripePayload(window[:count], builder)
			if err == ErrCommonPrimaryLeafFull {
				return maxExtent + int(physicalPageQuantum), false, nil
			}
			if err != nil {
				return 0, false, err
			}
			builtCount, builtPayload = count, payload
			need := PageHeaderSize + len(payload) + PageTrailerSize
			quantum := int(physicalPageQuantum)
			extent := (need + quantum - 1) &^ (quantum - 1)
			return extent, extent <= maxExtent, nil
		}
		count, extent := 0, 0
		if countHint == 0 {
			// Prove the common complete-window case before paying a search. The
			// first oversized window establishes the exact hint used below.
			candidate, fullWindowFits, err := fits(hi)
			if err != nil {
				return nil, err
			}
			if fullWindowFits {
				count, extent = hi, candidate
			}
			for lo, high := 1, hi-1; count != hi && lo <= high; {
				mid := (lo + high) / 2
				candidate, ok, err := fits(mid)
				if err != nil {
					return nil, err
				}
				if ok {
					count, extent = mid, candidate
					lo = mid + 1
				} else {
					high = mid - 1
				}
			}
		} else {
			// Neighbouring ordered leaves normally have similar encoded density.
			// Probe the preceding exact count, expand until one fitting and one
			// failing bound are proved, then binary-search only that bracket. A
			// phase change merely expands farther; it cannot change the selected
			// largest prefix.
			probe := min(countHint, hi)
			candidate, ok, err := fits(probe)
			if err != nil {
				return nil, err
			}
			step := max(countHint/8, 1)
			failed := hi + 1
			if ok {
				count, extent = probe, candidate
				for count < hi {
					next := min(hi, count+step)
					candidate, ok, err = fits(next)
					if err != nil {
						return nil, err
					}
					if !ok {
						failed = next
						break
					}
					count, extent = next, candidate
					step = min(step*2, hi)
				}
			} else {
				failed = probe
				for count == 0 {
					next := max(1, failed-step)
					candidate, ok, err = fits(next)
					if err != nil {
						return nil, err
					}
					if ok {
						count, extent = next, candidate
						break
					}
					if next == 1 {
						break
					}
					failed = next
					step = min(step*2, hi)
				}
			}
			for lo, high := count+1, failed-1; count != 0 && lo <= high; {
				mid := (lo + high) / 2
				candidate, ok, err = fits(mid)
				if err != nil {
					return nil, err
				}
				if ok {
					count, extent = mid, candidate
					lo = mid + 1
				} else {
					high = mid - 1
				}
			}
		}
		if count == 0 {
			return nil, fmt.Errorf("%w: compact primary record exceeds extent", ErrInvalidWrite)
		}
		if builtCount != count {
			var err error
			builtPayload, err = buildPreparedCompactPrimaryGraphStripePayload(window[:count], builder)
			if err != nil {
				return nil, err
			}
		}
		need := PageHeaderSize + len(builtPayload) + PageTrailerSize
		plannedExtent := (need + int(physicalPageQuantum) - 1) &^ (int(physicalPageQuantum) - 1)
		if plannedExtent != extent || plannedExtent > maxExtent {
			return nil, fmt.Errorf("%w: compact primary plan drift", ErrInvalidWrite)
		}
		plan := primaryLeafPlan{
			first: first, last: first + count,
			class:  CommonPrimaryLeafCompact,
			extent: extent,
		}
		if len(builtPayload) <= count*primaryLeafPlanRecordBytes {
			plan.payload = append([]byte(nil), builtPayload...)
		}
		plans = append(plans, plan)
		countHint = count
		first += count
	}
	return plans, nil
}

func buildPrimaryLeaves(
	sink PrimaryGraphBuildSink,
	input []PrimaryGraphRecord,
	plans []primaryLeafPlan,
	placements []PrimaryGraphPlacement,
	summaries []vibejson.CompiledPointer,
) ([]primaryBuiltLeaf, error) {
	built := make([]primaryBuiltLeaf, len(plans))
	var unifiedBuilder *UnifiedPrimaryLeafBuilder
	for rank := range plans {
		tabletID := uint32(rank / TabletLocalIdentityLocalCount)
		localID := uint32(rank % TabletLocalIdentityLocalCount)
		bucket, ok := MakeTabletLocalIdentityBucket(tabletID, localID)
		logicalID, logicalOK := CommonPrimaryLeafLogicalID(BucketID(bucket))
		if !ok || !logicalOK {
			return nil, fmt.Errorf("%w: primary leaf identity", ErrInvalidWrite)
		}
		retainedPayload := len(plans[rank].payload) != 0
		if plans[rank].class != CommonPrimaryLeafCompact || plans[rank].extent == 0 ||
			plans[rank].first < 0 || plans[rank].last > len(input) ||
			plans[rank].first >= plans[rank].last {
			return nil, fmt.Errorf("%w: non-unified primary plan", ErrInvalidWrite)
		}
		pageSize := uint32(plans[rank].extent)
		page, err := sink.AllocatePage(PagePrimaryLeaf, pageSize, logicalID)
		if err != nil {
			return nil, err
		}
		leafHeader := CommonPrimaryLeafHeader{
			StoreID: sink.StoreIdentity(), Generation: sink.BuildGeneration(),
			Bucket: BucketID(bucket), PageSize: pageSize,
		}
		var encodeErr error
		if retainedPayload {
			_, encodeErr = encodeCompactPrimaryStripePayload(
				page.Bytes(), leafHeader, plans[rank].payload,
			)
		} else {
			if unifiedBuilder == nil {
				unifiedBuilder = NewUnifiedPrimaryLeafBuilder()
				if err := unifiedBuilder.SetCompactPrimarySummaries(summaries); err != nil {
					return nil, err
				}
			}
			_, encodeErr = encodeCompactPrimaryGraphStripe(
				page.Bytes(), leafHeader,
				input[plans[rank].first:plans[rank].last],
				placements != nil, unifiedBuilder,
			)
		}
		if encodeErr != nil {
			return nil, encodeErr
		}
		if placements != nil {
			if err := recordPrimaryPlacements(
				placements, input, plans[rank], BucketID(bucket),
			); err != nil {
				return nil, err
			}
		}
		if err := page.Stage(); err != nil {
			return nil, err
		}
		built[rank] = primaryBuiltLeaf{
			firstKey: input[plans[rank].first].keyBytes(),
			lastKey:  input[plans[rank].last-1].keyBytes(),
			ref:      page.Ref(),
		}
	}
	return built, nil
}

// recordPrimaryPlacements fills the compact stripe's posting-stable ordinal
// for every input row of one just-encoded leaf.
func recordPrimaryPlacements(
	placements []PrimaryGraphPlacement,
	input []PrimaryGraphRecord,
	plan primaryLeafPlan,
	bucket BucketID,
) error {
	if plan.class != CommonPrimaryLeafCompact || plan.first < 0 ||
		plan.last > len(input) || plan.last-plan.first > CommonPrimaryLeafWideSlots {
		return fmt.Errorf("%w: non-unified placement plan", ErrInvalidWrite)
	}
	for at := plan.first; at < plan.last; at++ {
		placements[at] = PrimaryGraphPlacement{
			Bucket: bucket, Slot: uint8(at - plan.first),
		}
	}
	return nil
}

func buildPrimaryTablets(
	sink PrimaryGraphBuildSink,
	leaves []primaryBuiltLeaf,
) ([]primaryCatalogChild, error) {
	tabletCount := (len(leaves) + TabletLocalIdentityLocalCount - 1) /
		TabletLocalIdentityLocalCount
	if tabletCount > TabletLocalIdentityTabletCount {
		return nil, fmt.Errorf("%w: tablet namespace exhausted", ErrInvalidWrite)
	}
	tablets := make([]primaryCatalogChild, tabletCount)
	var previousTabletMax []byte
	for tabletAt := range tabletCount {
		first := tabletAt * TabletLocalIdentityLocalCount
		last := min(first+TabletLocalIdentityLocalCount, len(leaves))
		tabletLeaves := leaves[first:last]
		tabletID := uint32(tabletAt)
		fences := make([][]byte, len(tabletLeaves))
		routerLeaves := make([]SegmentedTabletRouterLeaf, len(tabletLeaves))
		locatorEntries := make([]GlobalTabletCatalogLocatorEntry, len(tabletLeaves))
		for rank := range tabletLeaves {
			if rank != 0 {
				fence := make([]byte, len(tabletLeaves[rank].firstKey))
				var err error
				fences[rank], err = ShortestPrimaryFence(
					fence, tabletLeaves[rank-1].lastKey,
					tabletLeaves[rank].firstKey,
				)
				if err != nil {
					return nil, err
				}
			}
			localID := uint16(rank)
			routerLeaves[rank] = SegmentedTabletRouterLeaf{
				LocalID: localID, Fence: fences[rank],
				Ref: tabletLeaves[rank].ref,
			}
			locatorEntries[rank] = GlobalTabletCatalogLocatorEntry{
				LocalID: localID,
				PageID:  uint8(rank / SegmentedTabletRouterRowsPerPage),
				RowSlot: uint8(rank % SegmentedTabletRouterRowsPerPage),
				State:   GlobalTabletCatalogLocatorLive,
			}
		}

		ends, pageCount, err := PlanSegmentedTabletRouterAnchors(routerLeaves)
		if err != nil {
			return nil, err
		}
		for pageID, first := 0, 0; pageID < pageCount; pageID++ {
			for rank := first; rank < ends[pageID]; rank++ {
				locatorEntries[rank].PageID, locatorEntries[rank].RowSlot = uint8(pageID), uint8(rank-first)
			}
			first = ends[pageID]
		}
		anchorPages := make([]PrimaryGraphBuildPage, pageCount)
		anchorRefs := make([]PageRef, pageCount)
		for pageID := range pageCount {
			logicalID, _ := GlobalTabletCatalogAnchorLogicalID(
				tabletID, uint8(pageID),
			)
			page, err := sink.AllocatePage(
				PagePrimaryAnchor, SegmentedTabletRouterAnchorPageBytes,
				logicalID,
			)
			if err != nil {
				return nil, err
			}
			anchorPages[pageID] = page
			anchorRefs[pageID] = page.Ref()
		}
		locatorLogical, _ := GlobalTabletCatalogLocatorLogicalID(tabletID)
		locatorPage, err := sink.AllocatePage(
			PagePrimaryLocator, GlobalTabletCatalogLocatorBytes, locatorLogical,
		)
		if err != nil {
			return nil, err
		}
		routeLogical, _ := GlobalTabletCatalogTabletRootLogicalID(tabletID)
		routePage, err := sink.AllocatePage(
			PageTabletRoute, GlobalTabletCatalogTabletBytes, routeLogical,
		)
		if err != nil {
			return nil, err
		}

		rawRoot := make([]byte, SegmentedTabletRouterRootBytes)
		rawLocator := make([]byte, SegmentedTabletRouterLocatorBytes)
		rawAnchors := make(
			[]byte, pageCount*SegmentedTabletRouterAnchorPageBytes,
		)
		header := SegmentedTabletRouterHeader{
			StoreID: sink.StoreIdentity(), TabletID: tabletID,
			Generation: sink.BuildGeneration(),
			AnchorKind: PagePrimaryAnchor, LeafKind: PagePrimaryLeaf,
		}
		if _, _, _, _, err := EncodeSegmentedTabletRouter(
			rawRoot, rawLocator, rawAnchors, header, anchorRefs, routerLeaves,
		); err != nil {
			return nil, err
		}
		for pageID := range anchorPages {
			start := pageID * SegmentedTabletRouterAnchorPageBytes
			copy(
				anchorPages[pageID].Bytes(),
				rawAnchors[start:start+SegmentedTabletRouterAnchorPageBytes],
			)
			if err := anchorPages[pageID].Stage(); err != nil {
				return nil, err
			}
		}

		bounds := primaryCatalogBounds(sink)
		if _, err := EncodeGlobalTabletCatalogLocator(
			locatorPage.Bytes(),
			PageHeader{
				StoreID: sink.StoreIdentity(), Generation: sink.BuildGeneration(),
				LogicalID: locatorLogical,
				PageSize:  GlobalTabletCatalogLocatorBytes,
				PayloadLength: GlobalTabletCatalogLocatorHeader +
					globalTabletCatalogPackedBytes,
				Kind: PagePrimaryLocator,
			},
			bounds, tabletID, sink.BuildGeneration(), locatorEntries,
		); err != nil {
			return nil, err
		}
		if err := locatorPage.Stage(); err != nil {
			return nil, err
		}
		if _, err := EncodeGlobalTabletCatalogTabletRoot(
			routePage.Bytes(),
			PageHeader{
				StoreID: sink.StoreIdentity(), Generation: sink.BuildGeneration(),
				LogicalID: routeLogical, PageSize: GlobalTabletCatalogTabletBytes,
				PayloadLength: GlobalTabletCatalogRootHeader +
					SegmentedTabletRouterRootBytes,
				Kind: PageTabletRoute,
			},
			bounds, locatorPage.Ref(), rawRoot,
		); err != nil {
			return nil, err
		}
		if err := routePage.Stage(); err != nil {
			return nil, err
		}

		var floor []byte
		if tabletAt != 0 {
			floor = make([]byte, len(tabletLeaves[0].firstKey))
			floor, err = ShortestPrimaryFence(
				floor, previousTabletMax, tabletLeaves[0].firstKey,
			)
			if err != nil {
				return nil, err
			}
		}
		tablets[tabletAt] = primaryCatalogChild{
			floor: floor, id: tabletID, ref: routePage.Ref(),
		}
		previousTabletMax = tabletLeaves[len(tabletLeaves)-1].lastKey
	}
	return tablets, nil
}

func buildPrimaryCatalog(
	sink PrimaryGraphBuildSink,
	tablets []primaryCatalogChild,
) (PageRef, error) {
	leafFanout := GlobalTabletCatalogWorstCaseFanout(
		GlobalTabletCatalogNodeBytes, CommonPrimaryLeafMaxKeyBytes,
	)
	rootFanout := GlobalTabletCatalogWorstCaseFanout(
		GlobalTabletCatalogRootBytes, CommonPrimaryLeafMaxKeyBytes,
	)
	if leafFanout == 0 || rootFanout == 0 {
		return PageRef{}, fmt.Errorf("%w: primary catalog geometry", ErrInvalidWrite)
	}
	leaves, err := buildPrimaryCatalogLevel(
		sink, GlobalTabletCatalogLeaf, tablets, leafFanout,
	)
	if err != nil {
		return PageRef{}, err
	}
	rootChildren := leaves
	rootChildLevel := GlobalTabletCatalogLeaf
	if len(leaves) > rootFanout {
		rootChildren, err = buildPrimaryCatalogLevel(
			sink, GlobalTabletCatalogBranch, leaves, leafFanout,
		)
		if err != nil {
			return PageRef{}, err
		}
		rootChildLevel = GlobalTabletCatalogBranch
	}
	if len(rootChildren) > rootFanout {
		return PageRef{}, fmt.Errorf("%w: primary catalog root capacity", ErrInvalidWrite)
	}
	rootPage, err := sink.AllocatePage(
		PagePrimaryCatalog, primaryCatalogRootExtent(len(rootChildren)),
		GlobalTabletCatalogRootLogicalID,
	)
	if err != nil {
		return PageRef{}, err
	}
	entries := primaryCatalogEntries(rootChildren)
	if _, err := EncodeGlobalTabletCatalogNode(
		rootPage.Bytes(),
		GlobalTabletCatalogNodeHeader{
			StoreID: sink.StoreIdentity(), Generation: sink.BuildGeneration(),
			LogicalID: GlobalTabletCatalogRootLogicalID,
			Level:     GlobalTabletCatalogRoot, RootChildLevel: rootChildLevel,
			Kind: PagePrimaryCatalog, ChildKind: PagePrimaryCatalog,
			ChildLength: GlobalTabletCatalogNodeBytes,
			Bounds:      primaryCatalogBounds(sink),
		},
		entries,
	); err != nil {
		return PageRef{}, err
	}
	if err := rootPage.Stage(); err != nil {
		return PageRef{}, err
	}
	return rootPage.Ref(), nil
}

func buildPrimaryCatalogLevel(
	sink PrimaryGraphBuildSink,
	level GlobalTabletCatalogNodeLevel,
	children []primaryCatalogChild,
	fanout int,
) ([]primaryCatalogChild, error) {
	count := (len(children) + fanout - 1) / fanout
	limit := GlobalTabletCatalogMaxLeafPages
	if level == GlobalTabletCatalogBranch {
		limit = GlobalTabletCatalogMaxBranchPages
	}
	if count > limit {
		return nil, fmt.Errorf("%w: primary catalog level capacity", ErrInvalidWrite)
	}
	result := make([]primaryCatalogChild, count)
	for pageID := range count {
		first := pageID * fanout
		last := min(first+fanout, len(children))
		logicalID, ok := GlobalTabletCatalogCatalogLeafLogicalID(uint32(pageID))
		if level == GlobalTabletCatalogBranch {
			logicalID, ok = GlobalTabletCatalogCatalogBranchLogicalID(uint32(pageID))
		}
		if !ok {
			return nil, fmt.Errorf("%w: primary catalog logical ID", ErrInvalidWrite)
		}
		page, err := sink.AllocatePage(
			PagePrimaryCatalog, GlobalTabletCatalogNodeBytes, logicalID,
		)
		if err != nil {
			return nil, err
		}
		childKind := PageTabletRoute
		childLength := uint32(GlobalTabletCatalogTabletBytes)
		if level == GlobalTabletCatalogBranch {
			childKind = PagePrimaryCatalog
			childLength = GlobalTabletCatalogNodeBytes
		}
		if _, err := EncodeGlobalTabletCatalogNode(
			page.Bytes(),
			GlobalTabletCatalogNodeHeader{
				StoreID: sink.StoreIdentity(), Generation: sink.BuildGeneration(),
				LogicalID: logicalID, PageID: uint32(pageID), Level: level,
				Kind: PagePrimaryCatalog, ChildKind: childKind,
				ChildLength: childLength, Bounds: primaryCatalogBounds(sink),
			},
			primaryCatalogEntries(children[first:last]),
		); err != nil {
			return nil, err
		}
		if err := page.Stage(); err != nil {
			return nil, err
		}
		result[pageID] = primaryCatalogChild{
			floor: children[first].floor, id: uint32(pageID), ref: page.Ref(),
		}
	}
	return result, nil
}

func primaryCatalogEntries(
	children []primaryCatalogChild,
) []GlobalTabletCatalogNodeEntry {
	entries := make([]GlobalTabletCatalogNodeEntry, len(children))
	for at := range children {
		entries[at] = GlobalTabletCatalogNodeEntry{
			ID: children[at].id, Ref: children[at].ref,
		}
		if at != 0 {
			entries[at].Floor = children[at].floor
		}
	}
	return entries
}

func primaryCatalogBounds(sink PrimaryGraphBuildSink) GlobalTabletCatalogBounds {
	// The catalog codec's admission context reserves room for the eventual
	// 64 KiB root. Tiny graphs can stage their tablet pages before physical
	// FileEnd reaches that size; the bottom-up build always allocates the root
	// before publication, so this is the exact prospective lower bound.
	fileEnd := max(sink.BuildFileEnd(), uint64(GlobalTabletCatalogRootBytes))
	return GlobalTabletCatalogBounds{
		StoreID:                sink.StoreIdentity(),
		SelectedRootGeneration: sink.BuildGeneration(),
		FileEnd:                fileEnd,
		NextLogicalID:          sink.BuildNextLogicalID(),
	}
}
