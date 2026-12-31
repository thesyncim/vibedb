package storeio

import (
	"fmt"
	"slices"

	"github.com/thesyncim/vibecodec/primaryleaf"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibemem/memlife"
)

type (
	unifiedPrimaryLeafRow   = primaryleaf.UnifiedLeafRow
	unifiedPrimaryLeafShape = primaryleaf.UnifiedLeafShape
)

// UnifiedPrimaryLeafBuilder holds the reusable scratch one bulk build (or,
// later, one fold) needs to stage unified leaves without per-leaf allocation
// churn. It composes *primaryleaf.UnifiedLeafPlanner for canonical extraction,
// shape deduplication, dictionary selection, and packing plans while retaining
// compact-stripe, merge, and summary scratch locally.
type UnifiedPrimaryLeafBuilder struct {
	planner        *primaryleaf.UnifiedLeafPlanner
	plannerRecords []primaryleaf.CommonPrimaryLeafRecord
	records        []CommonPrimaryLeafRecord
	compact        compactPrimaryBuildScratch
	merge          compactPrimaryMergeScratch
	// compactSummaryPointers are table-catalog paths in canonical order.
	// The per-path extrema slices are reused across every leaf build; they hold
	// canonical ordered scalar keys, never document strings.
	compactSummaryPointers []vibejson.CompiledPointer
	compactSummaryMin      [][]byte
	compactSummaryMax      [][]byte
	compactSummaryValid    []bool
	compactSummaryArena    []byte
	compactSummaryProbe    []byte
}

// NewUnifiedPrimaryLeafBuilder returns a builder with modest starting scratch.
func NewUnifiedPrimaryLeafBuilder() *UnifiedPrimaryLeafBuilder {
	return &UnifiedPrimaryLeafBuilder{
		planner: primaryleaf.NewUnifiedLeafPlanner(),
	}
}

func (b *UnifiedPrimaryLeafBuilder) ensurePlanner() *primaryleaf.UnifiedLeafPlanner {
	if b.planner == nil {
		b.planner = primaryleaf.NewUnifiedLeafPlanner()
	}
	return b.planner
}

func (b *UnifiedPrimaryLeafBuilder) syncPlannerRecords(records []CommonPrimaryLeafRecord) []primaryleaf.CommonPrimaryLeafRecord {
	b.records = records
	p := slices.Grow(b.plannerRecords[:0], len(records))[:len(records)]
	for i := range records {
		p[i] = toPrimaryLeafRecord(records[i])
	}
	b.plannerRecords = p
	b.ensurePlanner().Records = p
	return p
}

// ClearBorrowed ends the builder's use of the current records, page views,
// and returned keys. Call it when the last MergedKey consumer is finished,
// including after a failed merge, before recycling those inputs. The result
// page in caller-owned dst remains valid. This operation is synchronous and
// requires exclusive access to b. It preserves scratch capacity and builder
// configuration (including typed renderers and summary definitions).
func (b *UnifiedPrimaryLeafBuilder) ClearBorrowed() {
	if b == nil {
		return
	}
	// The input slice belongs to the caller. Only clear our own descriptor
	// storage, including tails from larger merges or failed partial builds.
	b.records = nil
	b.plannerRecords = memlife.ResetSlice(b.plannerRecords[:cap(b.plannerRecords)], -1)
	if p := b.planner; p != nil {
		p.Records, p.GraphRecords = nil, nil
		p.GraphPlaced, p.Unplaced = false, false
		clear(p.Shapes[:cap(p.Shapes)])
		p.ResetExtractState()
	}
	b.merge.source = b.merge.source[:0]
	c := &b.compact
	c.streamValues = memlife.ResetSlice(c.streamValues[:cap(c.streamValues)], -1)
	c.patchMods = memlife.ResetSlice(c.patchMods[:cap(c.patchMods)], -1)
	c.patchValues = memlife.ResetSlice(c.patchValues[:cap(c.patchValues)], -1)
	c.union.unionDocs = memlife.ResetSlice(c.union.unionDocs[:cap(c.union.unionDocs)], -1)
	c.union.fastColVals = memlife.ResetSlice(c.union.fastColVals[:cap(c.union.fastColVals)], -1)
	c.stream.fsstHintBody, c.stream.fsstHintView, c.stream.tableDict = nil, nil, nil
	c.stream.inner.SetFSSTHintBody(nil)
	c.stream.inner.SetTableDict(nil)
}

// SetOpaqueValues configures the builder to treat every inline value as an
// uninterpreted byte string. Opaque rows use one whole-value span so the
// compact stripe can retain its binary stream coding, while the unified
// planner always classifies them as trivial rows. No vibejson index or
// canonical workspace is touched. Call it only while the builder is idle.
func (b *UnifiedPrimaryLeafBuilder) SetOpaqueValues(enabled bool) error {
	if b == nil || enabled && len(b.compactSummaryPointers) != 0 {
		return fmt.Errorf("%w: opaque primary values", ErrInvalidWrite)
	}
	b.ensurePlanner().SetOpaqueValues(enabled)
	return nil
}

// SetTypedDocument makes the builder store VRT1 tuples as the documents that
// render returns, appended to dst, so that a leaf holds one set of columns
// however its rows arrived. Without it tuples share one raw column. Call it
// only while the builder is idle.
func (b *UnifiedPrimaryLeafBuilder) SetTypedDocument(render func(dst, row []byte) ([]byte, error)) {
	b.ensurePlanner().SetTypedDocument(render)
}

// isVRT1Row reports whether src is a VRT1 binary tuple. Its first byte cannot
// start a JSON document, so a leaf may mix both: documents are shredded into
// VCS1 columns, and tuples share one raw shape compressed by StructuralVRT1.
func isVRT1Row(src []byte) bool {
	return primaryleaf.IsVRT1Row(src)
}

func (b *UnifiedPrimaryLeafBuilder) hasVRT1Shape() bool {
	p := b.planner
	if p == nil || p.OpaqueValues {
		return false
	}
	for s := range p.Shapes {
		sh := &p.Shapes[s]
		if sh.Holes == 1 && sh.StaticBytes == 0 && sh.Template == nil && isVRT1Row(p.CanonicalOf(sh.FirstRow)) {
			return true
		}
	}
	return false
}

// SetCompactPrimarySummaries fixes the canonical path order used by compact
// stripe min/max metadata. Call it only while the builder is idle. The paths
// are copied; their compiled bytecode remains immutable and safe to share.
func (b *UnifiedPrimaryLeafBuilder) SetCompactPrimarySummaries(
	pointers []vibejson.CompiledPointer,
) error {
	p := b.ensurePlanner()
	if b == nil || len(pointers) > PageCatalogMaxSkipIndexes ||
		p.OpaqueValues && len(pointers) != 0 {
		return fmt.Errorf("%w: compact summary paths", ErrInvalidWrite)
	}
	clear(b.compactSummaryPointers)
	clear(b.compactSummaryMin)
	clear(b.compactSummaryMax)
	b.compactSummaryPointers = append(
		b.compactSummaryPointers[:0], pointers...,
	)
	b.compactSummaryMin = slices.Grow(
		b.compactSummaryMin[:0], len(pointers),
	)[:len(pointers)]
	b.compactSummaryMax = slices.Grow(
		b.compactSummaryMax[:0], len(pointers),
	)[:len(pointers)]
	b.compactSummaryValid = slices.Grow(
		b.compactSummaryValid[:0], len(pointers),
	)[:len(pointers)]
	if len(pointers) == 0 {
		b.compactSummaryArena = nil
		b.compactSummaryProbe = nil
		p.OnSummaryRow = nil
		p.OnSummaryReset = nil
		p.OnSummaryInvalidate = nil
		return nil
	}
	arenaBytes := 2 * len(pointers) * CompactPrimarySummaryMaxKeyBytes
	if cap(b.compactSummaryArena) != arenaBytes {
		b.compactSummaryArena = make([]byte, arenaBytes)
	} else {
		b.compactSummaryArena = b.compactSummaryArena[:arenaBytes]
		clear(b.compactSummaryArena)
	}
	for i := range pointers {
		start := 2 * i * CompactPrimarySummaryMaxKeyBytes
		middle := start + CompactPrimarySummaryMaxKeyBytes
		end := middle + CompactPrimarySummaryMaxKeyBytes
		b.compactSummaryMin[i] = b.compactSummaryArena[start:start:middle]
		b.compactSummaryMax[i] = b.compactSummaryArena[middle:middle:end]
	}
	b.compactSummaryProbe = make(
		[]byte, 0, compactPrimarySummaryProbeBytes,
	)
	p.OnSummaryRow = b.addCompactPrimarySummaryRow
	p.OnSummaryReset = b.resetCompactPrimarySummaries
	p.OnSummaryInvalidate = b.invalidateCompactPrimarySummaries
	return nil
}

// canonicalOf resolves row i's canonical spelling against the planner heap or
// the borrowed input record it aliases.
func (b *UnifiedPrimaryLeafBuilder) canonicalOf(i int) []byte {
	return b.planner.CanonicalOf(i)
}

func (b *UnifiedPrimaryLeafBuilder) keyAt(i int) []byte {
	return b.planner.KeyAt(i)
}

func (b *UnifiedPrimaryLeafBuilder) overflowAt(i int) (PageRef, bool) {
	ref, ok := b.planner.OverflowAt(i)
	if !ok {
		return PageRef{}, false
	}
	return fromFramePageRef(ref), true
}

func (b *UnifiedPrimaryLeafBuilder) slotAt(i int) uint8 {
	return b.planner.SlotAt(i)
}

// canonicalSpanIndex reuses the planner's tape, canonical workspace, and span
// storage to certify one already-canonical document.
func (b *UnifiedPrimaryLeafBuilder) canonicalSpanIndex(
	src []byte,
) (CanonicalSpanIndex, bool, error) {
	if b == nil || len(src) == 0 || isVRT1Row(src) {
		return CanonicalSpanIndex{}, false, nil
	}
	p := b.ensurePlanner()
	if p.OpaqueValues {
		return CanonicalSpanIndex{}, false, nil
	}
	index, err := p.BuildIndex(src)
	if err != nil {
		return CanonicalSpanIndex{}, false, err
	}
	p.Spans = slices.Grow(p.Spans[:0], len(index.Entries))[:0]
	cert, ok := CanonicalSpanIndexOf(index, &p.WS, p.Spans)
	if !ok {
		return CanonicalSpanIndex{}, false, nil
	}
	p.Spans = cert.Spans()
	return cert, true, nil
}

// CanonicalSpanIndex certifies one already-normalized inline value using the
// builder's bounded tape/workspace.
func (b *UnifiedPrimaryLeafBuilder) CanonicalSpanIndex(
	src []byte,
) (CanonicalSpanIndex, bool, error) {
	return b.canonicalSpanIndex(src)
}

// appendHoleSpans extracts the ordered scalar-leaf spans of one canonical
// document from its tape.
func appendHoleSpans(dst []UnifiedTokenSpan, index vibejson.Index) []UnifiedTokenSpan {
	return primaryleaf.AppendHoleSpans(dst, index)
}

func canonicalIntRenderedLen(value int64) int {
	return primaryleaf.CanonicalIntRenderedLen(value)
}

// extract canonicalizes every record of one window and derives its holes and
// shape.
func (b *UnifiedPrimaryLeafBuilder) extract(records []CommonPrimaryLeafRecord) error {
	p := b.ensurePlanner()
	return mapPrimaryLeafErr(p.Extract(b.syncPlannerRecords(records)))
}

// extractUnplaced ignores mutation-record slots and uses the compact stripe's
// implicit lexical rank when no index geometry is maintained.
func (b *UnifiedPrimaryLeafBuilder) extractUnplaced(
	records []CommonPrimaryLeafRecord,
) error {
	p := b.ensurePlanner()
	return mapPrimaryLeafErr(p.ExtractUnplaced(b.syncPlannerRecords(records)))
}

// extractPrimaryGraph parses graph-builder descriptors directly.
func (b *UnifiedPrimaryLeafBuilder) extractPrimaryGraph(
	records []PrimaryGraphRecord,
	placed bool,
) error {
	b.records = nil
	b.plannerRecords = b.plannerRecords[:0]
	return mapPrimaryLeafErr(b.ensurePlanner().ExtractPrimaryGraph(records, placed))
}

func (b *UnifiedPrimaryLeafBuilder) rowMatchesTemplate(at int, shape *unifiedPrimaryLeafShape) bool {
	return b.planner.RowMatchesTemplate(at, shape)
}

const unifiedBuilderPoolMaxBytes = 512 << 10
const unifiedBuilderPoolMaxSpans = 1 << 17
const unifiedBuilderPoolMaxShapes = 4096

var unifiedPrimaryLeafBuilderPool = memlife.NewPool(
	NewUnifiedPrimaryLeafBuilder,
	(*UnifiedPrimaryLeafBuilder).resetForPool,
)

func acquireUnifiedPrimaryLeafBuilder() *UnifiedPrimaryLeafBuilder {
	return unifiedPrimaryLeafBuilderPool.Get()
}

func releaseUnifiedPrimaryLeafBuilder(b *UnifiedPrimaryLeafBuilder) {
	unifiedPrimaryLeafBuilderPool.Put(b)
}

func (b *UnifiedPrimaryLeafBuilder) resetForPool() bool {
	if b.planner != nil && !b.planner.ResetForPool() {
		return false
	}
	if cap(b.plannerRecords) > CompactPrimaryStripeMaxRows ||
		cap(b.compact.payload) > unifiedBuilderPoolMaxBytes ||
		cap(b.compact.rawDocs) > unifiedBuilderPoolMaxBytes ||
		cap(b.compact.stream.structuralBuf) > unifiedBuilderPoolMaxBytes ||
		cap(b.compact.stream.structuralRows) > CompactPrimaryStripeMaxRows ||
		cap(b.compact.streamValues) > unifiedBuilderPoolMaxSpans {
		return false
	}
	b.plannerRecords = memlife.ResetSlice(b.plannerRecords[:cap(b.plannerRecords)], CompactPrimaryStripeMaxRows)
	b.records = nil // borrowed from the caller

	b.compactSummaryPointers = memlife.ResetSlice(b.compactSummaryPointers[:cap(b.compactSummaryPointers)], PageCatalogMaxSkipIndexes)
	b.compactSummaryMin = memlife.ResetSlice(b.compactSummaryMin[:cap(b.compactSummaryMin)], PageCatalogMaxSkipIndexes)
	b.compactSummaryMax = memlife.ResetSlice(b.compactSummaryMax[:cap(b.compactSummaryMax)], PageCatalogMaxSkipIndexes)
	b.compactSummaryValid = memlife.ReuseCap(b.compactSummaryValid, PageCatalogMaxSkipIndexes)
	b.compactSummaryArena = memlife.ReuseBytes(b.compactSummaryArena, unifiedBuilderPoolMaxBytes)
	b.compactSummaryProbe = memlife.ReuseBytes(b.compactSummaryProbe, unifiedBuilderPoolMaxBytes)

	c := &b.compact
	c.payload = memlife.ReuseBytes(c.payload, unifiedBuilderPoolMaxBytes)
	c.shapeOrder = memlife.ReuseCap(c.shapeOrder, CompactPrimaryStripeMaxRows)
	c.shapeEnds = memlife.ReuseCap(c.shapeEnds, unifiedBuilderPoolMaxShapes)
	c.shapeCodes = memlife.ReuseBytes(c.shapeCodes, CompactPrimaryStripeMaxRows)
	c.streamValues = memlife.ResetSlice(c.streamValues[:cap(c.streamValues)], unifiedBuilderPoolMaxSpans)
	c.counts = memlife.ReuseCap(c.counts, CompactPrimaryStripeMaxRows)
	c.patchHeap = memlife.ReuseBytes(c.patchHeap, unifiedBuilderPoolMaxBytes)
	c.patchEnds = memlife.ReuseCap(c.patchEnds, CompactPrimaryStripeMaxRows)
	c.patchValues = memlife.ResetSlice(c.patchValues[:cap(c.patchValues)], unifiedBuilderPoolMaxSpans)
	c.patchMods = memlife.ResetSlice(c.patchMods[:cap(c.patchMods)], CompactPrimaryStripeMaxRows)
	c.patchGroups = memlife.ResetSlice(c.patchGroups[:cap(c.patchGroups)], unifiedBuilderPoolMaxShapes)
	c.patchStreams = memlife.ReuseBytes(c.patchStreams, unifiedBuilderPoolMaxBytes)
	c.shapeDeltas = memlife.ReuseCap(c.shapeDeltas, unifiedBuilderPoolMaxShapes)
	c.shapeRemap = memlife.ReuseCap(c.shapeRemap, unifiedBuilderPoolMaxShapes)
	c.shapeRaw = memlife.ReuseCap(c.shapeRaw, unifiedBuilderPoolMaxShapes)
	c.rawDocs = memlife.ReuseBytes(c.rawDocs, unifiedBuilderPoolMaxBytes)
	c.rawEnds = memlife.ReuseCap(c.rawEnds, CompactPrimaryStripeMaxRows)
	c.enableVCC1 = false
	c.bulkFSSTEnabled = false
	c.bulkUnionPreferred = false
	c.bulkUnionRecheck = 0
	c.bulkFSSTHints = memlife.ResetSlice(c.bulkFSSTHints[:cap(c.bulkFSSTHints)], 64)
	for i := range c.bulkShapeHints {
		h := &c.bulkShapeHints[i]
		h.Template = memlife.ReuseBytes(h.Template, unifiedBuilderPoolMaxBytes)
		h.SkipMask = 0
		h.Hints = memlife.ResetSlice(h.Hints[:cap(h.Hints)], 128)
	}
	clear(c.bulkShapeSkipHi[:])

	c.stamp.stamps = memlife.ReuseCap(c.stamp.stamps, CompactPrimaryStripeMaxRows)
	c.stamp.entries = memlife.ReuseCap(c.stamp.entries, CompactPrimaryStripeMaxRows)
	c.stamp.section = memlife.ReuseBytes(c.stamp.section, unifiedBuilderPoolMaxBytes)
	c.stamp.ranks = memlife.ReuseCap(c.stamp.ranks, CompactPrimaryStripeMaxRows)

	u := &c.union
	u.payload = memlife.ReuseBytes(u.payload, unifiedBuilderPoolMaxBytes)
	u.eligible = memlife.ReuseCap(u.eligible, CompactPrimaryStripeMaxRows)
	u.shapeRemap = memlife.ReuseCap(u.shapeRemap, unifiedBuilderPoolMaxShapes)
	u.shapeCounts = memlife.ReuseCap(u.shapeCounts, unifiedBuilderPoolMaxShapes)
	u.counts = memlife.ReuseCap(u.counts, CompactPrimaryStripeMaxRows)
	u.shapeEnds = memlife.ReuseCap(u.shapeEnds, unifiedBuilderPoolMaxShapes)
	u.shapeOrder = memlife.ReuseCap(u.shapeOrder, CompactPrimaryStripeMaxRows)
	u.shapeCodes = memlife.ReuseBytes(u.shapeCodes, CompactPrimaryStripeMaxRows)
	u.members = memlife.ReuseCap(u.members, unifiedBuilderPoolMaxSpans)
	u.unionDocs = memlife.ReuseCap(u.unionDocs, CompactPrimaryStripeMaxRows)

	c.vcc.reset()

	st := &c.stream
	for i := range st.data {
		st.data[i] = memlife.ReuseBytes(st.data[i], unifiedBuilderPoolMaxBytes)
	}
	for i := range st.dict {
		st.dict[i] = memlife.ResetSlice(st.dict[i][:cap(st.dict[i])], CompactPrimaryStripeMaxRows)
	}
	st.dictRowIDs = memlife.ReuseCap(st.dictRowIDs, CompactPrimaryStripeMaxRows)
	st.integers = memlife.ReuseCap(st.integers, CompactPrimaryStripeMaxRows)
	st.dates = memlife.ReuseCap(st.dates, CompactPrimaryStripeMaxRows)
	st.noStructural = false
	st.skipFSST = false
	st.skipHighCardDict = false
	st.fsstHintView = nil
	st.fsstHintBody = nil
	st.structuralBuf = memlife.ReuseBytes(st.structuralBuf, unifiedBuilderPoolMaxBytes)
	st.structuralRows = memlife.ResetSlice(st.structuralRows[:cap(st.structuralRows)], CompactPrimaryStripeMaxRows)
	st.tableDict = nil

	m := &b.merge
	m.source = memlife.ReuseCap(m.source, CompactPrimaryStripeMaxRows)
	m.shapeOf = memlife.ReuseCap(m.shapeOf, CompactPrimaryStripeMaxRows)
	m.ordinal = memlife.ReuseCap(m.ordinal, CompactPrimaryStripeMaxRows)
	m.first = memlife.ReuseCap(m.first, unifiedBuilderPoolMaxShapes)
	m.mapped = memlife.ReuseCap(m.mapped, unifiedBuilderPoolMaxShapes)
	m.raw = memlife.ReuseCap(m.raw, unifiedBuilderPoolMaxShapes)
	m.keys = memlife.ReuseBytes(m.keys, unifiedBuilderPoolMaxBytes)
	m.keyEnds = memlife.ReuseCap(m.keyEnds, CompactPrimaryStripeMaxRows)
	m.rawDocs = memlife.ReuseBytes(m.rawDocs, unifiedBuilderPoolMaxBytes)
	m.rawEnds = memlife.ReuseCap(m.rawEnds, CompactPrimaryStripeMaxRows)
	m.keep = false
	m.replaces = false
	m.stored = memlife.ReuseBytes(m.stored, unifiedBuilderPoolMaxBytes)
	m.columns = memlife.ResetSlice(m.columns[:cap(m.columns)], unifiedBuilderPoolMaxSpans)
	m.from = nil
	m.integers = memlife.ReuseCap(m.integers, CompactPrimaryStripeMaxRows)
	return true
}

// CommonPrimaryUnifiedInsertedTrivialBytes reports the exact increase to a
// leaf's no-compression content total for one new inline row.
func CommonPrimaryUnifiedInsertedTrivialBytes(key []byte, valueBytes int) int {
	return primaryleaf.CommonPrimaryUnifiedInsertedTrivialBytes(key, valueBytes)
}

// planLeaf delegates to primaryleaf.UnifiedLeafPlanner.PlanLeaf.
func (b *UnifiedPrimaryLeafBuilder) planLeaf(
	seed [16]byte, window []CommonPrimaryLeafRecord,
) (int, int, error) {
	p := b.ensurePlanner()
	converted := b.syncPlannerRecords(window)
	count, extent, err := p.PlanLeaf(seed, converted)
	if err != nil {
		return 0, 0, mapPrimaryLeafErr(err)
	}
	for i := range window {
		window[i].Slot = converted[i].Slot
	}
	return count, extent, nil
}

// CommonPrimaryUnifiedReplacement is one final same-key overlay value offered
// to the native checkpoint patcher. Key and Value are borrowed for the
// call; Slot is the posting-stable slot already owned by the key.
type CommonPrimaryUnifiedReplacement = primaryleaf.CommonPrimaryUnifiedReplacement

const commonPrimaryUnifiedScalarPatchValid = uint8(1 << 7)

// CommonPrimaryUnifiedScalarPatch is a compact, opaque admission certificate
// for either an exact admitted templated row or one dictionary-neutral scalar
// replacement in that row.
type CommonPrimaryUnifiedScalarPatch = primaryleaf.CommonPrimaryUnifiedScalarPatch

// unifiedScalarPatchValueClass classifies one changed canonical hole in one
// pass.
func unifiedScalarPatchValueClass(value []byte) (cost int, scalar bool) {
	return primaryleaf.ScalarPatchValueClass(value)
}
