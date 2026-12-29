package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibemem/memlife"
)

// The unified primary leaf (class 5) stores every document as canonical
// template rows inside the succinct ordered envelope. The envelope machinery
// — stable cuckoo hash slots, control
// bytes, lexical rank permutation, 7-bit key lengths, overflow bitmap, and
// succinct record boundaries — is reused byte for byte at the wide-class
// geometry (192 normal + 64 stash slots); only the record heap's *value*
// content changes meaning. Between the envelope's checkpoint table and the
// record heap sit the two per-leaf unified sections:
//
//	unifiedStart (the envelope's layout.heapStart for this live count):
//	  u16 templateCount            (≤ 255: row tag 0xFF is the trivial escape)
//	  u16 dictionaryCount          (≤ 128: dict ids occupy token tags 0..127)
//	  u32 templateSectionBytes     (directory + entries)
//	  u32 dictionarySectionBytes   (directory + value spellings)
//	  u32 trivialContentBytes      (exact no-compression fold envelope)
//	template section: cumulative u32 ends (relative to the entry data start),
//	  then per template the document_group entry layout:
//	  u16 holeCount | u16 zero | u32 staticBytes |
//	  (holeCount+1)×u32 cumulative static-segment ends | static bytes
//	dictionary section: cumulative u32 ends + raw canonical value spellings
//	record heap (physically lexical, succinct boundaries as today):
//	  per record: [key bytes][row body]
//	  row body = templateID u8 | token stream         (templated row)
//	           | 0xFF          | canonical JSON bytes (trivial row)
//	           | 32-byte PageRef                      (overflow bitmap set)
//
// The stored logical value of every row is its vibejson canonical form: the
// encoder canonicalizes each input document (already-canonical input is
// detected in the same walk and aliased), and
// every render reproduces exactly those canonical bytes.
const (
	// CommonPrimaryLeafCompact is the production compact-stripe format. It
	// replaces class 5 as the only durable primary-leaf grammar emitted by the
	// current writer.
	CommonPrimaryLeafCompact CommonPrimaryLeafClass = 6
	// CommonPrimaryLeafColumnar is the native "VCSB" typed columnar leaf format.
	// It stores sorted primary keys in a restart-anchor front-coded block paired
	// with a canonical columnbatch VCSB stripe for zero-JSON typed storage and
	// column projection pushdown.
	CommonPrimaryLeafColumnar CommonPrimaryLeafClass = 7

	// commonPrimaryUnifiedHeaderBytes frames the unified sections used by the
	// leaf-planning byte estimator.
	commonPrimaryUnifiedHeaderBytes = 16

	// unifiedTokenDictLimit caps dictionary ids in the leaf-planning estimator.
	unifiedTokenDictLimit = 128
	// unifiedTokenShortMax bounds inline short literal lengths for scalar patch
	// token-width classification.
	unifiedTokenShortMax = 120

	// unifiedMaxTemplates caps template ids at the values a row's leading byte
	// can name without colliding with the trivial tag.
	unifiedMaxTemplates = 255
	// unifiedNarrowExtentMaxRows caps rows in a 4 KiB extent. The envelope's
	// one-byte select checkpoints (commonPrimaryLeafLayoutFor keys the width on
	// extent == 4 KiB) encode a bitmap position of (offset>>8) + boundaryIndex;
	// at 4 KiB the offset contributes at most 15, so boundaries beyond 240 rows
	// could overflow the byte and panic the checkpoint builder.
	unifiedNarrowExtentMaxRows = 240
)

// unifiedPrimaryLeafRow is the per-row plan the builder extracts once per
// window: where the canonical spelling lives (aliased from the input when the
// input is already canonical, otherwise in the builder heap), the row's hole
// spans within that spelling, its shape, and the typed token-stream cost
// without dictionary participation (the trivial-row predicate operand).
type unifiedPrimaryLeafRow struct {
	heapOff      int32 // -1: canonical bytes alias the input record
	length       int32
	spanStart    int32
	spanEnd      int32
	shape        int32 // -1 for overflow rows, which carry no canonical bytes
	tokensNoDict int32
}

// unifiedPrimaryLeafShape is one distinct skeleton in the current window,
// content-addressed by its static segments (hash-routed candidates are byte
// compared, never trusted by fingerprint — the shapeTapeConforms discipline).
type unifiedPrimaryLeafShape struct {
	firstRow    int
	holes       int
	staticBytes int
	// entryBytes is the template-entry cost 8 + (holes+1)·4 + staticBytes,
	// exactly the document_group entry layout this class reuses.
	entryBytes int
	// template is the stored entry of a shape taken over from an encoded leaf.
	// firstRow then holds no canonical text.
	template []byte
}

// unifiedPrefixPlan is the deterministic derivation for one row prefix: which
// shapes template, in which id order, with which dictionary, and how many
// bytes each section and the heap take. It is a pure function of the prefix's
// rows, which is what makes bulk build and the later fold
// share one encoder.
type unifiedPrefixPlan struct {
	count           int
	templated       []int32 // shape → template id, -1 when trivial/absent
	templateShapes  []int   // template id → shape
	templateBytes   int     // directory + entries
	dictionaryBytes int     // directory + spellings
	heapBytes       int     // keys (with escape bytes) + row bodies
	contentBytes    int     // header + sections + heap
	trivialRows     int
	liveRows        int
}

// UnifiedPrimaryLeafBuilder holds the reusable scratch one bulk build (or,
// later, one fold) needs to stage unified leaves without per-leaf allocation
// churn: tape storage, the canonical workspace, the canonical-bytes heap for
// rewritten documents, hole spans, shape and dictionary derivation state.
type UnifiedPrimaryLeafBuilder struct {
	indexStore   []vibejson.IndexEntry
	ws           CanonicalWorkspace
	opaqueValues bool
	vrt1Shape    int

	typedDocument func(dst, row []byte) ([]byte, error)
	heap          []byte
	spans         []UnifiedTokenSpan
	rows          []unifiedPrimaryLeafRow
	shapes        []unifiedPrimaryLeafShape
	records       []CommonPrimaryLeafRecord
	graphRecords  []PrimaryGraphRecord
	graphPlaced   bool
	unplaced      bool
	plan          unifiedPrefixPlan
	shapeRows     []int32
	shapeSavings  []int64
	counts        bytemap.Table[int]
	dictionary    []unifiedDictionaryCandidate
	dictionaryID  bytemap.Table[uint8]
	patchValues   []unifiedPrimaryPatchValueDelta
	patchInteger  [24]byte
	compact       compactPrimaryBuildScratch
	merge         compactPrimaryMergeScratch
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
		indexStore: make([]vibejson.IndexEntry, 0, 64),
	}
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
	b.opaqueValues = enabled
	return nil
}

// SetTypedDocument makes the builder store VRT1 tuples as the documents that
// render returns, appended to dst, so that a leaf holds one set of columns
// however its rows arrived. Without it tuples share one raw column. Call it
// only while the builder is idle.
func (b *UnifiedPrimaryLeafBuilder) SetTypedDocument(render func(dst, row []byte) ([]byte, error)) {
	b.typedDocument = render
}

// isVRT1Row reports whether src is a VRT1 binary tuple. Its first byte cannot
// start a JSON document, so a leaf may mix both: documents are shredded into
// VCS1 columns, and tuples share one raw shape compressed by StructuralVRT1.
func isVRT1Row(src []byte) bool {
	return len(src) >= vrt1TupleHeaderBytes &&
		src[0] == 'V' && src[1] == 'R' && src[2] == 'T' && src[3] == '1' && src[4] == 1
}

// SetCompactPrimarySummaries fixes the canonical path order used by compact
// stripe min/max metadata. Call it only while the builder is idle. The paths
// are copied; their compiled bytecode remains immutable and safe to share.
func (b *UnifiedPrimaryLeafBuilder) SetCompactPrimarySummaries(
	pointers []vibejson.CompiledPointer,
) error {
	if b == nil || len(pointers) > PageCatalogMaxSkipIndexes ||
		b.opaqueValues && len(pointers) != 0 {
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
	return nil
}

// unifiedRowInWholeHeap is the heapOff of a row whose spans address the heap
// as a whole. It has no spelling of its own.
const unifiedRowInWholeHeap = -2

// canonicalOf resolves row i's canonical spelling against the builder heap or
// the borrowed input record it aliases.
func (b *UnifiedPrimaryLeafBuilder) canonicalOf(i int) []byte {
	row := &b.rows[i]
	if row.heapOff < 0 {
		if row.heapOff == unifiedRowInWholeHeap {
			return b.heap
		}
		return b.inlineValueAt(i)[:row.length]
	}
	return b.heap[row.heapOff : int(row.heapOff)+int(row.length)]
}

func (b *UnifiedPrimaryLeafBuilder) keyAt(i int) []byte {
	if b.graphRecords != nil {
		return b.graphRecords[i].keyBytes()
	}
	return b.records[i].Key
}

func (b *UnifiedPrimaryLeafBuilder) inlineValueAt(i int) []byte {
	if b.graphRecords != nil {
		return b.graphRecords[i].valueBytes()
	}
	return b.records[i].Value.Inline
}

func (b *UnifiedPrimaryLeafBuilder) overflowAt(i int) (PageRef, bool) {
	if b.graphRecords != nil {
		return PageRef{}, false
	}
	value := b.records[i].Value
	return value.Overflow, value.IsOverflow()
}

func (b *UnifiedPrimaryLeafBuilder) slotAt(i int) uint8 {
	if b.graphRecords != nil {
		if b.graphPlaced {
			return uint8(i)
		}
		return 0
	}
	if b.unplaced {
		return 0
	}
	return b.records[i].Slot
}

// buildIndex builds a tape over src, growing the reusable entry storage on
// ErrIndexFull exactly as the compact builder does.
func (b *UnifiedPrimaryLeafBuilder) buildIndex(src []byte) (vibejson.Index, error) {
	for {
		index, err := vibejson.BuildIndex(src, b.indexStore[:cap(b.indexStore)])
		if err == nil {
			b.indexStore = index.Entries
			return index, nil
		}
		if !errors.Is(err, document.ErrIndexFull) {
			return vibejson.Index{}, err
		}
		grown := cap(b.indexStore) * 2
		if grown < 64 {
			grown = 64
		}
		b.indexStore = make([]vibejson.IndexEntry, 0, grown)
	}
}

// canonicalSpanIndex reuses the builder's tape, canonical workspace, and span
// storage to certify one already-canonical document. It is the allocation-free
// single-row sibling of extract: compact replacement qualification needs only
// the scalar spans and must not make a temporary one-record slice escape once
// per replacement.
func (b *UnifiedPrimaryLeafBuilder) canonicalSpanIndex(
	src []byte,
) (CanonicalSpanIndex, bool, error) {
	if b == nil || b.opaqueValues || len(src) == 0 {
		return CanonicalSpanIndex{}, false, nil
	}
	if isVRT1Row(src) {
		return CanonicalSpanIndex{}, false, nil
	}
	index, err := b.buildIndex(src)
	if err != nil {
		return CanonicalSpanIndex{}, false, err
	}
	b.spans = slices.Grow(b.spans[:0], len(index.Entries))[:0]
	canonical, ok := CanonicalSpanIndexOf(index, &b.ws, b.spans)
	if !ok {
		return CanonicalSpanIndex{}, false, nil
	}
	b.spans = canonical.spans
	return canonical, true, nil
}

// CanonicalSpanIndex certifies one already-normalized inline value using the
// builder's bounded tape/workspace. Durable batch admission uses this wrapper
// while the table writer is held so the compact stripe verifier can reuse
// the same scalar-hole certificate as the concurrent replacement lane.
func (b *UnifiedPrimaryLeafBuilder) CanonicalSpanIndex(
	src []byte,
) (CanonicalSpanIndex, bool, error) {
	return b.canonicalSpanIndex(src)
}

// appendHoleSpans extracts the ordered scalar-leaf spans of one canonical
// document from its tape. A hole is a non-key tape leaf with Next == 1, which
// places holes at scalar leaves of arbitrary depth and makes empty containers
// holes too — nesting never disqualifies.
func appendHoleSpans(dst []UnifiedTokenSpan, index vibejson.Index) []UnifiedTokenSpan {
	for i := range index.Entries {
		e := &index.Entries[i]
		if e.Flags()&document.TapeFlagKey != 0 || e.Next != 1 {
			continue
		}
		dst = append(dst, UnifiedTokenSpan{Start: e.Start, End: e.End})
	}
	return dst
}

func canonicalIntRenderedLen(value int64) int {
	sign := 0
	var magnitude uint64
	if value < 0 {
		sign = 1
		magnitude = uint64(-(value + 1)) + 1
	} else {
		magnitude = uint64(value)
	}
	digits := 1
	for magnitude >= 10 {
		magnitude /= 10
		digits++
	}
	return sign + digits
}

// zigzagVarintLen is the encoded byte length of AppendZigzagVarint(v).
func zigzagVarintLen(v int64) int {
	u := uint64(v)<<1 ^ uint64(v>>63)
	n := 1
	for u >= 0x80 {
		u >>= 7
		n++
	}
	return n
}

// unifiedTypedTokenCost is the token byte cost of one hole spelling without
// dictionary participation.
func unifiedTypedTokenCost(v []byte) int {
	cost, _ := unifiedScalarPatchValueClass(v)
	return cost
}

// unifiedDictionaryEligible is the single policy gate shared by the full
// planner and the checkpoint patch certificate. Canonical integers and the
// one-byte typed spellings are excluded so width-changing integer updates
// remain locally plan-stable and dictionary slots only hold compressible values.
func unifiedDictionaryEligible(v []byte) bool {
	_, scalar := unifiedScalarPatchValueClass(v)
	return !scalar
}

// unifiedStaticSegmentsEqual reports whether a (with aSpans) has the same
// static byte segments between/around its spans as b (with bSpans).
func unifiedStaticSegmentsEqual(a []byte, aSpans []UnifiedTokenSpan, b []byte, bSpans []UnifiedTokenSpan) bool {
	if len(aSpans) != len(bSpans) {
		return false
	}
	pa, pb := uint32(0), uint32(0)
	for i := 0; i <= len(aSpans); i++ {
		ea, eb := uint32(len(a)), uint32(len(b))
		if i < len(aSpans) {
			ea, eb = aSpans[i].Start, bSpans[i].Start
		}
		if !bytes.Equal(a[pa:ea], b[pb:eb]) {
			return false
		}
		if i < len(aSpans) {
			pa, pb = aSpans[i].End, bSpans[i].End
		}
	}
	return true
}

// shapeEqual reports whether rows a and b share one skeleton: identical hole
// counts and identical static bytes between (and around) the holes.
func (b *UnifiedPrimaryLeafBuilder) shapeEqual(a, bi int) bool {
	ra, rb := &b.rows[a], &b.rows[bi]
	return unifiedStaticSegmentsEqual(
		b.canonicalOf(a), b.spans[ra.spanStart:ra.spanEnd],
		b.canonicalOf(bi), b.spans[rb.spanStart:rb.spanEnd],
	)
}

// extract canonicalizes every record of one window and derives its holes and
// shape. Records are borrowed until the next extract call. Already-canonical
// input skips the render (stored and rendered bytes are
// canonical by construction); everything else renders once into the builder
// heap, whose offsets — not slices — the rows keep, so heap growth during
// later rows cannot invalidate earlier references.
func (b *UnifiedPrimaryLeafBuilder) extract(records []CommonPrimaryLeafRecord) error {
	b.records = records
	b.graphRecords = nil
	b.graphPlaced = false
	b.unplaced = false
	return b.extractRows(len(records))
}

// extractUnplaced ignores mutation-record slots and uses the compact stripe's
// implicit lexical rank when no index geometry is maintained.
func (b *UnifiedPrimaryLeafBuilder) extractUnplaced(
	records []CommonPrimaryLeafRecord,
) error {
	b.records = records
	b.graphRecords = nil
	b.graphPlaced = false
	b.unplaced = true
	return b.extractRows(len(records))
}

// extractPrimaryGraph parses graph-builder descriptors directly. This avoids
// expanding every 32-byte immutable descriptor into an 88-byte mutation
// record solely to feed the shared compact encoder.
func (b *UnifiedPrimaryLeafBuilder) extractPrimaryGraph(
	records []PrimaryGraphRecord,
	placed bool,
) error {
	b.records = nil
	b.graphRecords = records
	b.graphPlaced = placed
	b.unplaced = false
	return b.extractRows(len(records))
}

func (b *UnifiedPrimaryLeafBuilder) extractRows(count int) error {
	b.heap = b.heap[:0]
	b.spans = b.spans[:0]
	b.rows = slices.Grow(b.rows[:0], count)[:0]
	b.shapes = b.shapes[:0]
	b.vrt1Shape = 0
	b.resetCompactPrimarySummaries()
	if b.compact.bulkShapeOn && !b.opaqueValues && len(b.compactSummaryPointers) == 0 && count > 0 {
		if b.extractRowsFixedSchema(count) {
			return nil
		}
		b.heap = b.heap[:0]
		b.spans = b.spans[:0]
		b.rows = b.rows[:0]
		b.shapes = b.shapes[:0]
		b.vrt1Shape = 0
		b.resetCompactPrimarySummaries()
	}
	for i := range count {
		if err := b.extractRow(i, count); err != nil {
			return err
		}
	}
	return nil
}

// extractRowsFixedSchema populates b.rows, b.spans, and a single shared shape
// directly from precomputed segment/hole lengths with zero JSON parsing.
// Returns false on any mismatch so the caller falls back to full extractRow.
func (b *UnifiedPrimaryLeafBuilder) extractRowsFixedSchema(count int) bool {
	holes := b.compact.bulkShapeHoles
	staticBytes := b.compact.bulkShapeStatic
	segLens := b.compact.bulkShapeSegLens
	holeLens := b.compact.bulkShapeHoleLens
	if holes <= 0 || len(segLens) != holes+1 || len(holeLens) < count*holes {
		return false
	}
	b.spans = slices.Grow(b.spans[:0], count*holes)[:0]
	hOff := 0
	for i := range count {
		key := b.keyAt(i)
		inline := b.inlineValueAt(i)
		_, overflow := b.overflowAt(i)
		if overflow || len(key) == 0 || len(key) > CommonPrimaryLeafMaxKeyBytes ||
			len(inline) == 0 || isVRT1Row(inline) {
			return false
		}
		if i != 0 && bytes.Compare(b.keyAt(i-1), key) >= 0 {
			return false
		}
		spanStart := len(b.spans)
		var pos uint32
		hl := holeLens[hOff : hOff+holes]
		for h := range holes {
			pos += uint32(segLens[h])
			end := pos + uint32(hl[h])
			b.spans = append(b.spans, UnifiedTokenSpan{Start: pos, End: end})
			pos = end
		}
		pos += uint32(segLens[holes])
		if pos != uint32(len(inline)) {
			return false
		}
		b.rows = append(b.rows, unifiedPrimaryLeafRow{
			heapOff:   -1,
			length:    int32(len(inline)),
			spanStart: int32(spanStart),
			spanEnd:   int32(spanStart + holes),
			shape:     0,
		})
		hOff += holes
	}
	b.shapes = append(b.shapes, unifiedPrimaryLeafShape{
		firstRow:    0,
		holes:       holes,
		staticBytes: staticBytes,
		entryBytes:  8 + (holes+1)*4 + staticBytes,
	})
	return true
}

// extractRow canonicalizes record i, which must follow every earlier record,
// and appends its plan.
func (b *UnifiedPrimaryLeafBuilder) extractRow(i, count int) error {
	key := b.keyAt(i)
	inline := b.inlineValueAt(i)
	_, overflow := b.overflowAt(i)
	if len(key) == 0 || len(key) > CommonPrimaryLeafMaxKeyBytes {
		return fmt.Errorf("%w: unified leaf key", ErrInvalidWrite)
	}
	if i != 0 && bytes.Compare(b.keyAt(i-1), key) >= 0 {
		return fmt.Errorf("%w: unified leaf keys not lexical", ErrInvalidWrite)
	}
	if overflow {
		// Overflow rows carry a chain reference, never canonical bytes; the
		// chain itself holds the canonical spelling and the row takes
		// no part in the template census.
		b.rows = append(b.rows, unifiedPrimaryLeafRow{heapOff: -1, shape: -1})
		b.invalidateCompactPrimarySummaries()
		return nil
	}
	if len(inline) == 0 {
		return fmt.Errorf("%w: unified leaf empty value", ErrInvalidWrite)
	}
	heapOff := -1
	if b.typedDocument != nil && !b.opaqueValues && isVRT1Row(inline) {
		// A tuple of another layout than the table's stays as it is.
		start := len(b.heap)
		if heap, err := b.typedDocument(b.heap, inline); err == nil {
			b.heap, heapOff = heap, start
			inline = heap[start:len(heap):len(heap)]
		}
	}
	if b.opaqueValues || isVRT1Row(inline) {
		if len(inline) > math.MaxInt32 {
			return fmt.Errorf("%w: opaque unified leaf value", ErrInvalidWrite)
		}
		row := unifiedPrimaryLeafRow{
			heapOff:   -1,
			length:    int32(len(inline)),
			spanStart: int32(len(b.spans)),
			// Keep the legacy unified planner on its trivial row escape
			// without inspecting the bytes as JSON scalar spellings.
			tokensNoDict: math.MaxInt32,
		}
		b.spans = append(b.spans, UnifiedTokenSpan{
			Start: 0, End: uint32(len(inline)),
		})
		row.spanEnd = int32(len(b.spans))
		b.rows = append(b.rows, row)
		at := len(b.rows) - 1
		if b.opaqueValues {
			if len(b.shapes) == 0 {
				b.shapes = append(b.shapes, unifiedPrimaryLeafShape{
					firstRow: at,
					holes:    1,
					// Header plus two zero-length static segment ends.
					entryBytes: 8 + 2*4,
				})
			}
			b.rows[at].shape = 0
			return nil
		}
		shapeIdx := b.vrt1Shape - 1
		if shapeIdx < 0 || shapeIdx >= len(b.shapes) || b.shapes[shapeIdx].holes != 1 || b.shapes[shapeIdx].staticBytes != 0 {
			shapeIdx = len(b.shapes)
			b.shapes = append(b.shapes, unifiedPrimaryLeafShape{
				firstRow:   at,
				holes:      1,
				entryBytes: 8 + 2*4,
			})
			b.vrt1Shape = shapeIdx + 1
		}
		b.rows[at].shape = int32(shapeIdx)
		return nil
	}
	index, err := b.buildIndex(inline)
	if err != nil {
		return err
	}
	// buildIndex validates raw UTF-8. This check is deliberately adjacent
	// to that successful admission so the private checker can skip a
	// second UTF-8 validation pass over each unescaped string.
	canonicalInput := b.compact.bulkCanonical && heapOff < 0
	if !canonicalInput {
		canonicalInput = indexIsCanonicalValidatedTape(index, &b.ws)
	}
	if err := b.addCompactPrimarySummaryRow(inline); err != nil {
		return err
	}
	row := unifiedPrimaryLeafRow{heapOff: int32(heapOff)}
	if canonicalInput {
		row.length = int32(len(inline))
	} else {
		off := len(b.heap)
		b.heap, err = AppendCanonicalIndexed(b.heap, index, &b.ws)
		if err != nil {
			return err
		}
		row.heapOff = int32(off)
		row.length = int32(len(b.heap) - off)
		// The hole spans must address the canonical spelling, so the
		// rewritten document is re-indexed over its canonical bytes.
		index, err = b.buildIndex(b.heap[off:len(b.heap):len(b.heap)])
		if err != nil {
			return err
		}
	}
	// Use a small first-row estimate for uniform schemas. Bound the
	// estimate for mixed shapes and let append handle wider documents.
	if len(b.spans) == 0 && cap(b.spans) < count {
		width := min(32, (len(index.Entries)+1)/2)
		b.spans = slices.Grow(b.spans, count*width)
	}
	row.spanStart = int32(len(b.spans))
	b.spans = appendHoleSpans(b.spans, index)
	row.spanEnd = int32(len(b.spans))
	canonical := inline
	if row.heapOff >= 0 {
		canonical = b.heap[row.heapOff : int(row.heapOff)+int(row.length)]
	}
	tokens := 0
	staticBytes := int(row.length)
	for _, span := range b.spans[row.spanStart:row.spanEnd] {
		tokens += unifiedTypedTokenCost(canonical[span.Start:span.End])
		staticBytes -= int(span.End - span.Start)
	}
	row.tokensNoDict = int32(tokens)
	b.rows = append(b.rows, row)
	at := len(b.rows) - 1
	shape := b.findShape(at)
	if shape < 0 {
		holes := int(row.spanEnd - row.spanStart)
		b.shapes = append(b.shapes, unifiedPrimaryLeafShape{
			firstRow: at, holes: holes, staticBytes: staticBytes,
			// The template-entry cost, verified against the reused
			// document_group entry layout: 8 header bytes, one u32 per
			// segment end (holes+1), and the static bytes.
			entryBytes: 8 + (holes+1)*4 + staticBytes,
		})
		shape = len(b.shapes) - 1
	}
	b.rows[at].shape = int32(shape)
	return nil
}

// findShape returns the shape row at belongs to, or -1 for a new one.
func (b *UnifiedPrimaryLeafBuilder) findShape(at int) int {
	for s := range b.shapes {
		shape := &b.shapes[s]
		if shape.template != nil && b.rowMatchesTemplate(at, shape) ||
			shape.template == nil && b.shapeEqual(shape.firstRow, at) {
			return s
		}
	}
	return -1
}

// unifiedTemplateView resolves one template entry: hole count, the cumulative
// static-segment end table, and the static bytes.
type unifiedTemplateView struct {
	holes  int
	ends   []byte
	static []byte
}

func unifiedMatchesTemplate(
	canonical []byte,
	spans []UnifiedTokenSpan,
	entry unifiedTemplateView,
) bool {
	if len(spans) != entry.holes {
		return false
	}
	canonicalPrevious, staticPrevious := uint32(0), uint32(0)
	for i := 0; i <= len(spans); i++ {
		canonicalEnd := uint32(len(canonical))
		if i < len(spans) {
			canonicalEnd = spans[i].Start
		}
		staticEnd := binary.LittleEndian.Uint32(entry.ends[i*4:])
		if !bytes.Equal(
			canonical[canonicalPrevious:canonicalEnd],
			entry.static[staticPrevious:staticEnd],
		) {
			return false
		}
		if i < len(spans) {
			canonicalPrevious = spans[i].End
		}
		staticPrevious = staticEnd
	}
	return true
}

// rowMatchesTemplate reports whether row at has the static bytes of a stored
// template.
func (b *UnifiedPrimaryLeafBuilder) rowMatchesTemplate(at int, shape *unifiedPrimaryLeafShape) bool {
	row := &b.rows[at]
	ends := shape.template[8:]
	return unifiedMatchesTemplate(
		b.canonicalOf(at), b.spans[row.spanStart:row.spanEnd],
		unifiedTemplateView{holes: shape.holes, ends: ends, static: ends[(shape.holes+1)*4:]},
	)
}

const (
	unifiedBuilderPoolMaxBytes  = 512 << 10
	unifiedBuilderPoolMaxSpans  = 1 << 17
	unifiedBuilderPoolMaxTable  = 65536
	unifiedBuilderPoolMaxShapes = 4096
)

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
	if b.counts.SlotCount() > unifiedBuilderPoolMaxTable || b.counts.ArenaBytes() > unifiedBuilderPoolMaxBytes ||
		b.dictionaryID.SlotCount() > unifiedBuilderPoolMaxTable || b.dictionaryID.ArenaBytes() > unifiedBuilderPoolMaxBytes ||
		cap(b.compact.stream.dictionaryTable) > unifiedBuilderPoolMaxTable ||
		cap(b.compact.stream.dictionaryStamp) > unifiedBuilderPoolMaxTable {
		return false
	}
	if cap(b.heap) > unifiedBuilderPoolMaxBytes ||
		cap(b.spans) > unifiedBuilderPoolMaxSpans ||
		cap(b.rows) > CompactPrimaryStripeMaxRows ||
		cap(b.shapes) > unifiedBuilderPoolMaxShapes ||
		cap(b.records) > CompactPrimaryStripeMaxRows ||
		cap(b.ws.scratch) > unifiedBuilderPoolMaxBytes ||
		cap(b.compact.payload) > unifiedBuilderPoolMaxBytes ||
		cap(b.compact.overflow) > unifiedBuilderPoolMaxBytes ||
		cap(b.compact.rawDocs) > unifiedBuilderPoolMaxBytes ||
		cap(b.compact.stream.structuralBuf) > unifiedBuilderPoolMaxBytes ||
		cap(b.compact.stream.structuralRows) > CompactPrimaryStripeMaxRows ||
		cap(b.compact.streamValues) > unifiedBuilderPoolMaxSpans {
		return false
	}
	b.indexStore = memlife.ResetSlice(b.indexStore[:cap(b.indexStore)], 16384)
	b.ws.members = memlife.ReuseCap(b.ws.members, 16384)
	b.ws.aux = memlife.ReuseCap(b.ws.aux, 16384)
	b.ws.scratch = memlife.ReuseBytes(b.ws.scratch, unifiedBuilderPoolMaxBytes)
	b.opaqueValues = false
	b.vrt1Shape = 0
	b.typedDocument = nil
	b.heap = memlife.ReuseBytes(b.heap, unifiedBuilderPoolMaxBytes)
	b.spans = memlife.ReuseCap(b.spans, unifiedBuilderPoolMaxSpans)
	b.rows = memlife.ReuseCap(b.rows, CompactPrimaryStripeMaxRows)
	b.shapes = memlife.ResetSlice(b.shapes[:cap(b.shapes)], unifiedBuilderPoolMaxShapes)
	b.records = memlife.ResetSlice(b.records[:cap(b.records)], CompactPrimaryStripeMaxRows)
	b.graphRecords = nil
	b.graphPlaced = false
	b.unplaced = false
	b.plan = unifiedPrefixPlan{
		templated:      memlife.ReuseCap(b.plan.templated, unifiedBuilderPoolMaxShapes),
		templateShapes: memlife.ReuseCap(b.plan.templateShapes, unifiedBuilderPoolMaxShapes),
	}
	b.shapeRows = memlife.ReuseCap(b.shapeRows, unifiedBuilderPoolMaxShapes)
	b.shapeSavings = memlife.ReuseCap(b.shapeSavings, unifiedBuilderPoolMaxShapes)
	b.counts.Reset()
	b.dictionary = memlife.ResetSlice(b.dictionary[:cap(b.dictionary)], unifiedBuilderPoolMaxShapes)
	b.dictionaryID.Reset()
	b.patchValues = memlife.ResetSlice(b.patchValues[:cap(b.patchValues)], CompactPrimaryStripeMaxRows)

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
	c.overflow = memlife.ReuseBytes(c.overflow, unifiedBuilderPoolMaxBytes)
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
	c.bulkCanonical = false
	c.bulkFSSTHints = memlife.ResetSlice(c.bulkFSSTHints[:cap(c.bulkFSSTHints)], 64)
	for i := range c.bulkShapeHints {
		h := &c.bulkShapeHints[i]
		h.template = memlife.ReuseBytes(h.template, unifiedBuilderPoolMaxBytes)
		h.skipMask = 0
		h.hints = memlife.ResetSlice(h.hints[:cap(h.hints)], 64)
	}
	c.bulkShapeOn = false
	c.bulkShapeHoles = 0
	c.bulkShapeStatic = 0
	c.bulkShapeSegLens = nil
	c.bulkShapeHoleLens = nil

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
	u.rowMemStart = memlife.ReuseCap(u.rowMemStart, CompactPrimaryStripeMaxRows)
	u.rowMemEnd = memlife.ReuseCap(u.rowMemEnd, CompactPrimaryStripeMaxRows)
	u.keyHeap = memlife.ReuseBytes(u.keyHeap, unifiedBuilderPoolMaxBytes)
	u.keySpans = memlife.ReuseCap(u.keySpans, unifiedBuilderPoolMaxSpans)
	u.keyBuckets = memlife.ReuseCap(u.keyBuckets, unifiedBuilderPoolMaxTable)
	u.keys = memlife.ReuseCap(u.keys, unifiedBuilderPoolMaxShapes)
	u.unquotedHeap = memlife.ReuseBytes(u.unquotedHeap, unifiedBuilderPoolMaxBytes)
	u.order = memlife.ReuseCap(u.order, unifiedBuilderPoolMaxShapes)
	u.oldToNew = memlife.ReuseCap(u.oldToNew, unifiedBuilderPoolMaxShapes)
	u.unionRows = memlife.ReuseCap(u.unionRows, CompactPrimaryStripeMaxRows)
	u.denseMap = memlife.ReuseCap(u.denseMap, unifiedBuilderPoolMaxShapes)
	u.rowCols = memlife.ReuseCap(u.rowCols, unifiedBuilderPoolMaxSpans)
	u.colPop = memlife.ReuseCap(u.colPop, unifiedBuilderPoolMaxShapes)
	u.varIndex = memlife.ReuseCap(u.varIndex, unifiedBuilderPoolMaxShapes)
	u.always = memlife.ReuseBytes(u.always, unifiedBuilderPoolMaxBytes)
	u.rawMasks = memlife.ReuseBytes(u.rawMasks, unifiedBuilderPoolMaxBytes)
	u.dictMasks = memlife.ReuseBytes(u.dictMasks, unifiedBuilderPoolMaxBytes)
	u.dictBuckets = memlife.ReuseCap(u.dictBuckets, unifiedBuilderPoolMaxTable)

	v := &c.vcc
	v.reset()
	v.intVals = memlife.ResetSlice(v.intVals[:cap(v.intVals)], unifiedBuilderPoolMaxShapes)
	v.intFlat = memlife.ReuseCap(v.intFlat, unifiedBuilderPoolMaxSpans)
	v.dateVals = memlife.ResetSlice(v.dateVals[:cap(v.dateVals)], unifiedBuilderPoolMaxShapes)
	v.dateFlat = memlife.ReuseCap(v.dateFlat, unifiedBuilderPoolMaxSpans)
	v.dictIDs = memlife.ResetSlice(v.dictIDs[:cap(v.dictIDs)], unifiedBuilderPoolMaxShapes)
	v.dictFlat = memlife.ReuseCap(v.dictFlat, unifiedBuilderPoolMaxSpans)
	v.deltas = memlife.ReuseCap(v.deltas, CompactPrimaryStripeMaxRows)
	v.fdCounts = memlife.ReuseCap(v.fdCounts, unifiedBuilderPoolMaxTable)
	v.fdWinner = memlife.ReuseCap(v.fdWinner, unifiedBuilderPoolMaxTable)
	v.fdBestWinner = memlife.ReuseCap(v.fdBestWinner, unifiedBuilderPoolMaxTable)
	v.fdBuf = memlife.ReuseBytes(v.fdBuf, unifiedBuilderPoolMaxBytes)
	v.deltaBuf = memlife.ReuseBytes(v.deltaBuf, unifiedBuilderPoolMaxBytes)

	st := &c.stream
	clear(st.candidates[:])
	for i := range st.data {
		st.data[i] = memlife.ReuseBytes(st.data[i], unifiedBuilderPoolMaxBytes)
	}
	for i := range st.dict {
		st.dict[i] = memlife.ResetSlice(st.dict[i][:cap(st.dict[i])], CompactPrimaryStripeMaxRows)
	}
	st.dictRowIDs = memlife.ReuseCap(st.dictRowIDs, CompactPrimaryStripeMaxRows)
	st.dictOrder = memlife.ReuseCap(st.dictOrder, CompactPrimaryStripeMaxRows)
	st.dictRemap = memlife.ReuseCap(st.dictRemap, CompactPrimaryStripeMaxRows)
	for i := range st.alphabet {
		st.alphabet[i] = memlife.ReuseBytes(st.alphabet[i], unifiedBuilderPoolMaxBytes)
	}
	st.integers = memlife.ReuseCap(st.integers, CompactPrimaryStripeMaxRows)
	st.dates = memlife.ReuseCap(st.dates, CompactPrimaryStripeMaxRows)
	st.parsed = memlife.ReuseCap(st.parsed, CompactPrimaryStripeMaxRows)
	st.noStructural = false
	st.skipFSST = false
	st.skipHighCardDict = false
	st.fsstHintView = nil
	st.fsstHintBody = nil
	st.structuralBuf = memlife.ReuseBytes(st.structuralBuf, unifiedBuilderPoolMaxBytes)
	st.structuralRows = memlife.ResetSlice(st.structuralRows[:cap(st.structuralRows)], CompactPrimaryStripeMaxRows)
	st.tableDict = nil
	st.tableDictScratch = nil

	m := &b.merge
	m.records = memlife.ResetSlice(m.records[:cap(m.records)], CompactPrimaryStripeMaxRows)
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
