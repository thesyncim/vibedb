package storeio

import (
	"bytes"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibecodec/primaryleaf"
)

const unifiedRowInWholeHeap = -2

// CompactPrimaryChange is one put or delete merged into an encoded leaf.
type CompactPrimaryChange struct {
	Key    []byte
	Value  CommonPrimaryLeafValue
	Remove bool
}

// compactPrimaryMergeScratch is the merge's reusable storage.
type compactPrimaryMergeScratch struct {
	records []CommonPrimaryLeafRecord
	source  []int32 // merged row -> base row, or ^change
	shapeOf []uint16
	ordinal []uint16
	first   []int32 // base shape -> its first span
	mapped  []int32 // base shape -> builder shape, or -1
	raw     []bool  // base shape -> whether its rows are one value with no template
	keys    []byte
	keyEnds []uint32
	rawDocs []byte
	rawEnds []uint32

	keep      bool // see SetKeepCodecs
	replaces  bool // the changes only replace rows
	stored    []byte
	columns   []compactStreamView // the stored columns, while a merge takes them over
	from      *CompactPrimaryStripeView
	integers  []int64
	cpSpans   []compactprimary.TokenSpan
	rowShapes []int32
}

// MergesColumns reports whether b can merge changes into stored columns.
func (b *UnifiedPrimaryLeafBuilder) MergesColumns() bool {
	return b != nil && len(b.compactSummaryPointers) == 0
}

// CanMergeCompactPrimaryStripe reports whether MergeCompactPrimaryStripe can
// rewrite base. Stamped rows and min/max summaries need the whole document.
func CanMergeCompactPrimaryStripe(base *CompactPrimaryStripeView, builder *UnifiedPrimaryLeafBuilder) bool {
	return base != nil && !base.stamped && builder.MergesColumns()
}

// MergeCompactPrimaryStripe encodes base with changes applied: the page that
// EncodeBestCompactPrimaryStripe returns for the same rows. Rows that don't
// change move from the stored columns to the new ones, so no document is
// rendered or parsed. changes are in key order without duplicates. Slots
// become lexical ranks. rows is the number of rows left, whose keys the
// builder's MergedKey returns until its next use. Rows that don't fit, or more
// than maxRows, are ErrCommonPrimaryLeafFull.
func MergeCompactPrimaryStripe(
	dst []byte,
	header CommonPrimaryLeafHeader,
	base *CompactPrimaryStripeView,
	changes []CompactPrimaryChange,
	maxRows int,
	builder *UnifiedPrimaryLeafBuilder,
) (page []byte, rows int, err error) {
	return mergeCompactPrimaryStripe(dst, header, base, changes, 0, math.MaxInt, maxRows, builder)
}

// MergeCompactPrimaryStripePart is MergeCompactPrimaryStripe for a leaf that
// is cut: it encodes only the rows from up to to of those that the merge
// leaves.
func MergeCompactPrimaryStripePart(
	dst []byte,
	header CommonPrimaryLeafHeader,
	base *CompactPrimaryStripeView,
	changes []CompactPrimaryChange,
	from, to int,
	builder *UnifiedPrimaryLeafBuilder,
) (page []byte, rows int, err error) {
	return mergeCompactPrimaryStripe(dst, header, base, changes, from, to, CompactPrimaryStripeMaxRows, builder)
}

// MoveCompactPrimaryStripe copies the leaf of page to dst under another
// header.
func MoveCompactPrimaryStripe(dst []byte, header CommonPrimaryLeafHeader, page []byte) ([]byte, error) {
	_, payload, err := OpenPage(page)
	if err != nil {
		return nil, err
	}
	header.PageSize = uint32(len(page))
	return encodeCompactPrimaryStripePayload(dst, header, payload)
}

func mergeCompactPrimaryStripe(
	dst []byte,
	header CommonPrimaryLeafHeader,
	base *CompactPrimaryStripeView,
	changes []CompactPrimaryChange,
	from, to, maxRows int,
	builder *UnifiedPrimaryLeafBuilder,
) (page []byte, rows int, err error) {
	if !CanMergeCompactPrimaryStripe(base, builder) {
		return nil, 0, fmt.Errorf("%w: compact merge input", ErrInvalidWrite)
	}
	defer func() { builder.merge.columns, builder.merge.from = builder.merge.columns[:0], nil }()
	if err := builder.loadMerge(base, header, changes, from, to, maxRows); err != nil {
		return nil, len(builder.merge.source), err
	}
	rows = len(builder.records)
	payload, err := buildPreparedCompactPrimaryStripePayloadRows(rows, builder)
	if err != nil {
		return nil, rows, err
	}
	page, err = encodeSmallestCompactPrimaryStripe(dst, header, payload)
	return page, rows, err
}

// loadMerge fills the builder with the rows of base after changes, as extract
// would from their documents, and keeps those from up to to.
func (b *UnifiedPrimaryLeafBuilder) loadMerge(
	base *CompactPrimaryStripeView, header CommonPrimaryLeafHeader, changes []CompactPrimaryChange, from, to, maxRows int,
) error {
	m := &b.merge
	if err := m.order(base, changes); err != nil {
		return err
	}
	if to = min(to, len(m.source)); from >= to && from != 0 {
		return fmt.Errorf("%w: compact merge part", ErrInvalidWrite)
	} else if to-from != len(m.source) {
		m.replaces = false
		m.source = m.source[:copy(m.source, m.source[from:to])]
		m.records = m.records[:copy(m.records, m.records[from:to])]
	}
	if len(m.source) > min(maxRows, CompactPrimaryStripeMaxRows) {
		return ErrCommonPrimaryLeafFull
	}
	p := b.ensurePlanner()
	b.syncPlannerRecords(m.records)
	p.GraphRecords, p.GraphPlaced, p.Unplaced = nil, false, true
	p.Heap = p.Heap[:0]
	p.Rows = slices.Grow(p.Rows[:0], len(m.source))[:0]
	p.Shapes = p.Shapes[:0]
	if b.beginColumns(base, header) {
		if kept, err := b.loadColumns(base); kept || err != nil {
			m.from = base
			return err
		}
		m.columns = m.columns[:0]
		p.Heap, p.Rows, p.Shapes = p.Heap[:0], p.Rows[:0], p.Shapes[:0]
	}
	if base.hasUnion {
		return b.loadMergeUnion(base, m)
	}
	if err := b.decodeMergeColumns(base); err != nil {
		return err
	}
	for at, source := range m.source {
		if source < 0 {
			if err := b.extractMergeRow(at, len(m.source)); err != nil {
				return err
			}
			continue
		}
		if base.IsOverflow(int(source)) {
			p.Rows = append(p.Rows, unifiedPrimaryLeafRow{HeapOff: -1, Shape: -1})
			continue
		}
		stored := int(m.shapeOf[source])
		if m.raw[stored] {
			// The row is its only value. Growing the heap leaves the bytes of
			// this slice as they are.
			span := p.Spans[int(m.first[stored])+int(m.ordinal[source])]
			b.records[at].Value.Inline = p.Heap[span.Start:span.End:span.End]
			b.plannerRecords[at].Value.Inline = b.records[at].Value.Inline
			if err := b.extractMergeRow(at, len(m.source)); err != nil {
				return err
			}
			continue
		}
		if m.mapped[stored] < 0 {
			if err := b.adoptShape(base, stored, at); err != nil {
				return err
			}
		}
		shape := m.mapped[stored]
		holes := int32(p.Shapes[shape].Holes)
		start := m.first[stored] + int32(m.ordinal[source])*holes
		p.Rows = append(p.Rows, unifiedPrimaryLeafRow{
			Length: math.MaxInt32, SpanStart: start, SpanEnd: start + holes, Shape: shape,
		})
	}
	// The spans of a stored row address the whole heap, which stops growing here.
	for at, source := range m.source {
		if source >= 0 && p.Rows[at].Shape >= 0 && !m.raw[m.shapeOf[source]] {
			p.Rows[at].Length = int32(len(p.Heap))
		}
	}
	// If the merged row set has enough singleton shapes to qualify for a sparse
	// union template, re-extract whole canonical rows so the output matches
	// EncodeBestCompactPrimaryStripe byte for byte.
	if !p.OpaqueValues && len(p.Shapes) >= 2 && b.hasSparseSingletons(len(m.source)) {
		p.Heap = p.Heap[:0]
		p.Rows = p.Rows[:0]
		p.Shapes = p.Shapes[:0]
		return b.loadMergeUnion(base, m)
	}
	return nil
}

func (b *UnifiedPrimaryLeafBuilder) extractMergeRow(at, count int) error {
	p := b.ensurePlanner()
	key := p.KeyAt(at)
	inline := p.InlineValueAt(at)
	_, overflow := p.OverflowAt(at)
	if len(key) == 0 || len(key) > CommonPrimaryLeafMaxKeyBytes {
		return fmt.Errorf("%w: unified leaf key", ErrInvalidWrite)
	}
	if at != 0 && bytes.Compare(p.KeyAt(at-1), key) >= 0 {
		return fmt.Errorf("%w: unified leaf keys not lexical", ErrInvalidWrite)
	}
	if overflow {
		p.Rows = append(p.Rows, unifiedPrimaryLeafRow{HeapOff: -1, Shape: -1})
		return nil
	}
	if len(inline) == 0 {
		return fmt.Errorf("%w: unified leaf empty value", ErrInvalidWrite)
	}
	heapOff := -1
	if p.TypedDocument != nil && !p.OpaqueValues && primaryleaf.IsVRT1Row(inline) {
		start := len(p.Heap)
		if heap, err := p.TypedDocument(p.Heap, inline); err == nil {
			p.Heap, heapOff = heap, start
			inline = heap[start:len(heap):len(heap)]
		}
	}
	if p.OpaqueValues || primaryleaf.IsVRT1Row(inline) {
		if len(inline) > math.MaxInt32 {
			return fmt.Errorf("%w: opaque unified leaf value", ErrInvalidWrite)
		}
		row := unifiedPrimaryLeafRow{
			HeapOff: -1, Length: int32(len(inline)),
			SpanStart: int32(len(p.Spans)), TokensNoDict: math.MaxInt32,
		}
		p.Spans = append(p.Spans, UnifiedTokenSpan{Start: 0, End: uint32(len(inline))})
		row.SpanEnd = int32(len(p.Spans))
		p.Rows = append(p.Rows, row)
		rowAt := len(p.Rows) - 1
		shapeIdx := -1
		if p.OpaqueValues {
			if len(p.Shapes) == 0 {
				p.Shapes = append(p.Shapes, unifiedPrimaryLeafShape{FirstRow: rowAt, Holes: 1, EntryBytes: 8 + 2*4})
			}
			shapeIdx = 0
		} else {
			for s := range p.Shapes {
				if p.Shapes[s].Holes == 1 && p.Shapes[s].StaticBytes == 0 && p.Shapes[s].Template == nil {
					shapeIdx = s
					break
				}
			}
			if shapeIdx < 0 {
				shapeIdx = len(p.Shapes)
				p.Shapes = append(p.Shapes, unifiedPrimaryLeafShape{FirstRow: rowAt, Holes: 1, EntryBytes: 8 + 2*4})
			}
		}
		p.Rows[rowAt].Shape = int32(shapeIdx)
		return nil
	}
	index, err := p.BuildIndex(inline)
	if err != nil {
		return err
	}
	canonicalInput := primaryleaf.IndexIsCanonicalValidatedTape(index, &p.WS)
	row := unifiedPrimaryLeafRow{HeapOff: int32(heapOff)}
	if canonicalInput {
		row.Length = int32(len(inline))
	} else {
		off := len(p.Heap)
		p.Heap, err = AppendCanonicalIndexed(p.Heap, index, &p.WS)
		if err != nil {
			return err
		}
		row.HeapOff = int32(off)
		row.Length = int32(len(p.Heap) - off)
		index, err = p.BuildIndex(p.Heap[off:len(p.Heap):len(p.Heap)])
		if err != nil {
			return err
		}
	}
	if len(p.Spans) == 0 && cap(p.Spans) < count {
		width := min(32, (len(index.Entries)+1)/2)
		p.Spans = slices.Grow(p.Spans, count*width)
	}
	row.SpanStart = int32(len(p.Spans))
	p.Spans = primaryleaf.AppendHoleSpans(p.Spans, index)
	row.SpanEnd = int32(len(p.Spans))
	canon := inline
	if row.HeapOff >= 0 {
		canon = p.Heap[row.HeapOff : int(row.HeapOff)+int(row.Length)]
	}
	tokens := 0
	staticBytes := int(row.Length)
	for _, span := range p.Spans[row.SpanStart:row.SpanEnd] {
		cost, _ := primaryleaf.ScalarPatchValueClass(canon[span.Start:span.End])
		tokens += cost
		staticBytes -= int(span.End - span.Start)
	}
	row.TokensNoDict = int32(tokens)
	p.Rows = append(p.Rows, row)
	rowAt := len(p.Rows) - 1
	shape := p.FindShape(rowAt)
	if shape < 0 {
		holes := int(row.SpanEnd - row.SpanStart)
		p.Shapes = append(p.Shapes, unifiedPrimaryLeafShape{
			FirstRow: rowAt, Holes: holes, StaticBytes: staticBytes,
			EntryBytes: 8 + (holes+1)*4 + staticBytes,
		})
		shape = len(p.Shapes) - 1
	}
	p.Rows[rowAt].Shape = int32(shape)
	return nil
}

func (b *UnifiedPrimaryLeafBuilder) hasSparseSingletons(rowCount int) bool {
	p := b.planner
	if len(p.Shapes) < 2 {
		return false
	}
	m := &b.merge
	m.rowShapes = slices.Grow(m.rowShapes[:0], rowCount)[:rowCount]
	for row := range rowCount {
		m.rowShapes[row] = p.Rows[row].Shape
	}
	return compactprimary.HasSparseSingletons(len(p.Shapes), m.rowShapes)
}

// loadMergeUnion reconstructs surviving rows of a union-backed leaf so
// MergeCompactPrimaryStripe matches EncodeBestCompactPrimaryStripe byte for byte.
func (b *UnifiedPrimaryLeafBuilder) loadMergeUnion(base *CompactPrimaryStripeView, m *compactPrimaryMergeScratch) error {
	m.rawDocs = m.rawDocs[:0]
	m.rawEnds = slices.Grow(m.rawEnds[:0], len(m.source))[:len(m.source)]
	for at, source := range m.source {
		if source < 0 || base.IsOverflow(int(source)) {
			continue
		}
		var ok bool
		m.rawDocs, ok = base.AppendValue(m.rawDocs, int(source))
		if !ok {
			return ErrCommonPrimaryLeafCorrupt
		}
		m.rawEnds[at] = uint32(len(m.rawDocs))
	}
	end := uint32(0)
	for at, source := range m.source {
		if source < 0 || base.IsOverflow(int(source)) {
			continue
		}
		start := end
		end = m.rawEnds[at]
		m.records[at].Value = CommonPrimaryLeafValue{Inline: m.rawDocs[start:end:end]}
	}
	p := b.ensurePlanner()
	b.syncPlannerRecords(m.records)
	p.GraphRecords, p.GraphPlaced, p.Unplaced = nil, false, true
	return mapPrimaryLeafErr(p.ExtractRows(len(m.source)))
}

// order merges the base keys with the changes and lists the rows that remain.
func (m *compactPrimaryMergeScratch) order(base *CompactPrimaryStripeView, changes []CompactPrimaryChange) error {
	m.keys, m.keyEnds = m.keys[:0], slices.Grow(m.keyEnds[:0], base.rows)
	var keyState compactStreamSequentialState
	for row := range base.rows {
		start := len(m.keys)
		var prior []byte
		if row > 0 {
			prior = m.key(row - 1)
		}
		var ok bool
		if base.key.kind == compactStreamFront {
			m.keys, ok = keyState.appendFrontKey(m.keys, &base.key, row, prior)
		} else {
			m.keys, ok = keyState.appendValue(m.keys, &base.key, row)
		}
		if !ok || len(m.keys) == start {
			return ErrCommonPrimaryLeafCorrupt
		}
		m.keyEnds = append(m.keyEnds, uint32(len(m.keys)))
	}
	m.source = slices.Grow(m.source[:0], base.rows+len(changes))
	m.records = slices.Grow(m.records[:0], base.rows+len(changes))
	m.replaces = true
	at := 0
	for row := 0; row < base.rows || at < len(changes); {
		order := 1
		if row < base.rows {
			order = -1
			if at < len(changes) {
				order = bytes.Compare(m.key(row), changes[at].Key)
			}
		}
		if order < 0 {
			record := CommonPrimaryLeafRecord{Key: m.key(row)}
			if ref, overflow := base.OverflowRef(row); overflow {
				record.Value.Overflow = ref
			}
			m.source = append(m.source, int32(row))
			m.records = append(m.records, record)
			row++
			continue
		}
		change := &changes[at]
		if at != 0 && bytes.Compare(changes[at-1].Key, change.Key) >= 0 {
			return fmt.Errorf("%w: compact merge order", ErrInvalidWrite)
		}
		if (order == 0) == change.Remove {
			m.replaces = false
		}
		if !change.Remove {
			m.source = append(m.source, ^int32(at))
			m.records = append(m.records, CommonPrimaryLeafRecord{Key: change.Key, Value: change.Value})
		}
		at++
		if order == 0 {
			row++
		}
	}
	return nil
}

func (m *compactPrimaryMergeScratch) key(row int) []byte {
	start := uint32(0)
	if row != 0 {
		start = m.keyEnds[row-1]
	}
	return m.keys[start:m.keyEnds[row]:m.keyEnds[row]]
}

// decodeMergeColumns appends every stored value of base to the heap, column by
// column, and records its span. The spans of one row are adjacent.
func (b *UnifiedPrimaryLeafBuilder) decodeMergeColumns(base *CompactPrimaryStripeView) error {
	m := &b.merge
	m.first = slices.Grow(m.first[:0], base.shapeCount)[:base.shapeCount]
	m.mapped = slices.Grow(m.mapped[:0], base.shapeCount)[:base.shapeCount]
	m.raw = slices.Grow(m.raw[:0], base.shapeCount)[:base.shapeCount]
	m.shapeOf = slices.Grow(m.shapeOf[:0], base.rows)[:base.rows]
	m.ordinal = slices.Grow(m.ordinal[:0], base.rows)[:base.rows]
	total := 0
	for shape := range base.shapeCount {
		entry, ok := base.shapeEntry(shape)
		if !ok {
			return ErrCommonPrimaryLeafCorrupt
		}
		m.first[shape], m.mapped[shape] = int32(total), 0
		m.raw[shape] = !b.planner.OpaqueValues && entry.template.holes == 1 && len(entry.template.static) == 0
		total += entry.rows * entry.template.holes
	}
	for row := range base.rows {
		if base.IsOverflow(row) {
			continue
		}
		shape := base.rowShape(row)
		if shape < 0 || shape >= base.shapeCount {
			return ErrCommonPrimaryLeafCorrupt
		}
		m.shapeOf[row], m.ordinal[row] = uint16(shape), uint16(m.mapped[shape])
		m.mapped[shape]++
	}
	b.planner.Spans = slices.Grow(b.planner.Spans[:0], total)[:total]
	for shape := range base.shapeCount {
		entry, _ := base.shapeEntry(shape)
		if int(m.mapped[shape]) != entry.rows {
			return ErrCommonPrimaryLeafCorrupt
		}
		m.mapped[shape] = -1
		streamRaw := entry.streamRaw
		holes := entry.template.holes
		for hole := range holes {
			stream, ok := admittedCompactStreamWithDict(streamRaw, base.dict)
			if !ok || !stream.matchesShapeRows(entry.rows, base.rows) {
				return ErrCommonPrimaryLeafCorrupt
			}
			streamRaw = streamRaw[stream.encoded:]
			spans := b.planner.Spans[int(m.first[shape])+hole:]
			if err := b.decodeMergeColumn(base, entry.streamRaw, &stream, shape, hole, entry.rows, holes, spans); err != nil {
				return err
			}
		}
	}
	return nil
}

// decodeMergeColumn decodes one stream into every holes-th element of spans.
func (b *UnifiedPrimaryLeafBuilder) decodeMergeColumn(
	base *CompactPrimaryStripeView, shapeStreamRaw []byte, stream *compactStreamView, shape, hole, rows, holes int, spans []UnifiedTokenSpan,
) error {
	m := &b.merge
	m.cpSpans = slices.Grow(m.cpSpans[:0], rows)[:rows]
	geom := base.cpShapeGeometry()
	cs := stream.toCodec()
	var err error
	b.planner.Heap, err = compactprimary.DecodeMergeColumn(
		b.planner.Heap, &geom, shapeStreamRaw, base.dict.rawTableDict(), &cs, shape, hole, rows, 1, m.cpSpans,
	)
	if err != nil {
		return ErrCommonPrimaryLeafCorrupt
	}
	for row := range rows {
		spans[row*holes] = UnifiedTokenSpan(m.cpSpans[row])
	}
	return nil
}

func compactStreamAtHole(streamRaw []byte, dict *TableDict, target int) (compactStreamView, bool) {
	s, ok := compactprimary.StreamAtHole(streamRaw, dict.rawTableDict(), target)
	if !ok {
		return compactStreamView{}, false
	}
	return compactStreamViewFromCodec(s, dict), true
}

// adoptShape maps a stored shape to a builder shape: an equal one that a
// changed row brought in first, or a new one that keeps the stored template.
func (b *UnifiedPrimaryLeafBuilder) adoptShape(base *CompactPrimaryStripeView, stored, at int) error {
	entry, ok := base.shapeEntry(stored)
	if !ok {
		return ErrCommonPrimaryLeafCorrupt
	}
	p := b.planner
	adopted := unifiedPrimaryLeafShape{
		FirstRow: at, Holes: entry.template.holes, StaticBytes: len(entry.template.static),
		EntryBytes: len(entry.template.raw), Template: entry.template.raw,
	}
	for s := range p.Shapes {
		if p.Shapes[s].Template == nil && b.rowMatchesTemplate(p.Shapes[s].FirstRow, &adopted) {
			b.merge.mapped[stored] = int32(s)
			return nil
		}
	}
	p.Shapes = append(p.Shapes, adopted)
	b.merge.mapped[stored] = int32(len(p.Shapes) - 1)
	return nil
}

// MergedKey returns the key of a row of the last merge.
func (b *UnifiedPrimaryLeafBuilder) MergedKey(row int) []byte {
	if row >= len(b.merge.records) {
		return nil
	}
	return b.merge.records[row].Key
}
