package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"unsafe"
)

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

	keep     bool // see SetKeepCodecs
	replaces bool // the changes only replace rows
	stored   []byte
	columns  []compactStreamView // the stored columns, while a merge takes them over
	from     *CompactPrimaryStripeView
	integers []int64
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
	b.records = m.records
	b.graphRecords, b.graphPlaced, b.unplaced = nil, false, true
	b.heap = b.heap[:0]
	b.rows = slices.Grow(b.rows[:0], len(m.source))[:0]
	b.shapes = b.shapes[:0]
	if b.beginColumns(base, header) {
		if kept, err := b.loadColumns(base); kept || err != nil {
			m.from = base
			return err
		}
		m.columns = m.columns[:0]
		b.heap, b.rows, b.shapes = b.heap[:0], b.rows[:0], b.shapes[:0]
	}
	if base.hasUnion {
		return b.loadMergeUnion(base, m)
	}
	if err := b.decodeMergeColumns(base); err != nil {
		return err
	}
	for at, source := range m.source {
		if source < 0 {
			if err := b.extractRow(at, len(m.source)); err != nil {
				return err
			}
			continue
		}
		if base.IsOverflow(int(source)) {
			b.rows = append(b.rows, unifiedPrimaryLeafRow{heapOff: -1, shape: -1})
			continue
		}
		stored := int(m.shapeOf[source])
		if m.raw[stored] {
			// The row is its only value. Growing the heap leaves the bytes of
			// this slice as they are.
			span := b.spans[int(m.first[stored])+int(m.ordinal[source])]
			b.records[at].Value.Inline = b.heap[span.Start:span.End:span.End]
			if err := b.extractRow(at, len(m.source)); err != nil {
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
		holes := int32(b.shapes[shape].holes)
		start := m.first[stored] + int32(m.ordinal[source])*holes
		b.rows = append(b.rows, unifiedPrimaryLeafRow{
			length: math.MaxInt32, spanStart: start, spanEnd: start + holes, shape: shape,
		})
	}
	// The spans of a stored row address the whole heap, which stops growing here.
	for at, source := range m.source {
		if source >= 0 && b.rows[at].shape >= 0 && !m.raw[m.shapeOf[source]] {
			b.rows[at].length = int32(len(b.heap))
		}
	}
	// If the merged row set has enough singleton shapes to qualify for a sparse
	// union template, re-extract whole canonical rows so the output matches
	// EncodeBestCompactPrimaryStripe byte for byte.
	if !b.opaqueValues && len(b.shapes) >= 2 && b.hasSparseSingletons(len(m.source)) {
		b.heap = b.heap[:0]
		b.rows = b.rows[:0]
		b.shapes = b.shapes[:0]
		return b.loadMergeUnion(base, m)
	}
	return nil
}

func (b *UnifiedPrimaryLeafBuilder) hasSparseSingletons(rowCount int) bool {
	var buf [64]int
	var counts []int
	if len(b.shapes) <= len(buf) {
		counts = buf[:len(b.shapes)]
	} else {
		counts = make([]int, len(b.shapes))
	}
	for row := range rowCount {
		if s := int(b.rows[row].shape); s >= 0 && s < len(counts) {
			counts[s]++
		}
	}
	singletons := 0
	for _, c := range counts {
		if c == 1 {
			singletons++
			if singletons >= 4 {
				return true
			}
		}
	}
	return false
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
	b.records = m.records
	b.spans = b.spans[:0]
	b.rows = b.rows[:0]
	b.shapes = b.shapes[:0]
	b.heap = b.heap[:0]
	for at := range m.source {
		if err := b.extractRow(at, len(m.source)); err != nil {
			return err
		}
	}
	return nil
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
		m.raw[shape] = !b.opaqueValues && entry.template.holes == 1 && len(entry.template.static) == 0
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
	b.spans = slices.Grow(b.spans[:0], total)[:total]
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
			spans := b.spans[int(m.first[shape])+hole:]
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
	var state compactStreamSequentialState
	if stream.kind == compactStreamCrossDelta || stream.kind == compactStreamCrossFD {
		return b.decodeMergeColumnVCC1(base, shapeStreamRaw, stream, hole, rows, holes, spans)
	}
	if stream.kind == compactStreamRankAffine {
		// These values follow the row in the leaf, not the row in the shape.
		at := 0
		for row := range base.rows {
			if base.IsOverflow(row) || int(b.merge.shapeOf[row]) != shape {
				continue
			}
			start := len(b.heap)
			var ok bool
			if b.heap, ok = state.appendRankAffine(b.heap, stream, row); !ok {
				return ErrCommonPrimaryLeafCorrupt
			}
			spans[at*holes] = UnifiedTokenSpan{Start: uint32(start), End: uint32(len(b.heap))}
			at++
		}
		return nil
	}
	for row := range rows {
		start := len(b.heap)
		var ok bool
		if b.heap, ok = state.appendValue(b.heap, stream, row); !ok {
			return ErrCommonPrimaryLeafCorrupt
		}
		spans[row*holes] = UnifiedTokenSpan{Start: uint32(start), End: uint32(len(b.heap))}
	}
	return nil
}

// decodeMergeColumnVCC1 decodes a cross-column delta or FD stream into every
// holes-th element of spans by resolving its referenced prior hole.
func (b *UnifiedPrimaryLeafBuilder) decodeMergeColumnVCC1(
	base *CompactPrimaryStripeView, shapeStreamRaw []byte, stream *compactStreamView, hole, rows, holes int, spans []UnifiedTokenSpan,
) error {
	if stream.kind == compactStreamCrossDelta {
		if len(stream.data) < vccCrossDeltaHdrBytes {
			return ErrCommonPrimaryLeafCorrupt
		}
		refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
		refStream, ok := compactStreamAtHole(shapeStreamRaw, base.dict, refHole)
		if !ok || !stream.validateCrossDeltaRef(hole, &refStream) {
			return ErrCommonPrimaryLeafCorrupt
		}
		for row := range rows {
			refVal, rok := refStream.vccIntAt(row)
			if !rok {
				return ErrCommonPrimaryLeafCorrupt
			}
			start := len(b.heap)
			if b.heap, ok = stream.appendCrossDeltaAt(b.heap, row, refVal); !ok {
				return ErrCommonPrimaryLeafCorrupt
			}
			spans[row*holes] = UnifiedTokenSpan{Start: uint32(start), End: uint32(len(b.heap))}
		}
		return nil
	}
	if len(stream.data) < vccCrossFDHdrBytes {
		return ErrCommonPrimaryLeafCorrupt
	}
	refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
	refStream, ok := compactStreamAtHole(shapeStreamRaw, base.dict, refHole)
	if !ok || !stream.validateCrossFDRef(hole, &refStream) {
		return ErrCommonPrimaryLeafCorrupt
	}
	for row := range rows {
		refID, rok := refStream.vccDictIDAt(row)
		if !rok {
			return ErrCommonPrimaryLeafCorrupt
		}
		start := len(b.heap)
		if b.heap, ok = stream.appendCrossFDAt(b.heap, row, refID); !ok {
			return ErrCommonPrimaryLeafCorrupt
		}
		spans[row*holes] = UnifiedTokenSpan{Start: uint32(start), End: uint32(len(b.heap))}
	}
	return nil
}

func compactStreamAtHole(streamRaw []byte, dict *TableDict, target int) (compactStreamView, bool) {
	if target < 0 {
		return compactStreamView{}, false
	}
	raw := streamRaw
	for i := 0; i <= target; i++ {
		s, ok := admittedCompactStreamWithDict(raw, dict)
		if !ok {
			return compactStreamView{}, false
		}
		if i == target {
			return s, true
		}
		raw = raw[s.encoded:]
	}
	return compactStreamView{}, false
}

// adoptShape maps a stored shape to a builder shape: an equal one that a
// changed row brought in first, or a new one that keeps the stored template.
func (b *UnifiedPrimaryLeafBuilder) adoptShape(base *CompactPrimaryStripeView, stored, at int) error {
	entry, ok := base.shapeEntry(stored)
	if !ok {
		return ErrCommonPrimaryLeafCorrupt
	}
	adopted := unifiedPrimaryLeafShape{
		firstRow: at, holes: entry.template.holes, staticBytes: len(entry.template.static),
		entryBytes: len(entry.template.raw), template: entry.template.raw,
	}
	for s := range b.shapes {
		if b.shapes[s].template == nil && b.rowMatchesTemplate(b.shapes[s].firstRow, &adopted) {
			b.merge.mapped[stored] = int32(s)
			return nil
		}
	}
	b.shapes = append(b.shapes, adopted)
	b.merge.mapped[stored] = int32(len(b.shapes) - 1)
	return nil
}

// MergedKey returns the key of a row of the last merge.
func (b *UnifiedPrimaryLeafBuilder) MergedKey(row int) []byte {
	if row >= len(b.merge.records) {
		return nil
	}
	return b.merge.records[row].Key
}

func (m *compactPrimaryMergeScratch) capacityBytes() uint64 {
	return uint64(cap(m.records))*uint64(unsafe.Sizeof(CommonPrimaryLeafRecord{})) +
		uint64(cap(m.source)+cap(m.first)+cap(m.mapped)+cap(m.keyEnds))*4 +
		uint64(cap(m.shapeOf)+cap(m.ordinal))*2 + uint64(cap(m.keys))
}
