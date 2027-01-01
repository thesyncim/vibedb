package storeio

import (
	"bytes"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibecodec/primaryleaf"
	"github.com/thesyncim/vibecodec/templatepage"
	"github.com/thesyncim/vibemem/memlife"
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

	keep            bool               // see SetKeepCodecs
	replaces        bool               // the changes only replace rows
	allChanged      bool               // no surviving stored value needs decoding
	keptKey         *compactStreamView // unchanged key stream until append, even on a value codec search
	stored          []byte
	columns         []compactStreamView // the stored columns, while a merge takes them over
	from            *CompactPrimaryStripeView
	integers        []int64
	cpSpans         []compactprimary.TokenSpan
	rowShapes       []int32
	templateUpdate  *templatepage.UpdateScratch
	templateUpdates []templatepage.RowUpdate
	templateBuf     []byte

	// Bounded first use of a small schema and a scalar comparison. Each
	// buffer belongs to this builder until the corresponding slice grows.
	inlineColumns [4]compactStreamView
	inlineStored  [64]byte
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
// than maxRows, are ErrCommonPrimaryLeafFull. Call builder.ClearBorrowed after
// consuming the keys, before recycling base or changes, even on an error.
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
	defer func() {
		// Columns borrow the base page only for encoding. A fallback can
		// shorten the batch before we get here, so also clear the tail.
		m := &builder.merge
		m.from, m.keptKey = nil, nil
		m.columns = memlife.ResetSlice(m.columns[:cap(m.columns)], -1)
		// KeepDictionary lends whole entries from the base until the
		// encoding has been appended, including failed candidates.
		dict := &builder.compact.stream.dict[3]
		*dict = memlife.ResetSlice((*dict)[:cap(*dict)], -1)
	}()
	if err := builder.loadMerge(base, header, changes, from, to, maxRows); err != nil {
		return nil, len(builder.merge.source), err
	}
	rows = len(builder.plannerRecords)
	// Reserve the old payload in one step. A split or smaller retry should
	// reuse the same storage, without retaining any bytes from the base.
	scratch := &builder.compact
	scratch.payload = slices.Grow(scratch.payload[:0], min(len(base.payload), CommonPrimaryLeafMaxExtentBytes))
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
	if to = min(to, len(m.source)); from < 0 || to < 0 || from >= to && from != 0 {
		return fmt.Errorf("%w: compact merge part", ErrInvalidWrite)
	} else if to-from != len(m.source) {
		m.replaces = false
		m.source = m.source[:copy(m.source, m.source[from:to])]
	}
	// Materialize just the selected rows, directly in planner storage. This
	// is also the key directory for a full leaf that the caller must split.
	p := b.ensurePlanner()
	b.records = nil
	b.plannerRecords = slices.Grow(b.plannerRecords[:0], len(m.source))[:len(m.source)]
	changed, typedBytes := 0, 0
	for at, source := range m.source {
		record := &b.plannerRecords[at]
		if source < 0 {
			change := &changes[^source]
			*record = primaryleaf.CommonPrimaryLeafRecord{
				Key: change.Key,
				Value: primaryleaf.CommonPrimaryLeafValue{
					Inline: change.Value.Inline, Overflow: toFramePageRef(change.Value.Overflow),
				},
			}
			changed++
			if p.TypedDocument != nil && isVRT1Row(change.Value.Inline) {
				typedBytes += min(len(change.Value.Inline), unifiedBuilderPoolMaxBytes-typedBytes)
			}
		} else {
			*record = primaryleaf.CommonPrimaryLeafRecord{Key: m.key(int(source))}
			if ref, overflow := base.OverflowRef(int(source)); overflow {
				record.Value.Overflow = toFramePageRef(ref)
			}
		}
	}
	if len(m.source) > min(maxRows, CompactPrimaryStripeMaxRows) {
		return ErrCommonPrimaryLeafFull
	}
	m.allChanged = changed == len(m.source)
	if m.keep && m.replaces {
		m.keptKey = &base.key
	}
	p.Records = b.plannerRecords
	p.GraphRecords, p.GraphPlaced, p.Unplaced = nil, false, true
	p.Heap = p.Heap[:0]
	p.Rows = slices.Grow(p.Rows[:0], len(m.source))[:0]
	p.Shapes = p.Shapes[:0]
	if b.beginColumns(base, header) {
		if kept, err := b.loadColumns(base, changed, typedBytes); kept || err != nil {
			m.from = base
			return err
		}
		m.columns = m.columns[:0]
		p.Heap, p.Rows, p.Shapes = p.Heap[:0], p.Rows[:0], p.Shapes[:0]
	}
	if base.hasUnion {
		return b.loadMergeUnion(base, m)
	}
	prevBulkCanonical := p.BulkCanonical
	p.BulkCanonical = false
	defer func() { p.BulkCanonical = prevBulkCanonical }()
	if base.shapeCount == 1 && changed != 0 {
		entry, ok := base.shapeEntry(0)
		if !ok {
			return ErrCommonPrimaryLeafCorrupt
		}
		stored := 0
		if !m.allChanged {
			stored = entry.rows * entry.template.holes
		}
		b.reserveChangedRows(entry, changed, typedBytes, stored)
	}
	if m.allChanged {
		// order has checked the base keys and selected only incoming rows.
		// Validate and plan those rows exactly as a fresh encode does.
		return mapPrimaryLeafErr(p.ExtractRows(changed))
	}
	if err := b.decodeMergeColumns(base); err != nil {
		return err
	}
	for at, source := range m.source {
		if source < 0 {
			if err := mapPrimaryLeafErr(p.ExtractRow(at, len(m.source))); err != nil {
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
			b.plannerRecords[at].Value.Inline = p.Heap[span.Start:span.End:span.End]
			if err := mapPrimaryLeafErr(p.ExtractRow(at, len(m.source))); err != nil {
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
		b.plannerRecords[at].Value.Inline = m.rawDocs[start:end:end]
	}
	return mapPrimaryLeafErr(b.planner.ExtractRows(len(m.source)))
}

// order merges the base keys with the changes and lists the rows that remain.
func (m *compactPrimaryMergeScratch) order(base *CompactPrimaryStripeView, changes []CompactPrimaryChange) error {
	m.keys, m.keyEnds = m.keys[:0], slices.Grow(m.keyEnds[:0], base.rows)
	// A replacement usually has the same width as the base keys. Bound
	// the estimate before multiplying even when an input key is malformed.
	if len(changes) != 0 && base.rows != 0 {
		width := min(len(changes[0].Key), unifiedBuilderPoolMaxBytes/base.rows)
		m.keys = slices.Grow(m.keys, base.rows*width)
	}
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
			m.source = append(m.source, int32(row))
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
			if err := b.decodeMergeColumn(base, entry.streamRaw, &stream, shape, hole, entry.rows); err != nil {
				return err
			}
			// A full decode needs all holes together in row order.
			spans := b.planner.Spans[int(m.first[shape])+hole:]
			for row, span := range m.cpSpans {
				spans[row*holes] = UnifiedTokenSpan(span)
			}
		}
	}
	return nil
}

// decodeMergeColumn decodes a stream into the planner heap and its offsets
// into cpSpans. The offsets are valid only until the next column decode.
func (b *UnifiedPrimaryLeafBuilder) decodeMergeColumn(
	base *CompactPrimaryStripeView, shapeStreamRaw []byte, stream *compactStreamView, shape, hole, rows int,
) error {
	m := &b.merge
	m.cpSpans = slices.Grow(m.cpSpans[:0], rows)[:rows]
	// Integer and date renderers append directly to this heap. Reserve
	// enough for a signed decimal int64 or a canonical date per stored row.
	switch stream.kind {
	case compactStreamFOR, compactStreamDelta, compactStreamDeltaPack:
		b.planner.Heap = slices.Grow(b.planner.Heap, 20*rows)
	case compactStreamDate:
		b.planner.Heap = slices.Grow(b.planner.Heap, 12*rows)
	}
	geom := base.cpShapeGeometry()
	cs := stream.toCodec()
	var err error
	b.planner.Heap, err = compactprimary.DecodeMergeColumn(
		b.planner.Heap, &geom, shapeStreamRaw, base.dict.rawTableDict(), &cs, shape, hole, rows, 1, m.cpSpans,
	)
	if err != nil {
		return ErrCommonPrimaryLeafCorrupt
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

// MergedKey borrows a key until the next builder use or ClearBorrowed.
func (b *UnifiedPrimaryLeafBuilder) MergedKey(row int) []byte {
	if row < 0 || row >= len(b.merge.source) || row >= len(b.plannerRecords) {
		return nil
	}
	return b.plannerRecords[row].Key
}
