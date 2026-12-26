package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"
)

// A merge that keeps codecs doesn't search for the best codec of each column
// again. It encodes the new rows with the codec and the symbol table that the
// stored column has, and most codecs take the unchanged values over without
// spelling them. A column that grows by more than a 32nd per row that way gets
// the full search. So does a whole leaf on one merge in sixteen, which bounds
// what slow drift can cost, and one with too few rows for a search to matter.
const (
	keptCodecSlack       = 32
	keptCodecSearchShift = 60
	keptCodecMinRows     = 64
)

// SetKeepCodecs lets MergeCompactPrimaryStripe keep the codecs of the stored
// columns. Its pages may then be slightly larger than those of a full encode.
// Call it only while the builder is idle.
func (b *UnifiedPrimaryLeafBuilder) SetKeepCodecs(enabled bool) { b.merge.keep = enabled }

// beginColumns reports whether this merge can take base's columns over one by
// one, and if so notes where they are.
func (b *UnifiedPrimaryLeafBuilder) beginColumns(base *CompactPrimaryStripeView, header CommonPrimaryLeafHeader) bool {
	m := &b.merge
	m.columns = m.columns[:0]
	if !m.keep || b.opaqueValues || base.shapeCount != 1 || base.hasUnion || base.HasOverflowRows() ||
		len(m.source) < keptCodecMinRows || base.rows < keptCodecMinRows ||
		(header.Generation*0x9e3779b97f4a7c15^uint64(header.Bucket)*0xd6e8feb86659fd93)>>keptCodecSearchShift == 0 {
		return false
	}
	entry, ok := base.shapeEntry(0)
	if !ok || entry.rows != base.rows || entry.template.holes == 1 && len(entry.template.static) == 0 {
		return false
	}
	raw := entry.streamRaw
	for range entry.template.holes {
		stream, ok := admittedCompactStreamWithDict(raw, base.dict)
		if !ok || !stream.matchesShapeRows(entry.rows, base.rows) ||
			stream.kind == compactStreamCrossDelta || stream.kind == compactStreamCrossFD {
			m.columns = m.columns[:0]
			return false
		}
		m.columns = append(m.columns, stream)
		raw = raw[stream.encoded:]
	}
	return true
}

// loadColumns is loadMerge for a leaf whose columns are taken over one by one.
// It parses the changed rows and leaves the stored values encoded. It reports
// false when a change has another shape than the leaf.
func (b *UnifiedPrimaryLeafBuilder) loadColumns(base *CompactPrimaryStripeView) (bool, error) {
	m := &b.merge
	holes := len(m.columns)
	m.first = append(m.first[:0], 0)
	m.mapped = append(m.mapped[:0], -1)
	b.spans = slices.Grow(b.spans[:0], base.rows*holes)[:base.rows*holes]
	entry, _ := base.shapeEntry(0)
	shape := unifiedPrimaryLeafShape{
		holes: holes, staticBytes: len(entry.template.static),
		entryBytes: len(entry.template.raw), template: entry.template.raw,
	}
	for at, source := range m.source {
		if source >= 0 {
			start := source * int32(holes)
			b.rows = append(b.rows, unifiedPrimaryLeafRow{
				heapOff: unifiedRowInWholeHeap, spanStart: start, spanEnd: start + int32(holes),
			})
			continue
		}
		b.shapes = b.shapes[:0]
		if err := b.extractRow(at, len(m.source)); err != nil {
			return false, err
		}
		if b.rows[at].shape != 0 || !b.rowMatchesTemplate(at, &shape) {
			return false, nil
		}
	}
	b.shapes = append(b.shapes[:0], shape)
	return true, nil
}

// spellColumn decodes the stored values of one column to the heap, for the
// codecs that work on spellings.
func (b *UnifiedPrimaryLeafBuilder) spellColumn(base *CompactPrimaryStripeView, hole int) error {
	m := &b.merge
	if m.columns[hole].kind == compactStreamRankAffine {
		m.shapeOf = slices.Grow(m.shapeOf[:0], base.rows)[:base.rows]
		clear(m.shapeOf)
	}
	return b.decodeMergeColumn(base, nil, &m.columns[hole], 0, hole, base.rows, len(m.columns), b.spans[hole:])
}

// keepKeys encodes the keys of a merge with the codec they have.
func (b *UnifiedPrimaryLeafBuilder) keepKeys(keys [][]byte) (compactStreamEncoding, bool) {
	if b.merge.from == nil {
		return compactStreamEncoding{}, false
	}
	stored := &b.merge.from.key
	if b.merge.replaces {
		return stored.encoding(), true
	}
	stream, ok := b.compact.stream.encodeAs(stored.kind, keys, nil, 0)
	return stream, ok && keptCodecSuits(stored, stream)
}

// keptCodecSuits reports whether a column takes about as much space per row in
// its new encoding as it did in the stored one.
func keptCodecSuits(stored *compactStreamView, stream compactStreamEncoding) bool {
	return uint64(stream.encodedBytes())*uint64(stored.count)*keptCodecSlack <=
		uint64(stored.encoded)*uint64(stream.count)*(keptCodecSlack+1)+uint64(16*stored.count*keptCodecSlack)
}

// mergeColumn encodes one column of a merge that takes the columns over.
func (b *UnifiedPrimaryLeafBuilder) mergeColumn(hole int, ranks []uint16) (compactStreamEncoding, error) {
	if b.keepsColumn(hole) {
		return b.merge.columns[hole].encoding(), nil
	}
	if stream, ok, err := b.keepColumn(b.merge.from, hole, ranks); ok || err != nil {
		return stream, err
	}
	if err := b.spellColumn(b.merge.from, hole); err != nil {
		return compactStreamEncoding{}, err
	}
	return b.compact.stream.encodeShape(b.columnValues(hole, ranks), ranks, len(b.rows)), nil
}

// keepsColumn reports whether the changes leave every value of a column as it
// is.
func (b *UnifiedPrimaryLeafBuilder) keepsColumn(hole int) bool {
	m := &b.merge
	stored := &m.columns[hole]
	if !m.replaces || stored.kind == compactStreamDictFSST {
		return false
	}
	for at, source := range m.source {
		if source >= 0 {
			continue
		}
		var ok bool
		if m.stored, ok = stored.appendValue(m.stored[:0], at); !ok || !bytes.Equal(m.stored, b.columnValue(at, hole)) {
			return false
		}
	}
	return true
}

// keepColumn encodes a column with the codec it has. ok is false when that
// codec can't hold the new values or no longer suits them.
func (b *UnifiedPrimaryLeafBuilder) keepColumn(
	base *CompactPrimaryStripeView, hole int, ranks []uint16,
) (stream compactStreamEncoding, ok bool, err error) {
	s, stored := &b.compact.stream, &b.merge.columns[hole]
	switch stored.kind {
	case compactStreamFOR, compactStreamDelta, compactStreamDeltaPack:
		stream, ok = b.keepIntegers(stored, hole)
	case compactStreamStructural:
		if StructuralKind(stored.data[3]) != StructuralFSST {
			return stream, false, nil
		}
		stream, ok = b.keepFSST(stored, hole)
	case compactStreamDictionary, compactStreamFront, compactStreamAlphabet, compactStreamPrefixInt, compactStreamDate:
		if stored.kind == compactStreamPrefixInt && stored.data[0]&2 != 0 {
			return stream, false, nil // a progression that the change most likely ends
		}
		if stored.kind == compactStreamDictionary {
			ok = b.spellDictionary(stored, hole)
		} else {
			ok, err = true, b.spellColumn(base, hole)
		}
		if err != nil || !ok {
			return stream, false, err
		}
		stream, ok = s.encodeAs(stored.kind, b.columnValues(hole, ranks), ranks, len(b.rows))
	default:
		return stream, false, nil
	}
	return stream, ok && keptCodecSuits(stored, stream), nil
}

// columnValues lists the spellings of one column in row order. They must have
// been decoded.
func (b *UnifiedPrimaryLeafBuilder) columnValues(hole int, ranks []uint16) [][]byte {
	scratch := &b.compact
	scratch.streamValues = slices.Grow(scratch.streamValues[:0], len(ranks))[:len(ranks)]
	for ordinal, row := range ranks {
		scratch.streamValues[ordinal] = b.columnValue(int(row), hole)
	}
	return scratch.streamValues
}

func (b *UnifiedPrimaryLeafBuilder) columnValue(row, hole int) []byte {
	span := b.spans[int(b.rows[row].spanStart)+hole]
	return b.canonicalOf(row)[span.Start:span.End]
}

// encodeAs encodes values with one codec.
func (s *compactStreamScratch) encodeAs(kind uint8, values [][]byte, ranks []uint16, leafRows int) (compactStreamEncoding, bool) {
	switch kind {
	case compactStreamDictionary:
		if s.measureDictionaryWithLimit(values, math.MaxUint16) > math.MaxUint16 {
			return compactStreamEncoding{}, false
		}
		return s.finishDictionary(values), true
	case compactStreamFront:
		return s.encodeFront(1, values), true
	case compactStreamAlphabet:
		return s.encodeAlphabet(2, values, 0)
	case compactStreamPrefixInt:
		return s.encodePrefixIntShape(7, values, ranks, leafRows)
	case compactStreamDate:
		s.dates = slices.Grow(s.dates[:0], len(values))[:len(values)]
		for i, value := range values {
			var ok bool
			if len(value) != 12 {
				return compactStreamEncoding{}, false
			}
			if s.dates[i], ok = compactDateOrdinal(value); !ok {
				return compactStreamEncoding{}, false
			}
		}
		return s.encodeDate(3, s.dates), true
	}
	return compactStreamEncoding{}, false
}

// keepIntegers moves the integers of a column without spelling them.
func (b *UnifiedPrimaryLeafBuilder) keepIntegers(stored *compactStreamView, hole int) (compactStreamEncoding, bool) {
	s, m := &b.compact.stream, &b.merge
	m.integers = slices.Grow(m.integers[:0], stored.count)[:stored.count]
	if !decodeStreamIntValuesInto(m.integers, compactStreamEncoding{
		kind: stored.kind, width: stored.width, count: stored.count, data: stored.data,
	}) {
		return compactStreamEncoding{}, false
	}
	s.integers = slices.Grow(s.integers[:0], len(m.source))[:len(m.source)]
	for at, source := range m.source {
		if source >= 0 {
			s.integers[at] = m.integers[source]
			continue
		}
		var ok bool
		if s.integers[at], ok = CanonicalIntValue(b.columnValue(at, hole)); !ok {
			return compactStreamEncoding{}, false
		}
	}
	switch stored.kind {
	case compactStreamFOR:
		return s.encodeFOR(3, s.integers), true
	case compactStreamDelta:
		return s.encodeDelta(3, s.integers), true
	}
	return s.encodeDeltaPack(3, s.integers), true
}

// spellDictionary puts the distinct spellings of a dictionary column on the
// heap once, and points the stored rows at them.
func (b *UnifiedPrimaryLeafBuilder) spellDictionary(stored *compactStreamView, hole int) bool {
	ids := &b.compact.stream.dictRowIDs
	*ids = slices.Grow((*ids)[:0], stored.count)[:stored.count]
	if !decodeStreamDictIDsInto(*ids, compactStreamEncoding{
		kind: stored.kind, width: stored.width, count: stored.count, data: stored.data,
	}) {
		return false
	}
	base := uint32(len(b.heap))
	b.heap = append(b.heap, stored.dictData...)
	holes := len(b.merge.columns)
	for row, id := range *ids {
		if int(id) >= stored.dictCount {
			return false
		}
		start := uint32(0)
		if id != 0 {
			start = uint32(binary.LittleEndian.Uint16(stored.dictDir[(id-1)*2:]))
		}
		end := uint32(binary.LittleEndian.Uint16(stored.dictDir[id*2:]))
		b.spans[row*holes+hole] = UnifiedTokenSpan{Start: base + start, End: base + end}
	}
	return true
}

// keepFSST copies the compressed strings of the unchanged rows, and compresses
// the others with the same table.
func (b *UnifiedPrimaryLeafBuilder) keepFSST(stored *compactStreamView, hole int) (compactStreamEncoding, bool) {
	s, m := &b.compact.stream, &b.merge
	table, _, _, offsets, data, handled, err := parseFSSTDecoderHeader(stored.data[structuralHdrLen:], stored.count)
	if !handled || err != nil || len(table) == 0 {
		return compactStreamEncoding{}, false
	}
	if s.structural == nil {
		s.structural = new(StructuralScratch)
	}
	sc := &s.structural.fsst
	sc.compLens = slices.Grow(sc.compLens[:0], len(m.source))[:len(m.source)]
	compressed := sc.compBuf[:0]
	parsed := false
	// Unchanged rows between two changes are one copy: [from, to) of data.
	from, to, next := 0, 0, 0
	for at, source := range m.source {
		if source < 0 {
			value := b.columnValue(at, hole)
			if len(value) < 2 || value[0] != '"' {
				return compactStreamEncoding{}, false
			}
			if !parsed && !parseFSSTTableFromBody(&sc.table, stored.data) {
				return compactStreamEncoding{}, false
			}
			parsed = true
			compressed = append(compressed, data[from:to]...)
			from = to
			start := len(compressed)
			compressed = sc.table.encodeRow(compressed, value[1:len(value)-1])
			sc.compLens[at] = len(compressed) - start
			continue
		}
		skipped := to
		for ; next < int(source); next++ {
			skipped += offsets.rowLen(next)
		}
		if skipped != to {
			compressed = append(compressed, data[from:to]...)
			from = skipped
		}
		length := offsets.rowLen(next)
		next++
		to = skipped + length
		if to > len(data) {
			return compactStreamEncoding{}, false
		}
		sc.compLens[at] = length
	}
	compressed = append(compressed, data[from:to]...)
	sc.compBuf = compressed
	dst := appendStructuralHeader(s.structuralBuf[:0], StructuralFSST, len(m.source))
	dst = append(dst, table...)
	dst = encodeRawOffsetsFromLens(dst, sc.compLens)
	dst = append(dst, compressed...)
	s.structuralBuf = dst
	return compactStreamEncoding{kind: compactStreamStructural, count: len(m.source), data: dst},
		len(dst) <= math.MaxUint16
}
