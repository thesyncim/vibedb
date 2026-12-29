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
	return stream, ok && stored.keptCodecSuits(stream)
}

// keptCodecSuits reports whether a column takes about as much space per row in
// its new encoding as it did in the stored one.
func (stored *compactStreamView) keptCodecSuits(stream compactStreamEncoding) bool {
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
	case compactStreamDate:
		stream, ok = b.keepDates(stored, hole)
	case compactStreamStructural:
		if StructuralKind(stored.data[3]) != StructuralFSST {
			return stream, false, nil
		}
		stream, ok = b.keepFSST(stored, hole)
	case compactStreamDictionary:
		if stream, ok = b.keepDictionary(stored, hole); ok {
			break
		}
		if ok = b.spellDictionary(stored, hole); !ok {
			return stream, false, nil
		}
		stream, ok = s.encodeAs(stored.kind, b.columnValues(hole, ranks), ranks, len(b.rows))
	case compactStreamFront, compactStreamAlphabet, compactStreamPrefixInt:
		if stored.kind == compactStreamPrefixInt && stored.data[0]&2 != 0 {
			return stream, false, nil // a progression that the change most likely ends
		}
		if err = b.spellColumn(base, hole); err != nil {
			return stream, false, err
		}
		stream, ok = s.encodeAs(stored.kind, b.columnValues(hole, ranks), ranks, len(b.rows))
	default:
		return stream, false, nil
	}
	return stream, ok && stored.keptCodecSuits(stream), nil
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

// keepIntegers moves the integers of a column without spelling them, copying
// unchanged contiguous spans directly.
func (b *UnifiedPrimaryLeafBuilder) keepIntegers(stored *compactStreamView, hole int) (compactStreamEncoding, bool) {
	s, m := &b.compact.stream, &b.merge
	srcEnc := compactStreamEncoding{
		kind: stored.kind, width: stored.width, count: stored.count, data: stored.data,
	}
	if m.replaces && len(m.source) == stored.count {
		s.integers = slices.Grow(s.integers[:0], stored.count)[:stored.count]
		if !decodeStreamIntValuesInto(s.integers, srcEnc) {
			return compactStreamEncoding{}, false
		}
		for at, source := range m.source {
			if source < 0 {
				var ok bool
				if s.integers[at], ok = CanonicalIntValue(b.columnValue(at, hole)); !ok {
					return compactStreamEncoding{}, false
				}
			}
		}
	} else {
		m.integers = slices.Grow(m.integers[:0], stored.count)[:stored.count]
		if !decodeStreamIntValuesInto(m.integers, srcEnc) {
			return compactStreamEncoding{}, false
		}
		s.integers = slices.Grow(s.integers[:0], len(m.source))[:len(m.source)]
		for at := 0; at < len(m.source); {
			source := m.source[at]
			if source < 0 {
				var ok bool
				if s.integers[at], ok = CanonicalIntValue(b.columnValue(at, hole)); !ok {
					return compactStreamEncoding{}, false
				}
				at++
				continue
			}
			end := at + 1
			for end < len(m.source) && m.source[end] == source+int32(end-at) {
				end++
			}
			copy(s.integers[at:end], m.integers[source:int(source)+end-at])
			at = end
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

// keepDates moves the day ordinals of a date column without spelling them to
// JSON strings and re-parsing unchanged rows.
func (b *UnifiedPrimaryLeafBuilder) keepDates(stored *compactStreamView, hole int) (compactStreamEncoding, bool) {
	s, m := &b.compact.stream, &b.merge
	if len(stored.data) < 4 || stored.width > 32 {
		return compactStreamEncoding{}, false
	}
	base, packed, w := int32(binary.LittleEndian.Uint32(stored.data)), stored.data[4:], int(stored.width)
	s.dates = slices.Grow(s.dates[:0], len(m.source))[:len(m.source)]
	for at, source := range m.source {
		if source < 0 {
			var ok bool
			if s.dates[at], ok = compactDateOrdinal(b.columnValue(at, hole)); !ok {
				return compactStreamEncoding{}, false
			}
			continue
		}
		if w == 0 {
			s.dates[at] = base
		} else {
			s.dates[at] = base + int32(compactReadBits(packed, int(source)*w, w))
		}
	}
	return s.encodeDate(3, s.dates), true
}

// keepDictionary rewrites a dictionary column directly when every changed row
// already exists in the stored dictionary and no long dictionary entry is
// stranded. Unchanged row IDs copy directly without spelling or hashing.
func (b *UnifiedPrimaryLeafBuilder) keepDictionary(stored *compactStreamView, hole int) (compactStreamEncoding, bool) {
	s, m := &b.compact.stream, &b.merge
	if stored.dictCount <= 0 || stored.dictCount > math.MaxUint16 {
		return compactStreamEncoding{}, false
	}
	w := int(stored.width)
	if w == 0 {
		entry, ok := stored.dictionaryEntry(0)
		if !ok {
			return compactStreamEncoding{}, false
		}
		for at, source := range m.source {
			if source < 0 && !bytes.Equal(b.columnValue(at, hole), entry) {
				return compactStreamEncoding{}, false
			}
		}
		s.dict[3] = append(s.dict[3][:0], entry)
		s.data[3] = s.data[3][:0]
		return compactStreamEncoding{
			kind: compactStreamDictionary, width: 0, count: len(m.source), dict: s.dict[3],
		}, true
	}
	// Resolve changed rows first so we fail fast when a new value requires
	// rebuilding the dictionary.
	ids := s.dictRowIDs[:0]
	for at, source := range m.source {
		if source >= 0 {
			continue
		}
		id, found := stored.findDictionaryID(b.columnValue(at, hole))
		if !found {
			return compactStreamEncoding{}, false
		}
		if m.replaces && at < stored.count {
			oldID := int(compactReadBits(stored.data, at*w, w))
			if oldID != id {
				if entry, ok := stored.dictionaryEntry(oldID); ok && len(entry) >= inplaceLongDictEntry {
					return compactStreamEncoding{}, false
				}
			}
		}
		ids = append(ids, uint32(id))
	}
	// If deletions occurred and the dictionary holds a long entry, rebuild so
	// unreferenced long strings are reclaimed.
	dict := slices.Grow(s.dict[3][:0], stored.dictCount)[:stored.dictCount]
	start := uint32(0)
	for id := range stored.dictCount {
		end := uint32(binary.LittleEndian.Uint16(stored.dictDir[id*2:]))
		if !m.replaces && end-start >= inplaceLongDictEntry {
			return compactStreamEncoding{}, false
		}
		dict[id] = stored.dictData[start:end:end]
		start = end
	}
	s.dict[3] = dict
	s.dictRowIDs = ids
	dataBytes := (len(m.source)*w + 7) / 8
	data := slices.Grow(s.data[3][:0], dataBytes)[:dataBytes]
	changedIdx := 0
	if m.replaces && len(m.source) == stored.count && len(data) == len(stored.data) {
		copy(data, stored.data)
		for at, source := range m.source {
			if source < 0 {
				compactOverwriteBits(data, at*w, w, uint64(ids[changedIdx]))
				changedIdx++
			}
		}
	} else {
		clear(data)
		if w == 8 {
			for at := 0; at < len(m.source); {
				source := m.source[at]
				if source < 0 {
					data[at] = byte(ids[changedIdx])
					changedIdx++
					at++
					continue
				}
				end := at + 1
				for end < len(m.source) && m.source[end] == source+int32(end-at) {
					end++
				}
				copy(data[at:end], stored.data[source:int(source)+end-at])
				at = end
			}
		} else {
			for at, source := range m.source {
				if source < 0 {
					compactPutBits(data, at*w, w, uint64(ids[changedIdx]))
					changedIdx++
					continue
				}
				compactPutBits(data, at*w, w, compactReadBits(stored.data, int(source)*w, w))
			}
		}
	}
	s.data[3] = data
	return compactStreamEncoding{
		kind: compactStreamDictionary, width: stored.width, count: len(m.source), data: data, dict: dict,
	}, true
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
			if !parsed && !sc.table.parseFromBody(stored.data) {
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

const inplaceLongDictEntry = 32

// compactOverwriteBits masks out the existing width-bit field at bit before
// writing value (unlike compactPutBits, which assumes zero-initialized memory).
func compactOverwriteBits(dst []byte, bit, width int, value uint64) {
	if width <= 0 {
		return
	}
	byteAt := bit >> 3
	shift := uint(bit & 7)
	n := len(dst)
	if byteAt+8 <= n && int(shift)+width <= 64 {
		var mask uint64
		if width == 64 {
			mask = ^uint64(0)
		} else {
			mask = ((uint64(1) << uint(width)) - 1) << shift
		}
		v := (binary.LittleEndian.Uint64(dst[byteAt:]) &^ mask) | ((value << shift) & mask)
		binary.LittleEndian.PutUint64(dst[byteAt:], v)
		return
	}
	if byteAt+4 <= n && int(shift)+width <= 32 {
		var mask uint32
		if width == 32 {
			mask = ^uint32(0)
		} else {
			mask = ((uint32(1) << uint(width)) - 1) << shift
		}
		v := (binary.LittleEndian.Uint32(dst[byteAt:]) &^ mask) | ((uint32(value) << shift) & mask)
		binary.LittleEndian.PutUint32(dst[byteAt:], v)
		return
	}
	if byteAt+2 <= n && int(shift)+width <= 16 {
		mask := uint16(((uint32(1) << uint(width)) - 1) << shift)
		v := (binary.LittleEndian.Uint16(dst[byteAt:]) &^ mask) | ((uint16(value) << shift) & mask)
		binary.LittleEndian.PutUint16(dst[byteAt:], v)
		return
	}
	if byteAt < n && int(shift)+width <= 8 {
		mask := byte(((uint16(1) << uint(width)) - 1) << shift)
		dst[byteAt] = (dst[byteAt] &^ mask) | ((byte(value) << shift) & mask)
		return
	}
	val := value
	rem := width
	for rem > 0 {
		bitsHere := min(8-int(shift), rem)
		byteMask := byte(((uint16(1) << uint(bitsHere)) - 1) << shift)
		dst[byteAt] = (dst[byteAt] &^ byteMask) | ((byte(val) << shift) & byteMask)
		val >>= uint(bitsHere)
		rem -= bitsHere
		byteAt++
		shift = 0
	}
}

func (stream *compactStreamView) findDictionaryID(needle []byte) (int, bool) {
	n := stream.dictCount
	if n <= 16 {
		for id := 0; id < n; id++ {
			entry, ok := stream.dictionaryEntry(id)
			if !ok {
				return 0, false
			}
			if bytes.Equal(entry, needle) {
				return id, true
			}
		}
		return 0, false
	}
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		entry, ok := stream.dictionaryEntry(mid)
		if !ok {
			return 0, false
		}
		cmp := bytes.Compare(entry, needle)
		if cmp == 0 {
			return mid, true
		}
		if cmp < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return 0, false
}
