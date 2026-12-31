package storeio

import (
	"math"
	"slices"

	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibecodec/compactstream"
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
	if !compactprimary.ShouldKeepCodecs(
		m.keep, b.planner.OpaqueValues, base.shapeCount, base.hasUnion, base.HasOverflowRows(),
		len(m.source), base.rows, header.Generation, uint32(header.Bucket),
	) {
		return false
	}
	entry, ok := base.shapeEntry(0)
	if !ok || entry.rows != base.rows || entry.template.holes == 1 && len(entry.template.static) == 0 {
		return false
	}
	raw := entry.streamRaw
	m.columns = slices.Grow(m.columns, entry.template.holes)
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
func (b *UnifiedPrimaryLeafBuilder) loadColumns(base *CompactPrimaryStripeView, changed, typedBytes int) (bool, error) {
	p := b.planner
	m := &b.merge
	holes := len(m.columns)
	m.first = append(m.first[:0], 0)
	m.mapped = append(m.mapped[:0], -1)
	// Stored rows keep their own span slots for column decoding. ExtractRow
	// appends a second, disjoint range for just the changed rows.
	stored := base.rows * holes
	extra := min(changed*holes, max(0, unifiedBuilderPoolMaxSpans-stored))
	p.Spans = slices.Grow(p.Spans[:0], stored+extra)[:stored]
	entry, _ := base.shapeEntry(0)
	if typedBytes != 0 {
		// Reserve the input tuple widths plus the JSON template once. This
		// is only a bounded estimate: the renderer can grow the heap further.
		static := min(len(entry.template.static), (unifiedBuilderPoolMaxBytes-typedBytes)/changed)
		p.Heap = slices.Grow(p.Heap[:0], typedBytes+static*changed)
	}
	shape := unifiedPrimaryLeafShape{
		Holes: holes, StaticBytes: len(entry.template.static),
		EntryBytes: len(entry.template.raw), Template: entry.template.raw,
	}
	for at, source := range m.source {
		if source >= 0 {
			start := source * int32(holes)
			p.Rows = append(p.Rows, unifiedPrimaryLeafRow{
				HeapOff: unifiedRowInWholeHeap, SpanStart: start, SpanEnd: start + int32(holes),
			})
			continue
		}
		p.Shapes = p.Shapes[:0]
		prevBulkCanonical := p.BulkCanonical
		p.BulkCanonical = false
		err := mapPrimaryLeafErr(p.ExtractRow(at, len(m.source)))
		p.BulkCanonical = prevBulkCanonical
		if err != nil {
			return false, err
		}
		if p.Rows[at].Shape != 0 || !b.rowMatchesTemplate(at, &shape) {
			return false, nil
		}
	}
	p.Shapes = append(p.Shapes[:0], shape)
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
	return b.decodeMergeColumn(base, nil, &m.columns[hole], 0, hole, base.rows, len(m.columns), b.planner.Spans[hole:])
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
	return compactprimary.KeptCodecSuits(stored.toCodec(), stream.toCodec())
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
	return b.compact.stream.encodeShape(b.columnValues(hole, ranks), ranks, len(b.planner.Rows)), nil
}

// keepsColumn reports whether the changes leave every value of a column as it
// is.
func (b *UnifiedPrimaryLeafBuilder) keepsColumn(hole int) bool {
	m := &b.merge
	stored := m.columns[hole].toCodec()
	var keep bool
	m.stored, keep = compactprimary.KeepsColumn(&stored, m.source, m.replaces, m.stored, func(at int) []byte {
		return b.columnValue(at, hole)
	})
	return keep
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
		stream, ok = s.encodeAs(stored.kind, b.columnValues(hole, ranks), ranks, len(b.planner.Rows))
	case compactStreamFront, compactStreamAlphabet, compactStreamPrefixInt:
		if stored.kind == compactStreamPrefixInt && stored.data[0]&2 != 0 {
			return stream, false, nil // a progression that the change most likely ends
		}
		if err = b.spellColumn(base, hole); err != nil {
			return stream, false, err
		}
		stream, ok = s.encodeAs(stored.kind, b.columnValues(hole, ranks), ranks, len(b.planner.Rows))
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
	span := b.planner.Spans[int(b.planner.Rows[row].SpanStart)+hole]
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
	case compactStreamFront, compactStreamAlphabet, compactStreamPrefixInt:
		enc, ok := compactprimary.EncodeStreamAs(s.syncInner(), kind, values, ranks, leafRows)
		return compactStreamEncodingFromCodec(enc), ok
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
	cs := stored.toCodec()
	var enc compactstream.Encoding
	var ok bool
	enc, s.integers, m.integers, ok = compactprimary.KeepIntegers(
		s.syncInner(), &cs, m.source, m.replaces, s.integers, m.integers,
		func(at int) []byte { return b.columnValue(at, hole) },
	)
	return compactStreamEncodingFromCodec(enc), ok
}

// keepDates moves the day ordinals of a date column without spelling them to
// JSON strings and re-parsing unchanged rows.
func (b *UnifiedPrimaryLeafBuilder) keepDates(stored *compactStreamView, hole int) (compactStreamEncoding, bool) {
	s, m := &b.compact.stream, &b.merge
	cs := stored.toCodec()
	var enc compactstream.Encoding
	var ok bool
	enc, s.dates, ok = compactprimary.KeepDates(
		s.syncInner(), &cs, m.source, s.dates,
		func(at int) []byte { return b.columnValue(at, hole) },
	)
	return compactStreamEncodingFromCodec(enc), ok
}

// keepDictionary rewrites a dictionary column directly when every changed row
// already exists in the stored dictionary and no long dictionary entry is
// stranded. Unchanged row IDs copy directly without spelling or hashing.
func (b *UnifiedPrimaryLeafBuilder) keepDictionary(stored *compactStreamView, hole int) (compactStreamEncoding, bool) {
	s, m := &b.compact.stream, &b.merge
	cs := stored.toCodec()
	var enc compactstream.Encoding
	var ok bool
	enc, s.dict[3], s.data[3], s.dictRowIDs, ok = compactprimary.KeepDictionary(
		&cs, m.source, m.replaces, s.dict[3], s.data[3], s.dictRowIDs,
		func(at int) []byte { return b.columnValue(at, hole) },
	)
	return compactStreamEncodingFromCodec(enc), ok
}

// spellDictionary puts the distinct spellings of a dictionary column on the
// heap once, and points the stored rows at them.
func (b *UnifiedPrimaryLeafBuilder) spellDictionary(stored *compactStreamView, hole int) bool {
	m := &b.merge
	cs := stored.toCodec()
	count := stored.count
	m.cpSpans = slices.Grow(m.cpSpans[:0], int(count))[:count]
	var ok bool
	b.planner.Heap, b.compact.stream.dictRowIDs, ok = compactprimary.SpellDictionary(
		b.planner.Heap, &cs, 0, 1, m.cpSpans, b.compact.stream.dictRowIDs,
	)
	if !ok {
		return false
	}
	holes := len(m.columns)
	for row := range count {
		b.planner.Spans[int(row)*holes+hole] = UnifiedTokenSpan(m.cpSpans[row])
	}
	return true
}

// keepFSST copies the compressed strings of the unchanged rows, and compresses
// the others with the same table.
func (b *UnifiedPrimaryLeafBuilder) keepFSST(stored *compactStreamView, hole int) (compactStreamEncoding, bool) {
	s, m := &b.compact.stream, &b.merge
	if s.structural == nil {
		s.structural = new(StructuralScratch)
	}
	cs := stored.toCodec()
	var enc compactstream.Encoding
	var ok bool
	enc, s.structuralBuf, ok = compactprimary.KeepFSST(
		s.structuralBuf, &s.structural.fsst.inner, &cs, m.source,
		func(at int) []byte { return b.columnValue(at, hole) },
	)
	return compactStreamEncodingFromCodec(enc), ok
}
