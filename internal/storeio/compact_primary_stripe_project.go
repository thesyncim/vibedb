package storeio

import (
	"encoding/binary"
	"slices"
)

func (v *CompactPrimaryStripeView) AppendKey(dst []byte, row int) ([]byte, bool) {
	if v == nil {
		return dst, false
	}
	return v.key.appendValue(dst, row)
}

func (v *CompactPrimaryStripeView) AppendValue(dst []byte, row int) ([]byte, bool) {
	if v == nil || row < 0 || row >= v.rows || v.IsOverflow(row) {
		return dst, false
	}
	if v.shapeCount == 1 && len(v.overflow) == 0 {
		if v.hasUnion {
			return v.appendValueUnion(dst, 0, row)
		}
		return v.appendValueSingleShape(dst, row)
	}
	shape := v.rowShape(row)
	ordinal := v.shapeOrdinal(row, shape)
	if v.hasUnion && v.isUnionShape(shape) {
		return v.appendValueUnion(dst, shape, ordinal)
	}
	return v.appendValueOrdinal(dst, row, shape, ordinal)
}

// appendValueSingleShape renders a shape-identical row without carrying a
// shape ordinal through the general multi-shape path. A rank-affine stream
// uses the physical row directly; ordinary streams see the same value because
// the one shape makes its ordinal equal to that row.
func (v *CompactPrimaryStripeView) appendValueSingleShape(
	dst []byte,
	row int,
) ([]byte, bool) {
	if v == nil || row < 0 || row >= v.rows || v.IsOverflow(row) {
		return dst, false
	}
	entry, ok := v.shapeEntry(0)
	if !ok || row < 0 || row >= entry.rows {
		return dst, false
	}
	if v.payload[11]&compactPrimaryHasVCC1 != 0 {
		return v.appendValueOrdinalVCC1(dst, entry, row, row)
	}
	start := len(dst)
	streamRaw := entry.streamRaw
	previous := uint32(0)
	for hole := 0; hole < entry.template.holes; hole++ {
		end := binary.LittleEndian.Uint32(entry.template.ends[hole*4:])
		dst = append(dst, entry.template.static[previous:end]...)
		previous = end
		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			return dst[:start], false
		}
		dst, ok = stream.appendValue(dst, row)
		if !ok {
			return dst[:start], false
		}
		streamRaw = streamRaw[stream.encoded:]
	}
	return append(dst, entry.template.static[previous:]...), true
}

// ValueLength is the exact number of bytes AppendValue appends for an inline
// row, computed without copying. Point-read admission charges it before the
// copy. Overflow rows report false; their length is in the overflow header.
func (v *CompactPrimaryStripeView) ValueLength(row int) (int, bool) {
	return v.valueLength(row)
}

// valueLength computes one inline row's exact JSON length without appending to
// a destination. Projection fallback uses it to reject an undersized bounded
// scratch before AppendValue can grow that scratch behind the work budget.
func (v *CompactPrimaryStripeView) valueLength(row int) (int, bool) {
	if v == nil || row < 0 || row >= v.rows || v.IsOverflow(row) {
		return 0, false
	}
	shape := v.rowShape(row)
	if shape < 0 || shape >= v.shapeCount {
		return 0, false
	}
	if v.hasUnion && v.isUnionShape(shape) {
		return v.valueLengthUnion(shape, v.shapeOrdinal(row, shape))
	}
	entry, ok := v.shapeEntry(shape)
	if !ok || entry.rows < 0 {
		return 0, false
	}
	ordinal := v.shapeOrdinal(row, shape)
	if ordinal < 0 || ordinal >= entry.rows || len(entry.template.ends) < (entry.template.holes+1)*4 {
		return 0, false
	}
	if v.payload[11]&compactPrimaryHasVCC1 != 0 {
		return v.valueLengthVCC1(entry, row, ordinal)
	}
	length := 0
	previous := uint32(0)
	streamRaw := entry.streamRaw
	for hole := 0; hole < entry.template.holes; hole++ {
		end := binary.LittleEndian.Uint32(entry.template.ends[hole*4:])
		if end < previous || uint64(end) > uint64(len(entry.template.static)) {
			return 0, false
		}
		part := int(end - previous)
		if length > int(^uint(0)>>1)-part {
			return 0, false
		}
		length += part
		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			return 0, false
		}
		part, _, ok = compactProjectionValueLen(stream, stream.shapeCoordinate(row, ordinal))
		if !ok || length > int(^uint(0)>>1)-part {
			return 0, false
		}
		length += part
		streamRaw = streamRaw[stream.encoded:]
		previous = end
	}
	last := binary.LittleEndian.Uint32(entry.template.ends[entry.template.holes*4:])
	if last < previous || uint64(last) > uint64(len(entry.template.static)) {
		return 0, false
	}
	part := int(last - previous)
	if length > int(^uint(0)>>1)-part {
		return 0, false
	}
	return length + part, true
}

// appendValueOrdinal reconstructs a row after a sequential caller has already
// counted this shape's ordinal. Point reads use AppendValue; ordered cursors
// carry the monotonically increasing ordinal instead of rescanning up to one
// restart block of shape codes for every row.
func (v *CompactPrimaryStripeView) appendValueOrdinal(
	dst []byte,
	row, shape, ordinal int,
) ([]byte, bool) {
	if v == nil || row < 0 || row >= v.rows || v.IsOverflow(row) ||
		shape < 0 || shape >= v.shapeCount {
		return dst, false
	}
	if v.hasUnion && v.isUnionShape(shape) {
		return v.appendValueUnion(dst, shape, ordinal)
	}
	entry, ok := v.shapeEntry(shape)
	if !ok || ordinal < 0 || ordinal >= entry.rows {
		return dst, false
	}
	if v.payload[11]&compactPrimaryHasVCC1 != 0 {
		return v.appendValueOrdinalVCC1(dst, entry, row, ordinal)
	}
	start := len(dst)
	streamRaw := entry.streamRaw
	previous := uint32(0)
	for hole := 0; hole < entry.template.holes; hole++ {
		end := binary.LittleEndian.Uint32(entry.template.ends[hole*4:])
		dst = append(dst, entry.template.static[previous:end]...)
		previous = end
		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			return dst[:start], false
		}
		dst, ok = stream.appendValue(dst, stream.shapeCoordinate(row, ordinal))
		if !ok {
			return dst[:start], false
		}
		streamRaw = streamRaw[stream.encoded:]
	}
	return append(dst, entry.template.static[previous:]...), true
}

// AppendRawValue returns either canonical inline JSON or the encoded overflow
// descriptor used by scan callbacks.
func (v *CompactPrimaryStripeView) AppendRawValue(
	dst []byte, row int,
) (out []byte, overflow, ok bool) {
	if ref, found := v.OverflowRef(row); found {
		out = slices.Grow(dst, PageRefSize)
		start := len(out)
		out = out[:start+PageRefSize]
		encodePageRef(out[start:], ref)
		return out, true, true
	}
	out, ok = v.AppendValue(dst, row)
	return out, false, ok
}

// RenderRecordsWithScratch materializes compact rows into the bounded mutation
// workspace. The returned records borrow scratch until its next use.
func (v *CompactPrimaryStripeView) RenderRecordsWithScratch(
	scratch *PrimaryLeafMutationScratch,
) ([]CommonPrimaryLeafRecord, error) {
	if v == nil || !scratch.reset(v.rows) {
		return nil, ErrCommonPrimaryLeafFull
	}
	initialCap := cap(scratch.heap)
	for row := 0; row < v.rows; row++ {
		start := len(scratch.heap)
		var decoded bool
		scratch.heap, decoded = v.AppendKey(scratch.heap, row)
		if !decoded {
			return nil, ErrCommonPrimaryLeafCorrupt
		}
		keyEnd := len(scratch.heap)
		if !v.IsOverflow(row) {
			scratch.heap, decoded = v.AppendValue(scratch.heap, row)
			if !decoded {
				return nil, ErrCommonPrimaryLeafCorrupt
			}
		}
		end := len(scratch.heap)
		slot, ok := v.PostingSlot(row)
		if !ok && v.rows <= CommonPrimaryLeafWideSlots {
			return nil, ErrCommonPrimaryLeafCorrupt
		}
		value := CommonPrimaryLeafValue{Inline: scratch.heap[keyEnd:end:end]}
		if v.IsOverflow(row) {
			ref, found := v.OverflowRef(row)
			if !found {
				return nil, ErrCommonPrimaryLeafCorrupt
			}
			value = CommonPrimaryLeafValue{Overflow: ref}
		}
		stamp, _ := v.StampAt(row)
		scratch.records = append(scratch.records, CommonPrimaryLeafRecord{
			Key: scratch.heap[start:keyEnd:keyEnd], Value: value, Slot: slot,
			StampWall: stamp.Wall, StampLogical: stamp.Logical,
		})
	}
	// Growing the byte slice leaves earlier rows borrowing superseded
	// buffers. Rebase only on growth, using the output lengths as offsets.
	if cap(scratch.heap) != initialCap {
		pos := 0
		for i := range scratch.records {
			rec := &scratch.records[i]
			end := pos + len(rec.Key)
			rec.Key = scratch.heap[pos:end:end]
			pos = end
			if rec.Value.Inline != nil {
				end = pos + len(rec.Value.Inline)
				rec.Value.Inline = scratch.heap[pos:end:end]
				pos = end
			}
		}
	}
	return scratch.records, nil
}

func (e compactPrimaryShapeView) streamAtHole(hole int) (compactStreamView, bool) {
	if hole < 0 || hole >= e.template.holes {
		return compactStreamView{}, false
	}
	streamRaw := e.streamRaw
	for at := 0; at <= hole; at++ {
		stream, admitted := admittedCompactStreamWithDict(streamRaw, e.dict)
		if !admitted {
			return compactStreamView{}, false
		}
		if at == hole {
			return stream, true
		}
		streamRaw = streamRaw[stream.encoded:]
	}
	return compactStreamView{}, false
}

func (v *CompactPrimaryStripeView) resolveShapeHoleStream(
	shape int,
	resolver *UnifiedHoleResolver,
) (entry compactPrimaryShapeView, stream compactStreamView, absent, ok bool) {
	entry, found := v.shapeEntry(shape)
	if !found {
		return entry, stream, false, false
	}
	hole := resolver.resolveCompactTemplate(entry.template)
	if hole == UnifiedHoleAbsent {
		return entry, stream, true, true
	}
	stream, ok = entry.streamAtHole(hole)
	return entry, stream, false, ok
}

func (v *CompactPrimaryStripeView) CountDictionaryHoleEqual(
	holes []int,
	needle []byte,
) (matched int, ok bool) {
	if v == nil || v.hasUnion || len(v.overflow) != 0 || len(holes) != v.shapeCount {
		return 0, false
	}
	for shape, hole := range holes {
		if hole == UnifiedHoleAbsent {
			continue
		}
		entry, found := v.shapeEntry(shape)
		if !found {
			return 0, false
		}
		stream, admitted := entry.streamAtHole(hole)
		if !admitted {
			return 0, false
		}
		count, supported := stream.countDictionaryEqual(needle)
		if !supported {
			return 0, false
		}
		matched += count
	}
	return matched, true
}

// CountResolvedDictionaryEqual evaluates one scalar equality directly over
// dictionary streams after resolving the path once per shape. It returns
// ok=false when any present shape needs a non-dictionary comparison.
func (v *CompactPrimaryStripeView) CountResolvedDictionaryEqual(
	resolver *UnifiedHoleResolver,
	needle []byte,
) (matched int, ok bool) {
	if v == nil || v.hasUnion || resolver == nil || len(v.overflow) != 0 {
		return 0, false
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		_, stream, absent, admitted := v.resolveShapeHoleStream(shape, resolver)
		if !admitted {
			return 0, false
		}
		if absent {
			continue
		}
		count, supported := stream.countDictionaryEqual(needle)
		if !supported {
			return 0, false
		}
		matched += count
	}
	return matched, true
}

// CountResolvedSpellingEqual evaluates exact canonical-spelling equality over
// every compact scalar codec. scratch carries front-coded reconstruction state
// across shapes and scans; it is returned even when ok=false.
func (v *CompactPrimaryStripeView) CountResolvedSpellingEqual(
	resolver *UnifiedHoleResolver,
	needle, scratch []byte,
) (matched int, out []byte, ok bool) {
	if v == nil || v.hasUnion || resolver == nil || len(v.overflow) != 0 {
		return 0, scratch, false
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		_, stream, absent, admitted := v.resolveShapeHoleStream(shape, resolver)
		if !admitted {
			return 0, scratch, false
		}
		if absent {
			continue
		}
		var count int
		if stream.kind == compactStreamRankAffine {
			count, ok = v.rankAffineShapeSpelling(stream, shape, needle), true
		} else {
			count, scratch, ok = stream.countSpellingEqual(needle, scratch)
		}
		if !ok {
			return 0, scratch, false
		}
		matched += count
	}
	return matched, scratch, true
}

// CountResolvedIntegerEqual evaluates exact integer equality directly over
// FOR or delta streams after resolving the path once per shape. The stream
// counters consume all encoded rows; no posting list or pruning metadata is
// consulted. ok=false asks the caller to use the general scalar path.
func (v *CompactPrimaryStripeView) CountResolvedIntegerEqual(
	resolver *UnifiedHoleResolver,
	needle int64,
) (matched int, ok bool) {
	if v == nil || v.hasUnion || resolver == nil || len(v.overflow) != 0 {
		return 0, false
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		_, stream, absent, admitted := v.resolveShapeHoleStream(shape, resolver)
		if !admitted {
			return 0, false
		}
		if absent {
			continue
		}
		var count int
		var supported bool
		if stream.kind == compactStreamRankAffine {
			count = v.rankAffineShapeEqual(stream, shape, needle)
			supported = stream.rankAffineIsNumber()
		} else {
			count, supported = stream.countIntegerEqual(needle)
		}
		if !supported {
			return 0, false
		}
		matched += count
	}
	return matched, true
}

// CountResolvedIntegerOrdered evaluates one exact signed-integer ordering
// over eligible compact streams, including RankAffine, FOR, and validated
// bare PrefixInt, after resolving the path once per shape. It is all-or-nothing
// at stripe granularity: an overflow bitmap, malformed stream, absent target
// container, or unsupported target returns ok=false and discards any local
// count so the caller can run the authoritative generic executor.
func (v *CompactPrimaryStripeView) CountResolvedIntegerOrdered(
	resolver *UnifiedHoleResolver,
	needle int64,
	op UnifiedIntegerOrder,
) (matched int, ok bool) {
	return v.countResolvedIntegerOrdered(resolver, needle, op, true)
}

func (v *CompactPrimaryStripeView) countResolvedIntegerOrdered(
	resolver *UnifiedHoleResolver,
	needle int64,
	op UnifiedIntegerOrder,
	allowPrefix bool,
) (matched int, ok bool) {
	if v == nil || v.hasUnion || resolver == nil || !validUnifiedIntegerOrder(op) ||
		len(v.overflow) != 0 {
		return 0, false
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		_, stream, absent, admitted := v.resolveShapeHoleStream(shape, resolver)
		if !admitted {
			return 0, false
		}
		if absent {
			continue
		}
		var count int
		var supported bool
		if stream.kind == compactStreamRankAffine {
			count, supported = v.rankAffineShapeOrdered(stream, shape, needle, op)
		} else if stream.kind == compactStreamFOR ||
			(stream.kind == compactStreamPrefixInt && allowPrefix) {
			count, supported = stream.countIntegerOrdered(needle, op)
		}
		if !supported {
			return 0, false
		}
		matched += count
	}
	return matched, true
}

// CountResolvedIntegerInterval evaluates one normalized signed interval over
// every resolved compact target stream. It is all-or-nothing at stripe
// granularity: overflow, malformed data, a container target, or an unsupported
// target discards the local count and asks the caller to use the generic path.
func (v *CompactPrimaryStripeView) CountResolvedIntegerInterval(
	resolver *UnifiedHoleResolver,
	interval UnifiedIntegerInterval,
) (matched int, ok bool) {
	return v.countResolvedIntegerInterval(resolver, interval, true)
}

func (v *CompactPrimaryStripeView) countResolvedIntegerInterval(
	resolver *UnifiedHoleResolver,
	interval UnifiedIntegerInterval,
	allowPrefix bool,
) (matched int, ok bool) {
	if v == nil || v.hasUnion || resolver == nil || len(v.overflow) != 0 {
		return 0, false
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		_, stream, absent, admitted := v.resolveShapeHoleStream(shape, resolver)
		if !admitted {
			return 0, false
		}
		if absent {
			continue
		}
		var count int
		var supported bool
		if stream.kind == compactStreamRankAffine {
			count, supported = v.rankAffineShapeInterval(stream, shape, interval)
		} else if stream.kind == compactStreamFOR ||
			(stream.kind == compactStreamPrefixInt && allowPrefix) {
			count, supported = stream.countIntegerInterval(interval)
		}
		if !supported {
			return 0, false
		}
		matched += count
	}
	return matched, true
}

// CountResolvedIntegerExtrema reduces one resolved path over eligible compact
// streams, including RankAffine, FOR, and validated bare PrefixInt. It
// resolves the path once per shape and validates the complete target stream
// before publishing any result. Overflow rows, malformed geometry,
// unsupported targets, width-64 lanes, and signed-wrapping FOR spans therefore
// decline the complete stripe atomically.
func (v *CompactPrimaryStripeView) CountResolvedIntegerExtrema(
	resolver *UnifiedHoleResolver,
) (result UnifiedIntegerExtremaResult, ok bool) {
	if v == nil || v.hasUnion || resolver == nil || len(v.overflow) != 0 {
		return UnifiedIntegerExtremaResult{}, false
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		_, stream, absent, admitted := v.resolveShapeHoleStream(shape, resolver)
		if !admitted {
			return UnifiedIntegerExtremaResult{}, false
		}
		if absent {
			continue
		}
		var minimum, maximum int64
		var streamFound, supported bool
		if stream.kind == compactStreamRankAffine {
			minimum, maximum, streamFound, supported = v.rankAffineShapeExtrema(stream, shape)
		} else if stream.kind == compactStreamFOR || stream.kind == compactStreamPrefixInt {
			minimum, maximum, streamFound, supported = stream.countIntegerExtrema()
		}
		if !supported {
			return UnifiedIntegerExtremaResult{}, false
		}
		if streamFound {
			if !result.Found || minimum < result.Min {
				result.Min = minimum
			}
			if !result.Found || maximum > result.Max {
				result.Max = maximum
			}
			result.Found = true
		}
	}
	return result, true
}

// CountResolvedNumberEqual evaluates exact JSON decimal equality over compact
// numeric streams. scratch and ids are caller-owned reusable workspaces and
// are returned on every path so the warmed query remains allocation-free.
func (v *CompactPrimaryStripeView) CountResolvedNumberEqual(
	resolver *UnifiedHoleResolver,
	needle []byte,
	needleInt int64,
	needleIsInt bool,
	scratch []byte,
	ids []uint64,
) (matched int, out []byte, outIDs []uint64, ok bool) {
	if v == nil || v.hasUnion || resolver == nil || len(v.overflow) != 0 {
		return 0, scratch, ids, false
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		_, stream, absent, admitted := v.resolveShapeHoleStream(shape, resolver)
		if !admitted {
			return 0, scratch, ids, false
		}
		if absent {
			continue
		}
		var count int
		if stream.kind == compactStreamRankAffine {
			ok = stream.rankAffineIsNumber()
			if needleIsInt {
				count = v.rankAffineShapeEqual(stream, shape, needleInt)
			}
		} else {
			count, scratch, ids, ok = stream.countNumberEqual(
				needle, needleInt, needleIsInt, scratch, ids,
			)
		}
		if !ok {
			return 0, scratch, ids, false
		}
		matched += count
	}
	return matched, scratch, ids, true
}

// AppendResolvedHole appends one scalar hole without reconstructing the rest
// of the document. supported=false asks the caller to take its container path.
func (v *CompactPrimaryStripeView) AppendResolvedHole(
	dst []byte,
	row int,
	resolver *UnifiedHoleResolver,
) (out []byte, found, supported bool) {
	if v == nil || resolver == nil || row < 0 || row >= v.rows {
		return dst, false, false
	}
	shape := v.rowShape(row)
	_, stream, absent, admitted := v.resolveShapeHoleStream(shape, resolver)
	if !admitted {
		return dst, false, false
	}
	if absent {
		return dst, false, true
	}
	ordinal := v.shapeOrdinal(row, shape)
	out, ok := stream.appendValue(dst, stream.shapeCoordinate(row, ordinal))
	return out, ok, ok
}

// CompactScalarColumn reads the scalar at one path from every row of a leaf.
type CompactScalarColumn struct {
	stream compactStreamView
	refs   *CompactColumnRefs // of a stream coded against another column
	absent bool
}

// CompactColumnRefs holds the columns of a leaf that others are coded against.
type CompactColumnRefs struct {
	streams [vccMaxRefHoles]compactStreamView
	count   int
}

// OpenScalarColumn prepares the column at the resolver's path. It reports false
// when the rows differ in shape, keep values elsewhere or have more than a
// scalar at the path; their documents must then be read. The column uses refs,
// which only columns of the same leaf may share.
func (v *CompactPrimaryStripeView) OpenScalarColumn(
	resolver *UnifiedHoleResolver, refs *CompactColumnRefs,
) (column CompactScalarColumn, ok bool) {
	if v == nil || v.hasUnion || v.shapeCount != 1 || len(v.overflow) != 0 {
		return column, false
	}
	entry, stream, absent, admitted := v.resolveShapeHoleStream(0, resolver)
	if !admitted {
		return column, false
	}
	if absent {
		return CompactScalarColumn{absent: true}, true
	}
	column.stream = stream
	if stream.kind == compactStreamCrossDelta || stream.kind == compactStreamCrossFD {
		if refs == nil {
			return column, false
		}
		column.refs = refs
		return column, loadVCC1RefStreams(entry, v.rows, &refs.streams, &refs.count)
	}
	return column, true
}

// Absent reports that no row has a value.
func (c *CompactScalarColumn) Absent() bool { return c.absent }

// AppendValue appends the JSON of a row's value to dst.
func (c *CompactScalarColumn) AppendValue(dst []byte, row int) ([]byte, bool) {
	if c.refs == nil {
		return c.stream.appendValue(dst, row)
	}
	if c.stream.kind == compactStreamCrossFD {
		id, ok := decodeCrossFDValueIDAt(&c.stream, &c.refs.streams, c.refs.count, row)
		if !ok {
			return dst, false
		}
		value, ok := c.stream.dictionaryEntry(id)
		return append(dst, value...), ok
	}
	value, isDate, ok := decodeCrossDeltaValueAt(&c.stream, &c.refs.streams, c.refs.count, row)
	if !ok {
		return dst, false
	}
	if isDate {
		return appendCompactDate(dst, int32(value)), true
	}
	return AppendCanonicalInt(dst, value), true
}

func (v *CompactPrimaryStripeView) ResolveHoles(
	dst []int,
	resolver *UnifiedHoleResolver,
) ([]int, bool) {
	if v == nil || v.hasUnion || resolver == nil {
		return dst, false
	}
	mark := len(dst)
	for shape := 0; shape < v.shapeCount; shape++ {
		entry, ok := v.shapeEntry(shape)
		if !ok {
			return dst[:mark], false
		}
		dst = append(dst, resolver.resolveCompactTemplate(entry.template))
	}
	return dst, true
}
