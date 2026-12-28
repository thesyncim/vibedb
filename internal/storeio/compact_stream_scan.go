package storeio

import (
	"bytes"
	"encoding/binary"
	"slices"

	"github.com/thesyncim/vibejson/x/jsoncmp"
)

func countPrefixIntegerArithmetic(first, step int64, count int, needle int64) int {
	if count <= 0 || needle < 0 {
		return 0
	}
	if step == 0 {
		if needle == first {
			return count
		}
		return 0
	}
	if step > 0 {
		if needle < first {
			return 0
		}
		difference := uint64(needle - first)
		stepMagnitude := uint64(step)
		if difference%stepMagnitude != 0 {
			return 0
		}
		row := difference / stepMagnitude
		if row < uint64(count) {
			return 1
		}
		return 0
	}
	if needle > first {
		return 0
	}
	difference := uint64(first - needle)
	stepMagnitude := uint64(-step)
	if difference%stepMagnitude != 0 {
		return 0
	}
	row := difference / stepMagnitude
	if row < uint64(count) {
		return 1
	}
	return 0
}

// countBarePrefixIntegerEqual answers a valid bare arithmetic PrefixInt with
// the same exact arithmetic used by its encoder. A nonzero step has at most
// one match, so the quotient check avoids reconstructing every row; a zero
// step is the valid constant-stream case.
func (v compactStreamView) countBarePrefixIntegerEqual(needle int64) (matched int, supported bool) {
	first, step, supported := v.barePrefixIntegerArithmetic()
	if !supported {
		return 0, false
	}
	return countPrefixIntegerArithmetic(first, step, v.count, needle), true
}

// countIntegerEqual answers exact integer equality without formatting values
// back into JSON. FOR compares packed offsets, delta streams consume every
// restart and varint in row order, and a bare arithmetic PrefixInt uses its
// checked first/step descriptor directly.
func (v compactStreamView) countIntegerEqual(needle int64) (matched int, supported bool) {
	switch v.kind {
	case compactStreamFOR:
		base := int64(binary.LittleEndian.Uint64(v.data))
		delta := uint64(needle) - uint64(base)
		if v.width < 64 {
			limit := uint64(1) << v.width
			if needle < base || delta >= limit {
				// An impossible packed value preserves the full encoded-row scan
				// for an out-of-range predicate without a separate branch per row.
				delta = limit
			}
		} else if needle < base {
			// A 64-bit packed lane has no impossible sentinel. Keep this rare
			// boundary on the general path rather than claiming a scan we did
			// not perform.
			return 0, false
		}
		return countCompactPackedEqual(
			v.data[8:], v.count, int(v.width), delta,
		), true
	case compactStreamDelta:
		restarts := (v.count + compactStreamRestart - 1) / compactStreamRestart
		cursor := 4 * restarts
		var value int64
		for row := 0; row < v.count; row++ {
			if row%compactStreamRestart == 0 {
				value = int64(binary.LittleEndian.Uint64(v.data[cursor:]))
				cursor += 8
			} else {
				u, n, _ := readCompactUvarint(v.data[cursor:])
				cursor += n
				value += int64(u>>1) ^ -int64(u&1)
			}
			if value == needle {
				matched++
			}
		}
		return matched, true
	case compactStreamDeltaPack:
		blocks := (v.count + compactStreamRestart - 1) / compactStreamRestart
		for block := 0; block < blocks; block++ {
			cursor := int(binary.LittleEndian.Uint32(v.data[block*4:]))
			value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
			width := int(v.data[cursor+8])
			packed := v.data[cursor+9:]
			rows := min(compactStreamRestart, v.count-block*compactStreamRestart)
			if value == needle {
				matched++
			}
			for row := 1; row < rows; row++ {
				u := compactReadBits(packed, (row-1)*width, width)
				value += int64(u>>1) ^ -int64(u&1)
				if value == needle {
					matched++
				}
			}
		}
		return matched, true
	case compactStreamPrefixInt:
		return v.countBarePrefixIntegerEqual(needle)
	default:
		return 0, false
	}
}

func (v compactStreamView) validIntegerFORData() bool {
	if v.kind != compactStreamFOR || v.count < 0 || v.width > 64 || len(v.data) < 8 {
		return false
	}
	packedBytes := (uint64(v.count)*uint64(v.width) + 7) / 8
	return packedBytes == uint64(len(v.data)-8)
}

// countIntegerLess scans one exact FOR stream for values below an exclusive
// signed threshold. For widths below 64 the signed ordering lets us compare
// packed unsigned deltas directly; a threshold outside the representable
// range becomes an all-zero or all-one result without touching the data. A
// full-width or structurally valid wrapping FOR stream reconstructs each
// signed value in the scalar bounded reader.
func (v compactStreamView) countIntegerLess(needle int64) (matched int, supported bool) {
	if !v.validIntegerFORData() {
		return 0, false
	}
	base := int64(binary.LittleEndian.Uint64(v.data))
	// Writer-produced FOR streams choose the signed minimum as base, so a
	// sub-64-bit span cannot wrap. The admitted binary grammar does not depend
	// on writer provenance, though: reconstruct a structurally valid wrapped
	// span exactly instead of applying the ordinary unsigned-delta shortcut.
	limit := uint64(0)
	if v.width < 64 {
		limit = uint64(1) << v.width
	}
	wrapped := v.width > 0 && v.width < 64 &&
		base > int64(1<<63-1)-int64(limit-1)
	if v.width == 64 || wrapped {
		for row := 0; row < v.count; row++ {
			delta := compactReadBits(v.data[8:], row*int(v.width), int(v.width))
			value := int64(uint64(base) + delta)
			if value < needle {
				matched++
			}
		}
		return matched, true
	}
	if needle <= base {
		return 0, true
	}
	delta := uint64(needle) - uint64(base)
	if delta >= limit {
		return v.count, true
	}
	return countCompactPackedLess(v.data[8:], v.count, int(v.width), delta), true
}

func prefixIntegerOrderedMatch(
	first, step int64, row int, needle int64, op UnifiedIntegerOrder,
) bool {
	value := first + step*int64(row)
	switch op {
	case UnifiedIntegerLess:
		return value < needle
	case UnifiedIntegerLessEqual:
		return value <= needle
	case UnifiedIntegerGreater:
		return value > needle
	default:
		return value >= needle
	}
}

// countPrefixIntegerOrdered uses the checked arithmetic descriptor to find
// the one predicate boundary over ordinary shape ordinals. The domain proof
// makes the sequence monotone and keeps every endpoint/interior value inside
// the nonnegative signed range, so the binary search needs no signed division
// or ceiling arithmetic.
func countPrefixIntegerOrdered(
	first, step int64, count int, needle int64, op UnifiedIntegerOrder,
) int {
	if count <= 0 {
		return 0
	}
	if step == 0 {
		if prefixIntegerOrderedMatch(first, 0, 0, needle, op) {
			return count
		}
		return 0
	}
	firstMatch := prefixIntegerOrderedMatch(first, step, 0, needle, op)
	lastMatch := prefixIntegerOrderedMatch(first, step, count-1, needle, op)
	if firstMatch == lastMatch {
		if firstMatch {
			return count
		}
		return 0
	}
	lo, hi := 0, count
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if prefixIntegerOrderedMatch(first, step, mid, needle, op) == firstMatch {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if firstMatch {
		return lo
	}
	return count - lo
}

func (v compactStreamView) countPrefixIntegerOrdered(
	needle int64, op UnifiedIntegerOrder,
) (matched int, supported bool) {
	first, step, supported := v.barePrefixIntegerArithmetic()
	if !supported {
		return 0, false
	}
	return countPrefixIntegerOrdered(first, step, v.count, needle, op), true
}

// countIntegerOrdered uses the exact less-than scan for FOR streams and a
// checked monotone ordinal boundary for bare PrefixInt streams. The FOR
// boundary checks avoid overflowing MinInt64/MaxInt64; complements are taken
// only after a complete exact scan.
func (v compactStreamView) countIntegerOrdered(
	needle int64, op UnifiedIntegerOrder,
) (matched int, supported bool) {
	if !validUnifiedIntegerOrder(op) {
		return 0, false
	}
	if v.kind == compactStreamPrefixInt {
		return v.countPrefixIntegerOrdered(needle, op)
	}
	const maxInt64Value = int64(1<<63 - 1)
	switch op {
	case UnifiedIntegerLess:
		return v.countIntegerLess(needle)
	case UnifiedIntegerLessEqual:
		if needle == maxInt64Value {
			if !v.validIntegerFORData() {
				return 0, false
			}
			return v.count, true
		}
		return v.countIntegerLess(needle + 1)
	case UnifiedIntegerGreater:
		if needle == maxInt64Value {
			if !v.validIntegerFORData() {
				return 0, false
			}
			return 0, true
		}
		matched, supported = v.countIntegerLess(needle + 1)
		return v.count - matched, supported
	case UnifiedIntegerGreaterEqual:
		matched, supported = v.countIntegerLess(needle)
		return v.count - matched, supported
	default:
		return 0, false
	}
}

// countIntegerInterval scans one exact FOR stream for the normalized signed
// interval [interval.Lower, interval.Upper). The packed lane is decoded once
// and both bounds are intersected by countCompactPackedBetween. Full-width or
// wrapping FOR streams use exact wrapped reconstruction because their
// unsigned deltas do not preserve signed ordering.
func (v compactStreamView) countIntegerInterval(
	interval UnifiedIntegerInterval,
) (matched int, supported bool) {
	if v.kind == compactStreamPrefixInt {
		first, step, supported := v.barePrefixIntegerArithmetic()
		if !supported {
			return 0, false
		}
		if v.count == 0 || !interval.UpperUnbounded && interval.Upper <= interval.Lower {
			return 0, true
		}
		matched = countPrefixIntegerOrdered(
			first, step, v.count, interval.Lower, UnifiedIntegerGreaterEqual,
		)
		if interval.UpperUnbounded {
			return matched, true
		}
		upper := countPrefixIntegerOrdered(
			first, step, v.count, interval.Upper, UnifiedIntegerGreaterEqual,
		)
		return matched - upper, true
	}
	if !v.validIntegerFORData() {
		return 0, false
	}
	if !interval.UpperUnbounded && interval.Upper <= interval.Lower {
		return 0, true
	}
	base := int64(binary.LittleEndian.Uint64(v.data))
	limit := uint64(0)
	if v.width < 64 {
		limit = uint64(1) << v.width
	}
	wrapped := v.width > 0 && v.width < 64 &&
		base > int64(1<<63-1)-int64(limit-1)
	if v.width == 64 || wrapped {
		for row := 0; row < v.count; row++ {
			delta := compactReadBits(v.data[8:], row*int(v.width), int(v.width))
			value := int64(uint64(base) + delta)
			if value >= interval.Lower &&
				(interval.UpperUnbounded || value < interval.Upper) {
				matched++
			}
		}
		return matched, true
	}

	lower := uint64(0)
	if interval.Lower > base {
		lower = uint64(interval.Lower) - uint64(base)
	}
	if lower >= limit {
		return 0, true
	}
	upper := limit
	if !interval.UpperUnbounded && interval.Upper > base {
		upper = uint64(interval.Upper) - uint64(base)
		if upper > limit {
			upper = limit
		}
	} else if !interval.UpperUnbounded {
		return 0, true
	}
	if upper <= lower {
		return 0, true
	}
	return countCompactPackedBetween(v.data[8:], v.count, int(v.width), lower, upper), true
}

// countSpellingEqual scans one complete scalar stream for an exact canonical
// JSON spelling. scratch is retained by the caller for front-coded values so
// repeated scans remain allocation-free.
func (v compactStreamView) countSpellingEqual(
	needle, scratch []byte,
) (matched int, out []byte, supported bool) {
	switch v.kind {
	case compactStreamDictionary:
		matched, supported = v.countDictionaryEqual(needle)
		return matched, scratch, supported
	case compactStreamFront:
		matched, scratch = v.countFrontEqual(needle, scratch, false)
		return matched, scratch, true
	case compactStreamAlphabet:
		matched, scratch = v.countAlphabetEqual(needle, scratch)
		return matched, scratch, true
	case compactStreamFOR, compactStreamDelta, compactStreamDeltaPack:
		value, ok := CanonicalIntValue(needle)
		if !ok {
			return 0, scratch, false
		}
		matched, supported = v.countIntegerEqual(value)
		return matched, scratch, supported
	case compactStreamDate:
		ordinal, ok := compactDateOrdinal(needle)
		if !ok {
			return 0, scratch, false
		}
		base := int32(binary.LittleEndian.Uint32(v.data))
		delta := uint64(uint32(ordinal - base))
		limit := uint64(1) << v.width
		if ordinal < base || delta >= limit {
			delta = limit
		}
		return countCompactPackedEqual(
			v.data[4:], v.count, int(v.width), delta,
		), scratch, true
	case compactStreamPrefixInt:
		matched, supported = v.countPrefixIntegerEqual(needle)
		return matched, scratch, supported
	case compactStreamStructural:
		if len(needle) < 2 || needle[0] != '"' || needle[len(needle)-1] != '"' {
			return 0, scratch, false
		}
		var col StructuralColumn
		if err := col.open(v.data, false); err != nil || col.kind != StructuralTimestamp {
			return 0, scratch, false
		}
		nanos, sep, frac, suffix, ok := parseTimestampStrict(needle[1 : len(needle)-1])
		if !ok {
			return 0, scratch, false
		}
		if sep != col.tsSep || frac != col.tsFrac || !bytes.Equal(suffix, col.tsSuffix) {
			return 0, scratch, true
		}
		cnt, err := col.CountTimestampEqual(nanos)
		if err != nil {
			return 0, scratch, false
		}
		return cnt, scratch, true
	default:
		return 0, scratch, false
	}
}

// countNumberEqual scans one complete scalar stream with exact JSON decimal
// semantics. ids is reusable dictionary-match storage owned by the filter.
func (v compactStreamView) countNumberEqual(
	needle []byte,
	needleInt int64,
	needleIsInt bool,
	scratch []byte,
	ids []uint64,
) (matched int, out []byte, outIDs []uint64, supported bool) {
	switch v.kind {
	case compactStreamDictionary:
		words := (v.dictCount + 63) / 64
		ids = slices.Grow(ids[:0], words)[:words]
		clear(ids)
		for id := 0; id < v.dictCount; id++ {
			value, _ := v.dictionaryEntry(id)
			if compactJSONNumberEqual(value, needle) {
				ids[id>>6] |= uint64(1) << (id & 63)
			}
		}
		for row := 0; row < v.count; row++ {
			id := int(compactReadBits(v.data, row*int(v.width), int(v.width)))
			if ids[id>>6]&(uint64(1)<<(id&63)) != 0 {
				matched++
			}
		}
		return matched, scratch, ids, true
	case compactStreamFront:
		matched, scratch = v.countFrontEqual(needle, scratch, true)
		return matched, scratch, ids, true
	case compactStreamAlphabet:
		matched, scratch = v.countAlphabetNumberEqual(needle, scratch)
		return matched, scratch, ids, true
	case compactStreamFOR:
		if needleIsInt {
			matched, supported = v.countIntegerEqual(needleInt)
			return matched, scratch, ids, supported
		}
		base := int64(binary.LittleEndian.Uint64(v.data))
		_, supported = v.countIntegerEqual(base)
		return 0, scratch, ids, supported
	case compactStreamDelta, compactStreamDeltaPack:
		if needleIsInt {
			matched, supported = v.countIntegerEqual(needleInt)
			return matched, scratch, ids, supported
		}
		_, supported = v.countIntegerEqual(0)
		return 0, scratch, ids, supported
	case compactStreamPrefixInt:
		if !needleIsInt {
			_, _, supported = v.barePrefixIntegerArithmetic()
			return 0, scratch, ids, supported
		}
		matched, supported = v.countBarePrefixIntegerEqual(needleInt)
		return matched, scratch, ids, supported
	default:
		return 0, scratch, ids, false
	}
}

func compactJSONNumberEqual(value, needle []byte) bool {
	if len(value) == 0 ||
		(value[0] != '-' && (value[0] < '0' || value[0] > '9')) {
		return false
	}
	return jsoncmp.NumberEqual(value, needle)
}

func (v compactStreamView) countAlphabetEqual(
	needle, scratch []byte,
) (matched int, out []byte) {
	alphabet, prefix, suffix, _ := v.alphabetParts()
	var codes [256]uint8
	var admitted [256]bool
	for code, b := range alphabet {
		codes[b] = uint8(code)
		admitted[b] = true
	}
	possible := len(needle) >= len(prefix)+len(suffix) &&
		bytes.HasPrefix(needle, prefix) && bytes.HasSuffix(needle, suffix)
	var middle []byte
	if possible {
		middle = needle[len(prefix) : len(needle)-len(suffix)]
	}
	width := int(v.width)
	needleBytes := (len(middle)*width + 7) / 8
	scratch = slices.Grow(scratch[:0], needleBytes)[:needleBytes]
	clear(scratch)
	for at, b := range middle {
		if !admitted[b] {
			possible = false
			continue
		}
		compactPutBits(scratch, at*width, width, uint64(codes[b]))
	}
	blocks := (v.count + compactStreamRestart - 1) / compactStreamRestart
	for block := 0; block < blocks; block++ {
		base, lengths, bit, rows, lengthWidth := v.alphabetBlock(block)
		for row := range rows {
			length := base + compactReadBits(lengths, row*lengthWidth, lengthWidth)
			equal := possible && int(length) == len(middle) &&
				compactPackedBitsEqual(
					v.data, bit, scratch, int(length)*width,
				)
			if equal {
				matched++
			}
			bit += int(length) * width
		}
	}
	return matched, scratch
}

func compactPackedBitsEqual(data []byte, bit int, want []byte, nbits int) bool {
	wantAt := 0
	for nbits >= 64 {
		byteAt := bit >> 3
		shift := bit & 7
		got := binary.LittleEndian.Uint64(data[byteAt:]) >> shift
		if shift != 0 {
			got |= uint64(data[byteAt+8]) << (64 - shift)
		}
		if got != binary.LittleEndian.Uint64(want[wantAt:]) {
			return false
		}
		bit += 64
		wantAt += 8
		nbits -= 64
	}
	if nbits == 0 {
		return true
	}
	return compactReadBits(data, bit, nbits) ==
		compactReadBits(want[wantAt:], 0, nbits)
}

func (v compactStreamView) countAlphabetNumberEqual(
	needle, scratch []byte,
) (matched int, out []byte) {
	alphabet, prefix, suffix, _ := v.alphabetParts()
	blocks := (v.count + compactStreamRestart - 1) / compactStreamRestart
	width := int(v.width)
	for block := 0; block < blocks; block++ {
		base, lengths, bit, rows, lengthWidth := v.alphabetBlock(block)
		for row := range rows {
			length := base + compactReadBits(lengths, row*lengthWidth, lengthWidth)
			fullLength := len(prefix) + int(length) + len(suffix)
			scratch = slices.Grow(scratch[:0], fullLength)[:fullLength]
			copy(scratch, prefix)
			middle := len(prefix)
			for char := 0; char < int(length); char++ {
				scratch[middle+char] = alphabet[int(compactReadBits(
					v.data, bit+char*width, width,
				))]
			}
			copy(scratch[middle+int(length):], suffix)
			if compactJSONNumberEqual(scratch, needle) {
				matched++
			}
			bit += int(length) * width
		}
	}
	return matched, scratch
}

func (v compactStreamView) countFrontEqual(
	needle, scratch []byte,
	numbersByValue bool,
) (matched int, out []byte) {
	restarts := (v.count + compactStreamRestart - 1) / compactStreamRestart
	cursor := 4 * restarts
	for row := 0; row < v.count; row++ {
		if row%compactStreamRestart == 0 {
			length, n, _ := readCompactUvarint(v.data[cursor:])
			cursor += n
			scratch = append(scratch[:0], v.data[cursor:cursor+int(length)]...)
			cursor += int(length)
		} else {
			packed := v.data[cursor]
			cursor++
			prefix, suffix := int(packed>>4), int(packed&15)
			if packed == 0xff {
				p, n, _ := readCompactUvarint(v.data[cursor:])
				cursor += n
				s, n, _ := readCompactUvarint(v.data[cursor:])
				cursor += n
				prefix, suffix = int(p), int(s)
			}
			scratch = append(scratch[:prefix], v.data[cursor:cursor+suffix]...)
			cursor += suffix
		}
		equal := bytes.Equal(scratch, needle)
		if numbersByValue {
			equal = compactJSONNumberEqual(scratch, needle)
		}
		if equal {
			matched++
		}
	}
	return matched, scratch
}

func (v compactStreamView) countPrefixIntegerEqual(needle []byte) (matched int, supported bool) {
	parsed, ok := parseCompactPrefixInt(needle)
	if !ok {
		return 0, false
	}
	prefix, _ := v.dictionaryEntry(0)
	suffix, _ := v.dictionaryEntry(1)
	if !bytes.Equal(parsed.prefix, prefix) || !bytes.Equal(parsed.suffix, suffix) ||
		v.data[0]&1 != 0 && parsed.width != int(v.data[1]) ||
		v.data[0]&1 == 0 && !parsed.canonical {
		return 0, false
	}
	want := int64(parsed.value)
	if v.data[0]&2 != 0 {
		if v.count >= compactStreamRestart {
			if first, delta, ok := v.prefixIntegerArithmeticDomain(); ok {
				return countPrefixIntegerArithmetic(first, delta, v.count, want), true
			}
		}
		first := int64(binary.LittleEndian.Uint64(v.data[2:]))
		delta := int64(binary.LittleEndian.Uint64(v.data[10:]))
		for row := 0; row < v.count; row++ {
			if first+int64(row)*delta == want {
				matched++
			}
		}
		return matched, true
	}
	if v.data[0]&4 != 0 {
		blocks := (v.count + compactStreamRestart - 1) / compactStreamRestart
		for block := 0; block < blocks; block++ {
			cursor := int(binary.LittleEndian.Uint32(v.data[2+block*4:]))
			value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
			width := int(v.data[cursor+8])
			packed := v.data[cursor+9:]
			rows := min(compactStreamRestart, v.count-block*compactStreamRestart)
			if value == want {
				matched++
			}
			for row := 1; row < rows; row++ {
				u := compactReadBits(packed, (row-1)*width, width)
				value += int64(u>>1) ^ -int64(u&1)
				if value == want {
					matched++
				}
			}
		}
		return matched, true
	}
	restarts := (v.count + compactStreamRestart - 1) / compactStreamRestart
	cursor := 2 + 4*restarts
	var value int64
	for row := 0; row < v.count; row++ {
		if row%compactStreamRestart == 0 {
			value = int64(binary.LittleEndian.Uint64(v.data[cursor:]))
			cursor += 8
		} else {
			u, n, _ := readCompactUvarint(v.data[cursor:])
			cursor += n
			value += int64(u>>1) ^ -int64(u&1)
		}
		if value == want {
			matched++
		}
	}
	return matched, true
}

// countDictionaryEqual performs a complete encoded-id scan. supported is
// false for non-dictionary streams; callers may decode those streams or take a
// generic comparison path. No row index, pruning metadata, or candidate list
// participates.
func (v compactStreamView) countDictionaryEqual(needle []byte) (matched int, supported bool) {
	if v.kind != compactStreamDictionary {
		return 0, false
	}
	id := -1
	for at := 0; at < v.dictCount; at++ {
		value, _ := v.dictionaryEntry(at)
		if bytes.Equal(value, needle) {
			id = at
			break
		}
	}
	if id < 0 {
		return 0, true
	}
	return countCompactPackedEqual(
		v.data, v.count, int(v.width), uint64(id),
	), true
}
