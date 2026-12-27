package storeio

import (
	"encoding/binary"
	"strconv"
)

// unifiedIntegerFORValue reads one value from an admitted FOR stream. The
// grouped lane deliberately keeps the same admission contract as the integer
// extrema lane: full-width and wrapping streams are exact JSON data, but their
// packed unsigned deltas do not preserve the signed ordering that the native
// path relies on, so the complete query declines to the ordinary executor.
func unifiedIntegerFORValue(v compactStreamView, row int) (int64, bool) {
	if !v.validIntegerFORData() || v.width == 64 || v.dictCount != 0 ||
		len(v.dictDir) != 0 || len(v.dictData) != 0 || row < 0 || row >= v.count {
		return 0, false
	}
	base := int64(binary.LittleEndian.Uint64(v.data))
	if v.width > 0 {
		maxDelta := (uint64(1) << v.width) - 1
		const maxInt64Value = uint64(1<<63 - 1)
		if base >= 0 && maxDelta > maxInt64Value-uint64(base) {
			return 0, false
		}
	}
	delta := compactReadBits(v.data[8:], row*int(v.width), int(v.width))
	return base + int64(delta), true
}

// unifiedCanonicalInt64Value admits only the canonical JSON integer spelling,
// while covering the full signed int64 range (the token fast path's narrower
// 18-digit admission is intentionally not reused here). Dictionary, alphabet,
// and front-coded compact streams retain their original spellings, so this is
// the exact numeric proof for those representations.
func unifiedCanonicalInt64Value(src []byte) (int64, bool) {
	if len(src) == 0 || len(src) > 20 {
		return 0, false
	}
	at := 0
	negative := src[0] == '-'
	if negative {
		at++
	}
	if at == len(src) || src[at] < '0' || src[at] > '9' {
		return 0, false
	}
	if src[at] == '0' && at+1 != len(src) {
		return 0, false
	}
	if negative && src[at] == '0' {
		return 0, false
	}
	limit := uint64(1<<63 - 1)
	if negative {
		limit++
	}
	var value uint64
	for ; at < len(src); at++ {
		if src[at] < '0' || src[at] > '9' {
			return 0, false
		}
		digit := uint64(src[at] - '0')
		if value > (limit-digit)/10 {
			return 0, false
		}
		value = value*10 + digit
	}
	if negative {
		if value == uint64(1)<<63 {
			return -1 << 63, true
		}
		return -int64(value), true
	}
	return int64(value), true
}

func unifiedCheckedIntegerAdd(a, b int64) (int64, bool) {
	const minInt64 = -1 << 63
	const maxInt64 = 1<<63 - 1
	if b > 0 && a > maxInt64-b || b < 0 && a < minInt64-b {
		return 0, false
	}
	return a + b, true
}

func unifiedDeltaIntegerValue(v compactStreamView, row int) (int64, bool) {
	if v.kind != compactStreamDelta || row < 0 || row >= v.count {
		return 0, false
	}
	blocks := (v.count + compactStreamRestart - 1) / compactStreamRestart
	block := row / compactStreamRestart
	if block < 0 || block >= blocks || len(v.data) < 4*blocks {
		return 0, false
	}
	cursor := int(binary.LittleEndian.Uint32(v.data[block*4:]))
	if cursor < 0 || cursor > len(v.data)-8 {
		return 0, false
	}
	value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
	cursor += 8
	for at := block * compactStreamRestart; at < row; at++ {
		u, n, ok := readCompactUvarint(v.data[cursor:])
		if !ok || n <= 0 || n > len(v.data)-cursor {
			return 0, false
		}
		cursor += n
		delta := int64(u>>1) ^ -int64(u&1)
		value, ok = unifiedCheckedIntegerAdd(value, delta)
		if !ok {
			return 0, false
		}
	}
	return value, true
}

func unifiedPackedDeltaIntegerValue(v compactStreamView, row int) (int64, bool) {
	if v.kind != compactStreamDeltaPack || row < 0 || row >= v.count {
		return 0, false
	}
	blocks := (v.count + compactStreamRestart - 1) / compactStreamRestart
	block := row / compactStreamRestart
	if block < 0 || block >= blocks || len(v.data) < 4*blocks {
		return 0, false
	}
	cursor := int(binary.LittleEndian.Uint32(v.data[block*4:]))
	if cursor < 0 || cursor > len(v.data)-9 {
		return 0, false
	}
	value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
	width := int(v.data[cursor+8])
	packed := v.data[cursor+9:]
	for at := block * compactStreamRestart; at < row; at++ {
		u := compactReadBits(packed, (at-block*compactStreamRestart)*width, width)
		delta := int64(u>>1) ^ -int64(u&1)
		var ok bool
		value, ok = unifiedCheckedIntegerAdd(value, delta)
		if !ok {
			return 0, false
		}
	}
	return value, true
}

// bareIntegerSpelling reports whether a decoded nonnegative component
// already represents the complete field, with no affixes or zero padding.
func (v *compactStreamView) bareIntegerSpelling(value int64, prefix, suffix []byte) bool {
	return len(prefix) == 0 && len(suffix) == 0 && (v.data[0]&1 == 0 || compactDecimalDigits(uint64(value)) == int(v.data[1]))
}

func unifiedCompactIntegerValue(v compactStreamView, row int) (int64, bool) {
	if row < 0 || row >= v.count {
		return 0, false
	}
	switch v.kind {
	case compactStreamRankAffine:
		if v.rankAffineIsNumber() {
			return v.rankAffineInteger(row)
		}
		return 0, false
	case compactStreamFOR:
		return unifiedIntegerFORValue(v, row)
	case compactStreamDelta:
		return unifiedDeltaIntegerValue(v, row)
	case compactStreamDeltaPack:
		return unifiedPackedDeltaIntegerValue(v, row)
	case compactStreamDictionary:
		id := int(compactReadBits(v.data, row*int(v.width), int(v.width)))
		raw, ok := v.dictionaryEntry(id)
		if !ok {
			return 0, false
		}
		return unifiedCanonicalInt64Value(raw)
	case compactStreamFront:
		return unifiedFrontIntegerValue(v, row)
	case compactStreamPrefixInt, compactStreamAlphabet:
		// Reject long spellings BEFORE appendValue can grow its destination.
		// Every int64 needs at most twenty bytes including its sign.
		var scratch [20]byte
		if v.kind == compactStreamPrefixInt {
			value, ok := v.prefixInteger(row)
			if !ok || value < 0 {
				return 0, false
			}
			prefix, prefixOK := v.dictionaryEntry(0)
			suffix, suffixOK := v.dictionaryEntry(1)
			if !prefixOK || !suffixOK {
				return 0, false
			}
			if v.bareIntegerSpelling(value, prefix, suffix) {
				return value, true
			}
			digits := len(strconv.AppendInt(scratch[:0], value, 10))
			if v.data[0]&1 != 0 {
				digits = max(digits, int(v.data[1]))
			}
			if len(prefix)+len(suffix)+digits > len(scratch) {
				return 0, false
			}
		} else {
			_, prefix, suffix, ok := v.alphabetParts()
			if !ok || len(prefix)+len(suffix) > len(scratch) {
				return 0, false
			}
			base, lengths, _, _, width := v.alphabetBlock(row / compactStreamRestart)
			delta := compactReadBits(lengths, (row%compactStreamRestart)*width, width)
			remaining := uint64(len(scratch) - len(prefix) - len(suffix))
			if base > remaining || delta > remaining-base {
				return 0, false
			}
		}
		raw, ok := v.appendValue(scratch[:0], row)
		if !ok {
			return 0, false
		}
		return unifiedCanonicalInt64Value(raw)
	default:
		return 0, false
	}
}

// Front decoding reconstructs at most twenty bytes, including intermediate
// restart values. A long intermediate spelling declines even when a later
// value is short; the generic scan remains authoritative for that stream.
func unifiedFrontIntegerValue(v compactStreamView, row int) (int64, bool) {
	var scratch [20]byte
	block := row / compactStreamRestart
	cursor := int(binary.LittleEndian.Uint32(v.data[block*4:]))
	length, n, ok := readCompactUvarint(v.data[cursor:])
	if !ok || length > uint64(len(scratch)) {
		return 0, false
	}
	cursor += n
	raw := scratch[:int(length)]
	copy(raw, v.data[cursor:cursor+int(length)])
	cursor += int(length)
	for at := block * compactStreamRestart; at < row; at++ {
		packed := v.data[cursor]
		cursor++
		prefix, suffix := uint64(packed>>4), uint64(packed&15)
		if packed == 0xff {
			prefix, n, ok = readCompactUvarint(v.data[cursor:])
			if !ok {
				return 0, false
			}
			cursor += n
			suffix, n, ok = readCompactUvarint(v.data[cursor:])
			if !ok {
				return 0, false
			}
			cursor += n
		}
		if prefix > uint64(len(raw)) || suffix > uint64(len(scratch))-prefix {
			return 0, false
		}
		raw = scratch[:int(prefix+suffix)]
		copy(raw[int(prefix):], v.data[cursor:cursor+int(suffix)])
		cursor += int(suffix)
	}
	return unifiedCanonicalInt64Value(raw)
}

func compactPacked4MaxBelowScalar(data []byte, count, limit int) bool {
	if count <= 0 {
		return true
	}
	if limit <= 0 {
		return false
	}
	if limit >= 16 {
		return true
	}
	lim := uint8(limit)
	pairs := count >> 1
	i := 0
	if pairs >= 8 {
		add := uint64(16-lim) * 0x0101010101010101
		for ; i+8 <= pairs; i += 8 {
			w := binary.LittleEndian.Uint64(data[i:])
			lo := (w & 0x0f0f0f0f0f0f0f0f) + add
			hi := ((w >> 4) & 0x0f0f0f0f0f0f0f0f) + add
			if (lo|hi)&0x1010101010101010 != 0 {
				return false
			}
		}
	}
	for ; i < pairs; i++ {
		b := data[i]
		if b&0x0f >= lim || b>>4 >= lim {
			return false
		}
	}
	if count&1 != 0 && data[pairs]&0x0f >= lim {
		return false
	}
	return true
}

func compactUnpackPacked4x32Scalar(dst *[32]uint8, src *[16]uint8) {
	for i := range 16 {
		b := src[i]
		dst[2*i] = b & 0x0f
		dst[2*i+1] = b >> 4
	}
}

func compactUnpackPacked7x16Scalar(dst *[16]uint16, src *[16]uint8) {
	p0 := binary.LittleEndian.Uint64(src[0:8])
	for i := range 8 {
		dst[i] = uint16((p0 >> uint(i*7)) & 127)
	}
	p1 := binary.LittleEndian.Uint64(src[7:15])
	for i := range 8 {
		dst[8+i] = uint16((p1 >> uint(i*7)) & 127)
	}
}

func compactUnpackPacked10x32Scalar(dst *[32]uint16, src *[40]uint8) {
	for g := range 7 {
		p := binary.LittleEndian.Uint64(src[g*5:])
		o := g * 4
		dst[o] = uint16(p & 1023)
		dst[o+1] = uint16((p >> 10) & 1023)
		dst[o+2] = uint16((p >> 20) & 1023)
		dst[o+3] = uint16((p >> 30) & 1023)
	}
	p := uint64(src[35]) | uint64(src[36])<<8 | uint64(src[37])<<16 | uint64(src[38])<<24 | uint64(src[39])<<32
	dst[28] = uint16(p & 1023)
	dst[29] = uint16((p >> 10) & 1023)
	dst[30] = uint16((p >> 20) & 1023)
	dst[31] = uint16((p >> 30) & 1023)
}

func compactUnpackFOR4x32Scalar(dst *[32]int64, src *[16]uint8, base int64) {
	for i := range 16 {
		b := src[i]
		dst[2*i] = base + int64(b&0x0f)
		dst[2*i+1] = base + int64(b>>4)
	}
}

func compactUnpackFOR8x32Scalar(dst *[32]int64, src *[32]uint8, base int64) {
	for i := 0; i < 32; i += 4 {
		dst[i] = base + int64(src[i])
		dst[i+1] = base + int64(src[i+1])
		dst[i+2] = base + int64(src[i+2])
		dst[i+3] = base + int64(src[i+3])
	}
}

func compactUnpackFOR10x32Scalar(dst *[32]int64, src *[40]uint8, base int64) {
	var u [32]uint16
	compactUnpackPacked10x32Scalar(&u, src)
	for i := 0; i < 32; i += 4 {
		dst[i] = base + int64(u[i])
		dst[i+1] = base + int64(u[i+1])
		dst[i+2] = base + int64(u[i+2])
		dst[i+3] = base + int64(u[i+3])
	}
}

func compactUnpackFOR16x32Scalar(dst *[32]int64, src *[64]uint8, base int64) {
	for i := 0; i < 32; i += 4 {
		dst[i] = base + int64(binary.LittleEndian.Uint16(src[i*2:]))
		dst[i+1] = base + int64(binary.LittleEndian.Uint16(src[i*2+2:]))
		dst[i+2] = base + int64(binary.LittleEndian.Uint16(src[i*2+4:]))
		dst[i+3] = base + int64(binary.LittleEndian.Uint16(src[i*2+6:]))
	}
}

func compactPackedMaxBelow(data []byte, count, width, limit int) bool {
	if count <= 0 {
		return true
	}
	if width < 0 || width > 64 || limit <= 0 {
		return false
	}
	if uint64(len(data)) != (uint64(count)*uint64(width)+7)/8 {
		return false
	}
	if width == 0 {
		return true
	}
	if width <= 16 && limit >= 1<<width {
		return true
	}
	if width == 4 {
		return compactPacked4MaxBelowSIMD(data, count, limit)
	}
	if width == 7 || width == 8 || width == 10 || width == 16 {
		_, maxCode, found, supported := countCompactPackedExtrema(data, count, width)
		return supported && (!found || maxCode < uint64(limit))
	}
	lim := uint64(limit)
	if width > 56 {
		for row := range count {
			if compactReadBits(data, row*width, width) >= lim {
				return false
			}
		}
		return true
	}
	mask := uint64(1)<<uint(width) - 1
	var reservoir uint64
	available, cursor := 0, 0
	for range count {
		for available < width {
			reservoir |= uint64(data[cursor]) << uint(available)
			cursor++
			available += 8
		}
		if reservoir&mask >= lim {
			return false
		}
		reservoir >>= uint(width)
		available -= width
	}
	return true
}

func unifiedCompactIntegerStreamExactDelta(v compactStreamView) bool {
	if v.count == 0 {
		return true
	}
	blocks := (v.count + compactStreamRestart - 1) / compactStreamRestart
	if len(v.data) < 4*blocks {
		return false
	}
	for block := range blocks {
		cursor := int(binary.LittleEndian.Uint32(v.data[block*4:]))
		if cursor < 0 || cursor > len(v.data)-8 {
			return false
		}
		value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
		cursor += 8
		end := min((block+1)*compactStreamRestart, v.count)
		for at := block*compactStreamRestart + 1; at < end; at++ {
			u, n, ok := readCompactUvarint(v.data[cursor:])
			if !ok || n <= 0 || n > len(v.data)-cursor {
				return false
			}
			cursor += n
			delta := int64(u>>1) ^ -int64(u&1)
			value, ok = unifiedCheckedIntegerAdd(value, delta)
			if !ok {
				return false
			}
		}
	}
	return true
}

func unifiedCompactIntegerStreamExactDeltaPack(v compactStreamView) bool {
	if v.count == 0 {
		return true
	}
	blocks := (v.count + compactStreamRestart - 1) / compactStreamRestart
	if len(v.data) < 4*blocks {
		return false
	}
	for block := range blocks {
		cursor := int(binary.LittleEndian.Uint32(v.data[block*4:]))
		if cursor < 0 || cursor > len(v.data)-9 {
			return false
		}
		value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
		width := int(v.data[cursor+8])
		packed := v.data[cursor+9:]
		end := min((block+1)*compactStreamRestart, v.count)
		start := block * compactStreamRestart
		if width > 64 {
			return false
		}
		deltas := end - start - 1
		if uint64(len(packed)) < (uint64(deltas)*uint64(width)+7)/8 {
			return false
		}
		for i := range deltas {
			u := compactReadBits(packed, i*width, width)
			delta := int64(u>>1) ^ -int64(u&1)
			var ok bool
			value, ok = unifiedCheckedIntegerAdd(value, delta)
			if !ok {
				return false
			}
		}
	}
	return true
}

func unifiedCompactIntegerStreamExactFront(v compactStreamView) bool {
	if v.count == 0 {
		return true
	}
	blocks := (v.count + compactStreamRestart - 1) / compactStreamRestart
	if len(v.data) < 4*blocks {
		return false
	}
	var scratch [20]byte
	for block := range blocks {
		cursor := int(binary.LittleEndian.Uint32(v.data[block*4:]))
		if cursor < 0 || cursor >= len(v.data) {
			return false
		}
		length, n, ok := readCompactUvarint(v.data[cursor:])
		if !ok || length > uint64(len(scratch)) || length > uint64(len(v.data)-cursor-n) {
			return false
		}
		cursor += n
		raw := scratch[:int(length)]
		copy(raw, v.data[cursor:cursor+int(length)])
		cursor += int(length)
		if _, ok := unifiedCanonicalInt64Value(raw); !ok {
			return false
		}
		end := min((block+1)*compactStreamRestart, v.count)
		for at := block*compactStreamRestart + 1; at < end; at++ {
			if cursor >= len(v.data) {
				return false
			}
			packed := v.data[cursor]
			cursor++
			prefix, suffix := uint64(packed>>4), uint64(packed&15)
			if packed == 0xff {
				prefix, n, ok = readCompactUvarint(v.data[cursor:])
				if !ok {
					return false
				}
				cursor += n
				suffix, n, ok = readCompactUvarint(v.data[cursor:])
				if !ok {
					return false
				}
				cursor += n
			}
			if prefix > uint64(len(raw)) || suffix > uint64(len(scratch))-prefix || suffix > uint64(len(v.data)-cursor) {
				return false
			}
			raw = scratch[:int(prefix+suffix)]
			copy(raw[int(prefix):], v.data[cursor:cursor+int(suffix)])
			cursor += int(suffix)
			if _, ok := unifiedCanonicalInt64Value(raw); !ok {
				return false
			}
		}
	}
	return true
}

func unifiedCompactIntegerStreamExactSlow(v compactStreamView) bool {
	for row := 0; row < v.count; row++ {
		if _, ok := unifiedCompactIntegerValue(v, row); !ok {
			return false
		}
	}
	return true
}

func unifiedCompactIntegerStreamExact(v compactStreamView) bool {
	if v.kind == compactStreamRankAffine {
		return v.rankAffineIsNumber()
	}
	if v.count < 0 {
		return false
	}
	if v.count == 0 {
		return true
	}
	switch v.kind {
	case compactStreamFOR:
		if !v.validIntegerFORData() || v.width == 64 || v.dictCount != 0 ||
			len(v.dictDir) != 0 || len(v.dictData) != 0 {
			return false
		}
		base := int64(binary.LittleEndian.Uint64(v.data))
		if v.width > 0 {
			maxDelta := (uint64(1) << v.width) - 1
			const maxInt64Value = uint64(1<<63 - 1)
			if base >= 0 && maxDelta > maxInt64Value-uint64(base) {
				return false
			}
		}
		return true
	case compactStreamDictionary:
		if v.dictCount <= 0 || !compactPackedMaxBelow(v.data, v.count, int(v.width), v.dictCount) {
			return false
		}
		for id := range v.dictCount {
			raw, ok := v.dictionaryEntry(id)
			if !ok {
				return false
			}
			if _, ok := unifiedCanonicalInt64Value(raw); !ok {
				// Preserve exact semantics if an unreferenced dictionary entry
				// carries a non-integer spelling.
				return unifiedCompactIntegerStreamExactSlow(v)
			}
		}
		return true
	case compactStreamDelta:
		return unifiedCompactIntegerStreamExactDelta(v)
	case compactStreamDeltaPack:
		return unifiedCompactIntegerStreamExactDeltaPack(v)
	case compactStreamPrefixInt:
		_, _, linear := v.barePrefixIntegerArithmetic()
		return linear || unifiedCompactIntegerStreamExactSlow(v)
	case compactStreamFront:
		return unifiedCompactIntegerStreamExactFront(v)
	default:
		return unifiedCompactIntegerStreamExactSlow(v)
	}
}

// compactIntegerStreamRawAt locates the stream view at hole without running
// integer-exactness validation, allowing callers that pre-decode into a fast
// stack decoder to validate and build lookup tables in one pass.
func compactIntegerStreamRawAt(
	entry compactPrimaryShapeView, hole, leafRows int,
) (compactStreamView, bool) {
	if hole < 0 || hole >= entry.template.holes {
		return compactStreamView{}, false
	}
	raw := entry.streamRaw
	for at := 0; at <= hole; at++ {
		stream, admitted := admittedCompactStreamWithDict(raw, entry.dict)
		if !admitted || !stream.matchesShapeRows(entry.rows, leafRows) {
			return compactStreamView{}, false
		}
		if at == hole {
			return stream, true
		}
		raw = raw[stream.encoded:]
	}
	return compactStreamView{}, false
}

// compactIntegerStreamAt resolves one scalar hole in a compact shape and
// admits it only when the selected stream contains exact canonical integers.
// FOR is the common wide-column representation; dictionary, alphabet, and
// front-coded integer streams are also safe when every spelling proves to be
// an int64, which covers low-cardinality SQL grouping columns without JSON
// reconstruction. The compact stripe validator has already checked every
// stream's envelope; this helper repeats the bounded stream walk needed to
// reach the target hole.
func compactIntegerStreamAt(
	entry compactPrimaryShapeView, hole, leafRows int,
) (compactStreamView, bool) {
	stream, ok := compactIntegerStreamRawAt(entry, hole, leafRows)
	if !ok || !unifiedCompactIntegerStreamExact(stream) {
		return compactStreamView{}, false
	}
	return stream, true
}
