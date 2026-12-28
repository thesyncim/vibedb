package storeio

import (
	"encoding/binary"
	"math/bits"
)

// countCompactPackedEqual consumes every fixed-width dictionary id in lexical
// row order through one little-endian bit reservoir. Unlike compactReadBits,
// which is optimized for random access, this scan carries unused bits across
// rows and avoids recomputing a bit offset and crossing bytes from scratch for
// every value. Padding after count is deliberately ignored.
func countCompactPackedEqual(
	data []byte,
	count, width int,
	want uint64,
) (matched int) {
	if count <= 0 || width < 0 || width > 64 {
		return 0
	}
	if width == 0 {
		if want == 0 {
			return count
		}
		return 0
	}
	if width == 7 {
		return countCompactPacked7EqualImpl(data, count, want)
	}
	if width == 8 {
		return countCompactPacked8EqualImpl(data, count, want)
	}
	if width == 10 {
		return countCompactPacked10EqualImpl(data, count, want)
	}
	if width == 16 {
		return countCompactPacked16EqualImpl(data, count, want)
	}
	if width > 56 {
		for row := 0; row < count; row++ {
			if compactReadBits(data, row*width, width) == want {
				matched++
			}
		}
		return matched
	}
	mask := uint64(1)<<uint(width) - 1
	var reservoir uint64
	available := 0
	cursor := 0
	for range count {
		for available < width {
			reservoir |= uint64(data[cursor]) << uint(available)
			cursor++
			available += 8
		}
		if reservoir&mask == want {
			matched++
		}
		reservoir >>= uint(width)
		available -= width
	}
	return matched
}

// countCompactPackedLess counts packed unsigned lanes below an exclusive
// threshold. The caller handles thresholds outside the lane's representable
// range, so the SIMD entry points only need to compare ordinary lane values.
// Keeping this operation separate from equality lets ordered FOR predicates
// derive all four SQL operators from one exact threshold scan.
func countCompactPackedLess(
	data []byte,
	count, width int,
	threshold uint64,
) (matched int) {
	if count <= 0 || width < 0 || width > 64 || threshold == 0 {
		return 0
	}
	if width == 0 {
		return count
	}
	if width < 64 && threshold >= uint64(1)<<uint(width) {
		return count
	}
	switch width {
	case 7:
		return countCompactPacked7LessImpl(data, count, threshold)
	case 8:
		return countCompactPacked8LessImpl(data, count, threshold)
	case 10:
		return countCompactPacked10LessImpl(data, count, threshold)
	case 16:
		return countCompactPacked16LessImpl(data, count, threshold)
	}
	if width > 56 {
		for row := 0; row < count; row++ {
			if compactReadBits(data, row*width, width) < threshold {
				matched++
			}
		}
		return matched
	}
	mask := uint64(1)<<uint(width) - 1
	var reservoir uint64
	available := 0
	cursor := 0
	for range count {
		for available < width {
			reservoir |= uint64(data[cursor]) << uint(available)
			cursor++
			available += 8
		}
		if reservoir&mask < threshold {
			matched++
		}
		reservoir >>= uint(width)
		available -= width
	}
	return matched
}

// countCompactPackedBetween counts packed unsigned lanes in the half-open
// interval [lower, upper). The caller has already normalized the signed FOR
// bounds and established that both endpoints fit the lane domain. Empty and
// whole-domain intervals are answered without touching the data; one-sided
// intervals reuse the existing SIMD less-than counter, while finite intervals
// dispatch to a fused counter that decodes each packed lane once.
func countCompactPackedBetween(
	data []byte,
	count, width int,
	lower, upper uint64,
) (matched int) {
	if count <= 0 || width < 0 || width > 64 || upper <= lower {
		return 0
	}
	if width == 0 {
		if lower == 0 && upper > 0 {
			return count
		}
		return 0
	}
	if width < 64 {
		limit := uint64(1) << uint(width)
		if lower >= limit {
			return 0
		}
		if upper > limit {
			upper = limit
		}
		if upper <= lower {
			return 0
		}
		if lower == 0 {
			return countCompactPackedLess(data, count, width, upper)
		}
		if upper == limit {
			return count - countCompactPackedLess(data, count, width, lower)
		}
	}
	if width == 64 {
		// Full-width intervals are not used by the strict packed FOR lane, but
		// retain an exact bounded fallback for direct codec callers.
		for row := 0; row < count; row++ {
			value := compactReadBits(data, row*width, width)
			if value >= lower && value < upper {
				matched++
			}
		}
		return matched
	}
	switch width {
	case 7:
		return countCompactPacked7BetweenImpl(data, count, lower, upper)
	case 8:
		return countCompactPacked8BetweenImpl(data, count, lower, upper)
	case 10:
		return countCompactPacked10BetweenImpl(data, count, lower, upper)
	case 16:
		return countCompactPacked16BetweenImpl(data, count, lower, upper)
	}
	mask := uint64(1)<<uint(width) - 1
	var reservoir uint64
	available := 0
	cursor := 0
	for range count {
		for available < width {
			reservoir |= uint64(data[cursor]) << uint(available)
			cursor++
			available += 8
		}
		value := reservoir & mask
		if value >= lower && value < upper {
			matched++
		}
		reservoir >>= uint(width)
		available -= width
	}
	return matched
}

// Byte-aligned widths compare whole 64-bit words via branchless SWAR without
// a bit reservoir. Keep the full uint64 needle so out-of-range values return
// zero without matching.

// Byte-aligned widths compare whole 64-bit words via branchless SWAR without
// a bit reservoir. Keep the full uint64 needle so out-of-range values return
// zero without matching.
func countCompactPacked8EqualScalar(data []byte, count int, want uint64) (matched int) {
	if count <= 0 || want > 0xff {
		return 0
	}
	data = data[:count]
	wantRep := want * 0x0101010101010101
	const low7 = uint64(0x7f7f7f7f7f7f7f7f)
	const hi1 = uint64(0x8080808080808080)
	row := 0
	for ; row+8 <= count; row += 8 {
		x := binary.LittleEndian.Uint64(data[row:]) ^ wantRep
		z := ((x & low7) + low7) | x
		matched += bits.OnesCount64(^z & hi1)
	}
	wantB := byte(want)
	for ; row < count; row++ {
		if data[row] == wantB {
			matched++
		}
	}
	return matched
}

func countCompactPacked16EqualScalar(data []byte, count int, want uint64) (matched int) {
	if count <= 0 || want > 0xffff {
		return 0
	}
	data = data[:count*2]
	wantRep := want * 0x0001000100010001
	const low15 = uint64(0x7fff7fff7fff7fff)
	const hi1 = uint64(0x8000800080008000)
	row := 0
	for ; row+4 <= count; row += 4 {
		x := binary.LittleEndian.Uint64(data[row*2:]) ^ wantRep
		z := ((x & low15) + low15) | x
		matched += bits.OnesCount64(^z & hi1)
	}
	wantU := uint16(want)
	for ; row < count; row++ {
		if binary.LittleEndian.Uint16(data[row*2:]) == wantU {
			matched++
		}
	}
	return matched
}

func countCompactPacked8LessScalar(
	data []byte,
	count int,
	threshold uint64,
) (matched int) {
	if count <= 0 || threshold == 0 {
		return 0
	}
	if threshold > 0xff {
		return count
	}
	data = data[:count]
	const (
		rep8 = uint64(0x0101010101010101)
		low7 = uint64(0x7f7f7f7f7f7f7f7f)
		hi1  = uint64(0x8080808080808080)
	)
	row := 0
	if threshold <= 0x80 {
		bias := (0x80 - threshold) * rep8
		for ; row+8 <= count; row += 8 {
			w := binary.LittleEndian.Uint64(data[row:])
			matched += bits.OnesCount64(^(w | ((w & low7) + bias)) & hi1)
		}
	} else {
		bias := (0x100 - threshold) * rep8
		for ; row+8 <= count; row += 8 {
			w := binary.LittleEndian.Uint64(data[row:])
			matched += bits.OnesCount64(^(w & ((w & low7) + bias)) & hi1)
		}
	}
	t := byte(threshold)
	for ; row < count; row++ {
		if data[row] < t {
			matched++
		}
	}
	return matched
}

func countCompactPacked16LessScalar(
	data []byte,
	count int,
	threshold uint64,
) (matched int) {
	if count <= 0 || threshold == 0 {
		return 0
	}
	if threshold > 0xffff {
		return count
	}
	data = data[:count*2]
	const (
		rep16 = uint64(0x0001000100010001)
		low15 = uint64(0x7fff7fff7fff7fff)
		hi1   = uint64(0x8000800080008000)
	)
	row := 0
	if threshold <= 0x8000 {
		bias := (0x8000 - threshold) * rep16
		for ; row+4 <= count; row += 4 {
			w := binary.LittleEndian.Uint64(data[row*2:])
			matched += bits.OnesCount64(^(w | ((w & low15) + bias)) & hi1)
		}
	} else {
		bias := (0x10000 - threshold) * rep16
		for ; row+4 <= count; row += 4 {
			w := binary.LittleEndian.Uint64(data[row*2:])
			matched += bits.OnesCount64(^(w & ((w & low15) + bias)) & hi1)
		}
	}
	t := uint16(threshold)
	for ; row < count; row++ {
		if binary.LittleEndian.Uint16(data[row*2:]) < t {
			matched++
		}
	}
	return matched
}

func countCompactPacked8BetweenScalar(
	data []byte,
	count int,
	lower, upper uint64,
) (matched int) {
	if count <= 0 || upper <= lower || lower > 0xff {
		return 0
	}
	if upper > 0x100 {
		upper = 0x100
	}
	data = data[:count]
	const (
		rep8 = uint64(0x0101010101010101)
		low7 = uint64(0x7f7f7f7f7f7f7f7f)
		hi1  = uint64(0x8080808080808080)
	)
	span := upper - lower
	loLo := (lower & 0x7f) * rep8
	loHi := (lower & 0x80) * rep8
	row := 0
	if span <= 0x80 {
		bias := (0x80 - span) * rep8
		for ; row+8 <= count; row += 8 {
			w := binary.LittleEndian.Uint64(data[row:])
			d := ((w | hi1) - loLo) ^ ((w ^ loHi ^ hi1) & hi1)
			matched += bits.OnesCount64(^(d | ((d & low7) + bias)) & hi1)
		}
	} else {
		bias := (0x100 - span) * rep8
		for ; row+8 <= count; row += 8 {
			w := binary.LittleEndian.Uint64(data[row:])
			d := ((w | hi1) - loLo) ^ ((w ^ loHi ^ hi1) & hi1)
			matched += bits.OnesCount64(^(d & ((d & low7) + bias)) & hi1)
		}
	}
	lo := byte(lower)
	for ; row < count; row++ {
		if uint64(data[row]-lo) < span {
			matched++
		}
	}
	return matched
}

func countCompactPacked16BetweenScalar(
	data []byte,
	count int,
	lower, upper uint64,
) (matched int) {
	if count <= 0 || upper <= lower || lower > 0xffff {
		return 0
	}
	if upper > 0x10000 {
		upper = 0x10000
	}
	data = data[:count*2]
	const (
		rep16 = uint64(0x0001000100010001)
		low15 = uint64(0x7fff7fff7fff7fff)
		hi1   = uint64(0x8000800080008000)
	)
	span := upper - lower
	loLo := (lower & 0x7fff) * rep16
	loHi := (lower & 0x8000) * rep16
	row := 0
	if span <= 0x8000 {
		bias := (0x8000 - span) * rep16
		for ; row+4 <= count; row += 4 {
			w := binary.LittleEndian.Uint64(data[row*2:])
			d := ((w | hi1) - loLo) ^ ((w ^ loHi ^ hi1) & hi1)
			matched += bits.OnesCount64(^(d | ((d & low15) + bias)) & hi1)
		}
	} else {
		bias := (0x10000 - span) * rep16
		for ; row+4 <= count; row += 4 {
			w := binary.LittleEndian.Uint64(data[row*2:])
			d := ((w | hi1) - loLo) ^ ((w ^ loHi ^ hi1) & hi1)
			matched += bits.OnesCount64(^(d & ((d & low15) + bias)) & hi1)
		}
	}
	lo := uint16(lower)
	span32 := uint32(span)
	for ; row < count; row++ {
		if uint32(binary.LittleEndian.Uint16(data[row*2:])-lo) < span32 {
			matched++
		}
	}
	return matched
}

// Eight 7-bit ids occupy exactly seven bytes. This width is common for
// low-cardinality columns with 65-128 values, and SWAR tests all eight lanes
// in parallel with zero branches.
func countCompactPacked7EqualScalar(data []byte, count int, want uint64) (matched int) {
	if count <= 0 || want > 0x7f {
		return 0
	}
	const (
		mul7 = uint64(1 | 1<<7 | 1<<14 | 1<<21 | 1<<28 | 1<<35 | 1<<42 | 1<<49)
		low6 = uint64(0x3f) * mul7
		bit6 = uint64(0x40) * mul7
	)
	wantRep := want * mul7
	row := 0
	cursor := 0
	for ; row+8 <= count && cursor+8 <= len(data); row, cursor = row+8, cursor+7 {
		x := binary.LittleEndian.Uint64(data[cursor:]) ^ wantRep
		z := ((x & low6) + low6) | x
		matched += bits.OnesCount64(^z & bit6)
	}
	for ; row+8 <= count; row, cursor = row+8, cursor+7 {
		packed := uint64(data[cursor]) |
			uint64(data[cursor+1])<<8 |
			uint64(data[cursor+2])<<16 |
			uint64(data[cursor+3])<<24 |
			uint64(data[cursor+4])<<32 |
			uint64(data[cursor+5])<<40 |
			uint64(data[cursor+6])<<48
		x := packed ^ wantRep
		z := ((x & low6) + low6) | x
		matched += bits.OnesCount64(^z & bit6)
	}
	for ; row < count; row++ {
		if compactReadBits(data, row*7, 7) == want {
			matched++
		}
	}
	return matched
}

// countCompactPacked7LessScalar consumes eight 7-bit lanes per seven-byte
// group via branchless SWAR. It is also the short-input and portable oracle
// for the SIMD lane.
func countCompactPacked7LessScalar(
	data []byte,
	count int,
	threshold uint64,
) (matched int) {
	if count <= 0 || threshold == 0 {
		return 0
	}
	if threshold > 0x7f {
		return count
	}
	const (
		mul7 = uint64(1 | 1<<7 | 1<<14 | 1<<21 | 1<<28 | 1<<35 | 1<<42 | 1<<49)
		low6 = uint64(0x3f) * mul7
		bit6 = uint64(0x40) * mul7
	)
	row := 0
	cursor := 0
	if threshold <= 0x40 {
		bias := (0x40 - threshold) * mul7
		for ; row+8 <= count && cursor+8 <= len(data); row, cursor = row+8, cursor+7 {
			w := binary.LittleEndian.Uint64(data[cursor:])
			matched += bits.OnesCount64(^(w | ((w & low6) + bias)) & bit6)
		}
		for ; row+8 <= count; row, cursor = row+8, cursor+7 {
			w := uint64(data[cursor]) |
				uint64(data[cursor+1])<<8 |
				uint64(data[cursor+2])<<16 |
				uint64(data[cursor+3])<<24 |
				uint64(data[cursor+4])<<32 |
				uint64(data[cursor+5])<<40 |
				uint64(data[cursor+6])<<48
			matched += bits.OnesCount64(^(w | ((w & low6) + bias)) & bit6)
		}
	} else {
		bias := (0x80 - threshold) * mul7
		for ; row+8 <= count && cursor+8 <= len(data); row, cursor = row+8, cursor+7 {
			w := binary.LittleEndian.Uint64(data[cursor:])
			matched += bits.OnesCount64(^(w & ((w & low6) + bias)) & bit6)
		}
		for ; row+8 <= count; row, cursor = row+8, cursor+7 {
			w := uint64(data[cursor]) |
				uint64(data[cursor+1])<<8 |
				uint64(data[cursor+2])<<16 |
				uint64(data[cursor+3])<<24 |
				uint64(data[cursor+4])<<32 |
				uint64(data[cursor+5])<<40 |
				uint64(data[cursor+6])<<48
			matched += bits.OnesCount64(^(w & ((w & low6) + bias)) & bit6)
		}
	}
	for ; row < count; row++ {
		if compactReadBits(data, row*7, 7) < threshold {
			matched++
		}
	}
	return matched
}

// countCompactPacked7BetweenScalar consumes eight 7-bit lanes per seven-byte
// group via branchless SWAR and applies both bounds while each packed word is
// decoded once.
func countCompactPacked7BetweenScalar(
	data []byte,
	count int,
	lower, upper uint64,
) (matched int) {
	if count <= 0 || upper <= lower || lower > 0x7f {
		return 0
	}
	if upper > 0x80 {
		upper = 0x80
	}
	const (
		mul7 = uint64(1 | 1<<7 | 1<<14 | 1<<21 | 1<<28 | 1<<35 | 1<<42 | 1<<49)
		low6 = uint64(0x3f) * mul7
		bit6 = uint64(0x40) * mul7
	)
	span := upper - lower
	loLo := (lower & 0x3f) * mul7
	loHi := (lower & 0x40) * mul7
	row := 0
	cursor := 0
	if span <= 0x40 {
		bias := (0x40 - span) * mul7
		for ; row+8 <= count && cursor+8 <= len(data); row, cursor = row+8, cursor+7 {
			w := binary.LittleEndian.Uint64(data[cursor:])
			d := ((w | bit6) - loLo) ^ ((w ^ loHi ^ bit6) & bit6)
			matched += bits.OnesCount64(^(d | ((d & low6) + bias)) & bit6)
		}
		for ; row+8 <= count; row, cursor = row+8, cursor+7 {
			w := uint64(data[cursor]) |
				uint64(data[cursor+1])<<8 |
				uint64(data[cursor+2])<<16 |
				uint64(data[cursor+3])<<24 |
				uint64(data[cursor+4])<<32 |
				uint64(data[cursor+5])<<40 |
				uint64(data[cursor+6])<<48
			d := ((w | bit6) - loLo) ^ ((w ^ loHi ^ bit6) & bit6)
			matched += bits.OnesCount64(^(d | ((d & low6) + bias)) & bit6)
		}
	} else {
		bias := (0x80 - span) * mul7
		for ; row+8 <= count && cursor+8 <= len(data); row, cursor = row+8, cursor+7 {
			w := binary.LittleEndian.Uint64(data[cursor:])
			d := ((w | bit6) - loLo) ^ ((w ^ loHi ^ bit6) & bit6)
			matched += bits.OnesCount64(^(d & ((d & low6) + bias)) & bit6)
		}
		for ; row+8 <= count; row, cursor = row+8, cursor+7 {
			w := uint64(data[cursor]) |
				uint64(data[cursor+1])<<8 |
				uint64(data[cursor+2])<<16 |
				uint64(data[cursor+3])<<24 |
				uint64(data[cursor+4])<<32 |
				uint64(data[cursor+5])<<40 |
				uint64(data[cursor+6])<<48
			d := ((w | bit6) - loLo) ^ ((w ^ loHi ^ bit6) & bit6)
			matched += bits.OnesCount64(^(d & ((d & low6) + bias)) & bit6)
		}
	}
	for ; row < count; row++ {
		if compactReadBits(data, row*7, 7)-lower < span {
			matched++
		}
	}
	return matched
}

// Four 10-bit values occupy exactly five bytes. This is the ordinary packed
// width for integer ranges and dictionaries with 513-1024 distinct values.
func countCompactPacked10EqualScalar(data []byte, count int, want uint64) (matched int) {
	if count <= 0 || want > 0x3ff {
		return 0
	}
	const (
		mul10 = uint64(1 | 1<<10 | 1<<20 | 1<<30)
		low9  = uint64(0x1ff) * mul10
		bit9  = uint64(0x200) * mul10
	)
	wantRep := want * mul10
	row := 0
	cursor := 0
	for ; row+4 <= count && cursor+8 <= len(data); row, cursor = row+4, cursor+5 {
		x := binary.LittleEndian.Uint64(data[cursor:]) ^ wantRep
		z := ((x & low9) + low9) | x
		matched += bits.OnesCount64(^z & bit9)
	}
	for ; row+4 <= count; row, cursor = row+4, cursor+5 {
		packed := uint64(data[cursor]) |
			uint64(data[cursor+1])<<8 |
			uint64(data[cursor+2])<<16 |
			uint64(data[cursor+3])<<24 |
			uint64(data[cursor+4])<<32
		x := packed ^ wantRep
		z := ((x & low9) + low9) | x
		matched += bits.OnesCount64(^z & bit9)
	}
	for ; row < count; row++ {
		if compactReadBits(data, row*10, 10) == want {
			matched++
		}
	}
	return matched
}

// countCompactPacked10LessScalar consumes four 10-bit lanes per five-byte
// group via branchless SWAR. It deliberately keeps threshold as uint64 so
// direct tests can prove that an out-of-range threshold does not truncate into
// a false match.
func countCompactPacked10LessScalar(
	data []byte,
	count int,
	threshold uint64,
) (matched int) {
	if count <= 0 || threshold == 0 {
		return 0
	}
	if threshold > 0x3ff {
		return count
	}
	const (
		mul10 = uint64(1 | 1<<10 | 1<<20 | 1<<30)
		low9  = uint64(0x1ff) * mul10
		bit9  = uint64(0x200) * mul10
	)
	row := 0
	cursor := 0
	if threshold <= 0x200 {
		bias := (0x200 - threshold) * mul10
		for ; row+4 <= count && cursor+8 <= len(data); row, cursor = row+4, cursor+5 {
			w := binary.LittleEndian.Uint64(data[cursor:])
			matched += bits.OnesCount64(^(w | ((w & low9) + bias)) & bit9)
		}
		for ; row+4 <= count; row, cursor = row+4, cursor+5 {
			w := uint64(data[cursor]) |
				uint64(data[cursor+1])<<8 |
				uint64(data[cursor+2])<<16 |
				uint64(data[cursor+3])<<24 |
				uint64(data[cursor+4])<<32
			matched += bits.OnesCount64(^(w | ((w & low9) + bias)) & bit9)
		}
	} else {
		bias := (0x400 - threshold) * mul10
		for ; row+4 <= count && cursor+8 <= len(data); row, cursor = row+4, cursor+5 {
			w := binary.LittleEndian.Uint64(data[cursor:])
			matched += bits.OnesCount64(^(w & ((w & low9) + bias)) & bit9)
		}
		for ; row+4 <= count; row, cursor = row+4, cursor+5 {
			w := uint64(data[cursor]) |
				uint64(data[cursor+1])<<8 |
				uint64(data[cursor+2])<<16 |
				uint64(data[cursor+3])<<24 |
				uint64(data[cursor+4])<<32
			matched += bits.OnesCount64(^(w & ((w & low9) + bias)) & bit9)
		}
	}
	for ; row < count; row++ {
		if compactReadBits(data, row*10, 10) < threshold {
			matched++
		}
	}
	return matched
}

// countCompactPacked10BetweenScalar consumes four 10-bit lanes per five-byte
// group via branchless SWAR and applies both bounds to the decoded lanes.
func countCompactPacked10BetweenScalar(
	data []byte,
	count int,
	lower, upper uint64,
) (matched int) {
	if count <= 0 || upper <= lower || lower > 0x3ff {
		return 0
	}
	if upper > 0x400 {
		upper = 0x400
	}
	const (
		mul10 = uint64(1 | 1<<10 | 1<<20 | 1<<30)
		low9  = uint64(0x1ff) * mul10
		bit9  = uint64(0x200) * mul10
	)
	span := upper - lower
	loLo := (lower & 0x1ff) * mul10
	loHi := (lower & 0x200) * mul10
	row := 0
	cursor := 0
	if span <= 0x200 {
		bias := (0x200 - span) * mul10
		for ; row+4 <= count && cursor+8 <= len(data); row, cursor = row+4, cursor+5 {
			w := binary.LittleEndian.Uint64(data[cursor:])
			d := ((w | bit9) - loLo) ^ ((w ^ loHi ^ bit9) & bit9)
			matched += bits.OnesCount64(^(d | ((d & low9) + bias)) & bit9)
		}
		for ; row+4 <= count; row, cursor = row+4, cursor+5 {
			w := uint64(data[cursor]) |
				uint64(data[cursor+1])<<8 |
				uint64(data[cursor+2])<<16 |
				uint64(data[cursor+3])<<24 |
				uint64(data[cursor+4])<<32
			d := ((w | bit9) - loLo) ^ ((w ^ loHi ^ bit9) & bit9)
			matched += bits.OnesCount64(^(d | ((d & low9) + bias)) & bit9)
		}
	} else {
		bias := (0x400 - span) * mul10
		for ; row+4 <= count && cursor+8 <= len(data); row, cursor = row+4, cursor+5 {
			w := binary.LittleEndian.Uint64(data[cursor:])
			d := ((w | bit9) - loLo) ^ ((w ^ loHi ^ bit9) & bit9)
			matched += bits.OnesCount64(^(d & ((d & low9) + bias)) & bit9)
		}
		for ; row+4 <= count; row, cursor = row+4, cursor+5 {
			w := uint64(data[cursor]) |
				uint64(data[cursor+1])<<8 |
				uint64(data[cursor+2])<<16 |
				uint64(data[cursor+3])<<24 |
				uint64(data[cursor+4])<<32
			d := ((w | bit9) - loLo) ^ ((w ^ loHi ^ bit9) & bit9)
			matched += bits.OnesCount64(^(d & ((d & low9) + bias)) & bit9)
		}
	}
	for ; row < count; row++ {
		if compactReadBits(data, row*10, 10)-lower < span {
			matched++
		}
	}
	return matched
}
