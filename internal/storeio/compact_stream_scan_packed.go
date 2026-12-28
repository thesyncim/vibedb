package storeio

import (
	"encoding/binary"
	"math/bits"
)

type compactPackedCmpOp uint8

const (
	packedCmpEqual compactPackedCmpOp = iota
	packedCmpLess
	packedCmpBetween
)

func countCompactPackedReservoir(
	data []byte, count, width int, lo, hi uint64, op compactPackedCmpOp,
) (matched int) {
	if width > 56 {
		for row := 0; row < count; row++ {
			v := compactReadBits(data, row*width, width)
			switch op {
			case packedCmpEqual:
				if v == lo {
					matched++
				}
			case packedCmpLess:
				if v < lo {
					matched++
				}
			default:
				if v >= lo && v < hi {
					matched++
				}
			}
		}
		return matched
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
		v := reservoir & mask
		switch op {
		case packedCmpEqual:
			if v == lo {
				matched++
			}
		case packedCmpLess:
			if v < lo {
				matched++
			}
		default:
			if v >= lo && v < hi {
				matched++
			}
		}
		reservoir >>= uint(width)
		available -= width
	}
	return matched
}

// countCompactPackedEqual consumes every fixed-width dictionary id in lexical
// row order through one little-endian bit reservoir. Padding after count is
// deliberately ignored.
func countCompactPackedEqual(data []byte, count, width int, want uint64) int {
	if count <= 0 || width < 0 || width > 64 {
		return 0
	}
	if width == 0 {
		if want == 0 {
			return count
		}
		return 0
	}
	switch width {
	case 7:
		return countCompactPacked7EqualImpl(data, count, want)
	case 8:
		return countCompactPacked8EqualImpl(data, count, want)
	case 10:
		return countCompactPacked10EqualImpl(data, count, want)
	case 16:
		return countCompactPacked16EqualImpl(data, count, want)
	}
	return countCompactPackedReservoir(data, count, width, want, 0, packedCmpEqual)
}

// countCompactPackedLess counts packed unsigned lanes below an exclusive
// threshold. The caller handles thresholds outside the lane's representable
// range, so the SIMD entry points only need to compare ordinary lane values.
func countCompactPackedLess(data []byte, count, width int, threshold uint64) int {
	if count <= 0 || width < 0 || width > 64 || threshold == 0 {
		return 0
	}
	if width == 0 || (width < 64 && threshold >= uint64(1)<<uint(width)) {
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
	return countCompactPackedReservoir(data, count, width, threshold, 0, packedCmpLess)
}

// countCompactPackedBetween counts packed unsigned lanes in the half-open
// interval [lower, upper). Empty and whole-domain intervals are answered
// without touching data; one-sided intervals reuse countCompactPackedLess.
func countCompactPackedBetween(data []byte, count, width int, lower, upper uint64) int {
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
	return countCompactPackedReservoir(data, count, width, lower, upper, packedCmpBetween)
}

// swarPackedSpec describes a fixed-width lane layout packed into little-endian
// 64-bit words for branchless SWAR scanning.
type swarPackedSpec struct {
	width  int
	rows   int
	stride int
	rep    uint64
	half   uint64
}

const (
	swarMul7  = uint64(1 | 1<<7 | 1<<14 | 1<<21 | 1<<28 | 1<<35 | 1<<42 | 1<<49)
	swarMul8  = uint64(0x0101010101010101)
	swarMul10 = uint64(1 | 1<<10 | 1<<20 | 1<<30)
	swarMul16 = uint64(0x0001000100010001)
)

var (
	swarSpec7  = swarPackedSpec{width: 7, rows: 8, stride: 7, rep: swarMul7, half: 0x40}
	swarSpec8  = swarPackedSpec{width: 8, rows: 8, stride: 8, rep: swarMul8, half: 0x80}
	swarSpec10 = swarPackedSpec{width: 10, rows: 4, stride: 5, rep: swarMul10, half: 0x200}
	swarSpec16 = swarPackedSpec{width: 16, rows: 4, stride: 8, rep: swarMul16, half: 0x8000}
)

func swarLoadTailWord(data []byte, cursor, n int) uint64 {
	var w uint64
	for i := range n {
		w |= uint64(data[cursor+i]) << uint(i*8)
	}
	return w
}

func swarCountEqual(data []byte, count int, spec swarPackedSpec, want uint64) (matched int) {
	maxVal := spec.half*2 - 1
	if count <= 0 || want > maxVal {
		return 0
	}
	low := (spec.half - 1) * spec.rep
	hi := spec.half * spec.rep
	wantRep := want * spec.rep
	row, cursor := 0, 0
	for ; row+spec.rows <= count && cursor+8 <= len(data); row, cursor = row+spec.rows, cursor+spec.stride {
		x := binary.LittleEndian.Uint64(data[cursor:]) ^ wantRep
		z := ((x & low) + low) | x
		matched += bits.OnesCount64(^z & hi)
	}
	if spec.stride < 8 {
		for ; row+spec.rows <= count; row, cursor = row+spec.rows, cursor+spec.stride {
			x := swarLoadTailWord(data, cursor, spec.stride) ^ wantRep
			z := ((x & low) + low) | x
			matched += bits.OnesCount64(^z & hi)
		}
	}
	for ; row < count; row++ {
		if compactReadBits(data, row*spec.width, spec.width) == want {
			matched++
		}
	}
	return matched
}

func swarCountLess(data []byte, count int, spec swarPackedSpec, threshold uint64) (matched int) {
	full := spec.half * 2
	if count <= 0 || threshold == 0 {
		return 0
	}
	if threshold >= full {
		return count
	}
	low := (spec.half - 1) * spec.rep
	hi := spec.half * spec.rep
	row, cursor := 0, 0
	if threshold <= spec.half {
		bias := (spec.half - threshold) * spec.rep
		for ; row+spec.rows <= count && cursor+8 <= len(data); row, cursor = row+spec.rows, cursor+spec.stride {
			w := binary.LittleEndian.Uint64(data[cursor:])
			matched += bits.OnesCount64(^(w | ((w & low) + bias)) & hi)
		}
		if spec.stride < 8 {
			for ; row+spec.rows <= count; row, cursor = row+spec.rows, cursor+spec.stride {
				w := swarLoadTailWord(data, cursor, spec.stride)
				matched += bits.OnesCount64(^(w | ((w & low) + bias)) & hi)
			}
		}
	} else {
		bias := (full - threshold) * spec.rep
		for ; row+spec.rows <= count && cursor+8 <= len(data); row, cursor = row+spec.rows, cursor+spec.stride {
			w := binary.LittleEndian.Uint64(data[cursor:])
			matched += bits.OnesCount64(^(w & ((w & low) + bias)) & hi)
		}
		if spec.stride < 8 {
			for ; row+spec.rows <= count; row, cursor = row+spec.rows, cursor+spec.stride {
				w := swarLoadTailWord(data, cursor, spec.stride)
				matched += bits.OnesCount64(^(w & ((w & low) + bias)) & hi)
			}
		}
	}
	for ; row < count; row++ {
		if compactReadBits(data, row*spec.width, spec.width) < threshold {
			matched++
		}
	}
	return matched
}

func swarCountBetween(data []byte, count int, spec swarPackedSpec, lower, upper uint64) (matched int) {
	full := spec.half * 2
	if count <= 0 || upper <= lower || lower >= full {
		return 0
	}
	if upper > full {
		upper = full
	}
	low := (spec.half - 1) * spec.rep
	hi := spec.half * spec.rep
	span := upper - lower
	loLo := (lower & (spec.half - 1)) * spec.rep
	loHi := (lower & spec.half) * spec.rep
	row, cursor := 0, 0
	if span <= spec.half {
		bias := (spec.half - span) * spec.rep
		for ; row+spec.rows <= count && cursor+8 <= len(data); row, cursor = row+spec.rows, cursor+spec.stride {
			w := binary.LittleEndian.Uint64(data[cursor:])
			d := ((w | hi) - loLo) ^ ((w ^ loHi ^ hi) & hi)
			matched += bits.OnesCount64(^(d | ((d & low) + bias)) & hi)
		}
		if spec.stride < 8 {
			for ; row+spec.rows <= count; row, cursor = row+spec.rows, cursor+spec.stride {
				w := swarLoadTailWord(data, cursor, spec.stride)
				d := ((w | hi) - loLo) ^ ((w ^ loHi ^ hi) & hi)
				matched += bits.OnesCount64(^(d | ((d & low) + bias)) & hi)
			}
		}
	} else {
		bias := (full - span) * spec.rep
		for ; row+spec.rows <= count && cursor+8 <= len(data); row, cursor = row+spec.rows, cursor+spec.stride {
			w := binary.LittleEndian.Uint64(data[cursor:])
			d := ((w | hi) - loLo) ^ ((w ^ loHi ^ hi) & hi)
			matched += bits.OnesCount64(^(d & ((d & low) + bias)) & hi)
		}
		if spec.stride < 8 {
			for ; row+spec.rows <= count; row, cursor = row+spec.rows, cursor+spec.stride {
				w := swarLoadTailWord(data, cursor, spec.stride)
				d := ((w | hi) - loLo) ^ ((w ^ loHi ^ hi) & hi)
				matched += bits.OnesCount64(^(d & ((d & low) + bias)) & hi)
			}
		}
	}
	for ; row < count; row++ {
		if compactReadBits(data, row*spec.width, spec.width)-lower < span {
			matched++
		}
	}
	return matched
}

func countCompactPacked8EqualScalar(data []byte, count int, want uint64) int {
	return swarCountEqual(data, count, swarSpec8, want)
}

func countCompactPacked16EqualScalar(data []byte, count int, want uint64) int {
	return swarCountEqual(data, count, swarSpec16, want)
}

func countCompactPacked7EqualScalar(data []byte, count int, want uint64) int {
	return swarCountEqual(data, count, swarSpec7, want)
}

func countCompactPacked10EqualScalar(data []byte, count int, want uint64) int {
	return swarCountEqual(data, count, swarSpec10, want)
}

func countCompactPacked8LessScalar(data []byte, count int, threshold uint64) int {
	return swarCountLess(data, count, swarSpec8, threshold)
}

func countCompactPacked16LessScalar(data []byte, count int, threshold uint64) int {
	return swarCountLess(data, count, swarSpec16, threshold)
}

func countCompactPacked7LessScalar(data []byte, count int, threshold uint64) int {
	return swarCountLess(data, count, swarSpec7, threshold)
}

func countCompactPacked10LessScalar(data []byte, count int, threshold uint64) int {
	return swarCountLess(data, count, swarSpec10, threshold)
}

func countCompactPacked8BetweenScalar(data []byte, count int, lower, upper uint64) int {
	return swarCountBetween(data, count, swarSpec8, lower, upper)
}

func countCompactPacked16BetweenScalar(data []byte, count int, lower, upper uint64) int {
	return swarCountBetween(data, count, swarSpec16, lower, upper)
}

func countCompactPacked7BetweenScalar(data []byte, count int, lower, upper uint64) int {
	return swarCountBetween(data, count, swarSpec7, lower, upper)
}

func countCompactPacked10BetweenScalar(data []byte, count int, lower, upper uint64) int {
	return swarCountBetween(data, count, swarSpec10, lower, upper)
}

func countPackedTail(data []byte, count, width int, lo, hi uint64, op compactPackedCmpOp) int {
	var spec swarPackedSpec
	switch width {
	case 7:
		spec = swarSpec7
	case 8:
		spec = swarSpec8
	case 10:
		spec = swarSpec10
	default:
		spec = swarSpec16
	}
	switch op {
	case packedCmpEqual:
		return swarCountEqual(data, count, spec, lo)
	case packedCmpLess:
		return swarCountLess(data, count, spec, lo)
	default:
		return swarCountBetween(data, count, spec, lo, hi)
	}
}

func guardPackedSIMD(data []byte, count, width int, lo, hi uint64, op compactPackedCmpOp) (int, uint64, bool) {
	maxVal := uint64(1)<<uint(width) - 1
	switch op {
	case packedCmpEqual:
		if count <= 0 {
			return 0, lo, true
		}
		if count < 32 {
			return countPackedTail(data, count, width, lo, hi, op), lo, true
		}
		if lo > maxVal {
			if width == 8 || width == 16 {
				return countPackedTail(data, count, width, lo, hi, op), lo, true
			}
			return 0, maxVal + 1, false
		}
	case packedCmpLess:
		if count <= 0 || lo == 0 {
			return 0, lo, true
		}
		if lo > maxVal {
			return count, lo, true
		}
		if count < 32 {
			return countPackedTail(data, count, width, lo, hi, op), lo, true
		}
	default:
		if count <= 0 || hi <= lo {
			return 0, lo, true
		}
		limit := maxVal
		if width == 7 || width == 10 {
			limit = maxVal + 1
		}
		if count < 32 || lo > maxVal || hi > limit {
			return countPackedTail(data, count, width, lo, hi, op), lo, true
		}
	}
	return 0, lo, false
}
