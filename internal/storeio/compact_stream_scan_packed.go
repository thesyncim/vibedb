package storeio

import "github.com/thesyncim/vibecodec/swar"

type compactPackedCmpOp = swar.CmpOp

const (
	packedCmpEqual   = swar.CmpEqual
	packedCmpLess    = swar.CmpLess
	packedCmpBetween = swar.CmpBetween
)

// countCompactPackedEqual consumes every fixed-width dictionary id in lexical
// row order, dispatching 7/8/10/16-bit streams to the SIMD/SWAR fast paths and
// all other widths to vibecodec/swar.
func countCompactPackedEqual(data []byte, count, width int, want uint64) int {
	if count <= 0 || width < 0 || width > 64 {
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
	return swar.CountEqual(data, count, width, want)
}

// countCompactPackedLess counts packed unsigned lanes below an exclusive
// threshold, dispatching 7/8/10/16-bit streams to the SIMD/SWAR fast paths and
// all other widths to vibecodec/swar.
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
	return swar.CountLess(data, count, width, threshold)
}

// countCompactPackedBetween counts packed unsigned lanes in the half-open
// interval [lower, upper). One-sided intervals reuse countCompactPackedLess so
// SIMD dispatch stays unified.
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
	return swar.CountBetween(data, count, width, lower, upper)
}

func countCompactPacked8EqualScalar(data []byte, count int, want uint64) int {
	return swar.CountEqual8(data, count, want)
}

func countCompactPacked16EqualScalar(data []byte, count int, want uint64) int {
	return swar.CountEqual16(data, count, want)
}

func countCompactPacked7EqualScalar(data []byte, count int, want uint64) int {
	return swar.CountEqual7(data, count, want)
}

func countCompactPacked10EqualScalar(data []byte, count int, want uint64) int {
	return swar.CountEqual10(data, count, want)
}

func countCompactPacked8LessScalar(data []byte, count int, threshold uint64) int {
	return swar.CountLess8(data, count, threshold)
}

func countCompactPacked16LessScalar(data []byte, count int, threshold uint64) int {
	return swar.CountLess16(data, count, threshold)
}

func countCompactPacked7LessScalar(data []byte, count int, threshold uint64) int {
	return swar.CountLess7(data, count, threshold)
}

func countCompactPacked10LessScalar(data []byte, count int, threshold uint64) int {
	return swar.CountLess10(data, count, threshold)
}

func countCompactPacked8BetweenScalar(data []byte, count int, lower, upper uint64) int {
	return swar.CountBetween8(data, count, lower, upper)
}

func countCompactPacked16BetweenScalar(data []byte, count int, lower, upper uint64) int {
	return swar.CountBetween16(data, count, lower, upper)
}

func countCompactPacked7BetweenScalar(data []byte, count int, lower, upper uint64) int {
	return swar.CountBetween7(data, count, lower, upper)
}

func countCompactPacked10BetweenScalar(data []byte, count int, lower, upper uint64) int {
	return swar.CountBetween10(data, count, lower, upper)
}

func countPackedTail(data []byte, count, width int, lo, hi uint64, op compactPackedCmpOp) int {
	return swar.CountTail(data, count, width, lo, hi, op)
}

func guardPackedSIMD(data []byte, count, width int, lo, hi uint64, op compactPackedCmpOp) (int, uint64, bool) {
	return swar.GuardSIMD(data, count, width, lo, hi, op)
}
