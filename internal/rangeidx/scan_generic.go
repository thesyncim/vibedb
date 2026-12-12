package rangeidx

// simdBackend reports the active SIMD acceleration backend ("neon", "avx2", or "scalar").
var simdBackend = "scalar"

// SIMDBackend returns the active vector scan backend ("neon", "avx2", or "scalar").
func SIMDBackend() string {
	return simdBackend
}

// Dispatch hooks overridden in scan_arm64.go (NEON) and scan_amd64.go (AVX2)
// when GOEXPERIMENT=simd is enabled.
var (
	scanPointBlockImpl          = scanPointBlockScalar
	scanOverlapBlockImpl        = scanOverlapBlockScalar
	scanContainedByBlockImpl    = scanContainedByBlockScalar
	scanContainsRangeBlockImpl  = scanContainsRangeBlockScalar
	scanAdjacentBlockImpl       = scanAdjacentBlockScalar
	scanUpperEqBlockImpl        = scanUpperEqBlockScalar
	findFirstOverlapImpl        = findFirstOverlapScalar
	scanPointBlocksImpl         = scanPointBlocksScalar
	scanOverlapBlocksImpl       = scanOverlapBlocksScalar
	scanContainsRangeBlocksImpl = scanContainsRangeBlocksScalar
	scanUpperEqBlocksImpl       = scanUpperEqBlocksScalar
)

func isDeletedBit(deleted []uint64, idx int) bool {
	return deleted != nil && (deleted[idx>>6]&(uint64(1)<<(uint(idx)&63))) != 0
}

// --- Portable Scalar Oracle Kernels -----------------------------------------

func scanPointBlockScalar(
	lowers, uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	day int32,
	dst []uint64,
) []uint64 {
	n := len(lowers)
	if n == 0 {
		return dst
	}
	_ = uppers[n-1]
	_ = docIDs[n-1]
	if deleted == nil {
		for i := 0; i < n; i++ {
			if lowers[i] <= day && day < uppers[i] {
				dst = append(dst, docIDs[i])
			}
		}
		return dst
	}
	for i := 0; i < n; i++ {
		if lowers[i] <= day && day < uppers[i] && !isDeletedBit(deleted, baseOff+i) {
			dst = append(dst, docIDs[i])
		}
	}
	return dst
}

func scanOverlapBlockScalar(
	lowers, uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	qLower, qUpper int32,
	dst []uint64,
) []uint64 {
	n := len(lowers)
	if n == 0 {
		return dst
	}
	_ = uppers[n-1]
	_ = docIDs[n-1]
	if deleted == nil {
		for i := 0; i < n; i++ {
			if lowers[i] < qUpper && qLower < uppers[i] {
				dst = append(dst, docIDs[i])
			}
		}
		return dst
	}
	for i := 0; i < n; i++ {
		if lowers[i] < qUpper && qLower < uppers[i] && !isDeletedBit(deleted, baseOff+i) {
			dst = append(dst, docIDs[i])
		}
	}
	return dst
}

func scanContainedByBlockScalar(
	lowers, uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	qLower, qUpper int32,
	dst []uint64,
) []uint64 {
	n := len(lowers)
	if n == 0 {
		return dst
	}
	_ = uppers[n-1]
	_ = docIDs[n-1]
	if deleted == nil {
		for i := 0; i < n; i++ {
			if qLower <= lowers[i] && uppers[i] <= qUpper {
				dst = append(dst, docIDs[i])
			}
		}
		return dst
	}
	for i := 0; i < n; i++ {
		if qLower <= lowers[i] && uppers[i] <= qUpper && !isDeletedBit(deleted, baseOff+i) {
			dst = append(dst, docIDs[i])
		}
	}
	return dst
}

func scanContainsRangeBlockScalar(
	lowers, uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	qLower, qUpper int32,
	dst []uint64,
) []uint64 {
	n := len(lowers)
	if n == 0 {
		return dst
	}
	_ = uppers[n-1]
	_ = docIDs[n-1]
	if deleted == nil {
		for i := 0; i < n; i++ {
			if lowers[i] <= qLower && qUpper <= uppers[i] {
				dst = append(dst, docIDs[i])
			}
		}
		return dst
	}
	for i := 0; i < n; i++ {
		if lowers[i] <= qLower && qUpper <= uppers[i] && !isDeletedBit(deleted, baseOff+i) {
			dst = append(dst, docIDs[i])
		}
	}
	return dst
}

func scanAdjacentBlockScalar(
	lowers, uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	qLower, qUpper int32,
	dst []uint64,
) []uint64 {
	n := len(lowers)
	if n == 0 {
		return dst
	}
	_ = uppers[n-1]
	_ = docIDs[n-1]
	if deleted == nil {
		for i := 0; i < n; i++ {
			if uppers[i] == qLower || lowers[i] == qUpper {
				dst = append(dst, docIDs[i])
			}
		}
		return dst
	}
	for i := 0; i < n; i++ {
		if (uppers[i] == qLower || lowers[i] == qUpper) && !isDeletedBit(deleted, baseOff+i) {
			dst = append(dst, docIDs[i])
		}
	}
	return dst
}

func scanUpperEqBlockScalar(
	uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	target int32,
	dst []uint64,
) []uint64 {
	n := len(uppers)
	if n == 0 {
		return dst
	}
	_ = docIDs[n-1]
	if deleted == nil {
		for i := 0; i < n; i++ {
			if uppers[i] == target {
				dst = append(dst, docIDs[i])
			}
		}
		return dst
	}
	for i := 0; i < n; i++ {
		if uppers[i] == target && !isDeletedBit(deleted, baseOff+i) {
			dst = append(dst, docIDs[i])
		}
	}
	return dst
}

func scanUpperGreaterBlockScalar(
	uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	thresh int32,
	dst []uint64,
) []uint64 {
	n := len(uppers)
	if n == 0 {
		return dst
	}
	_ = docIDs[n-1]
	if deleted == nil {
		for i := 0; i < n; i++ {
			if uppers[i] > thresh {
				dst = append(dst, docIDs[i])
			}
		}
		return dst
	}
	for i := 0; i < n; i++ {
		if uppers[i] > thresh && !isDeletedBit(deleted, baseOff+i) {
			dst = append(dst, docIDs[i])
		}
	}
	return dst
}

func scanUpperGreaterEqualBlockScalar(
	uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	thresh int32,
	dst []uint64,
) []uint64 {
	n := len(uppers)
	if n == 0 {
		return dst
	}
	_ = docIDs[n-1]
	if deleted == nil {
		for i := 0; i < n; i++ {
			if uppers[i] >= thresh {
				dst = append(dst, docIDs[i])
			}
		}
		return dst
	}
	for i := 0; i < n; i++ {
		if uppers[i] >= thresh && !isDeletedBit(deleted, baseOff+i) {
			dst = append(dst, docIDs[i])
		}
	}
	return dst
}

func findFirstOverlapScalar(
	lowers, uppers []int32,
	docIDs []uint64,
	qLower, qUpper int32,
	excludeDocID uint64,
	hasExclude bool,
) (uint64, int, bool) {
	n := len(lowers)
	if n == 0 {
		return 0, -1, false
	}
	_ = uppers[n-1]
	_ = docIDs[n-1]
	if !hasExclude {
		for i := 0; i < n; i++ {
			if lowers[i] < qUpper && qLower < uppers[i] {
				return docIDs[i], i, true
			}
		}
		return 0, -1, false
	}
	for i := 0; i < n; i++ {
		if lowers[i] < qUpper && qLower < uppers[i] && docIDs[i] != excludeDocID {
			return docIDs[i], i, true
		}
	}
	return 0, -1, false
}

// --- Block-Skipping Multi-Block Scalar Reference Kernels ---------------------
//
// In sorted RangeIndex blocks, every interior block b < endBlock-1 already
// satisfies lowers[i] <= day (for @> day), lowers[i] < qUpper (for && q),
// and lowers[i] <= qLower (for @> q). Only the final boundary block endBlock-1
// requires testing lowers[i].

func scanPointBlocksScalar(
	lowers, uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	blockMaxUpper []int32,
	startBlock, endBlock, blockSize int,
	day int32,
	dst []uint64,
) []uint64 {
	if startBlock >= endBlock {
		return dst
	}
	total := len(lowers)
	interiorEnd := endBlock - 1
	for b := startBlock; b < interiorEnd; b++ {
		if blockMaxUpper[b] <= day {
			continue
		}
		lo := b * blockSize
		hi := lo + blockSize
		dst = scanUpperGreaterBlockScalar(uppers[lo:hi], docIDs[lo:hi], deleted, lo, day, dst)
	}
	if blockMaxUpper[interiorEnd] > day {
		lo := interiorEnd * blockSize
		hi := lo + blockSize
		if hi > total {
			hi = total
		}
		dst = scanPointBlockScalar(lowers[lo:hi], uppers[lo:hi], docIDs[lo:hi], deleted, lo, day, dst)
	}
	return dst
}

func scanOverlapBlocksScalar(
	lowers, uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	blockMaxUpper []int32,
	startBlock, endBlock, blockSize int,
	qLower, qUpper int32,
	dst []uint64,
) []uint64 {
	if startBlock >= endBlock {
		return dst
	}
	total := len(lowers)
	interiorEnd := endBlock - 1
	for b := startBlock; b < interiorEnd; b++ {
		if blockMaxUpper[b] <= qLower {
			continue
		}
		lo := b * blockSize
		hi := lo + blockSize
		dst = scanUpperGreaterBlockScalar(uppers[lo:hi], docIDs[lo:hi], deleted, lo, qLower, dst)
	}
	if blockMaxUpper[interiorEnd] > qLower {
		lo := interiorEnd * blockSize
		hi := lo + blockSize
		if hi > total {
			hi = total
		}
		dst = scanOverlapBlockScalar(lowers[lo:hi], uppers[lo:hi], docIDs[lo:hi], deleted, lo, qLower, qUpper, dst)
	}
	return dst
}

func scanContainsRangeBlocksScalar(
	lowers, uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	blockMaxUpper []int32,
	startBlock, endBlock, blockSize int,
	qLower, qUpper int32,
	dst []uint64,
) []uint64 {
	if startBlock >= endBlock {
		return dst
	}
	total := len(lowers)
	interiorEnd := endBlock - 1
	for b := startBlock; b < interiorEnd; b++ {
		if blockMaxUpper[b] < qUpper {
			continue
		}
		lo := b * blockSize
		hi := lo + blockSize
		dst = scanUpperGreaterEqualBlockScalar(uppers[lo:hi], docIDs[lo:hi], deleted, lo, qUpper, dst)
	}
	if blockMaxUpper[interiorEnd] >= qUpper {
		lo := interiorEnd * blockSize
		hi := lo + blockSize
		if hi > total {
			hi = total
		}
		dst = scanContainsRangeBlockScalar(lowers[lo:hi], uppers[lo:hi], docIDs[lo:hi], deleted, lo, qLower, qUpper, dst)
	}
	return dst
}

func scanUpperEqBlocksScalar(
	uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	blockMaxUpper []int32,
	startBlock, endBlock, blockSize int,
	target int32,
	dst []uint64,
) []uint64 {
	total := len(uppers)
	for b := startBlock; b < endBlock; b++ {
		if blockMaxUpper[b] < target {
			continue
		}
		lo := b * blockSize
		hi := lo + blockSize
		if hi > total {
			hi = total
		}
		dst = scanUpperEqBlockScalar(uppers[lo:hi], docIDs[lo:hi], deleted, lo, target, dst)
	}
	return dst
}
