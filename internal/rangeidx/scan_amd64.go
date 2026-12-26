//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package rangeidx

import (
	"math/bits"
	"simd/archsimd"
)

func init() {
	if !archsimd.X86.AVX2() {
		return
	}
	simdBackend = "avx2"
	scanPointBlockImpl = scanPointBlockAVX2
	scanOverlapBlockImpl = scanOverlapBlockAVX2
	scanContainedByBlockImpl = scanContainedByBlockAVX2
	scanContainsRangeBlockImpl = scanContainsRangeBlockAVX2
	scanAdjacentBlockImpl = scanAdjacentBlockAVX2
	scanUpperEqBlockImpl = scanUpperEqBlockAVX2
	findFirstOverlapImpl = findFirstOverlapAVX2
	scanPointBlocksImpl = scanPointBlocksAVX2
	scanOverlapBlocksImpl = scanOverlapBlocksAVX2
	scanContainsRangeBlocksImpl = scanContainsRangeBlocksAVX2
	scanUpperEqBlocksImpl = scanUpperEqBlocksAVX2
}

func emitMask16AVX2(bm uint32, i int, docIDs []uint64, deleted []uint64, baseOff int, dst []uint64) []uint64 {
	if deleted == nil {
		for bm != 0 {
			lane := bits.TrailingZeros32(bm)
			dst = append(dst, docIDs[i+lane])
			bm &= bm - 1
		}
		return dst
	}
	for bm != 0 {
		lane := bits.TrailingZeros32(bm)
		idx := i + lane
		if !isDeletedBit(deleted, baseOff+idx) {
			dst = append(dst, docIDs[idx])
		}
		bm &= bm - 1
	}
	return dst
}

func scanPointBlockAVX2(
	lowers, uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	day int32,
	dst []uint64,
) []uint64 {
	n := len(lowers)
	if n < 8 {
		return scanPointBlockScalar(lowers, uppers, docIDs, deleted, baseOff, day, dst)
	}
	_ = uppers[n-1]
	_ = docIDs[n-1]

	vDay := archsimd.BroadcastInt32x8(day)
	i := 0
	for ; i+16 <= n; i += 16 {
		pl := (*[16]int32)(lowers[i : i+16])
		pu := (*[16]int32)(uppers[i : i+16])
		m0 := archsimd.LoadInt32x8Array((*[8]int32)(pl[0:8])).LessEqual(vDay).And(archsimd.LoadInt32x8Array((*[8]int32)(pu[0:8])).Greater(vDay))
		m1 := archsimd.LoadInt32x8Array((*[8]int32)(pl[8:16])).LessEqual(vDay).And(archsimd.LoadInt32x8Array((*[8]int32)(pu[8:16])).Greater(vDay))
		bm := uint32(m0.ToBits()) | (uint32(m1.ToBits()) << 8)
		if bm != 0 {
			dst = emitMask16AVX2(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i+8 <= n; i += 8 {
		m := archsimd.LoadInt32x8Array((*[8]int32)(lowers[i : i+8])).LessEqual(vDay).And(archsimd.LoadInt32x8Array((*[8]int32)(uppers[i : i+8])).Greater(vDay))
		bm := uint32(m.ToBits())
		if bm != 0 {
			dst = emitMask16AVX2(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i < n; i++ {
		if lowers[i] <= day && day < uppers[i] && (deleted == nil || !isDeletedBit(deleted, baseOff+i)) {
			dst = append(dst, docIDs[i])
		}
	}
	archsimd.ClearAVXUpperBits()
	return dst
}

func scanOverlapBlockAVX2(
	lowers, uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	qLower, qUpper int32,
	dst []uint64,
) []uint64 {
	n := len(lowers)
	if n < 8 {
		return scanOverlapBlockScalar(lowers, uppers, docIDs, deleted, baseOff, qLower, qUpper, dst)
	}
	_ = uppers[n-1]
	_ = docIDs[n-1]

	vQL := archsimd.BroadcastInt32x8(qLower)
	vQU := archsimd.BroadcastInt32x8(qUpper)
	i := 0
	for ; i+16 <= n; i += 16 {
		pl := (*[16]int32)(lowers[i : i+16])
		pu := (*[16]int32)(uppers[i : i+16])
		m0 := vQU.Greater(archsimd.LoadInt32x8Array((*[8]int32)(pl[0:8]))).And(archsimd.LoadInt32x8Array((*[8]int32)(pu[0:8])).Greater(vQL))
		m1 := vQU.Greater(archsimd.LoadInt32x8Array((*[8]int32)(pl[8:16]))).And(archsimd.LoadInt32x8Array((*[8]int32)(pu[8:16])).Greater(vQL))
		bm := uint32(m0.ToBits()) | (uint32(m1.ToBits()) << 8)
		if bm != 0 {
			dst = emitMask16AVX2(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i+8 <= n; i += 8 {
		m := vQU.Greater(archsimd.LoadInt32x8Array((*[8]int32)(lowers[i : i+8]))).And(archsimd.LoadInt32x8Array((*[8]int32)(uppers[i : i+8])).Greater(vQL))
		bm := uint32(m.ToBits())
		if bm != 0 {
			dst = emitMask16AVX2(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i < n; i++ {
		if lowers[i] < qUpper && qLower < uppers[i] && (deleted == nil || !isDeletedBit(deleted, baseOff+i)) {
			dst = append(dst, docIDs[i])
		}
	}
	archsimd.ClearAVXUpperBits()
	return dst
}

func scanContainedByBlockAVX2(
	lowers, uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	qLower, qUpper int32,
	dst []uint64,
) []uint64 {
	n := len(lowers)
	if n < 8 {
		return scanContainedByBlockScalar(lowers, uppers, docIDs, deleted, baseOff, qLower, qUpper, dst)
	}
	_ = uppers[n-1]
	_ = docIDs[n-1]

	vQL := archsimd.BroadcastInt32x8(qLower)
	vQU := archsimd.BroadcastInt32x8(qUpper)
	i := 0
	for ; i+16 <= n; i += 16 {
		pl := (*[16]int32)(lowers[i : i+16])
		pu := (*[16]int32)(uppers[i : i+16])
		m0 := vQL.LessEqual(archsimd.LoadInt32x8Array((*[8]int32)(pl[0:8]))).And(archsimd.LoadInt32x8Array((*[8]int32)(pu[0:8])).LessEqual(vQU))
		m1 := vQL.LessEqual(archsimd.LoadInt32x8Array((*[8]int32)(pl[8:16]))).And(archsimd.LoadInt32x8Array((*[8]int32)(pu[8:16])).LessEqual(vQU))
		bm := uint32(m0.ToBits()) | (uint32(m1.ToBits()) << 8)
		if bm != 0 {
			dst = emitMask16AVX2(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i+8 <= n; i += 8 {
		m := vQL.LessEqual(archsimd.LoadInt32x8Array((*[8]int32)(lowers[i : i+8]))).And(archsimd.LoadInt32x8Array((*[8]int32)(uppers[i : i+8])).LessEqual(vQU))
		bm := uint32(m.ToBits())
		if bm != 0 {
			dst = emitMask16AVX2(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i < n; i++ {
		if qLower <= lowers[i] && uppers[i] <= qUpper && (deleted == nil || !isDeletedBit(deleted, baseOff+i)) {
			dst = append(dst, docIDs[i])
		}
	}
	archsimd.ClearAVXUpperBits()
	return dst
}

func scanContainsRangeBlockAVX2(
	lowers, uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	qLower, qUpper int32,
	dst []uint64,
) []uint64 {
	n := len(lowers)
	if n < 8 {
		return scanContainsRangeBlockScalar(lowers, uppers, docIDs, deleted, baseOff, qLower, qUpper, dst)
	}
	_ = uppers[n-1]
	_ = docIDs[n-1]

	vQL := archsimd.BroadcastInt32x8(qLower)
	vQU := archsimd.BroadcastInt32x8(qUpper)
	i := 0
	for ; i+16 <= n; i += 16 {
		pl := (*[16]int32)(lowers[i : i+16])
		pu := (*[16]int32)(uppers[i : i+16])
		m0 := archsimd.LoadInt32x8Array((*[8]int32)(pl[0:8])).LessEqual(vQL).And(vQU.LessEqual(archsimd.LoadInt32x8Array((*[8]int32)(pu[0:8]))))
		m1 := archsimd.LoadInt32x8Array((*[8]int32)(pl[8:16])).LessEqual(vQL).And(vQU.LessEqual(archsimd.LoadInt32x8Array((*[8]int32)(pu[8:16]))))
		bm := uint32(m0.ToBits()) | (uint32(m1.ToBits()) << 8)
		if bm != 0 {
			dst = emitMask16AVX2(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i+8 <= n; i += 8 {
		m := archsimd.LoadInt32x8Array((*[8]int32)(lowers[i : i+8])).LessEqual(vQL).And(vQU.LessEqual(archsimd.LoadInt32x8Array((*[8]int32)(uppers[i : i+8]))))
		bm := uint32(m.ToBits())
		if bm != 0 {
			dst = emitMask16AVX2(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i < n; i++ {
		if lowers[i] <= qLower && qUpper <= uppers[i] && (deleted == nil || !isDeletedBit(deleted, baseOff+i)) {
			dst = append(dst, docIDs[i])
		}
	}
	archsimd.ClearAVXUpperBits()
	return dst
}

func scanAdjacentBlockAVX2(
	lowers, uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	qLower, qUpper int32,
	dst []uint64,
) []uint64 {
	n := len(lowers)
	if n < 8 {
		return scanAdjacentBlockScalar(lowers, uppers, docIDs, deleted, baseOff, qLower, qUpper, dst)
	}
	_ = uppers[n-1]
	_ = docIDs[n-1]

	vQL := archsimd.BroadcastInt32x8(qLower)
	vQU := archsimd.BroadcastInt32x8(qUpper)
	i := 0
	for ; i+16 <= n; i += 16 {
		pl := (*[16]int32)(lowers[i : i+16])
		pu := (*[16]int32)(uppers[i : i+16])
		m0 := archsimd.LoadInt32x8Array((*[8]int32)(pu[0:8])).Equal(vQL).Or(archsimd.LoadInt32x8Array((*[8]int32)(pl[0:8])).Equal(vQU))
		m1 := archsimd.LoadInt32x8Array((*[8]int32)(pu[8:16])).Equal(vQL).Or(archsimd.LoadInt32x8Array((*[8]int32)(pl[8:16])).Equal(vQU))
		bm := uint32(m0.ToBits()) | (uint32(m1.ToBits()) << 8)
		if bm != 0 {
			dst = emitMask16AVX2(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i+8 <= n; i += 8 {
		m := archsimd.LoadInt32x8Array((*[8]int32)(uppers[i : i+8])).Equal(vQL).Or(archsimd.LoadInt32x8Array((*[8]int32)(lowers[i : i+8])).Equal(vQU))
		bm := uint32(m.ToBits())
		if bm != 0 {
			dst = emitMask16AVX2(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i < n; i++ {
		if (uppers[i] == qLower || lowers[i] == qUpper) && (deleted == nil || !isDeletedBit(deleted, baseOff+i)) {
			dst = append(dst, docIDs[i])
		}
	}
	archsimd.ClearAVXUpperBits()
	return dst
}

func scanUpperEqBlockAVX2(
	uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	target int32,
	dst []uint64,
) []uint64 {
	n := len(uppers)
	if n < 8 {
		return scanUpperEqBlockScalar(uppers, docIDs, deleted, baseOff, target, dst)
	}
	_ = docIDs[n-1]

	vT := archsimd.BroadcastInt32x8(target)
	i := 0
	for ; i+16 <= n; i += 16 {
		pu := (*[16]int32)(uppers[i : i+16])
		m0 := archsimd.LoadInt32x8Array((*[8]int32)(pu[0:8])).Equal(vT)
		m1 := archsimd.LoadInt32x8Array((*[8]int32)(pu[8:16])).Equal(vT)
		bm := uint32(m0.ToBits()) | (uint32(m1.ToBits()) << 8)
		if bm != 0 {
			dst = emitMask16AVX2(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i+8 <= n; i += 8 {
		m := archsimd.LoadInt32x8Array((*[8]int32)(uppers[i : i+8])).Equal(vT)
		bm := uint32(m.ToBits())
		if bm != 0 {
			dst = emitMask16AVX2(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i < n; i++ {
		if uppers[i] == target && (deleted == nil || !isDeletedBit(deleted, baseOff+i)) {
			dst = append(dst, docIDs[i])
		}
	}
	archsimd.ClearAVXUpperBits()
	return dst
}

func findFirstOverlapAVX2(
	lowers, uppers []int32,
	docIDs []uint64,
	qLower, qUpper int32,
	excludeDocID uint64,
	hasExclude bool,
) (uint64, int, bool) {
	n := len(lowers)
	if n < 8 {
		return findFirstOverlapScalar(lowers, uppers, docIDs, qLower, qUpper, excludeDocID, hasExclude)
	}
	_ = uppers[n-1]
	_ = docIDs[n-1]

	vQL := archsimd.BroadcastInt32x8(qLower)
	vQU := archsimd.BroadcastInt32x8(qUpper)
	i := 0
	for ; i+16 <= n; i += 16 {
		pl := (*[16]int32)(lowers[i : i+16])
		pu := (*[16]int32)(uppers[i : i+16])
		m0 := vQU.Greater(archsimd.LoadInt32x8Array((*[8]int32)(pl[0:8]))).And(archsimd.LoadInt32x8Array((*[8]int32)(pu[0:8])).Greater(vQL))
		m1 := vQU.Greater(archsimd.LoadInt32x8Array((*[8]int32)(pl[8:16]))).And(archsimd.LoadInt32x8Array((*[8]int32)(pu[8:16])).Greater(vQL))
		bm := uint32(m0.ToBits()) | (uint32(m1.ToBits()) << 8)
		for bm != 0 {
			lane := bits.TrailingZeros32(bm)
			idx := i + lane
			if !hasExclude || docIDs[idx] != excludeDocID {
				archsimd.ClearAVXUpperBits()
				return docIDs[idx], idx, true
			}
			bm &= bm - 1
		}
	}
	for ; i+8 <= n; i += 8 {
		m := vQU.Greater(archsimd.LoadInt32x8Array((*[8]int32)(lowers[i : i+8]))).And(archsimd.LoadInt32x8Array((*[8]int32)(uppers[i : i+8])).Greater(vQL))
		bm := uint32(m.ToBits())
		for bm != 0 {
			lane := bits.TrailingZeros32(bm)
			idx := i + lane
			if !hasExclude || docIDs[idx] != excludeDocID {
				archsimd.ClearAVXUpperBits()
				return docIDs[idx], idx, true
			}
			bm &= bm - 1
		}
	}
	for ; i < n; i++ {
		if lowers[i] < qUpper && qLower < uppers[i] && (!hasExclude || docIDs[i] != excludeDocID) {
			archsimd.ClearAVXUpperBits()
			return docIDs[i], i, true
		}
	}
	archsimd.ClearAVXUpperBits()
	return 0, -1, false
}

// --- Two-Level SIMD Block-Max Filtering + 1-Array Interior Scanning (AVX2) ---

func scanUpperGreaterBlockAVX2(
	u []int32,
	d []uint64,
	deleted []uint64,
	baseOff int,
	vT archsimd.Int32x8,
	dst []uint64,
) []uint64 {
	n := len(u)
	if n == 0 {
		return dst
	}
	_ = d[n-1]
	if deleted == nil {
		for i := 0; i+16 <= n; i += 16 {
			pu := (*[16]int32)(u[i : i+16])
			m0 := archsimd.LoadInt32x8Array((*[8]int32)(pu[0:8])).Greater(vT)
			m1 := archsimd.LoadInt32x8Array((*[8]int32)(pu[8:16])).Greater(vT)
			bm := uint32(m0.ToBits()) | (uint32(m1.ToBits()) << 8)
			if bm == 0xFFFF {
				dst = append(dst, d[i:i+16]...)
			} else {
				for bm != 0 {
					lane := bits.TrailingZeros32(bm)
					dst = append(dst, d[i+lane])
					bm &= bm - 1
				}
			}
		}
		return dst
	}
	for i := 0; i+16 <= n; i += 16 {
		pu := (*[16]int32)(u[i : i+16])
		m0 := archsimd.LoadInt32x8Array((*[8]int32)(pu[0:8])).Greater(vT)
		m1 := archsimd.LoadInt32x8Array((*[8]int32)(pu[8:16])).Greater(vT)
		bm := uint32(m0.ToBits()) | (uint32(m1.ToBits()) << 8)
		for bm != 0 {
			lane := bits.TrailingZeros32(bm)
			idx := i + lane
			if !isDeletedBit(deleted, baseOff+idx) {
				dst = append(dst, d[idx])
			}
			bm &= bm - 1
		}
	}
	return dst
}

func scanUpperGreaterBlocksAVX2(
	uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	blockMaxUpper []int32,
	startBlock, interiorEnd, blockSize int,
	thresh int32,
	dst []uint64,
) []uint64 {
	if startBlock >= interiorEnd {
		return dst
	}
	vT := archsimd.BroadcastInt32x8(thresh)

	b := startBlock
	for ; b+16 <= interiorEnd; b += 16 {
		pm := (*[16]int32)(blockMaxUpper[b : b+16])
		m0 := archsimd.LoadInt32x8Array((*[8]int32)(pm[0:8])).Greater(vT)
		m1 := archsimd.LoadInt32x8Array((*[8]int32)(pm[8:16])).Greater(vT)
		bm := uint32(m0.ToBits()) | (uint32(m1.ToBits()) << 8)
		for bm != 0 {
			lane := bits.TrailingZeros32(bm)
			lo := (b + lane) * blockSize
			hi := lo + blockSize
			dst = scanUpperGreaterBlockAVX2(uppers[lo:hi], docIDs[lo:hi], deleted, lo, vT, dst)
			bm &= bm - 1
		}
	}
	for ; b+8 <= interiorEnd; b += 8 {
		m := archsimd.LoadInt32x8Array((*[8]int32)(blockMaxUpper[b : b+8])).Greater(vT)
		bm := uint32(m.ToBits())
		for bm != 0 {
			lane := bits.TrailingZeros32(bm)
			lo := (b + lane) * blockSize
			hi := lo + blockSize
			dst = scanUpperGreaterBlockAVX2(uppers[lo:hi], docIDs[lo:hi], deleted, lo, vT, dst)
			bm &= bm - 1
		}
	}
	for ; b < interiorEnd; b++ {
		if blockMaxUpper[b] > thresh {
			lo := b * blockSize
			hi := lo + blockSize
			dst = scanUpperGreaterBlockAVX2(uppers[lo:hi], docIDs[lo:hi], deleted, lo, vT, dst)
		}
	}
	archsimd.ClearAVXUpperBits()
	return dst
}

func scanPointBlocksAVX2(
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
	interiorEnd := endBlock - 1
	dst = scanUpperGreaterBlocksAVX2(uppers, docIDs, deleted, blockMaxUpper, startBlock, interiorEnd, blockSize, day, dst)
	if blockMaxUpper[interiorEnd] > day {
		lo := interiorEnd * blockSize
		hi := lo + blockSize
		if hi > len(lowers) {
			hi = len(lowers)
		}
		dst = scanPointBlockAVX2(lowers[lo:hi], uppers[lo:hi], docIDs[lo:hi], deleted, lo, day, dst)
	}
	return dst
}

func scanOverlapBlocksAVX2(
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
	interiorEnd := endBlock - 1
	dst = scanUpperGreaterBlocksAVX2(uppers, docIDs, deleted, blockMaxUpper, startBlock, interiorEnd, blockSize, qLower, dst)
	if blockMaxUpper[interiorEnd] > qLower {
		lo := interiorEnd * blockSize
		hi := lo + blockSize
		if hi > len(lowers) {
			hi = len(lowers)
		}
		dst = scanOverlapBlockAVX2(lowers[lo:hi], uppers[lo:hi], docIDs[lo:hi], deleted, lo, qLower, qUpper, dst)
	}
	return dst
}

func scanUpperGreaterEqualBlockAVX2(
	u []int32,
	d []uint64,
	deleted []uint64,
	baseOff int,
	vQU archsimd.Int32x8,
	dst []uint64,
) []uint64 {
	for i := 0; i+16 <= len(u); i += 16 {
		pu := (*[16]int32)(u[i : i+16])
		m0 := archsimd.LoadInt32x8Array((*[8]int32)(pu[0:8])).GreaterEqual(vQU)
		m1 := archsimd.LoadInt32x8Array((*[8]int32)(pu[8:16])).GreaterEqual(vQU)
		bm := uint32(m0.ToBits()) | (uint32(m1.ToBits()) << 8)
		if bm != 0 {
			dst = emitMask16AVX2(bm, i, d, deleted, baseOff, dst)
		}
	}
	return dst
}

func scanContainsRangeBlocksAVX2(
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
	interiorEnd := endBlock - 1
	vQU := archsimd.BroadcastInt32x8(qUpper)

	b := startBlock
	for ; b+16 <= interiorEnd; b += 16 {
		pm := (*[16]int32)(blockMaxUpper[b : b+16])
		m0 := archsimd.LoadInt32x8Array((*[8]int32)(pm[0:8])).GreaterEqual(vQU)
		m1 := archsimd.LoadInt32x8Array((*[8]int32)(pm[8:16])).GreaterEqual(vQU)
		bm := uint32(m0.ToBits()) | (uint32(m1.ToBits()) << 8)
		for bm != 0 {
			lane := bits.TrailingZeros32(bm)
			lo := (b + lane) * blockSize
			hi := lo + blockSize
			dst = scanUpperGreaterEqualBlockAVX2(uppers[lo:hi], docIDs[lo:hi], deleted, lo, vQU, dst)
			bm &= bm - 1
		}
	}
	for ; b+8 <= interiorEnd; b += 8 {
		m := archsimd.LoadInt32x8Array((*[8]int32)(blockMaxUpper[b : b+8])).GreaterEqual(vQU)
		bm := uint32(m.ToBits())
		for bm != 0 {
			lane := bits.TrailingZeros32(bm)
			lo := (b + lane) * blockSize
			hi := lo + blockSize
			dst = scanUpperGreaterEqualBlockAVX2(uppers[lo:hi], docIDs[lo:hi], deleted, lo, vQU, dst)
			bm &= bm - 1
		}
	}
	for ; b < interiorEnd; b++ {
		if blockMaxUpper[b] >= qUpper {
			lo := b * blockSize
			hi := lo + blockSize
			dst = scanUpperGreaterEqualBlockAVX2(uppers[lo:hi], docIDs[lo:hi], deleted, lo, vQU, dst)
		}
	}
	if blockMaxUpper[interiorEnd] >= qUpper {
		lo := interiorEnd * blockSize
		hi := lo + blockSize
		if hi > len(lowers) {
			hi = len(lowers)
		}
		dst = scanContainsRangeBlockAVX2(lowers[lo:hi], uppers[lo:hi], docIDs[lo:hi], deleted, lo, qLower, qUpper, dst)
	}
	archsimd.ClearAVXUpperBits()
	return dst
}

func scanUpperEqBlocksAVX2(
	uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	blockMaxUpper []int32,
	startBlock, endBlock, blockSize int,
	target int32,
	dst []uint64,
) []uint64 {
	total := len(uppers)
	vT := archsimd.BroadcastInt32x8(target)
	b := startBlock
	for ; b+16 <= endBlock; b += 16 {
		pm := (*[16]int32)(blockMaxUpper[b : b+16])
		m0 := archsimd.LoadInt32x8Array((*[8]int32)(pm[0:8])).GreaterEqual(vT)
		m1 := archsimd.LoadInt32x8Array((*[8]int32)(pm[8:16])).GreaterEqual(vT)
		bm := uint32(m0.ToBits()) | (uint32(m1.ToBits()) << 8)
		for bm != 0 {
			lane := bits.TrailingZeros32(bm)
			blk := b + lane
			lo := blk * blockSize
			hi := lo + blockSize
			if hi > total {
				hi = total
			}
			dst = scanUpperEqBlockAVX2(uppers[lo:hi], docIDs[lo:hi], deleted, lo, target, dst)
			bm &= bm - 1
		}
	}
	for ; b+8 <= endBlock; b += 8 {
		m := archsimd.LoadInt32x8Array((*[8]int32)(blockMaxUpper[b : b+8])).GreaterEqual(vT)
		bm := uint32(m.ToBits())
		for bm != 0 {
			lane := bits.TrailingZeros32(bm)
			blk := b + lane
			lo := blk * blockSize
			hi := lo + blockSize
			if hi > total {
				hi = total
			}
			dst = scanUpperEqBlockAVX2(uppers[lo:hi], docIDs[lo:hi], deleted, lo, target, dst)
			bm &= bm - 1
		}
	}
	for ; b < endBlock; b++ {
		if blockMaxUpper[b] < target {
			continue
		}
		lo := b * blockSize
		hi := lo + blockSize
		if hi > total {
			hi = total
		}
		dst = scanUpperEqBlockAVX2(uppers[lo:hi], docIDs[lo:hi], deleted, lo, target, dst)
	}
	archsimd.ClearAVXUpperBits()
	return dst
}
