//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package rangeidx

import (
	"math/bits"
	"simd/archsimd"
)

var (
	neonBitWeights0 = [4]uint32{1 << 0, 1 << 1, 1 << 2, 1 << 3}
	neonBitWeights1 = [4]uint32{1 << 4, 1 << 5, 1 << 6, 1 << 7}
	neonBitWeights2 = [4]uint32{1 << 8, 1 << 9, 1 << 10, 1 << 11}
	neonBitWeights3 = [4]uint32{1 << 12, 1 << 13, 1 << 14, 1 << 15}
)

func init() {
	simdBackend = "neon"
	scanPointBlockImpl = scanPointBlockNEON
	scanOverlapBlockImpl = scanOverlapBlockNEON
	scanContainedByBlockImpl = scanContainedByBlockNEON
	scanContainsRangeBlockImpl = scanContainsRangeBlockNEON
	scanAdjacentBlockImpl = scanAdjacentBlockNEON
	scanUpperEqBlockImpl = scanUpperEqBlockNEON
	findFirstOverlapImpl = findFirstOverlapNEON
	scanPointBlocksImpl = scanPointBlocksNEON
	scanOverlapBlocksImpl = scanOverlapBlocksNEON
	scanContainsRangeBlocksImpl = scanContainsRangeBlocksNEON
	scanUpperEqBlocksImpl = scanUpperEqBlocksNEON
}

func emitMask16(bm uint32, i int, docIDs []uint64, deleted []uint64, baseOff int, dst []uint64) []uint64 {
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

func scanPointBlockNEON(
	lowers, uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	day int32,
	dst []uint64,
) []uint64 {
	n := len(lowers)
	if n < 4 {
		return scanPointBlockScalar(lowers, uppers, docIDs, deleted, baseOff, day, dst)
	}
	_ = uppers[n-1]
	_ = docIDs[n-1]

	vDay := archsimd.BroadcastInt32x4(day)
	w0 := archsimd.LoadUint32x4Array(&neonBitWeights0)
	w1 := archsimd.LoadUint32x4Array(&neonBitWeights1)
	w2 := archsimd.LoadUint32x4Array(&neonBitWeights2)
	w3 := archsimd.LoadUint32x4Array(&neonBitWeights3)

	i := 0
	for ; i+16 <= n; i += 16 {
		pl := (*[16]int32)(lowers[i : i+16])
		pu := (*[16]int32)(uppers[i : i+16])
		m0 := archsimd.LoadInt32x4Array((*[4]int32)(pl[0:4])).LessEqual(vDay).And(vDay.Less(archsimd.LoadInt32x4Array((*[4]int32)(pu[0:4])))).ToInt32x4().ToBits()
		m1 := archsimd.LoadInt32x4Array((*[4]int32)(pl[4:8])).LessEqual(vDay).And(vDay.Less(archsimd.LoadInt32x4Array((*[4]int32)(pu[4:8])))).ToInt32x4().ToBits()
		m2 := archsimd.LoadInt32x4Array((*[4]int32)(pl[8:12])).LessEqual(vDay).And(vDay.Less(archsimd.LoadInt32x4Array((*[4]int32)(pu[8:12])))).ToInt32x4().ToBits()
		m3 := archsimd.LoadInt32x4Array((*[4]int32)(pl[12:16])).LessEqual(vDay).And(vDay.Less(archsimd.LoadInt32x4Array((*[4]int32)(pu[12:16])))).ToInt32x4().ToBits()

		bm := m0.And(w0).Or(m1.And(w1)).Or(m2.And(w2).Or(m3.And(w3))).ReduceSum()
		if bm != 0 {
			dst = emitMask16(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i+4 <= n; i += 4 {
		m := archsimd.LoadInt32x4Array((*[4]int32)(lowers[i : i+4])).LessEqual(vDay).And(vDay.Less(archsimd.LoadInt32x4Array((*[4]int32)(uppers[i : i+4])))).ToInt32x4().ToBits()
		bm := m.And(w0).ReduceSum()
		if bm != 0 {
			dst = emitMask16(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i < n; i++ {
		if lowers[i] <= day && day < uppers[i] && (deleted == nil || !isDeletedBit(deleted, baseOff+i)) {
			dst = append(dst, docIDs[i])
		}
	}
	return dst
}

func scanOverlapBlockNEON(
	lowers, uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	qLower, qUpper int32,
	dst []uint64,
) []uint64 {
	n := len(lowers)
	if n < 4 {
		return scanOverlapBlockScalar(lowers, uppers, docIDs, deleted, baseOff, qLower, qUpper, dst)
	}
	_ = uppers[n-1]
	_ = docIDs[n-1]

	vQL := archsimd.BroadcastInt32x4(qLower)
	vQU := archsimd.BroadcastInt32x4(qUpper)
	w0 := archsimd.LoadUint32x4Array(&neonBitWeights0)
	w1 := archsimd.LoadUint32x4Array(&neonBitWeights1)
	w2 := archsimd.LoadUint32x4Array(&neonBitWeights2)
	w3 := archsimd.LoadUint32x4Array(&neonBitWeights3)

	i := 0
	for ; i+16 <= n; i += 16 {
		pl := (*[16]int32)(lowers[i : i+16])
		pu := (*[16]int32)(uppers[i : i+16])
		m0 := archsimd.LoadInt32x4Array((*[4]int32)(pl[0:4])).Less(vQU).And(vQL.Less(archsimd.LoadInt32x4Array((*[4]int32)(pu[0:4])))).ToInt32x4().ToBits()
		m1 := archsimd.LoadInt32x4Array((*[4]int32)(pl[4:8])).Less(vQU).And(vQL.Less(archsimd.LoadInt32x4Array((*[4]int32)(pu[4:8])))).ToInt32x4().ToBits()
		m2 := archsimd.LoadInt32x4Array((*[4]int32)(pl[8:12])).Less(vQU).And(vQL.Less(archsimd.LoadInt32x4Array((*[4]int32)(pu[8:12])))).ToInt32x4().ToBits()
		m3 := archsimd.LoadInt32x4Array((*[4]int32)(pl[12:16])).Less(vQU).And(vQL.Less(archsimd.LoadInt32x4Array((*[4]int32)(pu[12:16])))).ToInt32x4().ToBits()

		bm := m0.And(w0).Or(m1.And(w1)).Or(m2.And(w2).Or(m3.And(w3))).ReduceSum()
		if bm != 0 {
			dst = emitMask16(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i+4 <= n; i += 4 {
		m := archsimd.LoadInt32x4Array((*[4]int32)(lowers[i : i+4])).Less(vQU).And(vQL.Less(archsimd.LoadInt32x4Array((*[4]int32)(uppers[i : i+4])))).ToInt32x4().ToBits()
		bm := m.And(w0).ReduceSum()
		if bm != 0 {
			dst = emitMask16(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i < n; i++ {
		if lowers[i] < qUpper && qLower < uppers[i] && (deleted == nil || !isDeletedBit(deleted, baseOff+i)) {
			dst = append(dst, docIDs[i])
		}
	}
	return dst
}

func scanContainedByBlockNEON(
	lowers, uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	qLower, qUpper int32,
	dst []uint64,
) []uint64 {
	n := len(lowers)
	if n < 4 {
		return scanContainedByBlockScalar(lowers, uppers, docIDs, deleted, baseOff, qLower, qUpper, dst)
	}
	_ = uppers[n-1]
	_ = docIDs[n-1]

	vQL := archsimd.BroadcastInt32x4(qLower)
	vQU := archsimd.BroadcastInt32x4(qUpper)
	w0 := archsimd.LoadUint32x4Array(&neonBitWeights0)
	w1 := archsimd.LoadUint32x4Array(&neonBitWeights1)
	w2 := archsimd.LoadUint32x4Array(&neonBitWeights2)
	w3 := archsimd.LoadUint32x4Array(&neonBitWeights3)

	i := 0
	for ; i+16 <= n; i += 16 {
		pl := (*[16]int32)(lowers[i : i+16])
		pu := (*[16]int32)(uppers[i : i+16])
		m0 := vQL.LessEqual(archsimd.LoadInt32x4Array((*[4]int32)(pl[0:4]))).And(archsimd.LoadInt32x4Array((*[4]int32)(pu[0:4])).LessEqual(vQU)).ToInt32x4().ToBits()
		m1 := vQL.LessEqual(archsimd.LoadInt32x4Array((*[4]int32)(pl[4:8]))).And(archsimd.LoadInt32x4Array((*[4]int32)(pu[4:8])).LessEqual(vQU)).ToInt32x4().ToBits()
		m2 := vQL.LessEqual(archsimd.LoadInt32x4Array((*[4]int32)(pl[8:12]))).And(archsimd.LoadInt32x4Array((*[4]int32)(pu[8:12])).LessEqual(vQU)).ToInt32x4().ToBits()
		m3 := vQL.LessEqual(archsimd.LoadInt32x4Array((*[4]int32)(pl[12:16]))).And(archsimd.LoadInt32x4Array((*[4]int32)(pu[12:16])).LessEqual(vQU)).ToInt32x4().ToBits()

		bm := m0.And(w0).Or(m1.And(w1)).Or(m2.And(w2).Or(m3.And(w3))).ReduceSum()
		if bm != 0 {
			dst = emitMask16(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i+4 <= n; i += 4 {
		m := vQL.LessEqual(archsimd.LoadInt32x4Array((*[4]int32)(lowers[i : i+4]))).And(archsimd.LoadInt32x4Array((*[4]int32)(uppers[i : i+4])).LessEqual(vQU)).ToInt32x4().ToBits()
		bm := m.And(w0).ReduceSum()
		if bm != 0 {
			dst = emitMask16(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i < n; i++ {
		if qLower <= lowers[i] && uppers[i] <= qUpper && (deleted == nil || !isDeletedBit(deleted, baseOff+i)) {
			dst = append(dst, docIDs[i])
		}
	}
	return dst
}

func scanContainsRangeBlockNEON(
	lowers, uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	qLower, qUpper int32,
	dst []uint64,
) []uint64 {
	n := len(lowers)
	if n < 4 {
		return scanContainsRangeBlockScalar(lowers, uppers, docIDs, deleted, baseOff, qLower, qUpper, dst)
	}
	_ = uppers[n-1]
	_ = docIDs[n-1]

	vQL := archsimd.BroadcastInt32x4(qLower)
	vQU := archsimd.BroadcastInt32x4(qUpper)
	w0 := archsimd.LoadUint32x4Array(&neonBitWeights0)
	w1 := archsimd.LoadUint32x4Array(&neonBitWeights1)
	w2 := archsimd.LoadUint32x4Array(&neonBitWeights2)
	w3 := archsimd.LoadUint32x4Array(&neonBitWeights3)

	i := 0
	for ; i+16 <= n; i += 16 {
		pl := (*[16]int32)(lowers[i : i+16])
		pu := (*[16]int32)(uppers[i : i+16])
		m0 := archsimd.LoadInt32x4Array((*[4]int32)(pl[0:4])).LessEqual(vQL).And(vQU.LessEqual(archsimd.LoadInt32x4Array((*[4]int32)(pu[0:4])))).ToInt32x4().ToBits()
		m1 := archsimd.LoadInt32x4Array((*[4]int32)(pl[4:8])).LessEqual(vQL).And(vQU.LessEqual(archsimd.LoadInt32x4Array((*[4]int32)(pu[4:8])))).ToInt32x4().ToBits()
		m2 := archsimd.LoadInt32x4Array((*[4]int32)(pl[8:12])).LessEqual(vQL).And(vQU.LessEqual(archsimd.LoadInt32x4Array((*[4]int32)(pu[8:12])))).ToInt32x4().ToBits()
		m3 := archsimd.LoadInt32x4Array((*[4]int32)(pl[12:16])).LessEqual(vQL).And(vQU.LessEqual(archsimd.LoadInt32x4Array((*[4]int32)(pu[12:16])))).ToInt32x4().ToBits()

		bm := m0.And(w0).Or(m1.And(w1)).Or(m2.And(w2).Or(m3.And(w3))).ReduceSum()
		if bm != 0 {
			dst = emitMask16(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i+4 <= n; i += 4 {
		m := archsimd.LoadInt32x4Array((*[4]int32)(lowers[i : i+4])).LessEqual(vQL).And(vQU.LessEqual(archsimd.LoadInt32x4Array((*[4]int32)(uppers[i : i+4])))).ToInt32x4().ToBits()
		bm := m.And(w0).ReduceSum()
		if bm != 0 {
			dst = emitMask16(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i < n; i++ {
		if lowers[i] <= qLower && qUpper <= uppers[i] && (deleted == nil || !isDeletedBit(deleted, baseOff+i)) {
			dst = append(dst, docIDs[i])
		}
	}
	return dst
}

func scanAdjacentBlockNEON(
	lowers, uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	qLower, qUpper int32,
	dst []uint64,
) []uint64 {
	n := len(lowers)
	if n < 4 {
		return scanAdjacentBlockScalar(lowers, uppers, docIDs, deleted, baseOff, qLower, qUpper, dst)
	}
	_ = uppers[n-1]
	_ = docIDs[n-1]

	vQL := archsimd.BroadcastInt32x4(qLower)
	vQU := archsimd.BroadcastInt32x4(qUpper)
	w0 := archsimd.LoadUint32x4Array(&neonBitWeights0)
	w1 := archsimd.LoadUint32x4Array(&neonBitWeights1)
	w2 := archsimd.LoadUint32x4Array(&neonBitWeights2)
	w3 := archsimd.LoadUint32x4Array(&neonBitWeights3)

	i := 0
	for ; i+16 <= n; i += 16 {
		pl := (*[16]int32)(lowers[i : i+16])
		pu := (*[16]int32)(uppers[i : i+16])
		m0 := archsimd.LoadInt32x4Array((*[4]int32)(pu[0:4])).Equal(vQL).Or(archsimd.LoadInt32x4Array((*[4]int32)(pl[0:4])).Equal(vQU)).ToInt32x4().ToBits()
		m1 := archsimd.LoadInt32x4Array((*[4]int32)(pu[4:8])).Equal(vQL).Or(archsimd.LoadInt32x4Array((*[4]int32)(pl[4:8])).Equal(vQU)).ToInt32x4().ToBits()
		m2 := archsimd.LoadInt32x4Array((*[4]int32)(pu[8:12])).Equal(vQL).Or(archsimd.LoadInt32x4Array((*[4]int32)(pl[8:12])).Equal(vQU)).ToInt32x4().ToBits()
		m3 := archsimd.LoadInt32x4Array((*[4]int32)(pu[12:16])).Equal(vQL).Or(archsimd.LoadInt32x4Array((*[4]int32)(pl[12:16])).Equal(vQU)).ToInt32x4().ToBits()

		bm := m0.And(w0).Or(m1.And(w1)).Or(m2.And(w2).Or(m3.And(w3))).ReduceSum()
		if bm != 0 {
			dst = emitMask16(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i+4 <= n; i += 4 {
		m := archsimd.LoadInt32x4Array((*[4]int32)(uppers[i : i+4])).Equal(vQL).Or(archsimd.LoadInt32x4Array((*[4]int32)(lowers[i : i+4])).Equal(vQU)).ToInt32x4().ToBits()
		bm := m.And(w0).ReduceSum()
		if bm != 0 {
			dst = emitMask16(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i < n; i++ {
		if (uppers[i] == qLower || lowers[i] == qUpper) && (deleted == nil || !isDeletedBit(deleted, baseOff+i)) {
			dst = append(dst, docIDs[i])
		}
	}
	return dst
}

func scanUpperEqBlockNEON(
	uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	baseOff int,
	target int32,
	dst []uint64,
) []uint64 {
	n := len(uppers)
	if n < 4 {
		return scanUpperEqBlockScalar(uppers, docIDs, deleted, baseOff, target, dst)
	}
	_ = docIDs[n-1]

	vT := archsimd.BroadcastInt32x4(target)
	w0 := archsimd.LoadUint32x4Array(&neonBitWeights0)
	w1 := archsimd.LoadUint32x4Array(&neonBitWeights1)
	w2 := archsimd.LoadUint32x4Array(&neonBitWeights2)
	w3 := archsimd.LoadUint32x4Array(&neonBitWeights3)

	i := 0
	for ; i+16 <= n; i += 16 {
		pu := (*[16]int32)(uppers[i : i+16])
		m0 := archsimd.LoadInt32x4Array((*[4]int32)(pu[0:4])).Equal(vT).ToInt32x4().ToBits()
		m1 := archsimd.LoadInt32x4Array((*[4]int32)(pu[4:8])).Equal(vT).ToInt32x4().ToBits()
		m2 := archsimd.LoadInt32x4Array((*[4]int32)(pu[8:12])).Equal(vT).ToInt32x4().ToBits()
		m3 := archsimd.LoadInt32x4Array((*[4]int32)(pu[12:16])).Equal(vT).ToInt32x4().ToBits()

		bm := m0.And(w0).Or(m1.And(w1)).Or(m2.And(w2).Or(m3.And(w3))).ReduceSum()
		if bm != 0 {
			dst = emitMask16(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i+4 <= n; i += 4 {
		m := archsimd.LoadInt32x4Array((*[4]int32)(uppers[i : i+4])).Equal(vT).ToInt32x4().ToBits()
		bm := m.And(w0).ReduceSum()
		if bm != 0 {
			dst = emitMask16(bm, i, docIDs, deleted, baseOff, dst)
		}
	}
	for ; i < n; i++ {
		if uppers[i] == target && (deleted == nil || !isDeletedBit(deleted, baseOff+i)) {
			dst = append(dst, docIDs[i])
		}
	}
	return dst
}

func findFirstOverlapNEON(
	lowers, uppers []int32,
	docIDs []uint64,
	qLower, qUpper int32,
	excludeDocID uint64,
	hasExclude bool,
) (uint64, int, bool) {
	n := len(lowers)
	if n < 4 {
		return findFirstOverlapScalar(lowers, uppers, docIDs, qLower, qUpper, excludeDocID, hasExclude)
	}
	_ = uppers[n-1]
	_ = docIDs[n-1]

	vQL := archsimd.BroadcastInt32x4(qLower)
	vQU := archsimd.BroadcastInt32x4(qUpper)
	w0 := archsimd.LoadUint32x4Array(&neonBitWeights0)
	w1 := archsimd.LoadUint32x4Array(&neonBitWeights1)
	w2 := archsimd.LoadUint32x4Array(&neonBitWeights2)
	w3 := archsimd.LoadUint32x4Array(&neonBitWeights3)

	i := 0
	for ; i+16 <= n; i += 16 {
		pl := (*[16]int32)(lowers[i : i+16])
		pu := (*[16]int32)(uppers[i : i+16])
		m0 := archsimd.LoadInt32x4Array((*[4]int32)(pl[0:4])).Less(vQU).And(vQL.Less(archsimd.LoadInt32x4Array((*[4]int32)(pu[0:4])))).ToInt32x4().ToBits()
		m1 := archsimd.LoadInt32x4Array((*[4]int32)(pl[4:8])).Less(vQU).And(vQL.Less(archsimd.LoadInt32x4Array((*[4]int32)(pu[4:8])))).ToInt32x4().ToBits()
		m2 := archsimd.LoadInt32x4Array((*[4]int32)(pl[8:12])).Less(vQU).And(vQL.Less(archsimd.LoadInt32x4Array((*[4]int32)(pu[8:12])))).ToInt32x4().ToBits()
		m3 := archsimd.LoadInt32x4Array((*[4]int32)(pl[12:16])).Less(vQU).And(vQL.Less(archsimd.LoadInt32x4Array((*[4]int32)(pu[12:16])))).ToInt32x4().ToBits()

		bm := m0.And(w0).Or(m1.And(w1)).Or(m2.And(w2).Or(m3.And(w3))).ReduceSum()
		for bm != 0 {
			lane := bits.TrailingZeros32(bm)
			idx := i + lane
			if !hasExclude || docIDs[idx] != excludeDocID {
				return docIDs[idx], idx, true
			}
			bm &= bm - 1
		}
	}
	for ; i+4 <= n; i += 4 {
		m := archsimd.LoadInt32x4Array((*[4]int32)(lowers[i : i+4])).Less(vQU).And(vQL.Less(archsimd.LoadInt32x4Array((*[4]int32)(uppers[i : i+4])))).ToInt32x4().ToBits()
		bm := m.And(w0).ReduceSum()
		for bm != 0 {
			lane := bits.TrailingZeros32(bm)
			idx := i + lane
			if !hasExclude || docIDs[idx] != excludeDocID {
				return docIDs[idx], idx, true
			}
			bm &= bm - 1
		}
	}
	for ; i < n; i++ {
		if lowers[i] < qUpper && qLower < uppers[i] && (!hasExclude || docIDs[i] != excludeDocID) {
			return docIDs[i], i, true
		}
	}
	return 0, -1, false
}

// --- Two-Level SIMD Block-Max Filtering + 1-Array Interior Scanning (NEON) ---
//
// For every interior block b in [startBlock, endBlock-1), lowers[i] is ALREADY
// guaranteed to satisfy the lower-bound predicate by sorted order, so NEON loads
// ONLY uppers[] (half the memory bandwidth and half the compare instructions)
// with constants hoisted outside the block loop.

func scanUpperGreaterBlockNEON(
	u []int32,
	d []uint64,
	deleted []uint64,
	baseOff int,
	vT archsimd.Int32x4,
	w0, w1, w2, w3 archsimd.Uint32x4,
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
			m0 := archsimd.LoadInt32x4Array((*[4]int32)(pu[0:4])).Greater(vT).ToInt32x4().ToBits()
			m1 := archsimd.LoadInt32x4Array((*[4]int32)(pu[4:8])).Greater(vT).ToInt32x4().ToBits()
			m2 := archsimd.LoadInt32x4Array((*[4]int32)(pu[8:12])).Greater(vT).ToInt32x4().ToBits()
			m3 := archsimd.LoadInt32x4Array((*[4]int32)(pu[12:16])).Greater(vT).ToInt32x4().ToBits()
			bm := m0.And(w0).Or(m1.And(w1)).Or(m2.And(w2).Or(m3.And(w3))).ReduceSum()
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
		m0 := archsimd.LoadInt32x4Array((*[4]int32)(pu[0:4])).Greater(vT).ToInt32x4().ToBits()
		m1 := archsimd.LoadInt32x4Array((*[4]int32)(pu[4:8])).Greater(vT).ToInt32x4().ToBits()
		m2 := archsimd.LoadInt32x4Array((*[4]int32)(pu[8:12])).Greater(vT).ToInt32x4().ToBits()
		m3 := archsimd.LoadInt32x4Array((*[4]int32)(pu[12:16])).Greater(vT).ToInt32x4().ToBits()
		bm := m0.And(w0).Or(m1.And(w1)).Or(m2.And(w2).Or(m3.And(w3))).ReduceSum()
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

func scanUpperGreaterBlocksNEON(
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
	vT := archsimd.BroadcastInt32x4(thresh)
	w0 := archsimd.LoadUint32x4Array(&neonBitWeights0)
	w1 := archsimd.LoadUint32x4Array(&neonBitWeights1)
	w2 := archsimd.LoadUint32x4Array(&neonBitWeights2)
	w3 := archsimd.LoadUint32x4Array(&neonBitWeights3)

	b := startBlock
	for ; b+16 <= interiorEnd; b += 16 {
		pm := (*[16]int32)(blockMaxUpper[b : b+16])
		m0 := archsimd.LoadInt32x4Array((*[4]int32)(pm[0:4])).Greater(vT).ToInt32x4().ToBits()
		m1 := archsimd.LoadInt32x4Array((*[4]int32)(pm[4:8])).Greater(vT).ToInt32x4().ToBits()
		m2 := archsimd.LoadInt32x4Array((*[4]int32)(pm[8:12])).Greater(vT).ToInt32x4().ToBits()
		m3 := archsimd.LoadInt32x4Array((*[4]int32)(pm[12:16])).Greater(vT).ToInt32x4().ToBits()

		bm := m0.And(w0).Or(m1.And(w1)).Or(m2.And(w2).Or(m3.And(w3))).ReduceSum()
		for bm != 0 {
			lane := bits.TrailingZeros32(bm)
			lo := (b + lane) * blockSize
			hi := lo + blockSize
			dst = scanUpperGreaterBlockNEON(uppers[lo:hi], docIDs[lo:hi], deleted, lo, vT, w0, w1, w2, w3, dst)
			bm &= bm - 1
		}
	}
	for ; b < interiorEnd; b++ {
		if blockMaxUpper[b] > thresh {
			lo := b * blockSize
			hi := lo + blockSize
			dst = scanUpperGreaterBlockNEON(uppers[lo:hi], docIDs[lo:hi], deleted, lo, vT, w0, w1, w2, w3, dst)
		}
	}
	return dst
}

func scanPointBlocksNEON(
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
	dst = scanUpperGreaterBlocksNEON(uppers, docIDs, deleted, blockMaxUpper, startBlock, interiorEnd, blockSize, day, dst)
	if blockMaxUpper[interiorEnd] > day {
		lo := interiorEnd * blockSize
		hi := lo + blockSize
		if hi > len(lowers) {
			hi = len(lowers)
		}
		dst = scanPointBlockNEON(lowers[lo:hi], uppers[lo:hi], docIDs[lo:hi], deleted, lo, day, dst)
	}
	return dst
}

func scanOverlapBlocksNEON(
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
	dst = scanUpperGreaterBlocksNEON(uppers, docIDs, deleted, blockMaxUpper, startBlock, interiorEnd, blockSize, qLower, dst)
	if blockMaxUpper[interiorEnd] > qLower {
		lo := interiorEnd * blockSize
		hi := lo + blockSize
		if hi > len(lowers) {
			hi = len(lowers)
		}
		dst = scanOverlapBlockNEON(lowers[lo:hi], uppers[lo:hi], docIDs[lo:hi], deleted, lo, qLower, qUpper, dst)
	}
	return dst
}

func scanUpperGreaterEqualBlockNEON(
	u []int32,
	d []uint64,
	deleted []uint64,
	baseOff int,
	vQU archsimd.Int32x4,
	w0, w1, w2, w3 archsimd.Uint32x4,
	dst []uint64,
) []uint64 {
	for i := 0; i+16 <= len(u); i += 16 {
		pu := (*[16]int32)(u[i : i+16])
		m0 := archsimd.LoadInt32x4Array((*[4]int32)(pu[0:4])).GreaterEqual(vQU).ToInt32x4().ToBits()
		m1 := archsimd.LoadInt32x4Array((*[4]int32)(pu[4:8])).GreaterEqual(vQU).ToInt32x4().ToBits()
		m2 := archsimd.LoadInt32x4Array((*[4]int32)(pu[8:12])).GreaterEqual(vQU).ToInt32x4().ToBits()
		m3 := archsimd.LoadInt32x4Array((*[4]int32)(pu[12:16])).GreaterEqual(vQU).ToInt32x4().ToBits()
		bm := m0.And(w0).Or(m1.And(w1)).Or(m2.And(w2).Or(m3.And(w3))).ReduceSum()
		if bm != 0 {
			dst = emitMask16(bm, i, d, deleted, baseOff, dst)
		}
	}
	return dst
}

func scanContainsRangeBlocksNEON(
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
	vQU := archsimd.BroadcastInt32x4(qUpper)
	w0 := archsimd.LoadUint32x4Array(&neonBitWeights0)
	w1 := archsimd.LoadUint32x4Array(&neonBitWeights1)
	w2 := archsimd.LoadUint32x4Array(&neonBitWeights2)
	w3 := archsimd.LoadUint32x4Array(&neonBitWeights3)

	b := startBlock
	for ; b+16 <= interiorEnd; b += 16 {
		pm := (*[16]int32)(blockMaxUpper[b : b+16])
		m0 := archsimd.LoadInt32x4Array((*[4]int32)(pm[0:4])).GreaterEqual(vQU).ToInt32x4().ToBits()
		m1 := archsimd.LoadInt32x4Array((*[4]int32)(pm[4:8])).GreaterEqual(vQU).ToInt32x4().ToBits()
		m2 := archsimd.LoadInt32x4Array((*[4]int32)(pm[8:12])).GreaterEqual(vQU).ToInt32x4().ToBits()
		m3 := archsimd.LoadInt32x4Array((*[4]int32)(pm[12:16])).GreaterEqual(vQU).ToInt32x4().ToBits()

		bm := m0.And(w0).Or(m1.And(w1)).Or(m2.And(w2).Or(m3.And(w3))).ReduceSum()
		for bm != 0 {
			lane := bits.TrailingZeros32(bm)
			lo := (b + lane) * blockSize
			hi := lo + blockSize
			dst = scanUpperGreaterEqualBlockNEON(uppers[lo:hi], docIDs[lo:hi], deleted, lo, vQU, w0, w1, w2, w3, dst)
			bm &= bm - 1
		}
	}
	for ; b < interiorEnd; b++ {
		if blockMaxUpper[b] >= qUpper {
			lo := b * blockSize
			hi := lo + blockSize
			dst = scanUpperGreaterEqualBlockNEON(uppers[lo:hi], docIDs[lo:hi], deleted, lo, vQU, w0, w1, w2, w3, dst)
		}
	}
	if blockMaxUpper[interiorEnd] >= qUpper {
		lo := interiorEnd * blockSize
		hi := lo + blockSize
		if hi > len(lowers) {
			hi = len(lowers)
		}
		dst = scanContainsRangeBlockNEON(lowers[lo:hi], uppers[lo:hi], docIDs[lo:hi], deleted, lo, qLower, qUpper, dst)
	}
	return dst
}

func scanUpperEqBlocksNEON(
	uppers []int32,
	docIDs []uint64,
	deleted []uint64,
	blockMaxUpper []int32,
	startBlock, endBlock, blockSize int,
	target int32,
	dst []uint64,
) []uint64 {
	total := len(uppers)
	vT := archsimd.BroadcastInt32x4(target)
	w0 := archsimd.LoadUint32x4Array(&neonBitWeights0)
	w1 := archsimd.LoadUint32x4Array(&neonBitWeights1)
	w2 := archsimd.LoadUint32x4Array(&neonBitWeights2)
	w3 := archsimd.LoadUint32x4Array(&neonBitWeights3)

	b := startBlock
	for ; b+16 <= endBlock; b += 16 {
		pm := (*[16]int32)(blockMaxUpper[b : b+16])
		m0 := archsimd.LoadInt32x4Array((*[4]int32)(pm[0:4])).GreaterEqual(vT).ToInt32x4().ToBits()
		m1 := archsimd.LoadInt32x4Array((*[4]int32)(pm[4:8])).GreaterEqual(vT).ToInt32x4().ToBits()
		m2 := archsimd.LoadInt32x4Array((*[4]int32)(pm[8:12])).GreaterEqual(vT).ToInt32x4().ToBits()
		m3 := archsimd.LoadInt32x4Array((*[4]int32)(pm[12:16])).GreaterEqual(vT).ToInt32x4().ToBits()

		bm := m0.And(w0).Or(m1.And(w1)).Or(m2.And(w2).Or(m3.And(w3))).ReduceSum()
		for bm != 0 {
			lane := bits.TrailingZeros32(bm)
			blk := b + lane
			lo := blk * blockSize
			hi := lo + blockSize
			if hi > total {
				hi = total
			}
			dst = scanUpperEqBlockNEON(uppers[lo:hi], docIDs[lo:hi], deleted, lo, target, dst)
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
		dst = scanUpperEqBlockNEON(uppers[lo:hi], docIDs[lo:hi], deleted, lo, target, dst)
	}
	return dst
}
