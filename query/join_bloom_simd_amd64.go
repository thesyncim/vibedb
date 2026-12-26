//go:build goexperiment.simd && amd64

package query

import (
	"math/bits"
	"simd/archsimd"
)

func joinBloomInsertBlock(block *joinBloomBlock, low uint32) {
	if !archsimd.X86.AVX2() {
		joinBloomInsertScalar(block, low)
		return
	}
	h := archsimd.BroadcastUint32x8(low)
	positions := h.Mul(archsimd.LoadUint32x8Array(&joinBloomSalt)).ShiftAllRight(27)
	w := archsimd.BroadcastUint32x8(1).ShiftLeft(positions)
	archsimd.LoadUint32x8Array((*[8]uint32)(block)).Or(w).StoreArray((*[8]uint32)(block))
	archsimd.ClearAVXUpperBits()
}

func joinBloomInsertBatch(blocks []joinBloomBlock, mask uint32, hashes []uint64) {
	if !archsimd.X86.AVX2() {
		joinBloomInsertBatchScalar(blocks, mask, hashes)
		return
	}
	salt := archsimd.LoadUint32x8Array(&joinBloomSalt)
	one := archsimd.BroadcastUint32x8(1)
	for _, hash := range hashes {
		block := &blocks[uint32(hash>>32)&mask]
		h := archsimd.BroadcastUint32x8(uint32(hash))
		w := one.ShiftLeft(h.Mul(salt).ShiftAllRight(27))
		archsimd.LoadUint32x8Array((*[8]uint32)(block)).Or(w).StoreArray((*[8]uint32)(block))
	}
	archsimd.ClearAVXUpperBits()
}

// joinBloomTestBatch probes eight keys at a time in AVX2 lanes with a
// single-instruction VMOVMSKPS early exit as soon as all eight lanes miss.
func joinBloomTestBatch(blocks []joinBloomBlock, mask uint32, hashes []uint64, admitted []bool) int {
	if !archsimd.X86.AVX2() || len(hashes) < 32 {
		return joinBloomTestBatchScalar(blocks, mask, hashes, admitted)
	}
	hits := 0
	n := len(hashes)
	one := archsimd.BroadcastUint32x8(1)
	var zero archsimd.Uint32x8
	var salts [8]archsimd.Uint32x8
	for lane := range 8 {
		salts[lane] = archsimd.BroadcastUint32x8(joinBloomSalt[lane])
	}
	var ptrs [8]*joinBloomBlock
	var lowArr, wArr [8]uint32
	i := 0
	for ; i+8 <= n; i += 8 {
		for k := range 8 {
			h := hashes[i+k]
			ptrs[k] = &blocks[uint32(h>>32)&mask]
			lowArr[k] = uint32(h)
		}
		low := archsimd.LoadUint32x8Array(&lowArr)
		for k := range 8 {
			wArr[k] = ptrs[k][0]
		}
		bit := one.ShiftLeft(low.Mul(salts[0]).ShiftAllRight(27))
		active := archsimd.LoadUint32x8Array(&wArr).And(bit).NotEqual(zero)
		if active.ToBits() == 0 {
			for k := range 8 {
				admitted[i+k] = false
			}
			continue
		}
		for lane := 1; lane < 8; lane++ {
			for k := range 8 {
				wArr[k] = ptrs[k][lane]
			}
			bit = one.ShiftLeft(low.Mul(salts[lane]).ShiftAllRight(27))
			active = active.And(archsimd.LoadUint32x8Array(&wArr).And(bit).NotEqual(zero))
			if active.ToBits() == 0 {
				break
			}
		}
		bits := active.ToBits()
		for k := range 8 {
			ok := bits&(uint8(1)<<uint(k)) != 0
			admitted[i+k] = ok
			if ok {
				hits++
			}
		}
	}
	if i < n {
		hits += joinBloomTestBatchScalar(blocks, mask, hashes[i:], admitted[i:])
	}
	archsimd.ClearAVXUpperBits()
	return hits
}

// joinBloomTestSelectBatch probes eight keys at a time in AVX2 lanes and
// compacts surviving indices into dst[:hits] using ToBits + TrailingZeros8.
func joinBloomTestSelectBatch(blocks []joinBloomBlock, mask uint32, hashes []uint64, dst []uint32) int {
	n := len(hashes)
	if !archsimd.X86.AVX2() || n < 32 {
		return joinBloomTestSelectBatchScalar(blocks, mask, hashes, dst)
	}
	hits := 0
	one := archsimd.BroadcastUint32x8(1)
	var zero archsimd.Uint32x8
	var salts [8]archsimd.Uint32x8
	for lane := range 8 {
		salts[lane] = archsimd.BroadcastUint32x8(joinBloomSalt[lane])
	}
	var ptrs [8]*joinBloomBlock
	var lowArr, wArr [8]uint32
	i := 0
	for ; i+8 <= n; i += 8 {
		for k := range 8 {
			h := hashes[i+k]
			ptrs[k] = &blocks[uint32(h>>32)&mask]
			lowArr[k] = uint32(h)
		}
		low := archsimd.LoadUint32x8Array(&lowArr)
		for k := range 8 {
			wArr[k] = ptrs[k][0]
		}
		bit := one.ShiftLeft(low.Mul(salts[0]).ShiftAllRight(27))
		active := archsimd.LoadUint32x8Array(&wArr).And(bit).NotEqual(zero)
		if active.ToBits() == 0 {
			continue
		}
		for lane := 1; lane < 8; lane++ {
			for k := range 8 {
				wArr[k] = ptrs[k][lane]
			}
			bit = one.ShiftLeft(low.Mul(salts[lane]).ShiftAllRight(27))
			active = active.And(archsimd.LoadUint32x8Array(&wArr).And(bit).NotEqual(zero))
			if active.ToBits() == 0 {
				break
			}
		}
		m := active.ToBits()
		for m != 0 {
			k := bits.TrailingZeros8(m)
			dst[hits] = uint32(i + k)
			hits++
			m &= m - 1
		}
	}
	for ; i < n; i++ {
		h := hashes[i]
		if joinBloomTestBlock(&blocks[uint32(h>>32)&mask], uint32(h)) {
			dst[hits] = uint32(i)
			hits++
		}
	}
	archsimd.ClearAVXUpperBits()
	return hits
}
