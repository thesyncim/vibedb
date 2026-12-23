//go:build goexperiment.simd && arm64

package query

import "simd/archsimd"

// This Go 1.27 toolchain lowers ShiftAllRight through a runtime shift vector.
// Load one shared shift and one-bit vector instead of rebuilding them per half.
var joinBloomNEONOnes = [4]uint32{1, 1, 1, 1}
var joinBloomNEONRight = [4]int32{-27, -27, -27, -27}

// Keep both halves in registers: materializing the signature on the stack
// costs more than the eight-lane arithmetic. NEON is baseline on Go arm64.
func joinBloomInsertBlock(block *joinBloomBlock, low uint32) {
	h := archsimd.BroadcastUint32x4(low)
	one := archsimd.LoadUint32x4Array(&joinBloomNEONOnes)
	right := archsimd.LoadInt32x4Array(&joinBloomNEONRight)
	w0 := one.Shift(h.Mul(archsimd.LoadUint32x4Array((*[4]uint32)(joinBloomSalt[:4]))).Shift(right).BitsToInt32())
	w1 := one.Shift(h.Mul(archsimd.LoadUint32x4Array((*[4]uint32)(joinBloomSalt[4:]))).Shift(right).BitsToInt32())
	b0 := (*[4]uint32)(block[:4])
	b1 := (*[4]uint32)(block[4:])
	archsimd.LoadUint32x4Array(b0).Or(w0).StoreArray(b0)
	archsimd.LoadUint32x4Array(b1).Or(w1).StoreArray(b1)
}

// joinBloomInsertBatch keeps the one, shift, and salt vectors in registers
// across the entire batch instead of reloading them per key.
func joinBloomInsertBatch(blocks []joinBloomBlock, mask uint32, hashes []uint64) {
	one := archsimd.LoadUint32x4Array(&joinBloomNEONOnes)
	right := archsimd.LoadInt32x4Array(&joinBloomNEONRight)
	s0 := archsimd.LoadUint32x4Array((*[4]uint32)(joinBloomSalt[:4]))
	s1 := archsimd.LoadUint32x4Array((*[4]uint32)(joinBloomSalt[4:]))
	for _, hash := range hashes {
		block := &blocks[uint32(hash>>32)&mask]
		h := archsimd.BroadcastUint32x4(uint32(hash))
		w0 := one.Shift(h.Mul(s0).Shift(right).BitsToInt32())
		w1 := one.Shift(h.Mul(s1).Shift(right).BitsToInt32())
		b0 := (*[4]uint32)(block[:4])
		b1 := (*[4]uint32)(block[4:])
		archsimd.LoadUint32x4Array(b0).Or(w0).StoreArray(b0)
		archsimd.LoadUint32x4Array(b1).Or(w1).StoreArray(b1)
	}
}

// joinBloomTestBatch probes four keys at a time in NEON lanes. Checking word 0
// across all four keys preserves early exit when a group misses (common in
// selective joins) while eliminating per-word branches on hits (dense joins).
func joinBloomTestBatch(blocks []joinBloomBlock, mask uint32, hashes []uint64, admitted []bool) int {
	hits := 0
	n := len(hashes)
	if n < 16 {
		return joinBloomTestBatchScalar(blocks, mask, hashes, admitted)
	}
	one := archsimd.LoadUint32x4Array(&joinBloomNEONOnes)
	right := archsimd.LoadInt32x4Array(&joinBloomNEONRight)
	var zero archsimd.Uint32x4
	var lowArr, wArr [4]uint32
	var mArr [4]int32
	var salts [8]archsimd.Uint32x4
	for lane := range 8 {
		salts[lane] = archsimd.BroadcastUint32x4(joinBloomSalt[lane])
	}
	i := 0
	for ; i+4 <= n; i += 4 {
		h0, h1, h2, h3 := hashes[i], hashes[i+1], hashes[i+2], hashes[i+3]
		p0 := &blocks[uint32(h0>>32)&mask]
		p1 := &blocks[uint32(h1>>32)&mask]
		p2 := &blocks[uint32(h2>>32)&mask]
		p3 := &blocks[uint32(h3>>32)&mask]
		lowArr = [4]uint32{uint32(h0), uint32(h1), uint32(h2), uint32(h3)}
		low := archsimd.LoadUint32x4Array(&lowArr)

		wArr = [4]uint32{p0[0], p1[0], p2[0], p3[0]}
		bit := one.Shift(low.Mul(salts[0]).Shift(right).BitsToInt32())
		active := archsimd.LoadUint32x4Array(&wArr).And(bit).NotEqual(zero)
		active.ToInt32x4().StoreArray(&mArr)
		if (mArr[0] | mArr[1] | mArr[2] | mArr[3]) == 0 {
			admitted[i], admitted[i+1], admitted[i+2], admitted[i+3] = false, false, false, false
			continue
		}
		for lane := 1; lane < 8; lane++ {
			wArr = [4]uint32{p0[lane], p1[lane], p2[lane], p3[lane]}
			bit = one.Shift(low.Mul(salts[lane]).Shift(right).BitsToInt32())
			active = active.And(archsimd.LoadUint32x4Array(&wArr).And(bit).NotEqual(zero))
			if lane == 1 || lane == 3 || lane == 5 {
				active.ToInt32x4().StoreArray(&mArr)
				if (mArr[0] | mArr[1] | mArr[2] | mArr[3]) == 0 {
					break
				}
			}
		}
		active.ToInt32x4().StoreArray(&mArr)
		b0, b1, b2, b3 := mArr[0] != 0, mArr[1] != 0, mArr[2] != 0, mArr[3] != 0
		admitted[i], admitted[i+1], admitted[i+2], admitted[i+3] = b0, b1, b2, b3
		if b0 {
			hits++
		}
		if b1 {
			hits++
		}
		if b2 {
			hits++
		}
		if b3 {
			hits++
		}
	}
	if i < n {
		hits += joinBloomTestBatchScalar(blocks, mask, hashes[i:], admitted[i:])
	}
	return hits
}

// joinBloomTestSelectBatch probes four keys at a time in NEON lanes and compacts
// surviving indices into dst[:hits] using branchless appends. On selective
// probes where all four keys miss lane 0, the group exits without touching lanes
// 1..7 or writing to dst.
func joinBloomTestSelectBatch(blocks []joinBloomBlock, mask uint32, hashes []uint64, dst []uint32) int {
	n := len(hashes)
	if n < 16 {
		return joinBloomTestSelectBatchScalar(blocks, mask, hashes, dst)
	}
	hits := 0
	one := archsimd.LoadUint32x4Array(&joinBloomNEONOnes)
	right := archsimd.LoadInt32x4Array(&joinBloomNEONRight)
	var zero archsimd.Uint32x4
	var lowArr, wArr [4]uint32
	var mArr [4]int32
	var salts [8]archsimd.Uint32x4
	for lane := range 8 {
		salts[lane] = archsimd.BroadcastUint32x4(joinBloomSalt[lane])
	}
	i := 0
	for ; i+4 <= n; i += 4 {
		h0, h1, h2, h3 := hashes[i], hashes[i+1], hashes[i+2], hashes[i+3]
		p0 := &blocks[uint32(h0>>32)&mask]
		p1 := &blocks[uint32(h1>>32)&mask]
		p2 := &blocks[uint32(h2>>32)&mask]
		p3 := &blocks[uint32(h3>>32)&mask]
		lowArr = [4]uint32{uint32(h0), uint32(h1), uint32(h2), uint32(h3)}
		low := archsimd.LoadUint32x4Array(&lowArr)

		wArr = [4]uint32{p0[0], p1[0], p2[0], p3[0]}
		bit := one.Shift(low.Mul(salts[0]).Shift(right).BitsToInt32())
		active := archsimd.LoadUint32x4Array(&wArr).And(bit).NotEqual(zero)
		active.ToInt32x4().StoreArray(&mArr)
		if (mArr[0] | mArr[1] | mArr[2] | mArr[3]) == 0 {
			continue
		}
		for lane := 1; lane < 8; lane++ {
			wArr = [4]uint32{p0[lane], p1[lane], p2[lane], p3[lane]}
			bit = one.Shift(low.Mul(salts[lane]).Shift(right).BitsToInt32())
			active = active.And(archsimd.LoadUint32x4Array(&wArr).And(bit).NotEqual(zero))
			if lane == 1 || lane == 3 || lane == 5 {
				active.ToInt32x4().StoreArray(&mArr)
				if (mArr[0] | mArr[1] | mArr[2] | mArr[3]) == 0 {
					break
				}
			}
		}
		active.ToInt32x4().StoreArray(&mArr)
		if (mArr[0] | mArr[1] | mArr[2] | mArr[3]) == 0 {
			continue
		}
		// hits <= i, so writing up to four slots stays strictly within dst[:n].
		dst[hits] = uint32(i)
		hits += int(uint32(mArr[0]) >> 31)
		dst[hits] = uint32(i + 1)
		hits += int(uint32(mArr[1]) >> 31)
		dst[hits] = uint32(i + 2)
		hits += int(uint32(mArr[2]) >> 31)
		dst[hits] = uint32(i + 3)
		hits += int(uint32(mArr[3]) >> 31)
	}
	if i < n {
		for ; i < n; i++ {
			h := hashes[i]
			if joinBloomTestBlock(&blocks[uint32(h>>32)&mask], uint32(h)) {
				dst[hits] = uint32(i)
				hits++
			}
		}
	}
	return hits
}
