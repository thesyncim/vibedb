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
// across the entire batch and interleaves two keys per loop iteration while
// applying read-modify-writes in order so duplicate block hits cannot drop bits.
func joinBloomInsertBatch(blocks []joinBloomBlock, mask uint32, hashes []uint64) {
	one := archsimd.LoadUint32x4Array(&joinBloomNEONOnes)
	right := archsimd.LoadInt32x4Array(&joinBloomNEONRight)
	s0 := archsimd.LoadUint32x4Array((*[4]uint32)(joinBloomSalt[:4]))
	s1 := archsimd.LoadUint32x4Array((*[4]uint32)(joinBloomSalt[4:]))
	n := len(hashes)
	i := 0
	for ; i+2 <= n; i += 2 {
		h0, h1 := hashes[i], hashes[i+1]
		p0 := &blocks[uint32(h0>>32)&mask]
		p1 := &blocks[uint32(h1>>32)&mask]

		l0 := archsimd.BroadcastUint32x4(uint32(h0))
		l1 := archsimd.BroadcastUint32x4(uint32(h1))
		w00 := one.Shift(l0.Mul(s0).Shift(right).BitsToInt32())
		w01 := one.Shift(l0.Mul(s1).Shift(right).BitsToInt32())
		w10 := one.Shift(l1.Mul(s0).Shift(right).BitsToInt32())
		w11 := one.Shift(l1.Mul(s1).Shift(right).BitsToInt32())

		a0, a1 := (*[4]uint32)(p0[:4]), (*[4]uint32)(p0[4:])
		archsimd.LoadUint32x4Array(a0).Or(w00).StoreArray(a0)
		archsimd.LoadUint32x4Array(a1).Or(w01).StoreArray(a1)
		b0, b1 := (*[4]uint32)(p1[:4]), (*[4]uint32)(p1[4:])
		archsimd.LoadUint32x4Array(b0).Or(w10).StoreArray(b0)
		archsimd.LoadUint32x4Array(b1).Or(w11).StoreArray(b1)
	}
	if i < n {
		hash := hashes[i]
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

// joinBloomTestBatch probes four keys per iteration using two contiguous NEON
// loads per 32-byte block and branchless signature testing (w &^ b == 0).
// Overlapping four independent block loads eliminates the transposed stack
// gathers and store-forwarding stalls while maximizing memory-level parallelism.
func joinBloomTestBatch(blocks []joinBloomBlock, mask uint32, hashes []uint64, admitted []bool) int {
	hits := 0
	n := len(hashes)
	if n < 4 {
		return joinBloomTestBatchScalar(blocks, mask, hashes, admitted)
	}
	one := archsimd.LoadUint32x4Array(&joinBloomNEONOnes)
	right := archsimd.LoadInt32x4Array(&joinBloomNEONRight)
	s0 := archsimd.LoadUint32x4Array((*[4]uint32)(joinBloomSalt[:4]))
	s1 := archsimd.LoadUint32x4Array((*[4]uint32)(joinBloomSalt[4:]))
	i := 0
	for ; i+4 <= n; i += 4 {
		h0, h1, h2, h3 := hashes[i], hashes[i+1], hashes[i+2], hashes[i+3]
		p0 := &blocks[uint32(h0>>32)&mask]
		p1 := &blocks[uint32(h1>>32)&mask]
		p2 := &blocks[uint32(h2>>32)&mask]
		p3 := &blocks[uint32(h3>>32)&mask]

		b00 := archsimd.LoadUint32x4Array((*[4]uint32)(p0[:4]))
		b01 := archsimd.LoadUint32x4Array((*[4]uint32)(p0[4:]))
		b10 := archsimd.LoadUint32x4Array((*[4]uint32)(p1[:4]))
		b11 := archsimd.LoadUint32x4Array((*[4]uint32)(p1[4:]))
		b20 := archsimd.LoadUint32x4Array((*[4]uint32)(p2[:4]))
		b21 := archsimd.LoadUint32x4Array((*[4]uint32)(p2[4:]))
		b30 := archsimd.LoadUint32x4Array((*[4]uint32)(p3[:4]))
		b31 := archsimd.LoadUint32x4Array((*[4]uint32)(p3[4:]))

		l0 := archsimd.BroadcastUint32x4(uint32(h0))
		l1 := archsimd.BroadcastUint32x4(uint32(h1))
		l2 := archsimd.BroadcastUint32x4(uint32(h2))
		l3 := archsimd.BroadcastUint32x4(uint32(h3))

		m0 := one.Shift(l0.Mul(s0).Shift(right).BitsToInt32()).AndNot(b00).
			Or(one.Shift(l0.Mul(s1).Shift(right).BitsToInt32()).AndNot(b01)).ReshapeToUint64s()
		m1 := one.Shift(l1.Mul(s0).Shift(right).BitsToInt32()).AndNot(b10).
			Or(one.Shift(l1.Mul(s1).Shift(right).BitsToInt32()).AndNot(b11)).ReshapeToUint64s()
		m2 := one.Shift(l2.Mul(s0).Shift(right).BitsToInt32()).AndNot(b20).
			Or(one.Shift(l2.Mul(s1).Shift(right).BitsToInt32()).AndNot(b21)).ReshapeToUint64s()
		m3 := one.Shift(l3.Mul(s0).Shift(right).BitsToInt32()).AndNot(b30).
			Or(one.Shift(l3.Mul(s1).Shift(right).BitsToInt32()).AndNot(b31)).ReshapeToUint64s()

		ok0 := (m0.GetElem(0) | m0.GetElem(1)) == 0
		ok1 := (m1.GetElem(0) | m1.GetElem(1)) == 0
		ok2 := (m2.GetElem(0) | m2.GetElem(1)) == 0
		ok3 := (m3.GetElem(0) | m3.GetElem(1)) == 0

		admitted[i] = ok0
		admitted[i+1] = ok1
		admitted[i+2] = ok2
		admitted[i+3] = ok3
		if ok0 {
			hits++
		}
		if ok1 {
			hits++
		}
		if ok2 {
			hits++
		}
		if ok3 {
			hits++
		}
	}
	if i < n {
		hits += joinBloomTestBatchScalar(blocks, mask, hashes[i:], admitted[i:])
	}
	return hits
}

// joinBloomTestSelectBatch probes four keys per iteration using two contiguous
// NEON loads per 32-byte block and compacts surviving indices into dst[:hits]
// without transposed stack gathers or store-forwarding stalls.
func joinBloomTestSelectBatch(blocks []joinBloomBlock, mask uint32, hashes []uint64, dst []uint32) int {
	n := len(hashes)
	if n < 4 {
		return joinBloomTestSelectBatchScalar(blocks, mask, hashes, dst)
	}
	hits := 0
	one := archsimd.LoadUint32x4Array(&joinBloomNEONOnes)
	right := archsimd.LoadInt32x4Array(&joinBloomNEONRight)
	s0 := archsimd.LoadUint32x4Array((*[4]uint32)(joinBloomSalt[:4]))
	s1 := archsimd.LoadUint32x4Array((*[4]uint32)(joinBloomSalt[4:]))
	i := 0
	for ; i+4 <= n; i += 4 {
		h0, h1, h2, h3 := hashes[i], hashes[i+1], hashes[i+2], hashes[i+3]
		p0 := &blocks[uint32(h0>>32)&mask]
		p1 := &blocks[uint32(h1>>32)&mask]
		p2 := &blocks[uint32(h2>>32)&mask]
		p3 := &blocks[uint32(h3>>32)&mask]

		b00 := archsimd.LoadUint32x4Array((*[4]uint32)(p0[:4]))
		b01 := archsimd.LoadUint32x4Array((*[4]uint32)(p0[4:]))
		b10 := archsimd.LoadUint32x4Array((*[4]uint32)(p1[:4]))
		b11 := archsimd.LoadUint32x4Array((*[4]uint32)(p1[4:]))
		b20 := archsimd.LoadUint32x4Array((*[4]uint32)(p2[:4]))
		b21 := archsimd.LoadUint32x4Array((*[4]uint32)(p2[4:]))
		b30 := archsimd.LoadUint32x4Array((*[4]uint32)(p3[:4]))
		b31 := archsimd.LoadUint32x4Array((*[4]uint32)(p3[4:]))

		l0 := archsimd.BroadcastUint32x4(uint32(h0))
		l1 := archsimd.BroadcastUint32x4(uint32(h1))
		l2 := archsimd.BroadcastUint32x4(uint32(h2))
		l3 := archsimd.BroadcastUint32x4(uint32(h3))

		m0 := one.Shift(l0.Mul(s0).Shift(right).BitsToInt32()).AndNot(b00).
			Or(one.Shift(l0.Mul(s1).Shift(right).BitsToInt32()).AndNot(b01)).ReshapeToUint64s()
		m1 := one.Shift(l1.Mul(s0).Shift(right).BitsToInt32()).AndNot(b10).
			Or(one.Shift(l1.Mul(s1).Shift(right).BitsToInt32()).AndNot(b11)).ReshapeToUint64s()
		m2 := one.Shift(l2.Mul(s0).Shift(right).BitsToInt32()).AndNot(b20).
			Or(one.Shift(l2.Mul(s1).Shift(right).BitsToInt32()).AndNot(b21)).ReshapeToUint64s()
		m3 := one.Shift(l3.Mul(s0).Shift(right).BitsToInt32()).AndNot(b30).
			Or(one.Shift(l3.Mul(s1).Shift(right).BitsToInt32()).AndNot(b31)).ReshapeToUint64s()

		z0 := m0.GetElem(0) | m0.GetElem(1)
		z1 := m1.GetElem(0) | m1.GetElem(1)
		z2 := m2.GetElem(0) | m2.GetElem(1)
		z3 := m3.GetElem(0) | m3.GetElem(1)

		// hits <= i <= n-4, so writing up to four slots stays strictly within dst[:n].
		if z0 == 0 {
			dst[hits] = uint32(i)
			hits++
		}
		if z1 == 0 {
			dst[hits] = uint32(i + 1)
			hits++
		}
		if z2 == 0 {
			dst[hits] = uint32(i + 2)
			hits++
		}
		if z3 == 0 {
			dst[hits] = uint32(i + 3)
			hits++
		}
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
