//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package hnsw

import (
	"math/bits"
	"simd/archsimd"
	"unsafe"
)

var (
	hasAVX2RaBitQ       = archsimd.X86.AVX2()
	hasAVX512BITALGRBQ  = archsimd.X86.AVX512BITALG()
	rabitqPopLUT16Bytes = [32]uint8{
		0, 1, 1, 2, 1, 2, 2, 3, 1, 2, 2, 3, 2, 3, 3, 4,
		0, 1, 1, 2, 1, 2, 2, 3, 1, 2, 2, 3, 2, 3, 3, 4,
	}
)

// avx2PopCountAccum adds the population count of every bit in v into acc
// (4 uint64 lanes) using Mula's VPSHUFB + VPSADBW algorithm (pure AVX2, zero
// overflow for any practical vector dimension).
func avx2PopCountAccum(v, lut, mask0F, zero archsimd.Uint8x32, acc archsimd.Uint64x4) archsimd.Uint64x4 {
	lo := v.And(mask0F).AsInt8x32()
	hi := v.ReshapeToUint16s().ShiftAllRight(4).AsUint8x32().And(mask0F).AsInt8x32()
	cnt := lut.PermuteOrZeroGrouped(lo).Add(lut.PermuteOrZeroGrouped(hi))
	return acc.Add(cnt.SumOf8AbsDiff(zero))
}

func sumU64x4(v archsimd.Uint64x4) uint32 {
	var tmp [4]uint64
	v.StoreArray(&tmp)
	return uint32(tmp[0] + tmp[1] + tmp[2] + tmp[3])
}

// rabitqFastScan4Impl scores 4 contiguous RaBitQ code vectors simultaneously,
// loading each query bit-plane vector once per 256 dimensions using AVX2
// VPSHUFB + VPSADBW nibble popcount (or AVX-512 VPOPCNTB when present).
// Falls back cleanly to rabitqFastScan4Scalar when AVX2 is unavailable.
func rabitqFastScan4Impl(codes4, planes []uint64, words int, out *[4]uint32) {
	if !hasAVX2RaBitQ || words < 4 || len(planes) < 4*words || len(codes4) < 4*words {
		rabitqFastScan4Scalar(codes4, planes, words, out)
		return
	}
	var t [4][4]uint32
	p0Base := unsafe.Pointer(&planes[0])
	p1Base := unsafe.Pointer(&planes[words])
	p2Base := unsafe.Pointer(&planes[2*words])
	p3Base := unsafe.Pointer(&planes[3*words])
	c0Base := unsafe.Pointer(&codes4[0])
	c1Base := unsafe.Pointer(&codes4[words])
	c2Base := unsafe.Pointer(&codes4[2*words])
	c3Base := unsafe.Pointer(&codes4[3*words])

	var zero archsimd.Uint8x32
	lut := archsimd.LoadUint8x32Array(&rabitqPopLUT16Bytes)
	mask0F := archsimd.BroadcastUint8x32(0x0f)

	var a00, a01, a02, a03 archsimd.Uint64x4
	var a10, a11, a12, a13 archsimd.Uint64x4
	var a20, a21, a22, a23 archsimd.Uint64x4
	var a30, a31, a32, a33 archsimd.Uint64x4

	w := 0
	if hasAVX512BITALGRBQ {
		for ; w+4 <= words; w += 4 {
			off := uintptr(w) * 8
			v0 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(p0Base, off)))
			v1 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(p1Base, off)))
			v2 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(p2Base, off)))
			v3 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(p3Base, off)))

			d0 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(c0Base, off)))
			a00 = a00.Add(d0.And(v0).OnesCount().SumOf8AbsDiff(zero))
			a01 = a01.Add(d0.And(v1).OnesCount().SumOf8AbsDiff(zero))
			a02 = a02.Add(d0.And(v2).OnesCount().SumOf8AbsDiff(zero))
			a03 = a03.Add(d0.And(v3).OnesCount().SumOf8AbsDiff(zero))

			d1 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(c1Base, off)))
			a10 = a10.Add(d1.And(v0).OnesCount().SumOf8AbsDiff(zero))
			a11 = a11.Add(d1.And(v1).OnesCount().SumOf8AbsDiff(zero))
			a12 = a12.Add(d1.And(v2).OnesCount().SumOf8AbsDiff(zero))
			a13 = a13.Add(d1.And(v3).OnesCount().SumOf8AbsDiff(zero))

			d2 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(c2Base, off)))
			a20 = a20.Add(d2.And(v0).OnesCount().SumOf8AbsDiff(zero))
			a21 = a21.Add(d2.And(v1).OnesCount().SumOf8AbsDiff(zero))
			a22 = a22.Add(d2.And(v2).OnesCount().SumOf8AbsDiff(zero))
			a23 = a23.Add(d2.And(v3).OnesCount().SumOf8AbsDiff(zero))

			d3 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(c3Base, off)))
			a30 = a30.Add(d3.And(v0).OnesCount().SumOf8AbsDiff(zero))
			a31 = a31.Add(d3.And(v1).OnesCount().SumOf8AbsDiff(zero))
			a32 = a32.Add(d3.And(v2).OnesCount().SumOf8AbsDiff(zero))
			a33 = a33.Add(d3.And(v3).OnesCount().SumOf8AbsDiff(zero))
		}
	} else {
		for ; w+4 <= words; w += 4 {
			off := uintptr(w) * 8
			v0 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(p0Base, off)))
			v1 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(p1Base, off)))
			v2 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(p2Base, off)))
			v3 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(p3Base, off)))

			d0 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(c0Base, off)))
			a00 = avx2PopCountAccum(d0.And(v0), lut, mask0F, zero, a00)
			a01 = avx2PopCountAccum(d0.And(v1), lut, mask0F, zero, a01)
			a02 = avx2PopCountAccum(d0.And(v2), lut, mask0F, zero, a02)
			a03 = avx2PopCountAccum(d0.And(v3), lut, mask0F, zero, a03)

			d1 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(c1Base, off)))
			a10 = avx2PopCountAccum(d1.And(v0), lut, mask0F, zero, a10)
			a11 = avx2PopCountAccum(d1.And(v1), lut, mask0F, zero, a11)
			a12 = avx2PopCountAccum(d1.And(v2), lut, mask0F, zero, a12)
			a13 = avx2PopCountAccum(d1.And(v3), lut, mask0F, zero, a13)

			d2 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(c2Base, off)))
			a20 = avx2PopCountAccum(d2.And(v0), lut, mask0F, zero, a20)
			a21 = avx2PopCountAccum(d2.And(v1), lut, mask0F, zero, a21)
			a22 = avx2PopCountAccum(d2.And(v2), lut, mask0F, zero, a22)
			a23 = avx2PopCountAccum(d2.And(v3), lut, mask0F, zero, a23)

			d3 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(c3Base, off)))
			a30 = avx2PopCountAccum(d3.And(v0), lut, mask0F, zero, a30)
			a31 = avx2PopCountAccum(d3.And(v1), lut, mask0F, zero, a31)
			a32 = avx2PopCountAccum(d3.And(v2), lut, mask0F, zero, a32)
			a33 = avx2PopCountAccum(d3.And(v3), lut, mask0F, zero, a33)
		}
	}

	t[0][0], t[0][1], t[0][2], t[0][3] = sumU64x4(a00), sumU64x4(a01), sumU64x4(a02), sumU64x4(a03)
	t[1][0], t[1][1], t[1][2], t[1][3] = sumU64x4(a10), sumU64x4(a11), sumU64x4(a12), sumU64x4(a13)
	t[2][0], t[2][1], t[2][2], t[2][3] = sumU64x4(a20), sumU64x4(a21), sumU64x4(a22), sumU64x4(a23)
	t[3][0], t[3][1], t[3][2], t[3][3] = sumU64x4(a30), sumU64x4(a31), sumU64x4(a32), sumU64x4(a33)

	for ; w < words; w++ {
		q0 := planes[w]
		q1 := planes[words+w]
		q2 := planes[2*words+w]
		q3 := planes[3*words+w]
		for j, cv := range [4]uint64{codes4[w], codes4[words+w], codes4[2*words+w], codes4[3*words+w]} {
			t[j][0] += uint32(bits.OnesCount64(cv & q0))
			t[j][1] += uint32(bits.OnesCount64(cv & q1))
			t[j][2] += uint32(bits.OnesCount64(cv & q2))
			t[j][3] += uint32(bits.OnesCount64(cv & q3))
		}
	}
	for j := range 4 {
		out[j] = t[j][0] + (t[j][1] << 1) + (t[j][2] << 2) + (t[j][3] << 3)
	}
}

// rabitqLUTScan16Impl scores 16 RaBitQ-ex vectors simultaneously using pure
// AVX2 VPSHUFB (PermuteOrZeroGrouped) looking up both low and high nibbles
// (32 entries) in one instruction, widening via VPAND(0x00FF) + VPSRLW(8)
// into Uint16x16 accumulators flushed every 128 byteGroups (zero overflow).
// Matches rabitqLUTScan16Scalar bit-for-bit.
func rabitqLUTScan16Impl(blk, lut []byte, byteGroups int, out *[16]uint32) {
	if !hasAVX2RaBitQ || byteGroups <= 0 || len(blk) < byteGroups*16 || len(lut) < byteGroups*32 {
		rabitqLUTScan16Scalar(blk, lut, byteGroups, out)
		return
	}
	*out = [16]uint32{}
	mask0F := archsimd.BroadcastUint8x16(0x0f)
	mask00FF := archsimd.BroadcastUint16x16(0x00ff)
	blkBase := unsafe.Pointer(&blk[0])
	lutBase := unsafe.Pointer(&lut[0])
	g := 0
	for g < byteGroups {
		var accEven, accOdd archsimd.Uint16x16
		end := min(g+128, byteGroups)
		for ; g < end; g++ {
			packed := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(blkBase, uintptr(g)*16)))
			lut32 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(lutBase, uintptr(g)*32)))
			lo := packed.And(mask0F)
			hi := packed.AsUint16x8().ShiftAllRight(4).AsUint8x16().And(mask0F)
			var idx32 archsimd.Uint8x32
			idx32 = idx32.SetLo(lo).SetHi(hi)
			res := lut32.PermuteOrZeroGrouped(idx32.AsInt8x32()).ReshapeToUint16s()
			accEven = accEven.Add(res.And(mask00FF))
			accOdd = accOdd.Add(res.ShiftAllRight(8))
		}
		var e, o [16]uint16
		accEven.StoreArray(&e)
		accOdd.StoreArray(&o)
		for k := range 8 {
			out[2*k] += uint32(e[k]) + uint32(e[8+k])
			out[2*k+1] += uint32(o[k]) + uint32(o[8+k])
		}
	}
}
