//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package hnsw

import (
	"math/bits"
	"simd/archsimd"
	"unsafe"
)

// rabitqDot4Impl computes sum_{k=0..3} (1<<k) * popcount(code & plane[k]) using
// AVX2 VPSHUFB + VPSADBW nibble popcount (or AVX-512 VPOPCNTB when present),
// falling back to hardware POPCNT scalar when AVX2 is unavailable or words < 4.
// Matches rabitqDot4Scalar bit-for-bit.
func rabitqDot4Impl(code, planes []uint64, words int) uint32 {
	if !hasAVX2RaBitQ || words < 4 || len(code) < words || len(planes) < 4*words {
		return rabitqDot4Scalar(code, planes, words)
	}
	code = code[:words:words]
	p0 := planes[0:words:words]
	p1 := planes[words : 2*words : 2*words]
	p2 := planes[2*words : 3*words : 3*words]
	p3 := planes[3*words : 4*words : 4*words]

	var zero archsimd.Uint8x32
	lut := archsimd.LoadUint8x32Array(&rabitqPopLUT16Bytes)
	mask0F := archsimd.BroadcastUint8x32(0x0f)
	var a0, a1, a2, a3 archsimd.Uint64x4

	w := 0
	if hasAVX512BITALGRBQ {
		for ; w+4 <= words; w += 4 {
			cv := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Pointer(&code[w])))
			v0 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Pointer(&p0[w])))
			v1 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Pointer(&p1[w])))
			v2 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Pointer(&p2[w])))
			v3 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Pointer(&p3[w])))
			a0 = a0.Add(cv.And(v0).OnesCount().SumOf8AbsDiff(zero))
			a1 = a1.Add(cv.And(v1).OnesCount().SumOf8AbsDiff(zero))
			a2 = a2.Add(cv.And(v2).OnesCount().SumOf8AbsDiff(zero))
			a3 = a3.Add(cv.And(v3).OnesCount().SumOf8AbsDiff(zero))
		}
	} else {
		for ; w+4 <= words; w += 4 {
			cv := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Pointer(&code[w])))
			v0 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Pointer(&p0[w])))
			v1 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Pointer(&p1[w])))
			v2 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Pointer(&p2[w])))
			v3 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Pointer(&p3[w])))
			a0 = avx2PopCountAccum(cv.And(v0), lut, mask0F, zero, a0)
			a1 = avx2PopCountAccum(cv.And(v1), lut, mask0F, zero, a1)
			a2 = avx2PopCountAccum(cv.And(v2), lut, mask0F, zero, a2)
			a3 = avx2PopCountAccum(cv.And(v3), lut, mask0F, zero, a3)
		}
	}
	s0, s1, s2, s3 := sumU64x4(a0), sumU64x4(a1), sumU64x4(a2), sumU64x4(a3)
	for ; w < words; w++ {
		c := code[w]
		s0 += uint32(bits.OnesCount64(c & p0[w]))
		s1 += uint32(bits.OnesCount64(c & p1[w]))
		s2 += uint32(bits.OnesCount64(c & p2[w]))
		s3 += uint32(bits.OnesCount64(c & p3[w]))
	}
	archsimd.ClearAVXUpperBits()
	return s0 + (s1 << 1) + (s2 << 2) + (s3 << 3)
}
