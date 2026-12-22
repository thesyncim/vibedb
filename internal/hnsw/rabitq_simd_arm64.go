//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package hnsw

import (
	"math/bits"
	"simd/archsimd"
	"unsafe"
)

// rabitqDot4Impl computes sum_{k=0..3} (1<<k) * popcount(code & plane[k]) using
// NEON hardware Uint8x16 AND + OnesCount (cnt.16b) + ReduceSum (addv.16b).
// Max sum per 16-byte chunk is 16*8 = 128 <= 255, so ReduceSum never overflows
// uint8. Matches rabitqDot4Scalar bit-for-bit.
func rabitqDot4Impl(code, planes []uint64, words int) uint32 {
	if words < 2 {
		return rabitqDot4Scalar(code, planes, words)
	}
	var t0, t1, t2, t3 uint32
	p0Base := planes[0:words]
	p1Base := planes[words : 2*words]
	p2Base := planes[2*words : 3*words]
	p3Base := planes[3*words : 4*words]
	w := 0
	for ; w+2 <= words; w += 2 {
		cv := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Pointer(&code[w])))
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Pointer(&p0Base[w])))
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Pointer(&p1Base[w])))
		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Pointer(&p2Base[w])))
		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Pointer(&p3Base[w])))
		t0 += uint32(cv.And(v0).OnesCount().ReduceSum())
		t1 += uint32(cv.And(v1).OnesCount().ReduceSum())
		t2 += uint32(cv.And(v2).OnesCount().ReduceSum())
		t3 += uint32(cv.And(v3).OnesCount().ReduceSum())
	}
	if w < words {
		c := code[w]
		t0 += uint32(bits.OnesCount64(c & p0Base[w]))
		t1 += uint32(bits.OnesCount64(c & p1Base[w]))
		t2 += uint32(bits.OnesCount64(c & p2Base[w]))
		t3 += uint32(bits.OnesCount64(c & p3Base[w]))
	}
	return t0 + (t1 << 1) + (t2 << 2) + (t3 << 3)
}
