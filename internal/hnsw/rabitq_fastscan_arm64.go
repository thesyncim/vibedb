//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package hnsw

import (
	"math/bits"
	"simd/archsimd"
	"unsafe"
)

// rabitqFastScan4Impl scores 4 contiguous RaBitQ code vectors simultaneously,
// loading each query bit-plane vector ONCE per 128 dimensions (4x fewer query
// loads than single-vector scoring) with overflow-free NEON hardware
// AND + OnesCount (cnt.16b) + ReduceSum (addv.16b). Matches scalar bit-for-bit.
func rabitqFastScan4Impl(codes4, planes []uint64, words int, out *[4]uint32) {
	if words < 2 {
		rabitqFastScan4Scalar(codes4, planes, words, out)
		return
	}
	var t [4][4]uint32 // [vec][plane]
	p0Base := planes[0:words]
	p1Base := planes[words : 2*words]
	p2Base := planes[2*words : 3*words]
	p3Base := planes[3*words : 4*words]
	c0 := codes4[0:words]
	c1 := codes4[words : 2*words]
	c2 := codes4[2*words : 3*words]
	c3 := codes4[3*words : 4*words]
	w := 0
	for ; w+2 <= words; w += 2 {
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Pointer(&p0Base[w])))
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Pointer(&p1Base[w])))
		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Pointer(&p2Base[w])))
		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Pointer(&p3Base[w])))

		d0 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Pointer(&c0[w])))
		t[0][0] += uint32(d0.And(v0).OnesCount().ReduceSum())
		t[0][1] += uint32(d0.And(v1).OnesCount().ReduceSum())
		t[0][2] += uint32(d0.And(v2).OnesCount().ReduceSum())
		t[0][3] += uint32(d0.And(v3).OnesCount().ReduceSum())

		d1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Pointer(&c1[w])))
		t[1][0] += uint32(d1.And(v0).OnesCount().ReduceSum())
		t[1][1] += uint32(d1.And(v1).OnesCount().ReduceSum())
		t[1][2] += uint32(d1.And(v2).OnesCount().ReduceSum())
		t[1][3] += uint32(d1.And(v3).OnesCount().ReduceSum())

		d2 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Pointer(&c2[w])))
		t[2][0] += uint32(d2.And(v0).OnesCount().ReduceSum())
		t[2][1] += uint32(d2.And(v1).OnesCount().ReduceSum())
		t[2][2] += uint32(d2.And(v2).OnesCount().ReduceSum())
		t[2][3] += uint32(d2.And(v3).OnesCount().ReduceSum())

		d3 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Pointer(&c3[w])))
		t[3][0] += uint32(d3.And(v0).OnesCount().ReduceSum())
		t[3][1] += uint32(d3.And(v1).OnesCount().ReduceSum())
		t[3][2] += uint32(d3.And(v2).OnesCount().ReduceSum())
		t[3][3] += uint32(d3.And(v3).OnesCount().ReduceSum())
	}
	if w < words {
		q0, q1, q2, q3 := p0Base[w], p1Base[w], p2Base[w], p3Base[w]
		for j, cv := range [4]uint64{c0[w], c1[w], c2[w], c3[w]} {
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
