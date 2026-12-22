//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package hnsw

import "math/bits"

// rabitqDot4Impl uses 4-way unrolled bits.OnesCount64 (compiles to hardware
// POPCNT on amd64), matching rabitqDot4Scalar bit-for-bit.
func rabitqDot4Impl(code, planes []uint64, words int) uint32 {
	var s0, s1, s2, s3 int
	p0 := planes[0:words]
	p1 := planes[words : 2*words]
	p2 := planes[2*words : 3*words]
	p3 := planes[3*words : 4*words]
	for w := range words {
		c := code[w]
		s0 += bits.OnesCount64(c & p0[w])
		s1 += bits.OnesCount64(c & p1[w])
		s2 += bits.OnesCount64(c & p2[w])
		s3 += bits.OnesCount64(c & p3[w])
	}
	return uint32(s0 + (s1 << 1) + (s2 << 2) + (s3 << 3))
}
