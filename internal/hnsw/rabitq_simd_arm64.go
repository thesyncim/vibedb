//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package hnsw

import (
	"math/bits"
	"simd/archsimd"
)

// rabitqDot4Impl computes sum_{k=0..3} (1<<k) * popcount(code & plane[k]) using
// NEON Uint8x16 AND + OnesCount (cnt.16b), batching up to 31 16-byte chunks
// (31*8 = 248 <= 255, zero uint8 overflow) per flushRaBitQVec4 reduction.
// Zero unsafe. Matches rabitqDot4Scalar bit-for-bit.
func rabitqDot4Impl(code, planes []uint64, words int) uint32 {
	if words < 2 || len(planes) < 4*words || len(code) < words {
		return rabitqDot4Scalar(code, planes, words)
	}
	c := code[0:words:words]
	p0 := planes[0:words:words]
	p1 := planes[words : 2*words : 2*words]
	p2 := planes[2*words : 3*words : 3*words]
	p3 := planes[3*words : 4*words : 4*words]

	if words == 2 {
		cv := archsimd.LoadUint64x2Array((*[2]uint64)(c[0:2])).ReshapeToUint8s()
		return flushRaBitQVec4(
			cv.And(archsimd.LoadUint64x2Array((*[2]uint64)(p0[0:2])).ReshapeToUint8s()).OnesCount(),
			cv.And(archsimd.LoadUint64x2Array((*[2]uint64)(p1[0:2])).ReshapeToUint8s()).OnesCount(),
			cv.And(archsimd.LoadUint64x2Array((*[2]uint64)(p2[0:2])).ReshapeToUint8s()).OnesCount(),
			cv.And(archsimd.LoadUint64x2Array((*[2]uint64)(p3[0:2])).ReshapeToUint8s()).OnesCount(),
		)
	}

	var total uint32
	w := 0
	for w+2 <= words {
		var a0, a1, a2, a3 archsimd.Uint8x16
		for steps := 0; steps < 31 && w+2 <= words; steps, w = steps+1, w+2 {
			cv := archsimd.LoadUint64x2Array((*[2]uint64)(c[w : w+2])).ReshapeToUint8s()
			a0 = a0.Add(cv.And(archsimd.LoadUint64x2Array((*[2]uint64)(p0[w : w+2])).ReshapeToUint8s()).OnesCount())
			a1 = a1.Add(cv.And(archsimd.LoadUint64x2Array((*[2]uint64)(p1[w : w+2])).ReshapeToUint8s()).OnesCount())
			a2 = a2.Add(cv.And(archsimd.LoadUint64x2Array((*[2]uint64)(p2[w : w+2])).ReshapeToUint8s()).OnesCount())
			a3 = a3.Add(cv.And(archsimd.LoadUint64x2Array((*[2]uint64)(p3[w : w+2])).ReshapeToUint8s()).OnesCount())
		}
		total += flushRaBitQVec4(a0, a1, a2, a3)
	}
	if w < words {
		cv := c[w]
		total += uint32(bits.OnesCount64(cv&p0[w]) +
			(bits.OnesCount64(cv&p1[w]) << 1) +
			(bits.OnesCount64(cv&p2[w]) << 2) +
			(bits.OnesCount64(cv&p3[w]) << 3))
	}
	return total
}
