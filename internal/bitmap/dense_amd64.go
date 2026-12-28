//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package bitmap

import "simd/archsimd"

func andAny(dst, src *[ChunkWords]uint64) bool {
	if !archsimd.X86.AVX2() {
		return andAnyScalar(dst, src)
	}
	// Keep two independent reductions while writing the intersection.
	var a, b archsimd.Uint64x4
	for i := 0; i < ChunkWords; i += 16 {
		x0 := archsimd.LoadUint64x4(dst[i:]).And(archsimd.LoadUint64x4(src[i:]))
		x0.Store(dst[i:])
		a = a.Or(x0)
		x1 := archsimd.LoadUint64x4(dst[i+4:]).And(archsimd.LoadUint64x4(src[i+4:]))
		x1.Store(dst[i+4:])
		b = b.Or(x1)
		x2 := archsimd.LoadUint64x4(dst[i+8:]).And(archsimd.LoadUint64x4(src[i+8:]))
		x2.Store(dst[i+8:])
		a = a.Or(x2)
		x3 := archsimd.LoadUint64x4(dst[i+12:]).And(archsimd.LoadUint64x4(src[i+12:]))
		x3.Store(dst[i+12:])
		b = b.Or(x3)
	}
	var lanes [4]uint64
	a.Or(b).Store(lanes[:])
	archsimd.ClearAVXUpperBits()
	return lanes[0]|lanes[1]|lanes[2]|lanes[3] != 0
}

func andNot(dst, src *[ChunkWords]uint64) {
	if !archsimd.X86.AVX2() {
		andNotScalar(dst, src)
		return
	}
	for i := 0; i < ChunkWords; i += 16 {
		x0 := archsimd.LoadUint64x4(dst[i:]).AndNot(archsimd.LoadUint64x4(src[i:]))
		x0.Store(dst[i:])
		x1 := archsimd.LoadUint64x4(dst[i+4:]).AndNot(archsimd.LoadUint64x4(src[i+4:]))
		x1.Store(dst[i+4:])
		x2 := archsimd.LoadUint64x4(dst[i+8:]).AndNot(archsimd.LoadUint64x4(src[i+8:]))
		x2.Store(dst[i+8:])
		x3 := archsimd.LoadUint64x4(dst[i+12:]).AndNot(archsimd.LoadUint64x4(src[i+12:]))
		x3.Store(dst[i+12:])
	}
	archsimd.ClearAVXUpperBits()
}

func orWords(dst, src []uint64) {
	if !archsimd.X86.AVX2() {
		orWordsScalar(dst, src)
		return
	}
	i := 0
	for ; i <= len(dst)-8; i += 8 {
		x0 := archsimd.LoadUint64x4(dst[i:]).Or(archsimd.LoadUint64x4(src[i:]))
		x0.Store(dst[i:])
		x1 := archsimd.LoadUint64x4(dst[i+4:]).Or(archsimd.LoadUint64x4(src[i+4:]))
		x1.Store(dst[i+4:])
	}
	archsimd.ClearAVXUpperBits()
	orWordsScalar(dst[i:], src[i:])
}
