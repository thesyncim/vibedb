//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package bitmap

import "simd/archsimd"

func andAny(dst, src *[ChunkWords]uint64) bool {
	// Keep two independent reductions while writing the intersection.
	var a, b archsimd.Uint64x2
	for i := 0; i < ChunkWords; i += 8 {
		x0 := archsimd.LoadUint64x2(dst[i:]).And(archsimd.LoadUint64x2(src[i:]))
		x0.Store(dst[i:])
		a = a.Or(x0)
		x1 := archsimd.LoadUint64x2(dst[i+2:]).And(archsimd.LoadUint64x2(src[i+2:]))
		x1.Store(dst[i+2:])
		b = b.Or(x1)
		x2 := archsimd.LoadUint64x2(dst[i+4:]).And(archsimd.LoadUint64x2(src[i+4:]))
		x2.Store(dst[i+4:])
		a = a.Or(x2)
		x3 := archsimd.LoadUint64x2(dst[i+6:]).And(archsimd.LoadUint64x2(src[i+6:]))
		x3.Store(dst[i+6:])
		b = b.Or(x3)
	}
	var lanes [2]uint64
	a.Or(b).Store(lanes[:])
	return lanes[0]|lanes[1] != 0
}

func andNot(dst, src *[ChunkWords]uint64) {
	for i := 0; i < ChunkWords; i += 8 {
		x0 := archsimd.LoadUint64x2(dst[i:]).AndNot(archsimd.LoadUint64x2(src[i:]))
		x0.Store(dst[i:])
		x1 := archsimd.LoadUint64x2(dst[i+2:]).AndNot(archsimd.LoadUint64x2(src[i+2:]))
		x1.Store(dst[i+2:])
		x2 := archsimd.LoadUint64x2(dst[i+4:]).AndNot(archsimd.LoadUint64x2(src[i+4:]))
		x2.Store(dst[i+4:])
		x3 := archsimd.LoadUint64x2(dst[i+6:]).AndNot(archsimd.LoadUint64x2(src[i+6:]))
		x3.Store(dst[i+6:])
	}
}

func orWords(dst, src []uint64) {
	i := 0
	for ; i <= len(dst)-4; i += 4 {
		x0 := archsimd.LoadUint64x2(dst[i:]).Or(archsimd.LoadUint64x2(src[i:]))
		x0.Store(dst[i:])
		x1 := archsimd.LoadUint64x2(dst[i+2:]).Or(archsimd.LoadUint64x2(src[i+2:]))
		x1.Store(dst[i+2:])
	}
	orWordsScalar(dst[i:], src[i:])
}
