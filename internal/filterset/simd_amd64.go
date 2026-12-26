//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package filterset

import (
	"math/bits"
	"simd/archsimd"
)

func init() {
	if !archsimd.X86.AVX2() {
		return
	}
	andWordsImpl = andWordsAVX2
	orWordsCommonImpl = orWordsCommonAVX2
	andNotCommonImpl = andNotCommonAVX2
	popcountWordsImpl = popcountWordsAVX2
	anyNonZeroImpl = anyNonZeroAVX2
	equalWordsImpl = equalWordsAVX2
}

func andWordsAVX2(dst, a, b []uint64) int {
	n := len(dst)
	if n < 4 {
		return andWordsScalar(dst, a, b)
	}
	a = a[:n]
	b = b[:n]
	pop := 0
	i := 0
	for ; i+4 <= n; i += 4 {
		da := (*[4]uint64)(dst[i : i+4])
		aa := (*[4]uint64)(a[i : i+4])
		ba := (*[4]uint64)(b[i : i+4])
		r := archsimd.LoadUint64x4Array(aa).And(archsimd.LoadUint64x4Array(ba))
		r.StoreArray(da)
		pop += bits.OnesCount64(da[0]) + bits.OnesCount64(da[1]) +
			bits.OnesCount64(da[2]) + bits.OnesCount64(da[3])
	}
	if i < n {
		pop += andWordsScalar(dst[i:], a[i:], b[i:])
	}
	archsimd.ClearAVXUpperBits()
	return pop
}

func orWordsCommonAVX2(dst, a, b []uint64) int {
	n := len(dst)
	if n < 4 {
		return orWordsCommonScalar(dst, a, b)
	}
	a = a[:n]
	b = b[:n]
	pop := 0
	i := 0
	for ; i+4 <= n; i += 4 {
		da := (*[4]uint64)(dst[i : i+4])
		aa := (*[4]uint64)(a[i : i+4])
		ba := (*[4]uint64)(b[i : i+4])
		r := archsimd.LoadUint64x4Array(aa).Or(archsimd.LoadUint64x4Array(ba))
		r.StoreArray(da)
		pop += bits.OnesCount64(da[0]) + bits.OnesCount64(da[1]) +
			bits.OnesCount64(da[2]) + bits.OnesCount64(da[3])
	}
	if i < n {
		pop += orWordsCommonScalar(dst[i:], a[i:], b[i:])
	}
	archsimd.ClearAVXUpperBits()
	return pop
}

func andNotCommonAVX2(dst, a, ex []uint64) int {
	n := len(dst)
	if n < 4 {
		return andNotCommonScalar(dst, a, ex)
	}
	a = a[:n]
	ex = ex[:n]
	pop := 0
	i := 0
	for ; i+4 <= n; i += 4 {
		da := (*[4]uint64)(dst[i : i+4])
		aa := (*[4]uint64)(a[i : i+4])
		ea := (*[4]uint64)(ex[i : i+4])
		r := archsimd.LoadUint64x4Array(aa).AndNot(archsimd.LoadUint64x4Array(ea))
		r.StoreArray(da)
		pop += bits.OnesCount64(da[0]) + bits.OnesCount64(da[1]) +
			bits.OnesCount64(da[2]) + bits.OnesCount64(da[3])
	}
	if i < n {
		pop += andNotCommonScalar(dst[i:], a[i:], ex[i:])
	}
	archsimd.ClearAVXUpperBits()
	return pop
}

func popcountWordsAVX2(words []uint64) int {
	n := len(words)
	if n < 8 {
		return popcountWordsScalar(words)
	}
	pop := 0
	i := 0
	for ; i+4 <= n; i += 4 {
		wa := (*[4]uint64)(words[i : i+4])
		pop += bits.OnesCount64(wa[0]) + bits.OnesCount64(wa[1]) +
			bits.OnesCount64(wa[2]) + bits.OnesCount64(wa[3])
	}
	for ; i < n; i++ {
		pop += bits.OnesCount64(words[i])
	}
	return pop
}

func anyNonZeroAVX2(words []uint64) bool {
	n := len(words)
	zero := archsimd.BroadcastUint64x4(0)
	i := 0
	for ; i+8 <= n; i += 8 {
		wa := (*[8]uint64)(words[i : i+8])
		v0 := archsimd.LoadUint64x4Array((*[4]uint64)(wa[0:4]))
		v1 := archsimd.LoadUint64x4Array((*[4]uint64)(wa[4:8]))
		if v0.Or(v1).Equal(zero).ToBits() != 0xf {
			archsimd.ClearAVXUpperBits()
			return true
		}
	}
	for ; i+4 <= n; i += 4 {
		v := archsimd.LoadUint64x4Array((*[4]uint64)(words[i : i+4]))
		if v.Equal(zero).ToBits() != 0xf {
			archsimd.ClearAVXUpperBits()
			return true
		}
	}
	archsimd.ClearAVXUpperBits()
	return anyNonZeroScalar(words[i:])
}

func equalWordsAVX2(a, b []uint64) bool {
	n := len(a)
	b = b[:n]
	zero := archsimd.BroadcastUint64x4(0)
	i := 0
	for ; i+8 <= n; i += 8 {
		aa := (*[8]uint64)(a[i : i+8])
		ba := (*[8]uint64)(b[i : i+8])
		x0 := archsimd.LoadUint64x4Array((*[4]uint64)(aa[0:4])).Xor(archsimd.LoadUint64x4Array((*[4]uint64)(ba[0:4])))
		x1 := archsimd.LoadUint64x4Array((*[4]uint64)(aa[4:8])).Xor(archsimd.LoadUint64x4Array((*[4]uint64)(ba[4:8])))
		if x0.Or(x1).Equal(zero).ToBits() != 0xf {
			archsimd.ClearAVXUpperBits()
			return false
		}
	}
	for ; i+4 <= n; i += 4 {
		x := archsimd.LoadUint64x4Array((*[4]uint64)(a[i : i+4])).Xor(archsimd.LoadUint64x4Array((*[4]uint64)(b[i : i+4])))
		if x.Equal(zero).ToBits() != 0xf {
			archsimd.ClearAVXUpperBits()
			return false
		}
	}
	archsimd.ClearAVXUpperBits()
	return equalWordsScalar(a[i:], b[i:])
}
