//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package filterset

import "simd/archsimd"

func init() {
	andWordsImpl = andWordsNEON
	orWordsCommonImpl = orWordsCommonNEON
	andNotCommonImpl = andNotCommonNEON
	popcountWordsImpl = popcountWordsNEON
	anyNonZeroImpl = anyNonZeroNEON
	equalWordsImpl = equalWordsNEON
}

// flushCounts16 sums 16-lane byte counts (each lane <= 240, total <= 3840)
// without overflow using a single widen-add and hardware UADDLV reduction.
func flushCounts16(acc8 archsimd.Uint8x16) int {
	lo := acc8.ExtendLo8ToUint16()
	hi := acc8.HiToLo().ExtendLo8ToUint16()
	return int(lo.Add(hi).ReduceSum())
}

func andWordsNEON(dst, a, b []uint64) int {
	n := len(dst)
	if n < 8 {
		return andWordsScalar(dst, a, b)
	}
	a = a[:n]
	b = b[:n]
	pop := 0
	i := 0
	for ; i+32 <= n; i += 32 {
		da := (*[32]uint64)(dst[i : i+32])
		aa := (*[32]uint64)(a[i : i+32])
		ba := (*[32]uint64)(b[i : i+32])
		var acc archsimd.Uint8x16
		for k := 0; k < 32; k += 4 {
			r0 := archsimd.LoadUint64x2Array((*[2]uint64)(aa[k : k+2])).And(archsimd.LoadUint64x2Array((*[2]uint64)(ba[k : k+2])))
			r1 := archsimd.LoadUint64x2Array((*[2]uint64)(aa[k+2 : k+4])).And(archsimd.LoadUint64x2Array((*[2]uint64)(ba[k+2 : k+4])))
			r0.StoreArray((*[2]uint64)(da[k : k+2]))
			r1.StoreArray((*[2]uint64)(da[k+2 : k+4]))
			acc = acc.Add(r0.ReshapeToUint8s().OnesCount()).Add(r1.ReshapeToUint8s().OnesCount())
		}
		pop += flushCounts16(acc)
	}
	if i+2 <= n {
		var acc archsimd.Uint8x16
		for ; i+2 <= n; i += 2 {
			r := archsimd.LoadUint64x2Array((*[2]uint64)(a[i : i+2])).And(archsimd.LoadUint64x2Array((*[2]uint64)(b[i : i+2])))
			r.StoreArray((*[2]uint64)(dst[i : i+2]))
			acc = acc.Add(r.ReshapeToUint8s().OnesCount())
		}
		pop += flushCounts16(acc)
	}
	if i < n {
		pop += andWordsScalar(dst[i:], a[i:], b[i:])
	}
	return pop
}

func orWordsCommonNEON(dst, a, b []uint64) int {
	n := len(dst)
	if n < 8 {
		return orWordsCommonScalar(dst, a, b)
	}
	a = a[:n]
	b = b[:n]
	pop := 0
	i := 0
	for ; i+32 <= n; i += 32 {
		da := (*[32]uint64)(dst[i : i+32])
		aa := (*[32]uint64)(a[i : i+32])
		ba := (*[32]uint64)(b[i : i+32])
		var acc archsimd.Uint8x16
		for k := 0; k < 32; k += 4 {
			r0 := archsimd.LoadUint64x2Array((*[2]uint64)(aa[k : k+2])).Or(archsimd.LoadUint64x2Array((*[2]uint64)(ba[k : k+2])))
			r1 := archsimd.LoadUint64x2Array((*[2]uint64)(aa[k+2 : k+4])).Or(archsimd.LoadUint64x2Array((*[2]uint64)(ba[k+2 : k+4])))
			r0.StoreArray((*[2]uint64)(da[k : k+2]))
			r1.StoreArray((*[2]uint64)(da[k+2 : k+4]))
			acc = acc.Add(r0.ReshapeToUint8s().OnesCount()).Add(r1.ReshapeToUint8s().OnesCount())
		}
		pop += flushCounts16(acc)
	}
	if i+2 <= n {
		var acc archsimd.Uint8x16
		for ; i+2 <= n; i += 2 {
			r := archsimd.LoadUint64x2Array((*[2]uint64)(a[i : i+2])).Or(archsimd.LoadUint64x2Array((*[2]uint64)(b[i : i+2])))
			r.StoreArray((*[2]uint64)(dst[i : i+2]))
			acc = acc.Add(r.ReshapeToUint8s().OnesCount())
		}
		pop += flushCounts16(acc)
	}
	if i < n {
		pop += orWordsCommonScalar(dst[i:], a[i:], b[i:])
	}
	return pop
}

func andNotCommonNEON(dst, a, ex []uint64) int {
	n := len(dst)
	if n < 8 {
		return andNotCommonScalar(dst, a, ex)
	}
	a = a[:n]
	ex = ex[:n]
	pop := 0
	i := 0
	for ; i+32 <= n; i += 32 {
		da := (*[32]uint64)(dst[i : i+32])
		aa := (*[32]uint64)(a[i : i+32])
		ea := (*[32]uint64)(ex[i : i+32])
		var acc archsimd.Uint8x16
		for k := 0; k < 32; k += 4 {
			r0 := archsimd.LoadUint64x2Array((*[2]uint64)(aa[k : k+2])).AndNot(archsimd.LoadUint64x2Array((*[2]uint64)(ea[k : k+2])))
			r1 := archsimd.LoadUint64x2Array((*[2]uint64)(aa[k+2 : k+4])).AndNot(archsimd.LoadUint64x2Array((*[2]uint64)(ea[k+2 : k+4])))
			r0.StoreArray((*[2]uint64)(da[k : k+2]))
			r1.StoreArray((*[2]uint64)(da[k+2 : k+4]))
			acc = acc.Add(r0.ReshapeToUint8s().OnesCount()).Add(r1.ReshapeToUint8s().OnesCount())
		}
		pop += flushCounts16(acc)
	}
	if i+2 <= n {
		var acc archsimd.Uint8x16
		for ; i+2 <= n; i += 2 {
			r := archsimd.LoadUint64x2Array((*[2]uint64)(a[i : i+2])).AndNot(archsimd.LoadUint64x2Array((*[2]uint64)(ex[i : i+2])))
			r.StoreArray((*[2]uint64)(dst[i : i+2]))
			acc = acc.Add(r.ReshapeToUint8s().OnesCount())
		}
		pop += flushCounts16(acc)
	}
	if i < n {
		pop += andNotCommonScalar(dst[i:], a[i:], ex[i:])
	}
	return pop
}

func popcountWordsNEON(words []uint64) int {
	n := len(words)
	if n < 8 {
		return popcountWordsScalar(words)
	}
	pop := 0
	i := 0
	for ; i+32 <= n; i += 32 {
		wa := (*[32]uint64)(words[i : i+32])
		var acc archsimd.Uint8x16
		for k := 0; k < 32; k += 4 {
			v0 := archsimd.LoadUint64x2Array((*[2]uint64)(wa[k : k+2])).ReshapeToUint8s().OnesCount()
			v1 := archsimd.LoadUint64x2Array((*[2]uint64)(wa[k+2 : k+4])).ReshapeToUint8s().OnesCount()
			acc = acc.Add(v0).Add(v1)
		}
		pop += flushCounts16(acc)
	}
	if i+2 <= n {
		var acc archsimd.Uint8x16
		for ; i+2 <= n; i += 2 {
			v := archsimd.LoadUint64x2Array((*[2]uint64)(words[i : i+2])).ReshapeToUint8s().OnesCount()
			acc = acc.Add(v)
		}
		pop += flushCounts16(acc)
	}
	if i < n {
		pop += popcountWordsScalar(words[i:])
	}
	return pop
}

func anyNonZeroNEON(words []uint64) bool {
	n := len(words)
	i := 0
	for ; i+8 <= n; i += 8 {
		wa := (*[8]uint64)(words[i : i+8])
		v0 := archsimd.LoadUint64x2Array((*[2]uint64)(wa[0:2]))
		v1 := archsimd.LoadUint64x2Array((*[2]uint64)(wa[2:4]))
		v2 := archsimd.LoadUint64x2Array((*[2]uint64)(wa[4:6]))
		v3 := archsimd.LoadUint64x2Array((*[2]uint64)(wa[6:8]))
		acc := v0.Or(v1).Or(v2.Or(v3))
		if (acc.GetElem(0) | acc.GetElem(1)) != 0 {
			return true
		}
	}
	for ; i+2 <= n; i += 2 {
		v := archsimd.LoadUint64x2Array((*[2]uint64)(words[i : i+2]))
		if (v.GetElem(0) | v.GetElem(1)) != 0 {
			return true
		}
	}
	if i < n {
		return words[i] != 0
	}
	return false
}

func equalWordsNEON(a, b []uint64) bool {
	n := len(a)
	b = b[:n]
	i := 0
	for ; i+16 <= n; i += 16 {
		aa := (*[16]uint64)(a[i : i+16])
		ba := (*[16]uint64)(b[i : i+16])
		x0 := archsimd.LoadUint64x2Array((*[2]uint64)(aa[0:2])).Xor(archsimd.LoadUint64x2Array((*[2]uint64)(ba[0:2])))
		x1 := archsimd.LoadUint64x2Array((*[2]uint64)(aa[2:4])).Xor(archsimd.LoadUint64x2Array((*[2]uint64)(ba[2:4])))
		x2 := archsimd.LoadUint64x2Array((*[2]uint64)(aa[4:6])).Xor(archsimd.LoadUint64x2Array((*[2]uint64)(ba[4:6])))
		x3 := archsimd.LoadUint64x2Array((*[2]uint64)(aa[6:8])).Xor(archsimd.LoadUint64x2Array((*[2]uint64)(ba[6:8])))
		x4 := archsimd.LoadUint64x2Array((*[2]uint64)(aa[8:10])).Xor(archsimd.LoadUint64x2Array((*[2]uint64)(ba[8:10])))
		x5 := archsimd.LoadUint64x2Array((*[2]uint64)(aa[10:12])).Xor(archsimd.LoadUint64x2Array((*[2]uint64)(ba[10:12])))
		x6 := archsimd.LoadUint64x2Array((*[2]uint64)(aa[12:14])).Xor(archsimd.LoadUint64x2Array((*[2]uint64)(ba[12:14])))
		x7 := archsimd.LoadUint64x2Array((*[2]uint64)(aa[14:16])).Xor(archsimd.LoadUint64x2Array((*[2]uint64)(ba[14:16])))
		acc := x0.Or(x1).Or(x2.Or(x3)).Or(x4.Or(x5).Or(x6.Or(x7)))
		if (acc.GetElem(0) | acc.GetElem(1)) != 0 {
			return false
		}
	}
	for ; i+2 <= n; i += 2 {
		x := archsimd.LoadUint64x2Array((*[2]uint64)(a[i : i+2])).Xor(archsimd.LoadUint64x2Array((*[2]uint64)(b[i : i+2])))
		if (x.GetElem(0) | x.GetElem(1)) != 0 {
			return false
		}
	}
	if i < n {
		return a[i] == b[i]
	}
	return true
}
