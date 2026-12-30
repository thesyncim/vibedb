package query

import "math/bits"

// Package-internal helpers retained for top-k test implementations.
func tkCmpNullableInt64(av int64, aNull bool, bv int64, bNull bool, desc, nullsFirst bool) int {
	if aNull || bNull {
		if aNull && bNull {
			return 0
		}
		if aNull == nullsFirst {
			return -1
		}
		return 1
	}
	if av == bv {
		return 0
	}
	if (av < bv) != desc {
		return -1
	}
	return 1
}

func tkHash64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func tkHashPair(a, b uint64) uint64 {
	return tkHash64(b ^ (tkHash64(a) * 0x9e3779b97f4a7c15))
}

func tkNextPow2(n int) int {
	if n < 16 {
		return 16
	}
	return 1 << bits.Len(uint(n-1))
}

func tkBitIsSet(bm []uint64, row uint32) bool {
	w := int(row >> 6)
	return w < len(bm) && (bm[w]&(uint64(1)<<(row&63))) != 0
}

func tkHeapSort[T any](h []T, better func(a, b T) bool) {
	for i := len(h)/2 - 1; i >= 0; i-- {
		TopKSiftDown(h, i, better)
	}
	for end := len(h) - 1; end > 0; end-- {
		h[0], h[end] = h[end], h[0]
		TopKSiftDown(h[:end], 0, better)
	}
}
