package filterset

import "math/bits"

var (
	andWordsImpl      = andWordsScalar
	orWordsCommonImpl = orWordsCommonScalar
	andNotCommonImpl  = andNotCommonScalar
	popcountWordsImpl = popcountWordsScalar
	anyNonZeroImpl    = anyNonZeroScalar
	equalWordsImpl    = equalWordsScalar
)

func andWordsScalar(dst, a, b []uint64) int {
	pop := 0
	for i := range dst {
		w := a[i] & b[i]
		dst[i] = w
		pop += bits.OnesCount64(w)
	}
	return pop
}

func orWordsCommonScalar(dst, a, b []uint64) int {
	pop := 0
	for i := range dst {
		w := a[i] | b[i]
		dst[i] = w
		pop += bits.OnesCount64(w)
	}
	return pop
}

func andNotCommonScalar(dst, a, ex []uint64) int {
	pop := 0
	for i := range dst {
		w := a[i] &^ ex[i]
		dst[i] = w
		pop += bits.OnesCount64(w)
	}
	return pop
}

func popcountWordsScalar(words []uint64) int {
	n := 0
	for _, w := range words {
		n += bits.OnesCount64(w)
	}
	return n
}

func anyNonZeroScalar(words []uint64) bool {
	i := 0
	n := len(words)
	for ; i+4 <= n; i += 4 {
		if (words[i] | words[i+1] | words[i+2] | words[i+3]) != 0 {
			return true
		}
	}
	for ; i < n; i++ {
		if words[i] != 0 {
			return true
		}
	}
	return false
}

func equalWordsScalar(a, b []uint64) bool {
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
