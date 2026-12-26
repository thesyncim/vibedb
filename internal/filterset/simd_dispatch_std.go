//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package filterset

func andWordsImpl(dst, a, b []uint64) int      { return andWordsScalar(dst, a, b) }
func orWordsCommonImpl(dst, a, b []uint64) int { return orWordsCommonScalar(dst, a, b) }
func andNotCommonImpl(dst, a, ex []uint64) int { return andNotCommonScalar(dst, a, ex) }
func popcountWordsImpl(words []uint64) int     { return popcountWordsScalar(words) }
func anyNonZeroImpl(words []uint64) bool       { return anyNonZeroScalar(words) }
func equalWordsImpl(a, b []uint64) bool        { return equalWordsScalar(a, b) }
