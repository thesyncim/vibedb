//go:build go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64)

package filterset

var (
	andWordsImpl      = andWordsScalar
	orWordsCommonImpl = orWordsCommonScalar
	andNotCommonImpl  = andNotCommonScalar
	popcountWordsImpl = popcountWordsScalar
	anyNonZeroImpl    = anyNonZeroScalar
	equalWordsImpl    = equalWordsScalar
)
