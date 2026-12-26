//go:build go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64)

package trgm

// Dispatch hooks overridden in simd_arm64.go (NEON) and simd_amd64.go (AVX2)
// when GOEXPERIMENT=simd is enabled.
var (
	intersectCountImpl      = intersectSortedUint32CountScalar
	intersectIntoImpl       = intersectSortedUint32IntoScalar
	intersectIntoAppendImpl = intersectSortedUint32AppendScalar
	encodeBP128Impl         = encodeBP128BlockScalar
	decodeBP128Impl         = decodeBP128BlockScalar
)
