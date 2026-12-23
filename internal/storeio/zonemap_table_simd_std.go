//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package storeio

import "math/bits"

var (
	vzmFilterIntRangeImpl   = vzmFilterIntRangeScalar
	vzmFilterIntEqImpl      = vzmFilterIntEqScalar
	vzmFilterIntInImpl      = vzmFilterIntInScalar
	vzmFilterBytesEqImpl    = vzmFilterBytesEqScalar
	vzmFilterBytesRangeImpl = vzmFilterBytesRangeScalar
	vzmFilterBytesInImpl    = vzmFilterBytesInScalar
	vzmFilterIsNullImpl     = vzmFilterIsNullScalar
	vzmFilterNotNullImpl    = vzmFilterNotNullScalar
)

func bitsTrailingZeros64(x uint64) int { return bits.TrailingZeros64(x) }
