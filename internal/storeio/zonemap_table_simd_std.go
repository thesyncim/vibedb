//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package storeio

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
