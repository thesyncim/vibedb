//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package query

var (
	vecAddInt64Impl        = vecAddInt64Scalar
	vecSubInt64Impl        = vecSubInt64Scalar
	vecAddFloat64Impl      = vecAddFloat64Scalar
	vecSubFloat64Impl      = vecSubFloat64Scalar
	vecMulFloat64Impl      = vecMulFloat64Scalar
	vecDivFloat64Impl      = vecDivFloat64Scalar
	vecFilterInt64GTImpl   = vecFilterInt64GTScalar
	vecFilterInt64EQImpl   = vecFilterInt64EQScalar
	vecFilterInt64LTImpl   = vecFilterInt64LTScalar
	vecFilterFloat64GTImpl = vecFilterFloat64GTScalar
	vecSumInt64AllImpl     = vecSumInt64AllScalar
	vecSumFloat64AllImpl   = vecSumFloat64AllScalar
)
