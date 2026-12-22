//go:build !go1.27 || go1.28 || !goexperiment.simd || (!arm64 && !amd64)

package storeio

var alpInt64ToFloat64Impl = alpInt64ToFloat64Scalar
