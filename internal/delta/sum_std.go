//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package delta

func sumVisible(values []uint64) uint64 { return sumVisibleScalar(values) }
