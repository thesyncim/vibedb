//go:build !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package colbert

func packSigns(src []float32, dst []byte)               { packSignsScalar(src, dst) }
func tokenRange(src []float32) (float32, float32, bool) { return extendRange(src, src[0], src[0]) }
