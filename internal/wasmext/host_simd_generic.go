//go:build !nowasm && !(go1.27 && !go1.28 && goexperiment.simd && (arm64 || amd64))

package wasmext

func dotF32Bytes(a, b []byte) float32         { return dotF32BytesScalar(a, b) }
func cosineF32Bytes(a, b []byte) float32      { return cosineF32BytesScalar(a, b) }
func l2F32Bytes(a, b []byte) float32          { return l2F32BytesScalar(a, b) }
func packI64ToLE(dst []byte, src []int64)     { packI64ToLEScalar(dst, src) }
func unpackLEToI64(dst []int64, src []byte)   { unpackLEToI64Scalar(dst, src) }
func packF64ToLE(dst []byte, src []float64)   { packF64ToLEScalar(dst, src) }
func unpackLEToF64(dst []float64, src []byte) { unpackLEToF64Scalar(dst, src) }
func packF32ToLE(dst []byte, src []float32)   { packF32ToLEScalar(dst, src) }
func unpackLEToF32(dst []float32, src []byte) { unpackLEToF32Scalar(dst, src) }
