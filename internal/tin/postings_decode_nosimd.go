//go:build !(go1.27 && !go1.28 && goexperiment.simd && (amd64 || arm64))

package tin

// prefixSumDocIDs writes dst[0] = first and dst[k] = dst[k-1] + DocID(deltas[k-1])
// for k = 1..len(deltas). Scalar fallback for non-SIMD builds.
func prefixSumDocIDs(first DocID, deltas []uint32, dst []DocID) {
	prefixSumDocIDsScalar(first, deltas, dst)
}

// u32ToF64 converts len(src) uint32 values into dst[:len(src)].
// Scalar fallback for non-SIMD builds.
func u32ToF64(src []uint32, dst []float64) {
	u32ToF64Scalar(src, dst)
}

func u32ToF64Plus1(src []uint32, dst []float64) {
	u32ToF64Plus1Scalar(src, dst)
}

func addOneU32(dst []uint32) {
	addOneU32Scalar(dst)
}

func unpackBlock8Wide(src []uint32, n int, dst []uint32) {
	i, wi := 0, 0
	for ; i+4 <= n; i += 4 {
		v := src[wi]
		wi++
		d := dst[i : i+4]
		d[0] = v & 0xFF
		d[1] = (v >> 8) & 0xFF
		d[2] = (v >> 16) & 0xFF
		d[3] = v >> 24
	}
	if i < n {
		v := src[wi]
		for ; i < n; i++ {
			dst[i] = v & 0xFF
			v >>= 8
		}
	}
}

func unpackBlock16Wide(src []uint32, n int, dst []uint32) {
	i, wi := 0, 0
	for ; i+2 <= n; i += 2 {
		v := src[wi]
		wi++
		dst[i] = v & 0xFFFF
		dst[i+1] = v >> 16
	}
	if i < n {
		dst[i] = src[wi] & 0xFFFF
	}
}
