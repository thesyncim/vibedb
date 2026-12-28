package query

// --- Pure scalar reference kernels (shared fallback & parity reference) ---

func vecBinOpScalar[T int64 | float64](dst, a, b []T, op func(T, T) T) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = op(a[i], b[i])
		dst[i+1] = op(a[i+1], b[i+1])
		dst[i+2] = op(a[i+2], b[i+2])
		dst[i+3] = op(a[i+3], b[i+3])
	}
	for ; i < n; i++ {
		dst[i] = op(a[i], b[i])
	}
}

func vecFilterScalar[T int64 | float64](vals []T, thresh T, mask *[VecMaskWords]uint64, pred func(T, T) bool) {
	n := len(vals)
	fullWords := n >> 6
	for w := range fullWords {
		chunk := vals[w<<6 : (w<<6)+64]
		var m uint64
		for k := 0; k < 64; k += 8 {
			c := chunk[k : k+8]
			b := vecBoolU64(pred(c[0], thresh)) |
				(vecBoolU64(pred(c[1], thresh)) << 1) |
				(vecBoolU64(pred(c[2], thresh)) << 2) |
				(vecBoolU64(pred(c[3], thresh)) << 3) |
				(vecBoolU64(pred(c[4], thresh)) << 4) |
				(vecBoolU64(pred(c[5], thresh)) << 5) |
				(vecBoolU64(pred(c[6], thresh)) << 6) |
				(vecBoolU64(pred(c[7], thresh)) << 7)
			m |= b << uint(k)
		}
		mask[w] = m
	}
	for i := fullWords << 6; i < n; i++ {
		if pred(vals[i], thresh) {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
}

func vecSumAllScalar[T int64 | float64](vals []T) T {
	n := len(vals)
	var s0, s1, s2, s3 T
	i := 0
	for ; i+4 <= n; i += 4 {
		s0 += vals[i]
		s1 += vals[i+1]
		s2 += vals[i+2]
		s3 += vals[i+3]
	}
	s := (s0 + s1) + (s2 + s3)
	for ; i < n; i++ {
		s += vals[i]
	}
	return s
}

func vecAddInt64Scalar(dst, a, b []int64) {
	vecBinOpScalar(dst, a, b, func(x, y int64) int64 { return x + y })
}
func vecSubInt64Scalar(dst, a, b []int64) {
	vecBinOpScalar(dst, a, b, func(x, y int64) int64 { return x - y })
}
func vecMulInt64Scalar(dst, a, b []int64) {
	vecBinOpScalar(dst, a, b, func(x, y int64) int64 { return x * y })
}
func vecAddFloat64Scalar(dst, a, b []float64) {
	vecBinOpScalar(dst, a, b, func(x, y float64) float64 { return x + y })
}
func vecSubFloat64Scalar(dst, a, b []float64) {
	vecBinOpScalar(dst, a, b, func(x, y float64) float64 { return x - y })
}
func vecMulFloat64Scalar(dst, a, b []float64) {
	vecBinOpScalar(dst, a, b, func(x, y float64) float64 { return x * y })
}
func vecDivFloat64Scalar(dst, a, b []float64) {
	vecBinOpScalar(dst, a, b, func(x, y float64) float64 { return x / y })
}

func vecFilterInt64GTScalar(vals []int64, thresh int64, mask *[VecMaskWords]uint64) {
	vecFilterScalar(vals, thresh, mask, func(x, y int64) bool { return x > y })
}
func vecFilterInt64EQScalar(vals []int64, thresh int64, mask *[VecMaskWords]uint64) {
	vecFilterScalar(vals, thresh, mask, func(x, y int64) bool { return x == y })
}
func vecFilterInt64LTScalar(vals []int64, thresh int64, mask *[VecMaskWords]uint64) {
	vecFilterScalar(vals, thresh, mask, func(x, y int64) bool { return x < y })
}
func vecFilterFloat64GTScalar(vals []float64, thresh float64, mask *[VecMaskWords]uint64) {
	vecFilterScalar(vals, thresh, mask, func(x, y float64) bool { return x > y })
}

func vecSumInt64AllScalar(vals []int64) int64       { return vecSumAllScalar(vals) }
func vecSumFloat64AllScalar(vals []float64) float64 { return vecSumAllScalar(vals) }
