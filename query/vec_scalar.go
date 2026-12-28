package query

// --- Pure scalar reference kernels (shared fallback & parity reference) ---

func vecAddInt64Scalar(dst, a, b []int64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = a[i] + b[i]
		dst[i+1] = a[i+1] + b[i+1]
		dst[i+2] = a[i+2] + b[i+2]
		dst[i+3] = a[i+3] + b[i+3]
	}
	for ; i < n; i++ {
		dst[i] = a[i] + b[i]
	}
}

func vecSubInt64Scalar(dst, a, b []int64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = a[i] - b[i]
		dst[i+1] = a[i+1] - b[i+1]
		dst[i+2] = a[i+2] - b[i+2]
		dst[i+3] = a[i+3] - b[i+3]
	}
	for ; i < n; i++ {
		dst[i] = a[i] - b[i]
	}
}

func vecMulInt64Scalar(dst, a, b []int64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = a[i] * b[i]
		dst[i+1] = a[i+1] * b[i+1]
		dst[i+2] = a[i+2] * b[i+2]
		dst[i+3] = a[i+3] * b[i+3]
	}
	for ; i < n; i++ {
		dst[i] = a[i] * b[i]
	}
}

func vecAddFloat64Scalar(dst, a, b []float64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = a[i] + b[i]
		dst[i+1] = a[i+1] + b[i+1]
		dst[i+2] = a[i+2] + b[i+2]
		dst[i+3] = a[i+3] + b[i+3]
	}
	for ; i < n; i++ {
		dst[i] = a[i] + b[i]
	}
}

func vecSubFloat64Scalar(dst, a, b []float64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = a[i] - b[i]
		dst[i+1] = a[i+1] - b[i+1]
		dst[i+2] = a[i+2] - b[i+2]
		dst[i+3] = a[i+3] - b[i+3]
	}
	for ; i < n; i++ {
		dst[i] = a[i] - b[i]
	}
}

func vecMulFloat64Scalar(dst, a, b []float64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = a[i] * b[i]
		dst[i+1] = a[i+1] * b[i+1]
		dst[i+2] = a[i+2] * b[i+2]
		dst[i+3] = a[i+3] * b[i+3]
	}
	for ; i < n; i++ {
		dst[i] = a[i] * b[i]
	}
}

func vecDivFloat64Scalar(dst, a, b []float64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = a[i] / b[i]
		dst[i+1] = a[i+1] / b[i+1]
		dst[i+2] = a[i+2] / b[i+2]
		dst[i+3] = a[i+3] / b[i+3]
	}
	for ; i < n; i++ {
		dst[i] = a[i] / b[i]
	}
}

func vecFilterInt64GTScalar(vals []int64, thresh int64, mask *[VecMaskWords]uint64) {
	n := len(vals)
	fullWords := n >> 6
	for w := 0; w < fullWords; w++ {
		chunk := vals[w<<6 : (w<<6)+64]
		var m uint64
		for k := 0; k < 64; k += 8 {
			c := chunk[k : k+8]
			b := vecBoolU64(c[0] > thresh) |
				(vecBoolU64(c[1] > thresh) << 1) |
				(vecBoolU64(c[2] > thresh) << 2) |
				(vecBoolU64(c[3] > thresh) << 3) |
				(vecBoolU64(c[4] > thresh) << 4) |
				(vecBoolU64(c[5] > thresh) << 5) |
				(vecBoolU64(c[6] > thresh) << 6) |
				(vecBoolU64(c[7] > thresh) << 7)
			m |= b << uint(k)
		}
		mask[w] = m
	}
	for i := fullWords << 6; i < n; i++ {
		if vals[i] > thresh {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
}

func vecFilterInt64EQScalar(vals []int64, thresh int64, mask *[VecMaskWords]uint64) {
	n := len(vals)
	fullWords := n >> 6
	for w := 0; w < fullWords; w++ {
		chunk := vals[w<<6 : (w<<6)+64]
		var m uint64
		for k := 0; k < 64; k += 8 {
			c := chunk[k : k+8]
			b := vecBoolU64(c[0] == thresh) |
				(vecBoolU64(c[1] == thresh) << 1) |
				(vecBoolU64(c[2] == thresh) << 2) |
				(vecBoolU64(c[3] == thresh) << 3) |
				(vecBoolU64(c[4] == thresh) << 4) |
				(vecBoolU64(c[5] == thresh) << 5) |
				(vecBoolU64(c[6] == thresh) << 6) |
				(vecBoolU64(c[7] == thresh) << 7)
			m |= b << uint(k)
		}
		mask[w] = m
	}
	for i := fullWords << 6; i < n; i++ {
		if vals[i] == thresh {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
}

func vecFilterInt64LTScalar(vals []int64, thresh int64, mask *[VecMaskWords]uint64) {
	n := len(vals)
	fullWords := n >> 6
	for w := 0; w < fullWords; w++ {
		chunk := vals[w<<6 : (w<<6)+64]
		var m uint64
		for k := 0; k < 64; k += 8 {
			c := chunk[k : k+8]
			b := vecBoolU64(c[0] < thresh) |
				(vecBoolU64(c[1] < thresh) << 1) |
				(vecBoolU64(c[2] < thresh) << 2) |
				(vecBoolU64(c[3] < thresh) << 3) |
				(vecBoolU64(c[4] < thresh) << 4) |
				(vecBoolU64(c[5] < thresh) << 5) |
				(vecBoolU64(c[6] < thresh) << 6) |
				(vecBoolU64(c[7] < thresh) << 7)
			m |= b << uint(k)
		}
		mask[w] = m
	}
	for i := fullWords << 6; i < n; i++ {
		if vals[i] < thresh {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
}

func vecFilterFloat64GTScalar(vals []float64, thresh float64, mask *[VecMaskWords]uint64) {
	n := len(vals)
	fullWords := n >> 6
	for w := 0; w < fullWords; w++ {
		chunk := vals[w<<6 : (w<<6)+64]
		var m uint64
		for k := 0; k < 64; k += 8 {
			c := chunk[k : k+8]
			b := vecBoolU64(c[0] > thresh) |
				(vecBoolU64(c[1] > thresh) << 1) |
				(vecBoolU64(c[2] > thresh) << 2) |
				(vecBoolU64(c[3] > thresh) << 3) |
				(vecBoolU64(c[4] > thresh) << 4) |
				(vecBoolU64(c[5] > thresh) << 5) |
				(vecBoolU64(c[6] > thresh) << 6) |
				(vecBoolU64(c[7] > thresh) << 7)
			m |= b << uint(k)
		}
		mask[w] = m
	}
	for i := fullWords << 6; i < n; i++ {
		if vals[i] > thresh {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
}

func vecSumInt64AllScalar(vals []int64) int64 {
	n := len(vals)
	var s0, s1, s2, s3 int64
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

func vecSumFloat64AllScalar(vals []float64) float64 {
	n := len(vals)
	var s0, s1, s2, s3 float64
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
