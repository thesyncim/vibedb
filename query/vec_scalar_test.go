package query

import "github.com/thesyncim/vibekit/vecbatch"

const (
	vecAggMask  = VecAggCap - 1
	vecAggWords = VecAggCap / 64
)

func vecFilterCmpI64Sel(op VecCmpOp, col []int64, nulls []uint64, offset int, target int64, selIn, selOut []uint16) int {
	return vecbatch.FilterCmpI64Sel(op, col, nulls, offset, target, selIn, selOut)
}

func vecFilterDictEqU32Sel(col []uint32, nulls []uint64, offset int, target uint32, selIn, selOut []uint16) int {
	return vecbatch.FilterDictEqU32Sel(col, nulls, offset, target, selIn, selOut)
}

var (
	vecCompressOffsets8 [256][8]uint16
	vecCompressCount8   [256]uint8
)

func init() {
	for m := range 256 {
		k := 0
		for b := range 8 {
			if (m & (1 << b)) != 0 {
				vecCompressOffsets8[m][k] = uint16(b)
				k++
			}
		}
		vecCompressCount8[m] = uint8(k)
	}
}

func vecWordLimitMask(n, w int) uint64 {
	rem := n - (w << 6)
	if rem >= 64 {
		return ^uint64(0)
	}
	if rem <= 0 {
		return 0
	}
	return (uint64(1) << uint(rem)) - 1
}

func vecMaskWord(valid *[VecMaskWords]uint64, sel *VecSelection, w, n int) uint64 {
	m := valid[w] & vecWordLimitMask(n, w)
	if sel != nil {
		m &= sel.Mask[w]
	}
	return m
}

func vecIsNull(nulls []uint64, absRow int) bool {
	return (nulls[absRow>>6] & (uint64(1) << uint(absRow&63))) != 0
}

func vecBoolU64(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

// --- Pure scalar reference kernels (shared fallback & parity reference) ---

func vecBinOpScalar[T int64 | float64](dst, a, b []T, op func(T, T) T) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i], dst[i+1] = op(a[i], b[i]), op(a[i+1], b[i+1])
		dst[i+2], dst[i+3] = op(a[i+2], b[i+2]), op(a[i+3], b[i+3])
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
			m |= (vecBoolU64(pred(c[0], thresh)) | (vecBoolU64(pred(c[1], thresh)) << 1) |
				(vecBoolU64(pred(c[2], thresh)) << 2) | (vecBoolU64(pred(c[3], thresh)) << 3) |
				(vecBoolU64(pred(c[4], thresh)) << 4) | (vecBoolU64(pred(c[5], thresh)) << 5) |
				(vecBoolU64(pred(c[6], thresh)) << 6) | (vecBoolU64(pred(c[7], thresh)) << 7)) << uint(k)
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
		s0, s1 = s0+vals[i], s1+vals[i+1]
		s2, s3 = s2+vals[i+2], s3+vals[i+3]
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

func vecFilterInt64GTScalar(vals []int64, t int64, m *[VecMaskWords]uint64) {
	vecFilterScalar(vals, t, m, func(x, y int64) bool { return x > y })
}
func vecFilterInt64EQScalar(vals []int64, t int64, m *[VecMaskWords]uint64) {
	vecFilterScalar(vals, t, m, func(x, y int64) bool { return x == y })
}
func vecFilterInt64LTScalar(vals []int64, t int64, m *[VecMaskWords]uint64) {
	vecFilterScalar(vals, t, m, func(x, y int64) bool { return x < y })
}
func vecFilterFloat64GTScalar(vals []float64, t float64, m *[VecMaskWords]uint64) {
	vecFilterScalar(vals, t, m, func(x, y float64) bool { return x > y })
}

func vecSumInt64AllScalar(vals []int64) int64       { return vecSumAllScalar(vals) }
func vecSumFloat64AllScalar(vals []float64) float64 { return vecSumAllScalar(vals) }
