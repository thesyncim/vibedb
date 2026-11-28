//go:build !goexperiment.simd || !go1.27 || go1.28 || (!amd64 && !arm64)

package columnbatch

func filterInt64Dense(op CompareOp, col *Column, target int64, selOut []uint16) []uint16 {
	return filterInt64DenseScalar(op, col, target, selOut)
}

func filterFloat64Dense(op CompareOp, col *Column, target float64, selOut []uint16) []uint16 {
	return filterFloat64DenseScalar(op, col, target, selOut)
}

func sumInt64Dense(col *Column) (sum int64, count int64, overflow bool) {
	return sumInt64DenseScalar(col)
}

func minMaxInt64Dense(col *Column) (minVal, maxVal int64, count int64) {
	return minMaxInt64DenseScalar(col)
}

func sumFloat64Dense(col *Column) (sum float64, count int64) {
	return sumFloat64DenseScalar(col)
}

func hashInt64DenseSIMD(vals []int64, hashesOut []uint64) {
	hashInt64DenseScalar(vals, hashesOut)
}
