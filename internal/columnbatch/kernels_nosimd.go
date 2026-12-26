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

func fillSeqUint16(n int, selOut []uint16) []uint16 {
	return fillSeqUint16Scalar(n, selOut)
}

func filterBitsetDense(words []uint64, rows int, invertBits bool, selOut []uint16) []uint16 {
	return filterBitsetDenseScalar(words, rows, invertBits, selOut)
}

func filterDictCodeSingleDense(col *Column, code uint32, selOut []uint16) []uint16 {
	return filterDictCodeSingleDenseScalar(col, code, selOut)
}

func filterDictCodeDualDense(col *Column, c0, c1 uint32, selOut []uint16) []uint16 {
	return filterDictCodeDualDenseScalar(col, c0, c1, selOut)
}

func filterDictCodeRangeDense(col *Column, lo, hi uint32, selOut []uint16) []uint16 {
	return filterDictCodeRangeDenseScalar(col, lo, hi, selOut)
}

func filterDictCodeIn4Dense(col *Column, c0, c1, c2, c3 uint32, selOut []uint16) []uint16 {
	return filterDictCodeIn4DenseScalar(col, c0, c1, c2, c3, selOut)
}

func sumInt64ByDictBitsetDense(codes []uint32, vals []int64, mask []uint64) (sum int64, count int64, overflow bool) {
	return sumInt64ByDictBitsetDenseScalar(codes, vals, mask)
}

func analyzeInt64StatsDense(vals []int64) (minV, maxV, deltaMin, deltaMax int64, runs int) {
	return analyzeInt64StatsDenseScalar(vals)
}

// unpackFORInt64Shuffled has no vector form here.
func unpackFORInt64Shuffled([]int64, []byte, uint64, int) int { return 0 }

func unpackFORInt64BW4(dst []int64, packed []byte, baseU uint64) {
	unpackFORInt64BW4Scalar(dst, packed, baseU)
}

func unpackFORInt64BW8(dst []int64, packed []byte, baseU uint64) {
	unpackFORInt64BW8Scalar(dst, packed, baseU)
}

func unpackFORInt64BW10(dst []int64, packed []byte, baseU uint64) {
	unpackFORInt64BW10Scalar(dst, packed, baseU)
}

func unpackFORInt64BW12(dst []int64, packed []byte, baseU uint64) {
	unpackFORInt64BW12Scalar(dst, packed, baseU)
}

func unpackFORInt64BW16(dst []int64, packed []byte, baseU uint64) {
	unpackFORInt64BW16Scalar(dst, packed, baseU)
}

func unpackFORInt64BW32(dst []int64, packed []byte, baseU uint64) {
	unpackFORInt64BW32Scalar(dst, packed, baseU)
}

func unpackUint32BW4(dst []uint32, packed []byte) {
	unpackUint32BW4Scalar(dst, packed)
}

func unpackUint32BW8(dst []uint32, packed []byte) {
	unpackUint32BW8Scalar(dst, packed)
}

func unpackUint32BW16(dst []uint32, packed []byte) {
	unpackUint32BW16Scalar(dst, packed)
}

func maxUint32Slice(vals []uint32) uint32 {
	return maxUint32SliceScalar(vals)
}
