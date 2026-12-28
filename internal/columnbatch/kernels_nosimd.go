//go:build !goexperiment.simd || !go1.27 || go1.28 || (!amd64 && !arm64)

package columnbatch

func (col *Column) filterInt64Dense(op CompareOp, target int64, selOut []uint16) []uint16 {
	return col.filterInt64DenseScalar(op, target, selOut)
}

func (col *Column) filterFloat64Dense(op CompareOp, target float64, selOut []uint16) []uint16 {
	return col.filterFloat64DenseScalar(op, target, selOut)
}

func (col *Column) sumInt64Dense() (sum int64, count int64, overflow bool) {
	return col.sumInt64DenseScalar()
}

func (col *Column) minMaxInt64Dense() (minVal, maxVal int64, count int64) {
	return col.minMaxInt64DenseScalar()
}

func (col *Column) sumFloat64Dense() (sum float64, count int64) {
	return col.sumFloat64DenseScalar()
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

func (col *Column) filterDictCodeSingleDense(code uint32, selOut []uint16) []uint16 {
	return col.filterDictCodeSingleDenseScalar(code, selOut)
}

func (col *Column) filterDictCodeDualDense(c0, c1 uint32, selOut []uint16) []uint16 {
	return col.filterDictCodeDualDenseScalar(c0, c1, selOut)
}

func (col *Column) filterDictCodeRangeDense(lo, hi uint32, selOut []uint16) []uint16 {
	return col.filterDictCodeRangeDenseScalar(lo, hi, selOut)
}

func (col *Column) filterDictCodeIn4Dense(c0, c1, c2, c3 uint32, selOut []uint16) []uint16 {
	return col.filterDictCodeIn4DenseScalar(c0, c1, c2, c3, selOut)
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
