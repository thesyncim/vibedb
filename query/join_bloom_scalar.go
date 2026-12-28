//go:build !goexperiment.simd || (!amd64 && !arm64)

package query

func (block *joinBloomBlock) insert(low uint32) {
	block.insertScalar(low)
}

func joinBloomInsertBatch(blocks []joinBloomBlock, mask uint32, hashes []uint64) {
	joinBloomInsertBatchScalar(blocks, mask, hashes)
}

func joinBloomTestBatch(blocks []joinBloomBlock, mask uint32, hashes []uint64, admitted []bool) int {
	return joinBloomTestBatchScalar(blocks, mask, hashes, admitted)
}

func joinBloomTestSelectBatch(blocks []joinBloomBlock, mask uint32, hashes []uint64, dst []uint32) int {
	return joinBloomTestSelectBatchScalar(blocks, mask, hashes, dst)
}
