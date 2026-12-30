package query

import "github.com/thesyncim/vibekit/vecbatch"

const (
	VecBatchSize   = vecbatch.VecBatchSize
	VecMaskWords   = vecbatch.VecMaskWords
	VecStrMaxBytes = vecbatch.VecStrMaxBytes
	VecAggCap      = vecbatch.VecAggCap
)

type VecCmpOp = vecbatch.VecCmpOp

const (
	VecCmpEQ = vecbatch.VecCmpEQ
	VecCmpNE = vecbatch.VecCmpNE
	VecCmpLT = vecbatch.VecCmpLT
	VecCmpLE = vecbatch.VecCmpLE
	VecCmpGT = vecbatch.VecCmpGT
	VecCmpGE = vecbatch.VecCmpGE
)

type (
	VecSelection  = vecbatch.VecSelection
	VecInt64Col   = vecbatch.VecInt64Col
	VecFloat64Col = vecbatch.VecFloat64Col
	VecStringCol  = vecbatch.VecStringCol
)
