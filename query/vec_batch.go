package query

import "github.com/thesyncim/vibekit/vecbatch"

const (
	VecBatchSize   = vecbatch.VecBatchSize
	VecMaskWords   = vecbatch.VecMaskWords
	VecStrMaxBytes = vecbatch.VecStrMaxBytes
	VecAggCap      = vecbatch.VecAggCap
	vecAggMask     = VecAggCap - 1
	vecAggWords    = VecAggCap / 64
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

func vecFilterCmpI64Sel(op VecCmpOp, col []int64, nulls []uint64, offset int, target int64, selIn, selOut []uint16) int {
	return vecbatch.FilterCmpI64Sel(op, col, nulls, offset, target, selIn, selOut)
}

func vecFilterDictEqU32Sel(col []uint32, nulls []uint64, offset int, target uint32, selIn, selOut []uint16) int {
	return vecbatch.FilterDictEqU32Sel(col, nulls, offset, target, selIn, selOut)
}

// Package-internal helpers retained for vec_batch / adaptive_morsel tests.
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
