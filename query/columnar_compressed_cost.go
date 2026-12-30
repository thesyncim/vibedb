package query

import "github.com/thesyncim/vibecodec/columnbatch"

type stripeAggStrategy uint8

const (
	aggStrategyJIT stripeAggStrategy = iota
	aggStrategyDirect
	aggStrategyDecode
)

// chooseScalarAggStrategy selects the cheapest execution strategy for one
// already-verified stripe in O(1) without re-running CRC32C or allocating.
func chooseScalarAggStrategy(
	vs *columnbatch.VerifiedStripe,
	cols []int,
	blockRows int,
	hasWhere, hasSumOrAvg, jitEligible bool,
) stripeAggStrategy {
	if vs == nil || blockRows <= 0 {
		return aggStrategyDecode
	}
	allDirectFast := len(cols) > 0
	allDirectEligible := len(cols) > 0
	for _, phys := range cols {
		if phys < 0 {
			continue
		}
		enc, ct, hasNulls, _, _, ok := vs.ColLayout(phys)
		if !ok {
			return aggStrategyDecode
		}
		switch ct {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			switch enc {
			case columnbatch.EncConst, columnbatch.EncRLE:
			case columnbatch.EncDoD:
				if hasSumOrAvg || hasNulls {
					allDirectFast = false
				}
			case columnbatch.EncDict, columnbatch.EncDeltaFOR:
				allDirectFast = false
			default:
				allDirectFast = false
				allDirectEligible = false
			}
		case columnbatch.TypeFloat64:
			allDirectFast = false
			if enc != columnbatch.EncALP && enc != columnbatch.EncConst && enc != columnbatch.EncRLE {
				allDirectEligible = false
			}
		default:
			allDirectFast = false
			allDirectEligible = false
		}
	}
	if !hasWhere && allDirectFast {
		return aggStrategyDirect
	}
	if hasWhere && jitEligible && blockRows < 256 && allDirectEligible {
		return aggStrategyDirect
	}
	if jitEligible {
		return aggStrategyJIT
	}
	if allDirectEligible {
		return aggStrategyDirect
	}
	return aggStrategyDecode
}

// shouldSparseDecode returns true when decoding only sel rows is cheaper than
// decoding full <= 4096-row chunks for a stripe of totalRows.
func shouldSparseDecode(totalRows, selLen int) bool {
	return selLen > 0 && selLen <= 1024 && ((selLen <= 64 && selLen*2 <= totalRows) || selLen*8 <= totalRows)
}

// shouldSparseDictTranslate returns true when collecting only touched local
// dict codes is cheaper than translating the entire dictionary table.
func shouldSparseDictTranslate(selLen, dictCount int) bool {
	return selLen < dictCount/2
}
