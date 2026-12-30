package query

import (
	"github.com/thesyncim/vibecodec/columnbatch"
)

// tryEvalCompressedStripeTopN evaluates a single-key bounded Top-K directly
// over the encoded order column inside an already-verified stripe and
// late-materializes ONLY the <= k surviving winning rows into dst.
//
// Returns (true, nil) when the stripe was completely handled (including when
// 0 rows beat the global heap threshold, decoding 0 payload columns).
// Returns (false, nil) to fall back to decodeWideOrSparse.
func (p *plan) tryEvalCompressedStripeTopN(
	e *Exec,
	sc *fileColumnarScratch,
	vs *columnbatch.VerifiedStripe,
	blockRows int,
	projCols []int,
	orderSlots []int,
	projSlots []int,
	sel []uint32,
	hasSel bool,
	where *compiledPredicate,
	k int,
	ww *fileColumnarWorker,
) (bool, error) {
	if p == nil || k <= 0 || blockRows <= 0 || where != nil || len(p.order) != 1 || len(orderSlots) != 1 {
		return false, nil
	}
	orderSlot := orderSlots[0]
	if orderSlot < 0 || orderSlot >= len(projCols) {
		return false, nil
	}
	orderPhys := projCols[orderSlot]
	orderType := vs.ColType(orderPhys)
	if orderType == columnbatch.TypeDynamic {
		return false, nil
	}
	for _, s := range projSlots {
		if s >= 0 && s < len(projCols) && vs.ColType(projCols[s]) == columnbatch.TypeDynamic {
			return false, nil
		}
	}

	dir := p.order[0].dir
	desc := dir.descending()
	nullsFirst := dir.nullsFirst()

	hasThresh := ww.topN.count >= k && len(ww.topN.slots) > 0
	var (
		threshIsNull bool
		threshI64    int64
		threshF64    float64
		threshBytes  []byte
	)
	if hasThresh {
		worst := &ww.topN.orderVals[ww.topN.slots[0]]
		threshIsNull = worst.isNull
		if !threshIsNull {
			switch orderType {
			case columnbatch.TypeInt64, columnbatch.TypeDecimal:
				threshI64 = worst.i64
			case columnbatch.TypeFloat64:
				threshF64 = worst.f64
			case columnbatch.TypeBytes:
				threshBytes = ww.topN.arena[worst.strOff : worst.strOff+worst.strLen]
			}
		}
	}

	var (
		winners  []uint32
		unpacked uint64
		dictEval uint64
		ok       bool
		err      error
	)
	switch orderType {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		winners, unpacked, ok, err = vs.TopKEncodedInt64Into(
			orderPhys, sel, hasSel, k, desc, nullsFirst,
			hasThresh, threshIsNull, threshI64,
			ww.topKStripeWinners, &ww.cSc.opScratch,
		)
	case columnbatch.TypeFloat64:
		winners, unpacked, ok, err = vs.TopKEncodedFloat64Into(
			orderPhys, sel, hasSel, k, desc, nullsFirst,
			hasThresh, threshIsNull, threshF64,
			ww.topKStripeWinners, &ww.cSc.opScratch,
		)
	case columnbatch.TypeBytes:
		winners, dictEval, ok, err = vs.TopKEncodedDictBytesInto(
			orderPhys, sel, hasSel, k, desc, nullsFirst,
			hasThresh, threshIsNull, threshBytes,
			ww.topKStripeWinners, &ww.cSc.opScratch,
		)
	default:
		return false, nil
	}
	ww.topKStripeWinners = winners
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}

	ww.directEncodedAggStripes++
	ww.numericUnpacked += unpacked
	ww.dictEntriesEval += dictEval
	if len(winners) == 0 {
		return true, nil
	}

	dst := ww.cSc.ensureDecodeBatch()
	if derr := vs.DecodeSelectedRowsInto(dst, winners, projCols, &ww.cSc.opScratch); derr != nil {
		return false, derr
	}
	if okA, aerr := e.Workspace.acceptColumnarBatch(dst.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !okA {
		return false, aerr
	}
	for row := range dst.Rows {
		if ww.topN.count < k || rowBeatsHeapRoot(dst, row, &ww.topN, orderSlots, 0) {
			ww.topN.pushFromBatch(dst, row, orderSlots, projSlots)
		}
	}
	return true, nil
}
