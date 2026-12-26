package query

import (
	"errors"
	"strconv"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

type maskProjectedSpan struct {
	col   int
	row   int
	start int
	end   int
	isStr bool
}

type maskAggPredKind uint8

const (
	maskAggPredInt maskAggPredKind = iota
	maskAggPredStr
	maskAggPredBool
	maskAggPredIsNull
	maskAggPredIsNotNull
)

type maskAggPred struct {
	col  int
	kind maskAggPredKind
	op   Op
	ival int64
	sval string
	bval bool
}

type maskSingleRowAggPlan struct {
	predCount int
	preds     [8]maskAggPred
	colCount  int
	aggKind   [8]aggKind
	aggCol    [8]int // projected column index for SUM/COUNT(col); -1 for COUNT(*)
	isIntSum  [8]bool
}

func compileMaskSingleRowAgg(
	p *plan,
	valMap []int,
	numMap []int,
	coveredEq []string,
) (maskSingleRowAggPlan, bool) {
	var out maskSingleRowAggPlan
	if !p.singleRow || p.grouped || len(p.order) != 0 ||
		p.hasLimit || len(p.columns) == 0 || len(p.columns) > len(out.aggKind) {
		return out, false
	}
	for c, col := range p.columns {
		switch col.agg {
		case aggCount:
			if col.value >= 0 {
				if col.value >= len(valMap) {
					return out, false
				}
				out.aggCol[c] = valMap[col.value]
			} else {
				out.aggCol[c] = -1
			}
			out.aggKind[c] = aggCount
		case aggSum:
			if col.argType.IsFloat() || col.num < 0 || col.num >= len(numMap) {
				return out, false
			}
			out.aggKind[c] = aggSum
			out.aggCol[c] = numMap[col.num]
			out.isIntSum[c] = true
		default:
			return out, false
		}
	}
	out.colCount = len(p.columns)
	if p.where != nil {
		if !appendMaskAggPreds(&out, p.where, p.valuePaths, valMap, coveredEq) {
			return out, false
		}
	}
	return out, true
}

func appendMaskAggPreds(out *maskSingleRowAggPlan, node *compiledPredicate, valuePaths []compiledPath, valMap []int, coveredEq []string) bool {
	if node == nil {
		return true
	}
	switch node.kind {
	case predAnd:
		for _, kid := range node.kids {
			if !appendMaskAggPreds(out, kid, valuePaths, valMap, coveredEq) {
				return false
			}
		}
		return true
	case predCmp:
		if node.col < 0 || node.col >= len(valMap) {
			return false
		}
		if node.op == Eq && isSafeCoveredLiteral(node.lit) &&
			isCoveredEqCol(valuePaths[node.col].indexPath(), coveredEq) {
			return true
		}
		if out.predCount >= len(out.preds) {
			return false
		}
		col := valMap[node.col]
		switch node.lit.kind {
		case kindNumber:
			if !node.lit.isInt {
				return false
			}
			out.preds[out.predCount] = maskAggPred{col: col, kind: maskAggPredInt, op: node.op, ival: node.lit.ival}
		case kindString:
			out.preds[out.predCount] = maskAggPred{col: col, kind: maskAggPredStr, op: node.op, sval: node.lit.sval}
		case kindBool:
			out.preds[out.predCount] = maskAggPred{col: col, kind: maskAggPredBool, op: node.op, bval: node.lit.bval}
		default:
			return false
		}
		out.predCount++
		return true
	case predIsNull:
		if out.predCount >= len(out.preds) || node.col < 0 || node.col >= len(valMap) {
			return false
		}
		out.preds[out.predCount] = maskAggPred{col: valMap[node.col], kind: maskAggPredIsNull}
		out.predCount++
		return true
	case predNot:
		if len(node.kids) == 1 && node.kids[0] != nil && node.kids[0].kind == predIsNull {
			k := node.kids[0]
			if out.predCount >= len(out.preds) || k.col < 0 || k.col >= len(valMap) {
				return false
			}
			out.preds[out.predCount] = maskAggPred{col: valMap[k.col], kind: maskAggPredIsNotNull}
			out.predCount++
			return true
		}
		return false
	default:
		return false
	}
}

func evalMaskAggPred(pred *maskAggPred, cv storeio.CompactPointValue) (match bool, ok bool) {
	switch pred.kind {
	case maskAggPredInt:
		if cv.Kind != storeio.CompactPointInt64 {
			if cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing ||
				cv.Kind == storeio.CompactPointString || cv.Kind == storeio.CompactPointBool {
				return false, true
			}
			return false, false
		}
		switch pred.op {
		case Eq:
			return cv.IntVal == pred.ival, true
		case Ne:
			return cv.IntVal != pred.ival, true
		case Lt:
			return cv.IntVal < pred.ival, true
		case Le:
			return cv.IntVal <= pred.ival, true
		case Gt:
			return cv.IntVal > pred.ival, true
		case Ge:
			return cv.IntVal >= pred.ival, true
		default:
			return false, false
		}
	case maskAggPredStr:
		if cv.Kind != storeio.CompactPointString {
			if cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing ||
				cv.Kind == storeio.CompactPointInt64 || cv.Kind == storeio.CompactPointBool {
				return false, true
			}
			return false, false
		}
		s := byteview.String(cv.Text)
		switch pred.op {
		case Eq:
			return s == pred.sval, true
		case Ne:
			return s != pred.sval, true
		case Lt:
			return s < pred.sval, true
		case Le:
			return s <= pred.sval, true
		case Gt:
			return s > pred.sval, true
		case Ge:
			return s >= pred.sval, true
		default:
			return false, false
		}
	case maskAggPredBool:
		if cv.Kind != storeio.CompactPointBool {
			if cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing ||
				cv.Kind == storeio.CompactPointInt64 || cv.Kind == storeio.CompactPointString {
				return false, true
			}
			return false, false
		}
		switch pred.op {
		case Eq:
			return cv.BoolVal == pred.bval, true
		case Ne:
			return cv.BoolVal != pred.bval, true
		default:
			return false, false
		}
	case maskAggPredIsNull:
		return cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing, true
	case maskAggPredIsNotNull:
		return cv.Kind != storeio.CompactPointNull && cv.Kind != storeio.CompactPointMissing, true
	default:
		return false, false
	}
}

func (s *fileSmallScan) onMaskProjectedAggBatch(sc *storeio.MaskProjectScratch) error {
	if err := s.work.checkCanceled(); err != nil {
		return err
	}
	nRows := sc.RowCount()
	if nRows == 0 {
		return nil
	}
	s.maskRows += nRows
	agg := &s.maskAgg
	filterKeys := s.span != nil && s.span.keep.filter != nil
	for ri := range nRows {
		if filterKeys && !s.span.kept(sc.Key(ri)) {
			continue
		}
		matched := true
		for pi := range agg.predCount {
			m, ok := evalMaskAggPred(&agg.preds[pi], sc.Col(agg.preds[pi].col, ri))
			if !ok {
				s.maskFellBack = true
				return errFileSmallDeclined
			}
			if !m {
				matched = false
				break
			}
		}
		if !matched {
			continue
		}
		for c := range agg.colCount {
			if agg.aggKind[c] == aggCount {
				colIdx := agg.aggCol[c]
				if colIdx < 0 {
					s.maskAggCounts[c]++
				} else {
					k := sc.Col(colIdx, ri).Kind
					if k != storeio.CompactPointNull && k != storeio.CompactPointMissing {
						s.maskAggCounts[c]++
					}
				}
				continue
			}
			cv := sc.Col(agg.aggCol[c], ri)
			if cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing ||
				cv.Kind == storeio.CompactPointString || cv.Kind == storeio.CompactPointBool {
				continue
			}
			if cv.Kind != storeio.CompactPointInt64 {
				s.maskFellBack = true
				return errFileSmallDeclined
			}
			if s.maskAggNumN[c] == 0 {
				s.maskAggSums[c] = cv.IntVal
				s.maskAggNumN[c] = 1
			} else {
				sum, ok := checkedAddInt64(s.maskAggSums[c], cv.IntVal)
				if !ok {
					s.maskFellBack = true
					return errFileSmallDeclined
				}
				s.maskAggSums[c] = sum
				s.maskAggNumN[c]++
			}
		}
	}
	return nil
}

// tryRunFileMasksProjected executes a bounded single-table masked query by
// decoding ONLY referenced column streams directly from each
// CompactPrimaryStripeView without reconstructing untouched columns or
// re-parsing JSON documents. Falls back cleanly (before publishing any result)
// when any selected leaf has overlay records, overflow rows, union shapes,
// escaped strings/keys, or duplicate top-level keys.
func readVRT1CompactPointValue(vrt *durable.TypedTupleSchema, raw []byte, colIdx int) (storeio.CompactPointValue, bool) {
	if colIdx < 0 {
		return storeio.CompactPointValue{Kind: storeio.CompactPointMissing}, true
	}
	kind, err := vrt.ColumnKind(colIdx)
	if err != nil {
		return storeio.CompactPointValue{}, false
	}
	switch kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		v, isNull, rerr := durable.ReadTypedInt64(vrt, raw, colIdx)
		if rerr != nil {
			return storeio.CompactPointValue{}, false
		}
		if isNull {
			return storeio.CompactPointValue{Kind: storeio.CompactPointNull}, true
		}
		return storeio.CompactPointValue{Kind: storeio.CompactPointInt64, IntVal: v}, true
	case durable.TypedColBool:
		b, isNull, rerr := durable.ReadTypedBool(vrt, raw, colIdx)
		if rerr != nil {
			return storeio.CompactPointValue{}, false
		}
		if isNull {
			return storeio.CompactPointValue{Kind: storeio.CompactPointNull}, true
		}
		return storeio.CompactPointValue{Kind: storeio.CompactPointBool, BoolVal: b}, true
	case durable.TypedColText:
		t, isNull, rerr := durable.ReadTypedText(vrt, raw, colIdx)
		if rerr != nil {
			return storeio.CompactPointValue{}, false
		}
		if isNull {
			return storeio.CompactPointValue{Kind: storeio.CompactPointNull}, true
		}
		return storeio.CompactPointValue{Kind: storeio.CompactPointString, Text: t}, true
	default:
		return storeio.CompactPointValue{}, false
	}
}

func (p *plan) tryRunFileMasksProjected(
	e *Exec,
	snapshot *durable.Snapshot,
	span *FileRangeSource,
	masks []store.Mask,
	opts normalizedFileOptions,
	stats *ExecStats,
) (bool, error) {
	vrtSchema := snapshot.TypedTupleSchema()
	if len(p.valuePaths)+len(p.numPaths) == 0 || (p.hasLimit && p.limit == 0) {
		return false, nil
	}
	if opts.batchRows > 0 && stats.CandidateRows > uint64(opts.batchRows) {
		return false, nil
	}
	if !snapshot.HasDocuments() {
		return false, nil
	}
	for _, path := range p.valuePaths {
		if _, ok := rawTopLevelPathName(path); !ok {
			return false, nil
		}
	}
	for _, path := range p.numPaths {
		if _, ok := rawTopLevelPathName(path); !ok {
			return false, nil
		}
	}
	if e.file.small == nil {
		e.file.small = &fileSmallScan{}
		e.file.small.row = e.file.small.appendRow
	}
	s := e.file.small
	if s.maskBatchFn == nil {
		s.maskBatchFn = s.onMaskProjectedBatch
		s.maskAggBatchFn = s.onMaskProjectedAggBatch
		s.maskGroupBatchFn = s.onMaskProjectedGroupAggBatch
		s.maskRawFn = s.onMaskProjectedRaw
	}
	coveredEq := e.Workspace.storeCoveredEqCols
	coveredSame := s.maskProjCoveredN == len(coveredEq)
	if coveredSame {
		for i := range coveredEq {
			if s.maskProjCovered[i] != coveredEq[i] {
				coveredSame = false
				break
			}
		}
	}
	// Decide whether a column can be omitted because an exact index prefix already proved col = const.
	isSkippedPredOnlyCol := func(vpIdx int) bool {
		if !p.singleRow && !p.grouped {
			return false
		}
		if len(coveredEq) == 0 || !isCoveredEqCol(p.valuePaths[vpIdx].indexPath(), coveredEq) {
			return false
		}
		// Never skip a column referenced by SELECT, GROUP BY, or ORDER BY.
		for _, gc := range p.groupCols {
			if gc == vpIdx {
				return false
			}
		}
		for _, col := range p.columns {
			if col.value == vpIdx {
				return false
			}
		}
		// Verify p.where references vpIdx only in top-level AND equality conjuncts with safe literals.
		return predOnlySafeEqOnCol(p.where, vpIdx)
	}
	if s.maskProjPlan != p || !coveredSame || s.maskProjMode != 1 {
		keys := s.maskProjKeys[:0]
		valMap := resize(s.maskValColMap, len(p.valuePaths))
		valRaw := resize(s.maskValNeedsRaw, len(p.valuePaths))
		for i, vp := range p.valuePaths {
			if isSkippedPredOnlyCol(i) {
				valMap[i] = -1
				valRaw[i] = false
				continue
			}
			name := vp.name
			found := -1
			for j := range keys {
				if keys[j] == name {
					found = j
					break
				}
			}
			if found < 0 {
				found = len(keys)
				keys = append(keys, name)
			}
			valMap[i] = found
			valRaw[i] = predicateNeedsRaw(p.where, i)
		}
		numMap := resize(s.maskNumColMap, len(p.numPaths))
		numRaw := resize(s.maskNumNeedsRaw, len(p.numPaths))
		for i, np := range p.numPaths {
			name := np.name
			found := -1
			for j := range keys {
				if keys[j] == name {
					found = j
					break
				}
			}
			if found < 0 {
				found = len(keys)
				keys = append(keys, name)
			}
			numMap[i] = found
			numRaw[i] = false
		}
		if len(keys) == 0 || len(keys) > 64 {
			return false, nil
		}
		s.maskProjPlan = p
		s.maskProjKeys = keys
		s.maskValColMap = valMap
		s.maskNumColMap = numMap
		s.maskValNeedsRaw = valRaw
		s.maskNumNeedsRaw = numRaw
		s.maskProjCoveredN = len(coveredEq)
		copy(s.maskProjCovered[:], coveredEq)
		s.maskProjMode = 1
	}

	s.p, s.e, s.stats, s.opts, s.ordered, s.covered, s.payload = p, e, *stats, opts, false, false, 0
	s.maskText = s.maskText[:0]
	s.maskSpans = s.maskSpans[:0]
	s.maskNumSpans = s.maskNumSpans[:0]
	s.maskRows = 0
	s.maskFellBack = false
	s.work.heapWorkParent = &e.Workspace.heapWorkBudget
	s.work.heapWorkTextReserved = 0
	s.work.cancel = e.Options.Cancel
	s.work.eval.setWork(&e.Workspace.heapWorkBudget)
	s.work.eval.bindTo(nil)
	s.work.eval.bindMarks(nil)
	s.work.eval.bindMatches(e.Workspace.matchQueries)
	s.work.eval.bindCorrelations(e.Workspace.correlations)
	w := &s.work
	ctx := &w.ctx
	ctx.s = nil
	ctx.values = resize(ctx.values, len(p.valuePaths))
	for i := range ctx.values {
		ctx.values[i] = ctx.values[i][:0]
	}
	ctx.nums = resize(ctx.nums, len(p.numPaths))
	for i := range ctx.nums {
		ctx.nums[i].vals = ctx.nums[i].vals[:0]
		ctx.nums[i].i64 = ctx.nums[i].i64[:0]
		ctx.nums[i].nulls = ctx.nums[i].nulls[:0]
		ctx.nums[i].rows = 0
		ctx.nums[i].hasNulls = false
		ctx.nums[i].denseInt = false
	}
	slot := &s.slots[0]
	slot.byKey.reset()
	clear(slot.groups)
	slot.groups = slot.groups[:0]
	slot.accs = resize(slot.accs, len(p.columns))
	resetAggs(slot.accs)
	s.arena.rewind()
	s.span = span
	s.vrtSchema = snapshot.TypedTupleSchema()
	defer func() {
		s.span = nil
		s.vrtSchema = nil
		slot.byKey.reset()
		clear(slot.groups)
		slot.groups = slot.groups[:0]
		clear(slot.accs)
		s.arena.rewind()
		clear(s.arena.heads)
		for i := range ctx.values {
			clear(ctx.values[i])
			ctx.values[i] = ctx.values[i][:0]
		}
		for i := range ctx.nums {
			clear(ctx.nums[i].vals)
			ctx.nums[i].vals = ctx.nums[i].vals[:0]
		}
		*stats = s.stats
		s.p, s.e = nil, nil
		s.work.heapWorkParent = nil
		s.work.eval.setWork(nil)
		s.work.eval.bindCorrelations(nil)
		s.work.cancel = nil
	}()

	var lower, upper []byte
	var lowerExclusive bool
	if span != nil {
		lower, upper, lowerExclusive = span.lower, span.upper, span.lowerExclusive
	}
	withKeys := span != nil && span.keep.filter != nil
	var err error
	if fusedAgg, aggOK := compileMaskSingleRowAgg(p, s.maskValColMap, s.maskNumColMap, coveredEq); aggOK {
		s.maskAgg = fusedAgg
		clear(s.maskAggCounts[:fusedAgg.colCount])
		clear(s.maskAggSums[:fusedAgg.colCount])
		clear(s.maskAggNumN[:fusedAgg.colCount])
		if vrtSchema != nil {
			var vrtCols [64]int
			for i, name := range s.maskProjKeys {
				vrtCols[i] = vrtSchema.ColumnIndex(name)
			}
			agg := &s.maskAgg
			filterKeys := s.span != nil && s.span.keep.filter != nil
			e.file.overflow, err = snapshot.RangeMasksBoundsRawBuffer(
				masks, lower, upper, e.file.overflow[:0], lowerExclusive,
				func(key, value []byte) error {
					if err := s.work.checkCanceled(); err != nil {
						return err
					}
					if filterKeys && !s.span.kept(key) {
						return nil
					}
					if !durable.IsTypedTuple(value) {
						s.maskFellBack = true
						return errFileSmallDeclined
					}
					s.maskRows++
					for pi := range agg.predCount {
						cv, ok := readVRT1CompactPointValue(vrtSchema, value, vrtCols[agg.preds[pi].col])
						if !ok {
							s.maskFellBack = true
							return errFileSmallDeclined
						}
						m, mok := evalMaskAggPred(&agg.preds[pi], cv)
						if !mok {
							s.maskFellBack = true
							return errFileSmallDeclined
						}
						if !m {
							return nil
						}
					}
					for c := range agg.colCount {
						if agg.aggKind[c] == aggCount {
							colIdx := agg.aggCol[c]
							if colIdx < 0 {
								s.maskAggCounts[c]++
							} else {
								cv, ok := readVRT1CompactPointValue(vrtSchema, value, vrtCols[colIdx])
								if !ok {
									s.maskFellBack = true
									return errFileSmallDeclined
								}
								if cv.Kind != storeio.CompactPointNull && cv.Kind != storeio.CompactPointMissing {
									s.maskAggCounts[c]++
								}
							}
							continue
						}
						cv, ok := readVRT1CompactPointValue(vrtSchema, value, vrtCols[agg.aggCol[c]])
						if !ok {
							s.maskFellBack = true
							return errFileSmallDeclined
						}
						if cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing ||
							cv.Kind == storeio.CompactPointString || cv.Kind == storeio.CompactPointBool {
							continue
						}
						if cv.Kind != storeio.CompactPointInt64 {
							s.maskFellBack = true
							return errFileSmallDeclined
						}
						if s.maskAggNumN[c] == 0 {
							s.maskAggSums[c] = cv.IntVal
							s.maskAggNumN[c] = 1
						} else {
							sum, aok := checkedAddInt64(s.maskAggSums[c], cv.IntVal)
							if !aok {
								s.maskFellBack = true
								return errFileSmallDeclined
							}
							s.maskAggSums[c] = sum
							s.maskAggNumN[c]++
						}
					}
					return nil
				},
			)
		} else {
			e.file.overflow, err = snapshot.VisitMasksProjectedBounds(
				masks, s.maskProjKeys, lower, upper, lowerExclusive, withKeys,
				s.maskProject(), e.file.overflow[:0], s.maskAggBatchFn, s.maskRawFn,
			)
		}
		if errors.Is(err, errFileSmallDeclined) || s.maskFellBack {
			s.stats.RowsScanned, s.stats.Batches, s.stats.PeakBatchRows, s.stats.PeakBatchBytes, s.stats.BufferedBytes = 0, 0, 0, 0, 0
			return false, nil
		}
		if err != nil {
			return true, err
		}
		rows := s.maskRows
		s.stats.RowsScanned = uint64(rows)
		s.stats.PeakBatchRows = rows
		s.stats.Workers = 1
		s.stats.Batches = 1
		for c := range fusedAgg.colCount {
			if fusedAgg.aggKind[c] == aggCount {
				slot.accs[c].count = s.maskAggCounts[c]
			} else if s.maskAggNumN[c] > 0 {
				slot.accs[c].flags = aggFlagInlineSum
				slot.accs[c].smallCoeff = s.maskAggSums[c]
				slot.accs[c].smallScale = 0
				slot.accs[c].numN = s.maskAggNumN[c]
			}
		}
		if err := prepareResult(&e.Result, p, 1); err != nil {
			return true, err
		}
		if err := p.fillAggregateCells(&e.Result, 0, slot.accs, nil, &e.Workspace); err != nil {
			return true, err
		}
		return true, s.work.checkCanceled()
	}
	if vrtSchema != nil {
		return false, nil
	}
	if fusedGrp, grpOK := compileMaskGroupAgg(p, s.maskValColMap, s.maskNumColMap, coveredEq); grpOK {
		if s.maskGroup == nil {
			s.maskGroup = &maskGroupAggState{}
		}
		s.maskGroup.plan = fusedGrp
		s.maskGroup.reset()
		e.file.overflow, err = snapshot.VisitMasksProjectedBounds(
			masks, s.maskProjKeys, lower, upper, lowerExclusive, withKeys,
			s.maskProject(), e.file.overflow[:0], s.maskGroupBatchFn, s.maskRawFn,
		)
		if errors.Is(err, errFileSmallDeclined) || s.maskFellBack {
			s.stats.RowsScanned, s.stats.Batches, s.stats.PeakBatchRows, s.stats.PeakBatchBytes, s.stats.BufferedBytes = 0, 0, 0, 0, 0
			return false, nil
		}
		if err != nil {
			return true, err
		}
		s.stats.RowsScanned = uint64(s.maskRows)
		s.stats.PeakBatchRows = s.maskRows
		s.stats.Workers = 1
		s.stats.Batches = 1
		if err := p.fillMaskGroupResult(&e.Result, s.maskGroup, e.Options.Cancel); err != nil {
			return true, err
		}
		return true, s.work.checkCanceled()
	}
	// If any valuePath was skipped as covered-eq and neither fused path accepted
	// the plan, decline cleanly rather than reading valMap[i] == -1.
	for _, m := range s.maskValColMap {
		if m < 0 {
			return false, nil
		}
	}
	e.file.overflow, err = snapshot.VisitMasksProjectedBounds(
		masks, s.maskProjKeys, lower, upper, lowerExclusive, withKeys,
		s.maskProject(), e.file.overflow[:0], s.maskBatchFn, s.maskRawFn,
	)
	if errors.Is(err, errFileSmallDeclined) || s.maskFellBack {
		s.stats.RowsScanned, s.stats.Batches, s.stats.PeakBatchRows, s.stats.PeakBatchBytes, s.stats.BufferedBytes = 0, 0, 0, 0, 0
		return false, nil
	}
	if err != nil {
		return true, err
	}

	rows := s.maskRows
	ctx.rows = rows
	s.stats.RowsScanned = uint64(rows)
	s.stats.PeakBatchRows = rows
	s.stats.Workers = 1
	s.stats.Batches = 1

	if rows == 0 {
		switch {
		case p.grouped:
			e.Result, err = p.fileGroupResultInto(e.Result, nil, &e.Workspace)
			return true, err
		case p.singleRow:
			if err := prepareResult(&e.Result, p, 1); err != nil {
				return true, err
			}
			return true, p.fillAggregateCells(&e.Result, 0, slot.accs, nil, &e.Workspace)
		default:
			return true, prepareResult(&e.Result, p, 0)
		}
	}

	// Resolve deferred string/raw spans now that s.maskText has finished growing.
	w.text = w.text[:0]
	for i := range s.maskSpans {
		sp := s.maskSpans[i]
		raw := s.maskText[sp.start:sp.end:sp.end]
		if sp.isStr {
			ctx.values[sp.col][sp.row] = scalar{
				kind: kindString,
				sval: byteview.String(raw[1 : len(raw)-1]),
				raw:  raw,
			}
		} else {
			ctx.values[sp.col][sp.row] = classifyRawInto(vibejson.RawValue{Src: raw}, &w.text)
		}
	}
	for i := range s.maskNumSpans {
		sp := s.maskNumSpans[i]
		raw := s.maskText[sp.start:sp.end:sp.end]
		ctx.nums[sp.col].vals[sp.row] = classifyRawInto(vibejson.RawValue{Src: raw}, &w.text)
	}
	for i := range ctx.nums {
		ctx.nums[i].rows = rows
	}

	mode := filePartialBorrowed
	if p.grouped || p.singleRow {
		mode = filePartialDetached
	}
	part := filePartial{seq: 0}
	if p.singleRow {
		part.accs = slot.accs
	}
	part = p.reduceFilePartial(part, fileBatch{seq: 0}, w, slot, &s.arena, &e.Workspace.aggregateBudget, mode)
	s.stats.BufferedBytes = max(s.stats.BufferedBytes, part.bytes)
	if part.err != nil {
		return true, part.err
	}
	switch {
	case p.grouped:
		e.Result, err = p.fileGroupResultInto(e.Result, part.groups, &e.Workspace)
	case p.singleRow:
		if err = prepareResult(&e.Result, p, 1); err == nil {
			err = p.fillAggregateCells(&e.Result, 0, slot.accs, nil, &e.Workspace)
		}
	default:
		e.Result, err = p.fileRowResultInto(e.Result, part.rows, e.Options.Cancel)
	}
	if err != nil {
		return true, err
	}
	return true, s.work.checkCanceled()
}

func (s *fileSmallScan) onMaskProjectedRaw(_, _ []byte) error {
	s.maskFellBack = true
	return errFileSmallDeclined
}

func (s *fileSmallScan) onMaskProjectedBatch(sc *storeio.MaskProjectScratch) error {
	if err := s.work.checkCanceled(); err != nil {
		return err
	}
	nRows := sc.RowCount()
	if nRows == 0 {
		return nil
	}
	ctx := &s.work.ctx
	base := s.maskRows
	p := s.p
	filterKeys := s.span != nil && s.span.keep.filter != nil
	if !filterKeys {
		// Fast column-major path: matches sc.Col(col, ri) memory layout and
		// avoids per-cell slice capacity checks.
		end := base + nRows
		for ci := range p.valuePaths {
			dst := resize(ctx.values[ci], end)
			ctx.values[ci] = dst
			colIdx := s.maskValColMap[ci]
			needRaw := s.maskValNeedsRaw[ci]
			for ri := range nRows {
				cv := sc.Col(colIdx, ri)
				switch cv.Kind {
				case storeio.CompactPointInt64:
					if !needRaw {
						dst[base+ri] = scalar{kind: kindNumber, isInt: true, ival: cv.IntVal}
					} else {
						start := len(s.maskText)
						s.maskText = strconv.AppendInt(s.maskText, cv.IntVal, 10)
						s.maskSpans = append(s.maskSpans, maskProjectedSpan{
							col: ci, row: base + ri, start: start, end: len(s.maskText),
						})
						dst[base+ri] = scalar{}
					}
				case storeio.CompactPointString:
					start := len(s.maskText)
					s.maskText = append(s.maskText, cv.Raw...)
					s.maskSpans = append(s.maskSpans, maskProjectedSpan{
						col: ci, row: base + ri, start: start, end: len(s.maskText), isStr: true,
					})
					dst[base+ri] = scalar{}
				case storeio.CompactPointRaw:
					start := len(s.maskText)
					s.maskText = append(s.maskText, cv.Raw...)
					s.maskSpans = append(s.maskSpans, maskProjectedSpan{
						col: ci, row: base + ri, start: start, end: len(s.maskText),
					})
					dst[base+ri] = scalar{}
				case storeio.CompactPointNull:
					dst[base+ri] = scalar{kind: kindNull, raw: nullBytes}
				case storeio.CompactPointBool:
					if cv.BoolVal {
						dst[base+ri] = scalar{kind: kindBool, bval: true, raw: trueBytes}
					} else {
						dst[base+ri] = scalar{kind: kindBool, bval: false, raw: falseBytes}
					}
				default:
					dst[base+ri] = scalar{}
				}
			}
		}
		for ni := range p.numPaths {
			dst := resize(ctx.nums[ni].vals, end)
			ctx.nums[ni].vals = dst
			colIdx := s.maskNumColMap[ni]
			for ri := range nRows {
				cv := sc.Col(colIdx, ri)
				switch cv.Kind {
				case storeio.CompactPointInt64:
					dst[base+ri] = scalar{kind: kindNumber, isInt: true, ival: cv.IntVal}
				case storeio.CompactPointString:
					start := len(s.maskText)
					s.maskText = append(s.maskText, cv.Raw...)
					s.maskNumSpans = append(s.maskNumSpans, maskProjectedSpan{
						col: ni, row: base + ri, start: start, end: len(s.maskText), isStr: true,
					})
					dst[base+ri] = scalar{}
				case storeio.CompactPointRaw:
					start := len(s.maskText)
					s.maskText = append(s.maskText, cv.Raw...)
					s.maskNumSpans = append(s.maskNumSpans, maskProjectedSpan{
						col: ni, row: base + ri, start: start, end: len(s.maskText),
					})
					dst[base+ri] = scalar{}
				case storeio.CompactPointNull:
					dst[base+ri] = scalar{kind: kindNull, raw: nullBytes}
				case storeio.CompactPointBool:
					if cv.BoolVal {
						dst[base+ri] = scalar{kind: kindBool, bval: true, raw: trueBytes}
					} else {
						dst[base+ri] = scalar{kind: kindBool, bval: false, raw: falseBytes}
					}
				default:
					dst[base+ri] = scalar{}
				}
			}
		}
		s.maskRows = end
		return nil
	}
	kept := 0
	for ri := range nRows {
		if !s.span.kept(sc.Key(ri)) {
			continue
		}
		rowIdx := base + kept
		kept++
		for ci := range p.valuePaths {
			cv := sc.Col(s.maskValColMap[ci], ri)
			scVal, needSpan, isStr, spanRaw := convertMaskPointValue(cv, s.maskValNeedsRaw[ci], &s.maskText)
			if needSpan {
				s.maskSpans = append(s.maskSpans, maskProjectedSpan{
					col: ci, row: rowIdx, start: spanRaw.start, end: spanRaw.end, isStr: isStr,
				})
			}
			ctx.values[ci] = append(ctx.values[ci], scVal)
		}
		for ni := range p.numPaths {
			cv := sc.Col(s.maskNumColMap[ni], ri)
			scVal, needSpan, isStr, spanRaw := convertMaskPointValue(cv, false, &s.maskText)
			if needSpan {
				s.maskNumSpans = append(s.maskNumSpans, maskProjectedSpan{
					col: ni, row: rowIdx, start: spanRaw.start, end: spanRaw.end, isStr: isStr,
				})
			}
			ctx.nums[ni].vals = append(ctx.nums[ni].vals, scVal)
		}
	}
	s.maskRows = base + kept
	return nil
}

type rawSpanRange struct{ start, end int }

func convertMaskPointValue(
	cv storeio.CompactPointValue,
	needsRaw bool,
	textBuf *[]byte,
) (scalar, bool, bool, rawSpanRange) {
	switch cv.Kind {
	case storeio.CompactPointMissing:
		return scalar{}, false, false, rawSpanRange{}
	case storeio.CompactPointNull:
		return scalar{kind: kindNull, raw: nullBytes}, false, false, rawSpanRange{}
	case storeio.CompactPointBool:
		if cv.BoolVal {
			return scalar{kind: kindBool, bval: true, raw: trueBytes}, false, false, rawSpanRange{}
		}
		return scalar{kind: kindBool, bval: false, raw: falseBytes}, false, false, rawSpanRange{}
	case storeio.CompactPointInt64:
		if !needsRaw {
			return scalar{kind: kindNumber, isInt: true, ival: cv.IntVal}, false, false, rawSpanRange{}
		}
		start := len(*textBuf)
		*textBuf = strconv.AppendInt(*textBuf, cv.IntVal, 10)
		return scalar{}, true, false, rawSpanRange{start: start, end: len(*textBuf)}
	case storeio.CompactPointString:
		start := len(*textBuf)
		*textBuf = append(*textBuf, cv.Raw...)
		return scalar{}, true, true, rawSpanRange{start: start, end: len(*textBuf)}
	case storeio.CompactPointRaw:
		start := len(*textBuf)
		*textBuf = append(*textBuf, cv.Raw...)
		return scalar{}, true, false, rawSpanRange{start: start, end: len(*textBuf)}
	default:
		return scalar{}, false, false, rawSpanRange{}
	}
}
