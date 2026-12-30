package query

import (
	"bytes"
	"cmp"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

type fused2WayRow struct {
	sortStr bool
	sortInt int64
	sortOff int
	sortLen int
	tieStr  bool
	tieInt  int64
	tieOff  int
	tieLen  int
	aOff    int // offset into state.aVals
}

func decodeTwoWaySortKey(cv storeio.CompactPointValue) (isStr bool, iv int64, ok bool) {
	switch cv.Kind {
	case storeio.CompactPointInt64:
		return false, cv.IntVal, true
	case storeio.CompactPointString:
		return true, 0, true
	default:
		return false, 0, false
	}
}

func compareOrderKey(
	aStr, bStr bool,
	aInt, bInt int64,
	aOff, aLen, bOff, bLen int,
	text []byte,
	desc bool,
) (int, bool) {
	if aStr != bStr {
		return 0, false
	}
	var c int
	if aStr {
		c = bytes.Compare(text[aOff:aOff+aLen], text[bOff:bOff+bLen])
	} else {
		c = cmp.Compare(aInt, bInt)
	}
	if desc {
		c = -c
	}
	return c, true
}

func (s *inljFusedPKState) compareTwoWayRows(a, b fused2WayRow) int {
	c, ok := compareOrderKey(a.sortStr, b.sortStr, a.sortInt, b.sortInt, a.sortOff, a.sortLen, b.sortOff, b.sortLen, s.aRowsText, s.plan.bSortDesc)
	if !ok {
		s.declined = true
		return 0
	}
	if c != 0 || !s.plan.hasTie {
		return c
	}
	c, ok = compareOrderKey(a.tieStr, b.tieStr, a.tieInt, b.tieInt, a.tieOff, a.tieLen, b.tieOff, b.tieLen, s.aRowsText, s.plan.tieDesc)
	if !ok {
		s.declined = true
		return 0
	}
	return c
}

// tryRunFused2WayInnerPK executes eligible 2-table (A INNER JOIN B by full PK)
// ORDER BY (A cols) LIMIT K queries directly into e.Result without building
// intermediate JSON documents, relationSpools, or running extractRelationValues.
func (s *Statement) tryRunFused2WayInnerPK(
	e *Exec,
	src Source,
	args []any,
	frame *statementFrame,
) (Cursor, bool, error) {
	if s.nested == nil || s.nested.window != nil || s.nested.set != nil ||
		s.nested.scalar != nil || s.nested.derived != nil || s.nested.cte != nil ||
		len(s.nested.subqueries) != 0 || len(s.nested.decorrelated) != 0 ||
		s.nested.relationJoin == nil {
		return Cursor{}, false, nil
	}
	j := s.nested.relationJoin
	if !j.provenDomains || len(j.operands) != 2 || len(j.stages) != 1 || s.tree == nil {
		return Cursor{}, false, nil
	}
	tree := s.tree
	if len(tree.Columns) == 0 || len(s.names) != len(tree.Columns) {
		return Cursor{}, false, nil
	}
	limitVal, ok := fusedQueryLimit(s, args, maxFusedLeftPKLimit)
	if !ok {
		return Cursor{}, false, nil
	}
	idxSource := j.resolveJoinIndexSource(e, src)
	if idxSource == nil {
		return Cursor{}, false, nil
	}
	st := j.resetINLJFilters(s)
	var bBatch BatchJoinKeyProber
	fs, aProj, _, _, aProjKeys, bProjKeys, ok := j.planFusedAB(true, idxSource, args, limitVal, e.Options.Cancel, &bBatch)
	if !ok {
		return Cursor{}, false, nil
	}
	plan := &fs.plan
	if residual, covered := findFusedResidualWhere(st.whereConjuncts, st.operandFilters[plan.aOpIdx].exprs, st.operandFilters[plan.bOpIdx].exprs); !covered || residual != nil {
		return Cursor{}, false, nil
	}
	ord0Src, ord0Key, ok := parseTopLevelOrderPath(tree.OrderBy[0])
	if !ok || ord0Src != plan.aOpIdx {
		return Cursor{}, false, nil
	}
	plan.bSortDesc = tree.OrderBy[0].Desc
	if len(tree.OrderBy) == 2 {
		tieSrc, tk, tok := parseTopLevelOrderPath(tree.OrderBy[1])
		if !tok || tieSrc != plan.aOpIdx {
			return Cursor{}, false, nil
		}
		plan.hasTie, plan.tieDesc = true, tree.OrderBy[1].Desc
		if aProjKeys, plan.tieColIdx, ok = addUniqueKey(aProjKeys, tk); !ok {
			return Cursor{}, false, nil
		}
	}
	if aProjKeys, plan.bSortColIdx, ok = addUniqueKey(aProjKeys, ord0Key); !ok {
		return Cursor{}, false, nil
	}
	outSpecs := fs.outSpecs[:0]
	if cap(outSpecs) < len(tree.Columns) {
		outSpecs = make([]inljLeftPKEmitSpec, len(tree.Columns))
	} else {
		outSpecs = outSpecs[:len(tree.Columns)]
	}
	fs.outSpecs = outSpecs
	for i := range tree.Columns {
		col := &tree.Columns[i]
		if col.Agg != sqlast.AggNone || col.Window != nil || col.Scalar != nil {
			return Cursor{}, false, nil
		}
		srcIdx, key, pathOK := topLevelPathKey(col.Path)
		if !pathOK || (srcIdx != plan.aOpIdx && srcIdx != plan.bOpIdx) {
			return Cursor{}, false, nil
		}
		if ci, okC := j.findFusedConstForEq(st.operandFilters[srcIdx].eqs, key, args, fs); okC {
			outSpecs[i] = inljLeftPKEmitSpec{kind: leftPKEmitConst, idx: ci}
			continue
		}
		if srcIdx == plan.bOpIdx {
			if spec, isKey := findFusedKeySpec(&plan.bKeySpecs, plan.matchB.arity, key); isKey {
				outSpecs[i] = inljLeftPKEmitSpec{kind: emitKindForKeySource(spec.kind), idx: spec.idx}
				continue
			}
		}
		var idx int
		if srcIdx == plan.aOpIdx {
			aProjKeys, idx, ok = addUniqueKey(aProjKeys, key)
			outSpecs[i] = inljLeftPKEmitSpec{kind: leftPKEmitA, idx: idx}
		} else {
			bProjKeys, idx, ok = addUniqueKey(bProjKeys, key)
			outSpecs[i] = inljLeftPKEmitSpec{kind: leftPKEmitB, idx: idx}
		}
		if !ok {
			return Cursor{}, false, nil
		}
	}
	plan.aProjKeys, plan.bProjKeys, plan.outSpecs = aProjKeys, bProjKeys, outSpecs
	fs.aProjKeysBuf, fs.bProjKeysBuf = aProjKeys, bProjKeys
	return s.probeAndEmit2WayInnerPK(e, j, fs, aProj, bBatch)
}

func (s *Statement) probeAndEmit2WayInnerPK(
	e *Exec,
	j *statementRelationJoin,
	fs *inljFusedPKState,
	aProj ProjectedIndexKeyProber,
	bBatch BatchJoinKeyProber,
) (Cursor, bool, error) {
	plan := &fs.plan
	if ok, err := j.runFusedAProbe(fs, aProj, s.args); err != nil || !ok {
		return Cursor{}, false, err
	}
	if len(fs.twoWayRow) > 1 {
		slices.SortFunc(fs.twoWayRow, fs.compareTwoWayRows)
		if fs.declined {
			return Cursor{}, false, nil
		}
	}

	bBatch.BeginPrimaryBatch()
	defer bBatch.EndPrimaryBatch()

	bArity, bCols := plan.matchB.arity, len(plan.bProjKeys)
	bFast := plan.bFastPreds[:plan.bFastPredCount]
	outSpecs := plan.outSpecs
	numOut, limitVal := len(outSpecs), plan.limit
	decline := func() (Cursor, bool, error) {
		e.clearBorrowedViews()
		return Cursor{}, false, nil
	}

	s.prepareRouterResult(&e.Result, min(limitVal, len(fs.twoWayRow)))
	emitted := 0
	for start := 0; start < len(fs.twoWayRow) && emitted < limitVal; {
		end := min(len(fs.twoWayRow), start+(limitVal-emitted))
		batchN := end - start
		fs.bAsk = resize(fs.bAsk, batchN*bArity)
		for bi := 0; bi < batchN; bi++ {
			row := &fs.twoWayRow[start+bi]
			bProbeable, ok := fs.buildPKProbeKeys(bArity, &plan.bKeySpecs, fs.aVals[row.aOff:], nil, &fs.bKeys)
			if !ok || !bProbeable {
				return decline()
			}
			copy(fs.bAsk[bi*bArity:(bi+1)*bArity], fs.bKeys[:bArity])
		}
		if err := fs.probeBProjected(batchN); err != nil {
			e.clearBorrowedViews()
			if fs.declined {
				return Cursor{}, false, nil
			}
			return Cursor{}, false, err
		}

		for bi := 0; bi < batchN && emitted < limitVal; bi++ {
			if !fs.bFound[bi] {
				continue
			}
			bBase := bi * bCols
			keepB, ok := evalFusedFastLocalPreds(fs.bVals[bBase:bBase+bCols], bFast)
			if !ok {
				return decline()
			}
			if !keepB {
				continue
			}
			row := &fs.twoWayRow[start+bi]
			for ci := 0; ci < numOut; ci++ {
				spec := outSpecs[ci]
				var cell Cell
				cellOK := true
				switch spec.kind {
				case leftPKEmitConst:
					cell = routerCellFromKV(&e.Result.fileData, fs.consts[spec.idx])
				case leftPKEmitA:
					cell = routerCellFromCompact(&e.Result.fileData, fs.aVals[row.aOff+spec.idx], fs.aRowsText)
				case leftPKEmitB:
					cell, cellOK = routerCellFromProjected(&e.Result.fileData, fs.bVals[bBase+spec.idx])
				}
				if !cellOK {
					return decline()
				}
				e.Result.Columns[ci].Cells[emitted] = cell
			}
			emitted++
		}
		start = end
	}

	for ci := 0; ci < numOut; ci++ {
		e.Result.Columns[ci].Cells = e.Result.Columns[ci].Cells[:emitted]
	}
	e.Result.RowCount = emitted
	j.lastAlgorithm[0] = joinAlgoIndexNestedLoop
	j.lastProbes[0] = fs.probes
	j.lastPairs[0] = uint64(emitted)
	e.Stats.Workers = 1
	e.Stats.ProjectedRows = uint64(emitted)
	return s.routerCursor(&e.Result, emitted), true, nil
}
