package query

import (
	"cmp"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

type leftPKOrderedRow struct {
	sortVal int64
	row     int32
}

func evalLeftPKCmp(op sqlast.CmpOp, a, b int64) (bool, bool) {
	switch op {
	case sqlast.OpGt:
		return a > b, true
	case sqlast.OpGe:
		return a >= b, true
	case sqlast.OpLt:
		return a < b, true
	case sqlast.OpLe:
		return a <= b, true
	case sqlast.OpEq:
		return a == b, true
	default:
		return false, false
	}
}

func (s *inljFusedPKState) joinBatch() error {
	if s.rows == 0 {
		return nil
	}
	defer s.resetBatch()
	p := &s.plan
	bFast := p.bFastPreds[:p.bFastPredCount]
	bProj := p.bProjKeys

	if err := s.probeBProjected(s.rows); err != nil {
		return err
	}

	s.order = s.order[:0]
	for i := range s.rows {
		if s.cancel != nil {
			if err := s.cancel.checkpoint(i); err != nil {
				return err
			}
		}
		if !s.bFound[i] {
			continue
		}
		bVals := s.bVals[i*len(bProj) : (i+1)*len(bProj)]
		keepB, ok := evalFusedFastLocalPreds(bVals, bFast)
		if !ok {
			return s.decline()
		}
		if !keepB {
			continue
		}
		cmpVal, sortVal := &bVals[p.bCmpColIdx], &bVals[p.bSortColIdx]
		if cmpVal.Missing || cmpVal.Kind == TypeNull {
			continue
		}
		if cmpVal.Kind != TypeNumber || sortVal.Missing || sortVal.Kind != TypeNumber {
			return s.decline()
		}
		s.order = append(s.order, leftPKOrderedRow{sortVal: sortVal.Int64, row: int32(i)})
	}

	if p.bSortDesc {
		slices.SortFunc(s.order, func(a, b leftPKOrderedRow) int { return cmp.Compare(b.sortVal, a.sortVal) })
	} else {
		slices.SortFunc(s.order, func(a, b leftPKOrderedRow) int { return cmp.Compare(a.sortVal, b.sortVal) })
	}
	chunk := max(p.limit, leftPKFirstRows)
	for left := s.order; len(left) != 0; chunk *= 2 {
		n := min(chunk, len(left))
		if s.heapLen >= p.limit {
			worst := s.heap[0].sortVal
			for i := range n {
				if v := left[i].sortVal; v != worst && (v < worst) == p.bSortDesc {
					n, left = i, left[:i]
					break
				}
			}
		}
		if err := s.joinRows(left[:n]); err != nil {
			return err
		}
		left = left[n:]
	}
	return nil
}

func (s *inljFusedPKState) extractLeftPKTie(aVals []storeio.CompactPointValue, bVals []JoinProjectedValue) (isStr bool, iv int64, tb []byte, ok bool) {
	if s.plan.tieFromA {
		cv := aVals[s.plan.tieColIdx]
		switch cv.Kind {
		case storeio.CompactPointString:
			_, _, tb = unpackCompactString(cv, s.aRowsText)
			return true, 0, tb, true
		case storeio.CompactPointInt64:
			return false, cv.IntVal, nil, true
		default:
			return false, 0, nil, false
		}
	}
	jv := bVals[s.plan.tieColIdx]
	if jv.Missing || jv.Kind == TypeNull {
		return false, 0, nil, false
	}
	switch jv.Kind {
	case TypeString:
		return true, 0, jv.Text, true
	case TypeNumber:
		return false, jv.Int64, nil, true
	default:
		return false, 0, nil, false
	}
}

func (s *inljFusedPKState) joinRows(rows []leftPKOrderedRow) error {
	p := &s.plan
	cArity := p.matchC.arity
	aProj, bProj, cProj := p.aProjKeys, p.bProjKeys, p.cProjKeys
	slices.SortFunc(rows, func(a, b leftPKOrderedRow) int { return cmp.Compare(a.row, b.row) })

	s.keys = s.keys[:0]
	s.cAt = resize(s.cAt, len(rows))
	cRows := 0
	for i := range rows {
		row := int(rows[i].row)
		aVals := s.aVals[row*len(aProj) : (row+1)*len(aProj)]
		bVals := s.bVals[row*len(bProj) : (row+1)*len(bProj)]
		cProbeable, ok := s.buildPKProbeKeys(cArity, &p.cKeySpecs, aVals, bVals, &s.cKeys)
		if !ok {
			return s.decline()
		}
		s.cAt[i] = -1
		if cProbeable {
			s.keys = append(s.keys, s.cKeys[:cArity]...)
			s.cAt[i] = int32(cRows)
			cRows++
		}
	}

	s.cVals, s.cFound = resize(s.cVals, cRows), resize(s.cFound, cRows)
	if cRows != 0 {
		s.probes += uint64(cRows)
		if ok, err := s.cBatch.ProbePrimaryProjectedMany(s.keys, cProj, s.cVals, s.cFound); err != nil {
			return err
		} else if !ok {
			return s.decline()
		}
	}

	for i := range rows {
		row := int(rows[i].row)
		aVals := s.aVals[row*len(aProj) : (row+1)*len(aProj)]
		bVals := s.bVals[row*len(bProj) : (row+1)*len(bProj)]
		bCmpVal, bSortVal := bVals[p.bCmpColIdx].Int64, rows[i].sortVal

		cHasRow, cIsNull, cVal := false, true, p.cDefault
		if at := s.cAt[i]; at >= 0 && s.cFound[at] {
			cHasRow = true
			if cv := s.cVals[at]; !cv.Missing && cv.Kind != TypeNull {
				if cv.Kind != TypeNumber {
					return s.decline()
				}
				cIsNull, cVal = false, cv.Int64
			}
		}
		matched, opOK := evalLeftPKCmp(p.bCmpOp, bCmpVal, cVal)
		if !opOK {
			return s.decline()
		}
		if !matched {
			continue
		}
		s.pairs++

		var tieStr bool
		var tieInt int64
		var tieBytes []byte
		if p.hasTie {
			var ok bool
			if tieStr, tieInt, tieBytes, ok = s.extractLeftPKTie(aVals, bVals); !ok {
				return s.decline()
			}
		}
		if s.heapLen >= p.limit {
			root := &s.heap[0]
			if !s.better(bSortVal, tieStr, tieInt, tieBytes, root.sortVal, root.tieStr, root.tieInt, root.tieBytes()) {
				continue
			}
		}

		inserting := s.heapLen < p.limit
		var dst *inljLeftPKHeapEntry
		if inserting {
			if s.heapLen >= len(s.heap) {
				s.heap = append(s.heap, inljLeftPKHeapEntry{})
			}
			dst = &s.heap[s.heapLen]
		} else {
			dst = &s.heap[0]
		}
		dst.sortVal, dst.tieStr, dst.tieInt = bSortVal, tieStr, tieInt
		if tieStr {
			dst.tieBuf = append(dst.tieBuf[:0], tieBytes...)
			dst.tieLen = len(tieBytes)
		} else {
			dst.tieLen = 0
		}
		dst.cHasRow, dst.cIsNull, dst.cVal = cHasRow, cIsNull, cVal
		dst.aText = dst.aText[:0]
		for ai := range aVals {
			hv, ok := compactPointToHeapVal(&aVals[ai], s.aRowsText, &dst.aText)
			if !ok {
				return s.decline()
			}
			dst.aVals[ai] = hv
		}
		dst.bText = dst.bText[:0]
		for bi := range len(bProj) {
			hv, ok := projectedToHeapVal(bVals[bi], &dst.bText)
			if !ok {
				return s.decline()
			}
			dst.bVals[bi] = hv
		}
		if inserting {
			s.heapLen++
			s.siftUp(s.heapLen - 1)
		} else {
			s.siftDown(0)
		}
	}
	return nil
}

func (j *statementRelationJoin) tryRunFused3WayLeftPK(
	owner *Statement,
	parent *Exec,
	idxSource IndexedJoinSource,
	args []any,
	frame *statementFrame,
) (Source, bool, error) {
	if !j.provenDomains || idxSource == nil || owner == nil || owner.tree == nil ||
		len(j.operands) != 3 || len(j.stages) != 2 || j.inlj == nil {
		return Source{}, false, nil
	}
	limitVal, ok := fusedQueryLimit(owner, args, maxFusedLeftPKLimit)
	if !ok {
		return Source{}, false, nil
	}
	st := j.inlj
	var bBatch BatchJoinKeyProber
	fs, aProj, _, stage1, aProjKeys, bProjKeys, ok := j.planFusedAB(false, idxSource, args, limitVal, parent.Options.Cancel, &bBatch)
	if !ok {
		return Source{}, false, nil
	}
	plan := &fs.plan
	if !j.operands[plan.cOpIdx].physical || stage1.ref.Join != sqlast.JoinLeft ||
		len(stage1.using) != 0 || (stage1.ref.On != nil && stage1.ref.On.Residual) ||
		len(st.operandFilters[plan.cOpIdx].exprs) != 0 {
		return Source{}, false, nil
	}
	cProber, okC := idxSource.JoinProber(j.operands[plan.cOpIdx].ref.Name)
	cBatch, hasCBatch := cProber.(BatchJoinKeyProber)
	cExact, hasCExact := cProber.(ExactPrimaryKeyProber)
	if !okC || cProber == nil || !hasCBatch || !hasCExact || !cExact.ExactPrimaryKeyMatch() {
		return Source{}, false, nil
	}
	sp1 := &st.stagePlans[1]
	matchC := sp1.match
	if !sp1.planned || !matchC.index.Primary || !matchC.fullMatch {
		st.indexesBuf = cProber.AppendJoinIndexes(st.indexesBuf[:0])
		var matchedC bool
		if matchC, matchedC = stage1.matchJoinIndex(st.indexesBuf, nil); !matchedC || !matchC.index.Primary || !matchC.fullMatch {
			return Source{}, false, nil
		}
	}
	plan.matchC, fs.cBatch = matchC, cBatch

	residual, covered := findFusedResidualWhere(st.whereConjuncts, st.operandFilters[plan.aOpIdx].exprs, st.operandFilters[plan.bOpIdx].exprs)
	if !covered || residual == nil || residual.Kind != sqlast.ExprScalarCompare || residual.Negated {
		return Source{}, false, nil
	}
	var bCmpKey, cColKey string
	var bCmpOp sqlast.CmpOp
	var cDefault int64
	if s1, k1, ok := parseTopLevelScalarPath(residual.ScalarLeft); ok && s1 == plan.bOpIdx {
		s2, k2, def, ok2 := parseCoalesceInt64(residual.ScalarRight)
		if !ok2 || s2 != plan.cOpIdx {
			return Source{}, false, nil
		}
		bCmpKey, cColKey, cDefault, bCmpOp = k1, k2, def, residual.Op
	} else if s2, k2, ok := parseTopLevelScalarPath(residual.ScalarRight); ok && s2 == plan.bOpIdx {
		s1, k1, def, ok1 := parseCoalesceInt64(residual.ScalarLeft)
		rop, rok := reverseCmpOp(residual.Op)
		if !ok1 || !rok || s1 != plan.cOpIdx {
			return Source{}, false, nil
		}
		bCmpKey, cColKey, cDefault, bCmpOp = k2, k1, def, rop
	} else {
		return Source{}, false, nil
	}
	if _, validOp := evalLeftPKCmp(bCmpOp, 0, 0); !validOp {
		return Source{}, false, nil
	}
	tree := owner.tree
	ord0Src, bSortKey, ok := parseTopLevelOrderPath(tree.OrderBy[0])
	if !ok || ord0Src != plan.bOpIdx {
		return Source{}, false, nil
	}
	plan.bCmpOp, plan.cColKey, plan.cDefault, plan.bSortDesc = bCmpOp, cColKey, cDefault, tree.OrderBy[0].Desc
	var tieKey string
	if len(tree.OrderBy) == 2 {
		tieSrc, tk, tok := parseTopLevelOrderPath(tree.OrderBy[1])
		if !tok || (tieSrc != plan.aOpIdx && tieSrc != plan.bOpIdx) {
			return Source{}, false, nil
		}
		plan.hasTie, plan.tieFromA, plan.tieDesc, tieKey = true, tieSrc == plan.aOpIdx, tree.OrderBy[1].Desc, tk
	}

	if bProjKeys, plan.bCmpColIdx, ok = addUniqueKey(bProjKeys, bCmpKey); !ok {
		return Source{}, false, nil
	}
	if bProjKeys, plan.bSortColIdx, ok = addUniqueKey(bProjKeys, bSortKey); !ok {
		return Source{}, false, nil
	}
	if plan.hasTie {
		if spec, isKey := findFusedKeySpec(&plan.bKeySpecs, plan.matchB.arity, tieKey); !plan.tieFromA && isKey && spec.kind == leftPKKeyFromA {
			plan.tieFromA, plan.tieColIdx = true, spec.idx
		} else if plan.tieFromA {
			aProjKeys, plan.tieColIdx, ok = addUniqueKey(aProjKeys, tieKey)
		} else {
			bProjKeys, plan.tieColIdx, ok = addUniqueKey(bProjKeys, tieKey)
		}
		if !ok {
			return Source{}, false, nil
		}
	}
	if !j.bindFusedKeySpecs(plan.matchC, stage1, plan.aOpIdx, plan.bOpIdx, true,
		st.operandFilters[plan.aOpIdx].eqs, nil, args, &aProjKeys, &bProjKeys, fs, &plan.cKeySpecs) {
		return Source{}, false, nil
	}
	fs.cProjKeysBuf[0] = cColKey
	plan.aProjKeys, plan.bProjKeys, plan.cProjKeys = aProjKeys, bProjKeys, fs.cProjKeysBuf[:]
	fs.aProjKeysBuf, fs.bProjKeysBuf = aProjKeys, bProjKeys

	aOut, okAO := appendOperandProjectedKeys(fs.aOutKeysBuf[:0], owner, j, -1, plan.aOpIdx)
	bOut, okBO := appendOperandProjectedKeys(fs.bOutKeysBuf[:0], owner, j, -1, plan.bOpIdx)
	cOut, okCO := appendOperandProjectedKeys(fs.cOutKeysBuf[:0], owner, j, -1, plan.cOpIdx)
	fs.aOutKeysBuf, fs.bOutKeysBuf, fs.cOutKeysBuf = aOut, bOut, cOut
	if !okAO || !okBO || !okCO || len(aOut) > MaxProjectedJoinFields ||
		len(bOut) > MaxProjectedJoinFields || len(cOut) > MaxProjectedJoinFields {
		return Source{}, false, nil
	}
	plan.aOutKeys, plan.bOutKeys, plan.cOutKeys = aOut, bOut, cOut
	if !j.compileLeftPKEmitSpecs(plan, args, fs) {
		return Source{}, false, nil
	}
	return j.execAndEmitFused3WayLeftPK(parent, fs, aProj, bBatch, cBatch, args, frame)
}

func (j *statementRelationJoin) compileLeftPKEmitSpecs(plan *inljFusedPKPlan, args []any, fs *inljFusedPKState) bool {
	st := j.inlj
	findConst := func(eqs []inljLocalEq, key string) (int, bool) {
		return j.findFusedConstForEq(eqs, key, args, fs)
	}
	for i, k := range plan.aOutKeys {
		if idx := slices.Index(plan.aProjKeys, k); idx >= 0 {
			plan.aEmit[i] = inljLeftPKEmitSpec{kind: leftPKEmitA, idx: idx}
		} else if ci, okC := findConst(st.operandFilters[plan.aOpIdx].eqs, k); okC {
			plan.aEmit[i] = inljLeftPKEmitSpec{kind: leftPKEmitConst, idx: ci}
		} else {
			return false
		}
	}
	for i, k := range plan.bOutKeys {
		if idx := slices.Index(plan.bProjKeys, k); idx >= 0 {
			plan.bEmit[i] = inljLeftPKEmitSpec{kind: leftPKEmitB, idx: idx}
		} else if spec, isKey := findFusedKeySpec(&plan.bKeySpecs, plan.matchB.arity, k); isKey {
			plan.bEmit[i] = inljLeftPKEmitSpec{kind: emitKindForKeySource(spec.kind), idx: spec.idx}
		} else if ci, okC := findConst(st.operandFilters[plan.bOpIdx].eqs, k); okC {
			plan.bEmit[i] = inljLeftPKEmitSpec{kind: leftPKEmitConst, idx: ci}
		} else {
			return false
		}
	}
	for i, k := range plan.cOutKeys {
		if k == plan.cColKey {
			plan.cEmit[i] = inljLeftPKEmitSpec{kind: leftPKEmitCCol}
			continue
		}
		spec, matched := findFusedKeySpec(&plan.cKeySpecs, plan.matchC.arity, k)
		if !matched {
			return false
		}
		plan.cEmit[i] = inljLeftPKEmitSpec{kind: emitKindForKeySource(spec.kind), idx: spec.idx}
	}
	return true
}

func (j *statementRelationJoin) execAndEmitFused3WayLeftPK(
	parent *Exec,
	fs *inljFusedPKState,
	aProj ProjectedIndexKeyProber,
	bBatch, cBatch BatchJoinKeyProber,
	args []any,
	frame *statementFrame,
) (Source, bool, error) {
	bBatch.BeginPrimaryBatch()
	defer bBatch.EndPrimaryBatch()
	cBatch.BeginPrimaryBatch()
	defer cBatch.EndPrimaryBatch()

	if ok, err := j.runFusedAProbe(fs, aProj, args); err != nil || !ok {
		return Source{}, false, err
	}

	st, plan := j.inlj, &fs.plan
	out := &j.spools[0]
	out.reset()
	if err := out.beginGrow(0, len(j.operands)); err != nil {
		return Source{}, false, err
	}
	opA, opB, opC := &j.operands[plan.aOpIdx], &j.operands[plan.bOpIdx], &j.operands[plan.cOpIdx]
	for _, op := range []*relationJoinOperand{opA, opB, opC} {
		op.spool.reset()
		op.active = 0
		if err := op.spool.beginGrow(0, 1); err != nil {
			return Source{}, false, err
		}
	}

	colA, colB, colC := j.sources[plan.aOpIdx].offset, j.sources[plan.bOpIdx].offset, j.sources[plan.cOpIdx].offset
	out.columns[colA].owner, out.columns[colB].owner, out.columns[colC].owner = &opA.spool, &opB.spool, &opC.spool

	var valsBuf [MaxProjectedJoinFields]JoinProjectedValue
	emitDoc := func(sp *relationSpool, active *int64, specs []inljLeftPKEmitSpec, entry *inljLeftPKHeapEntry, outKeys []string) (spoolCell, error) {
		for i := range len(outKeys) {
			spec := specs[i]
			switch spec.kind {
			case leftPKEmitConst:
				valsBuf[i] = joinKeyToProjected(fs.consts[spec.idx])
			case leftPKEmitA:
				valsBuf[i] = heapValToProjected(entry.aVals[spec.idx], entry.aText)
			case leftPKEmitB:
				valsBuf[i] = heapValToProjected(entry.bVals[spec.idx], entry.bText)
			case leftPKEmitCCol:
				if entry.cIsNull {
					valsBuf[i] = JoinProjectedValue{Kind: TypeNull}
				} else {
					valsBuf[i] = JoinProjectedValue{Kind: TypeNumber, Int64: entry.cVal}
				}
			}
		}
		st.projDocBuf = appendProjectedJSON(st.projDocBuf[:0], outKeys, valsBuf[:len(outKeys)])
		slabID, off, owned, aErr := sp.appendOwnedBytesGrowSpan(
			st.projDocBuf, parent.Options.Cancel, frame, "fused left pk join document", active,
		)
		if aErr != nil {
			return spoolCell{}, aErr
		}
		return sp.makeCell(kindContainer, len(owned) != 0, slabID, off, uint32(len(owned))), nil
	}

	for ri := range fs.heapLen {
		entry := &fs.heap[ri]
		cellA, errA := emitDoc(&opA.spool, &opA.active, plan.aEmit[:len(plan.aOutKeys)], entry, plan.aOutKeys)
		if errA != nil {
			j.releaseExecution(frame)
			return Source{}, false, errA
		}
		cellB, errB := emitDoc(&opB.spool, &opB.active, plan.bEmit[:len(plan.bOutKeys)], entry, plan.bOutKeys)
		if errB != nil {
			j.releaseExecution(frame)
			return Source{}, false, errB
		}
		cellC := spoolNullBytesCell()
		if entry.cHasRow {
			var errC error
			if cellC, errC = emitDoc(&opC.spool, &opC.active, plan.cEmit[:len(plan.cOutKeys)], entry, plan.cOutKeys); errC != nil {
				j.releaseExecution(frame)
				return Source{}, false, errC
			}
		}
		out.columns[colA].cells = append(out.columns[colA].cells, cellA)
		out.columns[colB].cells = append(out.columns[colB].cells, cellB)
		out.columns[colC].cells = append(out.columns[colC].cells, cellC)
	}
	out.rows, out.plannedData = fs.heapLen, out.dataLen
	j.activeBytes[0] = 0
	j.lastPairs[0], j.lastPairs[1] = uint64(fs.pairs), uint64(fs.heapLen)
	j.lastAlgorithm[0], j.lastAlgorithm[1] = joinAlgoIndexNestedLoop, joinAlgoIndexNestedLoop
	j.lastProbes[0], j.lastProbes[1] = fs.probes, 0
	j.final = out
	j.publishStats(out)
	return out.source(), true, nil
}
