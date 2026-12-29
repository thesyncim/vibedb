package query

import (
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (j *statementRelationJoin) tryRunStageINLJ(
	owner *Statement,
	parent *Exec,
	idxSource IndexedJoinSource,
	stageIdx int,
	stage *relationJoinStage,
	op *relationJoinOperand,
	opIdx int,
	rightFlipped bool,
	outer *relationSpool,
	out *relationSpool,
	args []any,
	frame *statementFrame,
) (used bool, charge int64, pairs int, probes uint64, err error) {
	if rightFlipped {
		if stage.ref.Join != sqlast.JoinRight {
			return false, 0, 0, 0, nil
		}
	} else if stage.ref.Join != sqlast.JoinInner && stage.ref.Join != sqlast.JoinLeft {
		return false, 0, 0, 0, nil
	}
	if len(stage.keys) == 0 || outer == nil {
		return false, 0, 0, 0, nil
	}
	prober, ok := idxSource.JoinProber(op.ref.Name)
	if !ok || prober == nil {
		return false, 0, 0, 0, nil
	}

	st := j.ensureINLJ()
	st.indexesBuf = prober.AppendJoinIndexes(st.indexesBuf[:0])
	if len(st.indexesBuf) == 0 {
		return false, 0, 0, 0, nil
	}

	var match inljIndexMatch
	var matched bool
	if rightFlipped {
		match, matched = stage.matchLeftIndex(st.indexesBuf)
	} else {
		var innerEqs []inljLocalEq
		if stage.ref.Join == sqlast.JoinInner && opIdx < len(st.operandFilters) && !st.operandFilters[opIdx].nullable {
			innerEqs = st.operandFilters[opIdx].eqs
		} else if stage.ref.Join == sqlast.JoinLeft && stageIdx < len(st.stagePlans) {
			innerEqs = st.stagePlans[stageIdx].leftOnEqs
		}
		match, matched = stage.matchJoinIndex(st.indexesBuf, innerEqs)
	}
	if !matched {
		return false, 0, 0, 0, nil
	}

	if !rightFlipped && stageIdx < len(st.stageFiltered) {
		st.stageFiltered[stageIdx] = true
	}
	earlyStopLimit := j.stageEarlyStopLimit(owner, stageIdx, args)
	interLimit := int64(-1)
	if frame != nil {
		interLimit = frame.intermediate.limit
	}
	if !shouldExecuteINLJ(outer.rows, prober.RowCount(), prober.EstimatedBytes(), match, earlyStopLimit, interLimit) {
		// When a projected sorted-leaf batch PK prober is active with narrow
		// projection, PK probing beats scanning + hashing an equal-or-larger inner table.
		allowBatchPK := false
		if !rightFlipped && match.index.Primary && match.fullMatch && stageIdx < len(st.stagePlans) {
			pks := st.stagePlans[stageIdx].projKeys
			if len(pks) > 0 && len(pks) <= 4 && uint64(outer.rows) <= prober.RowCount() {
				if _, ok := prober.(BatchJoinKeyProber); ok {
					allowBatchPK = true
				}
			}
		}
		if !allowBatchPK {
			if !rightFlipped && stageIdx < len(st.stageFiltered) {
				st.stageFiltered[stageIdx] = false
			}
			return false, 0, 0, 0, nil
		}
	}

	var extraWhere []*sqlast.Expr
	var projKeys []string
	if !rightFlipped && stageIdx < len(st.stagePlans) {
		extraWhere = st.stagePlans[stageIdx].extraWhere
		projKeys = st.stagePlans[stageIdx].projKeys
	}
	charge, pairs, probes, err = j.runStageINLJ(
		stage, op, prober, match, rightFlipped, extraWhere, projKeys, earlyStopLimit,
		outer, out, parent.Options, args, frame,
	)
	return true, charge, pairs, probes, err
}

func (j *statementRelationJoin) stageEarlyStopLimit(
	owner *Statement,
	stageIdx int,
	args []any,
) int {
	if owner == nil || owner.tree == nil || stageIdx != len(j.stages)-1 {
		return -1
	}
	if owner.tree.Limit == nil || len(owner.tree.OrderBy) != 0 ||
		len(owner.tree.GroupBy) != 0 || owner.tree.Distinct ||
		owner.tree.Having != nil || selectHasAggregate(owner.tree) ||
		owner.window() != nil || owner.distinctOn != nil || owner.extAgg != nil {
		return -1
	}
	// Verify every top-level WHERE conjunct has already been enforced by our
	// operand/stage filters so stopping early never returns too few rows after
	// post-join WHERE filtering.
	if owner.tree.Where != nil && !j.allWhereConjunctsCovered(owner.tree.Where) {
		return -1
	}
	limitVal, err := rowCount(owner.tree.Limit, args, "LIMIT")
	if err != nil {
		return -1
	}
	offsetVal := 0
	if owner.tree.Offset != nil {
		offsetVal, err = rowCount(owner.tree.Offset, args, "OFFSET")
		if err != nil {
			return -1
		}
	}
	bound := offsetVal + limitVal
	if bound < offsetVal {
		return -1
	}
	return bound
}

func (j *statementRelationJoin) allWhereConjunctsCovered(where *sqlast.Expr) bool {
	if j.inlj == nil {
		return false
	}
	conjuncts := j.inlj.whereConjuncts
	if len(conjuncts) == 0 && where != nil {
		return false
	}
	for _, c := range conjuncts {
		if c == nil {
			continue
		}
		covered := false
		for i := range j.inlj.operandFilters {
			if i >= len(j.inlj.operandFiltered) || !j.inlj.operandFiltered[i] {
				continue
			}
			for _, e := range j.inlj.operandFilters[i].exprs {
				if e == c {
					covered = true
					break
				}
			}
			if covered {
				break
			}
		}
		if !covered {
			for i := range j.inlj.stagePlans {
				if i >= len(j.inlj.stageFiltered) || !j.inlj.stageFiltered[i] {
					continue
				}
				for _, e := range j.inlj.stagePlans[i].extraWhere {
					if e == c {
						covered = true
						break
					}
				}
				if covered {
					break
				}
			}
		}
		if !covered {
			return false
		}
	}
	return true
}

func (j *statementRelationJoin) resolveStageConstKeys(match inljIndexMatch, args []any) (bool, error) {
	st := j.inlj
	for c := 0; c < match.arity; c++ {
		if match.sources[c].kind != inljKeyFromOperand {
			continue
		}
		val, known, err := j.joinOperand(match.sources[c].operand, args)
		if err != nil {
			return false, err
		}
		if !known || val.kind == kindNull {
			return true, nil
		}
		if val.kind == kindNumber && !val.isInt && len(val.num) > 0 {
			if len(val.num) <= len(st.stageConstText[c]) {
				n := copy(st.stageConstText[c][:], val.num)
				val.num = st.stageConstText[c][:n]
			} else {
				cp := make([]byte, len(val.num))
				copy(cp, val.num)
				val.num = cp
			}
		}
		st.stageConstKeys[c] = scalarToJoinKeyValue(val)
	}
	return false, nil
}

func (j *statementRelationJoin) stageMatchSkipsExactPKVerify(stage *relationJoinStage, prober JoinKeyProber, match inljIndexMatch) bool {
	if !j.provenDomains || !match.index.Primary || !match.fullMatch {
		return false
	}
	ep, ok := prober.(ExactPrimaryKeyProber)
	if !ok || !ep.ExactPrimaryKeyMatch() {
		return false
	}
	for k := range stage.keys {
		if stage.keys[k].right.root {
			return false
		}
		covered := false
		for c := 0; c < match.arity; c++ {
			if match.sources[c].kind == inljKeyFromJoin && match.sources[c].joinIdx == k {
				covered = true
				break
			}
		}
		if !covered {
			return false
		}
	}
	return true
}

func (j *statementRelationJoin) stageKeyBuf(n int) []scalar {
	j.probeKeys = resize(j.probeKeys, n)
	return j.probeKeys
}

func (j *statementRelationJoin) verifyStageDocKeys(stage *relationJoinStage, doc []byte, outerKeys []scalar, checkRight bool) (bool, error) {
	for k := range stage.keys {
		var (
			rv   scalar
			rErr error
		)
		if checkRight {
			j.rightText = j.rightText[:0]
			rv, rErr = extractPhysicalDocScalar(doc, stage.keys[k].right, &j.rightText)
		} else {
			j.leftText = j.leftText[:0]
			rv, rErr = extractPhysicalDocScalar(doc, stage.keys[k].left, &j.leftText)
		}
		if rErr != nil {
			return false, rErr
		}
		lVal, rVal := outerKeys[k], rv
		if !checkRight {
			lVal, rVal = rv, outerKeys[k]
		}
		eqOK, cmpErr := joinScalarsEqual(stage.keyPositions[k], stage.keyReversed[k], lVal, rVal)
		if cmpErr != nil {
			return false, cmpErr
		}
		if !eqOK {
			return false, nil
		}
	}
	return true, nil
}

func (j *statementRelationJoin) verifyAndFilterStageDoc(
	stage *relationJoinStage,
	doc []byte,
	outerKeys []scalar,
	rightFlipped bool,
	exactScalarKeys bool,
	hasResidual bool,
	extraWhere []*sqlast.Expr,
	extraAlreadyChecked bool,
	outer *relationSpool,
	orow int,
	args []any,
) (bool, error) {
	st := j.inlj
	if !exactScalarKeys {
		keysOK, err := j.verifyStageDocKeys(stage, doc, outerKeys, !rightFlipped)
		if err != nil || !keysOK {
			return false, err
		}
	}
	needExtraEval := len(extraWhere) > 0 && !extraAlreadyChecked
	if hasResidual || needExtraEval {
		st.rightScratch.extScalars = st.rightScratch.extScalars[:0]
		st.rightScratch.columns[0].cells[0] = st.rightScratch.setExternal(scalar{kind: kindContainer, raw: doc})
	}
	if hasResidual {
		var tv tri
		var rErr error
		if rightFlipped {
			tv, rErr = j.evalJoinExpr(stage, stage.ref.On.Expr, &st.rightScratch, outer, 0, orow, args)
		} else {
			tv, rErr = j.evalJoinExpr(stage, stage.ref.On.Expr, outer, &st.rightScratch, orow, 0, args)
		}
		if rErr != nil || tv != triTrue {
			return false, rErr
		}
	}
	if needExtraEval {
		for _, we := range extraWhere {
			tv, wErr := j.evalJoinExpr(stage, we, outer, &st.rightScratch, orow, 0, args)
			if wErr != nil || tv != triTrue {
				return false, wErr
			}
		}
	}
	return true, nil
}

func (j *statementRelationJoin) probeStageINLJ(
	prober JoinKeyProber,
	batchProber BatchJoinKeyProber,
	match inljIndexMatch,
	useProjBatch, exactScalarKeys, extraAllFast bool,
	projKeys []string,
	stageExtraFast []inljFastLocalPred,
) (extraAlreadyChecked bool, err error) {
	st := j.inlj
	if !match.index.Primary {
		return false, prober.ProbeIndexInto(match.index.Name, st.stageProbeKeys[:match.arity], &st.probe)
	}
	if useProjBatch && exactScalarKeys {
		found, projected, pErr := batchProber.ProbePrimaryProjectedBatch(
			st.stageProbeKeys[:match.arity], projKeys, st.projVals[:len(projKeys)],
		)
		if pErr != nil {
			return false, pErr
		}
		if projected {
			if found {
				keep := true
				if extraAllFast {
					keep, _ = evalFusedFastLocalPreds(st.projVals[:len(projKeys)], stageExtraFast)
					extraAlreadyChecked = true
				}
				if keep {
					st.projDocBuf = appendProjectedJSON(st.projDocBuf[:0], projKeys, st.projVals[:len(projKeys)])
					st.probe.AppendDocument(st.projDocBuf)
				}
			}
			return extraAlreadyChecked, nil
		}
	}
	if batchProber != nil {
		_, err = batchProber.ProbePrimaryBatchInto(st.stageProbeKeys[:match.arity], &st.probe)
		return false, err
	}
	_, err = prober.ProbePrimaryInto(st.stageProbeKeys[:match.arity], &st.probe)
	return false, err
}

func (j *statementRelationJoin) runStageINLJ(
	stage *relationJoinStage,
	op *relationJoinOperand,
	prober JoinKeyProber,
	match inljIndexMatch,
	rightFlipped bool,
	extraWhere []*sqlast.Expr,
	projKeys []string,
	earlyStopLimit int,
	outer *relationSpool,
	out *relationSpool,
	options ExecOptions,
	args []any,
	frame *statementFrame,
) (charge int64, pairs int, probes uint64, err error) {
	cancel := options.Cancel
	if err := cancel.err(); err != nil {
		return 0, 0, 0, err
	}
	pairLimit, err := normalizeJoinPairBytes(options)
	if err != nil {
		return 0, 0, 0, err
	}

	op.spool.reset()
	op.active = 0
	op.bound = nil
	if err := out.beginGrow(0, stage.outputColumns); err != nil {
		return 0, 0, 0, err
	}
	if outer.rows == 0 || earlyStopLimit == 0 {
		out.rows = 0
		out.plannedData = 0
		return 0, 0, 0, nil
	}

	st := j.inlj
	if !rightFlipped {
		constNull, cErr := j.resolveStageConstKeys(match, args)
		if cErr != nil {
			return 0, 0, 0, cErr
		}
		if constNull {
			rowCellBytes := saturatedProduct(int64(stage.outputColumns), joinSpoolCellBytes)
			hasUsing := len(stage.using) != 0
			if err := st.rightScratch.beginGrow(1, 1); err != nil {
				return 0, 0, 0, err
			}
			st.rightScratch.rows = 1
			if stage.ref.Join == sqlast.JoinLeft {
				for orow := 0; orow < outer.rows; orow++ {
					if err := cancel.checkpoint(orow); err != nil {
						out.reset()
						frame.intermediate.release(charge)
						return 0, 0, 0, err
					}
					nextPairs, emitErr := j.emitStageINLJPair(
						stage, op, outer, out, orow, nil, false, rightFlipped, hasUsing,
						pairs, pairLimit, rowCellBytes, &charge, cancel, frame,
					)
					if emitErr != nil {
						out.reset()
						frame.intermediate.release(charge)
						return 0, 0, 0, emitErr
					}
					pairs = nextPairs
					if earlyStopLimit >= 0 && pairs >= earlyStopLimit {
						break
					}
				}
			}
			out.rows = pairs
			out.plannedData = out.dataLen
			return charge, pairs, 0, nil
		}
	}

	rowCellBytes := saturatedProduct(int64(stage.outputColumns), joinSpoolCellBytes)
	isOuter := rightFlipped || stage.ref.Join == sqlast.JoinLeft
	hasResidual := stage.ref.On != nil && stage.ref.On.Expr != nil && stage.ref.On.Residual
	hasUsing := len(stage.using) != 0

	if err := st.rightScratch.beginGrow(1, 1); err != nil {
		return 0, 0, 0, err
	}
	st.rightScratch.rows = 1

	emitUnmatched := func(orow int) error {
		nextPairs, emitErr := j.emitStageINLJPair(
			stage, op, outer, out, orow, nil, false, rightFlipped, hasUsing,
			pairs, pairLimit, rowCellBytes, &charge, cancel, frame,
		)
		if emitErr != nil {
			return emitErr
		}
		pairs = nextPairs
		return nil
	}
	fail := func(e error) (int64, int, uint64, error) {
		out.reset()
		frame.intermediate.release(charge)
		return 0, 0, probes, e
	}

	outerKeys := j.stageKeyBuf(len(stage.keys))

	skipExactPKVerify := !rightFlipped && j.stageMatchSkipsExactPKVerify(stage, prober, match)
	var batchProber BatchJoinKeyProber
	if !rightFlipped && match.index.Primary && match.fullMatch {
		if bp, ok := prober.(BatchJoinKeyProber); ok {
			batchProber = bp
			batchProber.BeginPrimaryBatch()
			defer batchProber.EndPrimaryBatch()
		}
	}
	useProjBatch := !rightFlipped && batchProber != nil && skipExactPKVerify && len(projKeys) > 0 && len(projKeys) <= MaxProjectedJoinFields

	var stageExtraBuf [8]inljFastLocalPred
	var stageExtraFast []inljFastLocalPred
	extraAllFast := false
	if useProjBatch && len(extraWhere) > 0 {
		if cnt, ok := j.compileFastLocalExprs(extraWhere, args, &stageExtraBuf); ok && mapFastPredCols(stageExtraBuf[:cnt], projKeys) {
			stageExtraFast = stageExtraBuf[:cnt]
			extraAllFast = true
		}
	}

	for orow := 0; orow < outer.rows; orow++ {
		if cancel != nil {
			if err := cancel.checkpoint(orow); err != nil {
				return fail(err)
			}
		}
		j.probeText = j.probeText[:0]
		allKnown := true
		for k := range stage.keys {
			keyPath := stage.keys[k].left
			if rightFlipped {
				keyPath = stage.keys[k].right
			}
			val, keyErr := outer.joinPathScalar(orow, keyPath, &j.probeText)
			if keyErr != nil {
				return fail(keyErr)
			}
			outerKeys[k] = val
			if val.kind == kindNull {
				allKnown = false
			}
		}
		if !allKnown {
			if isOuter {
				if err := emitUnmatched(orow); err != nil {
					return fail(err)
				}
				if earlyStopLimit >= 0 && pairs >= earlyStopLimit {
					break
				}
			}
			continue
		}

		probeable := true
		exactScalarKeys := skipExactPKVerify
		for c := 0; c < match.arity; c++ {
			src := match.sources[c]
			kv := st.stageConstKeys[c]
			if rightFlipped || src.kind == inljKeyFromJoin {
				kv = scalarToJoinKeyValue(outerKeys[src.joinIdx])
				if kv.Kind == TypeNull || kv.Kind == TypeJSON || kv.Kind == TypeAny {
					probeable = false
					break
				}
			}
			if exactScalarKeys && kv.Kind != TypeBool && kv.Kind != TypeString && (kv.Kind != TypeNumber || !kv.IsInt) {
				exactScalarKeys = false
			}
			st.stageProbeKeys[c] = kv
		}

		matched := false
		if probeable {
			st.probe.Reset()
			probes++
			extraAlreadyChecked, pErr := j.probeStageINLJ(prober, batchProber, match, useProjBatch, exactScalarKeys, extraAllFast, projKeys, stageExtraFast)
			if pErr != nil {
				return fail(pErr)
			}
			for d := 0; d < st.probe.Count(); d++ {
				doc := st.probe.Document(d)
				keep, vErr := j.verifyAndFilterStageDoc(stage, doc, outerKeys, rightFlipped, exactScalarKeys, hasResidual, extraWhere, extraAlreadyChecked, outer, orow, args)
				if vErr != nil {
					return fail(vErr)
				}
				if !keep {
					continue
				}
				matched = true
				nextPairs, emitErr := j.emitStageINLJPair(
					stage, op, outer, out, orow, doc, true, rightFlipped, hasUsing,
					pairs, pairLimit, rowCellBytes, &charge, cancel, frame,
				)
				if emitErr != nil {
					return fail(emitErr)
				}
				pairs = nextPairs
				if earlyStopLimit >= 0 && pairs >= earlyStopLimit {
					break
				}
			}
		}
		if !matched && isOuter {
			if err := emitUnmatched(orow); err != nil {
				return fail(err)
			}
		}
		if earlyStopLimit >= 0 && pairs >= earlyStopLimit {
			break
		}
	}

	out.rows = pairs
	out.plannedData = out.dataLen
	return charge, pairs, probes, cancel.err()
}

func (j *statementRelationJoin) emitINLJUsing(
	stage *relationJoinStage,
	op *relationJoinOperand,
	left, right *relationSpool,
	out *relationSpool,
	lrow, rrow int,
	hasScratch bool,
	scratchScalar scalar,
	scratchOnLeft bool,
	cancel *CancelFlag,
	frame *statementFrame,
	resource string,
) error {
	st := j.inlj
	if hasScratch {
		st.rightScratch.extScalars = st.rightScratch.extScalars[:0]
		st.rightScratch.columns[0].cells[0] = st.rightScratch.setExternal(scratchScalar)
		if scratchOnLeft {
			left, lrow = &st.rightScratch, 0
		} else {
			right, rrow = &st.rightScratch, 0
		}
	} else if scratchOnLeft {
		lrow = -1
	} else {
		rrow = -1
	}
	for u := range stage.using {
		val, uErr := j.usingValue(stage, left, right, u, lrow, rrow)
		if uErr != nil {
			return uErr
		}
		if relationJoinOwnsDecodedText(val) {
			ownedText, tErr := op.spool.appendOwnedBytesGrow(byteview.Bytes(val.sval), cancel, frame, resource, &op.active)
			if tErr != nil {
				return tErr
			}
			val.sval = byteview.String(ownedText)
		}
		ord := stage.using[u].ordinal
		out.columns[ord].cells = append(out.columns[ord].cells, out.cellFromOwnedScalar(val))
	}
	return nil
}

func (j *statementRelationJoin) prepareINLJDocCell(
	op *relationJoinOperand,
	doc []byte,
	hasDoc bool,
	cancel *CancelFlag,
	frame *statementFrame,
	resource string,
) (spoolCell, scalar, error) {
	if !hasDoc {
		return spoolNullBytesCell(), scalar{kind: kindNull, raw: nullBytes}, nil
	}
	slabID, off, owned, copyErr := op.spool.appendOwnedBytesGrowSpan(doc, cancel, frame, resource, &op.active)
	if copyErr != nil {
		return spoolCell{}, scalar{}, copyErr
	}
	return op.spool.makeCell(kindContainer, len(owned) != 0, slabID, off, uint32(len(owned))), scalar{kind: kindContainer, raw: owned}, nil
}

func (j *statementRelationJoin) emitStageINLJPair(
	stage *relationJoinStage,
	op *relationJoinOperand,
	outer *relationSpool,
	out *relationSpool,
	orow int,
	doc []byte,
	hasDoc bool,
	rightFlipped bool,
	hasUsing bool,
	pairs int,
	pairLimit int64,
	rowCellBytes int64,
	charge *int64,
	cancel *CancelFlag,
	frame *statementFrame,
) (int, error) {
	next, pairErr := relationJoinNextPair(0, pairs, pairLimit)
	if pairErr != nil {
		return pairs, pairErr
	}
	relRes, docRes, usingRes := "index nested-loop join relation", "index nested-loop join document", "index nested-loop join USING text"
	if rightFlipped {
		relRes, docRes, usingRes = "index nested-loop right join relation", "index nested-loop right join document", "index nested-loop right join USING text"
	}
	if err := frame.reserveSpoolBytes(relRes, charge, rowCellBytes); err != nil {
		return pairs, err
	}
	docCell, docScalar, err := j.prepareINLJDocCell(op, doc, hasDoc, cancel, frame, docRes)
	if err != nil {
		return pairs, err
	}

	if rightFlipped {
		out.columns[0].owner = &op.spool
		out.columns[0].cells = append(out.columns[0].cells, docCell)
		for col := 0; col < len(outer.columns); col++ {
			out.columns[stage.rightOffset+col].owner = outer.colOwner(col)
			out.columns[stage.rightOffset+col].cells = append(out.columns[stage.rightOffset+col].cells, outer.columns[col].cells[orow])
		}
		if hasUsing {
			if err := j.emitINLJUsing(stage, op, &j.inlj.rightScratch, outer, out, 0, orow, hasDoc, docScalar, true, cancel, frame, usingRes); err != nil {
				return pairs, err
			}
		}
		return next, nil
	}

	if len(stage.leftOutOffsets) != 0 {
		for col, dst := range stage.leftOutOffsets {
			out.columns[dst].owner = outer.colOwner(col)
			out.columns[dst].cells = append(out.columns[dst].cells, outer.columns[col].cells[orow])
		}
		dst := stage.rightOutOffsets[0]
		out.columns[dst].owner = &op.spool
		out.columns[dst].cells = append(out.columns[dst].cells, docCell)
		return next, nil
	}
	for col := 0; col < stage.leftColumns; col++ {
		out.columns[col].owner = outer.colOwner(col)
		out.columns[col].cells = append(out.columns[col].cells, outer.columns[col].cells[orow])
	}
	out.columns[stage.rightOffset].owner = &op.spool
	out.columns[stage.rightOffset].cells = append(out.columns[stage.rightOffset].cells, docCell)
	if hasUsing {
		if err := j.emitINLJUsing(stage, op, outer, &j.inlj.rightScratch, out, orow, 0, hasDoc, docScalar, false, cancel, frame, usingRes); err != nil {
			return pairs, err
		}
	}
	return next, nil
}

func extractPhysicalDocScalar(
	doc []byte,
	path relationJoinPath,
	text *[]byte,
) (scalar, error) {
	if len(doc) == 0 {
		return scalar{kind: kindNull}, nil
	}
	if path.root {
		return scalar{kind: kindContainer, raw: doc}, nil
	}
	resolved, ok, err := path.suffix.GetRawTrusted(doc)
	if err != nil {
		return scalar{}, err
	}
	if !ok {
		return scalar{kind: kindNull}, nil
	}
	return classifyRawInto(resolved, text), nil
}

func joinScalarsEqual(
	pos int,
	reversed bool,
	left, right scalar,
) (bool, error) {
	if left.kind == kindNull || right.kind == kindNull {
		return false, nil
	}
	if left.kind == right.kind {
		switch left.kind {
		case kindNumber:
			if left.isInt && right.isInt {
				return left.ival == right.ival, nil
			}
		case kindString:
			return left.sval == right.sval, nil
		case kindBool:
			return left.bval == right.bval, nil
		}
	}
	if reversed {
		left, right = right, left
	}
	tv, err := compareSQLPathScalars(pos, left, Eq, right)
	if err != nil {
		return false, err
	}
	return tv == triTrue, nil
}

func scalarToJoinKeyValue(s scalar) JoinKeyValue {
	switch s.kind {
	case kindBool:
		return JoinKeyValue{Kind: TypeBool, Bool: s.bval, Raw: s.raw}
	case kindNumber:
		return JoinKeyValue{Kind: TypeNumber, IsInt: s.isInt, Int64: s.ival, Number: s.num, Raw: s.raw}
	case kindString:
		return JoinKeyValue{Kind: TypeString, String: s.sval, Raw: s.raw}
	case kindContainer:
		return JoinKeyValue{Kind: TypeJSON, Raw: s.raw}
	default:
		return JoinKeyValue{Kind: TypeNull}
	}
}
