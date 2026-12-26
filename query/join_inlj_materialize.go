package query

import (
	"strconv"

	"github.com/thesyncim/vibedb/internal/storeio"
	sqlast "github.com/thesyncim/vibedb/sql"
)

type inljMaskBatchState struct {
	j             *statementRelationJoin
	op            *relationJoinOperand
	frame         *statementFrame
	cancel        *CancelFlag
	stage0        *relationJoinStage
	index         int
	localExprs    []*sqlast.Expr
	args          []any
	projKeys      []string
	fastPreds     [8]inljFastLocalPred
	fastPredCount int
	charge        int64
	emitted       int
	rowCellB      int64
	allFast       bool
}

func (m *inljMaskBatchState) OnIndexProjectedBatch(sc *storeio.MaskProjectScratch) error {
	j := m.j
	st := j.inlj
	op := m.op
	nRows := sc.RowCount()
	projKeys := m.projKeys
	nCols := len(projKeys)
	fastPreds := m.fastPreds[:m.fastPredCount]
	for ri := 0; ri < nRows; ri++ {
		if m.cancel != nil {
			if err := cancellationCheckpoint(m.cancel, ri); err != nil {
				return err
			}
		}
		keep := true
		for _, fp := range fastPreds {
			v := sc.Col(fp.colIdx, ri)
			switch fp.kind {
			case inljFastLocalIsNull:
				if v.Kind != storeio.CompactPointMissing && v.Kind != storeio.CompactPointNull {
					keep = false
				}
			case inljFastLocalEqInt:
				if v.Kind != storeio.CompactPointInt64 || v.IntVal != fp.ival {
					keep = false
				}
			case inljFastLocalEqStr:
				if v.Kind != storeio.CompactPointString || string(v.Text) != fp.sval {
					keep = false
				}
			case inljFastLocalEqBool:
				if v.Kind != storeio.CompactPointBool || v.BoolVal != fp.bval {
					keep = false
				}
			}
			if !keep {
				break
			}
		}
		if !keep {
			continue
		}
		doc := appendMaskProjectedJSON(st.projDocBuf[:0], projKeys, nCols, sc, ri)
		st.projDocBuf = doc
		if err := reserveSpoolBytes(m.frame, "joined indexed operand spool", &m.charge, m.rowCellB); err != nil {
			return err
		}
		slabID, off, owned, err := op.spool.appendOwnedBytesGrowSpan(doc, m.cancel, m.frame, "joined indexed operand spool", &m.charge)
		if err != nil {
			return err
		}
		op.spool.columns[0].cells = append(op.spool.columns[0].cells, op.spool.makeCell(kindContainer, len(owned) != 0, slabID, off, uint32(len(owned))))
		m.emitted++
	}
	return nil
}

func (m *inljMaskBatchState) OnIndexProjectedRaw(doc []byte) error {
	j := m.j
	st := j.inlj
	op := m.op
	if len(m.localExprs) > 0 {
		keep := true
		needSlow := !m.allFast
		if m.allFast {
			keep, needSlow = evalFastLocalRawPreds(doc, m.fastPreds[:m.fastPredCount])
		}
		if needSlow {
			keep = true
			st.evalScratchExt[0] = scalar{kind: kindContainer, raw: doc}
			for _, expr := range m.localExprs {
				tv, err := j.evalJoinExpr(m.stage0, expr, &st.evalView, &st.evalScratch, 0, 0, m.args)
				if err != nil {
					return err
				}
				if tv != triTrue {
					keep = false
					break
				}
			}
		}
		if !keep {
			return nil
		}
	}
	if err := reserveSpoolBytes(m.frame, "joined indexed operand spool", &m.charge, m.rowCellB); err != nil {
		return err
	}
	slabID, off, owned, err := op.spool.appendOwnedBytesGrowSpan(doc, m.cancel, m.frame, "joined indexed operand spool", &m.charge)
	if err != nil {
		return err
	}
	op.spool.columns[0].cells = append(op.spool.columns[0].cells, op.spool.makeCell(kindContainer, len(owned) != 0, slabID, off, uint32(len(owned))))
	m.emitted++
	return nil
}

func evalFastLocalRawPreds(doc []byte, preds []inljFastLocalPred) (keep, needSlow bool) {
	keep = true
	for _, fp := range preds {
		rawVal, found, ok := findFlatObjectKeyLastWins(doc, fp.key)
		if !ok {
			return false, true
		}
		switch fp.kind {
		case inljFastLocalIsNull:
			if found && (len(rawVal) != 4 || string(rawVal) != "null") {
				return false, false
			}
		case inljFastLocalEqInt:
			if !found {
				return false, false
			}
			iv, iok := parseFastJSONInt64(rawVal)
			if !iok {
				return false, true
			}
			if iv != fp.ival {
				return false, false
			}
		case inljFastLocalEqStr:
			if !found {
				return false, false
			}
			if len(rawVal) < 2 || rawVal[0] != '"' || rawVal[len(rawVal)-1] != '"' {
				return false, true
			}
			inner := rawVal[1 : len(rawVal)-1]
			for b := range inner {
				if inner[b] == '\\' {
					return false, true
				}
			}
			if string(inner) != fp.sval {
				return false, false
			}
		case inljFastLocalEqBool:
			if !found {
				return false, false
			}
			if fp.bval {
				if len(rawVal) != 4 || string(rawVal) != "true" {
					return false, false
				}
			} else if len(rawVal) != 5 || string(rawVal) != "false" {
				return false, false
			}
		}
	}
	return keep, false
}

func appendMaskProjectedJSON(
	dst []byte,
	keys []string,
	nCols int,
	sc *storeio.MaskProjectScratch,
	ri int,
) []byte {
	dst = append(dst, '{')
	wrote := false
	for ci := 0; ci < nCols; ci++ {
		v := sc.Col(ci, ri)
		if v.Kind == storeio.CompactPointMissing {
			continue
		}
		if wrote {
			dst = append(dst, ',')
		}
		wrote = true
		dst = append(dst, '"')
		dst = append(dst, keys[ci]...)
		dst = append(dst, '"', ':')
		switch v.Kind {
		case storeio.CompactPointNull:
			dst = append(dst, "null"...)
		case storeio.CompactPointBool:
			if v.BoolVal {
				dst = append(dst, "true"...)
			} else {
				dst = append(dst, "false"...)
			}
		case storeio.CompactPointInt64:
			dst = strconv.AppendInt(dst, v.IntVal, 10)
		case storeio.CompactPointString:
			dst = append(dst, '"')
			dst = append(dst, v.Text...)
			dst = append(dst, '"')
		case storeio.CompactPointRaw:
			dst = append(dst, v.Raw...)
		default:
			dst = append(dst, "null"...)
		}
	}
	return append(dst, '}')
}

// resolveJoinIndexSource returns the active IndexedJoinSource for this
// execution: ExecOptions.JoinIndexSource when supplied by the driver/caller,
// or the built-in zero-alloc snapshot adapter over src otherwise.
func (j *statementRelationJoin) resolveJoinIndexSource(
	parent *Exec,
	src Source,
) IndexedJoinSource {
	if src.kind == sourceTableBatches {
		return nil // the tables' rows are the batches alone
	}
	if parent != nil && parent.Options.JoinIndexSource != nil {
		return parent.Options.JoinIndexSource
	}
	if src.kind == sourceDatabase || src.kind == sourceFileDatabase {
		st := j.ensureINLJ()
		st.snapAdapter.bind(src)
		return &st.snapAdapter
	}
	return nil
}

// runWithINLJ executes the statementRelationJoin pipeline with lazy operand
// materialization, local WHERE index pushdown on the driving table, and
// streaming Index Nested-Loop Join (INLJ) on indexed inner stages.
func (j *statementRelationJoin) runWithINLJ(
	owner *Statement,
	parent *Exec,
	src Source,
	args []any,
	frame *statementFrame,
) (Source, error) {
	for i := range j.lastPairs {
		j.lastPairs[i] = 0
		j.lastHash[i] = false
		j.lastBuildRows[i] = 0
		j.lastBuildRight[i] = true
		j.lastAlgorithm[i] = ""
		j.lastProbes[i] = 0
	}

	idxSource := j.resolveJoinIndexSource(parent, src)
	canUseINLJ := j.provenDomains || (parent != nil && parent.Options.JoinIndexSource != nil)
	if canUseINLJ {
		st := j.ensureINLJ()
		clear(st.operandFiltered)
		clear(st.stageFiltered)
		if !st.extraPrepared {
			if !st.configured {
				j.prepareOperandFilters(owner)
			}
			j.attachStageExtraWhere(owner)
		}
	}

	if canUseINLJ && idxSource != nil {
		if fusedSrc, handled, fErr := j.tryRunFused3WayLeftPK(owner, parent, idxSource, args, frame); fErr != nil {
			j.releaseExecution(frame)
			return Source{}, fErr
		} else if handled {
			return fusedSrc, nil
		}
	}

	reordered := j.execPlan != nil && len(j.execPlan.stages) > 0
	firstIdx := 0
	if reordered {
		firstIdx = j.execPlan.firstOperand
	}

	// Special case: Stage 0 RIGHT OUTER JOIN where operand 0 is indexed and
	// operand 1 is the driving outer side.
	startStage := 0
	var left *relationSpool
	leftSlot := -1

	if canUseINLJ && idxSource != nil && !reordered && len(j.stages) > 0 &&
		j.stages[0].ref.Join == sqlast.JoinRight &&
		j.operands[0].physical && j.operands[1].lateral == nil && j.operands[1].fn == nil {
		if err := j.materializeOperandSmart(owner, parent, src, idxSource, args, frame, 1, canUseINLJ); err != nil {
			j.releaseExecution(frame)
			return Source{}, err
		}
		used, charge, pairs, probes, err := j.tryRunRightStage0INLJ(
			owner, parent, idxSource, &j.stages[0], &j.operands[0], j.operands[1].bound,
			&j.spools[0], args, frame,
		)
		if err != nil {
			j.releaseExecution(frame)
			return Source{}, err
		}
		if used {
			j.activeBytes[0] = charge
			j.lastPairs[0] = uint64(pairs)
			j.lastHash[0] = false
			j.lastBuildRows[0] = 0
			j.lastBuildRight[0] = false
			j.lastAlgorithm[0] = joinAlgoIndexNestedLoop
			j.lastProbes[0] = probes
			left = &j.spools[0]
			leftSlot = 0
			startStage = 1
		}
	}

	if startStage == 0 {
		if err := j.materializeOperandSmart(owner, parent, src, idxSource, args, frame, firstIdx, canUseINLJ); err != nil {
			j.releaseExecution(frame)
			return Source{}, err
		}
		left = j.operands[firstIdx].bound
	}

	j.keepPairs = false
	for i := startStage; i < len(j.stages); i++ {
		target := i & 1
		if j.activeBytes[target] != 0 {
			frame.intermediate.release(j.activeBytes[target])
			j.activeBytes[target] = 0
		}
		j.spools[target].reset()

		stage := &j.stages[i]
		opIdx := i + 1
		if reordered && i < len(j.execPlan.stages) {
			stage = &j.execPlan.stages[i]
			opIdx = j.execPlan.rightOperand[i]
		}
		op := &j.operands[opIdx]

		var (
			charge     int64
			pairs      int
			buildRows  int
			buildRight bool
			hashed     bool
			probes     uint64
			algo       string
			err        error
		)
		if op.lateral != nil {
			charge, pairs, err = op.lateral.runStage(
				j, stage, op, owner, parent, src, args,
				left, &j.spools[target], frame,
			)
			buildRows = op.boundRows()
			buildRight = true
			algo = stage.algorithm
		} else if op.fn != nil {
			charge, pairs, err = op.fn.runStage(
				j, stage, owner, parent, args, left, &j.spools[target], frame,
			)
			buildRows = op.fn.elems.rows
			buildRight = true
			algo = stage.algorithm
		} else {
			usedINLJ := false
			if canUseINLJ && idxSource != nil && op.physical {
				usedINLJ, charge, pairs, probes, err = j.tryRunStageINLJ(
					owner, parent, idxSource, i, stage, op, opIdx,
					left, &j.spools[target], args, frame,
				)
				if err != nil {
					j.releaseExecution(frame)
					return Source{}, err
				}
			}
			if usedINLJ {
				algo = joinAlgoIndexNestedLoop
				hashed = false
				buildRows = 0
				buildRight = false
			} else {
				if op.bound == nil {
					if err = j.materializeOperandSmart(owner, parent, src, idxSource, args, frame, opIdx, canUseINLJ); err != nil {
						j.releaseExecution(frame)
						return Source{}, err
					}
				}
				// The statement reads the last stage in place, and its
				// inputs stay until the execution is released.
				j.keepPairs = op.batched && i == len(j.stages)-1
				charge, pairs, buildRows, buildRight, hashed, err = j.runStage(
					stage, left, op.bound,
					&j.spools[target], parent.Options, args, frame,
				)
				algo = stage.algorithm
				if algo == joinAlgoIndexNestedLoop {
					if hashed {
						algo = "composite-hash"
					} else {
						algo = "bounded-nested-loop"
					}
				}
			}
		}
		if err != nil {
			j.releaseExecution(frame)
			return Source{}, err
		}
		j.activeBytes[target] = charge
		j.lastPairs[i] = uint64(pairs)
		j.lastHash[i] = hashed
		j.lastBuildRows[i] = uint64(buildRows)
		j.lastBuildRight[i] = buildRight
		j.lastAlgorithm[i] = algo
		j.lastProbes[i] = probes

		if leftSlot >= 0 && leftSlot != target && !j.keepPairs {
			if err := j.spools[target].detachOwner(&j.spools[leftSlot], parent.Options.Cancel, frame, &j.activeBytes[target]); err != nil {
				j.releaseExecution(frame)
				return Source{}, err
			}
			frame.intermediate.release(j.activeBytes[leftSlot])
			j.activeBytes[leftSlot] = 0
			j.spools[leftSlot].reset()
		}
		left = &j.spools[target]
		leftSlot = target
	}

	j.final = left
	j.publishStats(left)
	return fromRelationSpool(left), nil
}

// materializeOperandSmart materializes one join operand, pushing safe local
// single-table WHERE equality predicates directly into Primary Key or Exact
// Secondary Index probes when available (0 allocs, zero full scan!).
func (j *statementRelationJoin) materializeOperandSmart(
	owner *Statement,
	parent *Exec,
	src Source,
	idxSource IndexedJoinSource,
	args []any,
	frame *statementFrame,
	index int,
	canPushLocal bool,
) error {
	op := &j.operands[index]
	if op.captureKey {
		return op.materializeMutationTarget(src, parent.Options.Cancel, frame)
	}
	if op.physical && canPushLocal && idxSource != nil && j.inlj != nil &&
		index < len(j.inlj.operandFilters) {
		f := &j.inlj.operandFilters[index]
		if !f.nullable && len(f.eqs) > 0 {
			if prober, ok := idxSource.JoinProber(op.ref.Name); ok && prober != nil {
				st := j.inlj
				st.indexesBuf = prober.AppendJoinIndexes(st.indexesBuf[:0])
				if match, matched := matchLocalFilterIndex(st.indexesBuf, f.eqs); matched {
					return j.materializeOperandViaIndex(
						parent, prober, match, f.exprs, args, frame, index,
					)
				}
			}
		}
	}
	if err := j.materializeOperandWithProvider(owner, parent, src, idxSource, args, frame, index); err != nil {
		return err
	}
	if !op.physical || !j.provenDomains || owner.tree.Correlation != nil || owner.correlation != nil ||
		j.inlj == nil || index >= len(j.inlj.operandFilters) || len(j.stages) == 0 {
		return nil
	}
	f := &j.inlj.operandFilters[index]
	if f.nullable || len(f.exprs) == 0 || op.bound != &op.spool || len(op.spool.columns) == 0 {
		return nil
	}
	return j.filterScannedOperand(index, f.exprs, args, parent.Options.Cancel)
}

// filterScannedOperand applies single-source WHERE conjuncts before joining.
// Its private spool holds a document, or a batch's columns, per row. Compact them
// in place, keeping the original slab charge until the operand is released.
// The completed join still evaluates the original WHERE expression.
func (j *statementRelationJoin) filterScannedOperand(index int, exprs []*sqlast.Expr, args []any, cancel *CancelFlag) error {
	st := j.inlj
	input := &j.operands[index].spool
	j.bindOperandView(index, input)
	n := 0
next:
	for i := range input.rows {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			return err
		}
		for _, expr := range exprs {
			value, err := j.evalJoinExpr(&j.stages[0], expr, &st.evalView, input, i, i, args)
			if err != nil {
				return err
			}
			if value != triTrue {
				continue next
			}
		}
		for _, column := range input.columns {
			column.cells[n] = column.cells[i]
		}
		n++
	}
	for c := range input.columns {
		input.columns[c].cells = input.columns[c].cells[:n]
	}
	input.rows = n
	st.operandFiltered[index] = true
	return nil
}

func (j *statementRelationJoin) materializeOperandWithProvider(
	owner *Statement,
	parent *Exec,
	src Source,
	idxSource IndexedJoinSource,
	args []any,
	frame *statementFrame,
	index int,
) error {
	op := &j.operands[index]
	if op.physical && idxSource != nil {
		if provider, ok := idxSource.(JoinTableSourceProvider); ok {
			op.bound = nil
			op.spool.reset()
			op.active = 0
			if err := cancellationError(parent.Options.Cancel); err != nil {
				return err
			}
			nestedSource, err := provider.TableSource(op.ref.Name)
			if err != nil {
				return err
			}
			op.exec.Options = parent.Options
			op.exec.Options.JoinIndexSource = nil
			op.exec.Options.ResultRows = -1
			op.exec.Options.ResultBytes = frame.intermediate.remaining()
			if op.exec.Options.ResultBytes == 0 {
				return &IntermediateBudgetError{
					Resource: "joined physical relation result",
					Bytes:    saturatedBytes(frame.intermediate.used, 1),
					Limit:    frame.intermediate.limit,
				}
			}
			if err := op.query.RunInto(&op.exec, nestedSource); err != nil {
				var resultErr *ResultBudgetError
				if errorsAsResultBudget(err, &resultErr, op.exec.Options.ResultBytes) {
					return &IntermediateBudgetError{
						Resource: "joined physical relation result",
						Bytes:    saturatedBytes(frame.intermediate.used, resultErr.Bytes),
						Limit:    frame.intermediate.limit,
					}
				}
				return err
			}
			cursor := op.cursor.cursor(&op.exec.Result)
			resultBytes := op.exec.Result.resultBytesUsed
			if err := frame.intermediate.reserve("joined operand result", resultBytes); err != nil {
				return err
			}
			charge, err := op.spool.materialize(
				cursor, op.columns, frame, parent.Options.Cancel,
				"joined operand spool",
			)
			frame.intermediate.release(resultBytes)
			clearExecBorrowedViews(&op.exec)
			if err != nil {
				return err
			}
			op.active = charge
			op.bound = &op.spool
			return nil
		}
	}
	return j.materializeOperand(owner, parent, src, args, frame, index)
}

func (j *statementRelationJoin) materializeOperandViaIndex(
	parent *Exec,
	prober JoinKeyProber,
	match inljIndexMatch,
	localExprs []*sqlast.Expr,
	args []any,
	frame *statementFrame,
	index int,
) error {
	op := &j.operands[index]
	op.bound = nil
	op.spool.reset()
	op.active = 0
	cancel := parent.Options.Cancel
	if err := cancellationError(cancel); err != nil {
		return err
	}

	st := j.inlj
	for c := 0; c < match.arity; c++ {
		val, known, err := j.joinOperand(match.sources[c].operand, args)
		if err != nil {
			return err
		}
		if !known || val.kind == kindNull {
			// Equality against NULL is always UNKNOWN -> 0 matching rows!
			if err := op.spool.begin(0, 1, 0); err != nil {
				return err
			}
			op.bound = &op.spool
			if index < len(st.operandFiltered) {
				st.operandFiltered[index] = true
			}
			return nil
		}
		// Copy numeric text if it borrows j.literalText (which the next
		// joinOperand call resets).
		if val.kind == kindNumber && !val.isInt && len(val.num) > 0 {
			if len(val.num) <= len(st.localKeyText[c]) {
				n := copy(st.localKeyText[c][:], val.num)
				val.num = st.localKeyText[c][:n]
			} else {
				cp := make([]byte, len(val.num))
				copy(cp, val.num)
				val.num = cp
			}
		}
		st.localProbeKeys[c] = scalarToJoinKeyValue(val)
	}

	// Compile fast local predicates once before probing (zero allocs).
	stage0 := &j.stages[0]
	var fastBuf [8]inljFastLocalPred
	var fastPreds []inljFastLocalPred
	allFast := len(localExprs) > 0 && len(localExprs) <= len(fastBuf)
	if allFast {
		fastPreds = fastBuf[:len(localExprs)]
		for idx, expr := range localExprs {
			if expr == nil || expr.Negated || expr.Path == nil || expr.Path.MergedUsing != 0 ||
				len(expr.Path.Segments) != 1 || expr.Path.Segments[0].IsIndex ||
				expr.RightPath != nil || expr.Subquery != nil ||
				expr.ScalarLeft != nil || expr.ScalarRight != nil || expr.Agg != sqlast.AggNone {
				allFast = false
				break
			}
			key := expr.Path.Segments[0].Key
			switch {
			case expr.Kind == sqlast.ExprIsNull:
				fastPreds[idx] = inljFastLocalPred{kind: inljFastLocalIsNull, key: key}
			case expr.Kind == sqlast.ExprCompare && expr.Op == sqlast.OpEq:
				val, known, vErr := j.joinOperand(expr.Value, args)
				if vErr != nil || !known {
					allFast = false
					break
				}
				switch {
				case val.kind == kindNumber && val.isInt:
					fastPreds[idx] = inljFastLocalPred{kind: inljFastLocalEqInt, key: key, ival: val.ival}
				case val.kind == kindString:
					fastPreds[idx] = inljFastLocalPred{kind: inljFastLocalEqStr, key: key, sval: val.sval}
				case val.kind == kindBool:
					fastPreds[idx] = inljFastLocalPred{kind: inljFastLocalEqBool, key: key, bval: val.bval}
				default:
					allFast = false
				}
			default:
				allFast = false
			}
			if !allFast {
				break
			}
		}
	}

	// Fast streaming path: project only referenced columns straight from
	// CompactPrimaryStripeView masks via VisitMasksProjectedBounds, avoiding
	// full JSON document rendering and st.localProbe double-copying.
	if !match.index.Primary && index < len(st.operandFilters) && allFast {
		projKeys := st.operandFilters[index].projKeys
		if len(projKeys) > 0 && len(projKeys) <= MaxProjectedJoinFields {
			if projProber, hasProj := prober.(ProjectedIndexKeyProber); hasProj {
				allMapped := true
				for idx := range fastPreds {
					colIdx := -1
					for ci, pk := range projKeys {
						if pk == fastPreds[idx].key {
							colIdx = ci
							break
						}
					}
					if colIdx < 0 {
						allMapped = false
						break
					}
					fastPreds[idx].colIdx = colIdx
				}
				if allMapped {
					if err := op.spool.beginGrow(0, 1); err != nil {
						return err
					}
					if len(localExprs) > 0 {
						st.evalScratchCol[0] = spoolCell{flags: uint8(kindContainer) | spoolFlagExternal, rawOff: 0, slabID: spoolSlabNone, ival: -1}
						st.evalScratchCols[0] = spoolColumn{cells: st.evalScratchCol[:]}
						st.evalScratch.columns = st.evalScratchCols[:]
						st.evalScratch.extScalars = st.evalScratchExt[:]
						st.evalScratch.rows = 1
						j.bindOperandView(index, &st.evalScratch)
					}
					st.maskRecv = inljMaskBatchState{
						j:             j,
						op:            op,
						frame:         frame,
						cancel:        cancel,
						stage0:        stage0,
						index:         index,
						localExprs:    localExprs,
						args:          args,
						projKeys:      projKeys,
						fastPredCount: len(fastPreds),
						rowCellB:      joinSpoolCellBytes,
						allFast:       true,
					}
					copy(st.maskRecv.fastPreds[:], fastPreds)
					if err := projProber.ProbeIndexProjectedInto(
						match.index.Name, st.localProbeKeys[:match.arity], projKeys, &st.maskScratch, &st.maskRecv,
					); err != nil {
						charge := st.maskRecv.charge
						st.maskRecv = inljMaskBatchState{}
						op.spool.reset()
						frame.intermediate.release(charge)
						return err
					}
					charge := st.maskRecv.charge
					emitted := st.maskRecv.emitted
					st.maskRecv = inljMaskBatchState{}
					op.spool.rows = emitted
					op.spool.plannedData = op.spool.dataLen
					op.active = charge
					op.bound = &op.spool
					if index < len(st.operandFiltered) {
						st.operandFiltered[index] = true
					}
					return nil
				}
			}
		}
	}

	st.localProbe.Reset()
	if match.index.Primary {
		if _, err := prober.ProbePrimaryInto(st.localProbeKeys[:match.arity], &st.localProbe); err != nil {
			return err
		}
	} else {
		if err := prober.ProbeIndexInto(match.index.Name, st.localProbeKeys[:match.arity], &st.localProbe); err != nil {
			return err
		}
	}

	count := st.localProbe.Count()
	var charge int64
	if err := op.spool.beginGrow(0, 1); err != nil {
		return err
	}
	rowCellBytes := joinSpoolCellBytes

	if len(localExprs) > 0 {
		st.evalScratchCol[0] = spoolCell{flags: uint8(kindContainer) | spoolFlagExternal, rawOff: 0, slabID: spoolSlabNone, ival: -1}
		st.evalScratchCols[0] = spoolColumn{cells: st.evalScratchCol[:]}
		st.evalScratch.columns = st.evalScratchCols[:]
		st.evalScratch.extScalars = st.evalScratchExt[:]
		st.evalScratch.rows = 1
		j.bindOperandView(index, &st.evalScratch)
	}

	emitted := 0
	for i := 0; i < count; i++ {
		if err := cancellationCheckpoint(cancel, i); err != nil {
			op.spool.reset()
			frame.intermediate.release(charge)
			return err
		}
		doc := st.localProbe.Document(i)
		if len(localExprs) > 0 {
			keep := true
			needSlow := !allFast
			if allFast {
				keep, needSlow = evalFastLocalRawPreds(doc, fastPreds)
			}
			if needSlow {
				keep = true
				st.evalScratchExt[0] = scalar{kind: kindContainer, raw: doc}
				for _, expr := range localExprs {
					tv, err := j.evalJoinExpr(stage0, expr, &st.evalView, &st.evalScratch, 0, 0, args)
					if err != nil {
						op.spool.reset()
						frame.intermediate.release(charge)
						return err
					}
					if tv != triTrue {
						keep = false
						break
					}
				}
			}
			if !keep {
				continue
			}
		}
		if err := reserveSpoolBytes(frame, "joined indexed operand spool", &charge, rowCellBytes); err != nil {
			op.spool.reset()
			frame.intermediate.release(charge)
			return err
		}
		slabID, off, owned, err := op.spool.appendOwnedBytesGrowSpan(doc, cancel, frame, "joined indexed operand spool", &charge)
		if err != nil {
			op.spool.reset()
			frame.intermediate.release(charge)
			return err
		}
		op.spool.columns[0].cells = append(op.spool.columns[0].cells, op.spool.makeCell(kindContainer, len(owned) != 0, slabID, off, uint32(len(owned))))
		emitted++
	}
	op.spool.rows = emitted
	op.spool.plannedData = op.spool.dataLen
	op.active = charge
	op.bound = &op.spool
	if index < len(st.operandFiltered) {
		st.operandFiltered[index] = true
	}
	return nil
}

// bindOperandView lets the same evaluator filter a full scan or an indexed
// probe. Stage 0 reads its right operand from column zero and all others
// at their original offsets. Bind once per operand, outside the row loop.
func (j *statementRelationJoin) bindOperandView(index int, input *relationSpool) {
	st := j.inlj
	offset := j.sources[index].offset
	end := offset + len(input.columns)
	if cap(st.evalViewCols) < end {
		st.evalViewCols = make([]spoolColumn, max(len(j.operands), end))
	} else {
		clear(st.evalViewCols)
	}
	st.evalViewCols = st.evalViewCols[:end]
	for c, col := range input.columns {
		st.evalViewCols[offset+c] = spoolColumn{cells: col.cells, owner: input.colOwner(c)}
	}
	st.evalView.columns, st.evalView.rows = st.evalViewCols, input.rows
}
