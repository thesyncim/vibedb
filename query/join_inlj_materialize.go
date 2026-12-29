package query

import (
	"bytes"
	"cmp"
	"errors"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/storeio"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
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

func appendOperandSpoolDoc(op *relationJoinOperand, doc []byte, cancel *CancelFlag, frame *statementFrame, charge *int64, rowCellB int64) error {
	if err := frame.reserveSpoolBytes("joined indexed operand spool", charge, rowCellB); err != nil {
		return err
	}
	slabID, off, owned, err := op.spool.appendOwnedBytesGrowSpan(doc, cancel, frame, "joined indexed operand spool", charge)
	if err != nil {
		return err
	}
	op.spool.columns[0].cells = append(op.spool.columns[0].cells, op.spool.makeCell(kindContainer, len(owned) != 0, slabID, off, uint32(len(owned))))
	return nil
}

func (j *statementRelationJoin) initLocalEvalScratch(index int) {
	st := j.inlj
	st.evalScratchCol[0] = spoolCell{flags: uint8(kindContainer) | spoolFlagExternal, rawOff: 0, slabID: spoolSlabNone, ival: -1}
	st.evalScratchCols[0] = spoolColumn{cells: st.evalScratchCol[:]}
	st.evalScratch.columns = st.evalScratchCols[:]
	st.evalScratch.extScalars = st.evalScratchExt[:]
	st.evalScratch.rows = 1
	j.bindOperandView(index, &st.evalScratch)
}

func (j *statementRelationJoin) evalLocalDocPreds(
	stage0 *relationJoinStage,
	doc []byte,
	localExprs []*sqlast.Expr,
	fastPreds []inljFastLocalPred,
	allFast bool,
	args []any,
) (bool, error) {
	if len(localExprs) == 0 {
		return true, nil
	}
	needSlow := !allFast
	if allFast {
		var keep bool
		keep, needSlow = evalFastLocalRawPreds(doc, fastPreds)
		if !needSlow {
			return keep, nil
		}
	}
	st := j.inlj
	st.evalScratchExt[0] = scalar{kind: kindContainer, raw: doc}
	for _, expr := range localExprs {
		tv, err := j.evalJoinExpr(stage0, expr, &st.evalView, &st.evalScratch, 0, 0, args)
		if err != nil || tv != triTrue {
			return false, err
		}
	}
	return true, nil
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
			if err := m.cancel.checkpoint(ri); err != nil {
				return err
			}
		}
		keep, _ := evalFastLocalCompactPreds(sc, ri, fastPreds)
		if !keep {
			continue
		}
		doc := appendMaskProjectedJSON(st.projDocBuf[:0], projKeys, nCols, sc, ri)
		st.projDocBuf = doc
		if err := appendOperandSpoolDoc(op, doc, m.cancel, m.frame, &m.charge, m.rowCellB); err != nil {
			return err
		}
		m.emitted++
	}
	return nil
}

func (m *inljMaskBatchState) OnIndexProjectedRaw(doc []byte) error {
	keep, err := m.j.evalLocalDocPreds(m.stage0, doc, m.localExprs, m.fastPreds[:m.fastPredCount], m.allFast, m.args)
	if err != nil || !keep {
		return err
	}
	if err := appendOperandSpoolDoc(m.op, doc, m.cancel, m.frame, &m.charge, m.rowCellB); err != nil {
		return err
	}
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
		used, charge, pairs, probes, err := j.tryRunStageINLJ(
			owner, parent, idxSource, 0, &j.stages[0], &j.operands[0], 0, true,
			j.operands[1].bound, &j.spools[0], args, frame,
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
					owner, parent, idxSource, i, stage, op, opIdx, false,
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
	return left.source(), nil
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
		if err := cancel.checkpoint(i); err != nil {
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
			if err := parent.Options.Cancel.err(); err != nil {
				return err
			}
			nestedSource, err := provider.TableSource(op.ref.Name)
			if err != nil {
				return err
			}
			op.exec.Options = parent.Options
			op.exec.Options.JoinIndexSource = nil
			if err := runJoinedPhysicalQuery(op, nestedSource, parent, frame); err != nil {
				return err
			}
			return finalizeJoinedOperand(op, op.cursor.cursor(&op.exec.Result), frame, parent.Options.Cancel)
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
	if err := cancel.err(); err != nil {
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
	fastCnt, allFast := j.compileFastLocalExprs(localExprs, args, &fastBuf)
	allFast = allFast && fastCnt > 0
	if allFast {
		fastPreds = fastBuf[:fastCnt]
	}

	// Fast streaming path: project only referenced columns straight from
	// CompactPrimaryStripeView masks via VisitMasksProjectedBounds, avoiding
	// full JSON document rendering and st.localProbe double-copying.
	if !match.index.Primary && index < len(st.operandFilters) && allFast {
		projKeys := st.operandFilters[index].projKeys
		if len(projKeys) > 0 && len(projKeys) <= MaxProjectedJoinFields {
			if projProber, hasProj := prober.(ProjectedIndexKeyProber); hasProj && mapFastPredCols(fastPreds, projKeys) {
				if err := op.spool.beginGrow(0, 1); err != nil {
					return err
				}
				if len(localExprs) > 0 {
					j.initLocalEvalScratch(index)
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
		j.initLocalEvalScratch(index)
	}

	emitted := 0
	for i := 0; i < count; i++ {
		if err := cancel.checkpoint(i); err != nil {
			op.spool.reset()
			frame.intermediate.release(charge)
			return err
		}
		doc := st.localProbe.Document(i)
		keep, err := j.evalLocalDocPreds(stage0, doc, localExprs, fastPreds, allFast, args)
		if err != nil {
			op.spool.reset()
			frame.intermediate.release(charge)
			return err
		}
		if !keep {
			continue
		}
		if err := appendOperandSpoolDoc(op, doc, cancel, frame, &charge, rowCellBytes); err != nil {
			op.spool.reset()
			frame.intermediate.release(charge)
			return err
		}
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

// --- Unified parameterized fused PK join engine (2-way INNER & 3-way LEFT) ---

var errFusedPKDeclined = errors.New("query: fused pk join declined")

const (
	maxFusedLeftPKLimit = 1024
	leftPKBatchRows     = 1024 // rows of A joined per batch in 3-way mode
	leftPKFirstRows     = 64   // minimum rows C is first asked for
)

type inljLeftPKKeySource uint8

const (
	leftPKKeyConst inljLeftPKKeySource = iota
	leftPKKeyFromA
	leftPKKeyFromB
)

type inljLeftPKKeySpec struct {
	kind   inljLeftPKKeySource
	idx    int // index in aProjKeys / bProjKeys, or const slot index
	colKey string
}

type inljLeftPKEmitKind uint8

const (
	leftPKEmitNull inljLeftPKEmitKind = iota
	leftPKEmitConst
	leftPKEmitA
	leftPKEmitB
	leftPKEmitCCol
)

type inljLeftPKEmitSpec struct {
	kind inljLeftPKEmitKind
	idx  int // index into consts, aVals, or bVals
	name string
}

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

type leftPKOrderedRow struct {
	sortVal int64
	row     int32
}

type inljLeftPKHeapVal struct {
	kind    ValueType
	missing bool
	bval    bool
	ival    int64
	textOff int
	textLen int
}

type inljLeftPKHeapEntry struct {
	sortVal int64
	tieStr  bool
	tieInt  int64
	tieBuf  []byte
	tieLen  int
	cHasRow bool
	cIsNull bool
	cVal    int64
	aVals   [MaxProjectedJoinFields]inljLeftPKHeapVal
	bVals   [MaxProjectedJoinFields]inljLeftPKHeapVal
	aText   []byte
	bText   []byte
}

type inljFusedPKPlan struct {
	twoWay bool
	aOpIdx int
	bOpIdx int
	cOpIdx int

	matchA inljIndexMatch
	matchB inljIndexMatch
	matchC inljIndexMatch

	aProjKeys []string
	bProjKeys []string
	cProjKeys []string

	aOutKeys []string
	bOutKeys []string
	cOutKeys []string

	aFastPreds     [8]inljFastLocalPred
	aFastPredCount int
	bFastPreds     [8]inljFastLocalPred
	bFastPredCount int

	bKeySpecs [store.MaxIndexColumns]inljLeftPKKeySpec
	cKeySpecs [store.MaxIndexColumns]inljLeftPKKeySpec

	bCmpColIdx int
	bCmpOp     sqlast.CmpOp
	cColKey    string
	cDefault   int64

	// Sort specification: in 2-way mode indexes into aProjKeys; in 3-way mode
	// bSortColIdx indexes into bProjKeys and tieFromA selects aProjKeys vs bProjKeys.
	bSortColIdx int
	bSortDesc   bool
	hasTie      bool
	tieFromA    bool
	tieColIdx   int
	tieDesc     bool
	limit       int

	outSpecs []inljLeftPKEmitSpec
	aEmit    [MaxProjectedJoinFields]inljLeftPKEmitSpec
	bEmit    [MaxProjectedJoinFields]inljLeftPKEmitSpec
	cEmit    [MaxProjectedJoinFields]inljLeftPKEmitSpec
}

type inljFusedPKState struct {
	plan   inljFusedPKPlan
	aKeys  [store.MaxIndexColumns]JoinKeyValue
	bKeys  [store.MaxIndexColumns]JoinKeyValue
	cKeys  [store.MaxIndexColumns]JoinKeyValue
	aText  [store.MaxIndexColumns][64]byte
	consts [16]JoinKeyValue
	cTexts [16][64]byte
	nConst int

	// Buffered rows of A (strings packed as (off<<24)|len in IntVal).
	aVals     []storeio.CompactPointValue
	aRowsText []byte
	rows      int
	twoWayRow []fused2WayRow

	// Batch probe buffers for B and C.
	bAsk   []JoinKeyValue
	keys   []JoinKeyValue
	bVals  []JoinProjectedValue
	bFound []bool
	cVals  []JoinProjectedValue
	cFound []bool
	order  []leftPKOrderedRow
	cAt    []int32

	outSpecs     []inljLeftPKEmitSpec
	aProjKeysBuf []string
	bProjKeysBuf []string
	cProjKeysBuf [1]string
	aOutKeysBuf  []string
	bOutKeysBuf  []string
	cOutKeysBuf  []string

	bBatch BatchJoinKeyProber
	cBatch BatchJoinKeyProber
	cancel *CancelFlag

	heap     []inljLeftPKHeapEntry
	heapLen  int
	declined bool
	probes   uint64
	pairs    int
}

func (s *inljFusedPKState) resetRun() {
	s.heapLen = 0
	s.declined = false
	s.probes = 0
	s.pairs = 0
	s.twoWayRow = s.twoWayRow[:0]
	s.resetBatch()
}

func (s *inljFusedPKState) resetBatch() {
	s.aVals, s.aRowsText = s.aVals[:0], s.aRowsText[:0]
	s.rows, s.bAsk = 0, s.bAsk[:0]
}

func (s *inljFusedPKState) OnIndexProjectedRaw(_ []byte) error {
	s.declined = true
	return errFusedPKDeclined
}

func unpackCompactString(cv storeio.CompactPointValue, text []byte) (off, ln int, b []byte) {
	off = int(cv.IntVal >> 24)
	ln = int(cv.IntVal & ((1 << 24) - 1))
	return off, ln, text[off : off+ln]
}

func (s *inljFusedPKState) OnIndexProjectedBatch(sc *storeio.MaskProjectScratch) error {
	p := &s.plan
	nRows := sc.RowCount()
	nCols := len(p.aProjKeys)
	aFast := p.aFastPreds[:p.aFastPredCount]
	bArity := p.matchB.arity

	for ri := 0; ri < nRows; ri++ {
		if s.cancel != nil {
			if err := s.cancel.checkpoint(ri); err != nil {
				return err
			}
		}
		keepA, supported := evalFastLocalCompactPreds(sc, ri, aFast)
		if !supported {
			s.declined = true
			return errFusedPKDeclined
		}
		if !keepA {
			continue
		}

		var row fused2WayRow
		if p.twoWay {
			sv := sc.Col(p.bSortColIdx, ri)
			switch sv.Kind {
			case storeio.CompactPointInt64:
				row.sortInt = sv.IntVal
			case storeio.CompactPointString:
				row.sortStr = true
			default:
				s.declined = true
				return errFusedPKDeclined
			}
			if p.hasTie {
				tv := sc.Col(p.tieColIdx, ri)
				switch tv.Kind {
				case storeio.CompactPointInt64:
					row.tieInt = tv.IntVal
				case storeio.CompactPointString:
					row.tieStr = true
				default:
					s.declined = true
					return errFusedPKDeclined
				}
			}
		}

		first, text := len(s.aVals), len(s.aRowsText)
		row.aOff = first
		for ai := 0; ai < nCols; ai++ {
			cv := sc.Col(ai, ri)
			cv.Raw = nil
			switch cv.Kind {
			case storeio.CompactPointInt64, storeio.CompactPointBool, storeio.CompactPointNull, storeio.CompactPointMissing:
				s.aVals = append(s.aVals, cv)
			case storeio.CompactPointString:
				if p.twoWay && !isSimpleJSONText(cv.Text) {
					s.declined = true
					return errFusedPKDeclined
				}
				start := len(s.aRowsText)
				if len(cv.Text) >= 1<<24 || uint64(start) >= 1<<40 {
					s.declined = true
					return errFusedPKDeclined
				}
				s.aRowsText = append(s.aRowsText, cv.Text...)
				if p.twoWay {
					if ai == p.bSortColIdx {
						row.sortOff, row.sortLen = start, len(cv.Text)
					}
					if p.hasTie && ai == p.tieColIdx {
						row.tieOff, row.tieLen = start, len(cv.Text)
					}
				}
				s.aVals = append(s.aVals, storeio.CompactPointValue{
					Kind:   storeio.CompactPointString,
					IntVal: int64(start)<<24 | int64(len(cv.Text)),
				})
			default:
				s.declined = true
				return errFusedPKDeclined
			}
		}

		if p.twoWay {
			s.twoWayRow = append(s.twoWayRow, row)
			s.rows++
			continue
		}

		bProbeable, ok := s.buildPKProbeKeys(bArity, &p.bKeySpecs, s.aVals[first:], nil, &s.bKeys)
		if !ok {
			s.declined = true
			return errFusedPKDeclined
		}
		if !bProbeable {
			s.aVals, s.aRowsText = s.aVals[:first], s.aRowsText[:text]
			continue
		}
		s.bAsk = append(s.bAsk, s.bKeys[:bArity]...)
		s.rows++
	}
	if !p.twoWay && s.rows >= leftPKBatchRows {
		return s.joinBatch()
	}
	return nil
}

func (s *inljFusedPKState) buildPKProbeKeys(
	arity int,
	specs *[store.MaxIndexColumns]inljLeftPKKeySpec,
	aVals []storeio.CompactPointValue,
	bVals []JoinProjectedValue,
	dst *[store.MaxIndexColumns]JoinKeyValue,
) (probeable, ok bool) {
	for k := range arity {
		spec := specs[k]
		var kv JoinKeyValue
		var convOK bool
		switch spec.kind {
		case leftPKKeyConst:
			dst[k] = s.consts[spec.idx]
			continue
		case leftPKKeyFromA:
			cv := aVals[spec.idx]
			kv, convOK = compactPointToJoinKey(cv, s.aRowsText)
			if !convOK {
				if cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing {
					return false, true
				}
				return false, false
			}
		case leftPKKeyFromB:
			jv := bVals[spec.idx]
			kv, convOK = projectedToJoinKey(jv)
			if !convOK {
				if jv.Missing || jv.Kind == TypeNull {
					return false, true
				}
				return false, false
			}
		default:
			return false, false
		}
		dst[k] = kv
	}
	return true, true
}

func (s *inljFusedPKState) compareTwoWayRows(a, b fused2WayRow) int {
	var c int
	if a.sortStr != b.sortStr {
		s.declined = true
		return 0
	}
	if a.sortStr {
		c = bytes.Compare(s.aRowsText[a.sortOff:a.sortOff+a.sortLen], s.aRowsText[b.sortOff:b.sortOff+b.sortLen])
	} else {
		c = cmp.Compare(a.sortInt, b.sortInt)
	}
	if s.plan.bSortDesc {
		c = -c
	}
	if c != 0 || !s.plan.hasTie {
		return c
	}
	if a.tieStr != b.tieStr {
		s.declined = true
		return 0
	}
	if a.tieStr {
		c = bytes.Compare(s.aRowsText[a.tieOff:a.tieOff+a.tieLen], s.aRowsText[b.tieOff:b.tieOff+b.tieLen])
	} else {
		c = cmp.Compare(a.tieInt, b.tieInt)
	}
	if s.plan.tieDesc {
		c = -c
	}
	return c
}

func (s *inljFusedPKState) better(
	sortA int64, tieStrA bool, tieIntA int64, tieBytesA []byte,
	sortB int64, tieStrB bool, tieIntB int64, tieBytesB []byte,
) bool {
	if sortA != sortB {
		if s.plan.bSortDesc {
			return sortA > sortB
		}
		return sortA < sortB
	}
	if !s.plan.hasTie {
		return false
	}
	if tieStrA != tieStrB {
		if s.plan.tieDesc {
			return tieStrA
		}
		return !tieStrA
	}
	var order int
	if tieStrA {
		order = bytes.Compare(tieBytesA, tieBytesB)
	} else {
		order = cmp.Compare(tieIntA, tieIntB)
	}
	if s.plan.tieDesc {
		return order > 0
	}
	return order < 0
}

func (s *inljFusedPKState) heapWorse(i, j int) bool {
	a, b := &s.heap[i], &s.heap[j]
	var ta, tb []byte
	if a.tieStr {
		ta = a.tieBuf[:a.tieLen]
	}
	if b.tieStr {
		tb = b.tieBuf[:b.tieLen]
	}
	return s.better(b.sortVal, b.tieStr, b.tieInt, tb, a.sortVal, a.tieStr, a.tieInt, ta)
}

func (s *inljFusedPKState) siftUp(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if !s.heapWorse(i, parent) {
			break
		}
		s.heap[i], s.heap[parent] = s.heap[parent], s.heap[i]
		i = parent
	}
}

func (s *inljFusedPKState) siftDown(i int) {
	n := s.heapLen
	for {
		left := 2*i + 1
		if left >= n {
			break
		}
		worst := left
		if right := left + 1; right < n && s.heapWorse(right, left) {
			worst = right
		}
		if !s.heapWorse(worst, i) {
			break
		}
		s.heap[i], s.heap[worst] = s.heap[worst], s.heap[i]
		i = worst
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

	s.probes += uint64(s.rows)
	s.bVals = resize(s.bVals, s.rows*len(bProj))
	s.bFound = resize(s.bFound, s.rows)
	if ok, err := s.bBatch.ProbePrimaryProjectedMany(s.bAsk, bProj, s.bVals, s.bFound); err != nil {
		return err
	} else if !ok {
		s.declined = true
		return errFusedPKDeclined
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
			s.declined = true
			return errFusedPKDeclined
		}
		if !keepB {
			continue
		}
		cmpVal, sortVal := &bVals[p.bCmpColIdx], &bVals[p.bSortColIdx]
		if cmpVal.Missing || cmpVal.Kind == TypeNull {
			continue
		}
		if cmpVal.Kind != TypeNumber || sortVal.Missing || sortVal.Kind != TypeNumber {
			s.declined = true
			return errFusedPKDeclined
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
			s.declined = true
			return errFusedPKDeclined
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
			s.declined = true
			return errFusedPKDeclined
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
					s.declined = true
					return errFusedPKDeclined
				}
				cIsNull, cVal = false, cv.Int64
			}
		}

		var matched bool
		switch p.bCmpOp {
		case sqlast.OpGt:
			matched = bCmpVal > cVal
		case sqlast.OpGe:
			matched = bCmpVal >= cVal
		case sqlast.OpLt:
			matched = bCmpVal < cVal
		case sqlast.OpLe:
			matched = bCmpVal <= cVal
		case sqlast.OpEq:
			matched = bCmpVal == cVal
		default:
			s.declined = true
			return errFusedPKDeclined
		}
		if !matched {
			continue
		}
		s.pairs++

		var tieStr bool
		var tieInt int64
		var tieBytes []byte
		if p.hasTie {
			if p.tieFromA {
				cv := aVals[p.tieColIdx]
				switch cv.Kind {
				case storeio.CompactPointString:
					tieStr = true
					_, _, tieBytes = unpackCompactString(cv, s.aRowsText)
				case storeio.CompactPointInt64:
					tieInt = cv.IntVal
				default:
					s.declined = true
					return errFusedPKDeclined
				}
			} else {
				jv := bVals[p.tieColIdx]
				if jv.Missing || jv.Kind == TypeNull {
					s.declined = true
					return errFusedPKDeclined
				}
				switch jv.Kind {
				case TypeString:
					tieStr, tieBytes = true, jv.Text
				case TypeNumber:
					tieInt = jv.Int64
				default:
					s.declined = true
					return errFusedPKDeclined
				}
			}
		}

		if s.heapLen >= p.limit {
			root := &s.heap[0]
			var rootTie []byte
			if root.tieStr {
				rootTie = root.tieBuf[:root.tieLen]
			}
			if !s.better(bSortVal, tieStr, tieInt, tieBytes, root.sortVal, root.tieStr, root.tieInt, rootTie) {
				continue
			}
		}

		var dst *inljLeftPKHeapEntry
		inserting := s.heapLen < p.limit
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
				s.declined = true
				return errFusedPKDeclined
			}
			dst.aVals[ai] = hv
		}
		dst.bText = dst.bText[:0]
		for bi := range len(bProj) {
			hv, ok := projectedToHeapVal(bVals[bi], &dst.bText)
			if !ok {
				s.declined = true
				return errFusedPKDeclined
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

// --- Fused PK planning & entry points ---

func (j *statementRelationJoin) planFusedAB(
	twoWay bool,
	idxSource IndexedJoinSource,
	args []any,
	limitVal int,
	cancel *CancelFlag,
	bBatchOut *BatchJoinKeyProber,
) (
	fs *inljFusedPKState,
	aProj ProjectedIndexKeyProber,
	stage0, stage1 *relationJoinStage,
	aProjKeys, bProjKeys []string,
	findBKeySpec func(string) (inljLeftPKKeySpec, bool),
	ok bool,
) {
	st := j.inlj
	aOpIdx, bOpIdx, cOpIdx := 0, 1, 2
	stage0 = &j.stages[0]
	if !twoWay {
		stage1 = &j.stages[1]
	}
	if j.execPlan != nil && len(j.execPlan.stages) > 0 {
		aOpIdx = j.execPlan.firstOperand
		stage0, bOpIdx = &j.execPlan.stages[0], j.execPlan.rightOperand[0]
		if !twoWay && len(j.execPlan.stages) > 1 {
			stage1, cOpIdx = &j.execPlan.stages[1], j.execPlan.rightOperand[1]
		}
	}
	if !j.operands[aOpIdx].physical || !j.operands[bOpIdx].physical {
		return nil, nil, nil, nil, nil, nil, nil, false
	}
	if stage0.ref.Join != sqlast.JoinInner || len(stage0.using) != 0 ||
		(stage0.ref.On != nil && stage0.ref.On.Residual) ||
		st.operandFilters[aOpIdx].nullable || st.operandFilters[bOpIdx].nullable {
		return nil, nil, nil, nil, nil, nil, nil, false
	}
	aProj, bBatch, matchA, matchB, ok := j.resolveFusedABProbers(idxSource, aOpIdx, bOpIdx, stage0)
	if !ok {
		return nil, nil, nil, nil, nil, nil, nil, false
	}
	if st.fusedPK == nil {
		st.fusedPK = &inljFusedPKState{}
	}
	fs = st.fusedPK
	fs.resetRun()
	fs.nConst = 0
	fs.bBatch, fs.cancel = bBatch, cancel
	*bBatchOut = bBatch
	fs.plan = inljFusedPKPlan{
		twoWay: twoWay,
		aOpIdx: aOpIdx, bOpIdx: bOpIdx, cOpIdx: cOpIdx,
		matchA: matchA, matchB: matchB,
		limit: limitVal,
	}
	plan := &fs.plan
	plan.aFastPredCount, ok = j.compileFastLocalExprs(st.operandFilters[aOpIdx].exprs, args, &plan.aFastPreds)
	if !ok {
		return nil, nil, nil, nil, nil, nil, nil, false
	}
	plan.bFastPredCount, ok = j.compileFastLocalExprs(st.operandFilters[bOpIdx].exprs, args, &plan.bFastPreds)
	if !ok {
		return nil, nil, nil, nil, nil, nil, nil, false
	}
	aProjKeys = fs.aProjKeysBuf[:0]
	bProjKeys = fs.bProjKeysBuf[:0]
	aProjKeys, ok = addFastPredKeys(aProjKeys, plan.aFastPreds[:plan.aFastPredCount])
	if !ok {
		return nil, nil, nil, nil, nil, nil, nil, false
	}
	if !j.bindFusedIndexKey(matchB, aOpIdx, stage0,
		st.operandFilters[aOpIdx].eqs, st.operandFilters[bOpIdx].eqs,
		args, &aProjKeys, fs.consts[:], fs.cTexts[:], &fs.nConst, &plan.bKeySpecs) {
		return nil, nil, nil, nil, nil, nil, nil, false
	}
	findBKeySpec = func(key string) (inljLeftPKKeySpec, bool) {
		for c := range matchB.arity {
			if trimSlash(plan.bKeySpecs[c].colKey) == key {
				return plan.bKeySpecs[c], true
			}
		}
		return inljLeftPKKeySpec{}, false
	}
	preds := plan.bFastPreds[:plan.bFastPredCount]
	plan.bFastPredCount = 0
	for _, pred := range preds {
		if spec, isKey := findBKeySpec(pred.key); isKey && spec.kind == leftPKKeyConst &&
			pred.acceptsKey(&fs.consts[spec.idx]) {
			continue
		}
		bProjKeys, pred.colIdx, ok = addUniqueKey(bProjKeys, pred.key)
		if !ok {
			return nil, nil, nil, nil, nil, nil, nil, false
		}
		plan.bFastPreds[plan.bFastPredCount] = pred
		plan.bFastPredCount++
	}
	return fs, aProj, stage0, stage1, aProjKeys, bProjKeys, findBKeySpec, true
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
	st := j.ensureINLJ()
	clear(st.operandFiltered)
	clear(st.stageFiltered)
	if !st.extraPrepared {
		if !st.configured {
			j.prepareOperandFilters(s)
		}
		j.attachStageExtraWhere(s)
	}
	var bBatch BatchJoinKeyProber
	fs, aProj, _, _, aProjKeys, bProjKeys, findBKeySpec, ok := j.planFusedAB(true, idxSource, args, limitVal, e.Options.Cancel, &bBatch)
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
		aProjKeys, plan.tieColIdx, ok = addUniqueKey(aProjKeys, tk)
		if !ok {
			return Cursor{}, false, nil
		}
	}
	aProjKeys, plan.bSortColIdx, ok = addUniqueKey(aProjKeys, ord0Key)
	if !ok {
		return Cursor{}, false, nil
	}
	for i := range tree.Columns {
		col := &tree.Columns[i]
		if col.Agg != sqlast.AggNone || col.Window != nil || col.Scalar != nil ||
			col.Path == nil || col.Path.MergedUsing != 0 ||
			len(col.Path.Segments) != 1 || col.Path.Segments[0].IsIndex {
			return Cursor{}, false, nil
		}
		if col.Path.Source != plan.aOpIdx && col.Path.Source != plan.bOpIdx {
			return Cursor{}, false, nil
		}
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
		key := col.Path.Segments[0].Key
		srcIdx := col.Path.Source
		if ci, okC := j.findFusedConstForEq(st.operandFilters[srcIdx].eqs, key, args, fs.consts[:], fs.cTexts[:], &fs.nConst); okC {
			outSpecs[i] = inljLeftPKEmitSpec{kind: leftPKEmitConst, idx: ci}
			continue
		}
		if srcIdx == plan.bOpIdx {
			if spec, isKey := findBKeySpec(key); isKey {
				kind := leftPKEmitConst
				if spec.kind == leftPKKeyFromA {
					kind = leftPKEmitA
				}
				outSpecs[i] = inljLeftPKEmitSpec{kind: kind, idx: spec.idx}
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
	st := j.inlj
	plan := &fs.plan
	if okA, errA := j.bindFusedAKeys(plan.matchA, s.args, fs.aKeys[:], fs.aText[:]); errA != nil {
		return Cursor{}, false, errA
	} else if !okA {
		return Cursor{}, false, nil
	}
	err := aProj.ProbeIndexProjectedInto(
		plan.matchA.index.Name, fs.aKeys[:plan.matchA.arity], plan.aProjKeys, &st.maskScratch, fs,
	)
	if err != nil {
		if errors.Is(err, errFusedPKDeclined) || fs.declined {
			return Cursor{}, false, nil
		}
		return Cursor{}, false, err
	}
	if fs.declined {
		return Cursor{}, false, nil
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

	s.prepareRouterResult(&e.Result, min(limitVal, len(fs.twoWayRow)))
	emitted := 0
	for start := 0; start < len(fs.twoWayRow) && emitted < limitVal; {
		end := min(len(fs.twoWayRow), start+(limitVal-emitted))
		batchN := end - start
		fs.bAsk = resize(fs.bAsk, batchN*bArity)
		fs.bVals = resize(fs.bVals, batchN*bCols)
		fs.bFound = resize(fs.bFound, batchN)

		for bi := 0; bi < batchN; bi++ {
			row := &fs.twoWayRow[start+bi]
			bProbeable, ok := fs.buildPKProbeKeys(bArity, &plan.bKeySpecs, fs.aVals[row.aOff:], nil, &fs.bKeys)
			if !ok || !bProbeable {
				e.clearBorrowedViews()
				return Cursor{}, false, nil
			}
			copy(fs.bAsk[bi*bArity:(bi+1)*bArity], fs.bKeys[:bArity])
		}

		projected, pErr := bBatch.ProbePrimaryProjectedMany(fs.bAsk, plan.bProjKeys, fs.bVals, fs.bFound)
		if pErr != nil {
			e.clearBorrowedViews()
			return Cursor{}, false, pErr
		}
		if !projected {
			e.clearBorrowedViews()
			return Cursor{}, false, nil
		}
		fs.probes += uint64(batchN)

		for bi := 0; bi < batchN && emitted < limitVal; bi++ {
			if !fs.bFound[bi] {
				continue
			}
			bBase := bi * bCols
			keepB, ok := evalFusedFastLocalPreds(fs.bVals[bBase:bBase+bCols], bFast)
			if !ok {
				e.clearBorrowedViews()
				return Cursor{}, false, nil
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
					e.clearBorrowedViews()
					return Cursor{}, false, nil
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
	fs, aProj, _, stage1, aProjKeys, bProjKeys, findBKeySpec, ok := j.planFusedAB(false, idxSource, args, limitVal, parent.Options.Cancel, &bBatch)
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
		matchC, matchedC = stage1.matchJoinIndex(st.indexesBuf, nil)
		if !matchedC || !matchC.index.Primary || !matchC.fullMatch {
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
	switch bCmpOp {
	case sqlast.OpGt, sqlast.OpGe, sqlast.OpLt, sqlast.OpLe, sqlast.OpEq:
	default:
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

	bProjKeys, plan.bCmpColIdx, ok = addUniqueKey(bProjKeys, bCmpKey)
	if !ok {
		return Source{}, false, nil
	}
	bProjKeys, plan.bSortColIdx, ok = addUniqueKey(bProjKeys, bSortKey)
	if !ok {
		return Source{}, false, nil
	}
	if plan.hasTie {
		if spec, isKey := findBKeySpec(tieKey); !plan.tieFromA && isKey && spec.kind == leftPKKeyFromA {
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
	if !j.bindFusedCKeys(plan, stage1, &aProjKeys, &bProjKeys, args, fs) {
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
	if !j.compileLeftPKEmitSpecs(plan, args, fs, findBKeySpec) {
		return Source{}, false, nil
	}
	return j.execAndEmitFused3WayLeftPK(parent, fs, aProj, bBatch, cBatch, args, frame)
}

func (j *statementRelationJoin) bindFusedCKeys(
	plan *inljFusedPKPlan,
	stage1 *relationJoinStage,
	aProjKeys, bProjKeys *[]string,
	args []any,
	fs *inljFusedPKState,
) bool {
	st := j.inlj
	for c := range plan.matchC.arity {
		src := plan.matchC.sources[c]
		colName := plan.matchC.index.Columns[c]
		if src.kind == inljKeyFromOperand {
			ci, cok := j.addFusedConst(src.operand, args, fs.consts[:], fs.cTexts[:], &fs.nConst)
			if !cok {
				return false
			}
			plan.cKeySpecs[c] = inljLeftPKKeySpec{kind: leftPKKeyConst, idx: ci, colKey: colName}
			continue
		}
		jk := stage1.ref.On.Keys[src.joinIdx].Left
		if jk == nil || len(jk.Segments) != 1 || jk.Segments[0].IsIndex {
			return false
		}
		colKey := jk.Segments[0].Key
		if jk.Source == plan.bOpIdx {
			remapped := false
			for bk := range plan.matchB.arity {
				if trimSlash(plan.bKeySpecs[bk].colKey) == colKey {
					plan.cKeySpecs[c] = inljLeftPKKeySpec{kind: plan.bKeySpecs[bk].kind, idx: plan.bKeySpecs[bk].idx, colKey: colName}
					remapped = true
					break
				}
			}
			if remapped {
				continue
			}
		} else if jk.Source != plan.aOpIdx {
			return false
		}
		if ci, okC := j.findFusedConstForEq(st.operandFilters[jk.Source].eqs, colKey, args, fs.consts[:], fs.cTexts[:], &fs.nConst); okC {
			plan.cKeySpecs[c] = inljLeftPKKeySpec{kind: leftPKKeyConst, idx: ci, colKey: colName}
			continue
		}
		var col int
		var ok bool
		if jk.Source == plan.aOpIdx {
			*aProjKeys, col, ok = addUniqueKey(*aProjKeys, colKey)
			plan.cKeySpecs[c] = inljLeftPKKeySpec{kind: leftPKKeyFromA, idx: col, colKey: colName}
		} else {
			*bProjKeys, col, ok = addUniqueKey(*bProjKeys, colKey)
			plan.cKeySpecs[c] = inljLeftPKKeySpec{kind: leftPKKeyFromB, idx: col, colKey: colName}
		}
		if !ok {
			return false
		}
	}
	return true
}

func (j *statementRelationJoin) compileLeftPKEmitSpecs(
	plan *inljFusedPKPlan,
	args []any,
	fs *inljFusedPKState,
	findBKeySpec func(string) (inljLeftPKKeySpec, bool),
) bool {
	st := j.inlj
	findConst := func(eqs []inljLocalEq, key string) (int, bool) {
		return j.findFusedConstForEq(eqs, key, args, fs.consts[:], fs.cTexts[:], &fs.nConst)
	}
	for i, k := range plan.aOutKeys {
		if idx := findKeyIndex(plan.aProjKeys, k); idx >= 0 {
			plan.aEmit[i] = inljLeftPKEmitSpec{kind: leftPKEmitA, idx: idx, name: k}
		} else if ci, okC := findConst(st.operandFilters[plan.aOpIdx].eqs, k); okC {
			plan.aEmit[i] = inljLeftPKEmitSpec{kind: leftPKEmitConst, idx: ci, name: k}
		} else {
			return false
		}
	}
	for i, k := range plan.bOutKeys {
		if idx := findKeyIndex(plan.bProjKeys, k); idx >= 0 {
			plan.bEmit[i] = inljLeftPKEmitSpec{kind: leftPKEmitB, idx: idx, name: k}
		} else if spec, isKey := findBKeySpec(k); isKey {
			kind := leftPKEmitConst
			if spec.kind == leftPKKeyFromA {
				kind = leftPKEmitA
			}
			plan.bEmit[i] = inljLeftPKEmitSpec{kind: kind, idx: spec.idx, name: k}
		} else if ci, okC := findConst(st.operandFilters[plan.bOpIdx].eqs, k); okC {
			plan.bEmit[i] = inljLeftPKEmitSpec{kind: leftPKEmitConst, idx: ci, name: k}
		} else {
			return false
		}
	}
	for i, k := range plan.cOutKeys {
		if k == plan.cColKey {
			plan.cEmit[i] = inljLeftPKEmitSpec{kind: leftPKEmitCCol, name: k}
			continue
		}
		matched := false
		for ck := range plan.matchC.arity {
			if trimSlash(plan.cKeySpecs[ck].colKey) != k {
				continue
			}
			spec := plan.cKeySpecs[ck]
			kind := leftPKEmitConst
			if spec.kind == leftPKKeyFromA {
				kind = leftPKEmitA
			} else if spec.kind == leftPKKeyFromB {
				kind = leftPKEmitB
			}
			plan.cEmit[i] = inljLeftPKEmitSpec{kind: kind, idx: spec.idx, name: k}
			matched = true
			break
		}
		if !matched {
			return false
		}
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
	st := j.inlj
	plan := &fs.plan
	if okA, errA := j.bindFusedAKeys(plan.matchA, args, fs.aKeys[:], fs.aText[:]); errA != nil {
		return Source{}, false, errA
	} else if !okA {
		return Source{}, false, nil
	}

	bBatch.BeginPrimaryBatch()
	defer bBatch.EndPrimaryBatch()
	cBatch.BeginPrimaryBatch()
	defer cBatch.EndPrimaryBatch()

	err := aProj.ProbeIndexProjectedInto(
		plan.matchA.index.Name, fs.aKeys[:plan.matchA.arity], plan.aProjKeys, &st.maskScratch, fs,
	)
	if err == nil && !fs.declined {
		err = fs.joinBatch()
	}
	if err != nil {
		if errors.Is(err, errFusedPKDeclined) || fs.declined {
			return Source{}, false, nil
		}
		return Source{}, false, err
	}
	if fs.declined {
		return Source{}, false, nil
	}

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
	out.columns[colA].owner = &opA.spool
	out.columns[colB].owner = &opB.spool
	out.columns[colC].owner = &opC.spool

	var valsBuf [MaxProjectedJoinFields]JoinProjectedValue
	emitDoc := func(sp *relationSpool, active *int64, specs []inljLeftPKEmitSpec, entry *inljLeftPKHeapEntry, outKeys []string) (spoolCell, error) {
		for i := range len(outKeys) {
			spec := specs[i]
			switch spec.kind {
			case leftPKEmitNull:
				valsBuf[i] = JoinProjectedValue{Kind: TypeNull}
			case leftPKEmitConst:
				kv := fs.consts[spec.idx]
				switch kv.Kind {
				case TypeNumber:
					valsBuf[i] = JoinProjectedValue{Kind: TypeNumber, Int64: kv.Int64}
				case TypeString:
					valsBuf[i] = JoinProjectedValue{Kind: TypeString, Text: byteview.Bytes(kv.String)}
				case TypeBool:
					valsBuf[i] = JoinProjectedValue{Kind: TypeBool, Bool: kv.Bool}
				default:
					valsBuf[i] = JoinProjectedValue{Kind: TypeNull}
				}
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
			st.projDocBuf, parent.Options.Cancel, frame,
			"fused left pk join document", active,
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
		var cellC spoolCell
		if entry.cHasRow {
			var errC error
			cellC, errC = emitDoc(&opC.spool, &opC.active, plan.cEmit[:len(plan.cOutKeys)], entry, plan.cOutKeys)
			if errC != nil {
				j.releaseExecution(frame)
				return Source{}, false, errC
			}
		} else {
			cellC = spoolNullBytesCell()
		}
		out.columns[colA].cells = append(out.columns[colA].cells, cellA)
		out.columns[colB].cells = append(out.columns[colB].cells, cellB)
		out.columns[colC].cells = append(out.columns[colC].cells, cellC)
	}
	out.rows = fs.heapLen
	out.plannedData = out.dataLen
	j.activeBytes[0] = 0
	j.lastPairs[0] = uint64(fs.pairs)
	j.lastPairs[1] = uint64(fs.heapLen)
	j.lastAlgorithm[0] = joinAlgoIndexNestedLoop
	j.lastAlgorithm[1] = joinAlgoIndexNestedLoop
	j.lastProbes[0] = fs.probes
	j.lastProbes[1] = 0
	j.final = out
	j.publishStats(out)
	return out.source(), true, nil
}

// --- Shared fused PK helpers ---

func (arena *byteSlabArena) appendQuotedSimple(s string) []byte {
	dst := arena.alloc(len(s) + 2)
	dst[0] = '"'
	copy(dst[1:], s)
	dst[len(s)+1] = '"'
	return dst
}

func isSimpleJSONText(b []byte) bool {
	for _, c := range b {
		if c < 0x20 || c == '"' || c == '\\' {
			return false
		}
	}
	return true
}

func parseTopLevelScalarPath(expr *sqlast.ScalarExpr) (src int, key string, ok bool) {
	if expr == nil || expr.Kind != sqlast.ScalarPath || expr.Path == nil || expr.Path.MergedUsing != 0 ||
		len(expr.Path.Segments) != 1 || expr.Path.Segments[0].IsIndex || expr.Path.Segments[0].Key == "" {
		return 0, "", false
	}
	return expr.Path.Source, expr.Path.Segments[0].Key, true
}

func parseCoalesceInt64(expr *sqlast.ScalarExpr) (src int, key string, def int64, ok bool) {
	if expr == nil || expr.Kind != sqlast.ScalarBinary || expr.Op != sqlast.ScalarCoalesce {
		return 0, "", 0, false
	}
	s, k, pok := parseTopLevelScalarPath(expr.Left)
	if !pok || expr.Right == nil || expr.Right.Kind != sqlast.ScalarLiteral ||
		expr.Right.Value.Kind != sqlast.OperandNumber {
		return 0, "", 0, false
	}
	iv, err := strconv.ParseInt(expr.Right.Value.Text, 10, 64)
	if err != nil {
		return 0, "", 0, false
	}
	return s, k, iv, true
}

func reverseCmpOp(op sqlast.CmpOp) (sqlast.CmpOp, bool) {
	switch op {
	case sqlast.OpGt:
		return sqlast.OpLt, true
	case sqlast.OpGe:
		return sqlast.OpLe, true
	case sqlast.OpLt:
		return sqlast.OpGt, true
	case sqlast.OpLe:
		return sqlast.OpGe, true
	case sqlast.OpEq:
		return sqlast.OpEq, true
	default:
		return 0, false
	}
}

func (j *statementRelationJoin) compileFastLocalExprs(exprs []*sqlast.Expr, args []any, dst *[8]inljFastLocalPred) (int, bool) {
	if len(exprs) > len(dst) {
		return 0, false
	}
	for i, expr := range exprs {
		if expr == nil || expr.Negated || expr.Path == nil || expr.Path.MergedUsing != 0 ||
			len(expr.Path.Segments) != 1 || expr.Path.Segments[0].IsIndex ||
			expr.RightPath != nil || expr.Subquery != nil ||
			expr.ScalarLeft != nil || expr.ScalarRight != nil || expr.Agg != sqlast.AggNone {
			return 0, false
		}
		key := expr.Path.Segments[0].Key
		switch {
		case expr.Kind == sqlast.ExprIsNull:
			dst[i] = inljFastLocalPred{kind: inljFastLocalIsNull, key: key}
		case expr.Kind == sqlast.ExprCompare && expr.Op == sqlast.OpEq:
			val, known, err := j.joinOperand(expr.Value, args)
			if err != nil || !known {
				return 0, false
			}
			switch {
			case val.kind == kindNumber && val.isInt:
				dst[i] = inljFastLocalPred{kind: inljFastLocalEqInt, key: key, ival: val.ival}
			case val.kind == kindString:
				dst[i] = inljFastLocalPred{kind: inljFastLocalEqStr, key: key, sval: val.sval}
			case val.kind == kindBool:
				dst[i] = inljFastLocalPred{kind: inljFastLocalEqBool, key: key, bval: val.bval}
			default:
				return 0, false
			}
		default:
			return 0, false
		}
	}
	return len(exprs), true
}

func addUniqueKey(keys []string, k string) ([]string, int, bool) {
	for i, existing := range keys {
		if existing == k {
			return keys, i, true
		}
	}
	if len(keys) >= MaxProjectedJoinFields {
		return keys, -1, false
	}
	return append(keys, k), len(keys), true
}

func trimSlash(s string) string {
	if len(s) > 0 && s[0] == '/' {
		return s[1:]
	}
	return s
}

func (j *statementRelationJoin) addFusedConst(
	op sqlast.Operand, args []any, consts []JoinKeyValue, cTexts [][64]byte, nConst *int,
) (int, bool) {
	val, known, vErr := j.joinOperand(op, args)
	if vErr != nil || !known || val.kind == kindNull || *nConst >= len(consts) {
		return -1, false
	}
	idx := *nConst
	if val.kind == kindNumber && !val.isInt && len(val.num) > 0 {
		if len(val.num) > len(cTexts[idx]) {
			return -1, false
		}
		n := copy(cTexts[idx][:], val.num)
		val.num = cTexts[idx][:n]
	}
	kv := scalarToJoinKeyValue(val)
	if kv.Kind != TypeBool && kv.Kind != TypeString && (kv.Kind != TypeNumber || !kv.IsInt) {
		return -1, false
	}
	consts[idx] = kv
	*nConst++
	return idx, true
}

func (j *statementRelationJoin) findFusedConstForEq(
	eqs []inljLocalEq, key string, args []any, consts []JoinKeyValue, cTexts [][64]byte, nConst *int,
) (int, bool) {
	for _, eq := range eqs {
		if trimSlash(eq.path) == key {
			return j.addFusedConst(eq.operand, args, consts, cTexts, nConst)
		}
	}
	return -1, false
}

func (j *statementRelationJoin) bindFusedIndexKey(
	match inljIndexMatch,
	aOpIdx int,
	stage *relationJoinStage,
	aEqs, bEqs []inljLocalEq,
	args []any,
	aProjKeys *[]string,
	consts []JoinKeyValue,
	cTexts [][64]byte,
	nConst *int,
	dst *[store.MaxIndexColumns]inljLeftPKKeySpec,
) bool {
	for c := range match.arity {
		src := match.sources[c]
		if src.kind == inljKeyFromOperand {
			ci, cok := j.addFusedConst(src.operand, args, consts, cTexts, nConst)
			if !cok {
				return false
			}
			dst[c] = inljLeftPKKeySpec{kind: leftPKKeyConst, idx: ci, colKey: match.index.Columns[c]}
			continue
		}
		jk := stage.ref.On.Keys[src.joinIdx].Left
		if jk == nil || jk.Source != aOpIdx || len(jk.Segments) != 1 || jk.Segments[0].IsIndex {
			return false
		}
		colKey := jk.Segments[0].Key
		if ci, okC := j.findFusedConstForEq(aEqs, colKey, args, consts, cTexts, nConst); okC {
			dst[c] = inljLeftPKKeySpec{kind: leftPKKeyConst, idx: ci, colKey: match.index.Columns[c]}
			continue
		}
		if ci, okC := j.findFusedConstForEq(bEqs, trimSlash(match.index.Columns[c]), args, consts, cTexts, nConst); okC {
			dst[c] = inljLeftPKKeySpec{kind: leftPKKeyConst, idx: ci, colKey: match.index.Columns[c]}
			continue
		}
		var col int
		var ok bool
		*aProjKeys, col, ok = addUniqueKey(*aProjKeys, colKey)
		if !ok {
			return false
		}
		dst[c] = inljLeftPKKeySpec{kind: leftPKKeyFromA, idx: col, colKey: match.index.Columns[c]}
	}
	return true
}

func (j *statementRelationJoin) bindFusedAKeys(
	matchA inljIndexMatch,
	args []any,
	aKeys []JoinKeyValue,
	aText [][64]byte,
) (bool, error) {
	for c := range matchA.arity {
		val, known, vErr := j.joinOperand(matchA.sources[c].operand, args)
		if vErr != nil {
			return false, vErr
		}
		if !known || val.kind == kindNull {
			return false, nil
		}
		if val.kind == kindNumber && !val.isInt && len(val.num) > 0 {
			if len(val.num) > len(aText[c]) {
				return false, nil
			}
			n := copy(aText[c][:], val.num)
			val.num = aText[c][:n]
		}
		aKeys[c] = scalarToJoinKeyValue(val)
	}
	return true, nil
}

func fusedQueryLimit(owner *Statement, args []any, maxLimit int) (int, bool) {
	tree := owner.tree
	if tree.Set != nil || tree.Limit == nil || tree.Offset != nil ||
		tree.Distinct || len(tree.GroupBy) != 0 || tree.Having != nil ||
		selectHasAggregate(tree) || owner.window() != nil ||
		owner.distinctOn != nil || owner.extAgg != nil ||
		len(tree.OrderBy) < 1 || len(tree.OrderBy) > 2 {
		return 0, false
	}
	limitVal, err := rowCount(tree.Limit, args, "LIMIT")
	if err != nil || limitVal <= 0 || limitVal > maxLimit {
		return 0, false
	}
	return limitVal, true
}

func parseTopLevelOrderPath(ord sqlast.OrderTerm) (src int, key string, ok bool) {
	if ord.Output != 0 || ord.Scalar != nil || ord.Path == nil || ord.Path.MergedUsing != 0 ||
		len(ord.Path.Segments) != 1 || ord.Path.Segments[0].IsIndex {
		return 0, "", false
	}
	return ord.Path.Source, ord.Path.Segments[0].Key, true
}

func findFusedResidualWhere(conjuncts, aExprs, bExprs []*sqlast.Expr) (residual *sqlast.Expr, ok bool) {
	for _, c := range conjuncts {
		if c == nil || slices.Contains(aExprs, c) || slices.Contains(bExprs, c) {
			continue
		}
		if residual != nil {
			return nil, false
		}
		residual = c
	}
	return residual, true
}

func addFastPredKeys(dst []string, preds []inljFastLocalPred) ([]string, bool) {
	for i := range preds {
		var col int
		var ok bool
		dst, col, ok = addUniqueKey(dst, preds[i].key)
		if !ok {
			return dst, false
		}
		preds[i].colIdx = col
	}
	return dst, true
}

func findKeyIndex(list []string, key string) int {
	for i, k := range list {
		if k == key {
			return i
		}
	}
	return -1
}

func mapFastPredCols(preds []inljFastLocalPred, projKeys []string) bool {
	for i := range preds {
		col := findKeyIndex(projKeys, preds[i].key)
		if col < 0 {
			return false
		}
		preds[i].colIdx = col
	}
	return true
}

func (j *statementRelationJoin) resolveFusedABProbers(
	idxSource IndexedJoinSource,
	aOpIdx, bOpIdx int,
	stage0 *relationJoinStage,
) (ProjectedIndexKeyProber, BatchJoinKeyProber, inljIndexMatch, inljIndexMatch, bool) {
	aProber, okA := idxSource.JoinProber(j.operands[aOpIdx].ref.Name)
	bProber, okB := idxSource.JoinProber(j.operands[bOpIdx].ref.Name)
	if !okA || !okB || aProber == nil || bProber == nil {
		return nil, nil, inljIndexMatch{}, inljIndexMatch{}, false
	}
	aProj, hasAProj := aProber.(ProjectedIndexKeyProber)
	bBatch, hasBBatch := bProber.(BatchJoinKeyProber)
	bExact, hasBExact := bProber.(ExactPrimaryKeyProber)
	if !hasAProj || !hasBBatch || !hasBExact || !bExact.ExactPrimaryKeyMatch() {
		return nil, nil, inljIndexMatch{}, inljIndexMatch{}, false
	}
	st := j.inlj
	st.indexesBuf = aProber.AppendJoinIndexes(st.indexesBuf[:0])
	matchA, matchedA := matchLocalFilterIndex(st.indexesBuf, st.operandFilters[aOpIdx].eqs)
	if !matchedA || matchA.index.Primary {
		return nil, nil, inljIndexMatch{}, inljIndexMatch{}, false
	}
	st.indexesBuf = bProber.AppendJoinIndexes(st.indexesBuf[:0])
	matchB, matchedB := stage0.matchJoinIndex(st.indexesBuf, st.operandFilters[bOpIdx].eqs)
	if !matchedB || !matchB.index.Primary || !matchB.fullMatch {
		return nil, nil, inljIndexMatch{}, inljIndexMatch{}, false
	}
	return aProj, bBatch, matchA, matchB, true
}

func evalFastLocalCompactPreds(sc *storeio.MaskProjectScratch, ri int, fast []inljFastLocalPred) (keep, supported bool) {
	for _, fp := range fast {
		v := sc.Col(fp.colIdx, ri)
		switch fp.kind {
		case inljFastLocalIsNull:
			if v.Kind != storeio.CompactPointMissing && v.Kind != storeio.CompactPointNull {
				return false, true
			}
		case inljFastLocalEqInt:
			if v.Kind != storeio.CompactPointInt64 || v.IntVal != fp.ival {
				return false, true
			}
		case inljFastLocalEqStr:
			if v.Kind != storeio.CompactPointString || byteview.String(v.Text) != fp.sval {
				return false, true
			}
		case inljFastLocalEqBool:
			if v.Kind != storeio.CompactPointBool || v.BoolVal != fp.bval {
				return false, true
			}
		default:
			return false, false
		}
	}
	return true, true
}

func evalFusedFastLocalPreds(vals []JoinProjectedValue, fast []inljFastLocalPred) (keep, supported bool) {
	for _, fp := range fast {
		v := vals[fp.colIdx]
		switch fp.kind {
		case inljFastLocalIsNull:
			if !v.Missing && v.Kind != TypeNull {
				return false, true
			}
		case inljFastLocalEqInt:
			if v.Missing || v.Kind != TypeNumber || v.Int64 != fp.ival {
				return false, true
			}
		case inljFastLocalEqStr:
			if v.Missing || v.Kind != TypeString || byteview.String(v.Text) != fp.sval {
				return false, true
			}
		case inljFastLocalEqBool:
			if v.Missing || v.Kind != TypeBool || v.Bool != fp.bval {
				return false, true
			}
		default:
			return false, false
		}
	}
	return true, true
}

func (fp *inljFastLocalPred) acceptsKey(key *JoinKeyValue) bool {
	switch fp.kind {
	case inljFastLocalEqInt:
		return key.Kind == TypeNumber && key.IsInt && key.Int64 == fp.ival
	case inljFastLocalEqStr:
		return key.Kind == TypeString && key.String == fp.sval
	case inljFastLocalEqBool:
		return key.Kind == TypeBool && key.Bool == fp.bval
	}
	return false
}

func compactPointToJoinKey(cv storeio.CompactPointValue, text []byte) (JoinKeyValue, bool) {
	switch cv.Kind {
	case storeio.CompactPointInt64:
		return JoinKeyValue{Kind: TypeNumber, IsInt: true, Int64: cv.IntVal}, true
	case storeio.CompactPointString:
		_, _, b := unpackCompactString(cv, text)
		return JoinKeyValue{Kind: TypeString, String: byteview.String(b)}, true
	case storeio.CompactPointBool:
		return JoinKeyValue{Kind: TypeBool, Bool: cv.BoolVal}, true
	default:
		return JoinKeyValue{}, false
	}
}

func projectedToJoinKey(jv JoinProjectedValue) (JoinKeyValue, bool) {
	if jv.Missing {
		return JoinKeyValue{}, false
	}
	switch jv.Kind {
	case TypeNumber:
		return JoinKeyValue{Kind: TypeNumber, IsInt: true, Int64: jv.Int64}, true
	case TypeString:
		return JoinKeyValue{Kind: TypeString, String: byteview.String(jv.Text)}, true
	case TypeBool:
		return JoinKeyValue{Kind: TypeBool, Bool: jv.Bool}, true
	default:
		return JoinKeyValue{}, false
	}
}

func compactPointToHeapVal(cv *storeio.CompactPointValue, srcText []byte, text *[]byte) (inljLeftPKHeapVal, bool) {
	switch cv.Kind {
	case storeio.CompactPointMissing:
		return inljLeftPKHeapVal{missing: true}, true
	case storeio.CompactPointNull:
		return inljLeftPKHeapVal{kind: TypeNull}, true
	case storeio.CompactPointBool:
		return inljLeftPKHeapVal{kind: TypeBool, bval: cv.BoolVal}, true
	case storeio.CompactPointInt64:
		return inljLeftPKHeapVal{kind: TypeNumber, ival: cv.IntVal}, true
	case storeio.CompactPointString:
		_, ln, b := unpackCompactString(*cv, srcText)
		off := len(*text)
		*text = append(*text, b...)
		return inljLeftPKHeapVal{kind: TypeString, textOff: off, textLen: ln}, true
	default:
		return inljLeftPKHeapVal{}, false
	}
}

func projectedToHeapVal(jv JoinProjectedValue, text *[]byte) (inljLeftPKHeapVal, bool) {
	if jv.Missing {
		return inljLeftPKHeapVal{missing: true}, true
	}
	switch jv.Kind {
	case TypeNull, TypeBool, TypeNumber:
		return inljLeftPKHeapVal{kind: jv.Kind, bval: jv.Bool, ival: jv.Int64}, true
	case TypeString:
		off := len(*text)
		*text = append(*text, jv.Text...)
		return inljLeftPKHeapVal{kind: TypeString, textOff: off, textLen: len(jv.Text)}, true
	default:
		return inljLeftPKHeapVal{}, false
	}
}

func heapValToProjected(hv inljLeftPKHeapVal, text []byte) JoinProjectedValue {
	if hv.missing {
		return JoinProjectedValue{Missing: true}
	}
	switch hv.kind {
	case TypeNull:
		return JoinProjectedValue{Kind: TypeNull}
	case TypeBool:
		return JoinProjectedValue{Kind: TypeBool, Bool: hv.bval}
	case TypeNumber:
		return JoinProjectedValue{Kind: TypeNumber, Int64: hv.ival}
	case TypeString:
		return JoinProjectedValue{Kind: TypeString, Text: text[hv.textOff : hv.textOff+hv.textLen]}
	default:
		return JoinProjectedValue{Kind: TypeNull}
	}
}

func routerBoolCell(b bool) Cell {
	if b {
		return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
	}
	return Cell{kind: TypeBool, raw: falseBytes}
}

func routerSimpleTextCell(arena *byteSlabArena, txt string) Cell {
	raw := arena.appendQuotedSimple(txt)
	return Cell{kind: TypeString, raw: raw, text: byteview.String(raw[1 : len(raw)-1])}
}

func routerCellFromKV(arena *byteSlabArena, kv JoinKeyValue) Cell {
	switch kv.Kind {
	case TypeNumber:
		return routerIntCell(uint64(kv.Int64))
	case TypeBool:
		return routerBoolCell(kv.Bool)
	case TypeString:
		if isSimpleJSONText([]byte(kv.String)) {
			return routerSimpleTextCell(arena, kv.String)
		}
		raw := arena.appendJSONString(kv.String)
		return Cell{kind: TypeString, raw: raw, text: byteview.String(arena.appendBytes([]byte(kv.String)))}
	default:
		return Cell{kind: TypeNull, raw: nullBytes}
	}
}

func routerCellFromCompact(arena *byteSlabArena, av storeio.CompactPointValue, text []byte) Cell {
	switch av.Kind {
	case storeio.CompactPointInt64:
		return routerIntCell(uint64(av.IntVal))
	case storeio.CompactPointBool:
		return routerBoolCell(av.BoolVal)
	case storeio.CompactPointString:
		_, _, b := unpackCompactString(av, text)
		return routerSimpleTextCell(arena, byteview.String(b))
	default:
		return Cell{kind: TypeNull, raw: nullBytes}
	}
}

func routerCellFromProjected(arena *byteSlabArena, bv JoinProjectedValue) (Cell, bool) {
	if bv.Missing || bv.Kind == TypeNull {
		return Cell{kind: TypeNull, raw: nullBytes}, true
	}
	switch bv.Kind {
	case TypeNumber:
		return routerIntCell(uint64(bv.Int64)), true
	case TypeBool:
		return routerBoolCell(bv.Bool), true
	case TypeString:
		if !isSimpleJSONText(bv.Text) {
			return Cell{}, false
		}
		return routerSimpleTextCell(arena, byteview.String(bv.Text)), true
	default:
		return Cell{}, false
	}
}
