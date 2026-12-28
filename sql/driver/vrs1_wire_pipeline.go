package driver

import (
	"context"

	"github.com/thesyncim/vibedb/internal/exprjit"
	"github.com/thesyncim/vibedb/internal/memlife"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

type vrs1WireBuildBuf struct {
	nodes    [exprjit.MaxOps]exprjit.Node
	wireCols [exprjit.MaxCols]exprjit.PipelineWireCol
}

var vrs1WireBuildPool = memlife.NewPool[vrs1WireBuildBuf](nil, nil)

// bindVRS1SimplePreds binds ExprCompare, ExprBetween, and ExprIsNull predicates
// over int64/timestamp/float64 columns without touching vrs1RowsPool.
func bindVRS1SimplePreds(preds []vrs1Pred, args []any, dst []vrs1BoundPred) (out []vrs1BoundPred, alwaysNone bool, ok bool) {
	out = dst[:0]
	for i := range preds {
		pr := &preds[i]
		if pr.kind != durable.TypedColInt64 && pr.kind != durable.TypedColTimestamp && pr.kind != durable.TypedColFloat64 {
			return nil, false, false
		}
		bp := vrs1BoundPred{
			col:      pr.col,
			kind:     pr.kind,
			exprKind: pr.exprKind,
			op:       pr.op,
			negated:  pr.negated,
		}
		switch pr.exprKind {
		case sqlast.ExprIsNull:
			out = append(out, bp)
		case sqlast.ExprCompare:
			if vrs1OperandIsNull(pr.val1, args) {
				return out, true, true
			}
			var vOK bool
			if pr.kind == durable.TypedColFloat64 {
				bp.f1, vOK = extractVRS1Float64Operand(pr.val1, args)
			} else {
				bp.i1, vOK = extractVRS1Int64Operand(pr.val1, args)
			}
			if !vOK {
				return nil, false, false
			}
			out = append(out, bp)
		case sqlast.ExprBetween:
			if vrs1OperandIsNull(pr.val1, args) || vrs1OperandIsNull(pr.val2, args) {
				return out, true, true
			}
			var ok1, ok2 bool
			if pr.kind == durable.TypedColFloat64 {
				bp.f1, ok1 = extractVRS1Float64Operand(pr.val1, args)
				bp.f2, ok2 = extractVRS1Float64Operand(pr.val2, args)
			} else {
				bp.i1, ok1 = extractVRS1Int64Operand(pr.val1, args)
				bp.i2, ok2 = extractVRS1Int64Operand(pr.val2, args)
			}
			if !ok1 || !ok2 {
				return nil, false, false
			}
			out = append(out, bp)
		default:
			return nil, false, false
		}
	}
	return out, false, true
}

// tryWriteDirectPGv3Pipeline executes eligible clean VRS1 filter-scan SELECTs
// directly through exprjit.CompiledPipeline(PipelineSinkDirectPGv3), bypassing
// vrs1RowsPool, r.rowList, and query.Cell materialization. Returns handled=false
// with zero bytes flushed whenever any precondition is not satisfied.
func (p *Prepared) tryWriteDirectPGv3Pipeline(
	ctx context.Context,
	dst []byte,
	colOIDs []int32,
	formats []int16,
	args []any,
	flush func([]byte) error,
) (written []byte, rows int64, handled bool, err error) {
	s := p.statement
	c := p.session.conn
	vc := s.vrs1Cache
	if vc == nil || !vc.eligible || s.tree == nil || s.tree.Kind != sqlast.KindSelect ||
		s.tree.Select == nil || len(s.tree.Select.From) != 1 ||
		s.tree.Select.From[0].Kind != sqlast.RelationTable ||
		s.mutationCTE || s.mutation != nil || s.explain || s.referencesGraph ||
		s.tempOp || s.hasTempDep || s.portal != nil || s.outputProcedure() != nil ||
		s.views != nil || c.tx != nil || c.inExplicitTransaction() || c.clock.depth != 0 ||
		c.exec.Options.Graph != nil ||
		(c.db != nil && c.db.wasmFuncs != nil && c.db.wasmFuncs.Count() != 0) {
		return dst, 0, false, nil
	}
	plan := vc.plan
	if plan.shape != vrs1ShapeFilterScan || plan.hasOrder || plan.hasLimit || plan.hasGroupBy || len(plan.preds) == 0 {
		return dst, 0, false, nil
	}
	width := len(colOIDs)
	if width == 0 || width > exprjit.MaxCols || width != len(plan.projCols) || len(plan.preds) > vrs1MaxInlinePreds {
		return dst, 0, false, nil
	}
	// Verify every projected column has a lossless 1:1 PGv3 wire encoding in PipelineSinkDirectPGv3.
	var wireKinds [exprjit.MaxCols]exprjit.PipelineWireColKind
	for i := range width {
		oid := colOIDs[i]
		kind := plan.colKinds[i]
		switch kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			if oid != pgDirectOIDInt8 {
				return dst, 0, false, nil
			}
			wireKinds[i] = exprjit.WireColInt64
		case durable.TypedColFloat64:
			if oid != pgDirectOIDFloat8 {
				return dst, 0, false, nil
			}
			wireKinds[i] = exprjit.WireColFloat64
		case durable.TypedColText:
			switch oid {
			case pgDirectOIDText, pgDirectOIDVarchar, pgDirectOIDName, pgDirectOIDBPChar:
				wireKinds[i] = exprjit.WireColBytes
			default:
				return dst, 0, false, nil
			}
		default:
			return dst, 0, false, nil
		}
	}

	if err := contextCheckpoint(ctx); err != nil {
		return dst, 0, true, err
	}

	tableName := s.tree.Select.From[0].Name
	col, idx, ok := vc.resolveLiveVRS1Clean(c.db, tableName)
	if !ok || idx.RowCount < vrs1JITMinRows || !idx.MatchesTableState(col) {
		return dst, 0, false, nil
	}

	var stackPreds [vrs1MaxInlinePreds]vrs1BoundPred
	preds, alwaysNone, ok := bindVRS1SimplePreds(plan.preds, args, stackPreds[:0])
	if !ok {
		return dst, 0, false, nil
	}
	if alwaysNone {
		return dst, 0, true, nil
	}

	wb := vrs1WireBuildPool.Get()
	defer vrs1WireBuildPool.Put(wb)

	var colSlotMap [exprjit.MaxCols]int
	var filterSlotCount int
	nodes, filterNode, ok := vrs1CompileFilterDAG(preds, wb.nodes[:0], &colSlotMap, &filterSlotCount)
	if !ok || filterNode < 0 {
		return dst, 0, false, nil
	}
	slotCount := filterSlotCount

	// Register projected wire columns; placing text columns at sIdx >= filterSlotCount
	// keeps Program.NumCols strictly over filter columns (int64/float64).
	wireColsBuf := &wb.wireCols
	var slotKinds [exprjit.MaxCols]durable.TypedColumnKind
	for sIdx := range filterSlotCount {
		for _, pr := range preds {
			if pr.col == colSlotMap[sIdx] {
				slotKinds[sIdx] = pr.kind
				break
			}
		}
	}
	addWireSlot := func(tCol int, kind durable.TypedColumnKind) (int, bool) {
		for sIdx := range slotCount {
			if colSlotMap[sIdx] == tCol {
				return sIdx, true
			}
		}
		if slotCount >= exprjit.MaxCols {
			return 0, false
		}
		sIdx := slotCount
		colSlotMap[sIdx] = tCol
		slotKinds[sIdx] = kind
		slotCount++
		return sIdx, true
	}
	for i := range width {
		sIdx, sOK := addWireSlot(plan.projCols[i], plan.colKinds[i])
		if !sOK {
			return dst, 0, false, nil
		}
		wireColsBuf[i] = exprjit.PipelineWireCol{
			ColIdx: sIdx,
			Kind:   wireKinds[i],
			Binary: pgDirectFormatFor(formats, i) == 1,
		}
	}
	wireCols := wireColsBuf[:width]

	// Bind all cached column slices (zero decode/copy on warm runs).
	var pCols exprjit.PipelineCols
	pCols.RowCount = idx.RowCount
	for sIdx := range slotCount {
		cb, nw, _, cerr := vc.ensureCachedWorkCol(idx, colSlotMap[sIdx], slotKinds[sIdx])
		if cerr != nil {
			return dst, 0, false, nil
		}
		switch slotKinds[sIdx] {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			pCols.Cols[sIdx] = cb.ints
		case durable.TypedColFloat64:
			pCols.F64Cols[sIdx] = cb.floats
		case durable.TypedColText:
			pCols.BytesCols[sIdx] = cb.tSpans
		default:
			return dst, 0, false, nil
		}
		if len(nw) != 0 {
			pCols.ColNulls[sIdx] = nw
		}
	}

	prog := exprjit.Program{
		Nodes:      nodes,
		NumCols:    filterSlotCount,
		FilterNode: filterNode,
		ValueNode:  -1,
		GroupCol:   -1,
	}
	fp := vrs1PipelineFingerprint(&prog, exprjit.PipelineSinkDirectPGv3, wireCols)
	pipeCP := lookupVRS1PipelineFast(fp)
	cached := true
	if pipeCP == nil {
		spec := exprjit.PipelineSpec{
			NumCols:    filterSlotCount,
			Nodes:      nodes,
			FilterNode: filterNode,
			ValueNode:  -1,
			GroupCol:   -1,
			Sink:       exprjit.PipelineSinkDirectPGv3,
			WireCols:   wireCols,
		}
		var perr error
		pipeCP, cached, perr = lookupOrCompileVRS1Pipeline(spec, fp)
		if perr != nil {
			return dst, 0, false, nil
		}
	}
	if !cached {
		defer pipeCP.Release()
	}

	sc := vrs1PipelineScratchPool.Get()
	defer vrs1PipelineScratchPool.Put(sc)

	baseLen := len(dst)
	if flush == nil || idx.RowCount <= 1024 {
		pRes, perr := pipeCP.ExecInto(sc, &pCols, nil, dst)
		if perr != nil {
			return dst[:baseLen], 0, false, nil
		}
		return pRes.Wire, int64(pRes.WireRows), true, nil
	}

	// Stream in 1,024-row word-aligned morsels so flush keeps cap(dst) bounded <= 64 KiB.
	const streamChunk = 1024
	var totalRows int64
	flushedAny := false
	curDst := dst
	for off := 0; off < idx.RowCount; off += streamChunk {
		if len(curDst) >= pgDirectFlushAt {
			if ferr := flush(curDst); ferr != nil {
				return curDst[:0], totalRows, true, ferr
			}
			curDst = curDst[:0]
			flushedAny = true
		}
		end := min(off+streamChunk, idx.RowCount)
		wOff := off >> 6
		wEnd := (end + 63) >> 6
		var sub exprjit.PipelineCols
		sub.RowCount = end - off
		for sIdx := range slotCount {
			if pCols.Cols[sIdx] != nil {
				sub.Cols[sIdx] = pCols.Cols[sIdx][off:end]
			}
			if pCols.F64Cols[sIdx] != nil {
				sub.F64Cols[sIdx] = pCols.F64Cols[sIdx][off:end]
			}
			if pCols.BytesCols[sIdx] != nil {
				sub.BytesCols[sIdx] = pCols.BytesCols[sIdx][off:end]
			}
			if len(pCols.ColNulls[sIdx]) != 0 {
				sub.ColNulls[sIdx] = pCols.ColNulls[sIdx][wOff:wEnd]
			}
		}
		pRes, perr := pipeCP.ExecInto(sc, &sub, nil, curDst)
		if perr != nil {
			if !flushedAny {
				return dst[:baseLen], 0, false, nil
			}
			return curDst, totalRows, true, perr
		}
		curDst = pRes.Wire
		totalRows += int64(pRes.WireRows)
	}
	return curDst, totalRows, true, nil
}
