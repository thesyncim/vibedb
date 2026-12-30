package query

import (
	"math"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibemem/memlife"
)

type compressedStripeAggSpec struct {
	p            *plan
	valToBatch   []int
	slots        [4]int
	physCols     [4]int
	nCols        int
	valIdx       int
	hasVal       bool
	hasMinMax    bool
	hasSumOrAvg  bool
	hasCountStar bool
}

type compressedStripeJITScratch struct {
	nodesBuf [exprjit.MaxOps]exprjit.Node
	types    [4]columnbatch.ColType
	in       exprjit.EvalInput
	res      exprjit.EvalResult
}

var compressedStripeJITPool = memlife.NewPool(
	func() *compressedStripeJITScratch { return &compressedStripeJITScratch{} },
	func(s *compressedStripeJITScratch) bool {
		s.in = exprjit.EvalInput{}
		s.res = exprjit.EvalResult{}
		return true
	},
)

func isValidFORALPWidth(bw uint8) bool {
	return bw == 2 || bw == 4 || bw == 8 || bw == 16 || bw == 32
}

func absUint64I64(v int64) uint64 {
	if v < 0 {
		return uint64(-(v + 1)) + 1
	}
	return uint64(v)
}

func forRangeSafeSum(base int64, bw uint8, rows int) bool {
	if rows <= 0 {
		return true
	}
	span := (uint64(1) << bw) - 1
	if base > 0 && uint64(base) > uint64(math.MaxInt64)-span {
		return false
	}
	hi := base + int64(span)
	maxAbs := max(absUint64I64(base), absUint64I64(hi))
	return maxAbs <= uint64(math.MaxInt64)/uint64(rows)
}

func (p *plan) matchCompressedStripeAgg(sc *fileColumnarScratch, projCols []int) (compressedStripeAggSpec, bool) {
	if p == nil || len(p.columns) == 0 || !exprjit.NativeJITSupported() {
		return compressedStripeAggSpec{}, false
	}
	var spec compressedStripeAggSpec
	spec.p = p
	spec.valToBatch = sc.valToBatch
	spec.valIdx = -1
	valNumPath := -1
	for _, pc := range p.columns {
		switch pc.agg {
		case aggCount:
			if pc.value >= 0 {
				return compressedStripeAggSpec{}, false
			}
			spec.hasCountStar = true
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(p.numPaths) {
				return compressedStripeAggSpec{}, false
			}
			if !spec.hasVal {
				spec.hasVal, valNumPath = true, pc.num
			} else if valNumPath != pc.num {
				return compressedStripeAggSpec{}, false
			}
			if pc.agg == aggMin || pc.agg == aggMax {
				spec.hasMinMax = true
			}
			if pc.agg == aggSum || pc.agg == aggAvg {
				spec.hasSumOrAvg = true
			}
		default:
			return compressedStripeAggSpec{}, false
		}
	}
	if p.where == nil && !spec.hasVal {
		return compressedStripeAggSpec{}, false // COUNT(*) already hits zero-decode path
	}
	if p.where != nil && !collectVCSBWhereSlots(p.where, sc.valToBatch, spec.slots[:], &spec.nCols) {
		return compressedStripeAggSpec{}, false
	}
	if spec.hasVal {
		vSlot := sc.numToBatch[valNumPath]
		if vSlot < 0 || vSlot >= len(projCols) {
			return compressedStripeAggSpec{}, false
		}
		if idx := slices.Index(spec.slots[:spec.nCols], vSlot); idx >= 0 {
			spec.valIdx = idx
		} else {
			if spec.nCols >= len(spec.slots) {
				return compressedStripeAggSpec{}, false
			}
			spec.valIdx = spec.nCols
			spec.slots[spec.nCols] = vSlot
			spec.nCols++
		}
	}
	if !resolveVCSBPhysCols(spec.slots[:spec.nCols], projCols, spec.physCols[:spec.nCols]) {
		return compressedStripeAggSpec{}, false
	}
	return spec, true
}

type compressedExprBuilder struct {
	vcsbExprBuilder
	forBase [4]int64
	forBW   [4]uint8
	isALP   [4]bool
}

func (b *compressedExprBuilder) emitColExpr(idx int) (int32, bool) {
	if b.isALP[idx] {
		return b.push(exprjit.ColRefALP(uint8(idx), uint64(b.forBW[idx]), b.forBase[idx]))
	}
	ni, ok := b.push(exprjit.ColRefFOR(uint8(idx), uint64(b.forBW[idx]), 0))
	if ok && b.forBase[idx] != 0 {
		pn, okP := b.paramVal(false, b.forBase[idx], 0)
		if !okP {
			return -1, false
		}
		ni, ok = b.push(exprjit.Binary(exprjit.OpAdd, ni, pn))
	}
	return ni, ok
}

func (b *compressedExprBuilder) bindCol(vp int) (int32, columnbatch.ColType, bool) {
	if vp < 0 || vp >= len(b.valToBatch) {
		return -1, 0, false
	}
	idx := slices.Index(b.slots[:b.nCols], b.valToBatch[vp])
	if idx < 0 {
		return -1, 0, false
	}
	t := b.types[idx]
	if b.colNodeIdx[idx] >= 0 {
		return b.colNodeIdx[idx], t, true
	}
	ni, ok := b.emitColExpr(idx)
	if !ok {
		return -1, 0, false
	}
	b.colNodeIdx[idx] = ni
	return ni, t, true
}

func (b *compressedExprBuilder) lowerCmp(vp int, op Op, lit scalar) (int32, bool) {
	cn, t, ok := b.bindCol(vp)
	isF64 := t == columnbatch.TypeFloat64
	jOp, okOp := exprjitCmpOp(op, isF64)
	if !ok || !okOp {
		return -1, false
	}
	pn, ok := b.paramLit(isF64, lit)
	if !ok {
		return -1, false
	}
	return b.push(exprjit.Binary(jOp, cn, pn))
}

func (b *compressedExprBuilder) lower(w *compiledPredicate) (int32, bool) {
	if w == nil || w.sem != semanticDefault {
		return -1, false
	}
	switch w.kind {
	case predCmp:
		if len(w.kids) != 0 {
			return -1, false
		}
		return b.lowerCmp(w.col, w.op, w.lit)
	case predCmpPath:
		ln, lt, ok1 := b.bindCol(w.col)
		rn, rt, ok2 := b.bindCol(w.slot)
		if !ok1 || !ok2 || lt != rt {
			return -1, false
		}
		jOp, ok := exprjitCmpOp(w.op, lt == columnbatch.TypeFloat64)
		if !ok {
			return -1, false
		}
		return b.push(exprjit.Binary(jOp, ln, rn))
	case predIsNull:
		cn, t, ok := b.bindCol(w.col)
		if !ok {
			return -1, false
		}
		op := exprjit.OpIsNull
		if t == columnbatch.TypeFloat64 {
			op = exprjit.OpF64IsNull
		}
		return b.push(exprjit.Unary(op, cn))
	case predIn:
		return b.lowerIn(w)
	case predNot:
		if len(w.kids) != 1 {
			return -1, false
		}
		if w.kids[0].kind == predIsNull {
			cn, t, ok := b.bindCol(w.kids[0].col)
			if !ok {
				return -1, false
			}
			op := exprjit.OpIsNotNull
			if t == columnbatch.TypeFloat64 {
				op = exprjit.OpF64IsNotNull
			}
			return b.push(exprjit.Unary(op, cn))
		}
		sub, ok := b.lower(w.kids[0])
		if !ok {
			return -1, false
		}
		return b.push(exprjit.Unary(exprjit.OpNot, sub))
	case predAnd, predOr:
		return b.lowerLogic(w)
	}
	return -1, false
}

func (b *compressedExprBuilder) lowerIn(w *compiledPredicate) (int32, bool) {
	if len(w.lits) == 0 {
		return -1, false
	}
	cn, t, ok := b.bindCol(w.col)
	if !ok {
		return -1, false
	}
	if t == columnbatch.TypeInt64 {
		var minV, maxV int64
		for i, l := range w.lits {
			if l.kind != kindNumber || !l.isInt {
				return -1, false
			}
			if i == 0 || l.ival < minV {
				minV = l.ival
			}
			if i == 0 || l.ival > maxV {
				maxV = l.ival
			}
		}
		if uint64(maxV)-uint64(minV) < 64 {
			var mask uint64
			for _, l := range w.lits {
				mask |= 1 << (uint64(l.ival) - uint64(minV))
			}
			return b.push(exprjit.InBitset64(cn, minV, mask))
		}
	}
	if len(w.lits) > 8 {
		return -1, false
	}
	acc := int32(-1)
	for _, l := range w.lits {
		eq, ok := b.lowerCmp(w.col, Eq, l)
		if !ok {
			return -1, false
		}
		if acc < 0 {
			acc = eq
		} else if acc, ok = b.push(exprjit.Binary(exprjit.OpOr, acc, eq)); !ok {
			return -1, false
		}
	}
	return acc, true
}

func (b *compressedExprBuilder) lowerLogic(w *compiledPredicate) (int32, bool) {
	if len(w.kids) == 0 {
		return -1, false
	}
	if w.kind == predAnd && len(w.kids) == 2 {
		k0, k1 := w.kids[0], w.kids[1]
		if k0.kind == predCmp && k1.kind == predCmp && k0.col == k1.col {
			if k1.op == Ge && k0.op == Le {
				k0, k1 = k1, k0
			}
			if k0.op == Ge && k1.op == Le {
				cn, t, ok := b.bindCol(k0.col)
				isF64 := t == columnbatch.TypeFloat64
				ln, ok1 := b.paramLit(isF64, k0.lit)
				hn, ok2 := b.paramLit(isF64, k1.lit)
				if ok && ok1 && ok2 {
					op := exprjit.OpBetween
					if isF64 {
						op = exprjit.OpF64Between
					}
					return b.push(exprjit.Ternary(op, cn, ln, hn))
				}
			}
		}
	}
	comb := exprjit.OpAnd
	if w.kind == predOr {
		comb = exprjit.OpOr
	}
	acc := int32(-1)
	for _, kid := range w.kids {
		sub, ok := b.lower(kid)
		if !ok {
			return -1, false
		}
		if acc < 0 {
			acc = sub
		} else if acc, ok = b.push(exprjit.Binary(comb, acc, sub)); !ok {
			return -1, false
		}
	}
	return acc, true
}

func bindStripeColFORALP(
	vs *columnbatch.VerifiedStripe,
	physCol, slot int,
	blockRows int,
	s *compressedStripeJITScratch,
	b *compressedExprBuilder,
	nullBuf *[4][]uint64,
) (hasNulls bool, ok bool) {
	ct := vs.ColType(physCol)
	switch ct {
	case columnbatch.TypeInt64:
		fv, fok := vs.RawFORCol(physCol)
		if !fok || !isValidFORALPWidth(fv.BitWidth) {
			return false, false
		}
		s.types[slot] = ct
		b.forBase[slot], b.forBW[slot], b.isALP[slot] = fv.Base, fv.BitWidth, false
		s.in.CompressedCols[slot] = fv.Packed
		if fv.HasNulls {
			nullBuf[slot] = columnbatch.DecodeNullWordsInto(nullBuf[slot], fv.NullData, blockRows)
			if len(nullBuf[slot]) < columnbatch.NullWords(blockRows) {
				return false, false
			}
			s.in.ColNulls[slot] = nullBuf[slot]
		}
		return fv.HasNulls, true
	case columnbatch.TypeFloat64:
		av, aok := vs.RawALPCol(physCol)
		// Require Exp == 0 && ExcCount == 0 for 100% IEEE-754 bit-exactness with
		// vibecodec's alpDequantize and guaranteed NaN/Inf-free mantissas.
		if !aok || av.Exp != 0 || av.ExcCount != 0 || !isValidFORALPWidth(av.BitWidth) {
			return false, false
		}
		s.types[slot] = ct
		b.forBase[slot], b.forBW[slot], b.isALP[slot] = av.Base, av.BitWidth, true
		s.in.CompressedCols[slot] = av.Packed
		s.in.ALPScale[slot] = av.Scale
		if av.HasNulls {
			nullBuf[slot] = columnbatch.DecodeNullWordsInto(nullBuf[slot], av.NullData, blockRows)
			if len(nullBuf[slot]) < columnbatch.NullWords(blockRows) {
				return false, false
			}
			s.in.ColNulls[slot] = nullBuf[slot]
		}
		return av.HasNulls, true
	default:
		return false, false
	}
}

func tryEvalCompressedStripeAggJIT(
	spec *compressedStripeAggSpec,
	stripe []byte,
	blockRows int,
	ww *fileColumnarWorker,
) (uint64, bool) {
	if err := columnbatch.OpenVerifiedStripe(stripe, &ww.cSc.verified); err != nil {
		return 0, false
	}
	vs := &ww.cSc.verified
	if vs.Rows() != blockRows {
		return 0, false
	}
	s := compressedStripeJITPool.Get()
	defer compressedStripeJITPool.Put(s)
	s.in.RowCount = blockRows
	b := compressedExprBuilder{
		vcsbExprBuilder: newVCSBExprBuilder(spec.valToBatch, spec.slots[:spec.nCols], s.types[:spec.nCols], spec.nCols, s.nodesBuf[:], &s.in),
	}
	var valHasNulls bool
	for i := range spec.nCols {
		hasNulls, ok := bindStripeColFORALP(vs, spec.physCols[i], i, blockRows, s, &b, &ww.cSc.jitNullBuf)
		if !ok {
			return 0, false
		}
		if spec.hasVal && i == spec.valIdx {
			valHasNulls = hasNulls
		}
	}
	if spec.hasCountStar && valHasNulls {
		return 0, false
	}
	var valType columnbatch.ColType
	if spec.hasVal {
		valType = s.types[spec.valIdx]
		if spec.hasSumOrAvg && valType == columnbatch.TypeInt64 && !forRangeSafeSum(b.forBase[spec.valIdx], b.forBW[spec.valIdx], blockRows) {
			return 0, false
		}
	}
	filtNode := -1
	if spec.p.where != nil {
		fn, ok := b.lower(spec.p.where)
		if !ok {
			return 0, false
		}
		filtNode = int(fn)
	}
	valueNode, sink := -1, exprjit.SinkCount
	if spec.hasVal {
		vn := b.colNodeIdx[spec.valIdx]
		if vn < 0 {
			var okV bool
			if vn, okV = b.emitColExpr(spec.valIdx); !okV {
				return 0, false
			}
		}
		valueNode = int(vn)
		switch {
		case valType == columnbatch.TypeFloat64 && spec.hasMinMax:
			sink = exprjit.SinkMinMaxSumCountF64
		case valType == columnbatch.TypeFloat64:
			sink = exprjit.SinkSumF64
		case spec.hasMinMax:
			sink = exprjit.SinkMinMaxSumCount
		default:
			sink = exprjit.SinkSumI64
		}
	}
	prog := exprjit.Program{
		Nodes:      b.nodes,
		NumCols:    spec.nCols,
		FilterNode: filtNode,
		ValueNode:  valueNode,
		Sink:       sink,
		FloatMode:  exprjit.FloatStrict,
	}
	s.res = exprjit.EvalResult{}
	if err := getVCSBInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return 0, false
	}
	if spec.hasVal && valType == columnbatch.TypeFloat64 && math.IsInf(s.res.SumF64, 0) {
		return 0, false
	}
	if spec.hasVal && spec.hasSumOrAvg && s.res.Count > 0 {
		for ci, pc := range spec.p.columns {
			if pc.agg == aggSum || pc.agg == aggAvg {
				if valType == columnbatch.TypeFloat64 {
					if _, ok := checkedAddFloat64(ww.aggs[ci].sumF64, s.res.SumF64); !ok {
						return 0, false
					}
				} else if _, ok := checkedAddInt64(ww.aggs[ci].sumI64, s.res.Sum); !ok {
					return 0, false
				}
			}
		}
	}
	spec.p.mergeVCSBAggResult(ww.aggs, spec.hasVal, valType, &s.res)
	ww.batches++
	ww.rowsScanned += uint64(blockRows)
	if blockRows > ww.peakRows {
		ww.peakRows = blockRows
	}
	matched := uint64(blockRows)
	if spec.p.where != nil {
		matched = s.res.Count
	}
	return matched, true
}

func scanWideBlocksForAggJIT(
	snaps []*durable.Snapshot,
	workers int,
	preds []CompressedPredicate,
	workerScratches []*CompressedExecScratch,
	onBlock func(wIdx, blockRows int, stripe []byte) error,
) (CompressedExecStats, error) {
	var total CompressedExecStats
	if len(snaps) == 0 {
		return total, nil
	}
	if workers <= 1 || len(workerScratches) <= 1 {
		sc := workerScratches[0]
		for _, snap := range snaps {
			if snap == nil || snap.Len() == 0 {
				continue
			}
			err := snap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
				stripe, skip, merr := recordAndMaterializeBlock(&total, sc, v, preds)
				if merr != nil || skip {
					return merr
				}
				return onBlock(0, v.Rows(), stripe)
			})
			if err != nil {
				return total, err
			}
		}
		return total, nil
	}
	if len(snaps) != 1 {
		workers = max(1, min(workers, len(snaps)))
		var statsBuf [64]CompressedExecStats
		perW := stackOrAlloc(statsBuf[:], workers)
		firstErr := runWideWorkers(workers, len(snaps), func(wIdx, i int) error {
			snap := snaps[i]
			if snap == nil || snap.Len() == 0 {
				return nil
			}
			sc := workerScratches[wIdx]
			return snap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
				stripe, skip, merr := recordAndMaterializeBlock(&perW[wIdx], sc, v, preds)
				if merr != nil || skip {
					return merr
				}
				return onBlock(wIdx, v.Rows(), stripe)
			})
		})
		for w := range workers {
			total.add(perW[w])
		}
		return total, firstErr
	}
	snap := snaps[0]
	if snap == nil || snap.Len() == 0 {
		return total, nil
	}
	coord := workerScratches[0]
	parArena := coord.parArena[:0]
	parOffs := append(coord.parOffs[:0], 0)
	bRows := coord.parRows[:0]
	err := snap.ScanColumnarRawStripesInto(&coord.rawScan, func(v *durable.ColumnarRawBlockView) error {
		stripe, skip, merr := recordAndMaterializeBlock(&total, coord, v, preds)
		if merr != nil || skip {
			return merr
		}
		parArena = append(parArena, stripe...)
		parOffs = append(parOffs, uint64(len(parArena)))
		bRows = append(bRows, v.Rows())
		return nil
	})
	coord.parArena, coord.parOffs, coord.parRows = parArena, parOffs, bRows
	if err != nil || len(bRows) == 0 {
		return total, err
	}
	effWorkers := min(workers, len(bRows), len(workerScratches))
	firstErr := runWideWorkers(effWorkers, len(bRows), func(wIdx, bi int) error {
		return onBlock(wIdx, bRows[bi], parArena[parOffs[bi]:parOffs[bi+1]])
	})
	return total, firstErr
}
