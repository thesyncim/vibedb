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
	compMeta compressedColMeta
	in       exprjit.EvalInput
	res      exprjit.EvalResult
	nI64P    int
	nF64P    int
}

var compressedStripeJITPool = memlife.NewPool(
	func() *compressedStripeJITScratch { return &compressedStripeJITScratch{} },
	func(s *compressedStripeJITScratch) bool {
		s.in = exprjit.EvalInput{}
		s.res = exprjit.EvalResult{}
		s.compMeta = compressedColMeta{}
		s.nI64P = 0
		s.nF64P = 0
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

var exactPow10 = [10]uint64{1, 10, 100, 1_000, 10_000, 100_000, 1_000_000, 10_000_000, 100_000_000, 1_000_000_000}

func alpRangeSafeInt53Sum(base int64, bw uint8, fac uint8, rows int) bool {
	if rows <= 0 || fac >= uint8(len(exactPow10)) {
		return false
	}
	span := (uint64(1) << bw) - 1
	if base > 0 && uint64(base) > uint64(math.MaxInt64)-span {
		return false
	}
	hi := base + int64(span)
	maxAbs := max(absUint64I64(base), absUint64I64(hi))
	scale := exactPow10[fac]
	// Guarantee |sum(m_i) * scale| <= 2^53 so int64 summation + final
	// float64 conversion is bit-for-bit identical to IEEE-754 FloatStrict.
	const maxExactInt53 = uint64(1) << 53
	limit := maxExactInt53 / uint64(rows) / scale
	return maxAbs <= limit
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
	if !exprjit.NativeJITSupported() {
		return compressedStripeAggSpec{}, false
	}
	hasVal, hasMinMax, hasSumOrAvg, hasCountStar, valNumPath, ok := p.matchColumnarAggSinks()
	if !ok || (p.where == nil && !hasVal) {
		return compressedStripeAggSpec{}, false // COUNT(*) already hits zero-decode path
	}
	spec := compressedStripeAggSpec{
		p:            p,
		valToBatch:   sc.valToBatch,
		valIdx:       -1,
		hasVal:       hasVal,
		hasMinMax:    hasMinMax,
		hasSumOrAvg:  hasSumOrAvg,
		hasCountStar: hasCountStar,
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

func bindStripeColFORALP(
	vs *columnbatch.VerifiedStripe,
	physCol, slot int,
	blockRows int,
	s *compressedStripeJITScratch,
	meta *compressedColMeta,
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
		meta.forBase[slot], meta.forBW[slot], meta.isALP[slot] = fv.Base, fv.BitWidth, false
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
		meta.forBase[slot], meta.forBW[slot], meta.isALP[slot], meta.alpFac[slot] = av.Base, av.BitWidth, true, av.Fac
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
	s *compressedStripeJITScratch,
) (uint64, bool) {
	if err := columnbatch.OpenVerifiedStripe(stripe, &ww.cSc.verified); err != nil {
		return 0, false
	}
	vs := &ww.cSc.verified
	if vs.Rows() != blockRows {
		return 0, false
	}
	for i := range spec.nCols {
		s.in.CompressedCols[i] = nil
		s.in.ColNulls[i] = nil
		s.in.ALPScale[i] = 0
	}
	clear(s.in.ParamsI64[:s.nI64P])
	clear(s.in.ParamsF64[:s.nF64P])
	s.nI64P, s.nF64P = 0, 0
	s.in.RowCount = blockRows
	s.res = exprjit.EvalResult{}
	b := newVCSBExprBuilder(spec.valToBatch, spec.slots[:spec.nCols], s.types[:spec.nCols], spec.nCols, s.nodesBuf[:], &s.in)
	b.comp = &s.compMeta
	var valHasNulls bool
	for i := range spec.nCols {
		hasNulls, ok := bindStripeColFORALP(vs, spec.physCols[i], i, blockRows, s, &s.compMeta, &ww.cSc.jitNullBuf)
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
		if spec.hasSumOrAvg && valType == columnbatch.TypeInt64 && !forRangeSafeSum(s.compMeta.forBase[spec.valIdx], s.compMeta.forBW[spec.valIdx], blockRows) {
			return 0, false
		}
	}
	filtNode := -1
	if spec.p.where != nil {
		fn, ok := b.lower(spec.p.where)
		if !ok {
			s.nI64P, s.nF64P = b.nI64P, b.nF64P
			return 0, false
		}
		filtNode = int(fn)
	}
	valueNode, sink := -1, exprjit.SinkCount
	promotedALP := false
	hoistedFORBase := false
	var hoistedBase int64
	var promotedScale float64
	if spec.hasVal {
		vn := b.colNodeIdx[spec.valIdx]
		valBase := s.compMeta.forBase[spec.valIdx]
		valBW := s.compMeta.forBW[spec.valIdx]
		valFac := s.compMeta.alpFac[spec.valIdx]
		if vn < 0 && valType == columnbatch.TypeFloat64 && s.compMeta.isALP[spec.valIdx] &&
			alpRangeSafeInt53Sum(valBase, valBW, valFac, blockRows) {
			var okV bool
			vn, okV = b.push(exprjit.ColRefFOR(uint8(spec.valIdx), uint64(valBW), 0))
			if !okV {
				s.nI64P, s.nF64P = b.nI64P, b.nF64P
				return 0, false
			}
			promotedALP = true
			hoistedBase = valBase
			promotedScale = s.in.ALPScale[spec.valIdx]
			sink = columnarAggJITSink(columnbatch.TypeInt64, spec.hasMinMax)
		} else if vn < 0 && valType == columnbatch.TypeInt64 && valBase != 0 &&
			forRangeSafeSum(valBase, valBW, blockRows) {
			var okV bool
			vn, okV = b.push(exprjit.ColRefFOR(uint8(spec.valIdx), uint64(valBW), 0))
			if !okV {
				s.nI64P, s.nF64P = b.nI64P, b.nF64P
				return 0, false
			}
			hoistedFORBase = true
			hoistedBase = valBase
			sink = columnarAggJITSink(columnbatch.TypeInt64, spec.hasMinMax)
		} else {
			if vn < 0 {
				var okV bool
				if vn, okV = b.emitColRef(spec.valIdx, valType); !okV {
					s.nI64P, s.nF64P = b.nI64P, b.nF64P
					return 0, false
				}
			}
			sink = columnarAggJITSink(valType, spec.hasMinMax)
		}
		valueNode = int(vn)
	}
	s.nI64P, s.nF64P = b.nI64P, b.nF64P
	prog := exprjit.Program{
		Nodes:      b.nodes,
		NumCols:    spec.nCols,
		FilterNode: filtNode,
		ValueNode:  valueNode,
		Sink:       sink,
		FloatMode:  exprjit.FloatStrict,
	}
	if err := getVCSBInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return 0, false
	}
	if promotedALP {
		if s.res.Count > 0 {
			sumI64 := s.res.Sum + int64(s.res.Count)*hoistedBase
			s.res.SumF64 = float64(sumI64) * promotedScale
			if spec.hasMinMax {
				s.res.MinF64 = float64(s.res.Min+hoistedBase) * promotedScale
				s.res.MaxF64 = float64(s.res.Max+hoistedBase) * promotedScale
			}
		} else {
			s.res.SumF64, s.res.MinF64, s.res.MaxF64 = 0, 0, 0
		}
	} else if hoistedFORBase && s.res.Count > 0 {
		s.res.Sum += int64(s.res.Count) * hoistedBase
		if spec.hasMinMax {
			s.res.Min += hoistedBase
			s.res.Max += hoistedBase
		}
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
	onBlock func(wIdx, blockRows int, stripe []byte, s *compressedStripeJITScratch) error,
) (CompressedExecStats, error) {
	var total CompressedExecStats
	if len(snaps) == 0 {
		return total, nil
	}
	if workers <= 1 || len(workerScratches) <= 1 {
		jitSc := compressedStripeJITPool.Get()
		defer compressedStripeJITPool.Put(jitSc)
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
				return onBlock(0, v.Rows(), stripe, jitSc)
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
		var jitBuf [64]*compressedStripeJITScratch
		perWJIT := stackOrAlloc(jitBuf[:], workers)
		for w := range workers {
			perWJIT[w] = compressedStripeJITPool.Get()
		}
		defer func() {
			for w := range workers {
				compressedStripeJITPool.Put(perWJIT[w])
			}
		}()
		firstErr := runWideWorkers(workers, len(snaps), func(wIdx, i int) error {
			snap := snaps[i]
			if snap == nil || snap.Len() == 0 {
				return nil
			}
			sc := workerScratches[wIdx]
			jitSc := perWJIT[wIdx]
			return snap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
				stripe, skip, merr := recordAndMaterializeBlock(&perW[wIdx], sc, v, preds)
				if merr != nil || skip {
					return merr
				}
				return onBlock(wIdx, v.Rows(), stripe, jitSc)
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
	var jitBuf [64]*compressedStripeJITScratch
	perWJIT := stackOrAlloc(jitBuf[:], effWorkers)
	for w := range effWorkers {
		perWJIT[w] = compressedStripeJITPool.Get()
	}
	defer func() {
		for w := range effWorkers {
			compressedStripeJITPool.Put(perWJIT[w])
		}
	}()
	firstErr := runWideWorkers(effWorkers, len(bRows), func(wIdx, bi int) error {
		return onBlock(wIdx, bRows[bi], parArena[parOffs[bi]:parOffs[bi+1]], perWJIT[wIdx])
	})
	return total, firstErr
}
