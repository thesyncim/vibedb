package query

import (
	"math"
	"slices"
	"sync"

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

// jitStripeSignature packs a deterministic 16-bit-per-column physical layout
// key (colType, encoding, sub-mode/bitwidth, null flag, ALP eligibility) for
// up to 4 JIT-bound columns. Value-dependent declines (e.g. sum overflow) are
// never cached under this signature.
func jitStripeSignature(spec *compressedStripeAggSpec, vs *columnbatch.VerifiedStripe) uint64 {
	var sig uint64
	for i := range spec.nCols {
		enc, ct, hasNulls, allNull, data, ok := vs.ColLayout(spec.physCols[i])
		if !ok {
			return 0
		}
		var slot uint16
		slot |= uint16(ct) & 0x07
		slot |= (uint16(enc) & 0x0f) << 3
		if hasNulls {
			slot |= 1 << 7
		}
		if allNull {
			slot |= 1 << 8
		}
		switch {
		case ct == columnbatch.TypeInt64 && enc == columnbatch.EncDeltaFOR && len(data) >= 2:
			if data[0] == 0 {
				bw := data[1]
				if isValidFORALPWidth(bw) {
					slot |= (uint16(bw)&0x3f)<<9 | (1 << 15)
				}
			}
		case ct == columnbatch.TypeFloat64 && enc == columnbatch.EncALP && !allNull:
			if av, aok := vs.RawALPCol(spec.physCols[i]); aok && av.Exp == 0 && av.ExcCount == 0 && isValidFORALPWidth(av.BitWidth) {
				slot |= (uint16(av.BitWidth)&0x3f)<<9 | (1 << 15)
			}
		}
		sig |= uint64(slot) << uint(i*16)
	}
	return sig
}

func tryEvalCompressedStripeAggJIT(
	spec *compressedStripeAggSpec,
	vs *columnbatch.VerifiedStripe,
	blockRows int,
	ww *fileColumnarWorker,
	s *compressedStripeJITScratch,
) (uint64, bool, error) {
	if vs == nil || vs.Rows() != blockRows {
		return 0, false, columnbatch.ErrInvalidBatch
	}
	sig := jitStripeSignature(spec, vs)
	if ww.hasJITUnsupported(sig) {
		return 0, false, nil
	}
	for i := range spec.nCols {
		s.in.CompressedCols[i] = nil
		s.in.CompressedBase[i] = 0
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
			ww.markJITUnsupported(sig)
			return 0, false, nil
		}
		if spec.hasVal && i == spec.valIdx {
			valHasNulls = hasNulls
		}
	}
	if spec.hasCountStar && valHasNulls {
		ww.markJITUnsupported(sig)
		return 0, false, nil
	}
	var valType columnbatch.ColType
	if spec.hasVal {
		valType = s.types[spec.valIdx]
		// Value-range overflow decline is stripe-specific: never cache sig.
		if spec.hasSumOrAvg && valType == columnbatch.TypeInt64 && !forRangeSafeSum(s.compMeta.forBase[spec.valIdx], s.compMeta.forBW[spec.valIdx], blockRows) {
			return 0, false, nil
		}
	}
	filtNode := -1
	if spec.p.where != nil {
		fn, ok := b.lower(spec.p.where)
		if !ok {
			s.nI64P, s.nF64P = b.nI64P, b.nF64P
			ww.markJITUnsupported(sig)
			return 0, false, nil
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
				ww.markJITUnsupported(sig)
				return 0, false, nil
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
				ww.markJITUnsupported(sig)
				return 0, false, nil
			}
			hoistedFORBase = true
			hoistedBase = valBase
			sink = columnarAggJITSink(columnbatch.TypeInt64, spec.hasMinMax)
		} else {
			if vn < 0 {
				var okV bool
				if vn, okV = b.emitColRef(spec.valIdx, valType); !okV {
					s.nI64P, s.nF64P = b.nI64P, b.nF64P
					ww.markJITUnsupported(sig)
					return 0, false, nil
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
		return 0, false, nil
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
		return 0, false, nil
	}
	if spec.hasVal && spec.hasSumOrAvg && s.res.Count > 0 {
		for ci, pc := range spec.p.columns {
			if pc.agg == aggSum || pc.agg == aggAvg {
				if valType == columnbatch.TypeFloat64 {
					if _, ok := checkedAddFloat64(ww.aggs[ci].sumF64, s.res.SumF64); !ok {
						return 0, false, nil
					}
				} else if _, ok := checkedAddInt64(ww.aggs[ci].sumI64, s.res.Sum); !ok {
					return 0, false, nil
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
	return matched, true, nil
}

func scanWideBlocksForAggJIT(
	snaps []*durable.Snapshot,
	workers int,
	preds []CompressedPredicate,
	workerScratches []*CompressedExecScratch,
	onBlock func(wIdx, blockRows int, stripe []byte, s *compressedStripeJITScratch) error,
) (CompressedExecStats, error) {
	return scanWideBlocksWithPool(snaps, workers, preds, workerScratches, &compressedStripeJITPool, onBlock)
}

func scanWideBlocksForMultiAggJIT(
	snaps []*durable.Snapshot,
	workers int,
	preds []CompressedPredicate,
	workerScratches []*CompressedExecScratch,
	onBlock func(wIdx, blockRows int, stripe []byte, s *compressedMultiAggScratch) error,
) (CompressedExecStats, error) {
	return scanWideBlocksWithPool(snaps, workers, preds, workerScratches, &compressedMultiAggPool, onBlock)
}

func scanWideBlocksWithPool[S any](
	snaps []*durable.Snapshot,
	workers int,
	preds []CompressedPredicate,
	workerScratches []*CompressedExecScratch,
	pool *memlife.Pool[S],
	onBlock func(wIdx, blockRows int, stripe []byte, s *S) error,
) (CompressedExecStats, error) {
	var total CompressedExecStats
	if len(snaps) == 0 {
		return total, nil
	}
	resetWorkers := min(max(1, workers), len(workerScratches))
	for w := range resetWorkers {
		workerScratches[w].stripeValidations = 0
		workerScratches[w].stripeValidationBytes = 0
	}
	if workers <= 1 || len(workerScratches) <= 1 {
		jitSc := pool.Get()
		defer pool.Put(jitSc)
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
		var jitBuf [64]*S
		perWJIT := stackOrAlloc(jitBuf[:], workers)
		for w := range workers {
			perWJIT[w] = pool.Get()
		}
		defer func() {
			for w := range workers {
				pool.Put(perWJIT[w])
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
	budget := parallelStageBudgetBytes
	if budget <= 0 {
		budget = defaultParallelStageBytes
	}
	maxWorkers := min(workers, len(workerScratches))
	var jitBuf [64]*S
	perWJIT := stackOrAlloc(jitBuf[:], maxWorkers)
	for w := range maxWorkers {
		perWJIT[w] = pool.Get()
	}
	defer func() {
		for w := range maxWorkers {
			pool.Put(perWJIT[w])
		}
	}()
	coord := workerScratches[0]
	parArena := coord.parArena[:0]
	parOffs := append(coord.parOffs[:0], 0)
	bRows := coord.parRows[:0]
	flush := func() error {
		if len(bRows) == 0 {
			return nil
		}
		effWorkers := min(maxWorkers, len(bRows))
		firstErr := runWideWorkers(effWorkers, len(bRows), func(wIdx, bi int) error {
			return onBlock(wIdx, bRows[bi], parArena[parOffs[bi]:parOffs[bi+1]], perWJIT[wIdx])
		})
		parArena = parArena[:0]
		parOffs = append(parOffs[:0], 0)
		bRows = bRows[:0]
		return firstErr
	}
	err := snap.ScanColumnarRawStripesInto(&coord.rawScan, func(v *durable.ColumnarRawBlockView) error {
		if recordBlockMeta(&total, v, preds) {
			return nil
		}
		estBytes := int(v.StripeTotalBytes())
		if estBytes > budget {
			if ferr := flush(); ferr != nil {
				return ferr
			}
			stripe, merr := v.MaterializeStripeInto(coord.stripeBuf)
			if merr != nil {
				return merr
			}
			if v.HasStripeOverflow() {
				coord.stripeBuf = stripe
			}
			return onBlock(0, v.Rows(), stripe, perWJIT[0])
		}
		if len(bRows) > 0 && len(parArena)+estBytes > budget {
			if ferr := flush(); ferr != nil {
				return ferr
			}
		}
		var merr error
		parArena, merr = v.AppendStripeInto(parArena)
		if merr != nil {
			return merr
		}
		parOffs = append(parOffs, uint64(len(parArena)))
		bRows = append(bRows, v.Rows())
		return nil
	})
	if err == nil {
		err = flush()
	}
	coord.parArena, coord.parOffs, coord.parRows = parArena, parOffs, bRows
	return total, err
}

// --- Zero-decompression SinkMultiAgg over FOR/ALP compressed stripes ---

type compressedMultiAggSpec struct {
	p            *plan
	valToBatch   []int
	slots        [exprjit.MaxCols]int
	physCols     [exprjit.MaxCols]int
	aggColIdx    [exprjit.MaxAggs]int // -1 for COUNT(*)
	aggKind      [exprjit.MaxAggs]aggKind
	aggIsSumAvg  [exprjit.MaxAggs]bool
	aggIsMinMax  [exprjit.MaxAggs]bool
	nCols        int
	nAggs        int
	nTargets     int
	targetCols   [exprjit.MaxCols]int
	targetMinMax [exprjit.MaxCols]bool
	targetSumAvg [exprjit.MaxCols]bool
	hasCountStar bool
}

type compressedMultiAggScratch struct {
	nodesBuf      [exprjit.MaxOps]exprjit.Node
	types         [exprjit.MaxCols]columnbatch.ColType
	forBase       [exprjit.MaxCols]int64
	forBW         [exprjit.MaxCols]uint8
	isALP         [exprjit.MaxCols]bool
	alpFac        [exprjit.MaxCols]uint8
	hasNulls      [exprjit.MaxCols]bool
	nullBuf       [exprjit.MaxCols][]uint64
	colNodeIdx    [exprjit.MaxCols]int32
	rawColNodeIdx [exprjit.MaxCols]int32
	aggs          [exprjit.MaxAggs]exprjit.AggSpec
	tmpAggs       [exprjit.MaxAggs]columnarAggState
	in            exprjit.EvalInput
	res           exprjit.EvalResult
	nI64P         int
	nF64P         int
}

var compressedMultiAggPool = memlife.NewPool(
	func() *compressedMultiAggScratch { return &compressedMultiAggScratch{} },
	func(s *compressedMultiAggScratch) bool {
		s.in = exprjit.EvalInput{}
		s.res = exprjit.EvalResult{}
		s.nI64P = 0
		s.nF64P = 0
		return true
	},
)

var (
	compressedMultiAggProbeOnce sync.Once
	compressedMultiAggNativeRes bool
)

// compressedMultiAggNativeOK checks once whether the linked vibeexpr version
// compiles SinkMultiAgg with OpColRefFOR and OpColRefALP natively on this arch.
// On amd64 (v0.6.0) this is true; on arm64 (v0.6.0) EmitARM64MultiAgg returns
// ErrUnsupported and we run grouped zero-decompression per-target native passes.
func compressedMultiAggNativeOK() bool {
	compressedMultiAggProbeOnce.Do(func() {
		if !exprjit.NativeJITSupported() {
			return
		}
		cc := getVCSBInstantJIT().Cache()
		if cc == nil {
			return
		}
		prog := exprjit.Program{
			NumCols: 2,
			Nodes: []exprjit.Node{
				exprjit.ColRefFOR(0, 8, 0),
				exprjit.ColRefALP(1, 8, 0),
			},
			FilterNode: -1,
			ValueNode:  -1,
			Sink:       exprjit.SinkMultiAgg,
			Aggs: []exprjit.AggSpec{
				{Op: exprjit.AggCount, ValueNode: -1},
				{Op: exprjit.AggSumI64, ValueNode: 0},
				{Op: exprjit.AggSumF64, ValueNode: 1},
			},
			FloatMode: exprjit.FloatStrict,
		}
		cp, err := cc.Compile(&prog)
		if err != nil || cp == nil {
			return
		}
		compressedMultiAggNativeRes = cp.Info().Native
		cp.Release()
	})
	return compressedMultiAggNativeRes
}

func (p *plan) matchCompressedStripeMultiAgg(sc *fileColumnarScratch, projCols []int) (compressedMultiAggSpec, bool) {
	if !exprjit.NativeJITSupported() || p == nil {
		return compressedMultiAggSpec{}, false
	}
	if len(p.columns) < 2 || len(p.columns) > exprjit.MaxAggs {
		return compressedMultiAggSpec{}, false
	}
	spec := compressedMultiAggSpec{
		p:          p,
		valToBatch: sc.valToBatch,
		nAggs:      len(p.columns),
	}
	for i := range spec.aggColIdx {
		spec.aggColIdx[i] = -1
	}
	addSlot := func(s int) (int, bool) {
		if s < 0 || s >= len(projCols) {
			return -1, false
		}
		if idx := slices.Index(spec.slots[:spec.nCols], s); idx >= 0 {
			return idx, true
		}
		if spec.nCols >= exprjit.MaxCols {
			return -1, false
		}
		idx := spec.nCols
		spec.slots[idx] = s
		spec.nCols++
		return idx, true
	}
	if p.where != nil && !collectVCSBWhereSlots(p.where, sc.valToBatch, spec.slots[:], &spec.nCols) {
		return compressedMultiAggSpec{}, false
	}
	for ci, pc := range p.columns {
		spec.aggKind[ci] = pc.agg
		switch pc.agg {
		case aggCount:
			if pc.value < 0 {
				spec.hasCountStar = true
				spec.aggColIdx[ci] = -1
			} else {
				if pc.value >= len(sc.valToBatch) {
					return compressedMultiAggSpec{}, false
				}
				idx, ok := addSlot(sc.valToBatch[pc.value])
				if !ok {
					return compressedMultiAggSpec{}, false
				}
				spec.aggColIdx[ci] = idx
			}
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(p.numPaths) {
				return compressedMultiAggSpec{}, false
			}
			idx, ok := addSlot(sc.numToBatch[pc.num])
			if !ok {
				return compressedMultiAggSpec{}, false
			}
			spec.aggColIdx[ci] = idx
			if pc.agg == aggSum || pc.agg == aggAvg {
				spec.aggIsSumAvg[ci] = true
			} else {
				spec.aggIsMinMax[ci] = true
			}
		default:
			return compressedMultiAggSpec{}, false
		}
		if tIdx := spec.aggColIdx[ci]; tIdx >= 0 {
			pos := slices.Index(spec.targetCols[:spec.nTargets], tIdx)
			if pos < 0 {
				pos = spec.nTargets
				spec.targetCols[pos] = tIdx
				spec.nTargets++
			}
			if spec.aggIsMinMax[ci] {
				spec.targetMinMax[pos] = true
			}
			if spec.aggIsSumAvg[ci] {
				spec.targetSumAvg[pos] = true
			}
		}
	}
	if spec.nCols == 0 || !resolveVCSBPhysCols(spec.slots[:spec.nCols], projCols, spec.physCols[:spec.nCols]) {
		return compressedMultiAggSpec{}, false
	}
	return spec, true
}

func jitMultiStripeSignature(spec *compressedMultiAggSpec, vs *columnbatch.VerifiedStripe) uint64 {
	const (
		fnvOffset = 14695981039346656037
		fnvPrime  = 1099511628211
	)
	h := uint64(fnvOffset)
	mix := func(v uint64) {
		h ^= v
		h *= fnvPrime
	}
	mix(uint64(spec.nCols))
	for i := range spec.nCols {
		enc, ct, hasNulls, allNull, data, ok := vs.ColLayout(spec.physCols[i])
		if !ok {
			return 0
		}
		var slot uint64
		slot |= uint64(ct) & 0x07
		slot |= (uint64(enc) & 0x0f) << 3
		if hasNulls {
			slot |= 1 << 7
		}
		if allNull {
			slot |= 1 << 8
		}
		switch {
		case ct == columnbatch.TypeInt64 && enc == columnbatch.EncDeltaFOR && len(data) >= 2:
			if data[0] == 0 && isValidFORALPWidth(data[1]) {
				slot |= (uint64(data[1])&0x3f)<<9 | (1 << 15)
			}
		case ct == columnbatch.TypeFloat64 && enc == columnbatch.EncALP && !allNull:
			if av, aok := vs.RawALPCol(spec.physCols[i]); aok && av.Exp == 0 && av.ExcCount == 0 && isValidFORALPWidth(av.BitWidth) {
				slot |= (uint64(av.BitWidth)&0x3f)<<9 | (1 << 15)
			}
		}
		mix(slot)
	}
	return h
}

func bindMultiStripeColFORALP(
	vs *columnbatch.VerifiedStripe,
	physCol, slot, blockRows int,
	s *compressedMultiAggScratch,
) (hasNulls, ok bool) {
	ct := vs.ColType(physCol)
	switch ct {
	case columnbatch.TypeInt64:
		fv, fok := vs.RawFORCol(physCol)
		if !fok || !isValidFORALPWidth(fv.BitWidth) {
			return false, false
		}
		s.types[slot] = ct
		s.forBase[slot], s.forBW[slot], s.isALP[slot] = fv.Base, fv.BitWidth, false
		s.in.CompressedCols[slot] = fv.Packed
		if fv.HasNulls {
			s.nullBuf[slot] = columnbatch.DecodeNullWordsInto(s.nullBuf[slot], fv.NullData, blockRows)
			if len(s.nullBuf[slot]) < columnbatch.NullWords(blockRows) {
				return false, false
			}
			s.in.ColNulls[slot] = s.nullBuf[slot]
		}
		s.hasNulls[slot] = fv.HasNulls
		return fv.HasNulls, true
	case columnbatch.TypeFloat64:
		av, aok := vs.RawALPCol(physCol)
		if !aok || av.Exp != 0 || av.ExcCount != 0 || !isValidFORALPWidth(av.BitWidth) {
			return false, false
		}
		s.types[slot] = ct
		s.forBase[slot], s.forBW[slot], s.isALP[slot], s.alpFac[slot] = av.Base, av.BitWidth, true, av.Fac
		s.in.CompressedCols[slot] = av.Packed
		s.in.ALPScale[slot] = av.Scale
		if av.HasNulls {
			s.nullBuf[slot] = columnbatch.DecodeNullWordsInto(s.nullBuf[slot], av.NullData, blockRows)
			if len(s.nullBuf[slot]) < columnbatch.NullWords(blockRows) {
				return false, false
			}
			s.in.ColNulls[slot] = s.nullBuf[slot]
		}
		s.hasNulls[slot] = av.HasNulls
		return av.HasNulls, true
	default:
		return false, false
	}
}

type compressedMultiBuilder struct {
	spec  *compressedMultiAggSpec
	s     *compressedMultiAggScratch
	nodes []exprjit.Node
}

func (b *compressedMultiBuilder) reset() {
	b.nodes = b.s.nodesBuf[:0]
	b.s.colNodeIdx = vcsbColNodeIdxInit
	b.s.rawColNodeIdx = vcsbColNodeIdxInit
	clear(b.s.in.ParamsI64[:b.s.nI64P])
	clear(b.s.in.ParamsF64[:b.s.nF64P])
	clear(b.s.in.CompressedBase[:b.spec.nCols])
	b.s.nI64P, b.s.nF64P = 0, 0
}

func (b *compressedMultiBuilder) push(n exprjit.Node) (int32, bool) {
	if len(b.nodes) >= exprjit.MaxOps {
		return -1, false
	}
	b.nodes = append(b.nodes, n)
	return int32(len(b.nodes) - 1), true
}

func (b *compressedMultiBuilder) emitColRef(idx int, t columnbatch.ColType) (int32, bool) {
	if idx < 0 || idx >= b.spec.nCols {
		return -1, false
	}
	if b.s.isALP[idx] {
		b.s.in.CompressedBase[idx] = b.s.forBase[idx]
		return b.push(exprjit.ColRefALP(uint8(idx), uint64(b.s.forBW[idx]), 0))
	}
	if b.s.rawColNodeIdx[idx] < 0 {
		b.s.in.CompressedBase[idx] = b.s.forBase[idx]
		return b.push(exprjit.ColRefFOR(uint8(idx), uint64(b.s.forBW[idx]), 0))
	}
	ni := b.s.rawColNodeIdx[idx]
	if b.s.forBase[idx] != 0 {
		pn, okP := b.paramVal(false, b.s.forBase[idx], 0)
		if !okP {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpAdd, ni, pn))
	}
	return ni, true
}

func (b *compressedMultiBuilder) colRef(vp int) (int32, columnbatch.ColType, bool) {
	if vp < 0 || vp >= len(b.spec.valToBatch) {
		return -1, 0, false
	}
	idx := slices.Index(b.spec.slots[:b.spec.nCols], b.spec.valToBatch[vp])
	if idx < 0 {
		return -1, 0, false
	}
	t := b.s.types[idx]
	if t != columnbatch.TypeInt64 && t != columnbatch.TypeFloat64 {
		return -1, 0, false
	}
	if b.s.colNodeIdx[idx] >= 0 {
		return b.s.colNodeIdx[idx], t, true
	}
	ni, ok := b.emitColRef(idx, t)
	if !ok {
		return -1, 0, false
	}
	b.s.colNodeIdx[idx] = ni
	return ni, t, true
}

func (b *compressedMultiBuilder) paramVal(isF64 bool, i64 int64, f64 float64) (int32, bool) {
	slot := max(b.s.nI64P, b.s.nF64P)
	if slot >= exprjit.MaxParams {
		return -1, false
	}
	if isF64 {
		if math.IsNaN(f64) || math.IsInf(f64, 0) {
			return -1, false
		}
		b.s.in.ParamsF64[slot] = f64
		b.s.nF64P = slot + 1
		return b.push(exprjit.ParamF64(slot))
	}
	b.s.in.ParamsI64[slot] = i64
	b.s.nI64P = slot + 1
	return b.push(exprjit.ParamI64(slot))
}

func (b *compressedMultiBuilder) paramLit(isF64 bool, lit scalar) (int32, bool) {
	if lit.kind != kindNumber {
		return -1, false
	}
	if isF64 {
		f, ok := lit.float64OfNumber()
		if !ok {
			return -1, false
		}
		return b.paramVal(true, 0, f)
	}
	if !lit.isInt {
		return -1, false
	}
	return b.paramVal(false, lit.ival, 0)
}

func (b *compressedMultiBuilder) lowerCmpLit(vp int, op Op, lit scalar) (int32, bool) {
	if vp >= 0 && vp < len(b.spec.valToBatch) && lit.kind == kindNumber && lit.isInt {
		if idx := slices.Index(b.spec.slots[:b.spec.nCols], b.spec.valToBatch[vp]); idx >= 0 &&
			b.s.colNodeIdx[idx] < 0 &&
			b.s.types[idx] == columnbatch.TypeInt64 && !b.s.isALP[idx] && b.s.forBase[idx] != 0 {
			if adj, okSub := checkedSubInt64(lit.ival, b.s.forBase[idx]); okSub {
				if jOp, okOp := exprjitCmpOp(op, false); okOp {
					rn := b.s.rawColNodeIdx[idx]
					if rn < 0 {
						var okR bool
						rn, okR = b.push(exprjit.ColRefFOR(uint8(idx), uint64(b.s.forBW[idx]), 0))
						if !okR {
							return -1, false
						}
						b.s.rawColNodeIdx[idx] = rn
					}
					pn, okP := b.paramVal(false, adj, 0)
					if !okP {
						return -1, false
					}
					return b.push(exprjit.Binary(jOp, rn, pn))
				}
			}
		}
	}
	cn, t, ok := b.colRef(vp)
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

func (b *compressedMultiBuilder) lower(w *compiledPredicate) (int32, bool) {
	if w == nil || w.sem != semanticDefault {
		return -1, false
	}
	switch w.kind {
	case predCmp:
		if len(w.kids) != 0 || w.lit.kind == kindString {
			return -1, false
		}
		return b.lowerCmpLit(w.col, w.op, w.lit)
	case predCmpPath:
		ln, lt, ok1 := b.colRef(w.col)
		rn, rt, ok2 := b.colRef(w.slot)
		if !ok1 || !ok2 || lt != rt {
			return -1, false
		}
		jOp, ok := exprjitCmpOp(w.op, lt == columnbatch.TypeFloat64)
		if !ok {
			return -1, false
		}
		return b.push(exprjit.Binary(jOp, ln, rn))
	case predIsNull:
		cn, t, ok := b.colRef(w.col)
		if !ok {
			return -1, false
		}
		op := exprjit.OpIsNull
		if t == columnbatch.TypeFloat64 {
			op = exprjit.OpF64IsNull
		}
		return b.push(exprjit.Unary(op, cn))
	case predIn:
		if len(w.lits) == 0 {
			return -1, false
		}
		cn, t, ok := b.colRef(w.col)
		if !ok {
			return -1, false
		}
		if t == columnbatch.TypeInt64 {
			var minV, maxV int64
			allInt := true
			for i, l := range w.lits {
				if l.kind != kindNumber || !l.isInt {
					allInt = false
					break
				}
				if i == 0 || l.ival < minV {
					minV = l.ival
				}
				if i == 0 || l.ival > maxV {
					maxV = l.ival
				}
			}
			if allInt && uint64(maxV)-uint64(minV) < 64 {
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
			eq, ok := b.lowerCmpLit(w.col, Eq, l)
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
	case predNot:
		if len(w.kids) != 1 {
			return -1, false
		}
		if w.kids[0].kind == predIsNull {
			cn, t, ok := b.colRef(w.kids[0].col)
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
					cn, t, ok := b.colRef(k0.col)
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
	return -1, false
}

func multiAggOpOf(kind aggKind, t columnbatch.ColType) (exprjit.AggOp, bool) {
	switch kind {
	case aggCount:
		return exprjit.AggCount, true
	case aggSum, aggAvg:
		if t == columnbatch.TypeFloat64 {
			return exprjit.AggSumF64, true
		}
		return exprjit.AggSumI64, true
	case aggMin:
		if t == columnbatch.TypeFloat64 {
			return exprjit.AggMinF64, true
		}
		return exprjit.AggMinI64, true
	case aggMax:
		if t == columnbatch.TypeFloat64 {
			return exprjit.AggMaxF64, true
		}
		return exprjit.AggMaxI64, true
	default:
		return exprjit.AggNone, false
	}
}

func tryEvalCompressedStripeMultiAggJIT(
	spec *compressedMultiAggSpec,
	vs *columnbatch.VerifiedStripe,
	blockRows int,
	ww *fileColumnarWorker,
	s *compressedMultiAggScratch,
) (uint64, bool, error) {
	if vs == nil || vs.Rows() != blockRows {
		return 0, false, columnbatch.ErrInvalidBatch
	}
	sig := jitMultiStripeSignature(spec, vs)
	if ww.hasJITUnsupported(sig) {
		return 0, false, nil
	}
	for i := range spec.nCols {
		s.in.CompressedCols[i] = nil
		s.in.CompressedBase[i] = 0
		s.in.ColNulls[i] = nil
		s.in.ALPScale[i] = 0
		s.hasNulls[i] = false
	}
	s.in.RowCount = blockRows
	s.res = exprjit.EvalResult{}
	for i := range spec.nCols {
		if _, ok := bindMultiStripeColFORALP(vs, spec.physCols[i], i, blockRows, s); !ok {
			ww.markJITUnsupported(sig)
			return 0, false, nil
		}
	}
	// Value-range overflow decline is stripe-specific: never cache sig.
	for ti := range spec.nTargets {
		if !spec.targetSumAvg[ti] {
			continue
		}
		cIdx := spec.targetCols[ti]
		if s.types[cIdx] == columnbatch.TypeInt64 && !forRangeSafeSum(s.forBase[cIdx], s.forBW[cIdx], blockRows) {
			return 0, false, nil
		}
	}
	if compressedMultiAggNativeOK() {
		return evalCompressedMultiAggDirect(spec, sig, blockRows, ww, s)
	}
	return evalCompressedMultiAggPerTarget(spec, sig, blockRows, ww, s)
}

func evalCompressedMultiAggDirect(
	spec *compressedMultiAggSpec,
	sig uint64,
	blockRows int,
	ww *fileColumnarWorker,
	s *compressedMultiAggScratch,
) (uint64, bool, error) {
	b := compressedMultiBuilder{spec: spec, s: s}
	b.reset()
	filtNode := -1
	if spec.p.where != nil {
		fn, ok := b.lower(spec.p.where)
		if !ok {
			ww.markJITUnsupported(sig)
			return 0, false, nil
		}
		filtNode = int(fn)
	}
	for ci := range spec.nAggs {
		tIdx := spec.aggColIdx[ci]
		if tIdx < 0 {
			s.aggs[ci] = exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1}
			continue
		}
		vn := s.colNodeIdx[tIdx]
		if vn < 0 {
			var okV bool
			vn, okV = b.emitColRef(tIdx, s.types[tIdx])
			if !okV {
				ww.markJITUnsupported(sig)
				return 0, false, nil
			}
			s.colNodeIdx[tIdx] = vn
		}
		op, okOp := multiAggOpOf(spec.aggKind[ci], s.types[tIdx])
		if !okOp {
			ww.markJITUnsupported(sig)
			return 0, false, nil
		}
		s.aggs[ci] = exprjit.AggSpec{Op: op, ValueNode: vn}
	}
	prog := exprjit.Program{
		Nodes:      b.nodes,
		NumCols:    spec.nCols,
		FilterNode: filtNode,
		ValueNode:  -1,
		Sink:       exprjit.SinkMultiAgg,
		Aggs:       s.aggs[:spec.nAggs],
		FloatMode:  exprjit.FloatStrict,
	}
	if err := getVCSBInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return 0, false, nil
	}
	copy(s.tmpAggs[:spec.nAggs], ww.aggs[:spec.nAggs])
	for ci := range spec.nAggs {
		ar := &s.res.AggResults[ci]
		st := &s.tmpAggs[ci]
		tIdx := spec.aggColIdx[ci]
		if spec.aggKind[ci] == aggCount {
			st.count += int64(ar.Count)
			continue
		}
		tType := s.types[tIdx]
		if tType == columnbatch.TypeFloat64 {
			if spec.aggIsSumAvg[ci] {
				if math.IsInf(ar.SumF64, 0) || math.IsNaN(ar.SumF64) {
					return 0, false, nil
				}
				if ar.Count > 0 {
					total, ok := checkedAddFloat64(st.sumF64, ar.SumF64)
					if !ok {
						return 0, false, nil
					}
					st.sumF64 = total
					st.colType = tType
					st.count += int64(ar.Count)
				}
			} else if ar.Count > 0 {
				st.colType = tType
				st.count += int64(ar.Count)
				if spec.aggKind[ci] == aggMin {
					mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, ar.MinF64, ar.MinF64)
				} else {
					mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, ar.MaxF64, ar.MaxF64)
				}
			}
			continue
		}
		if spec.aggIsSumAvg[ci] {
			if ar.Count > 0 {
				total, ok := checkedAddInt64(st.sumI64, ar.SumI64)
				if !ok {
					return 0, false, nil
				}
				st.sumI64 = total
				st.colType = tType
				st.count += int64(ar.Count)
			}
		} else if ar.Count > 0 {
			st.colType = tType
			st.count += int64(ar.Count)
			if spec.aggKind[ci] == aggMin {
				mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, ar.MinI64, ar.MinI64)
			} else {
				mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, ar.MaxI64, ar.MaxI64)
			}
		}
	}
	copy(ww.aggs[:spec.nAggs], s.tmpAggs[:spec.nAggs])
	ww.batches++
	ww.rowsScanned += uint64(blockRows)
	if blockRows > ww.peakRows {
		ww.peakRows = blockRows
	}
	matched := uint64(blockRows)
	if spec.p.where != nil {
		matched = s.res.Count
	}
	return matched, true, nil
}

// evalCompressedMultiAggPerTarget runs zero-decompression native JIT passes
// grouped by target column (with promotedALP/hoistedFORBase and runtime
// CompressedBase) when SinkMultiAgg lacks native FOR/ALP codegen on the host.
func evalCompressedMultiAggPerTarget(
	spec *compressedMultiAggSpec,
	sig uint64,
	blockRows int,
	ww *fileColumnarWorker,
	s *compressedMultiAggScratch,
) (uint64, bool, error) {
	copy(s.tmpAggs[:spec.nAggs], ww.aggs[:spec.nAggs])
	var matched uint64
	haveMatched := spec.p.where == nil
	if haveMatched {
		matched = uint64(blockRows)
	}
	b := compressedMultiBuilder{spec: spec, s: s}
	for ti := range spec.nTargets {
		tIdx := spec.targetCols[ti]
		tType := s.types[tIdx]
		hasMM := spec.targetMinMax[ti]
		hasSA := spec.targetSumAvg[ti]
		needVal := hasMM || hasSA
		b.reset()
		filtNode := -1
		if spec.p.where != nil {
			fn, ok := b.lower(spec.p.where)
			if !ok {
				ww.markJITUnsupported(sig)
				return 0, false, nil
			}
			filtNode = int(fn)
		}
		valueNode := -1
		sink := exprjit.SinkCount
		promotedALP := false
		hoistedFORBase := false
		var hoistedBase int64
		var promotedScale float64
		if needVal {
			vn := s.colNodeIdx[tIdx]
			valBase := s.forBase[tIdx]
			valBW := s.forBW[tIdx]
			valFac := s.alpFac[tIdx]
			if vn < 0 && tType == columnbatch.TypeFloat64 && s.isALP[tIdx] &&
				alpRangeSafeInt53Sum(valBase, valBW, valFac, blockRows) {
				var okV bool
				vn, okV = b.push(exprjit.ColRefFOR(uint8(tIdx), uint64(valBW), 0))
				if !okV {
					ww.markJITUnsupported(sig)
					return 0, false, nil
				}
				promotedALP = true
				hoistedBase = valBase
				promotedScale = s.in.ALPScale[tIdx]
				sink = columnarAggJITSink(columnbatch.TypeInt64, hasMM)
			} else if vn < 0 && tType == columnbatch.TypeInt64 && valBase != 0 &&
				forRangeSafeSum(valBase, valBW, blockRows) {
				var okV bool
				vn, okV = b.push(exprjit.ColRefFOR(uint8(tIdx), uint64(valBW), 0))
				if !okV {
					ww.markJITUnsupported(sig)
					return 0, false, nil
				}
				hoistedFORBase = true
				hoistedBase = valBase
				sink = columnarAggJITSink(columnbatch.TypeInt64, hasMM)
			} else {
				if vn < 0 {
					var okV bool
					if vn, okV = b.emitColRef(tIdx, tType); !okV {
						ww.markJITUnsupported(sig)
						return 0, false, nil
					}
				}
				sink = columnarAggJITSink(tType, hasMM)
			}
			valueNode = int(vn)
		} else {
			// COUNT(col)-only target: filter on WHERE AND col IS NOT NULL.
			cn := s.colNodeIdx[tIdx]
			if cn < 0 {
				var okV bool
				if cn, okV = b.emitColRef(tIdx, tType); !okV {
					ww.markJITUnsupported(sig)
					return 0, false, nil
				}
			}
			if s.hasNulls[tIdx] {
				nnOp := exprjit.OpIsNotNull
				if tType == columnbatch.TypeFloat64 {
					nnOp = exprjit.OpF64IsNotNull
				}
				nn, okN := b.push(exprjit.Unary(nnOp, cn))
				if !okN {
					ww.markJITUnsupported(sig)
					return 0, false, nil
				}
				if filtNode < 0 {
					filtNode = int(nn)
				} else {
					comb, okC := b.push(exprjit.Binary(exprjit.OpAnd, int32(filtNode), nn))
					if !okC {
						ww.markJITUnsupported(sig)
						return 0, false, nil
					}
					filtNode = int(comb)
				}
			}
		}
		s.res = exprjit.EvalResult{}
		prog := exprjit.Program{
			Nodes:      b.nodes,
			NumCols:    spec.nCols,
			FilterNode: filtNode,
			ValueNode:  valueNode,
			Sink:       sink,
			FloatMode:  exprjit.FloatStrict,
		}
		if err := getVCSBInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
			return 0, false, nil
		}
		if promotedALP {
			if s.res.Count > 0 {
				sumI64 := s.res.Sum + int64(s.res.Count)*hoistedBase
				s.res.SumF64 = float64(sumI64) * promotedScale
				if hasMM {
					s.res.MinF64 = float64(s.res.Min+hoistedBase) * promotedScale
					s.res.MaxF64 = float64(s.res.Max+hoistedBase) * promotedScale
				}
			} else {
				s.res.SumF64, s.res.MinF64, s.res.MaxF64 = 0, 0, 0
			}
		} else if hoistedFORBase && s.res.Count > 0 {
			s.res.Sum += int64(s.res.Count) * hoistedBase
			if hasMM {
				s.res.Min += hoistedBase
				s.res.Max += hoistedBase
			}
		}
		if hasSA && tType == columnbatch.TypeFloat64 && (math.IsInf(s.res.SumF64, 0) || math.IsNaN(s.res.SumF64)) {
			return 0, false, nil
		}
		if !haveMatched && !s.hasNulls[tIdx] {
			matched = s.res.Count
			haveMatched = true
		}
		for ci := range spec.nAggs {
			if spec.aggColIdx[ci] != tIdx {
				continue
			}
			st := &s.tmpAggs[ci]
			if spec.aggKind[ci] == aggCount {
				st.count += int64(s.res.Count)
				continue
			}
			if s.res.Count == 0 {
				continue
			}
			if tType == columnbatch.TypeFloat64 {
				if spec.aggIsSumAvg[ci] {
					total, ok := checkedAddFloat64(st.sumF64, s.res.SumF64)
					if !ok {
						return 0, false, nil
					}
					st.sumF64 = total
				}
				st.colType = tType
				st.count += int64(s.res.Count)
				if spec.aggKind[ci] == aggMin || spec.aggKind[ci] == aggMax {
					if s.res.HasMin {
						mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, s.res.MinF64, s.res.MaxF64)
					}
				}
			} else {
				if spec.aggIsSumAvg[ci] {
					total, ok := checkedAddInt64(st.sumI64, s.res.Sum)
					if !ok {
						return 0, false, nil
					}
					st.sumI64 = total
				}
				st.colType = tType
				st.count += int64(s.res.Count)
				if spec.aggKind[ci] == aggMin || spec.aggKind[ci] == aggMax {
					if s.res.HasMin {
						mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, s.res.Min, s.res.Max)
					}
				}
			}
		}
	}
	if spec.hasCountStar {
		if !haveMatched {
			b.reset()
			fn, ok := b.lower(spec.p.where)
			if !ok {
				ww.markJITUnsupported(sig)
				return 0, false, nil
			}
			s.res = exprjit.EvalResult{}
			prog := exprjit.Program{
				Nodes:      b.nodes,
				NumCols:    spec.nCols,
				FilterNode: int(fn),
				ValueNode:  -1,
				Sink:       exprjit.SinkCount,
				FloatMode:  exprjit.FloatStrict,
			}
			if err := getVCSBInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
				return 0, false, nil
			}
			matched = s.res.Count
			haveMatched = true
		}
		for ci := range spec.nAggs {
			if spec.aggColIdx[ci] < 0 {
				s.tmpAggs[ci].count += int64(matched)
			}
		}
	}
	copy(ww.aggs[:spec.nAggs], s.tmpAggs[:spec.nAggs])
	ww.batches++
	ww.rowsScanned += uint64(blockRows)
	if blockRows > ww.peakRows {
		ww.peakRows = blockRows
	}
	return matched, true, nil
}
