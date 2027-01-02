package query

import (
	"errors"
	"math/bits"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

type joinDimBlock struct {
	stripeOff, stripeLen int
	rows                 int
	selOff               int // -1 when every build row is allowed
	decodedOff           int
	joinOff              int // -1 when the join key needs no separate batch
}

type joinGroupEntry struct {
	key      columnarGroupKeyVal
	hash     uint64
	aggStart int
}

type colJoinDimEntry struct {
	dimBlock uint32
	buildRow uint32
	next     int32
}

type joinExecScratch struct {
	// Coordinator-side dimension & merge buffers.
	dimRawScan           durable.ColumnarRawScanScratch
	dimStripeBuf         []byte
	dimArena             []byte
	dimSelMap            []bool
	dimCols              []int
	factCols             []int
	outSlots             []int
	specCopy             CompressedJoinSpec
	probeFn              func(worker int, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error
	probeFreqFn          func(worker int, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error
	probeFreqGroupedFn   func(worker int, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error
	probeFreqWeightedFn  func(worker int, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error
	probeFreqSemiAntiFn  func(worker int, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error
	probeI64Fn           func(worker int, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error
	probeI64StripeFn     func(worker int, rows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error
	probeI64FastFn       func(worker, rows int, vs *columnbatch.VerifiedStripe) (bool, error)
	i64AggPlan           i64HashAggPlan
	i64AggPtr            *i64HashAggPlan
	buildFullColsDecoded uint64
	active               compressedJoin
	dimBlocks            []joinDimBlock
	dimDecoded           []*columnbatch.Batch
	dimDecodedSpare      []*columnbatch.Batch
	dimJoinCols          []*columnbatch.Batch // lazily populated only for small non-dict dim blocks
	dimJoinColsSpare     []*columnbatch.Batch
	singleColIdx         [1]int
	mergedGroups         []joinGroupEntry
	mergedAggs           []columnarAggState
	mergedTab            []uint32
	mergedArena          []byte
	dimVerified          []columnbatch.VerifiedStripe
	// Pointer-free int64 hash/Bloom/bitset join state for TypeInt64 equi/semi/anti joins.
	i64BuildKeys  []int64
	i64BuildPos   []uint64
	i64Bitset     []uint64
	i64UseBitset  bool
	i64SlotKeys   []int64
	i64SlotOcc    []uint64
	i64SlotFirst  []int32
	i64Entries    []colJoinDimEntry
	i64Bloom      []uint32
	i64BloomMask  uint32
	i64DimMin     int64
	i64DimMax     int64
	i64DimUnique  bool
	i64DimNonNull int
	vcsdDimTab    vcsdBytesDimTable
	freq          joinFreqTable
	freqView      columnbatch.DictFreqView
	freqKeyBatch  *columnbatch.Batch
	freqSel       []uint32
	freqNullWords []uint64
	freqNullSel   []uint32

	rowCells  []Cell
	rowSlices [][]Cell
	// Per-worker join buffers (reused across queries on fileColumnarWorker.cSc).
	matched                  []columnbatch.JoinPair
	matchedDim               []uint32
	sortIdx                  []int
	sortMatched              []columnbatch.JoinPair
	sortDim                  []uint32
	arena                    []byte
	single                   []columnarAggState
	groups                   []joinGroupEntry
	groupAggs                []columnarAggState
	groupTab                 []uint32
	projVals                 []columnarGroupKeyVal
	dimKeysBytes             [][]byte
	dimKeysI64               []int64
	dimBuildRows             []uint32
	probeSel                 []uint32
	i64ProbeOut              []uint32
	probeDict                columnbatch.DictLikeView
	probeCodeFreq            []uint64
	probeCodeFreqDirtyLen    int
	probeCodePresent         []uint8
	probeCodePresentDirtyLen int
	probeFreqView            columnbatch.DictFreqView
	wTouchedJoinCodes        []uint32
	wFusedSlots              []columnbatch.FusedWeightedGroupSlot
	wFusedTouched            []uint32
	wMatchedRows             []uint32
	wMatchedWeights          []uint64
	wGroupCodes              []uint32
	wGroupNulls              []uint8
	wLocalAggs               []columnarAggState
	wLocalTouched            []uint32
	wLocalSeen               []uint32
	wLocalGen                uint32
	wMeasureI64              []int64
	wMeasureF64              []float64
	wMeasureNulls            []uint8
	wMeasureCodes            []uint32
	dictEntriesEval          uint64
	numericUnpacked          uint64
	fullColsDecoded          uint64
	pairs                    uint64
	freqFastPath             uint64
}

// probeOpenTable finds or reserves a slot in a 1-based power-of-two open-addressed
// uint32 hash table (load factor <= 0.5). Returns (slot, -1) when absent or
// (slot, existingIdx) when matched.
func probeOpenTable(tab *[]uint32, n, minInit int, hash uint64, hashOf func(int) uint64, match func(int) bool) (slot uint64, existing int) {
	t := *tab
	if len(t) == 0 {
		t = make([]uint32, minInit)
		*tab = t
	} else if (n+1)*2 > len(t) {
		newCap := len(t) * 2
		t = make([]uint32, newCap)
		mask := uint64(newCap - 1)
		for i := range n {
			s := hashOf(i) & mask
			for t[s] != 0 {
				s = (s + 1) & mask
			}
			t[s] = uint32(i + 1)
		}
		*tab = t
	}
	mask := uint64(len(t) - 1)
	slot = hash & mask
	for {
		entry := t[slot]
		if entry == 0 {
			return slot, -1
		}
		if idx := int(entry - 1); match(idx) {
			return slot, idx
		}
		slot = (slot + 1) & mask
	}
}

func joinFindOrInsertGroup(
	groups *[]joinGroupEntry,
	groupAggs *[]columnarAggState,
	groupTab *[]uint32,
	tableArena []byte,
	copyInto *[]byte,
	keyArena []byte,
	kv columnarGroupKeyVal,
	h uint64,
	outputs []CompressedJoinOutput,
) (gIdx int, inserted bool) {
	gs := *groups
	slot, existing := probeOpenTable(groupTab, len(gs), 32, h,
		func(i int) uint64 { return gs[i].hash },
		func(i int) bool { return gs[i].hash == h && joinKeyEqual(gs[i].key, kv, tableArena, keyArena) },
	)
	if existing >= 0 {
		return existing, false
	}
	if copyInto != nil && !kv.isNull && kv.typ == columnbatch.TypeBytes {
		off := len(*copyInto)
		*copyInto = append(*copyInto, keyArena[kv.strOff:kv.strOff+kv.strLen]...)
		kv.strOff = off
	}
	gIdx = len(gs)
	nOut := len(outputs)
	aggStart := len(*groupAggs)
	aggs := resize(*groupAggs, aggStart+nOut)
	for i := 0; i < nOut; i++ {
		aggs[aggStart+i].reset(joinAggKindToQuery(outputs[i].Kind))
	}
	*groupAggs = aggs
	*groups = append(gs, joinGroupEntry{key: kv, hash: h, aggStart: aggStart})
	(*groupTab)[slot] = uint32(gIdx + 1)
	return gIdx, true
}

func joinColPos(cols []int, colIdx int) int {
	for i, c := range cols {
		if c == colIdx {
			return i
		}
	}
	return -1
}

func addJoinCol(cols *[]int, colIdx int) int {
	cs := *cols
	for i, c := range cs {
		if c == colIdx {
			return i
		}
	}
	pos := len(cs)
	*cols = append(cs, colIdx)
	return pos
}

// CompressedJoinAggKind identifies an aggregate computed inside CompressedDictEquiJoinInto.
type CompressedJoinAggKind uint8

const (
	JoinOutputGroupKey CompressedJoinAggKind = iota
	JoinOutputCountStar
	JoinOutputCountCol
	JoinOutputSum
	JoinOutputAvg
	JoinOutputMin
	JoinOutputMax
)

// CompressedJoinOutput describes one output column of CompressedDictEquiJoinInto.
type CompressedJoinOutput struct {
	Header string
	Kind   CompressedJoinAggKind
	Side   uint8 // 0 = fact (probe), 1 = dim (build)
	Col    int
}

// CompressedJoinOrder describes one ORDER BY term over output column indices.
type CompressedJoinOrder struct {
	OutCol int
	Desc   bool
}

// CompressedJoinSpec configures a zero-decompression inner equi-JOIN
// (fact[FactCol] = dim[DimCol]) with optional conjunctive filters, single-column
// GROUP BY, aggregates, ORDER BY, LIMIT, and OFFSET.
type CompressedJoinSpec struct {
	JoinMode  columnbatch.JoinMode
	FactSnaps []*durable.Snapshot
	FactCol   int
	FactPreds []CompressedPredicate
	DimSnaps  []*durable.Snapshot
	DimCol    int
	DimPreds  []CompressedPredicate
	Grouped   bool
	GroupSide uint8 // 0 = fact (probe), 1 = dim (build)
	GroupCol  int
	Outputs   []CompressedJoinOutput
	Order     []CompressedJoinOrder
	HasLimit  bool
	Limit     int
	Offset    int
	Workers   int
}

// CompressedDictEquiJoinInto executes a zero-decompression inner equi-JOIN
// between fact (probe) and dim (build) wide columnar snapshots using
// BuildEncodedDictCodeMap + JoinEncodedDictStripes (all 9 combinations of
// EncDict/EncRLE/EncConst), writing the resulting rows directly into e.Result
// and returning a Cursor.
//
// Returns (cursor, true, nil) when handled, or (Cursor{}, false, nil) when any
// stripe, column type, residual predicate, or overflow requires fallback to the
// general SQL join executor.
func CompressedDictEquiJoinInto(e *Exec, spec CompressedJoinSpec) (Cursor, bool, error) {
	if e == nil {
		return Cursor{}, false, errors.New("query: CompressedDictEquiJoinInto requires non-nil Exec")
	}
	e.Result.fileData.reset()
	e.Stats = ExecStats{}
	e.Workspace.clearColumnarGroupOrdered()
	sc := e.file.ensureColumnar()
	sc.compressedStats = CompressedExecStats{}

	if len(spec.Outputs) == 0 {
		return Cursor{}, false, nil
	}

	coord := &sc.cSc.join
	coord.specCopy = spec
	coord.buildFullColsDecoded = 0
	join := &coord.active
	*join = compressedJoin{spec: &coord.specCopy, coord: coord, cancel: e.Workspace.cancel}
	if coord.probeFn == nil {
		coord.probeFn = join.probe
		coord.probeFreqFn = join.probeFreq
		coord.probeFreqGroupedFn = join.probeFreqGrouped
		coord.probeFreqWeightedFn = join.probeFreqWeighted
		coord.probeFreqSemiAntiFn = join.probeFreqSemiAnti
		coord.probeI64Fn = join.probeInt64Dispatch
		coord.probeI64StripeFn = join.probeInt64Stripe
		coord.probeI64FastFn = join.probeInt64FastDispatch
	}
	defer join.coord.releaseDimensions()
	join.planColumns()

	sc.cSc.stripeValidations = 0
	sc.cSc.stripeValidationBytes = 0

	defer sc.clearAllVerifyCols()
	var stats CompressedExecStats
	var buildValidations, buildValidationBytes uint64
	var usedFreq bool
	if cur, handled, verr := join.tryRunBytesHashJoinVCSDPreFreq(e, sc); handled || verr != nil {
		return cur, handled, verr
	}
	usedFreq, stats, buildValidations, buildValidationBytes, cur, handled, done, err := join.tryRunFreqJoin(e, sc)
	if done || err != nil {
		return cur, handled, err
	}
	if !usedFreq {
		stats, buildValidations, buildValidationBytes, cur, handled, done, err = join.runBuildAndProbeJoin(e, sc)
		if done || err != nil {
			return cur, handled, err
		}
	}
	if err := join.merge(e); err != nil {
		return joinFailure(err)
	}
	if !join.directPublished {
		join.publish(&e.Result)
	}
	joinBuilds := len(join.coord.dimBlocks)
	if usedFreq {
		joinBuilds = 1
	}
	var totalPairs, totalFreqFast uint64
	var totalDictEval, totalNumUnpacked, totalFullCols uint64
	for _, worker := range join.workers {
		totalPairs += worker.join.pairs
		totalFreqFast += worker.join.freqFastPath
		totalDictEval += worker.join.dictEntriesEval
		totalNumUnpacked += worker.join.numericUnpacked
		totalFullCols += worker.join.fullColsDecoded
	}
	stats.JoinFreqFastPath = totalFreqFast
	stats.JoinPairsEmitted = totalPairs
	stats.DictEntriesEvaluated += totalDictEval
	stats.NumericValuesUnpacked += totalNumUnpacked
	stats.FullColumnsDecoded += totalFullCols + coord.buildFullColsDecoded
	if spec.Grouped {
		stats.OutputGroups = uint64(len(join.coord.mergedGroups))
	} else if join.aggregate {
		stats.OutputGroups = 1
	}
	stats.StripeValidations += buildValidations
	stats.StripeValidationBytes += buildValidationBytes
	sc.compressedStats = stats
	e.Stats = ExecStats{
		Workers:            len(join.workers),
		RowsTotal:          stats.RowsTotal,
		RowsScanned:        stats.RowsScanned,
		DataSkippedStripes: uint64(stats.BlocksSkippedMinMax + stats.BlocksSkippedVTT1),
		DataSkippedRows:    stats.RowsSkipped,
		ColumnarScan:       true,
		JoinBuilds:         joinBuilds,
		JoinProbes:         stats.RowsScanned,
		JoinPairs:          totalPairs,
	}
	cur, err = NewResultCursor(&e.Result)
	return cur, true, err
}

func joinFailure(err error) (Cursor, bool, error) {
	if errors.Is(err, errColumnarNeedFallback) {
		return Cursor{}, false, nil
	}
	return Cursor{}, true, err
}

var errStopFactPeek = errors.New("stop fact peek")

func addVerifyCol(sc *CompressedExecScratch, col int) {
	if !sc.verifyProjected {
		return
	}
	if col < 0 {
		sc.clearVerifyCols()
		return
	}
	if col < 64 {
		bit := uint64(1) << uint(col)
		sc.verifyMask |= bit
		if !sc.verifyUseMask {
			addJoinCol(&sc.verifyCols, col)
		}
		return
	}
	if sc.verifyUseMask {
		if sc.verifyCols == nil {
			sc.verifyCols = []int{}
		} else {
			sc.verifyCols = sc.verifyCols[:0]
		}
		for m := sc.verifyMask; m != 0; m &= m - 1 {
			sc.verifyCols = append(sc.verifyCols, bits.TrailingZeros64(m))
		}
		sc.verifyUseMask = false
	}
	addJoinCol(&sc.verifyCols, col)
}

func (j *compressedJoin) setDimVerifyCols(sc *CompressedExecScratch) {
	sc.setVerifyCols(j.spec.DimPreds, j.coord.dimCols)
	addVerifyCol(sc, j.spec.DimCol)
}

func (j *compressedJoin) setFactVerifyCols(sc *CompressedExecScratch) {
	sc.setVerifyCols(j.spec.FactPreds, j.coord.factCols)
	addVerifyCol(sc, j.spec.FactCol)
}

func openJoinDimVerified(sc *CompressedExecScratch, stripe []byte, dst *columnbatch.VerifiedStripe) error {
	if sc.verifyProjected {
		if sc.verifyUseMask {
			err := columnbatch.OpenProjectedStripeMask(stripe, sc.verifyMask, dst)
			if err == nil {
				return nil
			}
			if !errors.Is(err, columnbatch.ErrBoundsExceeded) {
				return err
			}
			var buf [64]int
			n := 0
			for m := sc.verifyMask; m != 0; m &= m - 1 {
				buf[n] = bits.TrailingZeros64(m)
				n++
			}
			err = columnbatch.OpenProjectedStripe(stripe, buf[:n], dst)
			if err == nil {
				return nil
			}
			if !errors.Is(err, columnbatch.ErrBoundsExceeded) {
				return err
			}
		} else if sc.verifyCols != nil {
			err := columnbatch.OpenProjectedStripe(stripe, sc.verifyCols, dst)
			if err == nil {
				return nil
			}
			if !errors.Is(err, columnbatch.ErrBoundsExceeded) {
				return err
			}
		}
	}
	return columnbatch.OpenVerifiedStripe(stripe, dst)
}

func (j *compressedJoin) firstFactStripeDictLike(sc *CompressedExecScratch) bool {
	if len(j.spec.FactSnaps) == 0 {
		return false
	}
	sc.setVerifyCols(nil, nil)
	addVerifyCol(sc, j.spec.FactCol)
	defer sc.clearVerifyCols()
	isDictLike := false
	seenBlock := false
	for _, snap := range j.spec.FactSnaps {
		if snap == nil || snap.Len() == 0 {
			continue
		}
		err := snap.ScanColumnarRawStripesInto(&j.coord.dimRawScan, func(v *durable.ColumnarRawBlockView) error {
			if skip, _ := canSkipBlock(v.SkipMeta(), j.spec.FactPreds); skip {
				return nil
			}
			seenBlock = true
			stripe, merr := v.MaterializeStripeInto(j.coord.dimStripeBuf)
			if merr != nil {
				return merr
			}
			if v.HasStripeOverflow() {
				j.coord.dimStripeBuf = stripe
			}
			if verr := openStripeOnce(sc, stripe); verr != nil {
				return verr
			}
			defer sc.releaseStripe()
			ok, oerr := sc.verified.OpenDictLikeView(j.spec.FactCol, &j.coord.probeDict, &sc.opScratch)
			if oerr == nil && ok {
				isDictLike = true
			}
			return errStopFactPeek
		})
		if seenBlock || (err != nil && !errors.Is(err, errStopFactPeek)) {
			break
		}
	}
	return isDictLike
}

func (j *compressedJoin) tryRunFreqJoin(e *Exec, sc *fileColumnarScratch) (usedFreq bool, stats CompressedExecStats, buildValidations, buildValidationBytes uint64, cur Cursor, handled, done bool, err error) {
	spec := *j.spec
	isInner := spec.JoinMode == columnbatch.JoinInner && j.freqEligible
	isSemiAnti := (spec.JoinMode == columnbatch.JoinSemi || spec.JoinMode == columnbatch.JoinAnti) && j.semiAntiFreqEligible
	if !isInner && !isSemiAnti {
		return false, stats, 0, 0, Cursor{}, false, false, nil
	}
	if !j.firstFactStripeDictLike(&sc.cSc) {
		return false, stats, 0, 0, Cursor{}, false, false, nil
	}
	okFreq, ferr := j.buildFreqDimensions(&sc.cSc)
	if ferr != nil {
		cur, handled, err = joinFailure(ferr)
		return false, stats, 0, 0, cur, handled, true, err
	}
	if !okFreq {
		return false, stats, 0, 0, Cursor{}, false, false, nil
	}
	if j.coord.freq.keyCount() == 0 && (isInner || spec.JoinMode == columnbatch.JoinSemi) {
		cur, handled, err = e.finalizeEmptyJoinResult(sc, spec, j.aggregate)
		return false, stats, 0, 0, cur, handled, true, err
	}
	buildValidations = sc.cSc.stripeValidations
	buildValidationBytes = sc.cSc.stripeValidationBytes
	j.prepareWorkers(sc)
	probeFn := j.coord.probeFreqFn
	switch {
	case isSemiAnti:
		probeFn = j.coord.probeFreqSemiAntiFn
	case j.freqWeighted:
		probeFn = j.coord.probeFreqWeightedFn
	case j.freqGrouped:
		probeFn = j.coord.probeFreqGroupedFn
	}
	stats, err = scanWideBlocksParallel(spec.FactSnaps, len(j.workers), spec.FactPreds, j.workers, probeFn)
	if err == nil {
		return true, stats, buildValidations, buildValidationBytes, Cursor{}, false, false, nil
	}
	if errors.Is(err, errColumnarNeedFallback) {
		j.coord.freq.reset()
		return false, CompressedExecStats{}, 0, 0, Cursor{}, false, false, nil
	}
	cur, handled, err = joinFailure(err)
	return false, stats, buildValidations, buildValidationBytes, cur, handled, true, err
}

func (j *compressedJoin) runBuildAndProbeJoin(e *Exec, sc *fileColumnarScratch) (stats CompressedExecStats, buildValidations, buildValidationBytes uint64, cur Cursor, handled, done bool, err error) {
	spec := *j.spec
	if err := j.buildDimensions(&sc.cSc); err != nil {
		cur, handled, err = joinFailure(err)
		return stats, 0, 0, cur, handled, true, err
	}
	if len(j.coord.dimBlocks) == 0 && spec.JoinMode != columnbatch.JoinAnti {
		cur, handled, err = e.finalizeEmptyJoinResult(sc, spec, j.aggregate)
		return stats, 0, 0, cur, handled, true, err
	}
	if j.canRunInt64HashJoin(&sc.cSc) {
		cur, handled, err = j.runInt64HashJoin(e, sc)
		return stats, 0, 0, cur, handled, true, err
	}
	if spec.JoinMode != columnbatch.JoinInner {
		if j.canRunBytesHashJoin() {
			if cur, handled, err = j.tryRunBytesHashJoinVCSD(e, sc); handled || err != nil {
				return stats, 0, 0, cur, handled, true, err
			}
			cur, handled, err = j.runBytesHashJoin(e, sc)
			return stats, 0, 0, cur, handled, true, err
		}
		return stats, 0, 0, Cursor{}, false, true, nil
	}
	buildValidations = sc.cSc.stripeValidations
	buildValidationBytes = sc.cSc.stripeValidationBytes
	j.prepareWorkers(sc)
	stats, err = scanWideBlocksParallel(spec.FactSnaps, len(j.workers), spec.FactPreds, j.workers, j.coord.probeFn)
	if errors.Is(err, errColumnarNeedFallback) && j.canRunBytesHashJoin() {
		if cur, handled, err = j.tryRunBytesHashJoinVCSD(e, sc); handled || err != nil {
			return stats, buildValidations, buildValidationBytes, cur, handled, true, err
		}
		cur, handled, err = j.runBytesHashJoin(e, sc)
		return stats, buildValidations, buildValidationBytes, cur, handled, true, err
	}
	if err != nil {
		cur, handled, err = joinFailure(err)
		return stats, buildValidations, buildValidationBytes, cur, handled, true, err
	}
	return stats, buildValidations, buildValidationBytes, Cursor{}, false, false, nil
}

// The coordinator owns the dimension batches until every worker has stopped.
// During probing only the worker indexed by the scanner mutates its scratch.
type compressedJoin struct {
	spec                 *CompressedJoinSpec
	coord                *joinExecScratch
	cancel               *CancelFlag
	workers              []*CompressedExecScratch
	factOutCols          []int
	dimJoinSlot          int
	groupSlot            int
	outSlots             []int
	aggregate            bool
	countOnly            bool
	freqEligible         bool
	freqGrouped          bool
	freqWeighted         bool
	semiAntiFreqEligible bool
	hasFreqCountCol      bool
	freqCountSide        uint8
	freqCountCol         int
	directPublished      bool
}

func (j *compressedJoin) isJoinKeyCol(side uint8, col int) bool {
	return (side == 0 && col == j.spec.FactCol) || (side == 1 && col == j.spec.DimCol)
}

func (j *compressedJoin) planColumns() {
	spec, sc := j.spec, j.coord
	sc.dimCols = sc.dimCols[:0]
	sc.factCols = sc.factCols[:0]
	j.aggregate = spec.Grouped
	j.countOnly = !spec.Grouped
	j.freqEligible = false
	j.freqGrouped = false
	j.freqWeighted = false
	j.semiAntiFreqEligible = false
	j.hasFreqCountCol = false
	j.groupSlot = -1
	if spec.Grouped {
		j.groupSlot = j.addColumn(spec.GroupSide, spec.GroupCol)
	}
	sc.outSlots = resize(sc.outSlots, len(spec.Outputs))
	j.outSlots = sc.outSlots
	hasStarOrKeyCount := false
	hasNonKeyCount := false
	allFreqKinds := true
	mixedCountCol := false
	weightedOK := !spec.Grouped || spec.GroupSide == 0 || j.isJoinKeyCol(spec.GroupSide, spec.GroupCol)
	for i, out := range spec.Outputs {
		j.aggregate = j.aggregate || out.Kind != JoinOutputGroupKey
		if out.Kind != JoinOutputCountStar {
			j.countOnly = false
			j.outSlots[i] = j.addColumn(out.Side, out.Col)
		} else {
			j.outSlots[i] = -1
		}
		switch out.Kind {
		case JoinOutputGroupKey:
			if !spec.Grouped || !j.isJoinKeyCol(out.Side, out.Col) {
				allFreqKinds = false
			}
			if !spec.Grouped || out.Side != spec.GroupSide || out.Col != spec.GroupCol {
				weightedOK = false
			}
		case JoinOutputCountStar:
			hasStarOrKeyCount = true
		case JoinOutputCountCol:
			if j.isJoinKeyCol(out.Side, out.Col) {
				hasStarOrKeyCount = true
			} else if spec.Grouped {
				allFreqKinds = false
				if out.Side != 0 {
					weightedOK = false
				}
			} else {
				if out.Side != 0 {
					weightedOK = false
				}
				if !hasNonKeyCount {
					hasNonKeyCount = true
					j.freqCountSide = out.Side
					j.freqCountCol = out.Col
				} else if j.freqCountSide != out.Side || j.freqCountCol != out.Col {
					mixedCountCol = true
				}
			}
		case JoinOutputSum, JoinOutputAvg, JoinOutputMin, JoinOutputMax:
			allFreqKinds = false
			if out.Side != 0 {
				weightedOK = false
			}
		default:
			allFreqKinds = false
			weightedOK = false
		}
	}
	if allFreqKinds {
		if spec.Grouped {
			if j.isJoinKeyCol(spec.GroupSide, spec.GroupCol) && hasStarOrKeyCount {
				j.freqEligible = true
				j.freqGrouped = true
			}
		} else if !hasNonKeyCount {
			j.freqEligible = hasStarOrKeyCount
		} else if !hasStarOrKeyCount && !mixedCountCol {
			j.freqEligible = true
			j.hasFreqCountCol = true
		}
	}
	if !j.freqEligible && weightedOK && len(spec.Outputs) > 0 {
		j.freqEligible = true
		j.freqWeighted = true
		j.hasFreqCountCol = false
	}
	if (spec.JoinMode == columnbatch.JoinSemi || spec.JoinMode == columnbatch.JoinAnti) && weightedOK && len(spec.Outputs) > 0 && j.aggregate {
		j.semiAntiFreqEligible = true
	}
	for i := range spec.DimPreds {
		addJoinCol(&sc.dimCols, spec.DimPreds[i].Col)
	}
	// The predicate-only suffix is needed only for blocks with residuals.
	n := len(sc.factCols)
	for i := range spec.FactPreds {
		addJoinCol(&sc.factCols, spec.FactPreds[i].Col)
	}
	j.factOutCols = sc.factCols[:n:n]
	j.dimJoinSlot = joinColPos(sc.dimCols, spec.DimCol)
}

func (j *compressedJoin) addColumn(side uint8, col int) int {
	if side == 1 {
		return addJoinCol(&j.coord.dimCols, col)
	}
	return addJoinCol(&j.coord.factCols, col)
}

func releaseJoinBatches(batches []*columnbatch.Batch) {
	for _, b := range batches {
		columnbatch.PutBatch(b)
	}
	clear(batches)
}

func (sc *joinExecScratch) ensureFreqKeyBatch() *columnbatch.Batch {
	if sc.freqKeyBatch == nil {
		sc.freqKeyBatch = columnbatch.GetBatch()
	}
	return sc.freqKeyBatch
}

func (sc *joinExecScratch) releaseDimensions() {
	// All workers have joined. The spec borrows snapshots and predicates
	// for this execution only. The cached method values bind to active's
	// address and remain valid across resets.
	sc.specCopy = CompressedJoinSpec{}
	sc.active = compressedJoin{}
	clear(sc.rowCells)
	clear(sc.rowSlices)
	sc.dimDecodedSpare = append(sc.dimDecodedSpare, sc.dimDecoded...)
	clear(sc.dimDecoded)
	sc.dimJoinColsSpare = append(sc.dimJoinColsSpare, sc.dimJoinCols...)
	clear(sc.dimJoinCols)
	sc.dimDecoded = sc.dimDecoded[:0]
	sc.dimJoinCols = sc.dimJoinCols[:0]
	sc.dimBlocks = sc.dimBlocks[:0]
	sc.dimArena = sc.dimArena[:0]
	sc.dimSelMap = sc.dimSelMap[:0]
	clear(sc.dimVerified)
	sc.dimVerified = sc.dimVerified[:0]
	sc.freq.reset()
}

func (j *compressedJoin) buildDimensions(sc *CompressedExecScratch) error {
	j.setDimVerifyCols(sc)
	defer sc.clearVerifyCols()
	for _, snap := range j.spec.DimSnaps {
		if snap == nil || snap.Len() == 0 {
			continue
		}
		err := snap.ScanColumnarRawStripesInto(&j.coord.dimRawScan, func(v *durable.ColumnarRawBlockView) error {
			return j.buildBlock(sc, v)
		})
		if err != nil {
			return err
		}
	}
	dim := j.coord
	if cap(dim.dimVerified) < len(dim.dimBlocks) {
		dim.dimVerified = make([]columnbatch.VerifiedStripe, len(dim.dimBlocks))
	} else {
		dim.dimVerified = dim.dimVerified[:len(dim.dimBlocks)]
	}
	for i := range dim.dimBlocks {
		db := &dim.dimBlocks[i]
		end := db.stripeOff + db.stripeLen
		if err := openJoinDimVerified(sc, dim.dimArena[db.stripeOff:end:end], &dim.dimVerified[i]); err != nil {
			return err
		}
	}
	return nil
}

func (j *compressedJoin) buildBlock(sc *CompressedExecScratch, v *durable.ColumnarRawBlockView) error {
	preds, dim := j.spec.DimPreds, j.coord
	if skip, _ := canSkipBlock(v.SkipMeta(), preds); skip {
		return nil
	}
	stripe, err := v.MaterializeStripeInto(dim.dimStripeBuf)
	if err != nil {
		return err
	}
	if v.HasStripeOverflow() {
		dim.dimStripeBuf = stripe
	}
	if err := openStripeOnce(sc, stripe); err != nil {
		return err
	}
	defer sc.releaseStripe()
	vs := &sc.verified
	sel, hasSel, residual, _, err := evalStripePreds(vs, v.Rows(), preds, sc)
	if err != nil || hasSel && len(sel) == 0 {
		return err
	}
	db := joinDimBlock{
		stripeOff: len(dim.dimArena), stripeLen: len(stripe), rows: v.Rows(),
		selOff: -1, decodedOff: len(dim.dimDecoded), joinOff: -1,
	}
	dim.dimArena = append(dim.dimArena, stripe...)
	if len(dim.dimCols) > 0 {
		if err := sc.decodeDimension(&dim.dimDecoded, &dim.dimDecodedSpare, vs, db.rows, dim.dimCols); err != nil {
			return err
		}
		dim.buildFullColsDecoded += uint64(len(dim.dimCols))
	}
	if hasSel || len(residual) > 0 {
		db.selOff = len(dim.dimSelMap)
		if !dim.selectDimension(db, sel, hasSel, residual) {
			dim.dimDecodedSpare = append(dim.dimDecodedSpare, dim.dimDecoded[db.decodedOff:]...)
			clear(dim.dimDecoded[db.decodedOff:])
			dim.dimDecoded = dim.dimDecoded[:db.decodedOff]
			dim.dimArena = dim.dimArena[:db.stripeOff]
			dim.dimSelMap = dim.dimSelMap[:db.selOff]
			return nil
		}
	}
	// Plain and FSST keys on a small dimension can probe encoded fact stripes.
	if j.dimJoinSlot < 0 && db.rows <= smallJoinDimensionRows {
		db.joinOff = len(dim.dimJoinCols)
		dim.singleColIdx[0] = j.spec.DimCol
		if err := sc.decodeDimension(&dim.dimJoinCols, &dim.dimJoinColsSpare, vs, db.rows, dim.singleColIdx[:]); err != nil {
			return err
		}
		dim.buildFullColsDecoded++
	}
	dim.dimBlocks = append(dim.dimBlocks, db)
	return nil
}

const smallJoinDimensionRows = 256

func (sc *CompressedExecScratch) decodeDimension(dst, spare *[]*columnbatch.Batch, vs *columnbatch.VerifiedStripe, rows int, cols []int) error {
	for start := 0; start < rows; start += columnbatch.MaxBatchRows {
		n := min(columnbatch.MaxBatchRows, rows-start)
		var b *columnbatch.Batch
		if sp := *spare; len(sp) > 0 {
			b = sp[len(sp)-1]
			*spare = sp[:len(sp)-1]
		} else {
			b = columnbatch.GetBatch()
		}
		if err := vs.DecodeWideChunkWithScratchInto(b, start, n, cols, &sc.opScratch); err != nil {
			*spare = append(*spare, b)
			return err
		}
		*dst = append(*dst, b)
	}
	return nil
}

func (sc *joinExecScratch) selectDimension(db joinDimBlock, sel []uint32, hasSel bool, residual []CompressedPredicate) bool {
	sc.dimSelMap = resize(sc.dimSelMap, db.selOff+db.rows)
	allowed := sc.dimSelMap[db.selOff:]
	if hasSel {
		clear(allowed)
		for _, row := range sel {
			if row < uint32(len(allowed)) {
				allowed[row] = true
			}
		}
		if len(residual) == 0 {
			return true
		}
	}
	anyAllowed := false
	for row := range allowed {
		if hasSel && !allowed[row] {
			continue
		}
		b := sc.dimDecoded[db.decodedOff+row/columnbatch.MaxBatchRows]
		allowed[row] = evalResidualRow(b, row%columnbatch.MaxBatchRows, sc.dimCols, residual)
		anyAllowed = anyAllowed || allowed[row]
	}
	return anyAllowed
}
