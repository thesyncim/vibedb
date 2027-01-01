package query

import (
	"errors"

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

	// Eligible inner equi-JOINs (ungrouped COUNT(*), single-column COUNT(col),
	// grouped on the join key, or weighted fact-side GROUP BY + measures) build
	// selected key frequencies once and emit zero pairs. If probing declines
	// (e.g. non-dict EncDeltaFOR fact keys or overflow), reset and fall through
	// to buildDimensions / runInt64HashJoin / probe.
	var stats CompressedExecStats
	var err error
	var buildValidations, buildValidationBytes uint64
	usedFreq := false
	if cur, handled, verr := join.tryRunBytesHashJoinVCSDPreFreq(e, sc); handled || verr != nil {
		return cur, handled, verr
	}
	if spec.JoinMode == columnbatch.JoinInner && join.freqEligible {
		okFreq, ferr := join.buildFreqDimensions(&sc.cSc)
		if ferr != nil {
			return joinFailure(ferr)
		}
		if okFreq {
			if join.coord.freq.keyCount() == 0 {
				return e.finalizeEmptyJoinResult(sc, spec, join.aggregate)
			}
			buildValidations = sc.cSc.stripeValidations
			buildValidationBytes = sc.cSc.stripeValidationBytes
			join.prepareWorkers(sc)
			switch {
			case join.freqWeighted:
				stats, err = scanWideBlocksParallel(spec.FactSnaps, len(join.workers), spec.FactPreds, join.workers, coord.probeFreqWeightedFn)
			case join.freqGrouped:
				stats, err = scanWideBlocksParallel(spec.FactSnaps, len(join.workers), spec.FactPreds, join.workers, coord.probeFreqGroupedFn)
			default:
				stats, err = scanWideBlocksParallel(spec.FactSnaps, len(join.workers), spec.FactPreds, join.workers, coord.probeFreqFn)
			}
			if err == nil {
				usedFreq = true
			} else if errors.Is(err, errColumnarNeedFallback) {
				join.coord.freq.reset()
				err = nil
			} else {
				return joinFailure(err)
			}
		}
	} else if (spec.JoinMode == columnbatch.JoinSemi || spec.JoinMode == columnbatch.JoinAnti) && join.semiAntiFreqEligible {
		okFreq, ferr := join.buildFreqDimensions(&sc.cSc)
		if ferr != nil {
			return joinFailure(ferr)
		}
		if okFreq {
			if join.coord.freq.keyCount() == 0 && spec.JoinMode == columnbatch.JoinSemi {
				return e.finalizeEmptyJoinResult(sc, spec, join.aggregate)
			}
			buildValidations = sc.cSc.stripeValidations
			buildValidationBytes = sc.cSc.stripeValidationBytes
			join.prepareWorkers(sc)
			stats, err = scanWideBlocksParallel(spec.FactSnaps, len(join.workers), spec.FactPreds, join.workers, coord.probeFreqSemiAntiFn)
			if err == nil {
				usedFreq = true
			} else if errors.Is(err, errColumnarNeedFallback) {
				join.coord.freq.reset()
				err = nil
			} else {
				return joinFailure(err)
			}
		}
	}
	if !usedFreq {
		if err := join.buildDimensions(&sc.cSc); err != nil {
			return joinFailure(err)
		}
		if len(join.coord.dimBlocks) == 0 && spec.JoinMode != columnbatch.JoinAnti {
			return e.finalizeEmptyJoinResult(sc, spec, join.aggregate)
		}
		if join.canRunInt64HashJoin(&sc.cSc) {
			return join.runInt64HashJoin(e, sc)
		}
		if spec.JoinMode != columnbatch.JoinInner {
			if join.canRunBytesHashJoin() {
				if cur, handled, err := join.tryRunBytesHashJoinVCSD(e, sc); handled || err != nil {
					return cur, handled, err
				}
				return join.runBytesHashJoin(e, sc)
			}
			return Cursor{}, false, nil
		}
		buildValidations = sc.cSc.stripeValidations
		buildValidationBytes = sc.cSc.stripeValidationBytes
		join.prepareWorkers(sc)
		stats, err = scanWideBlocksParallel(spec.FactSnaps, len(join.workers), spec.FactPreds, join.workers, coord.probeFn)
		if errors.Is(err, errColumnarNeedFallback) && join.canRunBytesHashJoin() {
			if cur, handled, err := join.tryRunBytesHashJoinVCSD(e, sc); handled || err != nil {
				return cur, handled, err
			}
			return join.runBytesHashJoin(e, sc)
		}
		if err != nil {
			return joinFailure(err)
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
	cur, err := NewResultCursor(&e.Result)
	return cur, true, err
}

func joinFailure(err error) (Cursor, bool, error) {
	if errors.Is(err, errColumnarNeedFallback) {
		return Cursor{}, false, nil
	}
	return Cursor{}, true, err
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
		if err := columnbatch.OpenVerifiedStripe(dim.dimArena[db.stripeOff:end:end], &dim.dimVerified[i]); err != nil {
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
