package query

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

type joinDimBlock struct {
	stripeOff  int
	stripeLen  int
	rows       int
	hasSel     bool
	selOff     int
	selLen     int
	decodedOff uint32
	decodedLen uint32
	joinOff    uint32
	joinLen    uint32
}

type joinGroupEntry struct {
	key      columnarGroupKeyVal
	hash     uint64
	aggStart int
}

type joinExecScratch struct {
	// Coordinator-side dimension & merge buffers.
	dimRawScan   durable.ColumnarRawScanScratch
	dimStripeBuf []byte
	dimArena     []byte
	dimSelMap    []bool
	dimCols      []int
	factCols     []int
	dimBlocks    []joinDimBlock
	dimDecoded   []*columnbatch.Batch
	dimJoinCols  []*columnbatch.Batch // lazily populated only for small non-dict dim blocks
	singleColIdx [1]int
	mergedGroups []joinGroupEntry
	mergedAggs   []columnarAggState
	mergedTab    []uint32
	mergedArena  []byte
	headers      []string
	rowCells     []Cell
	rowSlices    [][]Cell
	// Per-worker join buffers (reused across queries on fileColumnarWorker.cSc).
	matched      []columnbatch.JoinPair
	matchedDim   []uint32
	sortIdx      []int
	sortMatched  []columnbatch.JoinPair
	sortDim      []uint32
	arena        []byte
	single       []columnarAggState
	groups       []joinGroupEntry
	groupAggs    []columnarAggState
	groupTab     []uint32
	projVals     []columnarGroupKeyVal
	dimKeysBytes [][]byte
	dimKeysI64   []int64
	dimBuildRows []uint32
	probeSel     []uint32
	pairs        uint64
	declined     bool
}

func joinFindOrInsertGroup(
	groups *[]joinGroupEntry,
	groupAggs *[]columnarAggState,
	groupTab *[]uint32,
	arena []byte,
	kv columnarGroupKeyVal,
	h uint64,
	outputs []CompressedJoinOutput,
) (gIdx int, inserted bool) {
	gs := *groups
	tab := *groupTab
	if len(tab) == 0 {
		tab = make([]uint32, 32)
		*groupTab = tab
	} else if (len(gs)+1)*2 > len(tab) {
		newCap := len(tab) * 2
		tab = make([]uint32, newCap)
		mask := uint64(newCap - 1)
		for i := range gs {
			slot := gs[i].hash & mask
			for tab[slot] != 0 {
				slot = (slot + 1) & mask
			}
			tab[slot] = uint32(i + 1)
		}
		*groupTab = tab
	}
	mask := uint64(len(tab) - 1)
	slot := h & mask
	for {
		entry := tab[slot]
		if entry == 0 {
			gIdx = len(gs)
			nOut := len(outputs)
			aggStart := len(*groupAggs)
			aggs := *groupAggs
			if cap(aggs) >= aggStart+nOut {
				aggs = aggs[:aggStart+nOut]
			} else {
				newCap := max(cap(aggs)*2, aggStart+nOut, 16)
				grown := make([]columnarAggState, aggStart+nOut, newCap)
				copy(grown, aggs)
				aggs = grown
			}
			for i := 0; i < nOut; i++ {
				aggs[aggStart+i].reset(joinAggKindToQuery(outputs[i].Kind))
			}
			*groupAggs = aggs
			gs = append(gs, joinGroupEntry{key: kv, hash: h, aggStart: aggStart})
			*groups = gs
			tab[slot] = uint32(gIdx + 1)
			return gIdx, true
		}
		idx := int(entry - 1)
		if gs[idx].hash == h && joinKeyEqual(gs[idx].key, kv, arena, arena) {
			return idx, false
		}
		slot = (slot + 1) & mask
	}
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

// CompressedDictHashJoin performs an Inner, Semi, or Anti equi-JOIN between a
// build snapshot and a probe snapshot directly on EncDict/EncRLE/EncConst codes
// using BuildEncodedDictCodeMap + JoinEncodedDictStripes (zero string
// decompression, deterministic CanonicalHash64). Probe blocks disjoint from
// probePreds are skipped via WSK1/VTT1 before reading overflow pages.
func CompressedDictHashJoin(
	buildSnap *durable.Snapshot,
	buildCol int,
	probeSnap *durable.Snapshot,
	probeCol int,
	mode columnbatch.JoinMode,
	probePreds []CompressedPredicate,
	sc *CompressedExecScratch,
) (matches uint64, stats CompressedExecStats, err error) {
	if buildSnap == nil || probeSnap == nil {
		return 0, stats, durable.ErrClosed
	}
	if sc == nil {
		sc = &CompressedExecScratch{}
		defer sc.Release()
	}

	// Capture build-side stripes (materialized into owned copies only when multiple blocks exist).
	var buildStripes [][]byte
	if err = buildSnap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
		s, merr := v.MaterializeStripeInto(sc.dimStripe)
		if merr != nil {
			return merr
		}
		if v.HasStripeOverflow() {
			sc.dimStripe = s
		}
		buildStripes = append(buildStripes, bytes.Clone(s))
		return nil
	}); err != nil {
		return 0, stats, err
	}
	if len(buildStripes) == 0 {
		return 0, stats, nil
	}

	err = probeSnap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
		stats.BlocksTotal++
		stats.RowsTotal += uint64(v.Rows())
		if skip, viaVTT1 := canSkipBlock(v.SkipMeta(), probePreds); skip {
			if viaVTT1 {
				stats.BlocksSkippedVTT1++
			} else {
				stats.BlocksSkippedMinMax++
			}
			return nil
		}
		stats.BlocksScanned++
		stats.RowsScanned += uint64(v.Rows())
		if v.HasStripeOverflow() {
			stats.OverflowBlocksRead++
		} else {
			stats.InlineBlocksRead++
		}
		pStripe, merr := v.MaterializeStripeInto(sc.stripeBuf)
		if merr != nil {
			return merr
		}
		if v.HasStripeOverflow() {
			sc.stripeBuf = pStripe
		}
		var (
			sel    []uint32
			hasSel bool
		)
		if len(probePreds) > 0 {
			var residual []CompressedPredicate
			sel, hasSel, residual, merr = evalCompressedPreds(pStripe, v.Rows(), probePreds, sc)
			if merr != nil {
				return merr
			}
			if len(residual) > 0 {
				return fmt.Errorf("vibedb: compressed dict join residual predicates unsupported")
			}
			if hasSel && len(sel) == 0 {
				return nil
			}
		}

		for _, bStripe := range buildStripes {
			ok, merr := columnbatch.BuildEncodedDictCodeMap(bStripe, buildCol, pStripe, probeCol, &sc.codeMap, &sc.opScratch)
			if merr != nil {
				return merr
			}
			if !ok {
				return fmt.Errorf("vibedb: compressed dict join requires EncDict/EncRLE/EncConst columns on both sides")
			}
			pairs, ok, merr := columnbatch.JoinEncodedDictStripes(bStripe, buildCol, pStripe, probeCol, mode, &sc.codeMap, sc.joinPairs, &sc.opScratch)
			if merr != nil {
				return merr
			}
			if !ok {
				return fmt.Errorf("vibedb: JoinEncodedDictStripes declined column")
			}
			sc.joinPairs = pairs
			if !hasSel {
				matches += uint64(len(pairs))
				stats.RowsMatched += uint64(len(pairs))
				continue
			}
			// Intersect matched probe rows with compressed predicate selection (both sorted/ordered).
			for i := range pairs {
				pr := pairs[i].ProbeRow
				if _, found := slices.BinarySearch(sel, pr); found {
					matches++
					stats.RowsMatched++
				}
			}
		}
		return nil
	})
	return matches, stats, err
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

func joinAggKindToQuery(k CompressedJoinAggKind) aggKind {
	switch k {
	case JoinOutputCountStar, JoinOutputCountCol:
		return aggCount
	case JoinOutputSum:
		return aggSum
	case JoinOutputAvg:
		return aggAvg
	case JoinOutputMin:
		return aggMin
	case JoinOutputMax:
		return aggMax
	default:
		return aggNone
	}
}

func accumulateJoinRowAgg(st *columnarAggState, kind CompressedJoinAggKind, col *columnbatch.Column, row int) bool {
	switch kind {
	case JoinOutputCountStar:
		st.count++
		return true
	case JoinOutputCountCol:
		if col != nil && !col.IsNull(row) {
			st.count++
		}
		return true
	}
	if col == nil || col.IsNull(row) {
		return true
	}
	switch col.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		st.colType = col.Type
		st.scale = col.Scale
		v := col.I64[row]
		switch kind {
		case JoinOutputSum, JoinOutputAvg:
			total, ok := checkedAddInt64(st.sumI64, v)
			if !ok {
				return false
			}
			st.sumI64 = total
			st.count++
			return true
		case JoinOutputMin, JoinOutputMax:
			if !st.hasExtreme {
				st.minI64 = v
				st.maxI64 = v
				st.hasExtreme = true
			} else {
				if v < st.minI64 {
					st.minI64 = v
				}
				if v > st.maxI64 {
					st.maxI64 = v
				}
			}
			st.count++
			return true
		}
	case columnbatch.TypeFloat64:
		st.colType = columnbatch.TypeFloat64
		v := col.F64[row]
		switch kind {
		case JoinOutputSum, JoinOutputAvg:
			sum := st.sumF64 + v
			if math.IsInf(sum, 0) && !math.IsInf(st.sumF64, 0) && !math.IsInf(v, 0) {
				return false
			}
			st.sumF64 = sum
			st.count++
			return true
		case JoinOutputMin, JoinOutputMax:
			if !st.hasExtreme {
				st.minF64 = v
				st.maxF64 = v
				st.hasExtreme = true
			} else {
				st.minF64 = float64MinPG(st.minF64, v)
				st.maxF64 = float64MaxPG(st.maxF64, v)
			}
			st.count++
			return true
		}
	default:
		return false
	}
	return false
}

func cloneJoinKeyVal(col *columnbatch.Column, row int, arena *[]byte) (columnarGroupKeyVal, bool) {
	if col == nil || col.IsNull(row) {
		return columnarGroupKeyVal{isNull: true}, true
	}
	if col.Type == columnbatch.TypeDynamic {
		return columnarGroupKeyVal{}, false
	}
	return extractBatchKeyVal(col, row, arena), true
}

func joinKeyEqual(a, b columnarGroupKeyVal, arenaA, arenaB []byte) bool {
	if a.isNull != b.isNull {
		return false
	}
	if a.isNull {
		return true
	}
	if a.typ != b.typ {
		return false
	}
	switch a.typ {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		return a.i64 == b.i64 && a.scale == b.scale
	case columnbatch.TypeFloat64:
		if math.IsNaN(a.f64) && math.IsNaN(b.f64) {
			return true
		}
		return a.f64 == b.f64
	case columnbatch.TypeBool:
		return a.bval == b.bval
	case columnbatch.TypeBytes:
		return bytes.Equal(arenaA[a.strOff:a.strOff+a.strLen], arenaB[b.strOff:b.strOff+b.strLen])
	default:
		return false
	}
}

func canonicalJoinFloat64Bits(f float64) uint64 {
	if math.IsNaN(f) {
		return 0x7ff8000000000001
	}
	if f == 0 {
		return 0
	}
	return math.Float64bits(f)
}

func hashJoinKeyVal(kv columnarGroupKeyVal, arena []byte) uint64 {
	if kv.isNull {
		return 0x9e3779b97f4a7c15
	}
	switch kv.typ {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		return columnbatch.CanonicalHash64Int64(kv.i64)
	case columnbatch.TypeFloat64:
		return columnbatch.CanonicalHash64Int64(int64(canonicalJoinFloat64Bits(kv.f64)))
	case columnbatch.TypeBool:
		if kv.bval {
			return columnbatch.CanonicalHash64Int64(2)
		}
		return columnbatch.CanonicalHash64Int64(1)
	case columnbatch.TypeBytes:
		return columnbatch.CanonicalHash64(arena[kv.strOff : kv.strOff+kv.strLen])
	default:
		return 0
	}
}

func compareResultCells(a, b Cell, desc bool) int {
	// SQL default ordering: NULLs sort LAST for ASC, FIRST for DESC.
	aNull := a.kind == TypeNull
	bNull := b.kind == TypeNull
	if aNull || bNull {
		if aNull == bNull {
			return 0
		}
		if desc {
			if aNull {
				return -1
			}
			return 1
		}
		if aNull {
			return 1
		}
		return -1
	}
	c := 0
	switch a.kind {
	case TypeNumber:
		if b.kind == TypeNumber {
			aInt := a.flag&cellInteger != 0
			bInt := b.flag&cellInteger != 0
			if aInt && bInt {
				ai, bi := int64(a.word), int64(b.word)
				if ai < bi {
					c = -1
				} else if ai > bi {
					c = 1
				}
			} else {
				af := math.Float64frombits(a.word)
				if aInt {
					af = float64(int64(a.word))
				}
				bf := math.Float64frombits(b.word)
				if bInt {
					bf = float64(int64(b.word))
				}
				switch {
				case af < bf:
					c = -1
				case af > bf:
					c = 1
				case math.IsNaN(af) && !math.IsNaN(bf):
					c = 1
				case !math.IsNaN(af) && math.IsNaN(bf):
					c = -1
				}
			}
		}
	case TypeBool:
		ab := a.flag&cellTrue != 0
		bb := b.flag&cellTrue != 0
		if ab != bb {
			if !ab {
				c = -1
			} else {
				c = 1
			}
		}
	case TypeString:
		c = cmp.Compare(a.text, b.text)
	}
	if desc {
		return -c
	}
	return c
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

	nOut := len(spec.Outputs)
	if nOut == 0 {
		return Cursor{}, false, nil
	}

	// Determine whether this is an aggregated query (single-row or GROUP BY).
	isAgg := spec.Grouped
	if !isAgg {
		for i := range spec.Outputs {
			if spec.Outputs[i].Kind != JoinOutputGroupKey {
				isAgg = true
				break
			}
		}
	}

	// Build deduplicated decode column lists for dim and fact sides without map allocs.
	jcs := &sc.cSc.join
	dimCols := jcs.dimCols[:0]
	factCols := jcs.factCols[:0]
	if spec.Grouped {
		if spec.GroupSide == 1 {
			addJoinCol(&dimCols, spec.GroupCol)
		} else {
			addJoinCol(&factCols, spec.GroupCol)
		}
	}
	for i := range spec.Outputs {
		o := &spec.Outputs[i]
		if o.Kind == JoinOutputCountStar {
			continue
		}
		if o.Side == 1 {
			addJoinCol(&dimCols, o.Col)
		} else {
			addJoinCol(&factCols, o.Col)
		}
	}
	for i := range spec.DimPreds {
		addJoinCol(&dimCols, spec.DimPreds[i].Col)
	}
	// Remember how many fact columns are needed for outputs/group-key alone;
	// fact predicate columns are only decoded when a block has residual preds!
	factOutCount := len(factCols)
	for i := range spec.FactPreds {
		addJoinCol(&factCols, spec.FactPreds[i].Col)
	}
	jcs.dimCols = dimCols
	jcs.factCols = factCols
	factOutCols := factCols[:factOutCount]

	// Materialize dim stripes (and decode ONLY needed dim columns once per block),
	// reusing coordinator scratch buffers across queries.
	dimBlocks := jcs.dimBlocks[:0]
	jcs.dimArena = jcs.dimArena[:0]
	jcs.dimSelMap = jcs.dimSelMap[:0]
	jcs.dimDecoded = jcs.dimDecoded[:0]
	jcs.dimJoinCols = jcs.dimJoinCols[:0]
	releaseDimBlocks := func() {
		for _, b := range jcs.dimDecoded {
			columnbatch.PutBatch(b)
		}
		clear(jcs.dimDecoded)
		jcs.dimDecoded = jcs.dimDecoded[:0]
		for _, b := range jcs.dimJoinCols {
			columnbatch.PutBatch(b)
		}
		clear(jcs.dimJoinCols)
		jcs.dimJoinCols = jcs.dimJoinCols[:0]
		jcs.dimBlocks = dimBlocks[:0]
	}

	for _, ds := range spec.DimSnaps {
		if ds == nil || ds.Len() == 0 {
			continue
		}
		err := ds.ScanColumnarRawStripesInto(&jcs.dimRawScan, func(v *durable.ColumnarRawBlockView) error {
			if skip, _ := canSkipBlock(v.SkipMeta(), spec.DimPreds); skip {
				return nil
			}
			s, merr := v.MaterializeStripeInto(jcs.dimStripeBuf)
			if merr != nil {
				return merr
			}
			if v.HasStripeOverflow() {
				jcs.dimStripeBuf = s
			}
			var (
				sel      []uint32
				hasSel   bool
				residual []CompressedPredicate
			)
			if len(spec.DimPreds) > 0 {
				sel, hasSel, residual, merr = evalCompressedPreds(s, v.Rows(), spec.DimPreds, &sc.cSc)
				if merr != nil {
					return merr
				}
				if hasSel && len(sel) == 0 {
					return nil
				}
			}
			stripeOff := len(jcs.dimArena)
			jcs.dimArena = append(jcs.dimArena, s...)
			stripeSlice := jcs.dimArena[stripeOff:]
			db := joinDimBlock{
				stripeOff: stripeOff,
				stripeLen: len(s),
				rows:      v.Rows(),
				hasSel:    hasSel,
			}
			if hasSel {
				selOff := len(jcs.dimSelMap)
				need := selOff + v.Rows()
				if cap(jcs.dimSelMap) < need {
					grown := make([]bool, need, max(cap(jcs.dimSelMap)*2, need))
					copy(grown, jcs.dimSelMap)
					jcs.dimSelMap = grown
				} else {
					jcs.dimSelMap = jcs.dimSelMap[:need]
					clear(jcs.dimSelMap[selOff:need])
				}
				sm := jcs.dimSelMap[selOff:need]
				for _, r := range sel {
					if int(r) < len(sm) {
						sm[r] = true
					}
				}
				db.selOff = selOff
				db.selLen = v.Rows()
			}
			db.decodedOff = uint32(len(jcs.dimDecoded))
			if len(dimCols) > 0 {
				for start := 0; start < v.Rows(); start += columnbatch.MaxBatchRows {
					cr := min(columnbatch.MaxBatchRows, v.Rows()-start)
					b := columnbatch.GetBatch()
					if derr := columnbatch.DecodeWideStripeChunkWithScratchInto(b, stripeSlice, start, cr, dimCols, &sc.cSc.opScratch); derr != nil {
						columnbatch.PutBatch(b)
						return derr
					}
					jcs.dimDecoded = append(jcs.dimDecoded, b)
				}
			}
			db.decodedLen = uint32(len(jcs.dimDecoded)) - db.decodedOff
			if len(residual) > 0 {
				if db.selLen == 0 {
					db.hasSel = true
					selOff := len(jcs.dimSelMap)
					need := selOff + v.Rows()
					if cap(jcs.dimSelMap) < need {
						grown := make([]bool, need, max(cap(jcs.dimSelMap)*2, need))
						copy(grown, jcs.dimSelMap)
						jcs.dimSelMap = grown
					} else {
						jcs.dimSelMap = jcs.dimSelMap[:need]
					}
					sm := jcs.dimSelMap[selOff:need]
					for r := range sm {
						sm[r] = true
					}
					db.selOff = selOff
					db.selLen = v.Rows()
				}
				sm := jcs.dimSelMap[db.selOff : db.selOff+db.selLen]
				anyDim := false
				for r := 0; r < v.Rows(); r++ {
					if !sm[r] {
						continue
					}
					b := jcs.dimDecoded[int(db.decodedOff)+r/columnbatch.MaxBatchRows]
					lr := r % columnbatch.MaxBatchRows
					if evalResidualRow(b, lr, dimCols, residual) {
						anyDim = true
					} else {
						sm[r] = false
					}
				}
				if !anyDim {
					tail := jcs.dimDecoded[db.decodedOff:]
					for _, b := range tail {
						columnbatch.PutBatch(b)
					}
					clear(tail)
					jcs.dimDecoded = jcs.dimDecoded[:db.decodedOff]
					return nil
				}
			}
			// If dim join column is not already in dimCols and block is small,
			// decode join col once so unique-PK/name dimensions (encoded as EncPlain/EncFSST)
			// can still probe compressed fact EncDict/EncRLE/EncConst stripes with zero
			// fact string decompression.
			db.joinOff = uint32(len(jcs.dimJoinCols))
			if joinColPos(dimCols, spec.DimCol) < 0 && v.Rows() <= 256 {
				jcs.singleColIdx[0] = spec.DimCol
				for start := 0; start < v.Rows(); start += columnbatch.MaxBatchRows {
					cr := min(columnbatch.MaxBatchRows, v.Rows()-start)
					b := columnbatch.GetBatch()
					if derr := columnbatch.DecodeWideStripeChunkWithScratchInto(b, stripeSlice, start, cr, jcs.singleColIdx[:], &sc.cSc.opScratch); derr != nil {
						columnbatch.PutBatch(b)
						return derr
					}
					jcs.dimJoinCols = append(jcs.dimJoinCols, b)
				}
			}
			db.joinLen = uint32(len(jcs.dimJoinCols)) - db.joinOff
			dimBlocks = append(dimBlocks, db)
			return nil
		})
		if errors.Is(err, errColumnarNeedFallback) {
			releaseDimBlocks()
			return Cursor{}, false, nil
		}
		if err != nil {
			releaseDimBlocks()
			return Cursor{}, true, err
		}
	}
	defer releaseDimBlocks()

	// Empty dim => zero inner-join rows (single-row agg emits 1 row of COUNT=0 / NULL).
	if len(dimBlocks) == 0 {
		return finalizeEmptyJoinResult(e, sc, spec, isAgg)
	}

	dimValCol := func(db *joinDimBlock, colIdx int, row int) (*columnbatch.Column, int) {
		slot := joinColPos(dimCols, colIdx)
		chunk := row / columnbatch.MaxBatchRows
		local := row % columnbatch.MaxBatchRows
		return &jcs.dimDecoded[int(db.decodedOff)+chunk].Cols[slot], local
	}
	dimRowAllowed := func(db *joinDimBlock, br uint32) bool {
		if !db.hasSel {
			return true
		}
		if int(br) >= db.selLen {
			return false
		}
		return jcs.dimSelMap[db.selOff+int(br)]
	}
	dimStripeOf := func(db *joinDimBlock) []byte {
		return jcs.dimArena[db.stripeOff : db.stripeOff+db.stripeLen]
	}

	workers := spec.Workers
	if workers < 1 || len(spec.FactSnaps) == 0 {
		workers = 1
	} else if len(spec.FactSnaps) > 1 && workers > len(spec.FactSnaps) {
		workers = len(spec.FactSnaps)
	}

	// Reuse persistent per-worker CompressedExecScratch across queries!
	cScs := sc.ensureCompressedWorkers(workers)
	for w := 0; w < workers; w++ {
		jw := &cScs[w].join
		jw.pairs = 0
		jw.declined = false
		jw.arena = jw.arena[:0]
		jw.projVals = jw.projVals[:0]
		jw.groups = jw.groups[:0]
		jw.groupAggs = jw.groupAggs[:0]
		if len(jw.groupTab) > 0 {
			clear(jw.groupTab)
		}
		if isAgg {
			if cap(jw.single) < nOut {
				jw.single = make([]columnarAggState, nOut)
			} else {
				jw.single = jw.single[:nOut]
			}
			for i := range spec.Outputs {
				jw.single[i].reset(joinAggKindToQuery(spec.Outputs[i].Kind))
			}
		}
	}

	// Precompute if we need to materialize ANY fact columns.
	isCountOnly := isAgg && !spec.Grouped
	if isCountOnly {
		for i := range spec.Outputs {
			if spec.Outputs[i].Kind != JoinOutputCountStar {
				isCountOnly = false
				break
			}
		}
	}
	dimJoinSlot := joinColPos(dimCols, spec.DimCol)

	cs, scanErr := scanWideBlocksParallel(spec.FactSnaps, workers, spec.FactPreds, cScs,
		func(wIdx int, blockRows int, factStripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			wSc := cScs[wIdx]
			jw := &wSc.join
			hasResidual := len(residual) > 0
			blockCountOnly := isCountOnly && !hasResidual
			if err := e.Workspace.checkCanceled(); err != nil {
				return err
			}

			// Reuse per-worker matched pair slices across blocks and queries.
			matched := jw.matched[:0]
			matchedDim := jw.matchedDim[:0]
			emitPair := func(di int, br, pr uint32) {
				if blockCountOnly {
					for ci := range spec.Outputs {
						jw.single[ci].count++
					}
					jw.pairs++
					return
				}
				matched = append(matched, columnbatch.JoinPair{BuildRow: br, ProbeRow: pr})
				matchedDim = append(matchedDim, uint32(di))
				if !hasResidual {
					jw.pairs++
				}
			}
			for di := range dimBlocks {
				db := &dimBlocks[di]
				dStripe := dimStripeOf(db)
				ok, merr := columnbatch.BuildEncodedDictCodeMap(
					dStripe, spec.DimCol, factStripe, spec.FactCol,
					&wSc.codeMap, &wSc.opScratch,
				)
				if merr != nil {
					return merr
				}
				if ok {
					var (
						pairs []columnbatch.JoinPair
						jok   bool
						jerr  error
					)
					if hasSel {
						// Fused pre-filtered probe: intersect EncRLE runs directly
						// with sel in O(runs + |sel|) and skip full-block expansion!
						pairs, jok, jerr = columnbatch.ProbeEncodedDictSelected(
							dStripe, spec.DimCol, factStripe, spec.FactCol,
							sel, &wSc.codeMap, wSc.joinPairs, &wSc.opScratch,
						)
					} else {
						pairs, jok, jerr = columnbatch.JoinEncodedDictStripes(
							dStripe, spec.DimCol, factStripe, spec.FactCol,
							columnbatch.JoinInner, &wSc.codeMap, wSc.joinPairs, &wSc.opScratch,
						)
					}
					if jerr != nil {
						return jerr
					}
					if !jok {
						jw.declined = true
						return errColumnarNeedFallback
					}
					wSc.joinPairs = pairs
					for i := range pairs {
						br := pairs[i].BuildRow
						if !dimRowAllowed(db, br) {
							continue
						}
						emitPair(di, br, pairs[i].ProbeRow)
					}
					continue
				}

				// Star-schema fast path: probe all allowed dim rows in ONE pass
				// (1 CRC32C check, 1 dict/RLE meta parse, two-pointer EncRLE x sel,
				// output strictly sorted by ProbeRow — zero per-dim-row rescans!).
				if db.rows > 256 {
					jw.declined = true
					return errColumnarNeedFallback
				}
				if dimJoinSlot < 0 && db.joinLen == 0 {
					jw.declined = true
					return errColumnarNeedFallback
				}
				dimBuildRows := jw.dimBuildRows[:0]
				dimKeysBytes := jw.dimKeysBytes[:0]
				dimKeysI64 := jw.dimKeysI64[:0]
				var keyType columnbatch.ColType
				for br := 0; br < db.rows; br++ {
					if !dimRowAllowed(db, uint32(br)) {
						continue
					}
					var dc *columnbatch.Column
					var dl int
					if dimJoinSlot >= 0 {
						dc = &jcs.dimDecoded[int(db.decodedOff)+br/columnbatch.MaxBatchRows].Cols[dimJoinSlot]
						dl = br % columnbatch.MaxBatchRows
					} else {
						dc = &jcs.dimJoinCols[int(db.joinOff)+br/columnbatch.MaxBatchRows].Cols[0]
						dl = br % columnbatch.MaxBatchRows
					}
					if dc.IsNull(dl) {
						continue
					}
					keyType = dc.Type
					switch dc.Type {
					case columnbatch.TypeBytes:
						dimKeysBytes = append(dimKeysBytes, dc.Bytes(dl))
						dimBuildRows = append(dimBuildRows, uint32(br))
					case columnbatch.TypeInt64, columnbatch.TypeDecimal:
						dimKeysI64 = append(dimKeysI64, dc.I64[dl])
						dimBuildRows = append(dimBuildRows, uint32(br))
					default:
						jw.declined = true
						return errColumnarNeedFallback
					}
				}
				jw.dimBuildRows = dimBuildRows
				jw.dimKeysBytes = dimKeysBytes
				jw.dimKeysI64 = dimKeysI64
				if len(dimBuildRows) == 0 {
					continue
				}
				var (
					pairs   []columnbatch.JoinPair
					handled bool
					ferr    error
				)
				if keyType == columnbatch.TypeBytes {
					pairs, handled, ferr = columnbatch.JoinSmallDimBytesToEncodedFact(
						factStripe, spec.FactCol, dimKeysBytes, dimBuildRows, sel, hasSel, wSc.joinPairs, &wSc.opScratch,
					)
				} else {
					pairs, handled, ferr = columnbatch.JoinSmallDimInt64ToEncodedFact(
						factStripe, spec.FactCol, dimKeysI64, dimBuildRows, sel, hasSel, wSc.joinPairs, &wSc.opScratch,
					)
				}
				if ferr != nil {
					return ferr
				}
				if !handled {
					jw.declined = true
					return errColumnarNeedFallback
				}
				wSc.joinPairs = pairs
				if blockCountOnly {
					cnt := int64(len(pairs))
					for ci := range spec.Outputs {
						jw.single[ci].count += cnt
					}
					jw.pairs += uint64(cnt)
					continue
				}
				for i := range pairs {
					matched = append(matched, pairs[i])
					matchedDim = append(matchedDim, uint32(di))
				}
				if !hasResidual {
					jw.pairs += uint64(len(pairs))
				}
			}
			jw.matched = matched
			jw.matchedDim = matchedDim
			if blockCountOnly || len(matched) == 0 {
				return nil
			}

			// Sort matched pairs by ProbeRow only if out of order, reusing worker buffers.
			decodeFactCols := factOutCols
			if hasResidual {
				decodeFactCols = factCols
			}
			if len(matched) > 1 && len(decodeFactCols) > 0 {
				sorted := true
				for i := 1; i < len(matched); i++ {
					if matched[i].ProbeRow < matched[i-1].ProbeRow {
						sorted = false
						break
					}
				}
				if !sorted {
					nM := len(matched)
					if cap(jw.sortIdx) < nM {
						jw.sortIdx = make([]int, nM)
					} else {
						jw.sortIdx = jw.sortIdx[:nM]
					}
					for i := 0; i < nM; i++ {
						jw.sortIdx[i] = i
					}
					idx := jw.sortIdx
					slices.SortFunc(idx, func(a, b int) int {
						return cmp.Compare(matched[a].ProbeRow, matched[b].ProbeRow)
					})
					if cap(jw.sortMatched) < nM {
						jw.sortMatched = make([]columnbatch.JoinPair, nM)
						jw.sortDim = make([]uint32, nM)
					} else {
						jw.sortMatched = jw.sortMatched[:nM]
						jw.sortDim = jw.sortDim[:nM]
					}
					for i, orig := range idx {
						jw.sortMatched[i] = matched[orig]
						jw.sortDim[i] = matchedDim[orig]
					}
					copy(matched, jw.sortMatched)
					copy(matchedDim, jw.sortDim)
				}
			}

			// Sparse decode optimization: when no residual preds and <=25% of rows
			// matched (e.g. status >= 500 -> ~3%), decode ONLY the matched fact rows
			// (avoiding full-block EncALP float64 conversion & chunk inflation!).
			var factBatch *columnbatch.Batch
			useSparse := !hasResidual && len(decodeFactCols) > 0 && len(matched)*4 <= blockRows
			var probeSel []uint32
			probeIdx := 0
			if useSparse {
				probeSel = jw.probeSel[:0]
				var prev uint32
				for i := range matched {
					pr := matched[i].ProbeRow
					if i == 0 || pr != prev {
						probeSel = append(probeSel, pr)
						prev = pr
					}
				}
				jw.probeSel = probeSel
				factBatch = wSc.ensureDecodeBatch()
				if derr := columnbatch.DecodeSelectedRowsInto(factBatch, factStripe, probeSel, decodeFactCols, &wSc.opScratch); derr != nil {
					return derr
				}
			}
			curChunkStart := -1
			ensureFactChunk := func(probeRow int) (int, error) {
				chunkStart := (probeRow / columnbatch.MaxBatchRows) * columnbatch.MaxBatchRows
				if chunkStart != curChunkStart {
					chunkRows := min(columnbatch.MaxBatchRows, blockRows-chunkStart)
					factBatch = wSc.ensureDecodeBatch()
					if derr := columnbatch.DecodeWideStripeChunkWithScratchInto(factBatch, factStripe, chunkStart, chunkRows, decodeFactCols, &wSc.opScratch); derr != nil {
						return 0, derr
					}
					curChunkStart = chunkStart
				}
				return probeRow - curChunkStart, nil
			}
			factValCol := func(colIdx int, probeRow int) (*columnbatch.Column, int, error) {
				if useSparse {
					prU32 := uint32(probeRow)
					for probeIdx < len(probeSel) && probeSel[probeIdx] < prU32 {
						probeIdx++
					}
					return &factBatch.Cols[joinColPos(decodeFactCols, colIdx)], probeIdx, nil
				}
				local, derr := ensureFactChunk(probeRow)
				if derr != nil {
					return nil, 0, derr
				}
				return &factBatch.Cols[joinColPos(decodeFactCols, colIdx)], local, nil
			}

			for i := range matched {
				pair := matched[i]
				db := &dimBlocks[matchedDim[i]]
				pr := int(pair.ProbeRow)
				br := int(pair.BuildRow)

				if hasResidual {
					local, derr := ensureFactChunk(pr)
					if derr != nil {
						return derr
					}
					if !evalResidualRow(factBatch, local, factCols, residual) {
						continue
					}
					jw.pairs++
				}

				if !isAgg {
					base := len(jw.projVals)
					need := base + nOut
					if cap(jw.projVals) < need {
						grown := make([]columnarGroupKeyVal, need, max(cap(jw.projVals)*2, need))
						copy(grown, jw.projVals)
						jw.projVals = grown
					} else {
						jw.projVals = jw.projVals[:need]
					}
					rowVals := jw.projVals[base:need]
					for ci := range spec.Outputs {
						o := &spec.Outputs[ci]
						var col *columnbatch.Column
						var local int
						var derr error
						if o.Side == 1 {
							col, local = dimValCol(db, o.Col, br)
						} else {
							col, local, derr = factValCol(o.Col, pr)
							if derr != nil {
								return derr
							}
						}
						kv, ok := cloneJoinKeyVal(col, local, &jw.arena)
						if !ok {
							jw.declined = true
							return errColumnarNeedFallback
						}
						rowVals[ci] = kv
					}
					continue
				}

				var aggs []columnarAggState
				if spec.Grouped {
					var gCol *columnbatch.Column
					var gLocal int
					var derr error
					if spec.GroupSide == 1 {
						gCol, gLocal = dimValCol(db, spec.GroupCol, br)
					} else {
						gCol, gLocal, derr = factValCol(spec.GroupCol, pr)
						if derr != nil {
							return derr
						}
					}
					kv, ok := cloneJoinKeyVal(gCol, gLocal, &jw.arena)
					if !ok {
						jw.declined = true
						return errColumnarNeedFallback
					}
					h := hashJoinKeyVal(kv, jw.arena)
					gIdx, _ := joinFindOrInsertGroup(&jw.groups, &jw.groupAggs, &jw.groupTab, jw.arena, kv, h, spec.Outputs)
					aggs = jw.groupAggs[jw.groups[gIdx].aggStart:]
				} else {
					aggs = jw.single
				}

				for ci := range spec.Outputs {
					o := &spec.Outputs[ci]
					if o.Kind == JoinOutputGroupKey {
						continue
					}
					if o.Kind == JoinOutputCountStar {
						aggs[ci].count++
						continue
					}
					var col *columnbatch.Column
					var local int
					var derr error
					if o.Side == 1 {
						col, local = dimValCol(db, o.Col, br)
					} else {
						col, local, derr = factValCol(o.Col, pr)
						if derr != nil {
							return derr
						}
					}
					if !accumulateJoinRowAgg(&aggs[ci], o.Kind, col, local) {
						jw.declined = true
						return errColumnarNeedFallback
					}
				}
			}
			return nil
		})
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return Cursor{}, false, nil
	}
	if scanErr != nil {
		return Cursor{}, true, scanErr
	}

	// Merge worker states into final output rows.
	var totalPairs uint64
	for w := 0; w < workers; w++ {
		jw := &cScs[w].join
		if jw.declined {
			return Cursor{}, false, nil
		}
		totalPairs += jw.pairs
	}

	r := &e.Result
	if cap(jcs.headers) < nOut {
		jcs.headers = make([]string, nOut)
	} else {
		jcs.headers = jcs.headers[:nOut]
	}
	headers := jcs.headers
	for i := range spec.Outputs {
		headers[i] = spec.Outputs[i].Header
	}
	var rows [][]Cell
	if !isAgg {
		totalRows := 0
		for w := 0; w < workers; w++ {
			totalRows += len(cScs[w].join.projVals) / nOut
		}
		if cap(jcs.rowCells) < totalRows*nOut {
			jcs.rowCells = make([]Cell, totalRows*nOut)
		} else {
			jcs.rowCells = jcs.rowCells[:totalRows*nOut]
		}
		if cap(jcs.rowSlices) < totalRows {
			jcs.rowSlices = make([][]Cell, totalRows)
		} else {
			jcs.rowSlices = jcs.rowSlices[:totalRows]
		}
		outIdx := 0
		for w := 0; w < workers; w++ {
			jw := &cScs[w].join
			for base := 0; base < len(jw.projVals); base += nOut {
				row := jcs.rowCells[outIdx*nOut : (outIdx+1)*nOut]
				for ci := 0; ci < nOut; ci++ {
					row[ci] = columnarGroupKeyCell(&jw.projVals[base+ci], jw.arena, r)
				}
				jcs.rowSlices[outIdx] = row
				outIdx++
			}
		}
		rows = jcs.rowSlices[:outIdx]
	} else if !spec.Grouped {
		if cap(jcs.mergedAggs) < nOut {
			jcs.mergedAggs = make([]columnarAggState, nOut)
		} else {
			jcs.mergedAggs = jcs.mergedAggs[:nOut]
		}
		merged := jcs.mergedAggs
		for i := range spec.Outputs {
			merged[i].reset(joinAggKindToQuery(spec.Outputs[i].Kind))
		}
		for w := 0; w < workers; w++ {
			jw := &cScs[w].join
			for i := range spec.Outputs {
				if !mergeColumnarAggState(&merged[i], &jw.single[i]) {
					return Cursor{}, false, nil
				}
			}
		}
		if cap(jcs.rowCells) < nOut {
			jcs.rowCells = make([]Cell, nOut)
		} else {
			jcs.rowCells = jcs.rowCells[:nOut]
		}
		if cap(jcs.rowSlices) < 1 {
			jcs.rowSlices = make([][]Cell, 1)
		} else {
			jcs.rowSlices = jcs.rowSlices[:1]
		}
		row := jcs.rowCells[:nOut]
		for i := range spec.Outputs {
			cell, err := finalizeColumnarAggCell(&merged[i], &e.Workspace, r)
			if err != nil {
				return Cursor{}, true, err
			}
			row[i] = cell
		}
		jcs.rowSlices[0] = row
		rows = jcs.rowSlices[:1]
	} else {
		jcs.mergedGroups = jcs.mergedGroups[:0]
		jcs.mergedAggs = jcs.mergedAggs[:0]
		jcs.mergedArena = jcs.mergedArena[:0]
		if len(jcs.mergedTab) > 0 {
			clear(jcs.mergedTab)
		}
		for w := 0; w < workers; w++ {
			jw := &cScs[w].join
			for gi := range jw.groups {
				ge := &jw.groups[gi]
				kv := ge.key
				if !kv.isNull && kv.typ == columnbatch.TypeBytes {
					off := len(jcs.mergedArena)
					jcs.mergedArena = append(jcs.mergedArena, jw.arena[kv.strOff:kv.strOff+kv.strLen]...)
					kv.strOff = off
				}
				h := hashJoinKeyVal(kv, jcs.mergedArena)
				found, inserted := joinFindOrInsertGroup(
					&jcs.mergedGroups, &jcs.mergedAggs, &jcs.mergedTab,
					jcs.mergedArena, kv, h, spec.Outputs,
				)
				dstAggs := jcs.mergedAggs[jcs.mergedGroups[found].aggStart:]
				srcAggs := jw.groupAggs[ge.aggStart : ge.aggStart+nOut]
				if inserted {
					copy(dstAggs, srcAggs)
				} else {
					for i := range spec.Outputs {
						if spec.Outputs[i].Kind == JoinOutputGroupKey {
							continue
						}
						if !mergeColumnarAggState(&dstAggs[i], &srcAggs[i]) {
							return Cursor{}, false, nil
						}
					}
				}
			}
		}
		nG := len(jcs.mergedGroups)
		if cap(jcs.rowCells) < nG*nOut {
			jcs.rowCells = make([]Cell, nG*nOut)
		} else {
			jcs.rowCells = jcs.rowCells[:nG*nOut]
		}
		if cap(jcs.rowSlices) < nG {
			jcs.rowSlices = make([][]Cell, nG)
		} else {
			jcs.rowSlices = jcs.rowSlices[:nG]
		}
		for gi := 0; gi < nG; gi++ {
			ge := &jcs.mergedGroups[gi]
			row := jcs.rowCells[gi*nOut : (gi+1)*nOut]
			srcAggs := jcs.mergedAggs[ge.aggStart:]
			for i := range spec.Outputs {
				if spec.Outputs[i].Kind == JoinOutputGroupKey {
					row[i] = columnarGroupKeyCell(&ge.key, jcs.mergedArena, r)
				} else {
					cell, err := finalizeColumnarAggCell(&srcAggs[i], &e.Workspace, r)
					if err != nil {
						return Cursor{}, true, err
					}
					row[i] = cell
				}
			}
			jcs.rowSlices[gi] = row
		}
		rows = jcs.rowSlices[:nG]
	}

	// Apply ORDER BY, OFFSET, LIMIT.
	if len(spec.Order) > 0 && len(rows) > 1 {
		slices.SortFunc(rows, func(a, b []Cell) int {
			for _, ord := range spec.Order {
				if ord.OutCol < 0 || ord.OutCol >= nOut {
					continue
				}
				if c := compareResultCells(a[ord.OutCol], b[ord.OutCol], ord.Desc); c != 0 {
					return c
				}
			}
			return 0
		})
	}
	if spec.Offset > 0 {
		if spec.Offset >= len(rows) {
			rows = nil
		} else {
			rows = rows[spec.Offset:]
		}
	}
	if spec.HasLimit && spec.Limit >= 0 && spec.Limit < len(rows) {
		rows = rows[:spec.Limit]
	}

	// Populate e.Result.
	if cap(r.Columns) < nOut {
		r.Columns = make([]ResultColumn, nOut)
	} else {
		r.Columns = r.Columns[:nOut]
	}
	for ci := 0; ci < nOut; ci++ {
		r.Columns[ci].Header = headers[ci]
		if cap(r.Columns[ci].Cells) < len(rows) {
			r.Columns[ci].Cells = make([]Cell, len(rows))
		} else {
			r.Columns[ci].Cells = r.Columns[ci].Cells[:len(rows)]
		}
		for ri := range rows {
			r.Columns[ci].Cells[ri] = rows[ri][ci]
		}
	}
	r.RowCount = len(rows)

	sc.compressedStats = cs
	e.Stats = ExecStats{
		Workers:            workers,
		RowsTotal:          cs.RowsTotal,
		RowsScanned:        cs.RowsScanned,
		DataSkippedStripes: uint64(cs.BlocksSkippedMinMax + cs.BlocksSkippedVTT1),
		DataSkippedRows:    cs.RowsSkipped,
		ColumnarScan:       true,
		JoinPairs:          totalPairs,
		JoinBuilds:         len(dimBlocks),
		JoinProbes:         cs.RowsScanned,
	}
	cur, err := NewResultCursor(r)
	return cur, true, err
}

func finalizeEmptyJoinResult(e *Exec, sc *fileColumnarScratch, spec CompressedJoinSpec, isAgg bool) (Cursor, bool, error) {
	r := &e.Result
	nOut := len(spec.Outputs)
	if cap(r.Columns) < nOut {
		r.Columns = make([]ResultColumn, nOut)
	} else {
		r.Columns = r.Columns[:nOut]
	}
	outRows := 0
	if isAgg && !spec.Grouped && spec.Offset == 0 && (!spec.HasLimit || spec.Limit > 0) {
		outRows = 1
	}
	for ci := 0; ci < nOut; ci++ {
		r.Columns[ci].Header = spec.Outputs[ci].Header
		if cap(r.Columns[ci].Cells) < outRows {
			r.Columns[ci].Cells = make([]Cell, outRows)
		} else {
			r.Columns[ci].Cells = r.Columns[ci].Cells[:outRows]
		}
		if outRows == 1 {
			if spec.Outputs[ci].Kind == JoinOutputCountStar || spec.Outputs[ci].Kind == JoinOutputCountCol {
				r.Columns[ci].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: 0}
			} else {
				r.Columns[ci].Cells[0] = nullCell()
			}
		}
	}
	r.RowCount = outRows
	sc.compressedStats = CompressedExecStats{}
	e.Stats = ExecStats{Workers: 1, ColumnarScan: true}
	cur, err := NewResultCursor(r)
	return cur, true, err
}
