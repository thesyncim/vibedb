package query

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

type tbGroupKey struct {
	bucket     int64
	bucketNull bool
	groupNull  bool
	groupI64   int64
	groupOff   uint32
	groupLen   uint32
	hash       uint64
}

type tbScanCtx struct {
	e      *Exec
	ms     *tbMergeScratch
	cScs   []*CompressedExecScratch
	p      tbAggPlan
	nAggs  int
	direct bool
}

type tbMergeScratch struct {
	keys       []tbGroupKey
	aggs       []columnbatch.TimeBucketAggState
	tab        []uint32
	arena      []byte
	preds      []CompressedPredicate
	predArenas compressedPredArenas
	aggSpecs   []columnbatch.TimeBucketAggSpec
	outSlot    []int
	singleSnap [1]*durable.Snapshot
	scanCtx    tbScanCtx
	groupScale int8
}

// CompressedTimeBucketAgg computes GROUP BY floor(tsCol / bucketWidth) COUNT(*)
// directly over EncDoD mini-blocks via AggregateEncodedTimeBuckets (O(1) per
// 64-row mini-block when all timestamps map to one bucket!).
func CompressedTimeBucketAgg(
	snap *durable.Snapshot,
	tsCol int,
	bucketWidth int64,
	preds []CompressedPredicate,
	sc *CompressedExecScratch,
	dst []columnbatch.TimeBucketCount,
) ([]columnbatch.TimeBucketCount, CompressedExecStats, error) {
	dst = dst[:0]
	var stats CompressedExecStats
	if snap == nil {
		return dst, stats, durable.ErrClosed
	}
	if bucketWidth <= 0 {
		return dst, stats, columnbatch.ErrInvalidBatch
	}
	if sc == nil {
		sc = &CompressedExecScratch{}
		defer sc.Release()
	}

	err := snap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
		stripe, skip, merr := recordAndMaterializeBlock(&stats, sc, v, preds)
		if merr != nil || skip {
			return merr
		}
		if merr := openStripeOnce(sc, stripe); merr != nil {
			return merr
		}
		defer sc.releaseStripe()
		vs := &sc.verified
		sel, hasSel, residual, _, merr := evalStripePreds(vs, v.Rows(), preds, sc)
		if merr != nil {
			return merr
		}
		if len(residual) > 0 {
			return fmt.Errorf("vibedb: compressed time bucket agg residual unsupported")
		}
		if hasSel && len(sel) == 0 {
			return nil
		}
		if !hasSel {
			bkts, ok, merr := columnbatch.AggregateEncodedTimeBuckets(stripe, tsCol, bucketWidth, sc.timeBuckets, &sc.opScratch)
			if merr != nil {
				return merr
			}
			if !ok {
				if len(preds) == 0 {
					return fmt.Errorf("vibedb: time bucket agg declined column %d", tsCol)
				}
				return nil
			}
			sc.timeBuckets = bkts
			dst = mergeTimeBuckets(dst, bkts)
			stats.RowsMatched += uint64(v.Rows())
			return nil
		}
		batch := sc.ensureDecodeBatch()
		var singleCol [1]int
		singleCol[0] = tsCol
		si := 0
		decodedChunk := false
		for si < len(sel) {
			chunkStart := (int(sel[si]) / columnbatch.MaxBatchRows) * columnbatch.MaxBatchRows
			chunkEnd := min(chunkStart+columnbatch.MaxBatchRows, v.Rows())
			if merr := vs.DecodeWideChunkWithScratchInto(batch, chunkStart, chunkEnd-chunkStart, singleCol[:], &sc.opScratch); merr != nil {
				return merr
			}
			if !decodedChunk {
				decodedChunk = true
				stats.FullColumnsDecoded++
			}
			col := &batch.Cols[0]
			for si < len(sel) && int(sel[si]) < chunkEnd {
				lr := int(sel[si]) - chunkStart
				if !col.IsNull(lr) {
					b := floorDivBucket(col.I64[lr], bucketWidth)
					dst = addSingleBucket(dst, b, 1)
					stats.RowsMatched++
				}
				si++
			}
		}
		return nil
	})
	if err == nil {
		slices.SortFunc(dst, func(a, b columnbatch.TimeBucketCount) int {
			return cmp.Compare(a.Bucket, b.Bucket)
		})
	}
	return dst, stats, err
}

func floorDivBucket(a, b int64) int64 {
	q := a / b
	r := a % b
	if r != 0 && (r < 0) != (b < 0) {
		q--
	}
	return q
}

func addSingleBucket(dst []columnbatch.TimeBucketCount, bucket int64, delta uint64) []columnbatch.TimeBucketCount {
	for i := range dst {
		if dst[i].Bucket == bucket {
			dst[i].Count += delta
			return dst
		}
	}
	return append(dst, columnbatch.TimeBucketCount{Bucket: bucket, Count: delta})
}

func mergeTimeBuckets(dst, src []columnbatch.TimeBucketCount) []columnbatch.TimeBucketCount {
	for i := range src {
		dst = addSingleBucket(dst, src[i].Bucket, src[i].Count)
	}
	return dst
}

// matchTimeBucketExpr recognizes (col / constPositive) * constPositive,
// constPositive * (col / constPositive), and col / constPositive over a single
// top-level integer column path. Uses exact SQL truncation-toward-zero semantics.
func matchTimeBucketExpr(expr *sqlast.ScalarExpr) (colName string, width int64, multiplyBack bool, ok bool) {
	if expr == nil || expr.Kind != sqlast.ScalarBinary {
		return "", 0, false, false
	}
	parsePosInt := func(e *sqlast.ScalarExpr) (int64, bool) {
		if e == nil || e.Kind != sqlast.ScalarLiteral || e.Value.Kind != sqlast.OperandNumber {
			return 0, false
		}
		v, err := strconv.ParseInt(e.Value.Text, 10, 64)
		if err != nil || v <= 0 {
			return 0, false
		}
		return v, true
	}
	parseDiv := func(e *sqlast.ScalarExpr) (string, int64, bool) {
		if e == nil || e.Kind != sqlast.ScalarBinary || e.Op != sqlast.ScalarDivide {
			return "", 0, false
		}
		if e.Left == nil || e.Left.Kind != sqlast.ScalarPath || e.Left.Path == nil || len(e.Left.Path.Segments) != 1 {
			return "", 0, false
		}
		if e.Left.Path.Segments[0].Key == "" {
			return "", 0, false
		}
		w, wok := parsePosInt(e.Right)
		if !wok {
			return "", 0, false
		}
		return e.Left.Path.Segments[0].Key, w, true
	}
	if expr.Op == sqlast.ScalarDivide {
		cn, w, ok := parseDiv(expr)
		return cn, w, false, ok
	}
	if expr.Op == sqlast.ScalarMultiply {
		if mw, mok := parsePosInt(expr.Right); mok {
			if cn, dw, dok := parseDiv(expr.Left); dok && dw == mw {
				return cn, dw, true, true
			}
		}
		if mw, mok := parsePosInt(expr.Left); mok {
			if cn, dw, dok := parseDiv(expr.Right); dok && dw == mw {
				return cn, dw, true, true
			}
		}
	}
	return "", 0, false, false
}

func (k *tbGroupKey) computeHash(groupBytes []byte, isBytes bool) uint64 {
	var h uint64
	if k.bucketNull {
		h = 0x9e3779b97f4a7c15
	} else {
		h = uint64(k.bucket) * 0x9e3779b97f4a7c15
	}
	var g uint64
	if k.groupNull {
		g = 0xbf58476d1ce4e5b9
	} else if isBytes {
		g = columnbatch.CanonicalHash64(groupBytes)
	} else {
		g = uint64(k.groupI64) * 0x517cc1b727220a95
	}
	h ^= g
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	return h
}

func (a *tbGroupKey) equalBytes(b *tbGroupKey, arena, groupBytes []byte, isBytes bool) bool {
	if a.bucketNull != b.bucketNull || a.groupNull != b.groupNull {
		return false
	}
	if !a.bucketNull && a.bucket != b.bucket {
		return false
	}
	if a.groupNull {
		return true
	}
	if isBytes {
		return bytes.Equal(arena[a.groupOff:a.groupOff+a.groupLen], groupBytes)
	}
	return a.groupI64 == b.groupI64
}

func mergeTBAggState(dst, src *columnbatch.TimeBucketAggState, op columnbatch.TimeBucketAggOp) bool {
	if src.Overflow {
		return false
	}
	if src.Count == 0 {
		return true
	}
	if op == columnbatch.TimeBucketAggCountStar || op == columnbatch.TimeBucketAggCountCol {
		dst.Count += src.Count
		return true
	}
	if dst.Count == 0 {
		*dst = *src
		return true
	}
	if dst.ColType != src.ColType {
		return false
	}
	switch src.ColType {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		switch op {
		case columnbatch.TimeBucketAggSum, columnbatch.TimeBucketAggAvg:
			sum, ok := checkedAddInt64(dst.SumI64, src.SumI64)
			if !ok {
				return false
			}
			dst.SumI64 = sum
			dst.Count += src.Count
			return true
		case columnbatch.TimeBucketAggMin, columnbatch.TimeBucketAggMax:
			mergeExtremeI64(&dst.HasExtreme, &dst.MinI64, &dst.MaxI64, src.MinI64, src.MaxI64)
			dst.Count += src.Count
			return true
		}
	case columnbatch.TypeFloat64:
		switch op {
		case columnbatch.TimeBucketAggSum, columnbatch.TimeBucketAggAvg:
			sum, ok := checkedAddFloat64(dst.SumF64, src.SumF64)
			if !ok {
				return false
			}
			dst.SumF64 = sum
			dst.Count += src.Count
			return true
		case columnbatch.TimeBucketAggMin, columnbatch.TimeBucketAggMax:
			mergeExtremeF64(&dst.HasExtreme, &dst.MinF64, &dst.MaxF64, src.MinF64, src.MaxF64)
			dst.Count += src.Count
			return true
		}
	}
	return false
}

func (ms *tbMergeScratch) reset() {
	ms.keys = ms.keys[:0]
	ms.aggs = ms.aggs[:0]
	ms.arena = ms.arena[:0]
	if len(ms.tab) > 0 {
		clear(ms.tab)
	}
}

func (ms *tbMergeScratch) findOrInsert(k tbGroupKey, groupBytes []byte, isBytes bool, nSpecs int) (idx int, inserted bool) {
	keys := ms.keys
	slot, existing := probeOpenTable(&ms.tab, len(keys), 64, k.hash,
		func(i int) uint64 { return keys[i].hash },
		func(i int) bool {
			return keys[i].hash == k.hash && keys[i].equalBytes(&k, ms.arena, groupBytes, isBytes)
		},
	)
	if existing >= 0 {
		return existing, false
	}
	if isBytes && !k.groupNull {
		k.groupOff = uint32(len(ms.arena))
		k.groupLen = uint32(len(groupBytes))
		ms.arena = append(ms.arena, groupBytes...)
	}
	idx = len(keys)
	ms.keys = append(keys, k)
	ms.aggs = resize(ms.aggs, len(ms.aggs)+nSpecs)
	ms.tab[slot] = uint32(idx + 1)
	return idx, true
}

// tryRunMultiColumnarTimeBucketInto executes SQL queries of the form
//
//	SELECT (ts / N) * N[, groupCol], agg(...)
//	FROM columnar_table
//	WHERE <conjunctive predicates>
//	GROUP BY 1[, 2]
//	[HAVING ...] [ORDER BY ...] [LIMIT ...] [OFFSET ...]
//
// directly on compressed wide "VCSD" blocks in parallel:
//   - Prunes blocks via WSK1 min/max + VTT1 Binary-Fuse3.
//   - Evaluates WHERE predicates directly on compressed stripes.
//   - Aggregates (bucket, dictCode) directly on EncDoD 64-row mini-blocks
//     (skipping decode whenever minVal/N == maxVal/N) and EncDict/EncRLE/EncConst
//     integer codes, remapping codes to canonical strings once per distinct group.
//
// Returns handled=false to fall back cleanly to runExtAggIntoFrame for any
// unsupported expression, encoding, or predicate shape.
type tbAggPlan struct {
	schema           *ColumnarSchema
	tsCol            int
	groupCol         int
	bucketKeyIdx     int
	plainGroupKeyIdx int
	bucketWidth      int64
	multiplyBack     bool
	isGroupBytes     bool
	alwaysFalse      bool
}

func (s *Statement) planTimeBucketAgg(src Source, args []any, ms *tbMergeScratch) (tbAggPlan, bool) {
	var schema *ColumnarSchema
	switch src.kind {
	case sourceMultiFileColumnar:
		if mp := (*multiFileColumnarPayload)(src.payload); mp != nil {
			schema = mp.schema
		}
	case sourceFileColumnar:
		if src.file != nil {
			schema = (*ColumnarSchema)(src.payload)
		}
	}
	if schema == nil {
		return tbAggPlan{}, false
	}
	tree, ext := s.tree, s.extAgg
	if len(tree.From) != 1 || tree.From[0].Kind != sqlast.RelationTable || tree.Distinct {
		return tbAggPlan{}, false
	}
	groupScalars := tree.GroupByScalarExprs()
	if len(groupScalars) != 1 || len(tree.GroupBy) > 1 {
		return tbAggPlan{}, false
	}
	tsName, bucketWidth, multiplyBack, ok := matchTimeBucketExpr(groupScalars[0])
	if !ok || bucketWidth <= 0 {
		return tbAggPlan{}, false
	}
	tsCol := schema.IndexOf(tsName)
	if tsCol < 0 || schema.TypeAt(tsCol) != columnbatch.TypeInt64 {
		return tbAggPlan{}, false
	}
	p := tbAggPlan{
		schema: schema, tsCol: tsCol, groupCol: -1,
		bucketKeyIdx: 0, plainGroupKeyIdx: -1,
		bucketWidth: bucketWidth, multiplyBack: multiplyBack,
	}
	if len(tree.GroupBy) == 1 {
		gp := tree.GroupBy[0]
		if gp == nil || len(gp.Segments) != 1 || gp.Segments[0].Key == "" {
			return tbAggPlan{}, false
		}
		p.groupCol = schema.IndexOf(gp.Segments[0].Key)
		if p.groupCol < 0 {
			return tbAggPlan{}, false
		}
		gt := schema.TypeAt(p.groupCol)
		if gt != columnbatch.TypeBytes && gt != columnbatch.TypeInt64 && gt != columnbatch.TypeDecimal {
			return tbAggPlan{}, false
		}
		p.plainGroupKeyIdx, p.bucketKeyIdx = 0, 1
		p.isGroupBytes = gt == columnbatch.TypeBytes
	}
	var hasUnhandled bool
	ms.preds, hasUnhandled, p.alwaysFalse = ms.extractASTCompressedPreds(tree.Where, schema, args)
	if hasUnhandled {
		return tbAggPlan{}, false
	}
	// Build aggregate specs from ext.specs (supporting visible and hidden HAVING specs).
	ms.aggSpecs = ms.aggSpecs[:0]
	ms.outSlot = ms.outSlot[:0]
	for i := range ext.specs {
		sp := &ext.specs[i]
		if sp.isGroupKey {
			if sp.groupKeyIdx != p.bucketKeyIdx && sp.groupKeyIdx != p.plainGroupKeyIdx {
				return tbAggPlan{}, false
			}
			ms.outSlot = append(ms.outSlot, -1)
			continue
		}
		if sp.distinct || sp.filterCol >= 0 || len(sp.orderCols) > 0 || sp.subscript != 0 {
			return tbAggPlan{}, false
		}
		var op columnbatch.TimeBucketAggOp
		colIdx := -1
		if sp.agg == sqlast.AggCount && sp.inputCol < 0 {
			op = columnbatch.TimeBucketAggCountStar
		} else {
			if sp.inputCol < 0 || ext.input == nil || ext.input.tree == nil || sp.inputCol >= len(ext.input.tree.Columns) {
				return tbAggPlan{}, false
			}
			path := ext.input.tree.Columns[sp.inputCol].Path
			if path == nil || len(path.Segments) != 1 || path.Segments[0].Key == "" {
				return tbAggPlan{}, false
			}
			colIdx = schema.IndexOf(path.Segments[0].Key)
			if colIdx < 0 {
				return tbAggPlan{}, false
			}
			ct := schema.TypeAt(colIdx)
			switch sp.agg {
			case sqlast.AggCount:
				op = columnbatch.TimeBucketAggCountCol
			case sqlast.AggSum:
				if ct != columnbatch.TypeInt64 && ct != columnbatch.TypeFloat64 {
					return tbAggPlan{}, false
				}
				op = columnbatch.TimeBucketAggSum
			case sqlast.AggAvg:
				// Decline non-float AVG so exact PostgreSQL numeric display scale is preserved.
				if ct != columnbatch.TypeFloat64 {
					return tbAggPlan{}, false
				}
				op = columnbatch.TimeBucketAggAvg
			case sqlast.AggMin, sqlast.AggMax:
				if ct != columnbatch.TypeInt64 && ct != columnbatch.TypeFloat64 && ct != columnbatch.TypeDecimal {
					return tbAggPlan{}, false
				}
				op = columnbatch.TimeBucketAggMin
				if sp.agg == sqlast.AggMax {
					op = columnbatch.TimeBucketAggMax
				}
			default:
				return tbAggPlan{}, false
			}
		}
		ms.outSlot = append(ms.outSlot, len(ms.aggSpecs))
		ms.aggSpecs = append(ms.aggSpecs, columnbatch.TimeBucketAggSpec{Col: colIdx, Op: op})
	}
	return p, true
}

func (ms *tbMergeScratch) mergeGroup(mk tbGroupKey, groupBytes []byte, srcAggs []columnbatch.TimeBucketAggState, isGroupBytes bool, aggSpecs []columnbatch.TimeBucketAggSpec) bool {
	nAggs := len(aggSpecs)
	mk.hash = mk.computeHash(groupBytes, isGroupBytes)
	gi, inserted := ms.findOrInsert(mk, groupBytes, isGroupBytes, nAggs)
	dstAggs := ms.aggs[gi*nAggs : (gi+1)*nAggs]
	if inserted {
		copy(dstAggs, srcAggs)
		return true
	}
	for ai := range nAggs {
		if !mergeTBAggState(&dstAggs[ai], &srcAggs[ai], aggSpecs[ai].Op) {
			return false
		}
	}
	return true
}

func tbExtremeCell(st *columnbatch.TimeBucketAggState, val int64, fval float64, valArena *[]byte) Cell {
	if !st.HasExtreme {
		return NullCell()
	}
	if st.ColType == columnbatch.TypeFloat64 {
		return Cell{kind: TypeNumber, word: math.Float64bits(fval)}
	}
	if st.ColType == columnbatch.TypeDecimal && st.Scale != 0 {
		start := len(*valArena)
		*valArena = appendScaledInt64(*valArena, val, int(st.Scale))
		return Cell{kind: TypeNumber, flag: cellNumberRaw, raw: (*valArena)[start:len(*valArena):len(*valArena)]}
	}
	return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(val)}
}

func (s *Statement) finalizeTimeBucketGroups(
	e *Exec,
	p tbAggPlan,
	ms *tbMergeScratch,
	groupScale int8,
	args []any,
	frame *statementFrame,
	rootIntermediate bool,
	resRows int,
	resBytes int64,
) error {
	ext := s.extAgg
	aggSpecs := ms.aggSpecs
	nAggs := len(aggSpecs)
	numSpecs := len(ext.specs)
	numGroups := len(ms.keys)
	ext.finalCells = resetSliceCap(ext.finalCells, numGroups*numSpecs)
	ext.surviving = ext.surviving[:0]
	ext.valArena = ext.valArena[:0]
	if p.isGroupBytes && len(ms.arena) > 0 {
		ext.valArena = append(ext.valArena, ms.arena...)
	}
	for g := range numGroups {
		mk := &ms.keys[g]
		row := ext.finalCells[g*numSpecs : (g+1)*numSpecs]
		srcAggs := ms.aggs[g*nAggs:]
		for i := range numSpecs {
			sp := &ext.specs[i]
			if sp.isGroupKey {
				if sp.groupKeyIdx == p.bucketKeyIdx {
					if mk.bucketNull {
						row[i] = NullCell()
					} else {
						row[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(mk.bucket)}
					}
				} else if mk.groupNull {
					row[i] = NullCell()
				} else if p.isGroupBytes {
					row[i] = Cell{kind: TypeString, text: byteview.String(ext.valArena[mk.groupOff : mk.groupOff+mk.groupLen])}
				} else if groupScale != 0 {
					start := len(ext.valArena)
					ext.valArena = appendScaledInt64(ext.valArena, mk.groupI64, int(groupScale))
					row[i] = Cell{kind: TypeNumber, flag: cellNumberRaw, raw: ext.valArena[start:len(ext.valArena):len(ext.valArena)]}
				} else {
					row[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(mk.groupI64)}
				}
				continue
			}
			ai := ms.outSlot[i]
			st := &srcAggs[ai]
			switch aggSpecs[ai].Op {
			case columnbatch.TimeBucketAggCountStar, columnbatch.TimeBucketAggCountCol:
				row[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.Count)}
			case columnbatch.TimeBucketAggSum:
				if st.Count == 0 {
					row[i] = NullCell()
				} else if st.ColType == columnbatch.TypeFloat64 {
					row[i] = Cell{kind: TypeNumber, word: math.Float64bits(st.SumF64)}
				} else {
					row[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.SumI64)}
				}
			case columnbatch.TimeBucketAggAvg:
				if st.Count == 0 {
					row[i] = NullCell()
				} else {
					row[i] = Cell{kind: TypeNumber, word: math.Float64bits(st.SumF64 / float64(st.Count))}
				}
			case columnbatch.TimeBucketAggMin:
				row[i] = tbExtremeCell(st, st.MinI64, st.MinF64, &ext.valArena)
			case columnbatch.TimeBucketAggMax:
				row[i] = tbExtremeCell(st, st.MaxI64, st.MaxF64, &ext.valArena)
			}
		}
		if ext.having == nil || ext.evalHaving(ext.having, row, args) == triTrue {
			ext.surviving = append(ext.surviving, int32(g))
		}
	}
	return ext.finalizeSurvivingGroups(e, &frame.intermediate, args, e.Options.Cancel, rootIntermediate, resRows, resBytes, numSpecs)
}

// releaseInputs detaches arguments and snapshots after all workers return,
// including when planning or evaluation declines the compressed path.
func (ms *tbMergeScratch) releaseInputs() {
	ms.singleSnap[0] = nil
	ms.scanCtx = tbScanCtx{}
	clear(ms.preds)
	ms.preds = ms.preds[:0]
	clear(ms.predArenas.bytesIn)
	ms.predArenas.bytesIn = ms.predArenas.bytesIn[:0]
	ms.predArenas.i64In = ms.predArenas.i64In[:0]
}

func evalTimeBucketBlock(ctxAny any, wIdx int, _ int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	ctx := ctxAny.(*tbScanCtx)
	wSc := ctx.cScs[wIdx]
	if len(residual) > 0 {
		wSc.tbDeclined = true
		return errColumnarNeedFallback
	}
	if err := ctx.e.Workspace.cancel.err(); err != nil {
		return err
	}
	aggSpecs := ctx.ms.aggSpecs
	handled, err := columnbatch.AggregateEncodedTimeBucketDict(
		vs.SourceBytes(), ctx.p.tsCol, ctx.p.bucketWidth, ctx.p.multiplyBack, ctx.p.groupCol, aggSpecs,
		sel, hasSel, &wSc.tbResult, &wSc.opScratch,
	)
	if err != nil {
		return err
	}
	if !handled {
		wSc.tbDeclined = true
		return errColumnarNeedFallback
	}
	res := &wSc.tbResult
	wms := &wSc.tbScratch
	if ctx.direct {
		wms = ctx.ms
	}
	if res.HasGroupCol && res.GroupScale != 0 {
		wms.groupScale = res.GroupScale
	}
	nAggs := ctx.nAggs
	isGroupBytes := ctx.p.isGroupBytes
	hasGroup := ctx.p.groupCol >= 0
	for ki := range res.Keys {
		rk := &res.Keys[ki]
		mk := tbGroupKey{bucket: rk.Bucket, bucketNull: rk.BucketNull, groupNull: rk.GroupNull}
		var groupBytes []byte
		if hasGroup && !rk.GroupNull {
			if isGroupBytes {
				c := rk.GroupCode
				bo, bl := res.GroupBytesOff[c], res.GroupBytesLen[c]
				groupBytes = res.GroupArena[bo : bo+bl]
			} else {
				mk.groupI64 = res.GroupI64[rk.GroupCode]
			}
		}
		if !wms.mergeGroup(mk, groupBytes, res.Aggs[ki*nAggs:(ki+1)*nAggs], isGroupBytes, aggSpecs) {
			wSc.tbDeclined = true
			return errColumnarNeedFallback
		}
	}
	return nil
}

func (s *Statement) tryRunMultiColumnarTimeBucketInto(
	e *Exec,
	src Source,
	args []any,
	frame *statementFrame,
	rootIntermediate bool,
	resRows int,
	resBytes int64,
) (bool, error) {
	if s == nil || s.extAgg == nil || s.tree == nil || e == nil {
		return false, nil
	}
	sc := e.file.ensureColumnar()
	ms := &sc.cSc.tbScratch
	defer ms.releaseInputs()
	p, ok := s.planTimeBucketAgg(src, args, ms)
	if !ok {
		return false, nil
	}
	aggSpecs := ms.aggSpecs
	nAggs := len(aggSpecs)

	var snaps []*durable.Snapshot
	if src.kind == sourceMultiFileColumnar {
		snaps = (*multiFileColumnarPayload)(src.payload).snaps
	} else {
		ms.singleSnap[0] = src.file
		snaps = ms.singleSnap[:]
	}
	totalRows, nonEmpty := countNonEmptySnaps(snaps)

	var cs CompressedExecStats
	ms.reset()
	ms.groupScale = 0
	groupScale := int8(0)
	usedWorkers := 1
	if !p.alwaysFalse && nonEmpty > 0 {
		nOpt, nerr := normalizeFileOptions(e.Options)
		if nerr != nil {
			return true, nerr
		}
		workers := columnarWorkerCount(nOpt.workers, len(snaps))
		if nOpt.workers > 1 && len(snaps) == 1 {
			workers = nOpt.workers
		}
		usedWorkers = workers
		cScs := sc.ensureCompressedWorkers(workers)
		direct := workers == 1 && &cScs[0].tbScratch != ms
		for w := range workers {
			cScs[w].tbDeclined = false
			if !direct {
				cScs[w].tbScratch.groupScale = 0
				cScs[w].tbScratch.reset()
			}
		}

		ctx := &ms.scanCtx
		ctx.e = e
		ctx.ms = ms
		ctx.cScs = cScs
		ctx.p = p
		ctx.nAggs = nAggs
		ctx.direct = direct
		var scanErr error
		cs, scanErr = scanWideBlocksParallelCtx(snaps, workers, ms.preds, cScs, ctx, evalTimeBucketBlock)
		ms.scanCtx = tbScanCtx{}
		if errors.Is(scanErr, errColumnarNeedFallback) {
			return false, nil
		}
		if scanErr != nil {
			return true, scanErr
		}
		if direct {
			if cScs[0].tbDeclined {
				return false, nil
			}
			groupScale = ms.groupScale
		} else {
			for w := range workers {
				if cScs[w].tbDeclined {
					return false, nil
				}
				wms := &cScs[w].tbScratch
				if wms.groupScale != 0 {
					groupScale = wms.groupScale
				}
				for ki := range wms.keys {
					wk := &wms.keys[ki]
					mk := tbGroupKey{bucket: wk.bucket, bucketNull: wk.bucketNull, groupNull: wk.groupNull, groupI64: wk.groupI64}
					var groupBytes []byte
					if p.isGroupBytes && !wk.groupNull {
						groupBytes = wms.arena[wk.groupOff : wk.groupOff+wk.groupLen]
					}
					if !ms.mergeGroup(mk, groupBytes, wms.aggs[ki*nAggs:(ki+1)*nAggs], p.isGroupBytes, aggSpecs) {
						return false, nil
					}
				}
			}
		}
	} else {
		cs.RowsTotal = totalRows
	}

	err := s.finalizeTimeBucketGroups(e, p, ms, groupScale, args, frame, rootIntermediate, resRows, resBytes)
	if err != nil {
		return true, err
	}
	projCount := 1
	if p.groupCol >= 0 {
		projCount++
	}
	for i := range aggSpecs {
		if aggSpecs[i].Op != columnbatch.TimeBucketAggCountStar {
			projCount++
		}
	}
	e.finishMultiColumnarStats(sc, ExecStats{Workers: usedWorkers, RowsTotal: totalRows}, cs, usedWorkers, projCount, 0, 0)
	return true, nil
}
