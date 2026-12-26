package query

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	sqlast "github.com/thesyncim/vibedb/sql"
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

type tbMergeScratch struct {
	keys       []tbGroupKey
	aggs       []columnbatch.TimeBucketAggState
	tab        []uint32
	arena      []byte
	preds      []CompressedPredicate
	aggSpecs   []columnbatch.TimeBucketAggSpec
	outSlot    []int
	singleSnap [1]*durable.Snapshot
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
		stats.BlocksTotal++
		stats.RowsTotal += uint64(v.Rows())
		if skip, viaVTT1 := canSkipBlock(v.SkipMeta(), preds); skip {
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
		stripe, merr := v.MaterializeStripeInto(sc.stripeBuf)
		if merr != nil {
			return merr
		}
		if v.HasStripeOverflow() {
			sc.stripeBuf = stripe
		}
		if len(preds) == 0 {
			bkts, ok, merr := columnbatch.AggregateEncodedTimeBuckets(stripe, tsCol, bucketWidth, sc.timeBuckets, &sc.opScratch)
			if merr != nil {
				return merr
			}
			if !ok {
				return fmt.Errorf("vibedb: time bucket agg declined column %d", tsCol)
			}
			sc.timeBuckets = bkts
			dst = mergeTimeBuckets(dst, bkts)
			stats.RowsMatched += uint64(v.Rows())
			return nil
		}

		sel, hasSel, residual, merr := evalCompressedPreds(stripe, v.Rows(), preds, sc)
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
			if merr != nil || !ok {
				return merr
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
		for si < len(sel) {
			chunkStart := (int(sel[si]) / columnbatch.MaxBatchRows) * columnbatch.MaxBatchRows
			chunkEnd := min(chunkStart+columnbatch.MaxBatchRows, v.Rows())
			if merr := columnbatch.DecodeWideStripeChunkInto(batch, stripe, chunkStart, chunkEnd-chunkStart, singleCol[:]); merr != nil {
				return merr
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
			if a.Bucket < b.Bucket {
				return -1
			}
			if a.Bucket > b.Bucket {
				return 1
			}
			return 0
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

func hashTBGroupKey(k *tbGroupKey, arena []byte, isBytes bool) uint64 {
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
		g = columnbatch.CanonicalHash64(arena[k.groupOff : k.groupOff+k.groupLen])
	} else {
		g = uint64(k.groupI64) * 0x517cc1b727220a95
	}
	h ^= g
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	return h
}

func tbKeysEqual(a, b *tbGroupKey, arena []byte, isBytes bool) bool {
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
		return bytes.Equal(arena[a.groupOff:a.groupOff+a.groupLen], arena[b.groupOff:b.groupOff+b.groupLen])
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
			if src.MinI64 < dst.MinI64 {
				dst.MinI64 = src.MinI64
			}
			if src.MaxI64 > dst.MaxI64 {
				dst.MaxI64 = src.MaxI64
			}
			dst.Count += src.Count
			return true
		}
	case columnbatch.TypeFloat64:
		switch op {
		case columnbatch.TimeBucketAggSum, columnbatch.TimeBucketAggAvg:
			sum := dst.SumF64 + src.SumF64
			if math.IsInf(sum, 0) && !math.IsInf(dst.SumF64, 0) && !math.IsInf(src.SumF64, 0) {
				return false
			}
			dst.SumF64 = sum
			dst.Count += src.Count
			return true
		case columnbatch.TimeBucketAggMin, columnbatch.TimeBucketAggMax:
			dst.MinF64 = float64MinPG(dst.MinF64, src.MinF64)
			dst.MaxF64 = float64MaxPG(dst.MaxF64, src.MaxF64)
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

func (ms *tbMergeScratch) findOrInsert(k tbGroupKey, isBytes bool, nSpecs int) (idx int, inserted bool) {
	keys := ms.keys
	tab := ms.tab
	if len(tab) == 0 {
		tab = make([]uint32, 64)
		ms.tab = tab
	} else if (len(keys)+1)*2 > len(tab) {
		newCap := len(tab) * 2
		tab = make([]uint32, newCap)
		mask := uint64(newCap - 1)
		for i := range keys {
			slot := keys[i].hash & mask
			for tab[slot] != 0 {
				slot = (slot + 1) & mask
			}
			tab[slot] = uint32(i + 1)
		}
		ms.tab = tab
	}
	mask := uint64(len(tab) - 1)
	slot := k.hash & mask
	for {
		entry := tab[slot]
		if entry == 0 {
			idx = len(keys)
			ms.keys = append(ms.keys, k)
			base := len(ms.aggs)
			need := base + nSpecs
			if cap(ms.aggs) >= need {
				ms.aggs = ms.aggs[:need]
				clear(ms.aggs[base:need])
			} else {
				newCap := max(cap(ms.aggs)*2, need, 64)
				grown := make([]columnbatch.TimeBucketAggState, need, newCap)
				copy(grown, ms.aggs)
				ms.aggs = grown
			}
			tab[slot] = uint32(idx + 1)
			return idx, true
		}
		cand := int(entry - 1)
		if keys[cand].hash == k.hash && tbKeysEqual(&keys[cand], &k, ms.arena, isBytes) {
			return cand, false
		}
		slot = (slot + 1) & mask
	}
}

// tryRunMultiColumnarTimeBucketInto executes SQL queries of the form
//
//	SELECT (ts / N) * N[, groupCol], agg(...)
//	FROM columnar_table
//	WHERE <conjunctive predicates>
//	GROUP BY 1[, 2]
//	[HAVING ...] [ORDER BY ...] [LIMIT ...] [OFFSET ...]
//
// directly on compressed wide "VCSB" blocks in parallel:
//   - Prunes blocks via WSK1 min/max + VTT1 Binary-Fuse3.
//   - Evaluates WHERE predicates directly on compressed stripes.
//   - Aggregates (bucket, dictCode) directly on EncDoD 64-row mini-blocks
//     (skipping decode whenever minVal/N == maxVal/N) and EncDict/EncRLE/EncConst
//     integer codes, remapping codes to canonical strings once per distinct group.
//
// Returns handled=false to fall back cleanly to runExtAggIntoFrame for any
// unsupported expression, encoding, or predicate shape.
func (s *Statement) tryRunMultiColumnarTimeBucketInto(
	e *Exec,
	src Source,
	args []any,
	frame *statementFrame,
	rootIntermediate bool,
	resRows int,
	resBytes int64,
) (Cursor, bool, int64, error) {
	if s == nil || s.extAgg == nil || s.tree == nil || e == nil {
		return Cursor{}, false, 0, nil
	}
	var schema *ColumnarSchema
	switch src.kind {
	case sourceMultiFileColumnar:
		mp := (*multiFileColumnarPayload)(src.payload)
		if mp == nil || mp.schema == nil {
			return Cursor{}, false, 0, nil
		}
		schema = mp.schema
	case sourceFileColumnar:
		schema = (*ColumnarSchema)(src.payload)
		if schema == nil || src.file == nil {
			return Cursor{}, false, 0, nil
		}
	default:
		return Cursor{}, false, 0, nil
	}

	tree := s.tree
	ext := s.extAgg
	if len(tree.From) != 1 || tree.From[0].Kind != sqlast.RelationTable || tree.Distinct {
		return Cursor{}, false, 0, nil
	}
	groupScalars := tree.GroupByScalarExprs()
	if len(groupScalars) != 1 || len(tree.GroupBy) > 1 {
		return Cursor{}, false, 0, nil
	}
	tsName, bucketWidth, multiplyBack, ok := matchTimeBucketExpr(groupScalars[0])
	if !ok || bucketWidth <= 0 {
		return Cursor{}, false, 0, nil
	}
	tsCol := schema.IndexOf(tsName)
	if tsCol < 0 || schema.TypeAt(tsCol) != columnbatch.TypeInt64 {
		return Cursor{}, false, 0, nil
	}

	groupCol := -1
	bucketKeyIdx := 0
	plainGroupKeyIdx := -1
	if len(tree.GroupBy) == 1 {
		gp := tree.GroupBy[0]
		if gp == nil || len(gp.Segments) != 1 || gp.Segments[0].Key == "" {
			return Cursor{}, false, 0, nil
		}
		groupCol = schema.IndexOf(gp.Segments[0].Key)
		if groupCol < 0 {
			return Cursor{}, false, 0, nil
		}
		gt := schema.TypeAt(groupCol)
		if gt != columnbatch.TypeBytes && gt != columnbatch.TypeInt64 && gt != columnbatch.TypeDecimal {
			return Cursor{}, false, 0, nil
		}
		plainGroupKeyIdx = 0
		bucketKeyIdx = 1
	}

	sc := e.file.ensureColumnar()
	ms := &sc.cSc.tbScratch
	preds, hasUnhandled, alwaysFalse := extractASTCompressedPreds(ms.preds, tree.Where, schema, args)
	ms.preds = preds
	if hasUnhandled {
		return Cursor{}, false, 0, nil
	}

	// Build aggregate specs from ext.specs (supporting visible and hidden HAVING specs).
	numSpecs := len(ext.specs)
	ms.aggSpecs = ms.aggSpecs[:0]
	ms.outSlot = ms.outSlot[:0]
	for i := 0; i < numSpecs; i++ {
		sp := &ext.specs[i]
		if sp.isGroupKey {
			if sp.groupKeyIdx != bucketKeyIdx && sp.groupKeyIdx != plainGroupKeyIdx {
				return Cursor{}, false, 0, nil
			}
			ms.outSlot = append(ms.outSlot, -1)
			continue
		}
		if sp.distinct || sp.filterCol >= 0 || len(sp.orderCols) > 0 || sp.subscript != 0 {
			return Cursor{}, false, 0, nil
		}
		var op columnbatch.TimeBucketAggOp
		colIdx := -1
		if sp.agg == sqlast.AggCount && sp.inputCol < 0 {
			op = columnbatch.TimeBucketAggCountStar
		} else {
			if sp.inputCol < 0 || ext.input == nil || ext.input.tree == nil || sp.inputCol >= len(ext.input.tree.Columns) {
				return Cursor{}, false, 0, nil
			}
			p := ext.input.tree.Columns[sp.inputCol].Path
			if p == nil || len(p.Segments) != 1 || p.Segments[0].Key == "" {
				return Cursor{}, false, 0, nil
			}
			colIdx = schema.IndexOf(p.Segments[0].Key)
			if colIdx < 0 {
				return Cursor{}, false, 0, nil
			}
			ct := schema.TypeAt(colIdx)
			switch sp.agg {
			case sqlast.AggCount:
				op = columnbatch.TimeBucketAggCountCol
			case sqlast.AggSum:
				if ct != columnbatch.TypeInt64 && ct != columnbatch.TypeFloat64 {
					return Cursor{}, false, 0, nil
				}
				op = columnbatch.TimeBucketAggSum
			case sqlast.AggAvg:
				// Decline non-float AVG so exact PostgreSQL numeric display scale is preserved.
				if ct != columnbatch.TypeFloat64 {
					return Cursor{}, false, 0, nil
				}
				op = columnbatch.TimeBucketAggAvg
			case sqlast.AggMin:
				if ct != columnbatch.TypeInt64 && ct != columnbatch.TypeFloat64 && ct != columnbatch.TypeDecimal {
					return Cursor{}, false, 0, nil
				}
				op = columnbatch.TimeBucketAggMin
			case sqlast.AggMax:
				if ct != columnbatch.TypeInt64 && ct != columnbatch.TypeFloat64 && ct != columnbatch.TypeDecimal {
					return Cursor{}, false, 0, nil
				}
				op = columnbatch.TimeBucketAggMax
			default:
				return Cursor{}, false, 0, nil
			}
		}
		ms.outSlot = append(ms.outSlot, len(ms.aggSpecs))
		ms.aggSpecs = append(ms.aggSpecs, columnbatch.TimeBucketAggSpec{Col: colIdx, Op: op})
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

	var (
		totalRows uint64
		nonEmpty  int
	)
	for _, sn := range snaps {
		if sn != nil && sn.Len() > 0 {
			totalRows += sn.Len()
			nonEmpty++
		}
	}

	var cs CompressedExecStats
	ms.reset()
	isGroupBytes := groupCol >= 0 && schema.TypeAt(groupCol) == columnbatch.TypeBytes
	groupScale := int8(0)
	usedWorkers := 1
	if !alwaysFalse && nonEmpty > 0 {
		nOpt, nerr := normalizeFileOptions(e.Options)
		if nerr != nil {
			ms.singleSnap[0] = nil
			return Cursor{}, true, 0, nerr
		}
		workers := nOpt.workers
		if workers < 1 || len(snaps) == 0 {
			workers = 1
		} else if len(snaps) > 1 && workers > len(snaps) {
			workers = len(snaps)
		}
		usedWorkers = workers
		cScs := sc.ensureCompressedWorkers(workers)
		for w := 0; w < workers; w++ {
			cScs[w].tbDeclined = false
			cScs[w].tbScratch.groupScale = 0
			cScs[w].tbScratch.reset()
		}

		var scanErr error
		cs, scanErr = scanWideBlocksParallel(snaps, workers, preds, cScs,
			func(wIdx int, blockRows int, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
				_ = blockRows
				if len(residual) > 0 {
					cScs[wIdx].tbDeclined = true
					return errColumnarNeedFallback
				}
				wSc := cScs[wIdx]
				if err := e.Workspace.checkCanceled(); err != nil {
					return err
				}
				handled, err := columnbatch.AggregateEncodedTimeBucketDict(
					stripe, tsCol, bucketWidth, multiplyBack, groupCol, aggSpecs,
					sel, hasSel, &wSc.tbResult, &wSc.opScratch,
				)
				if err != nil {
					return err
				}
				if !handled {
					wSc.tbDeclined = true
					return errColumnarNeedFallback
				}
				// Merge this block's (bucket, dictCode) results into the worker's canonical table,
				// remapping per-block dict codes to string/int64 once per distinct group.
				res := &wSc.tbResult
				wms := &wSc.tbScratch
				if res.HasGroupCol && res.GroupScale != 0 {
					wms.groupScale = res.GroupScale
				}
				for ki := range res.Keys {
					rk := &res.Keys[ki]
					var mk tbGroupKey
					mk.bucket = rk.Bucket
					mk.bucketNull = rk.BucketNull
					mk.groupNull = rk.GroupNull
					if groupCol >= 0 && !rk.GroupNull {
						if isGroupBytes {
							c := rk.GroupCode
							bo := res.GroupBytesOff[c]
							bl := res.GroupBytesLen[c]
							b := res.GroupArena[bo : bo+bl]
							mk.groupOff = uint32(len(wms.arena))
							mk.groupLen = bl
							wms.arena = append(wms.arena, b...)
						} else {
							mk.groupI64 = res.GroupI64[rk.GroupCode]
						}
					}
					mk.hash = hashTBGroupKey(&mk, wms.arena, isGroupBytes)
					gi, inserted := wms.findOrInsert(mk, isGroupBytes, nAggs)
					dstAggs := wms.aggs[gi*nAggs : (gi+1)*nAggs]
					srcAggs := res.Aggs[ki*nAggs : (ki+1)*nAggs]
					if inserted {
						copy(dstAggs, srcAggs)
					} else {
						if isGroupBytes && !mk.groupNull {
							// Rewind speculative append when group already existed.
							wms.arena = wms.arena[:mk.groupOff]
						}
						for ai := 0; ai < nAggs; ai++ {
							if !mergeTBAggState(&dstAggs[ai], &srcAggs[ai], aggSpecs[ai].Op) {
								wSc.tbDeclined = true
								return errColumnarNeedFallback
							}
						}
					}
				}
				return nil
			})
		ms.singleSnap[0] = nil
		if errors.Is(scanErr, errColumnarNeedFallback) {
			return Cursor{}, false, 0, nil
		}
		if scanErr != nil {
			return Cursor{}, true, 0, scanErr
		}
		for w := 0; w < workers; w++ {
			if cScs[w].tbDeclined {
				return Cursor{}, false, 0, nil
			}
		}

		// Merge per-worker tables into coordinator ms.
		for w := 0; w < workers; w++ {
			wms := &cScs[w].tbScratch
			if wms.groupScale != 0 {
				groupScale = wms.groupScale
			}
			for ki := range wms.keys {
				wk := &wms.keys[ki]
				mk := tbGroupKey{
					bucket:     wk.bucket,
					bucketNull: wk.bucketNull,
					groupNull:  wk.groupNull,
					groupI64:   wk.groupI64,
				}
				if isGroupBytes && !wk.groupNull {
					b := wms.arena[wk.groupOff : wk.groupOff+wk.groupLen]
					mk.groupOff = uint32(len(ms.arena))
					mk.groupLen = wk.groupLen
					ms.arena = append(ms.arena, b...)
				}
				mk.hash = hashTBGroupKey(&mk, ms.arena, isGroupBytes)
				gi, inserted := ms.findOrInsert(mk, isGroupBytes, nAggs)
				dstAggs := ms.aggs[gi*nAggs : (gi+1)*nAggs]
				srcAggs := wms.aggs[ki*nAggs : (ki+1)*nAggs]
				if inserted {
					copy(dstAggs, srcAggs)
				} else {
					if isGroupBytes && !mk.groupNull {
						ms.arena = ms.arena[:mk.groupOff]
					}
					for ai := 0; ai < nAggs; ai++ {
						if !mergeTBAggState(&dstAggs[ai], &srcAggs[ai], aggSpecs[ai].Op) {
							return Cursor{}, false, 0, nil
						}
					}
				}
			}
		}
	} else {
		ms.singleSnap[0] = nil
		cs.RowsTotal = totalRows
	}

	// Finalize groups into ext.finalCells and apply HAVING, ORDER BY, OFFSET, LIMIT.
	numGroups := len(ms.keys)
	totalFinal := numGroups * numSpecs
	if cap(ext.finalCells) < totalFinal {
		ext.finalCells = make([]Cell, totalFinal)
	} else {
		ext.finalCells = ext.finalCells[:totalFinal]
	}
	ext.surviving = ext.surviving[:0]
	ext.valArena = ext.valArena[:0]
	if isGroupBytes && len(ms.arena) > 0 {
		ext.valArena = append(ext.valArena, ms.arena...)
	}

	for g := 0; g < numGroups; g++ {
		mk := &ms.keys[g]
		row := ext.finalCells[g*numSpecs : (g+1)*numSpecs]
		srcAggs := ms.aggs[g*nAggs:]
		for i := 0; i < numSpecs; i++ {
			sp := &ext.specs[i]
			if sp.isGroupKey {
				if sp.groupKeyIdx == bucketKeyIdx {
					if mk.bucketNull {
						row[i] = NullCell()
					} else {
						row[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(mk.bucket)}
					}
				} else {
					if mk.groupNull {
						row[i] = NullCell()
					} else if isGroupBytes {
						row[i] = Cell{kind: TypeString, text: byteview.String(ext.valArena[mk.groupOff : mk.groupOff+mk.groupLen])}
					} else if groupScale != 0 {
						start := len(ext.valArena)
						ext.valArena = appendScaledInt64(ext.valArena, mk.groupI64, int(groupScale))
						row[i] = Cell{kind: TypeNumber, flag: cellNumberRaw, raw: ext.valArena[start:len(ext.valArena):len(ext.valArena)]}
					} else {
						row[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(mk.groupI64)}
					}
				}
				continue
			}
			ai := ms.outSlot[i]
			st := &srcAggs[ai]
			op := aggSpecs[ai].Op
			switch op {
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
				if !st.HasExtreme {
					row[i] = NullCell()
				} else if st.ColType == columnbatch.TypeFloat64 {
					row[i] = Cell{kind: TypeNumber, word: math.Float64bits(st.MinF64)}
				} else if st.ColType == columnbatch.TypeDecimal && st.Scale != 0 {
					start := len(ext.valArena)
					ext.valArena = appendScaledInt64(ext.valArena, st.MinI64, int(st.Scale))
					row[i] = Cell{kind: TypeNumber, flag: cellNumberRaw, raw: ext.valArena[start:len(ext.valArena):len(ext.valArena)]}
				} else {
					row[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.MinI64)}
				}
			case columnbatch.TimeBucketAggMax:
				if !st.HasExtreme {
					row[i] = NullCell()
				} else if st.ColType == columnbatch.TypeFloat64 {
					row[i] = Cell{kind: TypeNumber, word: math.Float64bits(st.MaxF64)}
				} else if st.ColType == columnbatch.TypeDecimal && st.Scale != 0 {
					start := len(ext.valArena)
					ext.valArena = appendScaledInt64(ext.valArena, st.MaxI64, int(st.Scale))
					row[i] = Cell{kind: TypeNumber, flag: cellNumberRaw, raw: ext.valArena[start:len(ext.valArena):len(ext.valArena)]}
				} else {
					row[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.MaxI64)}
				}
			}
		}
		if ext.having != nil && !ext.evalHaving(ext.having, row, args) {
			continue
		}
		ext.surviving = append(ext.surviving, int32(g))
	}

	off := 0
	var err error
	if ext.offset != nil {
		off, err = rowCount(ext.offset, args, "OFFSET")
		if err != nil {
			return Cursor{}, true, 0, err
		}
	}
	hasLim := ext.limit != nil
	lim := -1
	if hasLim {
		lim, err = rowCount(ext.limit, args, "LIMIT")
		if err != nil {
			return Cursor{}, true, 0, err
		}
	}
	cancel := e.Options.Cancel
	surviving := ext.surviving
	if len(ext.orderBy) > 0 && len(surviving) > 1 {
		topK := -1
		if hasLim && lim >= 0 {
			offClamped := max(off, 0)
			if lim == 0 {
				topK = 0
			} else if offClamped <= math.MaxInt-lim {
				topK = offClamped + lim
			}
		}
		cmpGroup := func(a, b int32) int {
			rowA := ext.finalCells[int(a)*numSpecs:]
			rowB := ext.finalCells[int(b)*numSpecs:]
			for _, ord := range ext.orderBy {
				ca, cb := rowA[ord.colIdx], rowB[ord.colIdx]
				aNull, bNull := ca.IsNull(), cb.IsNull()
				if aNull && bNull {
					continue
				}
				if aNull {
					if ord.nullsFirst {
						return -1
					}
					return 1
				}
				if bNull {
					if ord.nullsFirst {
						return 1
					}
					return -1
				}
				c := compareExtAggCells(ca, cb)
				if c != 0 {
					if ord.desc {
						return -c
					}
					return c
				}
			}
			return cmp.Compare(a, b)
		}
		if topK == 0 {
			surviving = surviving[:0]
		} else if topK > 0 && topK < len(surviving) {
			surviving, err = topNFuncCancelable(surviving, topK, cancel, cmpGroup)
			if err != nil {
				return Cursor{}, true, 0, err
			}
		} else {
			slices.SortStableFunc(surviving, cmpGroup)
		}
	}
	if off > 0 {
		if off >= len(surviving) {
			surviving = nil
		} else {
			surviving = surviving[off:]
		}
	}
	if hasLim && lim >= 0 && lim < len(surviving) {
		surviving = surviving[:lim]
	}

	vis := ext.visibleCount
	if vis == 0 {
		vis = numSpecs
	}
	out := &ext.result
	out.node.bind(e.Options.Memory)
	out.beginResultBudget(resRows, resBytes)
	budget := &frame.intermediate
	if rootIntermediate {
		out.beginRootIntermediate(budget, 0)
		defer out.endRootIntermediate()
	}
	var resultPayload int64
	for _, g := range surviving {
		base := int(g) * numSpecs
		for i := range vis {
			resultPayload = saturatedBytes(resultPayload, resultCellPayloadBytes(ext.finalCells[base+i]))
		}
	}
	required, err := out.checkResultBudget(vis, len(surviving), resultPayload)
	if err != nil {
		return Cursor{}, true, 0, err
	}
	out.resultBytesUsed = required
	out.RowCount = len(surviving)
	if len(out.Columns) != vis {
		out.Columns = make([]ResultColumn, vis)
	}
	for i := range vis {
		out.Columns[i].Header = ext.specs[i].header
		cells := out.Columns[i].Cells
		if cap(cells) < len(surviving) {
			cells = make([]Cell, len(surviving))
		} else {
			cells = cells[:len(surviving)]
		}
		for r, g := range surviving {
			cells[r] = ext.finalCells[int(g)*numSpecs+i]
		}
		out.Columns[i].Cells = cells
	}

	projCount := 1
	if groupCol >= 0 {
		projCount++
	}
	for i := range aggSpecs {
		if aggSpecs[i].Op != columnbatch.TimeBucketAggCountStar {
			projCount++
		}
	}
	finishMultiColumnarStats(e, sc, ExecStats{Workers: usedWorkers, RowsTotal: totalRows}, cs, usedWorkers, projCount, 0, 0)
	cur, err := NewResultCursor(out)
	retained := int64(0)
	if rootIntermediate {
		retained = saturatedBytes(budget.used, out.resultBytesUsed)
	}
	return cur, true, retained, err
}
