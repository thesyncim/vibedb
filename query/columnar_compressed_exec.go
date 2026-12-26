package query

import (
	"bytes"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

// CompressedPredKind selects a pushdown predicate evaluated against WSK1/VTT1
// block skip filters and Lane 1 zero-decompression column operators.
type CompressedPredKind uint8

const (
	PredInt64Range CompressedPredKind = iota + 1
	PredFloat64Range
	PredBoolEq
	PredBytesEq
	PredBytesRange
	PredBytesLike
	PredBytesTokens
)

// CompressedPredicate describes one conjunctive (AND) filter pushed into
// block skip pruning and compressed-domain execution.
type CompressedPredicate struct {
	Kind            CompressedPredKind
	Col             int
	LoI64, HiI64    int64
	LoF64, HiF64    float64
	HasLo, HasHi    bool
	BoolVal         bool
	BytesVal        []byte
	LoBytes         []byte
	HiBytes         []byte
	Pattern         string
	PatternBytes    []byte // optional pre-converted bytes for 0-alloc skip probes
	CaseInsensitive bool
	Tokens          [][]byte
}

// CompressedExecStats reports block-skip and row-selectivity counters for a
// compressed-domain query execution.
type CompressedExecStats struct {
	BlocksTotal         int
	BlocksSkippedMinMax int
	BlocksSkippedVTT1   int
	BlocksScanned       int
	OverflowBlocksRead  int
	InlineBlocksRead    int
	RowsTotal           uint64
	RowsScanned         uint64
	RowsMatched         uint64
}

// CompressedExecScratch owns reusable scratch buffers so steady-state
// compressed-domain skip/filter/join/aggregate runs execute at 0 allocs/op.
// Not safe for concurrent use by multiple goroutines.
type CompressedExecScratch struct {
	rawScan     durable.ColumnarRawScanScratch
	stripeBuf   []byte
	dimStripe   []byte
	opScratch   columnbatch.CompressedOpScratch
	sel         []uint32
	predSel     []uint32
	nextSel     []uint32
	chunkSel    []uint32
	codeMap     columnbatch.EncodedDictCodeMap
	joinPairs   []columnbatch.JoinPair
	timeBuckets []columnbatch.TimeBucketCount
	dictAggs    []columnbatch.DictGroupAgg
	decodeBatch *columnbatch.Batch
	projCols    []int
	residual    []CompressedPredicate
}

func (sc *CompressedExecScratch) ensureDecodeBatch() *columnbatch.Batch {
	if sc.decodeBatch == nil {
		sc.decodeBatch = columnbatch.GetBatch()
	}
	return sc.decodeBatch
}

// Release returns the pooled decode batch held by sc.
func (sc *CompressedExecScratch) Release() {
	if sc == nil {
		return
	}
	if sc.decodeBatch != nil {
		columnbatch.PutBatch(sc.decodeBatch)
		sc.decodeBatch = nil
	}
}

func canSkipBlock(sm storeio.WideBlockSkipView, preds []CompressedPredicate) (skip bool, viaVTT1 bool) {
	if !sm.Valid() || len(preds) == 0 {
		return false, false
	}
	for i := range preds {
		p := &preds[i]
		switch p.Kind {
		case PredInt64Range:
			if sm.CanSkipInt64Range(p.Col, p.LoI64, p.HiI64, p.HasLo, p.HasHi) {
				return true, false
			}
		case PredFloat64Range:
			if sm.CanSkipFloat64Range(p.Col, p.LoF64, p.HiF64, p.HasLo, p.HasHi) {
				return true, false
			}
		case PredBoolEq:
			if sm.CanSkipBoolEq(p.Col, p.BoolVal) {
				return true, false
			}
		case PredBytesEq:
			if sm.CanSkipBytesEq(p.Col, p.BytesVal) {
				return true, false
			}
		case PredBytesRange:
			if sm.CanSkipBytesRange(p.Col, p.LoBytes, p.HiBytes, p.HasLo, p.HasHi) {
				return true, false
			}
		case PredBytesLike:
			pat := p.PatternBytes
			if len(pat) == 0 && len(p.Pattern) > 0 {
				pat = []byte(p.Pattern)
			}
			if sm.CanSkipLike(p.Col, pat, p.CaseInsensitive) {
				return true, true
			}
		case PredBytesTokens:
			if sm.CanSkipTokens(p.Col, p.Tokens) {
				return true, true
			}
		}
	}
	return false, false
}

// intersectSortedU32 intersects two strictly ascending uint32 slices into dst.
func intersectSortedU32(dst, a, b []uint32) []uint32 {
	dst = dst[:0]
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		av, bv := a[i], b[j]
		if av == bv {
			dst = append(dst, av)
			i++
			j++
		} else if av < bv {
			i++
		} else {
			j++
		}
	}
	return dst
}

func evalCompressedPreds(
	stripe []byte,
	rows int,
	preds []CompressedPredicate,
	sc *CompressedExecScratch,
) (sel []uint32, hasSel bool, residual []CompressedPredicate, err error) {
	residual = sc.residual[:0]
	for i := range preds {
		p := &preds[i]
		var (
			matched []uint32
			handled bool
		)
		switch p.Kind {
		case PredInt64Range:
			matched, handled, err = columnbatch.FilterEncodedInt64Range(
				stripe, p.Col, p.LoI64, p.HiI64, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch,
			)
		case PredFloat64Range:
			matched, handled, err = columnbatch.FilterEncodedFloat64Range(
				stripe, p.Col, p.LoF64, p.HiF64, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch,
			)
		case PredBytesEq:
			matched, handled, err = columnbatch.FilterEncodedDictEq(
				stripe, p.Col, p.BytesVal, sc.predSel, &sc.opScratch,
			)
			if err == nil && !handled {
				matched, handled, err = columnbatch.MatchEncodedTextEq(
					stripe, p.Col, p.BytesVal, sc.predSel, &sc.opScratch,
				)
			}
		case PredBytesRange:
			matched, handled, err = columnbatch.FilterEncodedDictRange(
				stripe, p.Col, p.LoBytes, p.HiBytes, p.HasLo, p.HasHi, sc.predSel, &sc.opScratch,
			)
		case PredBytesLike:
			matched, handled, err = columnbatch.FilterEncodedDictLike(
				stripe, p.Col, p.Pattern, p.CaseInsensitive, sc.predSel, &sc.opScratch,
			)
			if err == nil && !handled {
				matched, handled, err = columnbatch.MatchEncodedTextLike(
					stripe, p.Col, p.Pattern, p.CaseInsensitive, sc.predSel, &sc.opScratch,
				)
			}
		case PredBoolEq, PredBytesTokens:
			handled = false
		}
		if err != nil {
			return nil, false, nil, err
		}
		sc.predSel = matched
		if !handled {
			residual = append(residual, *p)
			continue
		}
		if !hasSel {
			sc.sel = append(sc.sel[:0], matched...)
			hasSel = true
		} else {
			sc.nextSel = intersectSortedU32(sc.nextSel, sc.sel, matched)
			sc.sel, sc.nextSel = sc.nextSel, sc.sel
		}
		if len(sc.sel) == 0 {
			sc.residual = residual
			return sc.sel, true, residual, nil
		}
	}
	sc.residual = residual
	_ = rows
	return sc.sel, hasSel, residual, nil
}

func evalResidualRow(b *columnbatch.Batch, row int, colPos map[int]int, preds []CompressedPredicate) bool {
	for i := range preds {
		p := &preds[i]
		ci, ok := colPos[p.Col]
		if !ok {
			return false
		}
		col := &b.Cols[ci]
		if col.IsNull(row) {
			return false
		}
		switch p.Kind {
		case PredInt64Range:
			v := col.I64[row]
			if (p.HasLo && v < p.LoI64) || (p.HasHi && v > p.HiI64) {
				return false
			}
		case PredFloat64Range:
			v := col.F64[row]
			if math.IsNaN(v) || (p.HasLo && v < p.LoF64) || (p.HasHi && v > p.HiF64) {
				return false
			}
		case PredBoolEq:
			if col.Bool(row) != p.BoolVal {
				return false
			}
		case PredBytesEq:
			if !bytes.Equal(col.Bytes(row), p.BytesVal) {
				return false
			}
		case PredBytesRange:
			v := col.Bytes(row)
			if (p.HasLo && bytes.Compare(v, p.LoBytes) < 0) || (p.HasHi && bytes.Compare(v, p.HiBytes) > 0) {
				return false
			}
		case PredBytesLike:
			if !matchCompressedLike(col.Bytes(row), p.Pattern, p.CaseInsensitive) {
				return false
			}
		case PredBytesTokens:
			v := col.Bytes(row)
			for _, tok := range p.Tokens {
				if !bytes.Contains(bytes.ToLower(v), bytes.ToLower(tok)) {
					return false
				}
			}
		}
	}
	return true
}

func matchCompressedLike(s []byte, pattern string, caseInsensitive bool) bool {
	// Standard SQL LIKE matcher supporting '%', '_', and '\' escapes.
	pat := pattern
	if caseInsensitive {
		s = bytes.ToLower(s)
		pat = string(bytes.ToLower([]byte(pat)))
	}
	si, pi := 0, 0
	starPI, starSI := -1, -1
	for si < len(s) {
		if pi < len(pat) {
			if pat[pi] == '%' {
				starPI = pi
				starSI = si
				pi++
				continue
			}
			if pat[pi] == '\\' && pi+1 < len(pat) {
				if s[si] == pat[pi+1] {
					si++
					pi += 2
					continue
				}
			} else if pat[pi] == '_' || pat[pi] == s[si] {
				si++
				pi++
				continue
			}
		}
		if starPI >= 0 {
			pi = starPI + 1
			starSI++
			si = starSI
			continue
		}
		return false
	}
	for pi < len(pat) && pat[pi] == '%' {
		pi++
	}
	return pi == len(pat)
}

// ScanCompressedFiltered executes a 4-stage zero-decompression scan over snap:
//  1. Prune disjoint blocks via WSK1 min/max bounds & VTT1 Binary-Fuse3 filters
//     (zero PageOverflow reads for skipped blocks).
//  2. Evaluate conjunctive predicates directly on compressed stripe bytes.
//  3. Late-materialize ONLY projCols (plus any residual predicate columns) in
//     <= 4096-row chunks via DecodeWideStripeChunkInto.
//  4. Invoke fn(batch, chunkSel) containing only surviving row indices.
func ScanCompressedFiltered(
	snap *durable.Snapshot,
	preds []CompressedPredicate,
	projCols []int,
	sc *CompressedExecScratch,
	fn func(batch *columnbatch.Batch, sel []uint32) error,
) (CompressedExecStats, error) {
	var stats CompressedExecStats
	if snap == nil {
		return stats, durable.ErrClosed
	}
	ownScratch := false
	if sc == nil {
		sc = &CompressedExecScratch{}
		ownScratch = true
	}
	if ownScratch {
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
		stripe, err := v.MaterializeStripeInto(sc.stripeBuf)
		if err != nil {
			return err
		}
		if v.HasStripeOverflow() {
			sc.stripeBuf = stripe
		}
		sel, hasSel, residual, err := evalCompressedPreds(stripe, v.Rows(), preds, sc)
		if err != nil {
			return err
		}
		if hasSel && len(sel) == 0 {
			return nil
		}

		// Fast path: count-only with zero residual predicates and zero projection.
		if len(residual) == 0 && fn == nil {
			if hasSel {
				stats.RowsMatched += uint64(len(sel))
			} else {
				stats.RowsMatched += uint64(v.Rows())
			}
			return nil
		}

		// Build deduplicated decode column list covering projCols + any residual preds.
		needCols := sc.projCols[:0]
		var colPos map[int]int
		if len(residual) > 0 {
			colPos = make(map[int]int, len(projCols)+len(residual))
		}
		for _, ci := range projCols {
			if !slices.Contains(needCols, ci) {
				if colPos != nil {
					colPos[ci] = len(needCols)
				}
				needCols = append(needCols, ci)
			}
		}
		for i := range residual {
			ci := residual[i].Col
			if !slices.Contains(needCols, ci) {
				if colPos != nil {
					colPos[ci] = len(needCols)
				}
				needCols = append(needCols, ci)
			}
		}
		sc.projCols = needCols
		dst := sc.ensureDecodeBatch()

		total := v.Rows()
		if !hasSel {
			for start := 0; start < total; start += columnbatch.MaxBatchRows {
				chunkRows := min(columnbatch.MaxBatchRows, total-start)
				if err := columnbatch.DecodeWideStripeChunkInto(dst, stripe, start, chunkRows, needCols); err != nil {
					return err
				}
				sc.chunkSel = sc.chunkSel[:0]
				if len(residual) == 0 {
					for r := 0; r < chunkRows; r++ {
						sc.chunkSel = append(sc.chunkSel, uint32(r))
					}
				} else {
					for r := 0; r < chunkRows; r++ {
						if evalResidualRow(dst, r, colPos, residual) {
							sc.chunkSel = append(sc.chunkSel, uint32(r))
						}
					}
				}
				if len(sc.chunkSel) == 0 {
					continue
				}
				stats.RowsMatched += uint64(len(sc.chunkSel))
				if fn != nil {
					if err := fn(dst, sc.chunkSel); err != nil {
						return err
					}
				}
			}
			return nil
		}

		// Selected rows only: decode only chunks that contain at least one surviving row.
		si := 0
		for si < len(sel) {
			chunkStart := (int(sel[si]) / columnbatch.MaxBatchRows) * columnbatch.MaxBatchRows
			chunkEnd := min(chunkStart+columnbatch.MaxBatchRows, total)
			chunkRows := chunkEnd - chunkStart
			if err := columnbatch.DecodeWideStripeChunkInto(dst, stripe, chunkStart, chunkRows, needCols); err != nil {
				return err
			}
			sc.chunkSel = sc.chunkSel[:0]
			for si < len(sel) && int(sel[si]) < chunkEnd {
				localRow := int(sel[si]) - chunkStart
				if len(residual) == 0 || evalResidualRow(dst, localRow, colPos, residual) {
					sc.chunkSel = append(sc.chunkSel, uint32(localRow))
				}
				si++
			}
			if len(sc.chunkSel) == 0 {
				continue
			}
			stats.RowsMatched += uint64(len(sc.chunkSel))
			if fn != nil {
				if err := fn(dst, sc.chunkSel); err != nil {
					return err
				}
			}
		}
		return nil
	})
	return stats, err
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
		si := 0
		for si < len(sel) {
			chunkStart := (int(sel[si]) / columnbatch.MaxBatchRows) * columnbatch.MaxBatchRows
			chunkEnd := min(chunkStart+columnbatch.MaxBatchRows, v.Rows())
			if merr := columnbatch.DecodeWideStripeChunkInto(batch, stripe, chunkStart, chunkEnd-chunkStart, []int{tsCol}); merr != nil {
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
