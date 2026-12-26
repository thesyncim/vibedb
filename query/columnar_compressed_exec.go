package query

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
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
	StrictLo        bool
	StrictHi        bool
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
	RowsSkipped         uint64
	RowsScanned         uint64
	RowsMatched         uint64
}

// ColumnarCompressedStats returns the block-skip and row-selectivity counters
// from the most recent columnar execution on e.
func (e *Exec) ColumnarCompressedStats() CompressedExecStats {
	if e == nil || e.file.columnar == nil {
		return CompressedExecStats{}
	}
	return e.file.columnar.compressedStats
}

func addCompressedStats(dst *CompressedExecStats, src CompressedExecStats) {
	dst.BlocksTotal += src.BlocksTotal
	dst.BlocksSkippedMinMax += src.BlocksSkippedMinMax
	dst.BlocksSkippedVTT1 += src.BlocksSkippedVTT1
	dst.BlocksScanned += src.BlocksScanned
	dst.OverflowBlocksRead += src.OverflowBlocksRead
	dst.InlineBlocksRead += src.InlineBlocksRead
	dst.RowsTotal += src.RowsTotal
	dst.RowsSkipped += src.RowsSkipped
	dst.RowsScanned += src.RowsScanned
	dst.RowsMatched += src.RowsMatched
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
			if err == nil && handled && (p.StrictLo || p.StrictHi) {
				// FilterEncodedFloat64Range is inclusive; keep boundary exclusion in residual.
				sc.predSel = matched
				if !hasSel {
					sc.sel = append(sc.sel[:0], matched...)
					hasSel = true
				} else {
					sc.nextSel = intersectSortedU32(sc.nextSel, sc.sel, matched)
					sc.sel, sc.nextSel = sc.nextSel, sc.sel
				}
				residual = append(residual, *p)
				if len(sc.sel) == 0 {
					sc.residual = residual
					return sc.sel, true, residual, nil
				}
				continue
			}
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
			if err == nil && handled && (p.StrictLo || p.StrictHi) {
				sc.predSel = matched
				if !hasSel {
					sc.sel = append(sc.sel[:0], matched...)
					hasSel = true
				} else {
					sc.nextSel = intersectSortedU32(sc.nextSel, sc.sel, matched)
					sc.sel, sc.nextSel = sc.nextSel, sc.sel
				}
				residual = append(residual, *p)
				if len(sc.sel) == 0 {
					sc.residual = residual
					return sc.sel, true, residual, nil
				}
				continue
			}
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
			if math.IsNaN(v) || (p.HasLo && (v < p.LoF64 || (p.StrictLo && v == p.LoF64))) || (p.HasHi && (v > p.HiF64 || (p.StrictHi && v == p.HiF64))) {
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
			if p.HasLo {
				c := bytes.Compare(v, p.LoBytes)
				if c < 0 || (p.StrictLo && c == 0) {
					return false
				}
			}
			if p.HasHi {
				c := bytes.Compare(v, p.HiBytes)
				if c > 0 || (p.StrictHi && c == 0) {
					return false
				}
			}
		case PredBytesLike:
			if !likeMatch(p.Pattern, byteview.String(col.Bytes(row)), p.CaseInsensitive) {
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

// extractCompressedPredicates extracts conjunctive (AND) filter predicates
// from a compiled query plan into CompressedPredicate descriptors for WSK1/VTT1
// block skip pruning and Lane 1 zero-decompression stripe operators.
// hasUnhandled is true whenever any part of where still requires exact row-level
// evaluation via evalColumnarPredicate after compressed pre-filtering.
// alwaysFalse is true when conjunctive bounds are provably contradictory.
func extractCompressedPredicates(
	dst []CompressedPredicate,
	where *compiledPredicate,
	valuePaths []compiledPath,
	colNames []string,
	schema *ColumnarSchema,
) (preds []CompressedPredicate, hasUnhandled bool, alwaysFalse bool) {
	preds = dst[:0]
	if where == nil || len(colNames) == 0 {
		return preds, false, false
	}
	colIdx := func(pathCol int) (int, columnbatch.ColType, bool) {
		if pathCol < 0 || pathCol >= len(valuePaths) || !valuePaths[pathCol].topLevel {
			return -1, columnbatch.TypeDynamic, false
		}
		name := valuePaths[pathCol].name
		idx := -1
		if schema != nil && len(schema.Columns) == len(colNames) {
			idx = schema.IndexOf(name)
		} else {
			for i, cn := range colNames {
				if cn == name {
					idx = i
					break
				}
			}
		}
		if idx < 0 {
			return -1, columnbatch.TypeDynamic, false
		}
		return idx, schema.TypeAt(idx), true
	}

	var walk func(n *compiledPredicate)
	walk = func(n *compiledPredicate) {
		if n == nil || alwaysFalse {
			return
		}
		switch n.kind {
		case predAnd:
			for _, kid := range n.kids {
				walk(kid)
			}
		case predCmp:
			ci, ct, ok := colIdx(n.col)
			if !ok {
				hasUnhandled = true
				return
			}
			if n.op == Ne {
				hasUnhandled = true
				return
			}
			switch n.lit.kind {
			case kindNumber:
				if ct == columnbatch.TypeFloat64 || !n.lit.isInt {
					f, fok := n.lit.float64OfNumber()
					if !fok || math.IsNaN(f) {
						hasUnhandled = true
						return
					}
					switch n.op {
					case Eq:
						preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: f, HiF64: f, HasLo: true, HasHi: true})
					case Ge:
						preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: f, HasLo: true})
					case Gt:
						preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: f, HasLo: true, StrictLo: true})
						hasUnhandled = true
					case Le:
						preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, HiF64: f, HasHi: true})
					case Lt:
						preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, HiF64: f, HasHi: true, StrictHi: true})
						hasUnhandled = true
					default:
						hasUnhandled = true
					}
					return
				}
				v := n.lit.ival
				switch n.op {
				case Eq:
					preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: v, HiI64: v, HasLo: true, HasHi: true})
				case Ge:
					preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: v, HasLo: true})
				case Gt:
					if v == math.MaxInt64 {
						alwaysFalse = true
						return
					}
					preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: v + 1, HasLo: true})
				case Le:
					preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, HiI64: v, HasHi: true})
				case Lt:
					if v == math.MinInt64 {
						alwaysFalse = true
						return
					}
					preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, HiI64: v - 1, HasHi: true})
				default:
					hasUnhandled = true
				}
			case kindString:
				b := byteview.Bytes(n.lit.sval)
				switch n.op {
				case Eq:
					preds = append(preds, CompressedPredicate{Kind: PredBytesEq, Col: ci, BytesVal: b})
				case Ge:
					preds = append(preds, CompressedPredicate{Kind: PredBytesRange, Col: ci, LoBytes: b, HasLo: true})
				case Gt:
					preds = append(preds, CompressedPredicate{Kind: PredBytesRange, Col: ci, LoBytes: b, HasLo: true, StrictLo: true})
					hasUnhandled = true
				case Le:
					preds = append(preds, CompressedPredicate{Kind: PredBytesRange, Col: ci, HiBytes: b, HasHi: true})
				case Lt:
					preds = append(preds, CompressedPredicate{Kind: PredBytesRange, Col: ci, HiBytes: b, HasHi: true, StrictHi: true})
					hasUnhandled = true
				default:
					hasUnhandled = true
				}
			case kindBool:
				if n.op == Eq {
					preds = append(preds, CompressedPredicate{Kind: PredBoolEq, Col: ci, BoolVal: n.lit.bval})
					// FilterEncoded does not have a dedicated bool operator yet; skip pruning uses it cleanly.
					hasUnhandled = true
				} else {
					hasUnhandled = true
				}
			default:
				hasUnhandled = true
			}
		case predLike:
			ci, _, ok := colIdx(n.col)
			if !ok {
				hasUnhandled = true
				return
			}
			preds = append(preds, CompressedPredicate{
				Kind:            PredBytesLike,
				Col:             ci,
				Pattern:         n.pattern,
				PatternBytes:    byteview.Bytes(n.pattern),
				CaseInsensitive: n.insensitive,
			})
		case predIn:
			ci, ct, ok := colIdx(n.col)
			if !ok || len(n.lits) == 0 {
				hasUnhandled = true
				return
			}
			if len(n.lits) == 1 {
				lit := n.lits[0]
				switch lit.kind {
				case kindNumber:
					if ct == columnbatch.TypeFloat64 || !lit.isInt {
						if f, fok := lit.float64OfNumber(); fok && !math.IsNaN(f) {
							preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: f, HiF64: f, HasLo: true, HasHi: true})
							return
						}
					} else {
						preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: lit.ival, HiI64: lit.ival, HasLo: true, HasHi: true})
						return
					}
				case kindString:
					preds = append(preds, CompressedPredicate{Kind: PredBytesEq, Col: ci, BytesVal: byteview.Bytes(lit.sval)})
					return
				}
			}
			// Multi-element IN: push min/max hull for sound block skip pruning & range narrowing; keep exact IN check in residual.
			hasUnhandled = true
			if n.lits[0].kind == kindNumber {
				if ct == columnbatch.TypeFloat64 || !n.lits[0].isInt {
					var lo, hi float64
					valid := true
					for i := range n.lits {
						if n.lits[i].kind != kindNumber {
							valid = false
							break
						}
						f, fok := n.lits[i].float64OfNumber()
						if !fok || math.IsNaN(f) {
							valid = false
							break
						}
						if i == 0 || f < lo {
							lo = f
						}
						if i == 0 || f > hi {
							hi = f
						}
					}
					if valid {
						preds = append(preds, CompressedPredicate{Kind: PredFloat64Range, Col: ci, LoF64: lo, HiF64: hi, HasLo: true, HasHi: true})
					}
				} else {
					var lo, hi int64
					valid := true
					for i := range n.lits {
						if n.lits[i].kind != kindNumber || !n.lits[i].isInt {
							valid = false
							break
						}
						v := n.lits[i].ival
						if i == 0 || v < lo {
							lo = v
						}
						if i == 0 || v > hi {
							hi = v
						}
					}
					if valid {
						preds = append(preds, CompressedPredicate{Kind: PredInt64Range, Col: ci, LoI64: lo, HiI64: hi, HasLo: true, HasHi: true})
					}
				}
			} else if n.lits[0].kind == kindString {
				var lo, hi []byte
				valid := true
				for i := range n.lits {
					if n.lits[i].kind != kindString {
						valid = false
						break
					}
					b := byteview.Bytes(n.lits[i].sval)
					if i == 0 || bytes.Compare(b, lo) < 0 {
						lo = b
					}
					if i == 0 || bytes.Compare(b, hi) > 0 {
						hi = b
					}
				}
				if valid {
					preds = append(preds, CompressedPredicate{Kind: PredBytesRange, Col: ci, LoBytes: lo, HiBytes: hi, HasLo: true, HasHi: true})
				}
			}
		default:
			hasUnhandled = true
		}
	}
	walk(where)
	return preds, hasUnhandled, alwaysFalse
}

// scanWideSnapshotsParallel executes fn over every non-skipped block across snaps
// using a bounded per-query worker pool (zero background goroutines).
// Skip metadata (WSK1 min/max + VTT1 Binary-Fuse3) is checked BEFORE any
// overflow extent is read or any stripe byte is decompressed.
func scanWideSnapshotsParallel(
	snaps []*durable.Snapshot,
	workers int,
	preds []CompressedPredicate,
	workerScratches []*CompressedExecScratch,
	fn func(workerIdx int, v *durable.ColumnarRawBlockView, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error,
) (CompressedExecStats, error) {
	var totalStats CompressedExecStats
	if len(snaps) == 0 {
		return totalStats, nil
	}
	if workers < 1 {
		workers = 1
	}
	if workers > len(snaps) {
		workers = len(snaps)
	}
	runOne := func(workerIdx int, sc *CompressedExecScratch, snap *durable.Snapshot) (CompressedExecStats, error) {
		var st CompressedExecStats
		if snap == nil || snap.Len() == 0 {
			return st, nil
		}
		err := snap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
			st.BlocksTotal++
			rows := uint64(v.Rows())
			st.RowsTotal += rows
			if skip, viaVTT1 := canSkipBlock(v.SkipMeta(), preds); skip {
				if viaVTT1 {
					st.BlocksSkippedVTT1++
				} else {
					st.BlocksSkippedMinMax++
				}
				st.RowsSkipped += rows
				return nil
			}
			st.BlocksScanned++
			st.RowsScanned += rows
			if v.HasStripeOverflow() {
				st.OverflowBlocksRead++
			} else {
				st.InlineBlocksRead++
			}
			stripe, merr := v.MaterializeStripeInto(sc.stripeBuf)
			if merr != nil {
				return merr
			}
			if v.HasStripeOverflow() {
				sc.stripeBuf = stripe
			}
			var (
				sel      []uint32
				hasSel   bool
				residual []CompressedPredicate
			)
			if len(preds) > 0 {
				sel, hasSel, residual, merr = evalCompressedPreds(stripe, v.Rows(), preds, sc)
				if merr != nil {
					return merr
				}
				if hasSel && len(sel) == 0 {
					return nil
				}
			}
			if hasSel {
				st.RowsMatched += uint64(len(sel))
			} else {
				st.RowsMatched += rows
			}
			return fn(workerIdx, v, stripe, sel, hasSel, residual)
		})
		return st, err
	}

	if workers == 1 {
		sc := workerScratches[0]
		for _, snap := range snaps {
			st, err := runOne(0, sc, snap)
			addCompressedStats(&totalStats, st)
			if err != nil {
				return totalStats, err
			}
		}
		return totalStats, nil
	}

	perWorkerStats := make([]CompressedExecStats, workers)
	perWorkerErr := make([]error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerIdx int) {
			defer wg.Done()
			sc := workerScratches[workerIdx]
			for i := workerIdx; i < len(snaps); i += workers {
				st, err := runOne(workerIdx, sc, snaps[i])
				addCompressedStats(&perWorkerStats[workerIdx], st)
				if err != nil {
					perWorkerErr[workerIdx] = err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	var firstErr error
	for w := 0; w < workers; w++ {
		addCompressedStats(&totalStats, perWorkerStats[w])
		if firstErr == nil && perWorkerErr[w] != nil {
			firstErr = perWorkerErr[w]
		}
	}
	return totalStats, firstErr
}

// decodeSelectedWideChunks decodes ONLY <= 4096-row chunks containing at least
// one row in sel (or all chunks when !hasSel) for projCols, and invokes fn with
// the chunk Batch and chunk-local uint16 selection vector (nil if all rows).
func decodeSelectedWideChunks(
	dst *columnbatch.Batch,
	stripe []byte,
	totalRows int,
	projCols []int,
	sel []uint32,
	hasSel bool,
	sel16Buf []uint16,
	fn func(b *columnbatch.Batch, sel16 []uint16, filtered bool) error,
) ([]uint16, error) {
	if !hasSel {
		for start := 0; start < totalRows; start += columnbatch.MaxBatchRows {
			chunkRows := min(columnbatch.MaxBatchRows, totalRows-start)
			if err := columnbatch.DecodeWideStripeChunkInto(dst, stripe, start, chunkRows, projCols); err != nil {
				return sel16Buf, err
			}
			if err := fn(dst, nil, false); err != nil {
				return sel16Buf, err
			}
		}
		return sel16Buf, nil
	}
	si := 0
	for si < len(sel) {
		chunkStart := (int(sel[si]) / columnbatch.MaxBatchRows) * columnbatch.MaxBatchRows
		chunkEnd := min(chunkStart+columnbatch.MaxBatchRows, totalRows)
		chunkRows := chunkEnd - chunkStart
		if err := columnbatch.DecodeWideStripeChunkInto(dst, stripe, chunkStart, chunkRows, projCols); err != nil {
			return sel16Buf, err
		}
		sel16Buf = sel16Buf[:0]
		for si < len(sel) && int(sel[si]) < chunkEnd {
			sel16Buf = append(sel16Buf, uint16(int(sel[si])-chunkStart))
			si++
		}
		if len(sel16Buf) == 0 {
			continue
		}
		if err := fn(dst, sel16Buf, true); err != nil {
			return sel16Buf, err
		}
	}
	return sel16Buf, nil
}

// runMultiFileColumnarSourceInto executes a compiled plan across 0, 1, or N
// "VCSB" columnar snapshots directly over wide blocks in parallel across cores:
//  1. Skip pruning FIRST (WSK1 typed min/max + VTT1 Binary-Fuse3) — 0 overflow reads.
//  2. Zero-decompression WHERE evaluation via #2047 compressed operators.
//  3. Zero-decompression COUNT(*) / compressed aggregation & GROUP BY.
//  4. Late materialization of ONLY surviving chunks & projected columns.
func (p *plan) runMultiFileColumnarSourceInto(
	e *Exec,
	snaps []*durable.Snapshot,
	schema *ColumnarSchema,
) error {
	e.Result.fileData.reset()
	e.Stats = ExecStats{}
	e.Workspace.clearColumnarGroupOrdered()
	if err := e.Workspace.checkCanceled(); err != nil {
		return err
	}
	n, err := normalizeFileOptions(e.Options)
	if err != nil {
		return err
	}
	sc := e.file.ensureColumnar()
	sc.compressedStats = CompressedExecStats{}

	var totalRows uint64
	nonEmpty := 0
	for _, snap := range snaps {
		if snap != nil && snap.Len() > 0 {
			totalRows += snap.Len()
			nonEmpty++
		}
	}
	stats := ExecStats{Workers: n.workers, RowsTotal: totalRows}
	if nonEmpty == 0 || totalRows == 0 {
		e.Stats = ExecStats{Workers: 1, ColumnarScan: true}
		return p.runSnapshotRows(
			&e.Result, store.Snapshot{}, heapCatalog{},
			&e.Workspace, 1,
		)
	}

	var colNames []string
	if schema != nil && len(schema.Columns) > 0 {
		colNames = schema.Columns
	} else {
		for _, snap := range snaps {
			if snap == nil || snap.Len() == 0 {
				continue
			}
			probeErr := snap.ScanColumnarInto(nil, &sc.batch, func(b *columnbatch.Batch) error {
				sc.cachedNames = sc.cachedNames[:0]
				for i := range b.Cols {
					sc.cachedNames = append(sc.cachedNames, b.Cols[i].Name)
				}
				return errColumnarProbeHit
			})
			if probeErr != nil && !errors.Is(probeErr, errColumnarProbeHit) {
				return probeErr
			}
			if errors.Is(probeErr, errColumnarProbeHit) {
				colNames = sc.cachedNames
				break
			}
		}
	}

	return p.runMultiFileColumnarSnapshots(e, snaps, colNames, schema, sc, stats)
}

func (s *fileColumnarScratch) ensureCompressedWorkers(n int) []*CompressedExecScratch {
	ws := s.ensureWorkers(n)
	if cap(s.cWorkerScs) < n {
		s.cWorkerScs = make([]*CompressedExecScratch, n)
	} else {
		s.cWorkerScs = s.cWorkerScs[:n]
	}
	for i := 0; i < n; i++ {
		s.cWorkerScs[i] = &ws[i].cSc
	}
	return s.cWorkerScs
}

func (p *plan) runMultiFileColumnarSnapshots(
	e *Exec,
	snaps []*durable.Snapshot,
	colNames []string,
	schema *ColumnarSchema,
	sc *fileColumnarScratch,
	stats ExecStats,
) error {
	preds, hasUnhandled, alwaysFalse := extractCompressedPredicates(sc.cPreds, p.where, p.valuePaths, colNames, schema)
	sc.cPreds = preds

	if alwaysFalse {
		e.Stats = ExecStats{Workers: 1, RowsTotal: stats.RowsTotal, ColumnarScan: true}
		return p.runSnapshotRows(&e.Result, store.Snapshot{}, heapCatalog{}, &e.Workspace, 1)
	}

	if p.canRunColumnarFastPlan() {
		projCols := p.buildColumnarProjection(colNames, sc)
		var (
			handled bool
			err     error
		)
		switch {
		case p.singleRow:
			handled, err = p.runMultiColumnarSingleRowAgg(e, snaps, projCols, preds, hasUnhandled, sc, stats)
		case p.grouped:
			handled, err = p.runMultiColumnarGroupedAgg(e, snaps, projCols, preds, hasUnhandled, sc, stats)
		case len(p.order) != 0:
			handled, err = p.runMultiColumnarTopN(e, snaps, projCols, preds, hasUnhandled, sc, stats)
		default:
			handled, err = p.runMultiColumnarProjection(e, snaps, projCols, preds, hasUnhandled, sc, stats)
		}
		if handled {
			return err
		}
		if errors.Is(err, durable.ErrColumnarLeafMismatch) {
			return err
		}
	}

	return p.runMultiColumnarFallback(e, snaps, colNames, preds, hasUnhandled, sc, stats)
}

func finishMultiColumnarStats(e *Exec, sc *fileColumnarScratch, stats ExecStats, cs CompressedExecStats, workers int, projCols int, batches uint64, peakRows int) {
	sc.compressedStats = cs
	stats.Workers = workers
	stats.RowsTotal = cs.RowsTotal
	stats.RowsScanned = cs.RowsScanned
	stats.DataSkippedStripes = uint64(cs.BlocksSkippedMinMax + cs.BlocksSkippedVTT1)
	stats.DataSkippedRows = cs.RowsSkipped
	stats.Batches = batches
	stats.PeakBatchRows = peakRows
	stats.ColumnarScan = true
	stats.ColumnarProjectedCols = projCols
	e.Stats = stats
}

func (p *plan) runMultiColumnarSingleRowAgg(
	e *Exec,
	snaps []*durable.Snapshot,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if p.hasLimit && p.limit == 0 {
		if err := prepareResult(&e.Result, p, 0); err != nil {
			return true, err
		}
		finishMultiColumnarStats(e, sc, stats, CompressedExecStats{RowsTotal: stats.RowsTotal}, 1, len(projCols), 0, 0)
		return true, nil
	}

	// O(len(snaps)) metadata fast path for unfiltered COUNT(*).
	if p.where == nil && p.allColumnarCountStar() {
		r := &e.Result
		if err := prepareResult(r, p, 1); err != nil {
			return true, err
		}
		cnt := int64(stats.RowsTotal)
		for i := range p.columns {
			r.Columns[i].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(cnt)}
		}
		r.RowCount = 1
		finishMultiColumnarStats(e, sc, stats, CompressedExecStats{RowsTotal: stats.RowsTotal}, 1, 0, 0, 0)
		return true, nil
	}

	numCols := len(p.columns)
	if cap(sc.aggs) < numCols {
		sc.aggs = make([]columnarAggState, numCols)
	} else {
		sc.aggs = sc.aggs[:numCols]
	}
	for i, col := range p.columns {
		sc.aggs[i].reset(col.agg)
	}

	workers := stats.Workers
	if workers < 1 || len(snaps) <= 1 {
		workers = 1
	}
	if workers > len(snaps) {
		workers = len(snaps)
	}
	ws := sc.ensureWorkers(workers)
	cScs := sc.ensureCompressedWorkers(workers)
	for w := 0; w < workers; w++ {
		if cap(ws[w].aggs) < numCols {
			ws[w].aggs = make([]columnarAggState, numCols)
		} else {
			ws[w].aggs = ws[w].aggs[:numCols]
		}
		for i, col := range p.columns {
			ws[w].aggs[i].reset(col.agg)
		}
		ws[w].rowsScanned = 0
		ws[w].batches = 0
		ws[w].peakRows = 0
	}

	isCountStarOnly := p.allColumnarCountStar()
	cs, scanErr := scanWideSnapshotsParallel(snaps, workers, preds, cScs,
		func(wIdx int, v *durable.ColumnarRawBlockView, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			ww := &ws[wIdx]
			if err := e.Workspace.checkCanceled(); err != nil {
				return err
			}
			// Zero-decompression COUNT(*) fast path: 0 columns decoded!
			if isCountStarOnly && !hasUnhandled && len(residual) == 0 {
				var matched int64
				if hasSel {
					matched = int64(len(sel))
				} else {
					matched = int64(v.Rows())
				}
				for ci := range p.columns {
					ww.aggs[ci].count += matched
				}
				ww.batches++
				return nil
			}
			dst := ww.cSc.ensureDecodeBatch()
			needEval := p.where != nil && (hasUnhandled || len(residual) > 0)
			var err error
			ww.sel16Buf, err = decodeSelectedWideChunks(dst, stripe, v.Rows(), projCols, sel, hasSel, ww.sel16Buf,
				func(b *columnbatch.Batch, sel16 []uint16, filtered bool) error {
					if ok, aerr := acceptColumnarBatch(&e.Workspace, b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
						return aerr
					}
					if needEval {
						var ok bool
						sel16, ok = evalColumnarPredicate(p.where, b, sc.valToBatch, sel16, &ww.pred)
						if !ok {
							return errColumnarNeedFallback
						}
						filtered = true
						if len(sel16) == 0 {
							return nil
						}
					}
					for ci, pc := range p.columns {
						st := &ww.aggs[ci]
						switch pc.agg {
						case aggCount:
							if pc.value < 0 {
								if filtered {
									st.count += int64(len(sel16))
								} else {
									st.count += int64(b.Rows)
								}
							} else {
								slot := sc.valToBatch[pc.value]
								if slot >= 0 {
									if filtered {
										st.count += columnbatch.CountNonNull(&b.Cols[slot], sel16)
									} else {
										st.count += columnbatch.CountNonNull(&b.Cols[slot], nil)
									}
								}
							}
						case aggSum, aggAvg, aggMin, aggMax:
							if pc.num < 0 {
								return errColumnarNeedFallback
							}
							slot := sc.numToBatch[pc.num]
							if slot < 0 {
								continue
							}
							if !accumulateColumnarBatchAgg(st, &b.Cols[slot], sel16, filtered) {
								return errColumnarNeedFallback
							}
						}
					}
					return nil
				})
			return err
		})
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}

	var totalBatches uint64
	var peakRows int
	for w := 0; w < workers; w++ {
		totalBatches += ws[w].batches
		if ws[w].peakRows > peakRows {
			peakRows = ws[w].peakRows
		}
		for ci := range p.columns {
			if !mergeColumnarAggState(&sc.aggs[ci], &ws[w].aggs[ci]) {
				return false, nil
			}
		}
	}

	r := &e.Result
	if err := prepareResult(r, p, 1); err != nil {
		return true, err
	}
	for i := range p.columns {
		cell, err := finalizeColumnarAggCell(&sc.aggs[i], &e.Workspace, r)
		if err != nil {
			return true, err
		}
		r.Columns[i].Cells[0] = cell
	}
	r.RowCount = 1
	finishMultiColumnarStats(e, sc, stats, cs, workers, len(projCols), totalBatches, peakRows)
	return true, nil
}

func (p *plan) runMultiColumnarGroupedAgg(
	e *Exec,
	snaps []*durable.Snapshot,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	sc.groups.reset()

	workers := stats.Workers
	if workers < 1 || len(snaps) <= 1 {
		workers = 1
	}
	if workers > len(snaps) {
		workers = len(snaps)
	}
	ws := sc.ensureWorkers(workers)
	cScs := sc.ensureCompressedWorkers(workers)
	for w := 0; w < workers; w++ {
		ws[w].groups.reset()
		ws[w].rowsScanned = 0
		ws[w].batches = 0
		ws[w].peakRows = 0
	}

	cs, scanErr := scanWideSnapshotsParallel(snaps, workers, preds, cScs,
		func(wIdx int, v *durable.ColumnarRawBlockView, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			ww := &ws[wIdx]
			if err := e.Workspace.checkCanceled(); err != nil {
				return err
			}
			dst := ww.cSc.ensureDecodeBatch()
			needEval := p.where != nil && (hasUnhandled || len(residual) > 0)
			var err error
			ww.sel16Buf, err = decodeSelectedWideChunks(dst, stripe, v.Rows(), projCols, sel, hasSel, ww.sel16Buf,
				func(b *columnbatch.Batch, sel16 []uint16, filtered bool) error {
					if ok, aerr := acceptColumnarBatch(&e.Workspace, b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
						return aerr
					}
					if needEval {
						var ok bool
						sel16, ok = evalColumnarPredicate(p.where, b, sc.valToBatch, sel16, &ww.pred)
						if !ok {
							return errColumnarNeedFallback
						}
						filtered = true
						if len(sel16) == 0 {
							return nil
						}
					}
					return p.processColumnarGroupBatchPreFiltered(sc, b, &ww.groups, sel16, filtered, &ww.hashes, &ww.aggOps)
				})
			return err
		})
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}

	var totalBatches uint64
	var peakRows int
	for w := 0; w < workers; w++ {
		totalBatches += ws[w].batches
		if ws[w].peakRows > peakRows {
			peakRows = ws[w].peakRows
		}
	}

	numGroupCols := len(p.groupCols)
	if workers == 1 {
		sc.groups, ws[0].groups = ws[0].groups, sc.groups
	} else {
		totalEntries := 0
		for w := 0; w < workers; w++ {
			totalEntries += len(ws[w].groups.entries)
		}
		if totalEntries >= columnarPartMergeMinRows {
			numParts := nextPow2AtMost(workers, 16)
			partShift := uint(64 - bits.TrailingZeros(uint(numParts)))
			parts := sc.ensureMergeParts(numParts)
			for pi := 0; pi < numParts; pi++ {
				parts[pi].reset()
			}
			wg := &sc.mergeWG
			oks := &sc.mergeOKs
			mergePart := func(pi int) bool {
				dst := &parts[pi]
				for w := 0; w < workers; w++ {
					if len(ws[w].groups.entries) == 0 {
						continue
					}
					if !dst.mergeFromPartition(&ws[w].groups, numGroupCols, p.columns, pi, partShift) {
						return false
					}
				}
				return true
			}
			for pi := 1; pi < numParts; pi++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					oks[idx] = mergePart(idx)
				}(pi)
			}
			oks[0] = mergePart(0)
			wg.Wait()
			for pi := 0; pi < numParts; pi++ {
				if !oks[pi] {
					return false, nil
				}
			}
			if err := p.materializeGroupParts(e, sc, parts); err != nil {
				return true, err
			}
			finishMultiColumnarStats(e, sc, stats, cs, workers, len(projCols), totalBatches, peakRows)
			return true, nil
		}
		for w := 0; w < workers; w++ {
			if len(ws[w].groups.entries) == 0 {
				continue
			}
			if !sc.groups.mergeFrom(&ws[w].groups, numGroupCols, p.columns) {
				return false, nil
			}
		}
	}

	if len(p.groupPostOrder) > 0 {
		singlePart := [1]columnarGroupTable{sc.groups}
		if handled, err := p.materializeGroupPartsPostOrder(e, sc, singlePart[:]); err != nil {
			return true, err
		} else if handled {
			finishMultiColumnarStats(e, sc, stats, cs, workers, len(projCols), totalBatches, peakRows)
			return true, nil
		}
	}

	numGroups := len(sc.groups.entries)
	if cap(sc.groupOrder) < numGroups {
		sc.groupOrder = make([]int, numGroups)
	} else {
		sc.groupOrder = sc.groupOrder[:numGroups]
	}
	for i := 0; i < numGroups; i++ {
		sc.groupOrder[i] = i
	}
	if len(p.order) > 0 && numGroups > 1 {
		cmpGroup := func(a, b int) int {
			ea := &sc.groups.entries[a]
			eb := &sc.groups.entries[b]
			for _, o := range p.order {
				ka := &sc.groups.keys[ea.keyStart+o.slot]
				kb := &sc.groups.keys[eb.keyStart+o.slot]
				if c := compareColumnarKeyVal(ka, kb, sc.groups.arena, sc.groups.arena, o.dir); c != 0 {
					return c
				}
			}
			return cmp.Compare(a, b)
		}
		if p.hasLimit && p.limit < numGroups {
			sc.groupOrder = topNFunc(sc.groupOrder, p.limit, cmpGroup)
		} else {
			slices.SortFunc(sc.groupOrder, cmpGroup)
		}
	}

	outRows := numGroups
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	r := &e.Result
	if err := prepareResult(r, p, outRows); err != nil {
		return true, err
	}
	for rowOut := 0; rowOut < outRows; rowOut++ {
		entry := &sc.groups.entries[sc.groupOrder[rowOut]]
		for ci, pc := range p.columns {
			if pc.agg == aggNone && pc.slot >= 0 {
				kv := &sc.groups.keys[entry.keyStart+pc.slot]
				r.Columns[ci].Cells[rowOut] = columnarGroupKeyCell(kv, sc.groups.arena, r)
			} else {
				cell, err := finalizeColumnarAggCell(&sc.groups.aggs[entry.aggStart+ci], &e.Workspace, r)
				if err != nil {
					return true, err
				}
				r.Columns[ci].Cells[rowOut] = cell
			}
		}
	}
	r.RowCount = outRows
	finishMultiColumnarStats(e, sc, stats, cs, workers, len(projCols), totalBatches, peakRows)
	return true, nil
}

func (p *plan) processColumnarGroupBatchPreFiltered(
	sc *fileColumnarScratch,
	b *columnbatch.Batch,
	groups *columnarGroupTable,
	sel []uint16,
	filtered bool,
	hashes *[]uint64,
	aggOps *[]columnarAggOp,
) error {
	active := b.Rows
	if filtered {
		active = len(sel)
	}
	if active == 0 {
		return nil
	}
	ops, opsOK := buildColumnarAggOps(*aggOps, p.columns, sc.valToBatch, sc.numToBatch, b)
	*aggOps = ops
	if !opsOK {
		return errColumnarNeedFallback
	}
	if len(p.groupCols) == 1 {
		gSlot := sc.valToBatch[p.groupCols[0]]
		if gSlot >= 0 {
			gCol := &b.Cols[gSlot]
			if (gCol.Type == columnbatch.TypeInt64 || gCol.Type == columnbatch.TypeDecimal) && !gCol.HasNulls() {
				i64 := gCol.I64
				colType := gCol.Type
				scale := gCol.Scale
				for idx := 0; idx < active; idx++ {
					row := idx
					if filtered {
						row = int(sel[idx])
					}
					gIdx := groups.findOrInsertInt64(i64[row], colType, scale, p.columns)
					aggs := groups.aggs[groups.entries[gIdx].aggStart:]
					if !applyColumnarAggOps(aggs, ops, b, row) {
						return errColumnarNeedFallback
					}
				}
				return nil
			}
		}
	}
	h := *hashes
	if cap(h) < active {
		h = make([]uint64, active)
	} else {
		h = h[:active]
	}
	clear(h)
	for _, vc := range p.groupCols {
		slot := sc.valToBatch[vc]
		if slot < 0 {
			continue
		}
		col := &b.Cols[slot]
		if col.Type == columnbatch.TypeDynamic {
			return errColumnarNeedFallback
		}
		if filtered {
			h = columnbatch.HashColumn64(col, sel, h)
		} else {
			h = columnbatch.HashColumn64(col, nil, h)
		}
	}
	*hashes = h
	for idx := 0; idx < active; idx++ {
		row := idx
		if filtered {
			row = int(sel[idx])
		}
		gIdx := groups.findOrInsert(h[idx], b, p.groupCols, sc.valToBatch, p.columns, row)
		aggs := groups.aggs[groups.entries[gIdx].aggStart:]
		if !applyColumnarAggOps(aggs, ops, b, row) {
			return errColumnarNeedFallback
		}
	}
	return nil
}

func (p *plan) runMultiColumnarTopN(
	e *Exec,
	snaps []*durable.Snapshot,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	k := p.limit
	if k == 0 {
		if err := prepareResult(&e.Result, p, 0); err != nil {
			return true, err
		}
		finishMultiColumnarStats(e, sc, stats, CompressedExecStats{RowsTotal: stats.RowsTotal}, 1, len(projCols), 0, 0)
		return true, nil
	}
	for _, pc := range p.columns {
		if pc.value < 0 {
			return false, nil
		}
	}
	orderSlots := make([]int, len(p.order))
	for i, o := range p.order {
		orderSlots[i] = sc.valToBatch[o.value]
	}
	projSlots := make([]int, len(p.columns))
	for i, pc := range p.columns {
		projSlots[i] = sc.valToBatch[pc.value]
	}

	workers := stats.Workers
	if workers < 1 || len(snaps) <= 1 {
		workers = 1
	}
	if workers > len(snaps) {
		workers = len(snaps)
	}
	ws := sc.ensureWorkers(workers)
	cScs := sc.ensureCompressedWorkers(workers)
	for w := 0; w < workers; w++ {
		ws[w].topN.reset(k, p.order, len(p.columns))
		ws[w].rowsScanned = 0
		ws[w].batches = 0
		ws[w].peakRows = 0
	}

	needEval := p.where != nil && hasUnhandled
	cs, scanErr := scanWideSnapshotsParallel(snaps, workers, preds, cScs,
		func(wIdx int, v *durable.ColumnarRawBlockView, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			ww := &ws[wIdx]
			if err := e.Workspace.checkCanceled(); err != nil {
				return err
			}
			dst := ww.cSc.ensureDecodeBatch()
			evalNow := needEval || len(residual) > 0
			var err error
			ww.sel16Buf, err = decodeSelectedWideChunks(dst, stripe, v.Rows(), projCols, sel, hasSel, ww.sel16Buf,
				func(b *columnbatch.Batch, sel16 []uint16, filtered bool) error {
					if ok, aerr := acceptColumnarBatch(&e.Workspace, b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
						return aerr
					}
					for _, os := range orderSlots {
						if os >= 0 && b.Cols[os].Type == columnbatch.TypeDynamic {
							return errColumnarNeedFallback
						}
					}
					for _, ps := range projSlots {
						if ps >= 0 && b.Cols[ps].Type == columnbatch.TypeDynamic {
							return errColumnarNeedFallback
						}
					}
					if evalNow {
						var ok bool
						sel16, ok = evalColumnarPredicate(p.where, b, sc.valToBatch, sel16, &ww.pred)
						if !ok {
							return errColumnarNeedFallback
						}
						filtered = true
						if len(sel16) == 0 {
							return nil
						}
					}
					active := b.Rows
					if filtered {
						active = len(sel16)
					}
					for idx := 0; idx < active; idx++ {
						row := idx
						if filtered {
							row = int(sel16[idx])
						}
						if ww.topN.count < k || rowBeatsHeapRoot(b, row, &ww.topN, orderSlots, 0) {
							ww.topN.pushFromBatch(b, row, orderSlots, projSlots)
						}
					}
					return nil
				})
			return err
		})
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}

	var totalBatches uint64
	var peakRows int
	h := &ws[0].topN
	for w := 0; w < workers; w++ {
		totalBatches += ws[w].batches
		if ws[w].peakRows > peakRows {
			peakRows = ws[w].peakRows
		}
		if w > 0 {
			h.mergeFrom(&ws[w].topN)
		}
	}

	outRows := len(h.slots)
	if cap(sc.groupOrder) < outRows {
		sc.groupOrder = make([]int, outRows)
	} else {
		sc.groupOrder = sc.groupOrder[:outRows]
	}
	copy(sc.groupOrder, h.slots)
	numOrder := h.numOrder
	slices.SortFunc(sc.groupOrder, func(a, b int) int {
		baseA := a * numOrder
		baseB := b * numOrder
		for i := 0; i < numOrder; i++ {
			c := compareColumnarKeyVal(&h.orderVals[baseA+i], &h.orderVals[baseB+i], h.arena, h.arena, h.orderDirs[i])
			if c != 0 {
				return c
			}
		}
		return 0
	})

	r := &e.Result
	if err := prepareResult(r, p, outRows); err != nil {
		return true, err
	}
	numProj := len(p.columns)
	for rowOut := 0; rowOut < outRows; rowOut++ {
		slot := sc.groupOrder[rowOut]
		for ci := 0; ci < numProj; ci++ {
			r.Columns[ci].Cells[rowOut] = columnarGroupKeyCell(&h.projVals[slot*numProj+ci], h.arena, r)
		}
	}
	r.RowCount = outRows
	finishMultiColumnarStats(e, sc, stats, cs, workers, len(projCols), totalBatches, peakRows)
	return true, nil
}

func (p *plan) runMultiColumnarProjection(
	e *Exec,
	snaps []*durable.Snapshot,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	r := &e.Result
	if err := prepareResult(r, p, 0); err != nil {
		return true, err
	}
	for i := range r.Columns {
		r.Columns[i].Cells = r.Columns[i].Cells[:0]
	}
	r.RowCount = 0

	limit := -1
	if p.hasLimit {
		limit = p.limit
		if limit == 0 {
			finishMultiColumnarStats(e, sc, stats, CompressedExecStats{RowsTotal: stats.RowsTotal}, 1, len(projCols), 0, 0)
			return true, nil
		}
	}

	var rowsScanned uint64
	var batches uint64
	var peakRows int
	cScs := sc.ensureCompressedWorkers(1)
	cs, scanErr := scanWideSnapshotsParallel(snaps, 1, preds, cScs,
		func(_ int, v *durable.ColumnarRawBlockView, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			if err := e.Workspace.checkCanceled(); err != nil {
				return err
			}
			dst := cScs[0].ensureDecodeBatch()
			needEval := p.where != nil && (hasUnhandled || len(residual) > 0)
			var err error
			sc.sel16Buf, err = decodeSelectedWideChunks(dst, stripe, v.Rows(), projCols, sel, hasSel, sc.sel16Buf,
				func(b *columnbatch.Batch, sel16 []uint16, filtered bool) error {
					if ok, aerr := acceptColumnarBatch(&e.Workspace, b.Rows, &rowsScanned, &batches, &peakRows); !ok {
						return aerr
					}
					if needEval {
						var ok bool
						sel16, ok = evalColumnarPredicate(p.where, b, sc.valToBatch, sel16, &sc.pred)
						if !ok {
							return errColumnarNeedFallback
						}
						filtered = true
						if len(sel16) == 0 {
							return nil
						}
					}
					addCount := b.Rows
					if filtered {
						addCount = len(sel16)
					}
					if limit >= 0 && r.RowCount+addCount > limit {
						addCount = limit - r.RowCount
					}
					if err := r.admitResultShape(len(p.columns), r.RowCount+addCount); err != nil {
						return err
					}
					for _, pc := range p.columns {
						if pc.value < 0 {
							return errColumnarNeedFallback
						}
						slot := sc.valToBatch[pc.value]
						if slot >= 0 && b.Cols[slot].Type == columnbatch.TypeDynamic {
							return errColumnarNeedFallback
						}
					}
					for ci, pc := range p.columns {
						slot := sc.valToBatch[pc.value]
						dstCells := r.Columns[ci].Cells
						if slot < 0 {
							for k := 0; k < addCount; k++ {
								dstCells = append(dstCells, nullCell())
							}
							r.Columns[ci].Cells = dstCells
							continue
						}
						col := &b.Cols[slot]
						if filtered {
							for k := 0; k < addCount; k++ {
								dstCells = append(dstCells, columnarCellAt(col, int(sel16[k]), r))
							}
						} else {
							for k := 0; k < addCount; k++ {
								dstCells = append(dstCells, columnarCellAt(col, k, r))
							}
						}
						r.Columns[ci].Cells = dstCells
					}
					r.RowCount += addCount
					if limit >= 0 && r.RowCount >= limit {
						return errStopColumnarScan
					}
					return nil
				})
			return err
		})
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil && !errors.Is(scanErr, errStopColumnarScan) {
		return true, scanErr
	}
	stats.ProjectedRows = uint64(r.RowCount)
	finishMultiColumnarStats(e, sc, stats, cs, 1, len(projCols), batches, peakRows)
	return true, nil
}

// runMultiColumnarFallback handles plans declined by the direct fast path
// (e.g., complex OR/expression GROUP BY, computed ORDER BY, UDFs, TypeDynamic).
// It STILL performs WSK1/VTT1 block skip pruning and zero-decompression WHERE
// evaluation FIRST, late-materializing only surviving rows into fallbackSeg!
func (p *plan) runMultiColumnarFallback(
	e *Exec,
	snaps []*durable.Snapshot,
	colNames []string,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) error {
	_ = hasUnhandled
	sc.fallbackSeg.Reset()
	allCols := make([]int, len(colNames))
	for i := range allCols {
		allCols[i] = i
	}
	var batches uint64
	var peakRows int
	cScs := sc.ensureCompressedWorkers(1)
	cs, scanErr := scanWideSnapshotsParallel(snaps, 1, preds, cScs,
		func(_ int, v *durable.ColumnarRawBlockView, stripe []byte, sel []uint32, hasSel bool, _ []CompressedPredicate) error {
			if err := e.Workspace.checkCanceled(); err != nil {
				return err
			}
			dst := cScs[0].ensureDecodeBatch()
			cols := allCols
			if len(cols) == 0 {
				cols = nil
			}
			var err error
			sc.sel16Buf, err = decodeSelectedWideChunks(dst, stripe, v.Rows(), cols, sel, hasSel, sc.sel16Buf,
				func(b *columnbatch.Batch, sel16 []uint16, filtered bool) error {
					batches++
					if b.Rows > peakRows {
						peakRows = b.Rows
					}
					if !filtered {
						for row := 0; row < b.Rows; row++ {
							sc.rowJSON = appendColumnarRowJSON(sc.rowJSON[:0], b, row)
							if _, aerr := sc.fallbackSeg.Append(sc.rowJSON); aerr != nil {
								return aerr
							}
						}
					} else {
						for _, r := range sel16 {
							sc.rowJSON = appendColumnarRowJSON(sc.rowJSON[:0], b, int(r))
							if _, aerr := sc.fallbackSeg.Append(sc.rowJSON); aerr != nil {
								return aerr
							}
						}
					}
					return nil
				})
			return err
		})
	if scanErr != nil {
		return scanErr
	}
	if err := p.runInto(&e.Result, &sc.fallbackSeg, &e.Workspace, e.Options.Workers); err != nil {
		return err
	}
	finishMultiColumnarStats(e, sc, stats, cs, 1, len(allCols), batches, peakRows)
	return nil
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
			st.sumF64 += v
			st.count++
			return true
		case JoinOutputMin, JoinOutputMax:
			if !st.hasExtreme {
				st.minF64 = v
				st.maxF64 = v
				st.hasExtreme = true
			} else {
				if v < st.minF64 {
					st.minF64 = v
				}
				if v > st.maxF64 {
					st.maxF64 = v
				}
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

func hashJoinKeyVal(kv columnarGroupKeyVal, arena []byte) uint64 {
	if kv.isNull {
		return 0x9e3779b97f4a7c15
	}
	switch kv.typ {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		return columnbatch.CanonicalHash64Int64(kv.i64)
	case columnbatch.TypeFloat64:
		f := kv.f64
		if f == 0 {
			f = 0
		}
		return columnbatch.CanonicalHash64Int64(int64(math.Float64bits(f)))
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
				if af < bf {
					c = -1
				} else if af > bf {
					c = 1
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

	// Build deduplicated decode column lists for dim and fact sides.
	var dimCols []int
	dimPos := make(map[int]int)
	addDimCol := func(ci int) int {
		if p, ok := dimPos[ci]; ok {
			return p
		}
		p := len(dimCols)
		dimPos[ci] = p
		dimCols = append(dimCols, ci)
		return p
	}
	var factCols []int
	factPos := make(map[int]int)
	addFactCol := func(ci int) int {
		if p, ok := factPos[ci]; ok {
			return p
		}
		p := len(factCols)
		factPos[ci] = p
		factCols = append(factCols, ci)
		return p
	}
	if spec.Grouped {
		if spec.GroupSide == 1 {
			addDimCol(spec.GroupCol)
		} else {
			addFactCol(spec.GroupCol)
		}
	}
	for i := range spec.Outputs {
		o := &spec.Outputs[i]
		if o.Kind == JoinOutputCountStar {
			continue
		}
		if o.Side == 1 {
			addDimCol(o.Col)
		} else {
			addFactCol(o.Col)
		}
	}
	for i := range spec.DimPreds {
		addDimCol(spec.DimPreds[i].Col)
	}
	for i := range spec.FactPreds {
		addFactCol(spec.FactPreds[i].Col)
	}

	// Materialize dim stripes (and decode ONLY needed dim columns once per block).
	type dimBlockData struct {
		stripe   []byte
		rows     int
		hasSel   bool
		selMap   []bool // indexed by dim row when hasSel is true
		decoded  []*columnbatch.Batch
		joinCols []*columnbatch.Batch // lazily populated only for small non-dict dim blocks
		rowBase  int
		rowCount int
	}
	var dimBlocks []dimBlockData
	var dimRawScan durable.ColumnarRawScanScratch
	var dimStripeBuf []byte
	var dimOpSc CompressedExecScratch
	defer dimOpSc.Release()
	dimDeclined := false

	for _, ds := range spec.DimSnaps {
		if ds == nil || ds.Len() == 0 {
			continue
		}
		err := ds.ScanColumnarRawStripesInto(&dimRawScan, func(v *durable.ColumnarRawBlockView) error {
			if skip, _ := canSkipBlock(v.SkipMeta(), spec.DimPreds); skip {
				return nil
			}
			s, merr := v.MaterializeStripeInto(dimStripeBuf)
			if merr != nil {
				return merr
			}
			if v.HasStripeOverflow() {
				dimStripeBuf = s
			}
			var (
				sel      []uint32
				hasSel   bool
				residual []CompressedPredicate
			)
			if len(spec.DimPreds) > 0 {
				sel, hasSel, residual, merr = evalCompressedPreds(s, v.Rows(), spec.DimPreds, &dimOpSc)
				if merr != nil {
					return merr
				}
				if hasSel && len(sel) == 0 {
					return nil
				}
			}
			db := dimBlockData{
				stripe: bytes.Clone(s),
				rows:   v.Rows(),
				hasSel: hasSel,
			}
			if hasSel {
				db.selMap = make([]bool, v.Rows())
				for _, r := range sel {
					if int(r) < len(db.selMap) {
						db.selMap[r] = true
					}
				}
			}
			if len(dimCols) > 0 {
				for start := 0; start < v.Rows(); start += columnbatch.MaxBatchRows {
					cr := min(columnbatch.MaxBatchRows, v.Rows()-start)
					b := columnbatch.GetBatch()
					if derr := columnbatch.DecodeWideStripeChunkInto(b, db.stripe, start, cr, dimCols); derr != nil {
						columnbatch.PutBatch(b)
						return derr
					}
					db.decoded = append(db.decoded, b)
				}
			}
			if len(residual) > 0 {
				if db.selMap == nil {
					db.hasSel = true
					db.selMap = make([]bool, v.Rows())
					for r := 0; r < v.Rows(); r++ {
						db.selMap[r] = true
					}
				}
				anyDim := false
				for r := 0; r < v.Rows(); r++ {
					if !db.selMap[r] {
						continue
					}
					b := db.decoded[r/columnbatch.MaxBatchRows]
					lr := r % columnbatch.MaxBatchRows
					if evalResidualRow(b, lr, dimPos, residual) {
						anyDim = true
					} else {
						db.selMap[r] = false
					}
				}
				if !anyDim {
					for _, b := range db.decoded {
						columnbatch.PutBatch(b)
					}
					return nil
				}
			}
			// If dim join column is not already in dimCols and block is small,
			// decode join col once so unique-PK/name dimensions (encoded as EncPlain/EncFSST)
			// can still probe compressed fact EncDict/EncRLE/EncConst stripes with zero
			// fact string decompression.
			if _, inDim := dimPos[spec.DimCol]; !inDim && v.Rows() <= 256 {
				jc := []int{spec.DimCol}
				for start := 0; start < v.Rows(); start += columnbatch.MaxBatchRows {
					cr := min(columnbatch.MaxBatchRows, v.Rows()-start)
					b := columnbatch.GetBatch()
					if derr := columnbatch.DecodeWideStripeChunkInto(b, db.stripe, start, cr, jc); derr != nil {
						columnbatch.PutBatch(b)
						return derr
					}
					db.joinCols = append(db.joinCols, b)
				}
			}
			dimBlocks = append(dimBlocks, db)
			return nil
		})
		if errors.Is(err, errColumnarNeedFallback) || dimDeclined {
			for i := range dimBlocks {
				for _, b := range dimBlocks[i].decoded {
					columnbatch.PutBatch(b)
				}
				for _, b := range dimBlocks[i].joinCols {
					columnbatch.PutBatch(b)
				}
			}
			return Cursor{}, false, nil
		}
		if err != nil {
			for i := range dimBlocks {
				for _, b := range dimBlocks[i].decoded {
					columnbatch.PutBatch(b)
				}
				for _, b := range dimBlocks[i].joinCols {
					columnbatch.PutBatch(b)
				}
			}
			return Cursor{}, true, err
		}
	}
	defer func() {
		for i := range dimBlocks {
			for _, b := range dimBlocks[i].decoded {
				columnbatch.PutBatch(b)
			}
			for _, b := range dimBlocks[i].joinCols {
				columnbatch.PutBatch(b)
			}
		}
	}()

	// Empty dim => zero inner-join rows (single-row agg emits 1 row of COUNT=0 / NULL).
	if len(dimBlocks) == 0 {
		return finalizeEmptyJoinResult(e, sc, spec, isAgg)
	}

	dimValCol := func(db *dimBlockData, colIdx int, row int) (*columnbatch.Column, int) {
		slot := dimPos[colIdx]
		chunk := row / columnbatch.MaxBatchRows
		local := row % columnbatch.MaxBatchRows
		return &db.decoded[chunk].Cols[slot], local
	}

	// Per-worker state for parallel fact scan + compressed dict join.
	type joinGroupEntry struct {
		key  columnarGroupKeyVal
		aggs []columnarAggState
	}
	type joinWorkerState struct {
		cSc      CompressedExecScratch
		single   []columnarAggState
		groups   []joinGroupEntry
		groupIdx map[uint64][]int
		arena    []byte
		projVals [][]columnarGroupKeyVal
		pairs    uint64
		declined bool
	}

	workers := spec.Workers
	if workers < 1 {
		workers = 1
	}
	if len(spec.FactSnaps) <= 1 {
		workers = 1
	} else if workers > len(spec.FactSnaps) {
		workers = len(spec.FactSnaps)
	}
	jws := make([]joinWorkerState, workers)
	defer func() {
		for w := range jws {
			jws[w].cSc.Release()
		}
	}()
	for w := range jws {
		if isAgg {
			jws[w].single = make([]columnarAggState, nOut)
			for i := range spec.Outputs {
				jws[w].single[i].reset(joinAggKindToQuery(spec.Outputs[i].Kind))
			}
			if spec.Grouped {
				jws[w].groupIdx = make(map[uint64][]int)
			}
		}
	}

	getOrCreateGroup := func(jw *joinWorkerState, kv columnarGroupKeyVal) int {
		h := hashJoinKeyVal(kv, jw.arena)
		bucket := jw.groupIdx[h]
		for _, idx := range bucket {
			if joinKeyEqual(jw.groups[idx].key, kv, jw.arena, jw.arena) {
				return idx
			}
		}
		idx := len(jw.groups)
		aggs := make([]columnarAggState, nOut)
		for i := range spec.Outputs {
			aggs[i].reset(joinAggKindToQuery(spec.Outputs[i].Kind))
		}
		jw.groups = append(jw.groups, joinGroupEntry{key: kv, aggs: aggs})
		jw.groupIdx[h] = append(bucket, idx)
		return idx
	}

	cScs := make([]*CompressedExecScratch, workers)
	for w := range jws {
		cScs[w] = &jws[w].cSc
	}

	// Precompute if we need to materialize ANY fact columns.
	needFactCols := len(factCols) > 0
	isCountOnly := isAgg && !spec.Grouped
	if isCountOnly {
		for i := range spec.Outputs {
			if spec.Outputs[i].Kind != JoinOutputCountStar {
				isCountOnly = false
				break
			}
		}
	}

	cs, scanErr := scanWideSnapshotsParallel(spec.FactSnaps, workers, spec.FactPreds, cScs,
		func(wIdx int, v *durable.ColumnarRawBlockView, factStripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			jw := &jws[wIdx]
			hasResidual := len(residual) > 0
			blockCountOnly := isCountOnly && !hasResidual
			if err := e.Workspace.checkCanceled(); err != nil {
				return err
			}

			// Keep matched (dimBlockIdx, buildRow, probeRow) pairs across all dim blocks.
			var matched []columnbatch.JoinPair
			var matchedDim []int
			emitPair := func(di int, br, pr uint32, db *dimBlockData) {
				if db.hasSel && (int(br) >= len(db.selMap) || !db.selMap[br]) {
					return
				}
				if hasSel {
					if _, found := slices.BinarySearch(sel, pr); !found {
						return
					}
				}
				if blockCountOnly {
					for ci := range spec.Outputs {
						jw.single[ci].count++
					}
					jw.pairs++
					return
				}
				matched = append(matched, columnbatch.JoinPair{BuildRow: br, ProbeRow: pr})
				matchedDim = append(matchedDim, di)
				if !hasResidual {
					jw.pairs++
				}
			}
			for di := range dimBlocks {
				db := &dimBlocks[di]
				ok, merr := columnbatch.BuildEncodedDictCodeMap(
					db.stripe, spec.DimCol, factStripe, spec.FactCol,
					&jw.cSc.codeMap, &jw.cSc.opScratch,
				)
				if merr != nil {
					return merr
				}
				if ok {
					pairs, jok, jerr := columnbatch.JoinEncodedDictStripes(
						db.stripe, spec.DimCol, factStripe, spec.FactCol,
						columnbatch.JoinInner, &jw.cSc.codeMap, jw.cSc.joinPairs, &jw.cSc.opScratch,
					)
					if jerr != nil {
						return jerr
					}
					if !jok {
						jw.declined = true
						return errColumnarNeedFallback
					}
					jw.cSc.joinPairs = pairs
					for i := range pairs {
						emitPair(di, pairs[i].BuildRow, pairs[i].ProbeRow, db)
					}
					continue
				}

				// Star-schema fallback: dimension tables frequently have unique
				// PK/name strings (encoded as EncPlain/EncFSST rather than EncDict).
				// Probe each non-null dim value directly into the compressed fact
				// stripe via FilterEncodedDictEq / FilterEncodedInt64Range (zero
				// fact string decompression!).
				if db.rows > 256 {
					jw.declined = true
					return errColumnarNeedFallback
				}
				var getDimJoinCol func(row int) (*columnbatch.Column, int)
				if slot, ok := dimPos[spec.DimCol]; ok {
					getDimJoinCol = func(row int) (*columnbatch.Column, int) {
						return &db.decoded[row/columnbatch.MaxBatchRows].Cols[slot], row % columnbatch.MaxBatchRows
					}
				} else if len(db.joinCols) > 0 {
					getDimJoinCol = func(row int) (*columnbatch.Column, int) {
						return &db.joinCols[row/columnbatch.MaxBatchRows].Cols[0], row % columnbatch.MaxBatchRows
					}
				} else {
					jw.declined = true
					return errColumnarNeedFallback
				}
				for br := 0; br < db.rows; br++ {
					if db.hasSel && (br >= len(db.selMap) || !db.selMap[br]) {
						continue
					}
					dc, dl := getDimJoinCol(br)
					if dc.IsNull(dl) {
						continue
					}
					var (
						hits    []uint32
						handled bool
						ferr    error
					)
					switch dc.Type {
					case columnbatch.TypeBytes:
						hits, handled, ferr = columnbatch.FilterEncodedDictEq(
							factStripe, spec.FactCol, dc.Bytes(dl), jw.cSc.predSel, &jw.cSc.opScratch,
						)
					case columnbatch.TypeInt64, columnbatch.TypeDecimal:
						v := dc.I64[dl]
						hits, handled, ferr = columnbatch.FilterEncodedInt64Range(
							factStripe, spec.FactCol, v, v, true, true, jw.cSc.predSel, &jw.cSc.opScratch,
						)
					default:
						handled = false
					}
					if ferr != nil {
						return ferr
					}
					if !handled {
						jw.declined = true
						return errColumnarNeedFallback
					}
					jw.cSc.predSel = hits
					for _, pr := range hits {
						emitPair(di, uint32(br), pr, db)
					}
				}
			}
			if blockCountOnly || len(matched) == 0 {
				return nil
			}

			// Sort matched pairs by ProbeRow so each <= 4096-row fact chunk decodes at most once.
			if len(matched) > 1 && needFactCols {
				idx := make([]int, len(matched))
				for i := range idx {
					idx[i] = i
				}
				slices.SortFunc(idx, func(a, b int) int {
					return cmp.Compare(matched[a].ProbeRow, matched[b].ProbeRow)
				})
				sm := make([]columnbatch.JoinPair, len(matched))
				sd := make([]int, len(matched))
				for i, orig := range idx {
					sm[i] = matched[orig]
					sd[i] = matchedDim[orig]
				}
				matched = sm
				matchedDim = sd
			}

			// Cache decoded fact chunk on demand.
			var factBatch *columnbatch.Batch
			curChunkStart := -1
			ensureFactChunk := func(probeRow int) (int, error) {
				chunkStart := (probeRow / columnbatch.MaxBatchRows) * columnbatch.MaxBatchRows
				if chunkStart != curChunkStart {
					chunkRows := min(columnbatch.MaxBatchRows, v.Rows()-chunkStart)
					factBatch = jw.cSc.ensureDecodeBatch()
					if derr := columnbatch.DecodeWideStripeChunkInto(factBatch, factStripe, chunkStart, chunkRows, factCols); derr != nil {
						return 0, derr
					}
					curChunkStart = chunkStart
				}
				return probeRow - curChunkStart, nil
			}
			factValCol := func(colIdx int, probeRow int) (*columnbatch.Column, int, error) {
				local, derr := ensureFactChunk(probeRow)
				if derr != nil {
					return nil, 0, derr
				}
				return &factBatch.Cols[factPos[colIdx]], local, nil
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
					if !evalResidualRow(factBatch, local, factPos, residual) {
						continue
					}
					jw.pairs++
				}

				if !isAgg {
					rowVals := make([]columnarGroupKeyVal, nOut)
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
					jw.projVals = append(jw.projVals, rowVals)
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
					gIdx := getOrCreateGroup(jw, kv)
					aggs = jw.groups[gIdx].aggs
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
	for w := range jws {
		if jws[w].declined {
			return Cursor{}, false, nil
		}
		totalPairs += jws[w].pairs
	}

	r := &e.Result
	headers := make([]string, nOut)
	for i := range spec.Outputs {
		headers[i] = spec.Outputs[i].Header
	}
	var rows [][]Cell
	if !isAgg {
		for w := range jws {
			jw := &jws[w]
			for ri := range jw.projVals {
				rowVals := jw.projVals[ri]
				row := make([]Cell, nOut)
				for ci := 0; ci < nOut; ci++ {
					row[ci] = columnarGroupKeyCell(&rowVals[ci], jw.arena, r)
				}
				rows = append(rows, row)
			}
		}
	} else if !spec.Grouped {
		merged := make([]columnarAggState, nOut)
		for i := range spec.Outputs {
			merged[i].reset(joinAggKindToQuery(spec.Outputs[i].Kind))
		}
		for w := range jws {
			for i := range spec.Outputs {
				if !mergeColumnarAggState(&merged[i], &jws[w].single[i]) {
					return Cursor{}, false, nil
				}
			}
		}
		row := make([]Cell, nOut)
		for i := range spec.Outputs {
			cell, err := finalizeColumnarAggCell(&merged[i], &e.Workspace, r)
			if err != nil {
				return Cursor{}, true, err
			}
			row[i] = cell
		}
		rows = [][]Cell{row}
	} else {
		var mergedGroups []joinGroupEntry
		mergedIdx := make(map[uint64][]int)
		var mergedArena []byte
		for w := range jws {
			jw := &jws[w]
			for gi := range jw.groups {
				ge := &jw.groups[gi]
				kv := ge.key
				if !kv.isNull && kv.typ == columnbatch.TypeBytes {
					off := len(mergedArena)
					mergedArena = append(mergedArena, jw.arena[kv.strOff:kv.strOff+kv.strLen]...)
					kv.strOff = off
				}
				h := hashJoinKeyVal(kv, mergedArena)
				found := -1
				for _, idx := range mergedIdx[h] {
					if joinKeyEqual(mergedGroups[idx].key, kv, mergedArena, mergedArena) {
						found = idx
						break
					}
				}
				if found < 0 {
					aggs := make([]columnarAggState, nOut)
					copy(aggs, ge.aggs)
					found = len(mergedGroups)
					mergedGroups = append(mergedGroups, joinGroupEntry{key: kv, aggs: aggs})
					mergedIdx[h] = append(mergedIdx[h], found)
				} else {
					for i := range spec.Outputs {
						if spec.Outputs[i].Kind == JoinOutputGroupKey {
							continue
						}
						if !mergeColumnarAggState(&mergedGroups[found].aggs[i], &ge.aggs[i]) {
							return Cursor{}, false, nil
						}
					}
				}
			}
		}
		rows = make([][]Cell, len(mergedGroups))
		for gi := range mergedGroups {
			ge := &mergedGroups[gi]
			row := make([]Cell, nOut)
			for i := range spec.Outputs {
				if spec.Outputs[i].Kind == JoinOutputGroupKey {
					row[i] = columnarGroupKeyCell(&ge.key, mergedArena, r)
				} else {
					cell, err := finalizeColumnarAggCell(&ge.aggs[i], &e.Workspace, r)
					if err != nil {
						return Cursor{}, true, err
					}
					row[i] = cell
				}
			}
			rows[gi] = row
		}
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
