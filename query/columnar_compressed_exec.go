package query

import (
	"errors"
	"math/bits"
	"slices"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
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
	PredBytesIn
	PredInt64In
	PredIsNull
	PredIsNotNull
	PredBytesNotIn
	PredInt64NotIn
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
	BytesIn         [][]byte
	I64In           []int64
	Pattern         string
	PatternBytes    []byte // optional pre-converted bytes for 0-alloc skip probes
	CaseInsensitive bool
	Tokens          [][]byte
}

// CompressedExecStats reports block-skip and row-selectivity counters for a
// compressed-domain query execution.
type CompressedExecStats struct {
	BlocksTotal             int
	BlocksSkippedMinMax     int
	BlocksSkippedVTT1       int
	BlocksScanned           int
	OverflowBlocksRead      int
	InlineBlocksRead        int
	RowsTotal               uint64
	RowsSkipped             uint64
	RowsScanned             uint64
	RowsMatched             uint64
	StripeValidations       uint64
	StripeValidationBytes   uint64
	JITHits                 uint64
	JITDeclines             uint64
	JoinFreqFastPath        uint64
	JoinPairsEmitted        uint64
	DictEntriesEvaluated    uint64
	FactStringsExpanded     uint64
	FullColumnsDecoded      uint64
	NumericValuesUnpacked   uint64
	DirectEncodedAggStripes uint64
	OutputGroups            uint64
}

// ColumnarCompressedStats returns the block-skip and row-selectivity counters
// from the most recent columnar execution on e.
func (e *Exec) ColumnarCompressedStats() CompressedExecStats {
	if e == nil || e.file.columnar == nil {
		return CompressedExecStats{}
	}
	return e.file.columnar.compressedStats
}

func (dst *CompressedExecStats) add(src CompressedExecStats) {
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
	dst.StripeValidations += src.StripeValidations
	dst.StripeValidationBytes += src.StripeValidationBytes
	dst.JITHits += src.JITHits
	dst.JITDeclines += src.JITDeclines
	dst.JoinFreqFastPath += src.JoinFreqFastPath
	dst.JoinPairsEmitted += src.JoinPairsEmitted
	dst.DictEntriesEvaluated += src.DictEntriesEvaluated
	dst.FactStringsExpanded += src.FactStringsExpanded
	dst.FullColumnsDecoded += src.FullColumnsDecoded
	dst.NumericValuesUnpacked += src.NumericValuesUnpacked
	dst.DirectEncodedAggStripes += src.DirectEncodedAggStripes
	dst.OutputGroups += src.OutputGroups
}

// CompressedExecScratch owns reusable scratch buffers so steady-state
// compressed-domain skip/filter/join/aggregate runs execute at 0 allocs/op.
// Not safe for concurrent use by multiple goroutines.
type CompressedExecScratch struct {
	rawScan               durable.ColumnarRawScanScratch
	rawParScan            durable.ColumnarRawParallelScanScratch
	stripeBuf             []byte
	opScratch             columnbatch.CompressedOpScratch
	verified              columnbatch.VerifiedStripe
	jitNullBuf            [4][]uint64
	sel                   []uint32
	predSel               []uint32
	nextSel               []uint32
	chunkSel              []uint32
	codeMap               columnbatch.EncodedDictCodeMap
	joinPairs             []columnbatch.JoinPair
	timeBuckets           []columnbatch.TimeBucketCount
	decodeBatch           *columnbatch.Batch
	i64FactKeys           *columnbatch.Batch
	projCols              []int
	residual              []CompressedPredicate
	predOrder             []int
	join                  joinExecScratch
	tbResult              columnbatch.TimeBucketDictResult
	tbDeclined            bool
	tbScratch             tbMergeScratch
	parArena              []byte
	parOffs               []uint64
	parRows               []int
	parErrs               []error
	parStats              []CompressedExecStats
	parWG                 sync.WaitGroup
	rawParDispatch        rawBlockDispatch
	projResults           []Result
	topKCache             *columnarTopKCache
	stripeValidations     uint64
	stripeValidationBytes uint64
	verifyProjected       bool
	verifyUseMask         bool
	verifyMask            uint64
	verifyCols            []int
}

type wideBlockFn func(workerIdx int, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error

type wideBlockCtxFn func(ctx any, workerIdx int, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error

type rawBlockFn func(workerIdx int, v *durable.ColumnarRawBlockView, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error

type rawBlockCtxFn func(ctx any, workerIdx int, v *durable.ColumnarRawBlockView, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error

type rawBlockDispatch struct {
	preds           []CompressedPredicate
	workerScratches []*CompressedExecScratch
	workerStats     []CompressedExecStats
	ctx             any
	fn              wideBlockFn
	ctxFn           wideBlockCtxFn
	rawFn           rawBlockFn
	rawCtxFn        rawBlockCtxFn
}

func (d *rawBlockDispatch) clearRefs() {
	*d = rawBlockDispatch{}
}

func (sc *CompressedExecScratch) setVerifyCols(preds []CompressedPredicate, cols []int) {
	sc.verifyProjected = true
	sc.verifyUseMask = true
	sc.verifyMask = 0
	for i := range preds {
		c := preds[i].Col
		if c < 0 {
			sc.clearVerifyCols()
			return
		}
		if c < 64 {
			sc.verifyMask |= uint64(1) << uint(c)
		} else {
			sc.verifyUseMask = false
		}
	}
	for _, c := range cols {
		if c < 0 {
			sc.clearVerifyCols()
			return
		}
		if c < 64 {
			sc.verifyMask |= uint64(1) << uint(c)
		} else {
			sc.verifyUseMask = false
		}
	}
	if sc.verifyUseMask {
		sc.verifyCols = sc.verifyCols[:0]
		return
	}
	if sc.verifyCols == nil {
		sc.verifyCols = []int{}
	} else {
		sc.verifyCols = sc.verifyCols[:0]
	}
	for m := sc.verifyMask; m != 0; m &= m - 1 {
		sc.verifyCols = append(sc.verifyCols, bits.TrailingZeros64(m))
	}
	for i := range preds {
		if c := preds[i].Col; c >= 64 {
			addJoinCol(&sc.verifyCols, c)
		}
	}
	for _, c := range cols {
		if c >= 64 {
			addJoinCol(&sc.verifyCols, c)
		}
	}
}

func (sc *CompressedExecScratch) clearVerifyCols() {
	sc.verifyProjected = false
	sc.verifyUseMask = false
	sc.verifyMask = 0
	sc.verifyCols = sc.verifyCols[:0]
}

func openStripeOnce(sc *CompressedExecScratch, stripe []byte) error {
	if sc.verifyProjected {
		if sc.verifyUseMask {
			err := columnbatch.OpenProjectedStripeMask(stripe, sc.verifyMask, &sc.verified)
			if err == nil {
				sc.stripeValidations++
				sc.stripeValidationBytes += uint64(len(stripe))
				return nil
			}
			if !errors.Is(err, columnbatch.ErrBoundsExceeded) {
				return err
			}
			// Fallback for >64-column stripes where all projected cols are < 64.
			var buf [64]int
			n := 0
			for m := sc.verifyMask; m != 0; m &= m - 1 {
				buf[n] = bits.TrailingZeros64(m)
				n++
			}
			err = columnbatch.OpenProjectedStripe(stripe, buf[:n], &sc.verified)
			if err == nil {
				sc.stripeValidations++
				sc.stripeValidationBytes += uint64(len(stripe))
				return nil
			}
			if !errors.Is(err, columnbatch.ErrBoundsExceeded) {
				return err
			}
		} else if sc.verifyCols != nil {
			err := columnbatch.OpenProjectedStripe(stripe, sc.verifyCols, &sc.verified)
			if err == nil {
				sc.stripeValidations++
				sc.stripeValidationBytes += uint64(len(stripe))
				return nil
			}
			if !errors.Is(err, columnbatch.ErrBoundsExceeded) {
				return err
			}
		}
	}
	if err := columnbatch.OpenVerifiedStripe(stripe, &sc.verified); err != nil {
		return err
	}
	sc.stripeValidations++
	sc.stripeValidationBytes += uint64(len(stripe))
	return nil
}

// releaseStripe runs before returning an inline page lease or reusing the
// staging arena. The worker owns counts and offsets, but its dictionary
// views borrow the encoded stripe and residuals borrow predicate inputs.
func (sc *CompressedExecScratch) releaseStripe() {
	sc.verified.Clear()
	clear(sc.residual)
	sc.residual = sc.residual[:0]
	if sc.join.freqView.Rows != 0 {
		sc.join.freqView.DictLikeView = columnbatch.DictLikeView{}
	}
	if sc.join.probeDict.Rows != 0 {
		sc.join.probeDict = columnbatch.DictLikeView{}
	}
	if sc.join.probeFreqView.Rows != 0 {
		sc.join.probeFreqView.DictLikeView = columnbatch.DictLikeView{}
	}
}

func (sc *CompressedExecScratch) ensureDecodeBatch() *columnbatch.Batch {
	if sc.decodeBatch == nil {
		sc.decodeBatch = columnbatch.GetBatch()
	}
	return sc.decodeBatch
}

// Release returns pooled batches and drops retained work buffers. Call only
// after all scans using sc have returned. The scratch can then be reused.
func (sc *CompressedExecScratch) Release() {
	if sc == nil {
		return
	}
	sc.rawParScan.Release()
	sc.rawParDispatch.clearRefs()
	for i := range sc.projResults {
		sc.projResults[i].Release()
	}
	if sc.decodeBatch != nil {
		columnbatch.PutBatch(sc.decodeBatch)
	}
	if sc.i64FactKeys != nil {
		columnbatch.PutBatch(sc.i64FactKeys)
	}
	if sc.join.freqKeyBatch != nil {
		columnbatch.PutBatch(sc.join.freqKeyBatch)
	}
	releaseJoinBatches(sc.join.dimDecodedSpare)
	releaseJoinBatches(sc.join.dimJoinColsSpare)
	*sc = CompressedExecScratch{}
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
				pat = byteview.Bytes(p.Pattern)
			}
			if sm.CanSkipLike(p.Col, pat, p.CaseInsensitive) {
				return true, true
			}
		case PredBytesTokens:
			if sm.CanSkipTokens(p.Col, p.Tokens) {
				return true, true
			}
		case PredBytesIn:
			if len(p.BytesIn) > 0 {
				allSkip := true
				for _, b := range p.BytesIn {
					if !sm.CanSkipBytesEq(p.Col, b) {
						allSkip = false
						break
					}
				}
				if allSkip {
					return true, false
				}
			}
		case PredInt64In:
			if len(p.I64In) > 0 {
				allSkip := true
				for _, v := range p.I64In {
					if !sm.CanSkipInt64Range(p.Col, v, v, true, true) {
						allSkip = false
						break
					}
				}
				if allSkip {
					return true, false
				}
			}
		case PredIsNull:
			if _, _, hasNull, allNull, ok := sm.Int64Bounds(p.Col); ok && !allNull && !hasNull {
				return true, false
			}
		case PredIsNotNull, PredBytesNotIn:
			if _, _, _, allNull, ok := sm.Int64Bounds(p.Col); ok && allNull {
				return true, false
			}
		case PredInt64NotIn:
			if minV, maxV, _, allNull, ok := sm.Int64Bounds(p.Col); ok {
				if allNull || (minV == maxV && slices.Contains(p.I64In, minV)) {
					return true, false
				}
			}
		}
	}
	return false, false
}

const maxUnboundedOrderRows = 65536

func stackOrAlloc[T any](buf []T, n int) []T {
	if n <= len(buf) {
		return buf[:n]
	}
	return make([]T, n)
}

// ScanCompressedFiltered executes a 4-stage zero-decompression scan over snap:
//  1. Prune disjoint blocks via WSK1 min/max bounds & VTT1 Binary-Fuse3 filters
//     (zero PageOverflow reads for skipped blocks).
//  2. Evaluate conjunctive predicates directly on compressed stripe bytes.
//  3. Late-materialize ONLY projCols (plus any residual predicate columns) in
//     <= 4096-row chunks via VerifiedStripe.DecodeWideChunkWithScratchInto.
//  4. Invoke fn(batch, chunkSel) containing only surviving row indices.
//
// The caller owns preds and projCols through the scan. The batch and selection
// belong to sc and are valid only inside fn. Use distinct scratch for nested
// scans. A nil sc creates temporary scratch for this call.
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
	if sc == nil {
		sc = &CompressedExecScratch{}
		defer sc.Release()
	}
	sc.stripeValidations = 0
	sc.stripeValidationBytes = 0
	if projCols != nil {
		sc.setVerifyCols(preds, projCols)
		defer sc.clearVerifyCols()
	}

	err := snap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
		stripe, skip, err := recordAndMaterializeBlock(&stats, sc, v, preds)
		if err != nil || skip {
			return err
		}
		if err := openStripeOnce(sc, stripe); err != nil {
			return err
		}
		defer sc.releaseStripe()
		sel, hasSel, residual, matched, err := evalStripePreds(&sc.verified, v.Rows(), preds, sc)
		if err != nil || (hasSel && len(sel) == 0) {
			return err
		}

		// Fast path: count-only with zero residual predicates and zero projection.
		if len(residual) == 0 && fn == nil {
			stats.RowsMatched += matched
			return nil
		}

		// Build deduplicated decode column list covering projCols + any residual preds.
		needCols := sc.projCols[:0]
		for _, ci := range projCols {
			addJoinCol(&needCols, ci)
		}
		for i := range residual {
			addJoinCol(&needCols, residual[i].Col)
		}
		sc.projCols = needCols
		dst := sc.ensureDecodeBatch()

		total := v.Rows()
		decodedChunk := false
		emitChunk := func(chunkStart, chunkRows int, selSlice []uint32) error {
			if err := sc.verified.DecodeWideChunkWithScratchInto(dst, chunkStart, chunkRows, needCols, &sc.opScratch); err != nil {
				return err
			}
			if !decodedChunk {
				decodedChunk = true
				stats.FullColumnsDecoded += uint64(len(needCols))
			}
			sc.chunkSel = sc.chunkSel[:0]
			if selSlice == nil {
				for r := 0; r < chunkRows; r++ {
					if len(residual) == 0 || evalResidualRow(dst, r, needCols, residual) {
						sc.chunkSel = append(sc.chunkSel, uint32(r))
					}
				}
			} else {
				for _, sr := range selSlice {
					localRow := int(sr) - chunkStart
					if len(residual) == 0 || evalResidualRow(dst, localRow, needCols, residual) {
						sc.chunkSel = append(sc.chunkSel, uint32(localRow))
					}
				}
			}
			if len(sc.chunkSel) == 0 {
				return nil
			}
			stats.RowsMatched += uint64(len(sc.chunkSel))
			if fn != nil {
				return fn(dst, sc.chunkSel[:len(sc.chunkSel):len(sc.chunkSel)])
			}
			return nil
		}

		if !hasSel {
			for start := 0; start < total; start += columnbatch.MaxBatchRows {
				if err := emitChunk(start, min(columnbatch.MaxBatchRows, total-start), nil); err != nil {
					return err
				}
			}
			return nil
		}

		for si := 0; si < len(sel); {
			chunkStart := (int(sel[si]) / columnbatch.MaxBatchRows) * columnbatch.MaxBatchRows
			chunkEnd := min(chunkStart+columnbatch.MaxBatchRows, total)
			endIdx := si
			for endIdx < len(sel) && int(sel[endIdx]) < chunkEnd {
				endIdx++
			}
			if err := emitChunk(chunkStart, chunkEnd-chunkStart, sel[si:endIdx]); err != nil {
				return err
			}
			si = endIdx
		}
		return nil
	})
	stats.StripeValidations = sc.stripeValidations
	stats.StripeValidationBytes = sc.stripeValidationBytes
	return stats, err
}

func recordBlockMeta(
	st *CompressedExecStats,
	v *durable.ColumnarRawBlockView,
	preds []CompressedPredicate,
) (skip bool) {
	st.BlocksTotal++
	rows := uint64(v.Rows())
	st.RowsTotal += rows
	if canSkip, viaVTT1 := canSkipBlock(v.SkipMeta(), preds); canSkip {
		if viaVTT1 {
			st.BlocksSkippedVTT1++
		} else {
			st.BlocksSkippedMinMax++
		}
		st.RowsSkipped += rows
		return true
	}
	st.BlocksScanned++
	st.RowsScanned += rows
	if v.HasStripeOverflow() {
		st.OverflowBlocksRead++
	} else {
		st.InlineBlocksRead++
	}
	return false
}

func recordAndMaterializeBlock(
	st *CompressedExecStats,
	sc *CompressedExecScratch,
	v *durable.ColumnarRawBlockView,
	preds []CompressedPredicate,
) (stripe []byte, skip bool, err error) {
	if recordBlockMeta(st, v, preds) {
		return nil, true, nil
	}
	if sc.verifyProjected && sc.verifyUseMask && sc.verifyMask != 0 {
		stripe, err = v.MaterializeProjectedStripeInto(sc.stripeBuf, sc.verifyMask)
	} else {
		stripe, err = v.MaterializeStripeInto(sc.stripeBuf)
	}
	if err != nil {
		return nil, false, err
	}
	if v.HasStripeOverflow() {
		sc.stripeBuf = stripe
	}
	return stripe, false, nil
}

func evalStripePreds(
	vs *columnbatch.VerifiedStripe,
	rows int,
	preds []CompressedPredicate,
	sc *CompressedExecScratch,
) (sel []uint32, hasSel bool, residual []CompressedPredicate, matched uint64, err error) {
	if len(preds) > 0 {
		sel, hasSel, residual, err = evalCompressedPreds(vs, rows, preds, sc)
		if err != nil {
			return nil, false, nil, 0, err
		}
		if hasSel && len(sel) == 0 {
			return sel, true, residual, 0, nil
		}
	}
	if hasSel {
		return sel, true, residual, uint64(len(sel)), nil
	}
	return nil, false, residual, uint64(rows), nil
}

func runWideWorker(wg *sync.WaitGroup, workerIdx, workers, total int, work func(wIdx, i int) error, errs []error) {
	defer wg.Done()
	for i := workerIdx; i < total; i += workers {
		if err := work(workerIdx, i); err != nil {
			errs[workerIdx] = err
			return
		}
	}
}

func runWideWorkersWithBuffers(wg *sync.WaitGroup, errs []error, workers, total int, work func(wIdx, i int) error) error {
	if workers <= 1 {
		for i := 0; i < total; i++ {
			if err := work(0, i); err != nil {
				return err
			}
		}
		return nil
	}
	clear(errs[:workers])
	for w := 1; w < workers; w++ {
		wg.Add(1)
		go runWideWorker(wg, w, workers, total, work, errs)
	}
	for i := 0; i < total; i += workers {
		if err := work(0, i); err != nil {
			errs[0] = err
			break
		}
	}
	wg.Wait()
	for w := 0; w < workers; w++ {
		if errs[w] != nil {
			return errs[w]
		}
	}
	return nil
}

func runWideWorkers(workers, total int, work func(wIdx, i int) error) error {
	if workers <= 1 {
		for i := 0; i < total; i++ {
			if err := work(0, i); err != nil {
				return err
			}
		}
		return nil
	}
	var errBuf [64]error
	perWorkerErr := stackOrAlloc(errBuf[:], workers)
	var wg sync.WaitGroup
	return runWideWorkersWithBuffers(&wg, perWorkerErr, workers, total, work)
}

// scanWideSnapshotsParallel executes fn over every non-skipped block across snaps
// using a bounded per-query worker pool (zero background goroutines).
// Skip metadata (WSK1 min/max + VTT1 Binary-Fuse3) is checked BEFORE any
// overflow extent is read or any stripe byte is decompressed.
func scanOneWideSnapshot(
	workerIdx int,
	sc *CompressedExecScratch,
	snap *durable.Snapshot,
	preds []CompressedPredicate,
	fn func(workerIdx int, v *durable.ColumnarRawBlockView, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error,
) (CompressedExecStats, error) {
	var st CompressedExecStats
	if snap == nil || snap.Len() == 0 {
		return st, nil
	}
	err := snap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
		stripe, skip, merr := recordAndMaterializeBlock(&st, sc, v, preds)
		if merr != nil || skip {
			return merr
		}
		if merr := openStripeOnce(sc, stripe); merr != nil {
			return merr
		}
		defer sc.releaseStripe()
		vs := &sc.verified
		sel, hasSel, residual, matched, merr := evalStripePreds(vs, v.Rows(), preds, sc)
		if merr != nil || (hasSel && len(sel) == 0) {
			return merr
		}
		st.RowsMatched += matched
		return fn(workerIdx, v, vs, sel, hasSel, residual)
	})
	return st, err
}

func scanWideSnapshotsParallelCtx[C any](
	snaps []*durable.Snapshot,
	workers int,
	preds []CompressedPredicate,
	workerScratches []*CompressedExecScratch,
	ctx *C,
	fn func(ctx *C, workerIdx int, v *durable.ColumnarRawBlockView, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error,
) (CompressedExecStats, error) {
	if len(snaps) == 0 {
		return CompressedExecStats{}, nil
	}
	if len(snaps) == 1 && workers > 1 && len(workerScratches) > 1 {
		return scanWideSnapshotsParallel(snaps, workers, preds, workerScratches,
			func(wIdx int, v *durable.ColumnarRawBlockView, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
				return fn(ctx, wIdx, v, vs, sel, hasSel, residual)
			})
	}
	effWorkers := max(1, min(workers, len(snaps)))
	if effWorkers == 1 {
		var totalStats CompressedExecStats
		sc := workerScratches[0]
		sc.stripeValidations = 0
		sc.stripeValidationBytes = 0
		for i := range snaps {
			snap := snaps[i]
			if snap == nil || snap.Len() == 0 {
				continue
			}
			err := snap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
				stripe, skip, merr := recordAndMaterializeBlock(&totalStats, sc, v, preds)
				if merr != nil || skip {
					return merr
				}
				if merr := openStripeOnce(sc, stripe); merr != nil {
					return merr
				}
				defer sc.releaseStripe()
				vs := &sc.verified
				sel, hasSel, residual, matched, merr := evalStripePreds(vs, v.Rows(), preds, sc)
				if merr != nil || (hasSel && len(sel) == 0) {
					return merr
				}
				totalStats.RowsMatched += matched
				return fn(ctx, 0, v, vs, sel, hasSel, residual)
			})
			if err != nil {
				totalStats.StripeValidations += sc.stripeValidations
				totalStats.StripeValidationBytes += sc.stripeValidationBytes
				return totalStats, err
			}
		}
		totalStats.StripeValidations += sc.stripeValidations
		totalStats.StripeValidationBytes += sc.stripeValidationBytes
		return totalStats, nil
	}
	return scanWideSnapshotsParallel(snaps, workers, preds, workerScratches,
		func(wIdx int, v *durable.ColumnarRawBlockView, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			return fn(ctx, wIdx, v, vs, sel, hasSel, residual)
		})
}

func scanWideSnapshotsParallel(
	snaps []*durable.Snapshot,
	workers int,
	preds []CompressedPredicate,
	workerScratches []*CompressedExecScratch,
	fn func(workerIdx int, v *durable.ColumnarRawBlockView, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error,
) (CompressedExecStats, error) {
	if len(snaps) == 1 && workers > 1 && len(workerScratches) > 1 {
		return runRawWideSnapParallel(snaps[0], workers, preds, workerScratches, rawBlockDispatch{rawFn: fn})
	}
	var totalStats CompressedExecStats
	if len(snaps) == 0 {
		return totalStats, nil
	}
	workers = max(1, min(workers, len(snaps)))
	for w := 0; w < workers; w++ {
		workerScratches[w].stripeValidations = 0
		workerScratches[w].stripeValidationBytes = 0
	}
	if workers == 1 {
		sc := workerScratches[0]
		for i := range snaps {
			st, err := scanOneWideSnapshot(0, sc, snaps[i], preds, fn)
			totalStats.add(st)
			if err != nil {
				totalStats.StripeValidations += sc.stripeValidations
				totalStats.StripeValidationBytes += sc.stripeValidationBytes
				return totalStats, err
			}
		}
		totalStats.StripeValidations += sc.stripeValidations
		totalStats.StripeValidationBytes += sc.stripeValidationBytes
		return totalStats, nil
	}

	coord := workerScratches[0]
	if cap(coord.parStats) < workers {
		coord.parStats = make([]CompressedExecStats, workers)
	}
	perWorkerStats := coord.parStats[:workers]
	clear(perWorkerStats)
	if cap(coord.parErrs) < workers {
		coord.parErrs = make([]error, workers)
	}
	perWorkerErr := coord.parErrs[:workers]
	firstErr := runWideWorkersWithBuffers(&coord.parWG, perWorkerErr, workers, len(snaps), func(wIdx, i int) error {
		st, err := scanOneWideSnapshot(wIdx, workerScratches[wIdx], snaps[i], preds, fn)
		perWorkerStats[wIdx].add(st)
		return err
	})
	clear(perWorkerErr)
	for w := 0; w < workers; w++ {
		totalStats.add(perWorkerStats[w])
		totalStats.StripeValidations += workerScratches[w].stripeValidations
		totalStats.StripeValidationBytes += workerScratches[w].stripeValidationBytes
	}
	return totalStats, firstErr
}

func scanOneWideSnapshotBlocks(
	workerIdx int,
	sc *CompressedExecScratch,
	snap *durable.Snapshot,
	preds []CompressedPredicate,
	fn func(workerIdx int, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error,
) (CompressedExecStats, error) {
	var st CompressedExecStats
	if snap == nil || snap.Len() == 0 {
		return st, nil
	}
	err := snap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
		stripe, skip, merr := recordAndMaterializeBlock(&st, sc, v, preds)
		if merr != nil || skip {
			return merr
		}
		if merr := openStripeOnce(sc, stripe); merr != nil {
			return merr
		}
		defer sc.releaseStripe()
		vs := &sc.verified
		sel, hasSel, residual, matched, merr := evalStripePreds(vs, v.Rows(), preds, sc)
		if merr != nil || (hasSel && len(sel) == 0) {
			return merr
		}
		st.RowsMatched += matched
		return fn(workerIdx, v.Rows(), vs, sel, hasSel, residual)
	})
	return st, err
}

const defaultParallelStageBytes = 8 << 20

// parallelStageBudgetBytes bounds live copied staging memory per window in
// scanWideBlocksParallel and scanWideBlocksForAggJITCtx.
var parallelStageBudgetBytes = defaultParallelStageBytes

func runRawBlockCallback(rawCtx any, workerIdx int, v *durable.ColumnarRawBlockView) error {
	d := rawCtx.(*rawBlockDispatch)
	wSc := d.workerScratches[workerIdx]
	wStats := &d.workerStats[workerIdx]
	stripe, skip, merr := recordAndMaterializeBlock(wStats, wSc, v, d.preds)
	if merr != nil || skip {
		return merr
	}
	if merr := openStripeOnce(wSc, stripe); merr != nil {
		return merr
	}
	defer wSc.releaseStripe()
	vs := &wSc.verified
	rows := v.Rows()
	sel, hasSel, residual, matched, merr := evalStripePreds(vs, rows, d.preds, wSc)
	if merr != nil || (hasSel && len(sel) == 0) {
		return merr
	}
	wStats.RowsMatched += matched
	switch {
	case d.ctxFn != nil:
		return d.ctxFn(d.ctx, workerIdx, rows, vs, sel, hasSel, residual)
	case d.fn != nil:
		return d.fn(workerIdx, rows, vs, sel, hasSel, residual)
	case d.rawCtxFn != nil:
		return d.rawCtxFn(d.ctx, workerIdx, v, vs, sel, hasSel, residual)
	case d.rawFn != nil:
		return d.rawFn(workerIdx, v, vs, sel, hasSel, residual)
	default:
		return nil
	}
}

func runRawWideSnapParallel(
	snap *durable.Snapshot,
	workers int,
	preds []CompressedPredicate,
	workerScratches []*CompressedExecScratch,
	spec rawBlockDispatch,
) (CompressedExecStats, error) {
	var totalStats CompressedExecStats
	if snap == nil || snap.Len() == 0 {
		return totalStats, nil
	}
	maxWorkers := min(workers, len(workerScratches))
	coord := workerScratches[0]
	for w := range maxWorkers {
		workerScratches[w].stripeValidations = 0
		workerScratches[w].stripeValidationBytes = 0
	}
	if cap(coord.parStats) < maxWorkers {
		coord.parStats = make([]CompressedExecStats, maxWorkers)
	}
	perWorkerStats := coord.parStats[:maxWorkers]
	clear(perWorkerStats)

	d := &coord.rawParDispatch
	*d = spec
	d.preds = preds
	d.workerScratches = workerScratches
	d.workerStats = perWorkerStats
	err := snap.ScanColumnarRawStripesParallelCtxInto(&coord.rawParScan, maxWorkers, d, runRawBlockCallback)
	d.clearRefs()

	for w := range maxWorkers {
		totalStats.add(perWorkerStats[w])
		totalStats.StripeValidations += workerScratches[w].stripeValidations
		totalStats.StripeValidationBytes += workerScratches[w].stripeValidationBytes
	}
	return totalStats, err
}

func scanWideSnapshotsParallelRawCtx(
	snaps []*durable.Snapshot,
	workers int,
	preds []CompressedPredicate,
	workerScratches []*CompressedExecScratch,
	ctx any,
	fn rawBlockCtxFn,
) (CompressedExecStats, error) {
	if len(snaps) == 0 {
		return CompressedExecStats{}, nil
	}
	if len(snaps) == 1 && workers > 1 && len(workerScratches) > 1 {
		return runRawWideSnapParallel(snaps[0], workers, preds, workerScratches, rawBlockDispatch{ctx: ctx, rawCtxFn: fn})
	}
	var totalStats CompressedExecStats
	effWorkers := max(1, min(workers, len(snaps)))
	if effWorkers == 1 {
		sc := workerScratches[0]
		sc.stripeValidations = 0
		sc.stripeValidationBytes = 0
		for i := range snaps {
			snap := snaps[i]
			if snap == nil || snap.Len() == 0 {
				continue
			}
			err := snap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
				stripe, skip, merr := recordAndMaterializeBlock(&totalStats, sc, v, preds)
				if merr != nil || skip {
					return merr
				}
				if merr := openStripeOnce(sc, stripe); merr != nil {
					return merr
				}
				defer sc.releaseStripe()
				vs := &sc.verified
				sel, hasSel, residual, matched, merr := evalStripePreds(vs, v.Rows(), preds, sc)
				if merr != nil || (hasSel && len(sel) == 0) {
					return merr
				}
				totalStats.RowsMatched += matched
				return fn(ctx, 0, v, vs, sel, hasSel, residual)
			})
			if err != nil {
				totalStats.StripeValidations += sc.stripeValidations
				totalStats.StripeValidationBytes += sc.stripeValidationBytes
				return totalStats, err
			}
		}
		totalStats.StripeValidations += sc.stripeValidations
		totalStats.StripeValidationBytes += sc.stripeValidationBytes
		return totalStats, nil
	}
	return scanWideSnapshotsParallel(snaps, workers, preds, workerScratches,
		func(wIdx int, v *durable.ColumnarRawBlockView, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
			return fn(ctx, wIdx, v, vs, sel, hasSel, residual)
		})
}

func scanWideBlocksParallelCtx(
	snaps []*durable.Snapshot,
	workers int,
	preds []CompressedPredicate,
	workerScratches []*CompressedExecScratch,
	ctx any,
	fn wideBlockCtxFn,
) (CompressedExecStats, error) {
	if len(snaps) == 0 {
		return CompressedExecStats{}, nil
	}
	effWorkers := max(1, min(workers, len(snaps)))
	if len(snaps) != 1 && effWorkers == 1 || (len(snaps) == 1 && (workers <= 1 || len(workerScratches) <= 1)) {
		var totalStats CompressedExecStats
		sc := workerScratches[0]
		sc.stripeValidations = 0
		sc.stripeValidationBytes = 0
		for i := range snaps {
			snap := snaps[i]
			if snap == nil || snap.Len() == 0 {
				continue
			}
			err := snap.ScanColumnarRawStripesInto(&sc.rawScan, func(v *durable.ColumnarRawBlockView) error {
				stripe, skip, merr := recordAndMaterializeBlock(&totalStats, sc, v, preds)
				if merr != nil || skip {
					return merr
				}
				if merr := openStripeOnce(sc, stripe); merr != nil {
					return merr
				}
				defer sc.releaseStripe()
				vs := &sc.verified
				sel, hasSel, residual, matched, merr := evalStripePreds(vs, v.Rows(), preds, sc)
				if merr != nil || (hasSel && len(sel) == 0) {
					return merr
				}
				totalStats.RowsMatched += matched
				return fn(ctx, 0, v.Rows(), vs, sel, hasSel, residual)
			})
			if err != nil {
				totalStats.StripeValidations += sc.stripeValidations
				totalStats.StripeValidationBytes += sc.stripeValidationBytes
				return totalStats, err
			}
		}
		totalStats.StripeValidations += sc.stripeValidations
		totalStats.StripeValidationBytes += sc.stripeValidationBytes
		return totalStats, nil
	}
	if len(snaps) != 1 {
		return scanWideBlocksParallel(snaps, workers, preds, workerScratches,
			func(wIdx int, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
				return fn(ctx, wIdx, blockRows, vs, sel, hasSel, residual)
			})
	}
	return runRawWideSnapParallel(snaps[0], workers, preds, workerScratches, rawBlockDispatch{ctx: ctx, ctxFn: fn})
}

func scanWideBlocksParallel(
	snaps []*durable.Snapshot,
	workers int,
	preds []CompressedPredicate,
	workerScratches []*CompressedExecScratch,
	fn func(workerIdx int, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error,
) (CompressedExecStats, error) {
	if len(snaps) != 1 || workers <= 1 || len(workerScratches) <= 1 {
		var totalStats CompressedExecStats
		if len(snaps) == 0 {
			return totalStats, nil
		}
		effWorkers := max(1, min(workers, len(snaps)))
		if effWorkers == 1 {
			sc := workerScratches[0]
			sc.stripeValidations = 0
			sc.stripeValidationBytes = 0
			for i := range snaps {
				st, err := scanOneWideSnapshotBlocks(0, sc, snaps[i], preds, fn)
				totalStats.add(st)
				if err != nil {
					totalStats.StripeValidations += sc.stripeValidations
					totalStats.StripeValidationBytes += sc.stripeValidationBytes
					return totalStats, err
				}
			}
			totalStats.StripeValidations += sc.stripeValidations
			totalStats.StripeValidationBytes += sc.stripeValidationBytes
			return totalStats, nil
		}
		for w := range effWorkers {
			workerScratches[w].stripeValidations = 0
			workerScratches[w].stripeValidationBytes = 0
		}
		coord := workerScratches[0]
		if cap(coord.parStats) < effWorkers {
			coord.parStats = make([]CompressedExecStats, effWorkers)
		}
		perWorkerStats := coord.parStats[:effWorkers]
		clear(perWorkerStats)
		if cap(coord.parErrs) < effWorkers {
			coord.parErrs = make([]error, effWorkers)
		}
		perWorkerErr := coord.parErrs[:effWorkers]
		firstErr := runWideWorkersWithBuffers(&coord.parWG, perWorkerErr, effWorkers, len(snaps), func(wIdx, i int) error {
			st, err := scanOneWideSnapshotBlocks(wIdx, workerScratches[wIdx], snaps[i], preds, fn)
			perWorkerStats[wIdx].add(st)
			return err
		})
		clear(perWorkerErr)
		for w := range effWorkers {
			totalStats.add(perWorkerStats[w])
			totalStats.StripeValidations += workerScratches[w].stripeValidations
			totalStats.StripeValidationBytes += workerScratches[w].stripeValidationBytes
		}
		return totalStats, firstErr
	}
	return runRawWideSnapParallel(snaps[0], workers, preds, workerScratches, rawBlockDispatch{fn: fn})
}

// runMultiFileColumnarSourceInto executes a compiled plan across 0, 1, or N
// "VCSD" columnar snapshots directly over wide blocks in parallel across cores:
//  1. Skip pruning FIRST (WSK1 typed min/max + VTT1 Binary-Fuse3) — 0 overflow reads.
//  2. Zero-decompression WHERE evaluation via #2047 compressed operators.
//  3. Zero-decompression COUNT(*) / compressed aggregation & GROUP BY.
//  4. Late materialization of ONLY surviving chunks & projected columns.
func countNonEmptySnaps(snaps []*durable.Snapshot) (totalRows uint64, nonEmpty int) {
	for _, snap := range snaps {
		if snap != nil && snap.Len() > 0 {
			totalRows += snap.Len()
			nonEmpty++
		}
	}
	return totalRows, nonEmpty
}

func (p *plan) runMultiFileColumnarSourceInto(
	e *Exec,
	snaps []*durable.Snapshot,
	schema *ColumnarSchema,
) error {
	n, err := beginFileColumnarExec(e)
	if err != nil {
		return err
	}
	sc := e.file.ensureColumnar()
	sc.compressedStats = CompressedExecStats{}
	sc.singleSnapWide = false

	totalRows, nonEmpty := countNonEmptySnaps(snaps)
	stats := ExecStats{Workers: n.workers, RowsTotal: totalRows}
	if nonEmpty == 0 || totalRows == 0 {
		return p.runEmptyColumnarResult(e, 0)
	}

	var colNames []string
	if schema != nil && len(schema.Columns) > 0 {
		colNames = schema.Columns
	} else {
		for _, snap := range snaps {
			if snap == nil || snap.Len() == 0 {
				continue
			}
			names, hit, probeErr := sc.probeColumnarNames(snap)
			if probeErr != nil {
				return probeErr
			}
			if hit {
				colNames = names
				break
			}
		}
	}

	return p.runMultiFileColumnarSnapshots(e, snaps, colNames, schema, sc, stats)
}

func (s *fileColumnarScratch) ensureCompressedWorkers(n int) []*CompressedExecScratch {
	ws := s.ensureWorkers(n)
	s.cWorkerScs = resetSliceCap(s.cWorkerScs, n)
	for i := 0; i < n; i++ {
		wSc := &ws[i].cSc
		if s.cSc.verifyProjected {
			wSc.verifyProjected = true
			wSc.verifyUseMask = s.cSc.verifyUseMask
			wSc.verifyMask = s.cSc.verifyMask
			if s.cSc.verifyUseMask {
				wSc.verifyCols = wSc.verifyCols[:0]
			} else {
				if wSc.verifyCols == nil {
					wSc.verifyCols = make([]int, len(s.cSc.verifyCols))
					copy(wSc.verifyCols, s.cSc.verifyCols)
				} else {
					wSc.verifyCols = append(wSc.verifyCols[:0], s.cSc.verifyCols...)
				}
			}
		} else {
			wSc.clearVerifyCols()
		}
		s.cWorkerScs[i] = wSc
	}
	return s.cWorkerScs
}

func (s *fileColumnarScratch) clearAllVerifyCols() {
	s.cSc.clearVerifyCols()
	for i := range s.workers {
		s.workers[i].cSc.clearVerifyCols()
	}
}

func (p *plan) canRunColumnarUnboundedOrder() bool {
	if len(p.order) == 0 || p.grouped || p.singleRow || p.hasLimit {
		return false
	}
	if len(p.groupOrders) != 0 || len(p.joins) != 0 || len(p.marks) != 0 || p.matchCount != 0 || p.correlationSlots != 0 || p.tinTopK.set {
		return false
	}
	for i := range p.order {
		if p.order[i].value < 0 || p.order[i].sem != semanticDefault {
			return false
		}
	}
	for i := range p.columns {
		if p.columns[i].value < 0 {
			return false
		}
	}
	return p.canEvalColumnarPathsAndWhere()
}

func (p *plan) runMultiFileColumnarSnapshots(
	e *Exec,
	snaps []*durable.Snapshot,
	colNames []string,
	schema *ColumnarSchema,
	sc *fileColumnarScratch,
	stats ExecStats,
) error {
	sc.setSchemaSidecars(schema)
	preds, bytesIn, i64In, hasUnhandled, alwaysFalse := extractCompressedPredicatesInto(sc.cPreds, sc.cPredBytesIn, sc.cPredI64In, p.where, p.valuePaths, colNames, schema)
	sc.cPreds = preds
	sc.cPredBytesIn = bytesIn
	sc.cPredI64In = i64In
	// Workers consume literals synchronously. Do not retain the plan or
	// argument bytes across executions, including a declined fast path.
	defer clear(preds)
	defer clear(bytesIn)

	if alwaysFalse {
		return p.runEmptyColumnarResult(e, stats.RowsTotal)
	}
	defer sc.clearAllVerifyCols()

	if p.hasColumnarTextExtreme() && p.canEvalColumnarPathsAndWhere() {
		projCols := p.buildColumnarProjection(colNames, sc)
		sc.cSc.setVerifyCols(preds, projCols)
		handled, err := p.runColumnarSingleRowTextAgg(e, snaps, sc.singleSnapWide || len(snaps) > 1, projCols, preds, hasUnhandled, sc, stats)
		if handled {
			return err
		}
		if errors.Is(err, durable.ErrColumnarLeafMismatch) {
			return err
		}
	}

	if p.canRunColumnarFastPlan() {
		projCols := p.buildColumnarProjection(colNames, sc)
		sc.cSc.setVerifyCols(preds, projCols)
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
			if len(snaps) == 1 && !hasUnhandled && p.where == nil && len(preds) == 0 {
				handled, err = p.tryRunFileColumnarVCSDTextTopN(e, snaps[0], projCols, sc, stats)
			}
			if !handled && err == nil {
				handled, err = p.runMultiColumnarTopN(e, snaps, projCols, preds, hasUnhandled, sc, stats)
			}
		default:
			handled, err = p.runMultiColumnarProjection(e, snaps, projCols, preds, hasUnhandled, sc, stats)
		}
		if handled {
			return err
		}
		if errors.Is(err, durable.ErrColumnarLeafMismatch) {
			return err
		}
	} else if p.canRunColumnarUnboundedOrder() {
		projCols := p.buildColumnarProjection(colNames, sc)
		sc.cSc.setVerifyCols(preds, projCols)
		if p.hasLimit || len(preds) > 0 || hasUnhandled || stats.RowsTotal <= maxUnboundedOrderRows {
			var handled bool
			var err error
			if len(snaps) == 1 && !hasUnhandled && p.where != nil {
				handled, err = p.tryRunFileColumnarVCSDFilteredOrder(e, snaps[0], projCols, sc, stats)
			}
			if !handled && err == nil {
				handled, err = p.runMultiColumnarTopN(e, snaps, projCols, preds, hasUnhandled, sc, stats)
			}
			if handled {
				return err
			}
			if errors.Is(err, durable.ErrColumnarLeafMismatch) {
				return err
			}
		}
		handled, err := p.runColumnarFullOrder(e, snaps, sc.singleSnapWide || len(snaps) > 1, projCols, preds, hasUnhandled, sc, stats)
		if handled {
			return err
		}
		if errors.Is(err, durable.ErrColumnarLeafMismatch) {
			return err
		}
	} else if p.canRunColumnarFullOrder() {
		projCols := p.buildColumnarProjection(colNames, sc)
		sc.cSc.setVerifyCols(preds, projCols)
		handled, err := p.runColumnarFullOrder(e, snaps, sc.singleSnapWide || len(snaps) > 1, projCols, preds, hasUnhandled, sc, stats)
		if handled {
			return err
		}
		if errors.Is(err, durable.ErrColumnarLeafMismatch) {
			return err
		}
	}

	sc.clearAllVerifyCols()
	return p.runMultiColumnarFallback(e, snaps, colNames, preds, hasUnhandled, sc, stats)
}

func (e *Exec) finishMultiColumnarStats(sc *fileColumnarScratch, stats ExecStats, cs CompressedExecStats, workers int, projCols int, batches uint64, peakRows int) {
	sc.compressedStats = cs
	stats.RowsTotal = cs.RowsTotal
	stats.DataSkippedStripes = uint64(cs.BlocksSkippedMinMax + cs.BlocksSkippedVTT1)
	stats.DataSkippedRows = cs.RowsSkipped
	e.finishFileColumnarStats(stats, workers, projCols, cs.RowsScanned, batches, peakRows)
}
