package query

import (
	"errors"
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
	verified    columnbatch.VerifiedStripe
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
	join        joinExecScratch
	tbResult    columnbatch.TimeBucketDictResult
	tbDeclined  bool
	tbScratch   tbMergeScratch
	parArena    []byte
	parOffs     []uint64
	parRows     []int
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
				pat = byteview.Bytes(p.Pattern)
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

const sparseDecodeThreshold = 256
const maxUnboundedOrderRows = 65536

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
		for _, ci := range projCols {
			if !slices.Contains(needCols, ci) {
				needCols = append(needCols, ci)
			}
		}
		for i := range residual {
			ci := residual[i].Col
			if !slices.Contains(needCols, ci) {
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
						if evalResidualRow(dst, r, needCols, residual) {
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
				if len(residual) == 0 || evalResidualRow(dst, localRow, needCols, residual) {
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

	var statsBuf [64]CompressedExecStats
	var errBuf [64]error
	var perWorkerStats []CompressedExecStats
	var perWorkerErr []error
	if workers <= len(statsBuf) {
		perWorkerStats = statsBuf[:workers]
		perWorkerErr = errBuf[:workers]
	} else {
		perWorkerStats = make([]CompressedExecStats, workers)
		perWorkerErr = make([]error, workers)
	}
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

// scanWideBlocksParallel executes fn over every non-skipped block across snaps.
// When len(snaps) == 1 and workers > 1, it collects non-skipped blocks and
// fans out across bounded per-query workers whenever blockCount >= 2.
func scanWideBlocksParallel(
	snaps []*durable.Snapshot,
	workers int,
	preds []CompressedPredicate,
	workerScratches []*CompressedExecScratch,
	fn func(workerIdx int, blockRows int, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error,
) (CompressedExecStats, error) {
	if len(snaps) != 1 || workers <= 1 || len(workerScratches) <= 1 {
		return scanWideSnapshotsParallel(snaps, workers, preds, workerScratches,
			func(wIdx int, v *durable.ColumnarRawBlockView, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
				return fn(wIdx, v.Rows(), stripe, sel, hasSel, residual)
			})
	}
	snap := snaps[0]
	var totalStats CompressedExecStats
	if snap == nil || snap.Len() == 0 {
		return totalStats, nil
	}
	coord := workerScratches[0]
	parArena := coord.parArena[:0]
	parOffs := append(coord.parOffs[:0], 0)
	bRows := coord.parRows[:0]
	err := snap.ScanColumnarRawStripesInto(&coord.rawScan, func(v *durable.ColumnarRawBlockView) error {
		totalStats.BlocksTotal++
		rows := uint64(v.Rows())
		totalStats.RowsTotal += rows
		if skip, viaVTT1 := canSkipBlock(v.SkipMeta(), preds); skip {
			if viaVTT1 {
				totalStats.BlocksSkippedVTT1++
			} else {
				totalStats.BlocksSkippedMinMax++
			}
			totalStats.RowsSkipped += rows
			return nil
		}
		totalStats.BlocksScanned++
		totalStats.RowsScanned += rows
		if v.HasStripeOverflow() {
			totalStats.OverflowBlocksRead++
		} else {
			totalStats.InlineBlocksRead++
		}
		stripe, merr := v.MaterializeStripeInto(coord.stripeBuf)
		if merr != nil {
			return merr
		}
		if v.HasStripeOverflow() {
			coord.stripeBuf = stripe
		}
		parArena = append(parArena, stripe...)
		parOffs = append(parOffs, uint64(len(parArena)))
		bRows = append(bRows, v.Rows())
		return nil
	})
	coord.parArena = parArena
	coord.parOffs = parOffs
	coord.parRows = bRows
	if err != nil {
		return totalStats, err
	}
	nBlocks := len(bRows)
	if nBlocks == 0 {
		return totalStats, nil
	}
	processBlock := func(wIdx int, sc *CompressedExecScratch, bi int) (uint64, error) {
		stripe := parArena[parOffs[bi]:parOffs[bi+1]]
		rows := bRows[bi]
		var (
			sel      []uint32
			hasSel   bool
			residual []CompressedPredicate
			merr     error
		)
		if len(preds) > 0 {
			sel, hasSel, residual, merr = evalCompressedPreds(stripe, rows, preds, sc)
			if merr != nil {
				return 0, merr
			}
			if hasSel && len(sel) == 0 {
				return 0, nil
			}
		}
		var matched uint64
		if hasSel {
			matched = uint64(len(sel))
		} else {
			matched = uint64(rows)
		}
		return matched, fn(wIdx, rows, stripe, sel, hasSel, residual)
	}
	if nBlocks == 1 {
		matched, perr := processBlock(0, coord, 0)
		totalStats.RowsMatched += matched
		return totalStats, perr
	}
	effWorkers := workers
	if effWorkers > nBlocks {
		effWorkers = nBlocks
	}
	if effWorkers > len(workerScratches) {
		effWorkers = len(workerScratches)
	}
	var matchedBuf [64]uint64
	var errBuf [64]error
	var perWorkerMatched []uint64
	var perWorkerErr []error
	if effWorkers <= len(matchedBuf) {
		perWorkerMatched = matchedBuf[:effWorkers]
		perWorkerErr = errBuf[:effWorkers]
	} else {
		perWorkerMatched = make([]uint64, effWorkers)
		perWorkerErr = make([]error, effWorkers)
	}
	var wg sync.WaitGroup
	for w := 0; w < effWorkers; w++ {
		wg.Add(1)
		go func(workerIdx int) {
			defer wg.Done()
			sc := workerScratches[workerIdx]
			for bi := workerIdx; bi < nBlocks; bi += effWorkers {
				m, perr := processBlock(workerIdx, sc, bi)
				perWorkerMatched[workerIdx] += m
				if perr != nil {
					perWorkerErr[workerIdx] = perr
					return
				}
			}
		}(w)
	}
	wg.Wait()
	var firstErr error
	for w := 0; w < effWorkers; w++ {
		totalStats.RowsMatched += perWorkerMatched[w]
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

func (p *plan) canRunColumnarUnboundedOrder() bool {
	if len(p.order) == 0 || p.grouped || p.singleRow || p.hasLimit {
		return false
	}
	if len(p.joins) != 0 || len(p.marks) != 0 || p.matchCount != 0 || p.correlationSlots != 0 || p.tinTopK.set {
		return false
	}
	if p.runtimeSQLPaths {
		return false
	}
	for i := range p.order {
		if p.order[i].value < 0 {
			return false
		}
	}
	for i := range p.columns {
		if p.columns[i].value < 0 {
			return false
		}
	}
	for i := range p.valuePaths {
		if !p.valuePaths[i].topLevel {
			return false
		}
	}
	for i := range p.numPaths {
		if !p.numPaths[i].topLevel {
			return false
		}
	}
	if p.where != nil && !canColumnarPredicate(p.where) {
		return false
	}
	return true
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
	} else if p.canRunColumnarUnboundedOrder() {
		projCols := p.buildColumnarProjection(colNames, sc)
		handled, err := p.runMultiColumnarTopN(e, snaps, projCols, preds, hasUnhandled, sc, stats)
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
