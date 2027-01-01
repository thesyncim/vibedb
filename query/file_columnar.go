package query

import (
	"errors"
	"math"
	"runtime"
	"strconv"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	columnarMaxTopNLimit     = 65536
	columnarParallelMinRows  = 8192
	columnarPartMergeMinRows = 1024
)

var (
	errStopColumnarScan     = errors.New("query: stop columnar scan")
	errColumnarProbeHit     = errors.New("query: columnar probe hit")
	errColumnarNeedFallback = errors.New("query: columnar fallback required")
)

// columnarPredScratch holds reusable selection-vector buffers for predicate
// evaluation so single-worker and multi-worker scans share the exact same
// evaluator with zero allocations once warm.
type columnarPredScratch struct {
	selA    []uint16
	selNot  []uint16
	orBase  [][]uint16
	orAccum [][]uint16
	orMerge [][]uint16
}

func (ps *columnarPredScratch) release() {
	ps.selA = nil
	ps.selNot = nil
	ps.orBase = nil
	ps.orAccum = nil
	ps.orMerge = nil
}

// fileColumnarWorker holds per-worker reusable scratch for parallel columnar
// scans, aggregations, and top-N heaps so warm executions avoid reallocations.
type fileColumnarWorker struct {
	pred                    columnarPredScratch
	hashes                  []uint64
	aggs                    []columnarAggState
	groups                  columnarGroupTable
	topN                    columnarTopNHeap
	aggOps                  []columnarAggOp
	cSc                     CompressedExecScratch
	sel16Buf                []uint16
	fallbackSeg             store.Segment
	rowJSON                 []byte
	rowsScanned             uint64
	rowsMatched             uint64
	batches                 uint64
	peakRows                int
	jitUnsupported          [8]uint64
	jitUnsupportedLen       uint8
	jitHits                 uint64
	jitDeclines             uint64
	directEncodedAggStripes uint64
	numericUnpacked         uint64
	fullColsDecoded         uint64
	dictEntriesEval         uint64
	grpRows                 []uint32
	grpCodes                []uint32
	grpNulls                []uint8
	grpLocalAggs            []columnarAggState
	grpLocalSeen            []uint32
	grpLocalGen             uint32
	grpLocalTouched         []uint32
	grpMeasureI64           []int64
	grpMeasureF64           []float64
	grpMeasureNulls         []uint8
	grpMeasureCodes         []uint32
	dictGroupAggs           []columnbatch.DictGroupAgg
	fusedGroupSlots         []columnbatch.FusedWeightedGroupSlot
	fusedGroupTouched       []uint32
	topKStripeWinners       []uint32
	groupJIT                *compressedGroupJITScratch
}

func (w *fileColumnarWorker) ensureGroupJIT() *compressedGroupJITScratch {
	if w.groupJIT == nil {
		w.groupJIT = &compressedGroupJITScratch{}
	}
	return w.groupJIT
}

func (w *fileColumnarWorker) hasJITUnsupported(sig uint64) bool {
	if sig == 0 {
		return false
	}
	for i := range int(w.jitUnsupportedLen) {
		if w.jitUnsupported[i] == sig {
			return true
		}
	}
	return false
}

func (w *fileColumnarWorker) markJITUnsupported(sig uint64) {
	if sig == 0 || w.hasJITUnsupported(sig) {
		return
	}
	if int(w.jitUnsupportedLen) < len(w.jitUnsupported) {
		w.jitUnsupported[w.jitUnsupportedLen] = sig
		w.jitUnsupportedLen++
	}
}

func (w *fileColumnarWorker) release() {
	w.pred.release()
	w.hashes = nil
	w.aggs = nil
	w.groups.release()
	w.topN.release()
	w.aggOps = nil
	w.cSc.Release()
	w.sel16Buf = nil
	w.fallbackSeg.Reset()
	w.rowJSON = nil
	w.fusedGroupSlots = nil
	w.fusedGroupTouched = nil
	w.topKStripeWinners = nil
	w.groupJIT = nil
}

// fileColumnarScratch owns reusable buffers for direct "VCSD" columnar scans,
// keeping warm executions at 0 allocs/op.
type fileColumnarScratch struct {
	batch               columnbatch.Batch
	projectionIndex     []projectionSlot
	projCols            []int
	valToBatch          []int
	numToBatch          []int
	pred                columnarPredScratch
	hashes              []uint64
	aggs                []columnarAggState
	aggOps              []columnarAggOp
	groups              columnarGroupTable
	mergeParts          []columnarGroupTable
	groupOrder          []int
	partOrder           []uint64
	topN                columnarTopNHeap
	workers             []fileColumnarWorker
	cSc                 CompressedExecScratch
	cPreds              []CompressedPredicate
	cPredBytesIn        [][]byte
	cPredI64In          []int64
	cWorkerScs          []*CompressedExecScratch
	singleRowCtx        singleRowAggScanCtx
	groupedCtx          groupedAggScanCtx
	topNCtx             topNScanCtx
	singleParCtx        singleRowAggParallelCtx
	groupParCtx         groupParallelScanCtx
	topNParCtx          topNParallelScanCtx
	colParScan          durable.ColumnarParallelScanScratch
	colPlan             colPlanScratch
	slotBuf             [48]int
	extraSlots          []int
	projCtx             projectionScanCtx
	singleSnap          [1]*durable.Snapshot
	singleSnapWide      bool
	sel16Buf            []uint16
	strSelIdx           []uint32
	topKIdx             []int32
	topKI64             []int64
	topKF64             []float64
	gatherKeys          []int64
	gatherVals          []int64
	compressedStats     CompressedExecStats
	mergePool           *groupMergePool
	mergePoolCleanup    runtime.Cleanup
	mergePoolHasCleanup bool
	strScanPool         *vcsdStrScanPool
	strScanCleanup      runtime.Cleanup
	strScanHasCleanup   bool
	mergeOKs            [64]bool
	cachedNames         []string
	physSidecars        []ColumnarSidecarKind
	fallbackSeg         store.Segment
	rowJSON             []byte
}

func (s *fileColumnarScratch) setSchemaSidecars(schema *ColumnarSchema) {
	if schema == nil || len(schema.Sidecars) == 0 {
		s.physSidecars = s.physSidecars[:0]
		return
	}
	s.physSidecars = append(s.physSidecars[:0], schema.Sidecars...)
}

func (s *fileColumnarScratch) sidecarAt(phys int) ColumnarSidecarKind {
	if s == nil || phys < 0 || phys >= len(s.physSidecars) {
		return ColumnarSidecarNone
	}
	return s.physSidecars[phys]
}

func (s *fileColumnarScratch) release() {
	if s == nil {
		return
	}
	if s.mergePoolHasCleanup {
		s.mergePoolCleanup.Stop()
		s.mergePoolHasCleanup = false
	}
	if s.mergePool != nil {
		s.mergePool.stop()
		s.mergePool = nil
	}
	if s.strScanHasCleanup {
		s.strScanCleanup.Stop()
		s.strScanHasCleanup = false
	}
	if s.strScanPool != nil {
		s.strScanPool.stop()
		s.strScanPool = nil
	}
	s.batch = columnbatch.Batch{}
	s.projectionIndex = nil
	s.projCols = nil
	s.valToBatch = nil
	s.numToBatch = nil
	s.pred.release()
	s.hashes = nil
	s.aggs = nil
	s.aggOps = nil
	s.groups.release()
	for i := range s.mergeParts {
		s.mergeParts[i].release()
	}
	s.mergeParts = nil
	s.groupOrder = nil
	s.partOrder = nil
	s.topN.release()
	// A smaller final query may have shortened workers without returning
	// the batches owned by temporarily idle workers.
	workers := s.workers[:cap(s.workers)]
	for i := range workers {
		workers[i].release()
	}
	s.workers = nil
	s.cSc.Release()
	s.cPreds = nil
	s.cPredBytesIn = nil
	s.cPredI64In = nil
	s.cWorkerScs = nil
	s.singleRowCtx = singleRowAggScanCtx{}
	s.groupedCtx = groupedAggScanCtx{}
	s.topNCtx = topNScanCtx{}
	s.singleParCtx = singleRowAggParallelCtx{}
	s.groupParCtx = groupParallelScanCtx{}
	s.topNParCtx = topNParallelScanCtx{}
	s.colParScan.Release()
	s.colPlan.release()
	s.extraSlots = nil
	s.projCtx = projectionScanCtx{}
	s.singleSnap[0] = nil
	s.sel16Buf = nil
	s.strSelIdx, s.topKIdx, s.topKI64, s.topKF64 = nil, nil, nil, nil
	s.gatherKeys, s.gatherVals = nil, nil
	s.compressedStats = CompressedExecStats{}
	s.cachedNames = nil
	s.physSidecars = nil
	s.fallbackSeg.Reset()
	s.rowJSON = nil
}

func growKeepCap[T any](s []T, n int) []T {
	if cap(s) < n {
		old := s
		s = make([]T, n)
		copy(s, old)
		return s
	}
	return s[:n]
}

func (s *fileColumnarScratch) ensureWorkers(n int) []fileColumnarWorker {
	// Preserve parked workers across a shrink followed by growth. Copying
	// only the visible prefix would orphan the other workers' decode batches.
	s.workers = growKeepCap(s.workers[:cap(s.workers)], n)
	return s.workers
}

func (w *fileWorkspace) ensureColumnar() *fileColumnarScratch {
	if w.columnar == nil {
		w.columnar = &fileColumnarScratch{}
	}
	return w.columnar
}

type columnarAggState struct {
	kind       aggKind
	colType    columnbatch.ColType
	scale      int8
	hasExtreme bool
	count      int64
	sumI64     int64
	sumF64     float64
	minI64     int64
	maxI64     int64
	minF64     float64
	maxF64     float64
}

func (a *columnarAggState) reset(kind aggKind) {
	*a = columnarAggState{kind: kind}
}

// runFileColumnarSourceInto executes a plan against an explicit FromFileColumnar
// source (where the caller already knows the snapshot is "VCSD" columnar).
func (p *plan) runFileColumnarSourceInto(
	e *Exec,
	snapshot *durable.Snapshot,
	schema *ColumnarSchema,
) error {
	n, err := beginFileColumnarExec(e)
	if err != nil {
		return err
	}
	if snapshot == nil {
		return errors.New("query: FromFileColumnar was given a nil snapshot")
	}
	stats := ExecStats{Workers: n.workers, RowsTotal: snapshot.Len()}
	if snapshot.Len() == 0 {
		// Empty snapshot: use the authoritative zero-row reducer.
		return p.runEmptyColumnarResult(e, 0)
	}
	handled, err := p.tryRunFileColumnar(e, snapshot, schema, stats)
	if handled {
		return err
	}
	// If the snapshot turned out to be VCS1 despite FromFileColumnar, run VCS1 path.
	return p.runFileInto(e, snapshot, durable.DatabaseSnapshot{}, nil)
}

// tryRunFileColumnar detects whether snapshot is backed by "VCSD" columnar
// leaves and executes the plan directly over ScanColumnarRawStripesInto (wide
// block skip pruning + compressed predicates + late materialization) or
// ScanColumnarInto. If snapshot is backed by "VCS1" leaves, it returns
// (false, nil) with 0 allocs/op.
func (p *plan) tryRunFileColumnar(
	e *Exec,
	snapshot *durable.Snapshot,
	schema *ColumnarSchema,
	stats ExecStats,
) (bool, error) {
	sc := e.file.ensureColumnar()
	sc.compressedStats = CompressedExecStats{}
	sc.setSchemaSidecars(schema)

	// Probe whether the snapshot contains wide or standard VCLF leaves
	// (and discover column names when schema is nil). On VCS1 this returns
	// ErrColumnarLeafMismatch in 0 allocs.
	isWide := false
	needSchema := schema == nil || len(schema.Columns) == 0
	var colNames []string
	if !needSchema {
		colNames = schema.Columns
	}
	probeErr := snapshot.ScanColumnarRawStripesInto(&sc.cSc.rawScan, func(v *durable.ColumnarRawBlockView) error {
		isWide = v.IsWide()
		return errColumnarProbeHit
	})
	if errors.Is(probeErr, durable.ErrColumnarLeafMismatch) {
		return false, nil
	}
	if probeErr != nil && !errors.Is(probeErr, errColumnarProbeHit) {
		return true, probeErr
	}
	if !errors.Is(probeErr, errColumnarProbeHit) {
		return false, nil
	}
	if needSchema {
		names, hit, nameErr := sc.probeColumnarNames(snapshot)
		if errors.Is(nameErr, durable.ErrColumnarLeafMismatch) {
			return false, nil
		}
		if nameErr != nil {
			return true, nameErr
		}
		if !hit {
			return false, nil
		}
		colNames = names
	}

	// Route single-predicate text-filter projections on <= vcsdStrViewCacheMaxRows
	// through the bounded cached StringView16/strPrints parallel scan path.
	if p.where != nil && !p.singleRow && !p.grouped && len(p.order) == 0 &&
		snapshot.Len() >= 1024 && snapshot.Len() <= vcsdStrViewCacheMaxRows && p.canRunColumnarFastPlan() {
		projCols := p.buildColumnarProjection(colNames, sc)
		if handled, err := p.tryRunFileColumnarStrView16Projection(e, snapshot, projCols, sc, stats); handled {
			if errors.Is(err, durable.ErrColumnarLeafMismatch) {
				return false, nil
			}
			return true, err
		}
	}

	// Route wide VCSD blocks and all aggregate/group-by plans through the unified
	// compressed-domain executor (skip pruning + zero-decompress WHERE + direct
	// encoded agg/group). Keep !isWide TopN/Projection on runFileColumnarFast so
	// existing TopK tie-break parity and VCSD projection JIT stay untouched.
	if isWide || p.singleRow || p.grouped {
		sc.singleSnap[0] = snapshot
		sc.singleSnapWide = isWide
		err := p.runMultiFileColumnarSnapshots(e, sc.singleSnap[:], colNames, schema, sc, stats)
		sc.singleSnap[0] = nil
		sc.singleSnapWide = false
		if errors.Is(err, durable.ErrColumnarLeafMismatch) {
			return false, nil
		}
		return true, err
	}

	if p.canRunColumnarFastPlan() {
		handled, err := p.runFileColumnarFast(e, snapshot, colNames, sc, stats)
		if handled {
			if errors.Is(err, durable.ErrColumnarLeafMismatch) {
				return false, nil
			}
			return true, err
		}
	}

	// Route filtered row queries declined by the fast plan (e.g. unbounded
	// filtered ORDER BY or complex predicates) through the compressed-domain
	// executor so skip pruning and zero-decompress WHERE run before any fallback
	// materialization.
	if p.where != nil || p.canRunColumnarFullOrder() || p.hasColumnarTextExtreme() {
		sc.singleSnap[0] = snapshot
		sc.singleSnapWide = isWide
		err := p.runMultiFileColumnarSnapshots(e, sc.singleSnap[:], colNames, schema, sc, stats)
		sc.singleSnap[0] = nil
		sc.singleSnapWide = false
		if errors.Is(err, durable.ErrColumnarLeafMismatch) {
			return false, nil
		}
		return true, err
	}

	err := p.runFileColumnarFallback(e, snapshot, sc, stats)
	if errors.Is(err, durable.ErrColumnarLeafMismatch) {
		return false, nil
	}
	return true, err
}

// columnarProjectedCount reports whether the plan is eligible for the direct
// "VCSD" columnar fast path and how many physical columns will be decoded.
// Used by EXPLAIN to truthfully report "columnar_scan" and projection count.
func (p *plan) columnarProjectedCount(schema *ColumnarSchema) (int, bool) {
	if !p.canRunColumnarFastPlan() {
		return 0, false
	}
	if schema == nil {
		seen := 0
		isSeen := func(kind uint8, idx int, name string) bool {
			for j := 0; j < len(p.valuePaths); j++ {
				if kind == 0 && j >= idx {
					return false
				}
				if p.valuePaths[j].topLevel && p.valuePaths[j].name == name {
					return true
				}
			}
			if kind == 1 {
				for j := 0; j < idx; j++ {
					if p.numPaths[j].topLevel && p.numPaths[j].name == name {
						return true
					}
				}
			}
			return false
		}
		for i := range p.valuePaths {
			if p.valuePaths[i].topLevel && !isSeen(0, i, p.valuePaths[i].name) {
				seen++
			}
		}
		for i := range p.numPaths {
			if p.numPaths[i].topLevel && !isSeen(1, i, p.numPaths[i].name) {
				seen++
			}
		}
		return seen, true
	}
	var seenMask [64]uint64
	count := 0
	mark := func(name string) {
		idx := schema.IndexOf(name)
		if idx < 0 {
			return
		}
		if idx < 64*64 {
			w := idx >> 6
			bit := uint64(1) << uint(idx&63)
			if seenMask[w]&bit == 0 {
				seenMask[w] |= bit
				count++
			}
		} else {
			count++
		}
	}
	for i := range p.valuePaths {
		if p.valuePaths[i].topLevel {
			mark(p.valuePaths[i].name)
		}
	}
	for i := range p.numPaths {
		if p.numPaths[i].topLevel {
			mark(p.numPaths[i].name)
		}
	}
	return count, true
}

func (p *plan) canRunColumnarFastPlan() bool {
	if len(p.joins) != 0 || len(p.marks) != 0 || p.matchCount != 0 || p.correlationSlots != 0 || p.tinTopK.set {
		return false
	}
	if len(p.groupOrders) != 0 {
		return false
	}
	if len(p.order) != 0 {
		if p.grouped {
			for i := range p.order {
				if p.order[i].slot < 0 || p.order[i].sem != semanticDefault {
					return false
				}
			}
		} else if !p.singleRow && p.hasLimit && p.limit >= 0 && p.limit <= columnarMaxTopNLimit {
			for i := range p.order {
				if p.order[i].value < 0 || p.order[i].sem != semanticDefault {
					return false
				}
			}
		} else {
			return false
		}
	}
	return p.canEvalColumnarPathsAndWhere()
}

func (pred *compiledPredicate) canEvalColumnar() bool {
	if pred == nil {
		return true
	}
	if pred.sem != semanticDefault {
		return false
	}
	switch pred.kind {
	case predCmp:
		return pred.lit.kind == kindNumber || pred.lit.kind == kindString || pred.lit.kind == kindBool
	case predLike:
		return true
	case predIsNull:
		return true
	case predNot:
		if len(pred.kids) != 1 || pred.kids[0] == nil {
			return false
		}
		kid := pred.kids[0]
		return kid.kind == predIsNull || (kid.kind == predIn && kid.sem == semanticDefault && kid.canEvalColumnar())
	case predAnd, predOr:
		for _, k := range pred.kids {
			if !k.canEvalColumnar() {
				return false
			}
		}
		return true
	case predIn:
		for i := range pred.lits {
			k := pred.lits[i].kind
			if k != kindNumber && k != kindString && k != kindBool {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func columnarScanErr(err error) (bool, error) {
	if errors.Is(err, errColumnarNeedFallback) {
		return false, nil
	}
	return true, err
}

func beginFileColumnarExec(e *Exec) (normalizedFileOptions, error) {
	e.Result.fileData.reset()
	e.Result.unpinVCSDCols()
	e.Stats = ExecStats{}
	e.Workspace.clearColumnarGroupOrdered()
	if err := e.Workspace.cancel.err(); err != nil {
		return normalizedFileOptions{}, err
	}
	return normalizeFileOptions(e.Options)
}

func (p *plan) runEmptyColumnarResult(e *Exec, rowsTotal uint64) error {
	e.Stats = ExecStats{Workers: 1, RowsTotal: rowsTotal, ColumnarScan: true}
	return p.runSnapshotRows(&e.Result, store.Snapshot{}, heapCatalog{}, &e.Workspace, 1)
}

func (s *fileColumnarScratch) probeColumnarNames(snap *durable.Snapshot) ([]string, bool, error) {
	nameErr := snap.ScanColumnarInto(nil, &s.batch, func(b *columnbatch.Batch) error {
		s.cachedNames = s.cachedNames[:0]
		for i := range b.Cols {
			s.cachedNames = append(s.cachedNames, b.Cols[i].Name)
		}
		return errColumnarProbeHit
	})
	if errors.Is(nameErr, errColumnarProbeHit) {
		return s.cachedNames, true, nil
	}
	return nil, false, nameErr
}

func columnarScanWorkerCount(want int, rows uint64) int {
	if want < 1 || rows < columnarParallelMinRows {
		return 1
	}
	return want
}

func (p *plan) canEvalColumnarPathsAndWhere() bool {
	if p.runtimeSQLPaths {
		return false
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
	return p.where == nil || p.where.canEvalColumnar()
}

func resetSliceCap[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	return s[:n]
}

func resetColumnarWorkerStats(ws []fileColumnarWorker) {
	for w := range ws {
		ws[w].rowsScanned = 0
		ws[w].rowsMatched = 0
		ws[w].batches = 0
		ws[w].peakRows = 0
		ws[w].jitUnsupportedLen = 0
		ws[w].jitHits = 0
		ws[w].jitDeclines = 0
		ws[w].directEncodedAggStripes = 0
		ws[w].numericUnpacked = 0
		ws[w].fullColsDecoded = 0
		ws[w].dictEntriesEval = 0
		ws[w].cSc.stripeValidations = 0
		ws[w].cSc.stripeValidationBytes = 0
	}
}

func sumColumnarWorkerStats(ws []fileColumnarWorker) (rowsScanned, batches uint64, peakRows int) {
	for w := range ws {
		rowsScanned += ws[w].rowsScanned
		batches += ws[w].batches
		if ws[w].peakRows > peakRows {
			peakRows = ws[w].peakRows
		}
	}
	return rowsScanned, batches, peakRows
}

func appendColumnarFallbackRows(seg *store.Segment, buf []byte, b *columnbatch.Batch, sel16 []uint16) ([]byte, error) {
	if sel16 == nil {
		for row := 0; row < b.Rows; row++ {
			buf = appendColumnarRowJSON(buf[:0], b, row)
			if _, err := seg.Append(buf); err != nil {
				return buf, err
			}
		}
		return buf, nil
	}
	for _, r := range sel16 {
		buf = appendColumnarRowJSON(buf[:0], b, int(r))
		if _, err := seg.Append(buf); err != nil {
			return buf, err
		}
	}
	return buf, nil
}

func likePurePrefix(pattern string, insensitive bool) (string, bool) {
	if insensitive {
		return "", false
	}
	return parseStrictLikePrefix(pattern)
}

func (p *plan) runFileColumnarFast(
	e *Exec,
	snapshot *durable.Snapshot,
	colNames []string,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	projCols := p.buildColumnarProjection(colNames, sc)

	switch {
	case p.singleRow:
		return p.runFileColumnarSingleRowAgg(e, snapshot, projCols, sc, stats)
	case p.grouped:
		return p.runFileColumnarGroupedAgg(e, snapshot, projCols, sc, stats)
	case len(p.order) != 0:
		return p.runFileColumnarTopN(e, snapshot, projCols, sc, stats)
	default:
		return p.runFileColumnarProjection(e, snapshot, projCols, sc, stats)
	}
}

func (ws *Workspace) acceptColumnarBatch(rows int, rowsScanned, batches *uint64, peakRows *int) (bool, error) {
	if err := ws.cancel.err(); err != nil {
		return false, err
	}
	if rows == 0 {
		return false, nil
	}
	*batches++
	*rowsScanned += uint64(rows)
	if rows > *peakRows {
		*peakRows = rows
	}
	return true, nil
}

func nextPow2AtMost(n, maxVal int) int {
	p := 1
	for p < n && p < maxVal {
		p <<= 1
	}
	return p
}

func (s *fileColumnarScratch) ensureMergeParts(n int) []columnarGroupTable {
	s.mergeParts = growKeepCap(s.mergeParts, n)
	return s.mergeParts
}

type groupMergeDispatch struct {
	parts        []columnarGroupTable
	ws           []fileColumnarWorker
	workers      int
	numGroupCols int
	cols         []planColumn
	partShift    uint
	oks          *[64]bool
}

func (d *groupMergeDispatch) clearRefs() {
	d.parts = nil
	d.ws = nil
	d.cols = nil
	d.oks = nil
	d.workers = 0
	d.numGroupCols = 0
	d.partShift = 0
}

func (d *groupMergeDispatch) runPart(pi int) bool {
	dst := &d.parts[pi]
	for w := 0; w < d.workers; w++ {
		if len(d.ws[w].groups.entries) == 0 {
			continue
		}
		if !dst.mergeFromPartition(&d.ws[w].groups, d.numGroupCols, d.cols, pi, d.partShift) {
			return false
		}
	}
	return true
}

type groupMergePool struct {
	d      groupMergeDispatch
	wake   []chan struct{}
	runWG  sync.WaitGroup
	exitWG sync.WaitGroup
}

func (p *groupMergePool) ensureWorkers(n int) {
	for len(p.wake) < n {
		idx := len(p.wake) + 1
		wake := make(chan struct{}, 1)
		p.wake = append(p.wake, wake)
		p.exitWG.Add(1)
		go p.serve(idx, wake)
	}
}

func (p *groupMergePool) serve(pi int, wake chan struct{}) {
	defer p.exitWG.Done()
	for range wake {
		p.d.oks[pi] = p.d.runPart(pi)
		p.runWG.Done()
	}
}

func (p *groupMergePool) stop() {
	for _, ch := range p.wake {
		close(ch)
	}
	p.exitWG.Wait()
	p.wake = nil
	p.d.clearRefs()
}

func (s *fileColumnarScratch) ensureGroupMergePool() *groupMergePool {
	if s.mergePool == nil {
		p := new(groupMergePool)
		s.mergePool = p
		s.mergePoolCleanup = runtime.AddCleanup(s, (*groupMergePool).stop, p)
		s.mergePoolHasCleanup = true
	}
	return s.mergePool
}

// --- General Fallback for "VCSD" Snapshots ---

// runFileColumnarFallback streams "VCLF" columnar leaves into a reusable
// store.Segment and executes the full general plan (ORDER BY, WINDOW, complex
// expressions, etc.) over it.
func (p *plan) runFileColumnarFallback(
	e *Exec,
	snapshot *durable.Snapshot,
	sc *fileColumnarScratch,
	stats ExecStats,
) error {
	sc.fallbackSeg.Reset()
	var rowsScanned uint64
	var batches uint64
	scanErr := snapshot.ScanColumnarInto(nil, &sc.batch, func(b *columnbatch.Batch) error {
		if err := e.Workspace.cancel.err(); err != nil {
			return err
		}
		batches++
		rowsScanned += uint64(b.Rows)
		var err error
		sc.rowJSON, err = appendColumnarFallbackRows(&sc.fallbackSeg, sc.rowJSON, b, nil)
		return err
	})
	if scanErr != nil {
		return scanErr
	}
	if err := p.runInto(&e.Result, &sc.fallbackSeg, &e.Workspace, e.Options.Workers); err != nil {
		return err
	}
	stats.Workers = 1
	stats.RowsScanned = rowsScanned
	stats.Batches = batches
	stats.ColumnarScan = true
	e.Stats = stats
	return nil
}

// appendColumnarRowJSON encodes one row of a columnbatch.Batch as a compact
// JSON object without using encoding/json.
func appendColumnarRowJSON(dst []byte, b *columnbatch.Batch, row int) []byte {
	dst = append(dst, '{')
	for ci := range b.Cols {
		col := &b.Cols[ci]
		if ci > 0 {
			dst = append(dst, ',')
		}
		dst = appendJSONString(dst, col.Name)
		dst = append(dst, ':')
		if col.IsNull(row) {
			dst = append(dst, "null"...)
			continue
		}
		switch col.Type {
		case columnbatch.TypeInt64:
			dst = strconv.AppendInt(dst, col.I64[row], 10)
		case columnbatch.TypeFloat64:
			f := col.F64[row]
			if math.IsNaN(f) || math.IsInf(f, 0) {
				dst = append(dst, "null"...)
			} else {
				dst = pginput.AppendFloat8(dst, f)
			}
		case columnbatch.TypeBool:
			if col.Bool(row) {
				dst = append(dst, "true"...)
			} else {
				dst = append(dst, "false"...)
			}
		case columnbatch.TypeDecimal:
			dst = appendScaledInt64(dst, col.I64[row], int(col.Scale))
		case columnbatch.TypeBytes:
			dst = appendJSONString(dst, byteview.String(col.Bytes(row)))
		case columnbatch.TypeDynamic:
			kind := columnbatch.DynamicKind(col.Kinds[row])
			word := col.Words[row]
			switch kind {
			case columnbatch.DynNull:
				dst = append(dst, "null"...)
			case columnbatch.DynBool:
				if word != 0 {
					dst = append(dst, "true"...)
				} else {
					dst = append(dst, "false"...)
				}
			case columnbatch.DynInt64:
				dst = strconv.AppendInt(dst, int64(word), 10)
			case columnbatch.DynFloat64:
				f := math.Float64frombits(word)
				if math.IsNaN(f) || math.IsInf(f, 0) {
					dst = append(dst, "null"...)
				} else {
					dst = pginput.AppendFloat8(dst, f)
				}
			case columnbatch.DynBytes:
				off, length := columnbatch.UnpackRef(word)
				dst = appendJSONString(dst, byteview.String(col.Arena[off:off+length]))
			case columnbatch.DynJSON:
				off, length := columnbatch.UnpackRef(word)
				raw := col.Arena[off : off+length]
				if len(raw) == 0 {
					dst = append(dst, "null"...)
				} else {
					dst = append(dst, raw...)
				}
			default:
				dst = append(dst, "null"...)
			}
		default:
			dst = append(dst, "null"...)
		}
	}
	dst = append(dst, '}')
	return dst
}
