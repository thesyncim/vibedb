package query

import (
	"bytes"
	"cmp"
	"errors"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"sync"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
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
	orBase  [][]uint16
	orAccum [][]uint16
	orMerge [][]uint16
}

func (ps *columnarPredScratch) release() {
	ps.selA = nil
	ps.orBase = nil
	ps.orAccum = nil
	ps.orMerge = nil
}

// fileColumnarWorker holds per-worker reusable scratch for parallel columnar
// scans, aggregations, and top-N heaps so warm executions avoid reallocations.
type fileColumnarWorker struct {
	pred        columnarPredScratch
	hashes      []uint64
	aggs        []columnarAggState
	groups      columnarGroupTable
	topN        columnarTopNHeap
	aggOps      []columnarAggOp
	cSc         CompressedExecScratch
	sel16Buf    []uint16
	fallbackSeg store.Segment
	rowJSON     []byte
	rowsScanned uint64
	batches     uint64
	peakRows    int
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
}

// fileColumnarScratch owns reusable buffers for direct "VCSB" columnar scans,
// keeping warm executions at 0 allocs/op.
type fileColumnarScratch struct {
	batch           columnbatch.Batch
	projectionIndex []projectionSlot
	projCols        []int
	valToBatch      []int
	numToBatch      []int
	pred            columnarPredScratch
	hashes          []uint64
	aggs            []columnarAggState
	aggOps          []columnarAggOp
	groups          columnarGroupTable
	mergeParts      []columnarGroupTable
	groupOrder      []int
	partOrder       []uint64
	topN            columnarTopNHeap
	workers         []fileColumnarWorker
	cSc             CompressedExecScratch
	cPreds          []CompressedPredicate
	cWorkerScs      []*CompressedExecScratch
	sel16Buf        []uint16
	compressedStats CompressedExecStats
	mergeWG         sync.WaitGroup
	mergeOKs        [64]bool
	cachedNames     []string
	fallbackSeg     store.Segment
	rowJSON         []byte
}

func (s *fileColumnarScratch) release() {
	if s == nil {
		return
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
	for i := range s.workers {
		s.workers[i].release()
	}
	s.workers = nil
	s.cSc.Release()
	s.cPreds = nil
	s.cWorkerScs = nil
	s.sel16Buf = nil
	s.compressedStats = CompressedExecStats{}
	s.cachedNames = nil
	s.fallbackSeg.Reset()
	s.rowJSON = nil
}

func (s *fileColumnarScratch) ensureWorkers(n int) []fileColumnarWorker {
	if cap(s.workers) < n {
		old := s.workers
		s.workers = make([]fileColumnarWorker, n)
		copy(s.workers, old)
	} else {
		s.workers = s.workers[:n]
	}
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
// source (where the caller already knows the snapshot is "VCSB" columnar).
func (p *plan) runFileColumnarSourceInto(
	e *Exec,
	snapshot *durable.Snapshot,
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
	if snapshot == nil {
		return errors.New("query: FromFileColumnar was given a nil snapshot")
	}
	stats := ExecStats{Workers: n.workers, RowsTotal: snapshot.Len()}
	if snapshot.Len() == 0 {
		// Empty snapshot: use the authoritative zero-row reducer.
		e.Stats = ExecStats{Workers: 1, ColumnarScan: true}
		return p.runSnapshotRows(
			&e.Result, store.Snapshot{}, heapCatalog{},
			&e.Workspace, 1,
		)
	}
	handled, err := p.tryRunFileColumnar(e, snapshot, schema, stats)
	if handled {
		return err
	}
	// If the snapshot turned out to be VCS1 despite FromFileColumnar, run VCS1 path.
	return p.runFileInto(e, snapshot, durable.DatabaseSnapshot{}, nil)
}

// tryRunFileColumnar detects whether snapshot is backed by "VCSB" columnar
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

	// Probe whether the snapshot contains wide VCSB blocks or legacy VCSB leaves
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
		nameErr := snapshot.ScanColumnarInto(nil, &sc.batch, func(b *columnbatch.Batch) error {
			sc.cachedNames = sc.cachedNames[:0]
			for i := range b.Cols {
				sc.cachedNames = append(sc.cachedNames, b.Cols[i].Name)
			}
			return errColumnarProbeHit
		})
		if errors.Is(nameErr, durable.ErrColumnarLeafMismatch) {
			return false, nil
		}
		if nameErr != nil && !errors.Is(nameErr, errColumnarProbeHit) {
			return true, nameErr
		}
		if !errors.Is(nameErr, errColumnarProbeHit) {
			return false, nil
		}
		colNames = sc.cachedNames
	}

	// Route wide VCSB blocks through the unified compressed-domain executor
	// (WSK1/VTT1 skip pruning + zero-decompress WHERE + late materialization).
	if isWide {
		var single [1]*durable.Snapshot
		single[0] = snapshot
		err := p.runMultiFileColumnarSnapshots(e, single[:], colNames, schema, sc, stats)
		if errors.Is(err, durable.ErrColumnarLeafMismatch) {
			return false, nil
		}
		return true, err
	}

	// Legacy 4096-row VCSB leaves: retain existing parallel SIMD fast path.
	if p.canRunColumnarFastPlan() {
		handled, err := p.runFileColumnarFast(e, snapshot, colNames, sc, stats)
		if handled {
			if errors.Is(err, durable.ErrColumnarLeafMismatch) {
				return false, nil
			}
			return true, err
		}
	}

	// General fallback for "VCSB" snapshots (ORDER BY, complex predicates, etc.).
	err := p.runFileColumnarFallback(e, snapshot, sc, stats)
	if errors.Is(err, durable.ErrColumnarLeafMismatch) {
		return false, nil
	}
	return true, err
}

// columnarProjectedCount reports whether the plan is eligible for the direct
// "VCSB" columnar fast path and how many physical columns will be decoded.
// Used by EXPLAIN to truthfully report "columnar_vcsb_scan" and projection count.
func (p *plan) columnarProjectedCount(schema *ColumnarSchema) (int, bool) {
	if !p.canRunColumnarFastPlan() {
		return 0, false
	}
	if schema == nil {
		// Count distinct referenced top-level paths.
		seen := make(map[string]struct{}, len(p.valuePaths)+len(p.numPaths))
		for i := range p.valuePaths {
			if p.valuePaths[i].topLevel {
				seen[p.valuePaths[i].name] = struct{}{}
			}
		}
		for i := range p.numPaths {
			if p.numPaths[i].topLevel {
				seen[p.numPaths[i].name] = struct{}{}
			}
		}
		return len(seen), true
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
	if len(p.order) != 0 {
		if p.grouped {
			for i := range p.order {
				if p.order[i].slot < 0 {
					return false
				}
			}
		} else if !p.singleRow && p.hasLimit && p.limit >= 0 && p.limit <= columnarMaxTopNLimit {
			for i := range p.order {
				if p.order[i].value < 0 {
					return false
				}
			}
		} else {
			return false
		}
	}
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
	if p.where != nil && !canColumnarPredicate(p.where) {
		return false
	}
	return true
}

func canColumnarPredicate(pred *compiledPredicate) bool {
	if pred == nil {
		return true
	}
	switch pred.kind {
	case predCmp:
		return pred.lit.kind == kindNumber || pred.lit.kind == kindString || pred.lit.kind == kindBool
	case predLike:
		return true
	case predIsNull:
		return true
	case predNot:
		return len(pred.kids) == 1 && pred.kids[0].kind == predIsNull
	case predAnd, predOr:
		for _, k := range pred.kids {
			if !canColumnarPredicate(k) {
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

func likePurePrefix(pattern string, insensitive bool) (string, bool) {
	if insensitive || len(pattern) == 0 || pattern[len(pattern)-1] != '%' {
		return "", false
	}
	prefix := pattern[:len(pattern)-1]
	for i := 0; i < len(prefix); i++ {
		if prefix[i] == '%' || prefix[i] == '_' || prefix[i] == '\\' {
			return "", false
		}
	}
	return prefix, true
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

func (p *plan) allColumnarCountStar() bool {
	if len(p.columns) == 0 {
		return false
	}
	for _, pc := range p.columns {
		if pc.agg != aggCount || pc.value >= 0 {
			return false
		}
	}
	return true
}

func mergeColumnarAggState(dst, src *columnarAggState) bool {
	if src.count == 0 && !src.hasExtreme {
		return true
	}
	switch dst.kind {
	case aggCount:
		dst.count += src.count
		return true
	case aggSum, aggAvg:
		if dst.count == 0 {
			*dst = *src
			return true
		}
		switch dst.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			total, ok := checkedAddInt64(dst.sumI64, src.sumI64)
			if !ok {
				return false
			}
			dst.sumI64 = total
			dst.count += src.count
			return true
		case columnbatch.TypeFloat64:
			dst.sumF64 += src.sumF64
			dst.count += src.count
			return true
		default:
			dst.count += src.count
			return true
		}
	case aggMin, aggMax:
		if !src.hasExtreme {
			return true
		}
		if !dst.hasExtreme {
			*dst = *src
			return true
		}
		switch dst.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			if src.minI64 < dst.minI64 {
				dst.minI64 = src.minI64
			}
			if src.maxI64 > dst.maxI64 {
				dst.maxI64 = src.maxI64
			}
		case columnbatch.TypeFloat64:
			if src.minF64 < dst.minF64 {
				dst.minF64 = src.minF64
			}
			if src.maxF64 > dst.maxF64 {
				dst.maxF64 = src.maxF64
			}
		}
		dst.count += src.count
		return true
	}
	return true
}

func (p *plan) accumulateColumnarSingleRowBatch(
	b *columnbatch.Batch,
	valToBatch []int,
	numToBatch []int,
	aggs []columnarAggState,
	pred *columnarPredScratch,
) error {
	var sel []uint16
	filtered := false
	if p.where != nil {
		var ok bool
		sel, ok = evalColumnarPredicate(p.where, b, valToBatch, nil, pred)
		if !ok {
			return errColumnarNeedFallback
		}
		filtered = true
		if len(sel) == 0 {
			return nil
		}
	}
	for ci, pc := range p.columns {
		st := &aggs[ci]
		switch pc.agg {
		case aggCount:
			if pc.value < 0 {
				if filtered {
					st.count += int64(len(sel))
				} else {
					st.count += int64(b.Rows)
				}
			} else {
				slot := valToBatch[pc.value]
				if slot >= 0 {
					col := &b.Cols[slot]
					if filtered {
						st.count += columnbatch.CountNonNull(col, sel)
					} else {
						st.count += columnbatch.CountNonNull(col, nil)
					}
				}
			}
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 {
				// A textual MIN/MAX (TypeBytes) folds in the row engine.
				return errColumnarNeedFallback
			}
			slot := numToBatch[pc.num]
			if slot < 0 {
				continue
			}
			col := &b.Cols[slot]
			if !accumulateColumnarBatchAgg(st, col, sel, filtered) {
				return errColumnarNeedFallback
			}
		}
	}
	return nil
}

// runFileColumnarSingleRowAgg executes ungrouped aggregates (COUNT(*), COUNT(c),
// SUM, AVG, MIN, MAX) directly over ScanColumnarInto / ScanColumnarParallel
// with SIMD filter & agg kernels, plus an O(1) metadata fast path for
// unfiltered COUNT(*).
func (p *plan) runFileColumnarSingleRowAgg(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if p.hasLimit && p.limit == 0 {
		if err := prepareResult(&e.Result, p, 0); err != nil {
			return true, err
		}
		stats.Workers = 1
		stats.ColumnarScan = true
		stats.ColumnarProjectedCols = len(projCols)
		e.Stats = stats
		return true, nil
	}

	// O(1) metadata fast path: SELECT COUNT(*) FROM t with no WHERE predicate
	// is answered directly from the snapshot's exact atomic row count without
	// scanning or decoding any columnar leaves.
	if p.where == nil && p.allColumnarCountStar() {
		r := &e.Result
		if err := prepareResult(r, p, 1); err != nil {
			return true, err
		}
		cnt := int64(snapshot.Len())
		for i := range p.columns {
			r.Columns[i].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(cnt)}
		}
		r.RowCount = 1
		stats.Workers = 1
		stats.RowsScanned = 0
		stats.Batches = 0
		stats.PeakBatchRows = 0
		stats.ColumnarScan = true
		stats.ColumnarProjectedCols = 0
		e.Stats = stats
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

	var rowsScanned uint64
	var batches uint64
	var peakRows int
	workers := stats.Workers
	if workers < 1 || snapshot.Len() < columnarParallelMinRows {
		workers = 1
	}

	var scanErr error
	if workers == 1 {
		scanErr = snapshot.ScanColumnarInto(projCols, &sc.batch, func(b *columnbatch.Batch) error {
			if ok, err := acceptColumnarBatch(&e.Workspace, b.Rows, &rowsScanned, &batches, &peakRows); !ok {
				return err
			}
			return p.accumulateColumnarSingleRowBatch(b, sc.valToBatch, sc.numToBatch, sc.aggs, &sc.pred)
		})
	} else {
		ws := sc.ensureWorkers(workers)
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
		scanErr = snapshot.ScanColumnarParallel(workers, projCols, func(w int, b *columnbatch.Batch) error {
			ww := &ws[w]
			if ok, err := acceptColumnarBatch(&e.Workspace, b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
				return err
			}
			return p.accumulateColumnarSingleRowBatch(b, sc.valToBatch, sc.numToBatch, ww.aggs, &ww.pred)
		})
		if scanErr == nil {
			for w := 0; w < workers; w++ {
				ww := &ws[w]
				rowsScanned += ww.rowsScanned
				batches += ww.batches
				if ww.peakRows > peakRows {
					peakRows = ww.peakRows
				}
				for ci := range p.columns {
					if !mergeColumnarAggState(&sc.aggs[ci], &ww.aggs[ci]) {
						scanErr = errColumnarNeedFallback
						break
					}
				}
				if scanErr != nil {
					break
				}
			}
		}
	}
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}

	// Materialize the single aggregate result row into e.Result (0 allocs warm).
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

	stats.Workers = workers
	stats.RowsScanned = rowsScanned
	stats.Batches = batches
	stats.PeakBatchRows = peakRows
	stats.ColumnarScan = true
	stats.ColumnarProjectedCols = len(projCols)
	e.Stats = stats
	return true, nil
}

func accumulateColumnarBatchAgg(
	st *columnarAggState,
	col *columnbatch.Column,
	sel []uint16,
	filtered bool,
) bool {
	if !filtered {
		sel = nil
	}
	switch col.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		st.colType = col.Type
		st.scale = col.Scale
		switch st.kind {
		case aggSum, aggAvg:
			s, cnt, ovf := columnbatch.SumInt64(col, sel)
			if !ovf {
				if total, ok := checkedAddInt64(st.sumI64, s); ok {
					st.sumI64 = total
					st.count += cnt
					return true
				}
			}
			// Overflow exact-decimal path: fall back to exact row accumulation.
			return false
		case aggMin, aggMax:
			mn, mx, cnt := columnbatch.MinMaxInt64(col, sel)
			if cnt == 0 {
				return true
			}
			if !st.hasExtreme {
				st.minI64 = mn
				st.maxI64 = mx
				st.hasExtreme = true
			} else {
				if mn < st.minI64 {
					st.minI64 = mn
				}
				if mx > st.maxI64 {
					st.maxI64 = mx
				}
			}
			st.count += cnt
			return true
		}
	case columnbatch.TypeFloat64:
		st.colType = columnbatch.TypeFloat64
		switch st.kind {
		case aggSum, aggAvg:
			s, cnt := columnbatch.SumFloat64(col, sel)
			st.sumF64 += s
			st.count += cnt
			return true
		case aggMin, aggMax:
			var mn, mx float64
			var cnt int64
			if sel == nil {
				for i := 0; i < col.Rows; i++ {
					if col.IsNull(i) {
						continue
					}
					v := col.F64[i]
					if cnt == 0 {
						mn, mx = v, v
					} else {
						if v < mn {
							mn = v
						}
						if v > mx {
							mx = v
						}
					}
					cnt++
				}
			} else {
				for _, r := range sel {
					i := int(r)
					if col.IsNull(i) {
						continue
					}
					v := col.F64[i]
					if cnt == 0 {
						mn, mx = v, v
					} else {
						if v < mn {
							mn = v
						}
						if v > mx {
							mx = v
						}
					}
					cnt++
				}
			}
			if cnt == 0 {
				return true
			}
			if !st.hasExtreme {
				st.minF64 = mn
				st.maxF64 = mx
				st.hasExtreme = true
			} else {
				if mn < st.minF64 {
					st.minF64 = mn
				}
				if mx > st.maxF64 {
					st.maxF64 = mx
				}
			}
			st.count += cnt
			return true
		}
	case columnbatch.TypeDynamic:
		// Dynamic (JSON/JSONB/union) columns may hold numeric values; fall back to exact path.
		return false
	default:
		// Non-numeric column (e.g. TypeBytes/TypeBool): numeric aggregates skip non-numbers.
		return true
	}
	return false
}

func finalizeColumnarAggCell(st *columnarAggState, w *Workspace, r *Result) (Cell, error) {
	switch st.kind {
	case aggCount:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.count)}, nil
	case aggSum:
		if st.count == 0 {
			return nullCell(), nil
		}
		switch st.colType {
		case columnbatch.TypeInt64:
			return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.sumI64)}, nil
		case columnbatch.TypeDecimal:
			return columnarDecimalCell(st.sumI64, st.scale, r), nil
		case columnbatch.TypeFloat64:
			return columnarFloatSumCell(st.sumF64), nil
		default:
			return nullCell(), nil
		}
	case aggAvg:
		if st.count == 0 {
			return nullCell(), nil
		}
		switch st.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			acc := aggAcc{
				smallCoeff: st.sumI64,
				smallScale: int64(st.scale),
				dscale:     int32(max(-int64(st.scale), 0)),
				numN:       int(st.count),
			}
			cell, err := w.exactAverageCell(&acc)
			if err != nil {
				return Cell{}, err
			}
			return r.ownFileCell(cell), nil
		case columnbatch.TypeFloat64:
			return columnarFloatAvgCell(st.sumF64, st.count), nil
		default:
			return nullCell(), nil
		}
	case aggMin:
		if !st.hasExtreme {
			return nullCell(), nil
		}
		switch st.colType {
		case columnbatch.TypeInt64:
			return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.minI64)}, nil
		case columnbatch.TypeDecimal:
			return columnarDecimalCell(st.minI64, st.scale, r), nil
		case columnbatch.TypeFloat64:
			return Cell{kind: TypeNumber, word: math.Float64bits(st.minF64)}, nil
		default:
			return nullCell(), nil
		}
	case aggMax:
		if !st.hasExtreme {
			return nullCell(), nil
		}
		switch st.colType {
		case columnbatch.TypeInt64:
			return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.maxI64)}, nil
		case columnbatch.TypeDecimal:
			return columnarDecimalCell(st.maxI64, st.scale, r), nil
		case columnbatch.TypeFloat64:
			return Cell{kind: TypeNumber, word: math.Float64bits(st.maxF64)}, nil
		default:
			return nullCell(), nil
		}
	default:
		return nullCell(), nil
	}
}

// SUM(float8) remains float8 even when the sum is mathematically integral.
// A cellInteger flag would expose a different driver type for those rows.
func columnarFloatSumCell(f float64) Cell {
	return Cell{kind: TypeNumber, word: math.Float64bits(f)}
}

// columnarFloatAvgCell is AVG over a float64 column: float8 division, as
// PostgreSQL's avg(float8) answers.
func columnarFloatAvgCell(sum float64, count int64) Cell {
	return Cell{kind: TypeNumber, word: math.Float64bits(sum / float64(count))}
}

func columnarDecimalCell(unscaled int64, scale int8, r *Result) Cell {
	if scale <= 0 {
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(unscaled)}
	}
	var buf [160]byte
	formatted := appendScaledInt64(buf[:0], unscaled, int(scale))
	raw := r.fileData.appendBytes(formatted)
	f := float64(unscaled) / math.Pow10(int(scale))
	return Cell{kind: TypeNumber, word: math.Float64bits(f), raw: raw}
}

func appendScaledInt64(dst []byte, v int64, scale int) []byte {
	if scale <= 0 {
		return strconv.AppendInt(dst, v, 10)
	}
	neg := v < 0
	var u uint64
	if neg {
		u = uint64(-v)
		dst = append(dst, '-')
	} else {
		u = uint64(v)
	}
	var digits [24]byte
	s := strconv.AppendUint(digits[:0], u, 10)
	if len(s) <= scale {
		dst = append(dst, '0', '.')
		for i := 0; i < scale-len(s); i++ {
			dst = append(dst, '0')
		}
		dst = append(dst, s...)
		return dst
	}
	split := len(s) - scale
	dst = append(dst, s[:split]...)
	dst = append(dst, '.')
	dst = append(dst, s[split:]...)
	return dst
}

// runFileColumnarProjection executes a direct projected scan (SELECT a, b FROM t WHERE ... [LIMIT n])
// without JSON materialization.
func (p *plan) runFileColumnarProjection(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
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

	var rowsScanned uint64
	var batches uint64
	var peakRows int

	limit := -1
	if p.hasLimit {
		limit = p.limit
		if limit == 0 {
			stats.Workers = 1
			stats.ColumnarScan = true
			stats.ColumnarProjectedCols = len(projCols)
			e.Stats = stats
			return true, nil
		}
	}

	scanErr := snapshot.ScanColumnarInto(projCols, &sc.batch, func(b *columnbatch.Batch) error {
		if ok, err := acceptColumnarBatch(&e.Workspace, b.Rows, &rowsScanned, &batches, &peakRows); !ok {
			return err
		}

		var sel []uint16
		filtered := false
		if p.where != nil {
			var ok bool
			sel, ok = evalColumnarPredicate(p.where, b, sc.valToBatch, nil, &sc.pred)
			if !ok {
				return errColumnarNeedFallback
			}
			filtered = true
			if len(sel) == 0 {
				return nil
			}
		}

		addCount := b.Rows
		if filtered {
			addCount = len(sel)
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
			dst := r.Columns[ci].Cells
			if slot < 0 {
				for k := 0; k < addCount; k++ {
					dst = append(dst, nullCell())
				}
				r.Columns[ci].Cells = dst
				continue
			}
			col := &b.Cols[slot]
			if filtered {
				for k := 0; k < addCount; k++ {
					cell := columnarCellAt(col, int(sel[k]), r)
					dst = append(dst, cell)
				}
			} else {
				for k := 0; k < addCount; k++ {
					cell := columnarCellAt(col, k, r)
					dst = append(dst, cell)
				}
			}
			r.Columns[ci].Cells = dst
		}
		r.RowCount += addCount
		if limit >= 0 && r.RowCount >= limit {
			return errStopColumnarScan
		}
		return nil
	})
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil && !errors.Is(scanErr, errStopColumnarScan) {
		return true, scanErr
	}

	stats.Workers = 1
	stats.RowsScanned = rowsScanned
	stats.ProjectedRows = uint64(r.RowCount)
	stats.Batches = batches
	stats.PeakBatchRows = peakRows
	stats.ColumnarScan = true
	stats.ColumnarProjectedCols = len(projCols)
	e.Stats = stats
	return true, nil
}

func columnarCellAt(col *columnbatch.Column, row int, r *Result) Cell {
	if col.IsNull(row) {
		return nullCell()
	}
	switch col.Type {
	case columnbatch.TypeInt64:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(col.I64[row])}
	case columnbatch.TypeFloat64:
		return Cell{kind: TypeNumber, word: math.Float64bits(col.F64[row])}
	case columnbatch.TypeBool:
		if col.Bool(row) {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
		}
		return Cell{kind: TypeBool, raw: falseBytes}
	case columnbatch.TypeDecimal:
		return columnarDecimalCell(col.I64[row], col.Scale, r)
	case columnbatch.TypeBytes:
		raw := col.Bytes(row)
		copied := r.fileData.appendBytes(raw)
		return Cell{kind: TypeString, text: byteview.String(copied)}
	default:
		return nullCell()
	}
}

// --- Columnar Ordered Comparison & Bounded Top-N Heap ---

func compareColumnarKeyVal(a, b *columnarGroupKeyVal, arenaA, arenaB []byte, dir Direction) int {
	if a.isNull || b.isNull {
		return compareOrderedNulls(a.isNull, b.isNull, dir)
	}
	var cmp int
	switch a.typ {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		switch {
		case a.i64 < b.i64:
			cmp = -1
		case a.i64 > b.i64:
			cmp = 1
		}
	case columnbatch.TypeFloat64:
		af, bf := a.f64, b.f64
		switch {
		case af < bf:
			cmp = -1
		case af > bf:
			cmp = 1
		case math.IsNaN(af) && !math.IsNaN(bf):
			cmp = 1
		case !math.IsNaN(af) && math.IsNaN(bf):
			cmp = -1
		}
	case columnbatch.TypeBool:
		if a.bval != b.bval {
			if !a.bval {
				cmp = -1
			} else {
				cmp = 1
			}
		}
	case columnbatch.TypeBytes:
		cmp = bytes.Compare(arenaA[a.strOff:a.strOff+a.strLen], arenaB[b.strOff:b.strOff+b.strLen])
	}
	if dir.descending() {
		return -cmp
	}
	return cmp
}

func compareBatchCellToKeyVal(
	col *columnbatch.Column,
	row int,
	kv *columnarGroupKeyVal,
	arena []byte,
	dir Direction,
) int {
	aNull := col == nil || col.IsNull(row)
	if aNull || kv.isNull {
		return compareOrderedNulls(aNull, kv.isNull, dir)
	}
	var cmp int
	switch col.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		av, bv := col.I64[row], kv.i64
		if av < bv {
			cmp = -1
		} else if av > bv {
			cmp = 1
		}
	case columnbatch.TypeFloat64:
		af, bf := col.F64[row], kv.f64
		switch {
		case af < bf:
			cmp = -1
		case af > bf:
			cmp = 1
		case math.IsNaN(af) && !math.IsNaN(bf):
			cmp = 1
		case !math.IsNaN(af) && math.IsNaN(bf):
			cmp = -1
		}
	case columnbatch.TypeBool:
		av, bv := col.Bool(row), kv.bval
		if av != bv {
			if !av {
				cmp = -1
			} else {
				cmp = 1
			}
		}
	case columnbatch.TypeBytes:
		cmp = bytes.Compare(col.Bytes(row), arena[kv.strOff:kv.strOff+kv.strLen])
	}
	if dir.descending() {
		return -cmp
	}
	return cmp
}

func extractBatchKeyVal(col *columnbatch.Column, row int, arena *[]byte) columnarGroupKeyVal {
	if col == nil || col.IsNull(row) {
		if col != nil {
			return columnarGroupKeyVal{isNull: true, typ: col.Type, scale: col.Scale}
		}
		return columnarGroupKeyVal{isNull: true}
	}
	kv := columnarGroupKeyVal{typ: col.Type, scale: col.Scale}
	switch col.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		kv.i64 = col.I64[row]
	case columnbatch.TypeFloat64:
		kv.f64 = col.F64[row]
	case columnbatch.TypeBool:
		kv.bval = col.Bool(row)
	case columnbatch.TypeBytes:
		raw := col.Bytes(row)
		kv.strOff = len(*arena)
		kv.strLen = len(raw)
		*arena = append(*arena, raw...)
	}
	return kv
}

// columnarTopNHeap maintains a bounded max-heap of at most limit winning rows
// (worst winner at index 0) with zero Go pointers per row so warm Top-N scans
// allocate nothing.
type columnarTopNHeap struct {
	limit     int
	numOrder  int
	numProj   int
	orderDirs []Direction
	slots     []int                 // heap of slot indices into orderVals/projVals
	orderVals []columnarGroupKeyVal // stride numOrder per slot
	projVals  []columnarGroupKeyVal // stride numProj per slot
	arena     []byte
	arenaTmp  []byte
	liveBytes int
	count     int
}

func (h *columnarTopNHeap) reset(limit int, order []planOrder, numProj int) {
	h.limit = limit
	h.numOrder = len(order)
	h.numProj = numProj
	if cap(h.orderDirs) < len(order) {
		h.orderDirs = make([]Direction, len(order))
	} else {
		h.orderDirs = h.orderDirs[:len(order)]
	}
	for i := range order {
		h.orderDirs[i] = order[i].dir
	}
	h.slots = h.slots[:0]
	h.orderVals = h.orderVals[:0]
	h.projVals = h.projVals[:0]
	h.arena = h.arena[:0]
	h.arenaTmp = h.arenaTmp[:0]
	h.liveBytes = 0
	h.count = 0
}

func (h *columnarTopNHeap) release() {
	h.orderDirs = nil
	h.slots = nil
	h.orderVals = nil
	h.projVals = nil
	h.arena = nil
	h.arenaTmp = nil
	h.liveBytes = 0
	h.count = 0
}

// compactArenaIfNeeded reclaims dead string bytes left behind by evicted heap
// winners so pathological eviction orders stay bounded to O(live winners).
func (h *columnarTopNHeap) compactArenaIfNeeded() {
	if len(h.arena) <= 64*1024 || len(h.arena) <= h.liveBytes*4 {
		return
	}
	dst := h.arenaTmp[:0]
	for i := range h.orderVals {
		kv := &h.orderVals[i]
		if !kv.isNull && kv.typ == columnbatch.TypeBytes && kv.strLen > 0 {
			off := len(dst)
			dst = append(dst, h.arena[kv.strOff:kv.strOff+kv.strLen]...)
			kv.strOff = off
		}
	}
	for i := range h.projVals {
		kv := &h.projVals[i]
		if !kv.isNull && kv.typ == columnbatch.TypeBytes && kv.strLen > 0 {
			off := len(dst)
			dst = append(dst, h.arena[kv.strOff:kv.strOff+kv.strLen]...)
			kv.strOff = off
		}
	}
	h.arenaTmp = h.arena[:0]
	h.arena = dst
	h.liveBytes = len(dst)
}

// worse reports whether slotA sorts strictly AFTER slotB (so slotA should sit
// closer to the max-heap root and be evicted first).
func (h *columnarTopNHeap) worse(slotA, slotB int) bool {
	baseA := slotA * h.numOrder
	baseB := slotB * h.numOrder
	for i := 0; i < h.numOrder; i++ {
		c := compareColumnarKeyVal(&h.orderVals[baseA+i], &h.orderVals[baseB+i], h.arena, h.arena, h.orderDirs[i])
		if c != 0 {
			return c > 0
		}
	}
	return false
}

func (h *columnarTopNHeap) siftUp(idx int) {
	for idx > 0 {
		parent := (idx - 1) >> 1
		if !h.worse(h.slots[idx], h.slots[parent]) {
			break
		}
		h.slots[idx], h.slots[parent] = h.slots[parent], h.slots[idx]
		idx = parent
	}
}

func (h *columnarTopNHeap) siftDown(idx int) {
	n := len(h.slots)
	for {
		left := (idx << 1) + 1
		if left >= n {
			break
		}
		largest := left
		if right := left + 1; right < n && h.worse(h.slots[right], h.slots[left]) {
			largest = right
		}
		if !h.worse(h.slots[largest], h.slots[idx]) {
			break
		}
		h.slots[idx], h.slots[largest] = h.slots[largest], h.slots[idx]
		idx = largest
	}
}

func (h *columnarTopNHeap) pushFromBatch(
	b *columnbatch.Batch,
	row int,
	orderSlots []int,
	projSlots []int,
) {
	if h.count < h.limit {
		slot := h.count
		h.count++
		for _, os := range orderSlots {
			var col *columnbatch.Column
			if os >= 0 {
				col = &b.Cols[os]
			}
			kv := extractBatchKeyVal(col, row, &h.arena)
			h.liveBytes += kv.strLen
			h.orderVals = append(h.orderVals, kv)
		}
		for _, ps := range projSlots {
			var col *columnbatch.Column
			if ps >= 0 {
				col = &b.Cols[ps]
			}
			kv := extractBatchKeyVal(col, row, &h.arena)
			h.liveBytes += kv.strLen
			h.projVals = append(h.projVals, kv)
		}
		h.slots = append(h.slots, slot)
		h.siftUp(len(h.slots) - 1)
		return
	}
	// Replace worst element at heap root (h.slots[0]).
	slot := h.slots[0]
	oBase := slot * h.numOrder
	for i, os := range orderSlots {
		var col *columnbatch.Column
		if os >= 0 {
			col = &b.Cols[os]
		}
		h.liveBytes -= h.orderVals[oBase+i].strLen
		kv := extractBatchKeyVal(col, row, &h.arena)
		h.liveBytes += kv.strLen
		h.orderVals[oBase+i] = kv
	}
	pBase := slot * h.numProj
	for i, ps := range projSlots {
		var col *columnbatch.Column
		if ps >= 0 {
			col = &b.Cols[ps]
		}
		h.liveBytes -= h.projVals[pBase+i].strLen
		kv := extractBatchKeyVal(col, row, &h.arena)
		h.liveBytes += kv.strLen
		h.projVals[pBase+i] = kv
	}
	h.siftDown(0)
	h.compactArenaIfNeeded()
}

func (h *columnarTopNHeap) mergeFrom(src *columnarTopNHeap) {
	for _, srcSlot := range src.slots {
		oSrc := srcSlot * src.numOrder
		pSrc := srcSlot * src.numProj
		if h.count < h.limit {
			slot := h.count
			h.count++
			for i := 0; i < h.numOrder; i++ {
				kv := src.orderVals[oSrc+i]
				if !kv.isNull && kv.typ == columnbatch.TypeBytes {
					raw := src.arena[kv.strOff : kv.strOff+kv.strLen]
					kv.strOff = len(h.arena)
					h.arena = append(h.arena, raw...)
					h.liveBytes += len(raw)
				}
				h.orderVals = append(h.orderVals, kv)
			}
			for i := 0; i < h.numProj; i++ {
				kv := src.projVals[pSrc+i]
				if !kv.isNull && kv.typ == columnbatch.TypeBytes {
					raw := src.arena[kv.strOff : kv.strOff+kv.strLen]
					kv.strOff = len(h.arena)
					h.arena = append(h.arena, raw...)
					h.liveBytes += len(raw)
				}
				h.projVals = append(h.projVals, kv)
			}
			h.slots = append(h.slots, slot)
			h.siftUp(len(h.slots) - 1)
			continue
		}
		// Compare srcSlot against h's worst element at h.slots[0].
		worstSlot := h.slots[0]
		wBase := worstSlot * h.numOrder
		better := false
		for i := 0; i < h.numOrder; i++ {
			c := compareColumnarKeyVal(&src.orderVals[oSrc+i], &h.orderVals[wBase+i], src.arena, h.arena, h.orderDirs[i])
			if c != 0 {
				better = c < 0
				break
			}
		}
		if !better {
			continue
		}
		for i := 0; i < h.numOrder; i++ {
			h.liveBytes -= h.orderVals[wBase+i].strLen
			kv := src.orderVals[oSrc+i]
			if !kv.isNull && kv.typ == columnbatch.TypeBytes {
				raw := src.arena[kv.strOff : kv.strOff+kv.strLen]
				kv.strOff = len(h.arena)
				h.arena = append(h.arena, raw...)
				h.liveBytes += len(raw)
			}
			h.orderVals[wBase+i] = kv
		}
		pBase := worstSlot * h.numProj
		for i := 0; i < h.numProj; i++ {
			h.liveBytes -= h.projVals[pBase+i].strLen
			kv := src.projVals[pSrc+i]
			if !kv.isNull && kv.typ == columnbatch.TypeBytes {
				raw := src.arena[kv.strOff : kv.strOff+kv.strLen]
				kv.strOff = len(h.arena)
				h.arena = append(h.arena, raw...)
				h.liveBytes += len(raw)
			}
			h.projVals[pBase+i] = kv
		}
		h.siftDown(0)
		h.compactArenaIfNeeded()
	}
}

// runFileColumnarTopN executes SELECT ... FROM t [WHERE ...] ORDER BY ... LIMIT k
// directly over ScanColumnarInto / ScanColumnarParallel using a bounded max-heap
// of size k with fast first-key rejection and zero JSON materialization.
func (p *plan) runFileColumnarTopN(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	k := p.limit
	if k == 0 {
		if err := prepareResult(&e.Result, p, 0); err != nil {
			return true, err
		}
		stats.Workers = 1
		stats.ColumnarScan = true
		stats.ColumnarProjectedCols = len(projCols)
		e.Stats = stats
		return true, nil
	}
	for _, pc := range p.columns {
		if pc.value < 0 {
			return false, nil
		}
	}

	var orderSlotsBuf [16]int
	var orderSlots []int
	if len(p.order) <= len(orderSlotsBuf) {
		orderSlots = orderSlotsBuf[:len(p.order)]
	} else {
		orderSlots = make([]int, len(p.order))
	}
	for i, o := range p.order {
		orderSlots[i] = sc.valToBatch[o.value]
	}

	var projSlotsBuf [32]int
	var projSlots []int
	if len(p.columns) <= len(projSlotsBuf) {
		projSlots = projSlotsBuf[:len(p.columns)]
	} else {
		projSlots = make([]int, len(p.columns))
	}
	for i, pc := range p.columns {
		projSlots[i] = sc.valToBatch[pc.value]
	}

	dir0 := p.order[0].dir
	os0 := orderSlots[0]
	numOrder := len(p.order)

	processBatch := func(b *columnbatch.Batch, h *columnarTopNHeap, pred *columnarPredScratch) error {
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

		var sel []uint16
		filtered := false
		if p.where != nil {
			var ok bool
			sel, ok = evalColumnarPredicate(p.where, b, sc.valToBatch, nil, pred)
			if !ok {
				return errColumnarNeedFallback
			}
			filtered = true
			if len(sel) == 0 {
				return nil
			}
		}

		active := b.Rows
		if filtered {
			active = len(sel)
		}

		var col0 *columnbatch.Column
		if os0 >= 0 {
			col0 = &b.Cols[os0]
		}

		// Specialized inner loop for the hottest case: non-null float64 or int64
		// primary sort key once the heap is full (rejects >99.9% of rows in 1 compare).
		if col0 != nil && !col0.HasNulls() {
			switch col0.Type {
			case columnbatch.TypeFloat64:
				f64 := col0.F64
				desc := dir0.descending()
				for idx := 0; idx < active; idx++ {
					row := idx
					if filtered {
						row = int(sel[idx])
					}
					if h.count == k {
						worstSlot := h.slots[0]
						w0 := &h.orderVals[worstSlot*numOrder]
						if !w0.isNull {
							v := f64[row]
							if desc {
								if v < w0.f64 {
									continue
								}
								if !(v > w0.f64) {
									if !rowBeatsHeapRoot(b, row, h, orderSlots, 0) {
										continue
									}
								}
							} else {
								if v > w0.f64 {
									continue
								}
								if !(v < w0.f64) {
									if !rowBeatsHeapRoot(b, row, h, orderSlots, 0) {
										continue
									}
								}
							}
						} else if !rowBeatsHeapRoot(b, row, h, orderSlots, 0) {
							continue
						}
					}
					h.pushFromBatch(b, row, orderSlots, projSlots)
				}
				return nil
			case columnbatch.TypeInt64, columnbatch.TypeDecimal:
				i64 := col0.I64
				desc := dir0.descending()
				for idx := 0; idx < active; idx++ {
					row := idx
					if filtered {
						row = int(sel[idx])
					}
					if h.count == k {
						worstSlot := h.slots[0]
						w0 := &h.orderVals[worstSlot*numOrder]
						if !w0.isNull {
							v := i64[row]
							if desc {
								if v < w0.i64 {
									continue
								}
								if v == w0.i64 {
									if !rowBeatsHeapRoot(b, row, h, orderSlots, 1) {
										continue
									}
								}
							} else {
								if v > w0.i64 {
									continue
								}
								if v == w0.i64 {
									if !rowBeatsHeapRoot(b, row, h, orderSlots, 1) {
										continue
									}
								}
							}
						} else if !rowBeatsHeapRoot(b, row, h, orderSlots, 0) {
							continue
						}
					}
					h.pushFromBatch(b, row, orderSlots, projSlots)
				}
				return nil
			}
		}

		// General typed loop (nullable columns, bytes, bool).
		for idx := 0; idx < active; idx++ {
			row := idx
			if filtered {
				row = int(sel[idx])
			}
			if h.count == k && !rowBeatsHeapRoot(b, row, h, orderSlots, 0) {
				continue
			}
			h.pushFromBatch(b, row, orderSlots, projSlots)
		}
		return nil
	}

	var rowsScanned uint64
	var batches uint64
	var peakRows int
	workers := stats.Workers
	if workers < 1 || snapshot.Len() < columnarParallelMinRows {
		workers = 1
	}

	sc.topN.reset(k, p.order, len(p.columns))
	var scanErr error
	if workers == 1 {
		scanErr = snapshot.ScanColumnarInto(projCols, &sc.batch, func(b *columnbatch.Batch) error {
			if ok, err := acceptColumnarBatch(&e.Workspace, b.Rows, &rowsScanned, &batches, &peakRows); !ok {
				return err
			}
			return processBatch(b, &sc.topN, &sc.pred)
		})
	} else {
		ws := sc.ensureWorkers(workers)
		for w := 0; w < workers; w++ {
			ws[w].topN.reset(k, p.order, len(p.columns))
			ws[w].rowsScanned = 0
			ws[w].batches = 0
			ws[w].peakRows = 0
		}
		scanErr = snapshot.ScanColumnarParallel(workers, projCols, func(w int, b *columnbatch.Batch) error {
			ww := &ws[w]
			if ok, err := acceptColumnarBatch(&e.Workspace, b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
				return err
			}
			return processBatch(b, &ww.topN, &ww.pred)
		})
		if scanErr == nil {
			for w := 0; w < workers; w++ {
				ww := &ws[w]
				rowsScanned += ww.rowsScanned
				batches += ww.batches
				if ww.peakRows > peakRows {
					peakRows = ww.peakRows
				}
				sc.topN.mergeFrom(&ww.topN)
			}
		}
	}
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return false, nil
	}
	if scanErr != nil {
		return true, scanErr
	}

	// Sort the <= k winners in exact ORDER BY order.
	winners := sc.topN.slots
	slices.SortFunc(winners, func(a, b int) int {
		baseA := a * numOrder
		baseB := b * numOrder
		for i := 0; i < numOrder; i++ {
			c := compareColumnarKeyVal(&sc.topN.orderVals[baseA+i], &sc.topN.orderVals[baseB+i], sc.topN.arena, sc.topN.arena, sc.topN.orderDirs[i])
			if c != 0 {
				return c
			}
		}
		return 0
	})

	outRows := len(winners)
	r := &e.Result
	if err := prepareResult(r, p, outRows); err != nil {
		return true, err
	}
	numProj := len(p.columns)
	for rowOut, slot := range winners {
		pBase := slot * numProj
		for ci := 0; ci < numProj; ci++ {
			r.Columns[ci].Cells[rowOut] = columnarGroupKeyCell(&sc.topN.projVals[pBase+ci], sc.topN.arena, r)
		}
	}
	r.RowCount = outRows

	stats.Workers = workers
	stats.RowsScanned = rowsScanned
	stats.ProjectedRows = uint64(outRows)
	stats.Batches = batches
	stats.PeakBatchRows = peakRows
	stats.ColumnarScan = true
	stats.ColumnarProjectedCols = len(projCols)
	e.Stats = stats
	return true, nil
}

func rowBeatsHeapRoot(
	b *columnbatch.Batch,
	row int,
	h *columnarTopNHeap,
	orderSlots []int,
	startKey int,
) bool {
	worstSlot := h.slots[0]
	wBase := worstSlot * h.numOrder
	for i := startKey; i < h.numOrder; i++ {
		var col *columnbatch.Column
		if os := orderSlots[i]; os >= 0 {
			col = &b.Cols[os]
		}
		c := compareBatchCellToKeyVal(col, row, &h.orderVals[wBase+i], h.arena, h.orderDirs[i])
		if c != 0 {
			return c < 0
		}
	}
	return false
}

// --- Vectorized GROUP BY over "VCSB" ---

type columnarGroupKeyVal struct {
	isNull bool
	typ    columnbatch.ColType
	scale  int8
	i64    int64
	f64    float64
	bval   bool
	strOff int
	strLen int
}

type columnarGroupEntry struct {
	hash     uint64
	keyStart int
	aggStart int
}

type columnarGroupTable struct {
	buckets []int32 // 1-based index into entries, 0 = empty
	entries []columnarGroupEntry
	keys    []columnarGroupKeyVal
	aggs    []columnarAggState
	arena   []byte
}

func (g *columnarGroupTable) reset() {
	clear(g.buckets)
	g.entries = g.entries[:0]
	g.keys = g.keys[:0]
	g.aggs = g.aggs[:0]
	g.arena = g.arena[:0]
}

func (g *columnarGroupTable) release() {
	g.buckets = nil
	g.entries = nil
	g.keys = nil
	g.aggs = nil
	g.arena = nil
}

func (g *columnarGroupTable) ensureCapacity(minBuckets int) {
	if len(g.buckets) >= minBuckets {
		return
	}
	size := 64
	for size < minBuckets {
		size <<= 1
	}
	g.buckets = make([]int32, size)
	mask := uint64(size - 1)
	for i := range g.entries {
		slot := g.entries[i].hash & mask
		for g.buckets[slot] != 0 {
			slot = (slot + 1) & mask
		}
		g.buckets[slot] = int32(i + 1)
	}
}

func (g *columnarGroupTable) matchRow(entry *columnarGroupEntry, b *columnbatch.Batch, groupCols []int, valToBatch []int, row int) bool {
	for k, vc := range groupCols {
		kv := &g.keys[entry.keyStart+k]
		slot := valToBatch[vc]
		if slot < 0 {
			if !kv.isNull {
				return false
			}
			continue
		}
		col := &b.Cols[slot]
		if col.IsNull(row) {
			if !kv.isNull {
				return false
			}
			continue
		}
		if kv.isNull || kv.typ != col.Type {
			return false
		}
		switch col.Type {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			if kv.i64 != col.I64[row] {
				return false
			}
		case columnbatch.TypeFloat64:
			a, bVal := kv.f64, col.F64[row]
			if math.IsNaN(a) && math.IsNaN(bVal) {
				continue
			}
			if math.Float64bits(a) != math.Float64bits(bVal) && !(a == 0 && bVal == 0) {
				return false
			}
		case columnbatch.TypeBool:
			if kv.bval != col.Bool(row) {
				return false
			}
		case columnbatch.TypeBytes:
			if !bytes.Equal(g.arena[kv.strOff:kv.strOff+kv.strLen], col.Bytes(row)) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (g *columnarGroupTable) findOrInsert(
	hash uint64,
	b *columnbatch.Batch,
	groupCols []int,
	valToBatch []int,
	planCols []planColumn,
	row int,
) int {
	if len(g.buckets) == 0 {
		g.ensureCapacity(64)
	} else if (len(g.entries)+1)*2 > len(g.buckets) {
		g.ensureCapacity(len(g.buckets) * 2)
	}
	mask := uint64(len(g.buckets) - 1)
	slot := hash & mask
	for {
		idx := g.buckets[slot]
		if idx == 0 {
			break
		}
		e := &g.entries[idx-1]
		if e.hash == hash && g.matchRow(e, b, groupCols, valToBatch, row) {
			return int(idx - 1)
		}
		slot = (slot + 1) & mask
	}

	entryIdx := len(g.entries)
	keyStart := len(g.keys)
	for _, vc := range groupCols {
		colSlot := valToBatch[vc]
		if colSlot < 0 {
			g.keys = append(g.keys, columnarGroupKeyVal{isNull: true})
			continue
		}
		col := &b.Cols[colSlot]
		if col.IsNull(row) {
			g.keys = append(g.keys, columnarGroupKeyVal{isNull: true, typ: col.Type})
			continue
		}
		kv := columnarGroupKeyVal{typ: col.Type, scale: col.Scale}
		switch col.Type {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			kv.i64 = col.I64[row]
		case columnbatch.TypeFloat64:
			kv.f64 = col.F64[row]
		case columnbatch.TypeBool:
			kv.bval = col.Bool(row)
		case columnbatch.TypeBytes:
			raw := col.Bytes(row)
			kv.strOff = len(g.arena)
			kv.strLen = len(raw)
			g.arena = append(g.arena, raw...)
		}
		g.keys = append(g.keys, kv)
	}

	aggStart := len(g.aggs)
	for _, pc := range planCols {
		g.aggs = append(g.aggs, columnarAggState{kind: pc.agg})
	}
	g.entries = append(g.entries, columnarGroupEntry{
		hash:     hash,
		keyStart: keyStart,
		aggStart: aggStart,
	})
	g.buckets[slot] = int32(entryIdx + 1)
	return entryIdx
}

type columnarAggOpCode uint8

const (
	aggOpCountStar columnarAggOpCode = iota + 1
	aggOpCountCol
	aggOpSumI64
	aggOpSumF64
	aggOpMinMaxI64
	aggOpMinMaxF64
)

type columnarAggOp struct {
	code    columnarAggOpCode
	aggIdx  int
	colSlot int
	colType columnbatch.ColType
	scale   int8
}

func buildColumnarAggOps(dst []columnarAggOp, planCols []planColumn, valToBatch, numToBatch []int, b *columnbatch.Batch) ([]columnarAggOp, bool) {
	dst = dst[:0]
	for ci, pc := range planCols {
		if pc.agg == aggNone {
			continue
		}
		switch pc.agg {
		case aggCount:
			if pc.value < 0 {
				dst = append(dst, columnarAggOp{code: aggOpCountStar, aggIdx: ci, colSlot: -1})
			} else {
				slot := valToBatch[pc.value]
				if slot >= 0 {
					dst = append(dst, columnarAggOp{code: aggOpCountCol, aggIdx: ci, colSlot: slot})
				}
			}
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 {
				return dst, false
			}
			slot := numToBatch[pc.num]
			if slot < 0 {
				continue
			}
			col := &b.Cols[slot]
			switch col.Type {
			case columnbatch.TypeInt64, columnbatch.TypeDecimal:
				code := aggOpSumI64
				if pc.agg == aggMin || pc.agg == aggMax {
					code = aggOpMinMaxI64
				}
				dst = append(dst, columnarAggOp{code: code, aggIdx: ci, colSlot: slot, colType: col.Type, scale: col.Scale})
			case columnbatch.TypeFloat64:
				code := aggOpSumF64
				if pc.agg == aggMin || pc.agg == aggMax {
					code = aggOpMinMaxF64
				}
				dst = append(dst, columnarAggOp{code: code, aggIdx: ci, colSlot: slot, colType: col.Type})
			case columnbatch.TypeDynamic:
				return dst, false
			}
		}
	}
	return dst, true
}

func (g *columnarGroupTable) findOrInsertInt64(v int64, colType columnbatch.ColType, scale int8, planCols []planColumn) int {
	h := columnbatch.MixHash64(0, uint64(v))
	if len(g.buckets) == 0 {
		g.ensureCapacity(64)
	} else if (len(g.entries)+1)*2 > len(g.buckets) {
		g.ensureCapacity(len(g.buckets) * 2)
	}
	mask := uint64(len(g.buckets) - 1)
	slot := h & mask
	for {
		idx := g.buckets[slot]
		if idx == 0 {
			break
		}
		e := &g.entries[idx-1]
		if e.hash == h {
			kv := &g.keys[e.keyStart]
			if !kv.isNull && kv.i64 == v {
				return int(idx - 1)
			}
		}
		slot = (slot + 1) & mask
	}
	entryIdx := len(g.entries)
	keyStart := len(g.keys)
	g.keys = append(g.keys, columnarGroupKeyVal{typ: colType, scale: scale, i64: v})
	aggStart := len(g.aggs)
	for _, pc := range planCols {
		g.aggs = append(g.aggs, columnarAggState{kind: pc.agg})
	}
	g.entries = append(g.entries, columnarGroupEntry{
		hash:     h,
		keyStart: keyStart,
		aggStart: aggStart,
	})
	g.buckets[slot] = int32(entryIdx + 1)
	return entryIdx
}

func (g *columnarGroupTable) matchKeyVals(entry *columnarGroupEntry, srcKeys []columnarGroupKeyVal, srcArena []byte) bool {
	for k := range srcKeys {
		a := &g.keys[entry.keyStart+k]
		b := &srcKeys[k]
		if a.isNull != b.isNull {
			return false
		}
		if a.isNull {
			continue
		}
		if a.typ != b.typ {
			return false
		}
		switch a.typ {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			if a.i64 != b.i64 {
				return false
			}
		case columnbatch.TypeFloat64:
			if math.IsNaN(a.f64) && math.IsNaN(b.f64) {
				continue
			}
			if math.Float64bits(a.f64) != math.Float64bits(b.f64) && !(a.f64 == 0 && b.f64 == 0) {
				return false
			}
		case columnbatch.TypeBool:
			if a.bval != b.bval {
				return false
			}
		case columnbatch.TypeBytes:
			if !bytes.Equal(g.arena[a.strOff:a.strOff+a.strLen], srcArena[b.strOff:b.strOff+b.strLen]) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (g *columnarGroupTable) mergeEntry(src *columnarGroupTable, se *columnarGroupEntry, numGroupCols int, planCols []planColumn) bool {
	numAggs := len(planCols)
	srcKeys := src.keys[se.keyStart : se.keyStart+numGroupCols]
	if len(g.buckets) == 0 {
		g.ensureCapacity(64)
	} else if (len(g.entries)+1)*2 > len(g.buckets) {
		g.ensureCapacity(len(g.buckets) * 2)
	}
	mask := uint64(len(g.buckets) - 1)
	slot := se.hash & mask
	foundIdx := -1
	for {
		idx := g.buckets[slot]
		if idx == 0 {
			break
		}
		de := &g.entries[idx-1]
		if de.hash == se.hash && g.matchKeyVals(de, srcKeys, src.arena) {
			foundIdx = int(idx - 1)
			break
		}
		slot = (slot + 1) & mask
	}
	if foundIdx >= 0 {
		dstAggs := g.aggs[g.entries[foundIdx].aggStart:]
		srcAggs := src.aggs[se.aggStart:]
		for ci := 0; ci < numAggs; ci++ {
			if planCols[ci].agg == aggNone {
				continue
			}
			if !mergeColumnarAggState(&dstAggs[ci], &srcAggs[ci]) {
				return false
			}
		}
		return true
	}
	entryIdx := len(g.entries)
	keyStart := len(g.keys)
	for k := range srcKeys {
		kv := srcKeys[k]
		if !kv.isNull && kv.typ == columnbatch.TypeBytes {
			raw := src.arena[kv.strOff : kv.strOff+kv.strLen]
			kv.strOff = len(g.arena)
			g.arena = append(g.arena, raw...)
		}
		g.keys = append(g.keys, kv)
	}
	aggStart := len(g.aggs)
	g.aggs = append(g.aggs, src.aggs[se.aggStart:se.aggStart+numAggs]...)
	g.entries = append(g.entries, columnarGroupEntry{
		hash:     se.hash,
		keyStart: keyStart,
		aggStart: aggStart,
	})
	g.buckets[slot] = int32(entryIdx + 1)
	return true
}

func (g *columnarGroupTable) mergeFrom(src *columnarGroupTable, numGroupCols int, planCols []planColumn) bool {
	for ei := range src.entries {
		if !g.mergeEntry(src, &src.entries[ei], numGroupCols, planCols) {
			return false
		}
	}
	return true
}

func applyColumnarAggOps(aggs []columnarAggState, ops []columnarAggOp, b *columnbatch.Batch, row int) bool {
	for i := range ops {
		op := &ops[i]
		st := &aggs[op.aggIdx]
		switch op.code {
		case aggOpCountStar:
			st.count++
		case aggOpCountCol:
			if !b.Cols[op.colSlot].IsNull(row) {
				st.count++
			}
		case aggOpSumI64:
			col := &b.Cols[op.colSlot]
			if col.IsNull(row) {
				continue
			}
			st.colType = op.colType
			st.scale = op.scale
			sum, ok := checkedAddInt64(st.sumI64, col.I64[row])
			if !ok {
				return false
			}
			st.sumI64 = sum
			st.count++
		case aggOpSumF64:
			col := &b.Cols[op.colSlot]
			if col.IsNull(row) {
				continue
			}
			st.colType = columnbatch.TypeFloat64
			st.sumF64 += col.F64[row]
			st.count++
		case aggOpMinMaxI64:
			col := &b.Cols[op.colSlot]
			if col.IsNull(row) {
				continue
			}
			st.colType = op.colType
			st.scale = op.scale
			v := col.I64[row]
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
		case aggOpMinMaxF64:
			col := &b.Cols[op.colSlot]
			if col.IsNull(row) {
				continue
			}
			st.colType = columnbatch.TypeFloat64
			v := col.F64[row]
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
		}
	}
	return true
}

func (g *columnarGroupTable) mergeFromPartition(
	src *columnarGroupTable,
	numGroupCols int,
	planCols []planColumn,
	part int,
	partShift uint,
) bool {
	for ei := range src.entries {
		se := &src.entries[ei]
		if int(se.hash>>partShift) != part {
			continue
		}
		if !g.mergeEntry(src, se, numGroupCols, planCols) {
			return false
		}
	}
	return true
}

// --- Compact Dense Direct-Indexed & Sparse Flat Open-Addressed GROUP BY ---

func acceptColumnarBatch(ws *Workspace, rows int, rowsScanned, batches *uint64, peakRows *int) (bool, error) {
	if err := ws.checkCanceled(); err != nil {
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

func applyOrderDir(cmp int, dir Direction) int {
	if dir.descending() {
		return -cmp
	}
	return cmp
}

func compareOrderedInt64(a, b int64, dir Direction) int {
	var cmp int
	switch {
	case a < b:
		cmp = -1
	case a > b:
		cmp = 1
	}
	return applyOrderDir(cmp, dir)
}

func compareOrderedFloat64(a, b float64, dir Direction) int {
	var cmp int
	switch {
	case a < b:
		cmp = -1
	case a > b:
		cmp = 1
	case math.IsNaN(a) && !math.IsNaN(b):
		cmp = 1
	case !math.IsNaN(a) && math.IsNaN(b):
		cmp = -1
	}
	return applyOrderDir(cmp, dir)
}

// compareOrderedRatioI64 compares sumA/cntA vs sumB/cntB (cntA>0, cntB>0) with
// exact 128-bit signed cross-multiplication.
func compareOrderedRatioI64(sumA, cntA, sumB, cntB int64, dir Direction) int {
	var cmp int
	switch {
	case sumA < 0 && sumB >= 0:
		cmp = -1
	case sumA >= 0 && sumB < 0:
		cmp = 1
	case sumA >= 0:
		hiA, loA := bits.Mul64(uint64(sumA), uint64(cntB))
		hiB, loB := bits.Mul64(uint64(sumB), uint64(cntA))
		switch {
		case hiA < hiB || (hiA == hiB && loA < loB):
			cmp = -1
		case hiA > hiB || (hiA == hiB && loA > loB):
			cmp = 1
		}
	default:
		hiA, loA := bits.Mul64(absUint64(sumA), uint64(cntB))
		hiB, loB := bits.Mul64(absUint64(sumB), uint64(cntA))
		switch {
		case hiA > hiB || (hiA == hiB && loA > loB):
			cmp = -1
		case hiA < hiB || (hiA == hiB && loA < loB):
			cmp = 1
		}
	}
	return applyOrderDir(cmp, dir)
}

func absUint64(v int64) uint64 {
	if v >= 0 {
		return uint64(v)
	}
	return uint64(-(v + 1)) + 1
}

func applyGroupPostHeaders(r *Result, headers []string) {
	for ci := 0; ci < len(headers) && ci < len(r.Columns); ci++ {
		r.Columns[ci].Header = headers[ci]
	}
}

func nextPow2AtMost(n, maxVal int) int {
	p := 1
	for p < n && p < maxVal {
		p <<= 1
	}
	return p
}

func (s *fileColumnarScratch) ensureMergeParts(n int) []columnarGroupTable {
	if cap(s.mergeParts) < n {
		old := s.mergeParts
		s.mergeParts = make([]columnarGroupTable, n)
		copy(s.mergeParts, old)
	} else {
		s.mergeParts = s.mergeParts[:n]
	}
	return s.mergeParts
}

func compareColumnarAggState(a, b *columnarAggState, dir Direction) (int, bool) {
	switch a.kind {
	case aggCount:
		return compareOrderedInt64(a.count, b.count, dir), true
	case aggSum:
		if a.count == 0 || b.count == 0 {
			return compareOrderedNulls(a.count == 0, b.count == 0, dir), true
		}
		if a.colType != b.colType || a.scale != b.scale {
			return 0, false
		}
		switch a.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			return compareOrderedInt64(a.sumI64, b.sumI64, dir), true
		case columnbatch.TypeFloat64:
			return compareOrderedFloat64(a.sumF64, b.sumF64, dir), true
		default:
			return 0, false
		}
	case aggAvg:
		if a.count == 0 || b.count == 0 {
			return compareOrderedNulls(a.count == 0, b.count == 0, dir), true
		}
		if a.colType != b.colType || a.scale != b.scale {
			return 0, false
		}
		switch a.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			return compareOrderedRatioI64(a.sumI64, a.count, b.sumI64, b.count, dir), true
		case columnbatch.TypeFloat64:
			return compareOrderedFloat64(a.sumF64/float64(a.count), b.sumF64/float64(b.count), dir), true
		default:
			return 0, false
		}
	case aggMin:
		if !a.hasExtreme || !b.hasExtreme {
			return compareOrderedNulls(!a.hasExtreme, !b.hasExtreme, dir), true
		}
		if a.colType != b.colType || a.scale != b.scale {
			return 0, false
		}
		switch a.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			return compareOrderedInt64(a.minI64, b.minI64, dir), true
		case columnbatch.TypeFloat64:
			return compareOrderedFloat64(a.minF64, b.minF64, dir), true
		default:
			return 0, false
		}
	case aggMax:
		if !a.hasExtreme || !b.hasExtreme {
			return compareOrderedNulls(!a.hasExtreme, !b.hasExtreme, dir), true
		}
		if a.colType != b.colType || a.scale != b.scale {
			return 0, false
		}
		switch a.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			return compareOrderedInt64(a.maxI64, b.maxI64, dir), true
		case columnbatch.TypeFloat64:
			return compareOrderedFloat64(a.maxF64, b.maxF64, dir), true
		default:
			return 0, false
		}
	default:
		return 0, false
	}
}

func compareGroupPartPostOrder(
	pa *columnarGroupTable, ea *columnarGroupEntry,
	pb *columnarGroupTable, eb *columnarGroupEntry,
	cols []planColumn,
	order []planGroupPostOrder,
) (int, bool) {
	for _, ord := range order {
		pc := cols[ord.colIdx]
		if pc.agg == aggNone && pc.slot >= 0 {
			ka := &pa.keys[ea.keyStart+pc.slot]
			kb := &pb.keys[eb.keyStart+pc.slot]
			if !ka.isNull && !kb.isNull && (ka.typ != kb.typ || ka.scale != kb.scale) {
				return 0, false
			}
			if c := compareColumnarKeyVal(ka, kb, pa.arena, pb.arena, ord.dir); c != 0 {
				return c, true
			}
		} else {
			c, ok := compareColumnarAggState(&pa.aggs[ea.aggStart+ord.colIdx], &pb.aggs[eb.aggStart+ord.colIdx], ord.dir)
			if !ok {
				return 0, false
			}
			if c != 0 {
				return c, true
			}
		}
	}
	return 0, true
}

func (p *plan) materializeGroupPartsPostOrder(
	e *Exec,
	sc *fileColumnarScratch,
	parts []columnarGroupTable,
) (bool, error) {
	if p.groupPostHasLimit && p.groupPostLimit == 0 {
		r := &e.Result
		if err := prepareResult(r, p, 0); err != nil {
			return true, err
		}
		applyGroupPostHeaders(r, p.groupPostHeaders)
		r.RowCount = 0
		e.Workspace.setColumnarGroupOrdered(p)
		return true, nil
	}

	totalGroups := 0
	for pi := range parts {
		totalGroups += len(parts[pi].entries)
	}
	if totalGroups == 0 {
		r := &e.Result
		if err := prepareResult(r, p, 0); err != nil {
			return true, err
		}
		applyGroupPostHeaders(r, p.groupPostHeaders)
		r.RowCount = 0
		e.Workspace.setColumnarGroupOrdered(p)
		return true, nil
	}

	// Verify homogeneous comparable types across all entries before sorting.
	cmpOK := true
	cmpRefs := func(a, b uint64) int {
		pa, eaIdx := &parts[int(a>>32)], int(uint32(a))
		pb, ebIdx := &parts[int(b>>32)], int(uint32(b))
		c, ok := compareGroupPartPostOrder(pa, &pa.entries[eaIdx], pb, &pb.entries[ebIdx], p.columns, p.groupPostOrder)
		if !ok {
			cmpOK = false
			return 0
		}
		return c
	}

	order := sc.partOrder[:0]
	topK := -1
	if p.groupPostHasLimit && p.groupPostOffset <= columnarMaxTopNLimit && p.groupPostLimit <= columnarMaxTopNLimit-p.groupPostOffset {
		if k := p.groupPostOffset + p.groupPostLimit; k > 0 && k < totalGroups {
			topK = k
		}
	}

	if topK > 0 {
		if cap(order) < topK {
			order = make([]uint64, 0, topK)
		}
		for pi := range parts {
			pHigh := uint64(pi) << 32
			for ei := range parts[pi].entries {
				ref := pHigh | uint64(ei)
				if len(order) < topK {
					idx := len(order)
					order = append(order, ref)
					for idx > 0 {
						parent := (idx - 1) >> 1
						if cmpRefs(order[idx], order[parent]) > 0 {
							order[idx], order[parent] = order[parent], order[idx]
							idx = parent
						} else {
							break
						}
					}
				} else if cmpRefs(ref, order[0]) < 0 {
					order[0] = ref
					n := len(order)
					idx := 0
					for {
						left := (idx << 1) + 1
						if left >= n {
							break
						}
						worst := left
						if right := left + 1; right < n && cmpRefs(order[right], order[left]) > 0 {
							worst = right
						}
						if cmpRefs(order[worst], order[idx]) > 0 {
							order[idx], order[worst] = order[worst], order[idx]
							idx = worst
						} else {
							break
						}
					}
				}
				if !cmpOK {
					sc.partOrder = order
					return false, nil
				}
			}
		}
	} else {
		if cap(order) < totalGroups {
			order = make([]uint64, 0, totalGroups)
		}
		for pi := range parts {
			pHigh := uint64(pi) << 32
			for ei := range parts[pi].entries {
				order = append(order, pHigh|uint64(ei))
			}
		}
	}
	sc.partOrder = order

	if len(order) > 1 {
		slices.SortFunc(order, cmpRefs)
		if !cmpOK {
			return false, nil
		}
	}

	start := p.groupPostOffset
	if start > len(order) {
		start = len(order)
	}
	end := len(order)
	if p.groupPostHasLimit && p.groupPostLimit < end-start {
		end = start + p.groupPostLimit
	}
	outRows := end - start
	r := &e.Result
	if err := prepareResult(r, p, outRows); err != nil {
		return true, err
	}
	applyGroupPostHeaders(r, p.groupPostHeaders)
	for rowOut := 0; rowOut < outRows; rowOut++ {
		ref := order[start+rowOut]
		pt := &parts[int(ref>>32)]
		entry := &pt.entries[int(uint32(ref))]
		for ci, pc := range p.columns {
			if pc.agg == aggNone && pc.slot >= 0 {
				kv := &pt.keys[entry.keyStart+pc.slot]
				r.Columns[ci].Cells[rowOut] = columnarGroupKeyCell(kv, pt.arena, r)
			} else {
				cell, err := finalizeColumnarAggCell(&pt.aggs[entry.aggStart+ci], &e.Workspace, r)
				if err != nil {
					return true, err
				}
				r.Columns[ci].Cells[rowOut] = cell
			}
		}
	}
	r.RowCount = outRows
	e.Workspace.setColumnarGroupOrdered(p)
	return true, nil
}

func (p *plan) materializeGroupParts(
	e *Exec,
	sc *fileColumnarScratch,
	parts []columnarGroupTable,
) error {
	if len(p.groupPostOrder) > 0 {
		if handled, err := p.materializeGroupPartsPostOrder(e, sc, parts); err != nil {
			return err
		} else if handled {
			return nil
		}
	}
	totalGroups := 0
	for pi := range parts {
		totalGroups += len(parts[pi].entries)
	}
	outRows := totalGroups
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	r := &e.Result
	if err := prepareResult(r, p, outRows); err != nil {
		return err
	}
	if outRows == 0 {
		r.RowCount = 0
		return nil
	}

	if len(p.order) == 0 {
		rowOut := 0
		for pi := range parts {
			pt := &parts[pi]
			for ei := range pt.entries {
				if rowOut >= outRows {
					break
				}
				entry := &pt.entries[ei]
				for ci, pc := range p.columns {
					if pc.agg == aggNone && pc.slot >= 0 {
						kv := &pt.keys[entry.keyStart+pc.slot]
						r.Columns[ci].Cells[rowOut] = columnarGroupKeyCell(kv, pt.arena, r)
					} else {
						cell, err := finalizeColumnarAggCell(&pt.aggs[entry.aggStart+ci], &e.Workspace, r)
						if err != nil {
							return err
						}
						r.Columns[ci].Cells[rowOut] = cell
					}
				}
				rowOut++
			}
		}
		r.RowCount = rowOut
		return nil
	}

	order := sc.partOrder[:0]
	if cap(order) < totalGroups {
		order = make([]uint64, 0, totalGroups)
	}
	for pi := range parts {
		pHigh := uint64(pi) << 32
		for ei := range parts[pi].entries {
			order = append(order, pHigh|uint64(ei))
		}
	}
	sc.partOrder = order

	if len(order) > 1 {
		slices.SortFunc(order, func(a, b uint64) int {
			pa, eaIdx := &parts[int(a>>32)], int(uint32(a))
			pb, ebIdx := &parts[int(b>>32)], int(uint32(b))
			ea := &pa.entries[eaIdx]
			eb := &pb.entries[ebIdx]
			for _, o := range p.order {
				ka := &pa.keys[ea.keyStart+o.slot]
				kb := &pb.keys[eb.keyStart+o.slot]
				if c := compareColumnarKeyVal(ka, kb, pa.arena, pb.arena, o.dir); c != 0 {
					return c
				}
			}
			return 0
		})
	}

	for rowOut := 0; rowOut < outRows; rowOut++ {
		ref := order[rowOut]
		pt := &parts[int(ref>>32)]
		entry := &pt.entries[int(uint32(ref))]
		for ci, pc := range p.columns {
			if pc.agg == aggNone && pc.slot >= 0 {
				kv := &pt.keys[entry.keyStart+pc.slot]
				r.Columns[ci].Cells[rowOut] = columnarGroupKeyCell(kv, pt.arena, r)
			} else {
				cell, err := finalizeColumnarAggCell(&pt.aggs[entry.aggStart+ci], &e.Workspace, r)
				if err != nil {
					return err
				}
				r.Columns[ci].Cells[rowOut] = cell
			}
		}
	}
	r.RowCount = outRows
	return nil
}

func (p *plan) processColumnarGroupBatch(
	sc *fileColumnarScratch,
	b *columnbatch.Batch,
	groups *columnarGroupTable,
	pred *columnarPredScratch,
	hashes *[]uint64,
	aggOps *[]columnarAggOp,
) error {
	var sel []uint16
	filtered := false
	if p.where != nil {
		var ok bool
		sel, ok = evalColumnarPredicate(p.where, b, sc.valToBatch, nil, pred)
		if !ok {
			return errColumnarNeedFallback
		}
		filtered = true
		if len(sel) == 0 {
			return nil
		}
	}

	active := b.Rows
	if filtered {
		active = len(sel)
	}

	ops, opsOK := buildColumnarAggOps(*aggOps, p.columns, sc.valToBatch, sc.numToBatch, b)
	*aggOps = ops
	if !opsOK {
		return errColumnarNeedFallback
	}

	// Specialized fast path: single non-null int64/decimal group key
	// (e.g. GROUP BY customer_id with multiple aggregates or MIN/MAX).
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

func (p *plan) runFileColumnarGroupedAgg(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	sc.groups.reset()

	var rowsScanned uint64
	var batches uint64
	var peakRows int
	workers := stats.Workers
	if workers < 1 || snapshot.Len() < columnarParallelMinRows {
		workers = 1
	}

	finishStats := func() {
		stats.Workers = workers
		stats.RowsScanned = rowsScanned
		stats.Batches = batches
		stats.PeakBatchRows = peakRows
		stats.ColumnarScan = true
		stats.ColumnarProjectedCols = len(projCols)
		e.Stats = stats
	}

	var scanErr error
	if workers == 1 {
		scanErr = snapshot.ScanColumnarInto(projCols, &sc.batch, func(b *columnbatch.Batch) error {
			if ok, err := acceptColumnarBatch(&e.Workspace, b.Rows, &rowsScanned, &batches, &peakRows); !ok {
				return err
			}
			return p.processColumnarGroupBatch(sc, b, &sc.groups, &sc.pred, &sc.hashes, &sc.aggOps)
		})
		if errors.Is(scanErr, errColumnarNeedFallback) {
			return false, nil
		}
		if scanErr != nil {
			return true, scanErr
		}
	} else {
		ws := sc.ensureWorkers(workers)
		for w := 0; w < workers; w++ {
			ws[w].groups.reset()
			ws[w].rowsScanned = 0
			ws[w].batches = 0
			ws[w].peakRows = 0
		}
		scanErr = snapshot.ScanColumnarParallel(workers, projCols, func(w int, b *columnbatch.Batch) error {
			ww := &ws[w]
			if ok, err := acceptColumnarBatch(&e.Workspace, b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
				return err
			}
			return p.processColumnarGroupBatch(sc, b, &ww.groups, &ww.pred, &ww.hashes, &ww.aggOps)
		})
		if errors.Is(scanErr, errColumnarNeedFallback) {
			return false, nil
		}
		if scanErr != nil {
			return true, scanErr
		}

		for w := 0; w < workers; w++ {
			ww := &ws[w]
			rowsScanned += ww.rowsScanned
			batches += ww.batches
			if ww.peakRows > peakRows {
				peakRows = ww.peakRows
			}
		}

		// General hash-table merge: use parallel hash-partitioned merge for high-cardinality groups.
		totalEntries := 0
		for w := 0; w < workers; w++ {
			totalEntries += len(ws[w].groups.entries)
		}
		numGroupCols := len(p.groupCols)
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
			finishStats()
			return true, nil
		}

		for w := 0; w < workers; w++ {
			ww := &ws[w]
			if len(ww.groups.entries) == 0 {
				continue
			}
			if !sc.groups.mergeFrom(&ww.groups, numGroupCols, p.columns) {
				return false, nil
			}
		}
	}

	if len(p.groupPostOrder) > 0 {
		singlePart := [1]columnarGroupTable{sc.groups}
		if handled, err := p.materializeGroupPartsPostOrder(e, sc, singlePart[:]); err != nil {
			return true, err
		} else if handled {
			finishStats()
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

	finishStats()
	return true, nil
}

func columnarGroupKeyCell(kv *columnarGroupKeyVal, arena []byte, r *Result) Cell {
	if kv.isNull {
		return nullCell()
	}
	switch kv.typ {
	case columnbatch.TypeInt64:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(kv.i64)}
	case columnbatch.TypeFloat64:
		return Cell{kind: TypeNumber, word: math.Float64bits(kv.f64)}
	case columnbatch.TypeBool:
		if kv.bval {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
		}
		return Cell{kind: TypeBool, raw: falseBytes}
	case columnbatch.TypeDecimal:
		return columnarDecimalCell(kv.i64, kv.scale, r)
	case columnbatch.TypeBytes:
		copied := r.fileData.appendBytes(arena[kv.strOff : kv.strOff+kv.strLen])
		return Cell{kind: TypeString, text: byteview.String(copied)}
	default:
		return nullCell()
	}
}

// --- SIMD Predicate Evaluation on columnbatch.Batch ---

func queryOpToColumnBatchOp(op Op) (columnbatch.CompareOp, bool) {
	switch op {
	case Eq:
		return columnbatch.OpEQ, true
	case Ne:
		return columnbatch.OpNE, true
	case Lt:
		return columnbatch.OpLT, true
	case Le:
		return columnbatch.OpLE, true
	case Gt:
		return columnbatch.OpGT, true
	case Ge:
		return columnbatch.OpGE, true
	default:
		return 0, false
	}
}

func evalColumnarPredicate(
	pred *compiledPredicate,
	b *columnbatch.Batch,
	valToBatch []int,
	selIn []uint16,
	sc *columnarPredScratch,
) ([]uint16, bool) {
	return evalColumnarPredicateDepth(pred, b, valToBatch, selIn, sc, 0)
}

func evalColumnarPredicateDepth(
	pred *compiledPredicate,
	b *columnbatch.Batch,
	valToBatch []int,
	selIn []uint16,
	sc *columnarPredScratch,
	orDepth int,
) ([]uint16, bool) {
	switch pred.kind {
	case predCmp:
		slot := valToBatch[pred.col]
		if slot < 0 {
			// Absent column is NULL: all comparisons with NULL are false.
			return sc.selA[:0], true
		}
		col := &b.Cols[slot]
		cbOp, ok := queryOpToColumnBatchOp(pred.op)
		if !ok {
			return nil, false
		}
		switch col.Type {
		case columnbatch.TypeInt64:
			if pred.lit.kind != kindNumber {
				return nil, false
			}
			if pred.lit.isInt {
				sc.selA = columnbatch.FilterInt64(cbOp, col, pred.lit.ival, selIn, sc.selA)
				return sc.selA, true
			}
			f, ok := pred.lit.float64OfNumber()
			if !ok {
				return nil, false
			}
			out, ok := filterInt64WithFloat(pred.op, col, f, selIn, sc.selA)
			if !ok {
				return nil, false
			}
			sc.selA = out
			return sc.selA, true
		case columnbatch.TypeFloat64:
			if pred.lit.kind != kindNumber {
				return nil, false
			}
			var f float64
			if pred.lit.isInt {
				f = float64(pred.lit.ival)
			} else {
				var ok bool
				f, ok = pred.lit.float64OfNumber()
				if !ok {
					return nil, false
				}
			}
			sc.selA = columnbatch.FilterFloat64(cbOp, col, f, selIn, sc.selA)
			return sc.selA, true
		case columnbatch.TypeDecimal:
			if pred.lit.kind != kindNumber {
				return nil, false
			}
			scaled, ok := scaleLiteralToInt64Exact(pred.lit, int(col.Scale))
			if !ok {
				return nil, false
			}
			sc.selA = columnbatch.FilterInt64(cbOp, col, scaled, selIn, sc.selA)
			return sc.selA, true
		case columnbatch.TypeBool:
			if pred.lit.kind != kindBool || (pred.op != Eq && pred.op != Ne) {
				return nil, false
			}
			want := pred.lit.bval
			if pred.op == Ne {
				want = !want
			}
			sc.selA = filterBoolCol(col, want, selIn, sc.selA)
			return sc.selA, true
		case columnbatch.TypeBytes:
			if pred.lit.kind != kindString {
				return nil, false
			}
			target := byteview.Bytes(pred.lit.sval)
			if pred.op == Eq {
				sc.selA = columnbatch.FilterBytesEQ(col, target, selIn, sc.selA)
				return sc.selA, true
			}
			sc.selA = filterBytesCmp(pred.op, col, target, selIn, sc.selA)
			return sc.selA, true
		default:
			return nil, false
		}

	case predLike:
		slot := valToBatch[pred.col]
		if slot < 0 {
			return sc.selA[:0], true
		}
		col := &b.Cols[slot]
		if col.Type != columnbatch.TypeBytes {
			return nil, false
		}
		if prefix, ok := likePurePrefix(pred.pattern, pred.insensitive); ok {
			sc.selA = columnbatch.FilterBytesPrefix(col, byteview.Bytes(prefix), selIn, sc.selA)
			return sc.selA, true
		}
		out := sc.selA[:0]
		if selIn == nil {
			for r := 0; r < b.Rows; r++ {
				if !col.IsNull(r) && likeMatch(pred.pattern, byteview.String(col.Bytes(r)), pred.insensitive) {
					out = append(out, uint16(r))
				}
			}
		} else {
			for _, r := range selIn {
				i := int(r)
				if !col.IsNull(i) && likeMatch(pred.pattern, byteview.String(col.Bytes(i)), pred.insensitive) {
					out = append(out, r)
				}
			}
		}
		sc.selA = out
		return sc.selA, true

	case predIsNull:
		slot := valToBatch[pred.col]
		if slot < 0 {
			sc.selA = allRowsSel(b.Rows, selIn, sc.selA)
			return sc.selA, true
		}
		sc.selA = columnbatch.FilterIsNull(&b.Cols[slot], selIn, sc.selA)
		return sc.selA, true

	case predNot:
		if len(pred.kids) != 1 {
			return nil, false
		}
		kid := pred.kids[0]
		if kid.kind == predIsNull {
			slot := valToBatch[kid.col]
			if slot < 0 {
				return sc.selA[:0], true
			}
			sc.selA = columnbatch.FilterNotNull(&b.Cols[slot], selIn, sc.selA)
			return sc.selA, true
		}
		return nil, false

	case predAnd:
		cur := selIn
		for _, kid := range pred.kids {
			next, ok := evalColumnarPredicateDepth(kid, b, valToBatch, cur, sc, orDepth)
			if !ok {
				return nil, false
			}
			if len(next) == 0 {
				return next, true
			}
			cur = next
		}
		return cur, true

	case predOr:
		if len(pred.kids) == 0 {
			return sc.selA[:0], true
		}
		for len(sc.orBase) <= orDepth {
			sc.orBase = append(sc.orBase, nil)
			sc.orAccum = append(sc.orAccum, nil)
			sc.orMerge = append(sc.orMerge, nil)
		}
		// Copy selIn into this depth's dedicated base buffer so nested ORs
		// never clobber our input selection or accumulated union.
		var baseIn []uint16
		if selIn != nil {
			sc.orBase[orDepth] = append(sc.orBase[orDepth][:0], selIn...)
			baseIn = sc.orBase[orDepth]
		}
		sc.orAccum[orDepth] = sc.orAccum[orDepth][:0]
		for _, kid := range pred.kids {
			branch, ok := evalColumnarPredicateDepth(kid, b, valToBatch, baseIn, sc, orDepth+1)
			if !ok {
				return nil, false
			}
			if len(branch) > 0 {
				if len(sc.orAccum[orDepth]) == 0 {
					sc.orAccum[orDepth] = append(sc.orAccum[orDepth][:0], branch...)
				} else {
					sc.orMerge[orDepth] = unionSortedUint16Into(sc.orMerge[orDepth][:0], sc.orAccum[orDepth], branch)
					sc.orAccum[orDepth], sc.orMerge[orDepth] = sc.orMerge[orDepth], sc.orAccum[orDepth]
				}
			}
		}
		sc.selA = append(sc.selA[:0], sc.orAccum[orDepth]...)
		return sc.selA, true

	case predIn:
		slot := valToBatch[pred.col]
		if slot < 0 || len(pred.lits) == 0 {
			return sc.selA[:0], true
		}
		col := &b.Cols[slot]
		out, ok := filterColumnarIn(col, pred.lits, selIn, sc.selA)
		if !ok {
			return nil, false
		}
		sc.selA = out
		return sc.selA, true

	default:
		return nil, false
	}
}

func allRowsSel(rows int, selIn, dst []uint16) []uint16 {
	if selIn != nil {
		return append(dst[:0], selIn...)
	}
	if cap(dst) < rows {
		dst = make([]uint16, rows)
	} else {
		dst = dst[:rows]
	}
	for i := 0; i < rows; i++ {
		dst[i] = uint16(i)
	}
	return dst
}

func filterBoolCol(col *columnbatch.Column, want bool, selIn, selOut []uint16) []uint16 {
	out := selOut[:0]
	if col == nil || col.Rows == 0 {
		return out
	}
	bools := col.Bools
	hasNulls := col.HasNulls()
	nulls := col.Nulls

	if selIn == nil {
		var invert uint64
		if !want {
			invert = ^uint64(0)
		}
		fullWords := col.Rows >> 6
		for w := 0; w < fullWords; w++ {
			word := bools[w] ^ invert
			if hasNulls {
				word &^= nulls[w]
			}
			if word == 0 {
				continue
			}
			base := uint16(w << 6)
			if word == ^uint64(0) {
				start := len(out)
				if cap(out) < start+64 {
					next := make([]uint16, start+64, (start+64)*2)
					copy(next, out)
					out = next
				} else {
					out = out[:start+64]
				}
				dst := out[start : start+64]
				for k := uint16(0); k < 64; k++ {
					dst[k] = base + k
				}
				continue
			}
			for word != 0 {
				tz := uint16(bits.TrailingZeros64(word))
				out = append(out, base+tz)
				word &= word - 1
			}
		}
		if rem := col.Rows & 63; rem != 0 {
			mask := (uint64(1) << uint(rem)) - 1
			word := (bools[fullWords] ^ invert) & mask
			if hasNulls {
				word &^= nulls[fullWords]
			}
			base := uint16(fullWords << 6)
			for word != 0 {
				tz := uint16(bits.TrailingZeros64(word))
				out = append(out, base+tz)
				word &= word - 1
			}
		}
		return out
	}

	var wantBit uint64
	if want {
		wantBit = 1
	}
	if !hasNulls {
		for _, r := range selIn {
			if (bools[r>>6]>>(uint(r)&63))&1 == wantBit {
				out = append(out, r)
			}
		}
		return out
	}
	for _, r := range selIn {
		w := r >> 6
		s := uint(r) & 63
		if (nulls[w]>>s)&1 == 0 && (bools[w]>>s)&1 == wantBit {
			out = append(out, r)
		}
	}
	return out
}

func filterBytesCmp(op Op, col *columnbatch.Column, target []byte, selIn, selOut []uint16) []uint16 {
	out := selOut[:0]
	if col == nil || col.Rows == 0 {
		return out
	}
	if selIn != nil && len(selIn) == 0 {
		return out
	}
	match := func(b []byte) bool {
		if op == Ne {
			return len(b) != len(target) || !bytes.Equal(b, target)
		}
		c := bytes.Compare(b, target)
		switch op {
		case Lt:
			return c < 0
		case Le:
			return c <= 0
		case Gt:
			return c > 0
		case Ge:
			return c >= 0
		default:
			return false
		}
	}
	if col.HasDict() && len(col.DictRefs) <= columnbatch.MaxDictFilterEntries &&
		(len(col.DictRefs) == 1 || selIn == nil || len(col.DictRefs) <= len(selIn)) {
		arena := col.Arena
		var matchBits [32]uint64
		matchCount := 0
		var singleCode uint32
		for d, ref := range col.DictRefs {
			off, length := columnbatch.UnpackRef(ref)
			if match(arena[off : off+length]) {
				matchBits[d>>6] |= uint64(1) << (uint(d) & 63)
				matchCount++
				singleCode = uint32(d)
			}
		}
		return columnbatch.FilterDictCodes(col, &matchBits, matchCount, singleCode, selIn, selOut)
	}
	if selIn == nil {
		for i := 0; i < col.Rows; i++ {
			if col.IsNull(i) {
				continue
			}
			if match(col.Bytes(i)) {
				out = append(out, uint16(i))
			}
		}
		return out
	}
	for _, r := range selIn {
		i := int(r)
		if col.IsNull(i) {
			continue
		}
		if match(col.Bytes(i)) {
			out = append(out, r)
		}
	}
	return out
}

func filterInt64WithFloat(op Op, col *columnbatch.Column, target float64, selIn, selOut []uint16) ([]uint16, bool) {
	const (
		minInt64F64        = -9223372036854775808.0 // -2^63 (exact in float64)
		maxInt64PlusOneF64 = 9223372036854775808.0  // +2^63 (exact in float64)
	)
	if math.IsNaN(target) {
		if op == Ne {
			return columnbatch.FilterNotNull(col, selIn, selOut), true
		}
		return selOut[:0], true
	}
	if target >= maxInt64PlusOneF64 {
		switch op {
		case Lt, Le, Ne:
			return columnbatch.FilterNotNull(col, selIn, selOut), true
		case Eq, Gt, Ge:
			return selOut[:0], true
		default:
			return nil, false
		}
	}
	if target < minInt64F64 {
		switch op {
		case Gt, Ge, Ne:
			return columnbatch.FilterNotNull(col, selIn, selOut), true
		case Eq, Lt, Le:
			return selOut[:0], true
		default:
			return nil, false
		}
	}
	if math.Trunc(target) == target {
		cbOp, ok := queryOpToColumnBatchOp(op)
		if !ok {
			return nil, false
		}
		return columnbatch.FilterInt64(cbOp, col, int64(target), selIn, selOut), true
	}
	// target has a non-zero fractional part (hence |target| < 2^53), so Floor/Ceil are exact int64.
	switch op {
	case Eq:
		return selOut[:0], true
	case Ne:
		return columnbatch.FilterNotNull(col, selIn, selOut), true
	case Lt, Le:
		return columnbatch.FilterInt64(columnbatch.OpLE, col, int64(math.Floor(target)), selIn, selOut), true
	case Gt, Ge:
		return columnbatch.FilterInt64(columnbatch.OpGE, col, int64(math.Ceil(target)), selIn, selOut), true
	default:
		return nil, false
	}
}

func filterColumnarIn(col *columnbatch.Column, lits []scalar, selIn, selOut []uint16) ([]uint16, bool) {
	out := selOut[:0]
	switch col.Type {
	case columnbatch.TypeInt64:
		for i := range lits {
			if lits[i].kind != kindNumber || !lits[i].isInt {
				return nil, false
			}
		}
		match := func(v int64) bool {
			for i := range lits {
				if v == lits[i].ival {
					return true
				}
			}
			return false
		}
		if selIn == nil {
			for i := 0; i < col.Rows; i++ {
				if !col.IsNull(i) && match(col.I64[i]) {
					out = append(out, uint16(i))
				}
			}
			return out, true
		}
		for _, r := range selIn {
			i := int(r)
			if !col.IsNull(i) && match(col.I64[i]) {
				out = append(out, r)
			}
		}
		return out, true
	case columnbatch.TypeBytes:
		for i := range lits {
			if lits[i].kind != kindString {
				return nil, false
			}
		}
		if col.Rows == 0 || len(lits) == 0 || (selIn != nil && len(selIn) == 0) {
			return out, true
		}
		match := func(b []byte) bool {
			for i := range lits {
				if len(b) == len(lits[i].sval) && bytes.Equal(b, byteview.Bytes(lits[i].sval)) {
					return true
				}
			}
			return false
		}
		if col.HasDict() && len(col.DictRefs) <= columnbatch.MaxDictFilterEntries &&
			(len(col.DictRefs) == 1 || selIn == nil || len(col.DictRefs) <= len(selIn)) {
			arena := col.Arena
			var matchBits [32]uint64
			matchCount := 0
			var singleCode uint32
			for d, ref := range col.DictRefs {
				off, length := columnbatch.UnpackRef(ref)
				if match(arena[off : off+length]) {
					matchBits[d>>6] |= uint64(1) << (uint(d) & 63)
					matchCount++
					singleCode = uint32(d)
				}
			}
			return columnbatch.FilterDictCodes(col, &matchBits, matchCount, singleCode, selIn, selOut), true
		}
		if selIn == nil {
			for i := 0; i < col.Rows; i++ {
				if !col.IsNull(i) && match(col.Bytes(i)) {
					out = append(out, uint16(i))
				}
			}
			return out, true
		}
		for _, r := range selIn {
			i := int(r)
			if !col.IsNull(i) && match(col.Bytes(i)) {
				out = append(out, r)
			}
		}
		return out, true
	default:
		return nil, false
	}
}

func scaleLiteralToInt64Exact(lit scalar, scale int) (int64, bool) {
	if scale < 0 {
		return 0, false
	}
	if lit.isInt {
		v := lit.ival
		for i := 0; i < scale; i++ {
			if v > math.MaxInt64/10 || v < math.MinInt64/10 {
				return 0, false
			}
			v *= 10
		}
		return v, true
	}
	num := lit.num
	if len(num) == 0 {
		return 0, false
	}
	neg := false
	i := 0
	switch num[0] {
	case '-':
		neg = true
		i = 1
	case '+':
		i = 1
	}
	if i >= len(num) {
		return 0, false
	}
	maxMag := uint64(math.MaxInt64)
	if neg {
		maxMag = uint64(1) << 63
	}
	var acc uint64
	seenDot := false
	fracUsed := 0
	seenDigit := false
	for ; i < len(num); i++ {
		c := num[i]
		if c == '.' {
			if seenDot {
				return 0, false
			}
			seenDot = true
			continue
		}
		if c < '0' || c > '9' {
			// Reject scientific notation or invalid chars; fall back to exact decimal path.
			return 0, false
		}
		seenDigit = true
		d := uint64(c - '0')
		if seenDot {
			if fracUsed >= scale {
				if d != 0 {
					// Literal has non-zero precision beyond column scale; cannot represent exactly.
					return 0, false
				}
				continue
			}
			fracUsed++
		}
		if acc > (maxMag-d)/10 {
			return 0, false
		}
		acc = acc*10 + d
	}
	if !seenDigit {
		return 0, false
	}
	for fracUsed < scale {
		if acc > maxMag/10 {
			return 0, false
		}
		acc *= 10
		fracUsed++
	}
	if neg {
		if acc == uint64(1)<<63 {
			return math.MinInt64, true
		}
		return -int64(acc), true
	}
	return int64(acc), true
}

func unionSortedUint16Into(dst, a, b []uint16) []uint16 {
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			dst = append(dst, a[i])
			i++
		case b[j] < a[i]:
			dst = append(dst, b[j])
			j++
		default:
			dst = append(dst, a[i])
			i++
			j++
		}
	}
	dst = append(dst, a[i:]...)
	dst = append(dst, b[j:]...)
	return dst
}

// --- General Fallback for "VCSB" Snapshots ---

// runFileColumnarFallback streams "VCSB" columnar leaves into a reusable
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
		if err := e.Workspace.checkCanceled(); err != nil {
			return err
		}
		batches++
		rowsScanned += uint64(b.Rows)
		for row := 0; row < b.Rows; row++ {
			sc.rowJSON = appendColumnarRowJSON(sc.rowJSON[:0], b, row)
			if _, err := sc.fallbackSeg.Append(sc.rowJSON); err != nil {
				return err
			}
		}
		return nil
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
		dst = appendJSONQuotedString(dst, col.Name)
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
			raw := col.Bytes(row)
			dst = appendJSONQuotedBytes(dst, raw)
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
				dst = appendJSONQuotedBytes(dst, col.Arena[off:off+length])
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

func appendJSONQuotedString(dst []byte, s string) []byte {
	return appendJSONQuotedBytes(dst, byteview.Bytes(s))
}

func appendJSONQuotedBytes(dst []byte, raw []byte) []byte {
	dst = append(dst, '"')
	for _, c := range raw {
		switch c {
		case '"':
			dst = append(dst, '\\', '"')
		case '\\':
			dst = append(dst, '\\', '\\')
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			if c < 0x20 {
				const hex = "0123456789abcdef"
				dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xf])
			} else {
				dst = append(dst, c)
			}
		}
	}
	dst = append(dst, '"')
	return dst
}
