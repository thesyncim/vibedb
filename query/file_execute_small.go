package query

import (
	"errors"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/pkg/tableaccess"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

const (
	fileSmallMaxRows    = 256
	fileSmallAggMaxRows = 4096
)

var errFileSmallDeclined = errors.New("query: small candidate batch exceeded byte target")

// Small indexed reads run on the caller. A certified primary order lets each
// batch go straight into the result and stops scanning at LIMIT. An unordered
// candidate set fits in one batch, so its ordinary sort remains authoritative.
// Large candidate documents decline before evaluation and use the spill path.
type fileSmallScan struct {
	// span filters keys by ownership while a range scan runs.
	span      *FileRangeSource
	work      Workspace
	docs      store.Segment
	slots     [1]fileSlot
	arena     fileArena
	row       func([]byte, []byte) error
	p         *plan
	e         *Exec
	stats     ExecStats
	opts      normalizedFileOptions
	batch     fileBatch
	cells     []Cell
	payload   int64
	vrtSchema *durable.TypedTupleSchema
	vrtBuf    []byte

	// projection is the storage-native scalar projection lane used only for a
	// certified primary range. Its scratch is retained on the Exec so a warm
	// execution reuses the path filter, compact-shape metadata, and JSON value
	// buffer. The storage callback borrows fields only until it returns.
	projection       *durable.ProjectionFilter
	projectionPlan   *plan
	projectionFilter int64
	projectionPaths  []string
	projectionShapes []int
	projectionShape  []storeio.UnifiedProjectionShapeWorkspace
	projectionStream []storeio.UnifiedProjectionStreamWorkspace
	projectionFields []storeio.UnifiedProjectionField
	projectionValues []byte
	// projectionOrdinals maps the storage projector's compact field order back
	// to the plan's deduplicated valuePaths. projectionOutput maps each result
	// column to that field order; filter-only paths therefore never need a late
	// decode or a second scalar slot.
	projectionOrdinals         []int
	projectionOutput           []int
	projectionScalars          []scalar
	projectionSlots            [][]scalar
	projectionFallback         []byte
	projectionFilterCount      int
	projectionTextReserved     int64
	projectionLateTextReserved int64
	projectionFallbackReserved int64

	// Reusable scratch for raw-columnar candidate aggregation/grouping.
	rawAllPaths []compiledPath
	rawAllDst   [][]vibejson.RawValue
	rawNumMap   []int

	// Reusable scratch for direct mask-projected compact-stripe extraction.
	// These two are tens of KiB, so only the plans that use them allocate them:
	// recycling an Exec clears the whole fileSmallScan.
	maskProj         *storeio.MaskProjectScratch
	maskProjPlan     *plan
	maskProjKeys     []string
	maskValColMap    []int
	maskNumColMap    []int
	maskValNeedsRaw  []bool
	maskNumNeedsRaw  []bool
	maskText         []byte
	maskSpans        []maskProjectedSpan
	maskNumSpans     []maskProjectedSpan
	maskRows         int
	maskBatchFn      func(sc *storeio.MaskProjectScratch) error
	maskRawFn        func(key, value []byte) error
	maskAggBatchFn   func(sc *storeio.MaskProjectScratch) error
	maskGroupBatchFn func(sc *storeio.MaskProjectScratch) error
	maskGroup        *maskGroupAggState
	maskAgg          maskAggPlan
	maskTotals       maskAggTotals
	maskProjCovered  [store.MaxIndexColumns]string
	maskProjCoveredN int

	// Reusable scratch for ordered composite-index Top-K early-stop scans.
	orderedTopK     *durable.OrderedTopKScratch
	topKRowVals     [][]scalar
	topKRowSlots    []scalar
	topKOutCells    []scalar
	topKOutSpans    []maskProjectedSpan
	topKOutText     []byte
	topKOutRows     int
	topKOutCols     int
	topKRowFn       func(key []byte, vals []storeio.CompactPointValue) (bool, error)
	topKDirectRowFn func(key []byte, vals []storeio.CompactPointValue) (bool, error)
	topKSubfields   []storeio.MaskSubfieldSpec
	topKConst       []scalar
	topKIsConst     []bool
	topKConstBuf    []byte
	topKPrefixIdx   int
	topKPrefixLen   int
	topKOrderCols   []int
	topKPredNodes   []topKPredNode
	topKPredRoot    int // -1 if none/unsupported, -2 if always true
	ordered         bool
	covered         bool
	maskFellBack    bool
	maskProjMode    uint8 // 0=full, 1=singleRowAgg, 2=groupAgg
}

func (s *fileSmallScan) maskProject() *storeio.MaskProjectScratch {
	if s.maskProj == nil {
		s.maskProj = new(storeio.MaskProjectScratch)
	}
	return s.maskProj
}

func (s *fileSmallScan) orderedScratch() *durable.OrderedTopKScratch {
	if s.orderedTopK == nil {
		s.orderedTopK = new(durable.OrderedTopKScratch)
	}
	return s.orderedTopK
}

func (e *Exec) ensureSmallScan() *fileSmallScan {
	if e.file.small == nil {
		e.file.small = &fileSmallScan{}
		e.file.small.row = e.file.small.appendRow
	}
	return e.file.small
}

func (s *fileSmallScan) beginScan(
	p *plan,
	e *Exec,
	span *FileRangeSource,
	snapshot *durable.Snapshot,
	opts normalizedFileOptions,
	stats ExecStats,
	ordered, covered bool,
) {
	s.p, s.e, s.stats, s.opts, s.ordered, s.covered, s.payload = p, e, stats, opts, ordered, covered, 0
	s.span = span
	if snapshot != nil {
		s.vrtSchema = snapshot.TypedTupleSchema()
	} else {
		s.vrtSchema = nil
	}
	s.bindWork(e)
	s.batch = takeFileBatch(s.slots[:], 0, 0)
}

func (s *fileSmallScan) bindWork(e *Exec) {
	s.work.heapWorkParent = &e.Workspace.heapWorkBudget
	s.work.heapWorkTextReserved = 0
	s.work.cancel = e.Options.Cancel
	s.work.eval.setWork(&e.Workspace.heapWorkBudget)
	s.work.eval.bindTo(nil)
	s.work.eval.bindMarks(nil)
	s.work.eval.bindMatches(e.Workspace.matchQueries)
	s.work.eval.bindCorrelations(e.Workspace.correlations)
}

func (s *fileSmallScan) unbindWork() {
	s.p, s.e = nil, nil
	s.work.heapWorkParent = nil
	s.work.eval.setWork(nil)
	s.work.eval.bindCorrelations(nil)
	s.work.cancel = nil
}

func (s *fileSmallScan) clearScratch() {
	clear(s.arena.heads)
	clear(s.projectionScalars)
	clear(s.projectionSlots)
	s.projectionFallback = s.projectionFallback[:0]
	s.unbindWork()
}

func (s *fileSmallScan) clearStats() {
	s.stats.RowsScanned, s.stats.Batches, s.stats.PeakBatchRows, s.stats.PeakBatchBytes, s.stats.BufferedBytes = 0, 0, 0, 0, 0
}

func (s *fileSmallScan) scanRawSpan(snapshot *durable.Snapshot, span *FileRangeSource, masks []store.Mask, overflow *[]byte) error {
	var err error
	if span != nil && masks != nil {
		*overflow, err = snapshot.RangeMasksBoundsRawBuffer(masks, span.lower, span.upper, (*overflow)[:0], span.lowerExclusive, s.row)
	} else if span != nil {
		*overflow, err = snapshot.RangeBoundsRawBuffer(span.lower, span.upper, (*overflow)[:0], span.lowerExclusive, s.row)
	} else {
		*overflow, err = snapshot.RangeMasksRawBuffer(masks, (*overflow)[:0], s.row)
	}
	return err
}

func validateRawTopLevelPaths(paths []compiledPath) bool {
	for _, path := range paths {
		if _, ok := rawTopLevelPathName(path); !ok {
			return false
		}
	}
	return true
}

func validateSmallRawPaths(p *plan) bool {
	return validateRawTopLevelPaths(p.valuePaths) && validateRawTopLevelPaths(p.numPaths)
}

func (p *plan) runFileSmall(e *Exec, snapshot *durable.Snapshot, span *FileRangeSource, masks []store.Mask, opts normalizedFileOptions, stats *ExecStats, ordered bool) (bool, error) {
	s := e.ensureSmallScan()
	covered := ordered && span != nil && span.predicatePath != "" && span.predicatePath == span.orderedPath
	s.projectionTextReserved = 0
	s.projectionLateTextReserved = 0
	s.projectionFallbackReserved = 0
	s.beginScan(p, e, span, snapshot, opts, *stats, ordered, covered)
	defer func() {
		s.span, s.vrtSchema = nil, nil
		clear(s.cells)
		*stats = s.stats
		s.clearScratch() // borrowed batch values must not retain old arenas
	}()
	if err := e.Result.prepare(p, 0); err != nil {
		return true, err
	}
	if ordered && masks == nil && (span == nil || span.keep.filter == nil) {
		// The projected reader sees no keys, so a filtered span skips it.
		if handled, runErr := s.tryFileProjected(snapshot, span, opts, &s.stats); handled {
			return true, runErr
		}
	}
	err := s.scanRawSpan(snapshot, span, masks, &e.file.overflow)
	if errors.Is(err, errFileSmallDeclined) {
		// No batch has been evaluated on this lane before its complete candidate
		// set fits, so falling back cannot hide predicate errors or partial output.
		s.clearStats()
		return false, nil
	}
	if err == nil {
		err = s.flush()
	}
	if errors.Is(err, errFileExecutionStopped) {
		err = nil
	}
	s.stats.Workers = 1
	if err == nil {
		err = s.work.cancel.err()
	}
	return true, err
}

// runValidatedRawInto executes one storage-validated point document without
// rebuilding it into a Segment. The same raw-row evaluator used by small
// durable ranges keeps the complete predicate authoritative; its Segment
// fallback covers complex paths and uncommon JSON roots.
func (p *plan) runValidatedRawInto(e *Exec, raw []byte) error {
	if !e.pointMatchesBound {
		if err := p.rejectTinMatch("a validated raw source"); err != nil {
			return err
		}
	}
	s := e.ensureSmallScan()
	if p.grouped || p.hasAggregate {
		docs := &s.docs
		docs.Reset()
		if _, err := docs.Append(raw); err != nil {
			return err
		}
		e.Stats = ExecStats{}
		return p.runSegmentInto(&e.Result, docs, &e.Workspace, e.Options.Workers, e.pointMatchesBound)
	}
	s.projectionFallbackReserved = 0
	s.beginScan(p, e, nil, nil, normalizedFileOptions{}, ExecStats{}, false, false)
	defer func() {
		s.batch.docs.Reset() // it borrows raw
		s.work.clearBorrowedViews()
		e.Stats = s.stats
		s.clearScratch()
	}()
	if err := e.Result.prepare(p, 0); err != nil {
		return err
	}
	tableaccess.AppendBorrowed(s.batch.docs, nil, raw)
	s.batch.bytes = int64(len(raw))
	s.stats = ExecStats{
		Workers: 1, RowsTotal: 1, RowsScanned: 1, CandidateRows: 1,
		PeakBatchRows: 1, PeakBatchBytes: s.batch.bytes,
	}
	var err error
	handled := false
	// One nongrouped point already satisfies every requested ordering. Let the raw
	// ordered materializer own the one-row result when its scalar shape is
	// supported; an unsupported shape keeps the established structural flush.
	// LIMIT 0 deliberately stays on that path because the direct materializer
	// receives no row budget to consume and the existing flush truncates it.
	if !p.hasLimit || p.limit > 0 {
		var retained int64
		retained, handled, _, err = p.appendFileRawOrderedResult(
			&e.Result, s.batch, &s.work, false, &s.payload, &s.cells,
		)
		if handled {
			s.stats.Batches++
			s.stats.BufferedBytes = max(s.stats.BufferedBytes, retained)
			s.batch.advance()
		}
	}
	if !handled {
		err = s.flush()
	}
	if err == nil {
		err = s.work.cancel.err()
	}
	return err
}

func (s *fileSmallScan) appendRow(key, value []byte) error {
	if err := s.work.cancel.err(); err != nil {
		return err
	}
	if !s.span.kept(key) {
		return nil
	}
	if s.vrtSchema != nil && durable.IsTypedTuple(value) {
		var derr error
		s.vrtBuf, derr = durable.AppendVRT1AsCanonicalJSON(s.vrtBuf[:0], s.vrtSchema, value)
		if derr != nil {
			return derr
		}
		value = s.vrtBuf
	}
	// A secondary candidate batch must fit as a whole because its storage order
	// need not agree with ORDER BY. Preserve the general executor for large rows.
	if !s.ordered && s.batch.bytes+int64(len(value)) > s.opts.batchBytes {
		return errFileSmallDeclined
	}
	s.batch.docs.Append(nil, value)
	rows := s.batch.docs.Len()
	s.batch.bytes += int64(len(value))
	s.stats.RowsScanned++
	s.stats.PeakBatchRows = max(s.stats.PeakBatchRows, rows)
	s.stats.PeakBatchBytes = max(s.stats.PeakBatchBytes, s.batch.bytes)
	if s.ordered && (rows >= min(s.opts.batchRows, s.p.fileStreamLimit()-s.e.Result.RowCount) || s.batch.bytes >= s.opts.batchBytes) {
		return s.flush()
	}
	return nil
}

func (s *fileSmallScan) flush() error {
	if s.batch.docs.Len() == 0 {
		return nil
	}
	clear(s.arena.heads)
	s.arena.rewind()
	if s.ordered {
		bytes, handled, stopped, err := s.p.appendFileRawOrderedResult(
			&s.e.Result, s.batch, &s.work, s.covered, &s.payload, &s.cells,
		)
		if handled {
			s.stats.Batches++
			s.stats.BufferedBytes = max(s.stats.BufferedBytes, bytes)
			s.batch.advance()
			if stopped && err == nil {
				return errFileExecutionStopped
			}
			return err
		}
	}
	mode := filePartialBorrowed
	if s.ordered {
		mode = filePartialOrdered
		if s.covered {
			mode = filePartialOrderedCovered
		}
	}
	part := s.p.makeFilePartial(s.batch, &s.work, &s.docs, s.slots[:], &s.arena, &s.e.Workspace.aggregateBudget, mode)
	s.stats.Batches++
	s.stats.BufferedBytes = max(s.stats.BufferedBytes, part.bytes)
	if part.err != nil {
		return part.err
	}
	if s.ordered {
		result := &s.e.Result
		for i, row := range part.rows {
			if err := s.work.cancel.checkpoint(i); err != nil {
				return err
			}
			payload, ok := fileResultPayloadBytes(row)
			if !ok {
				return result.resultByteBudgetError(result.RowCount+1, int64(^uint64(0)>>1))
			}
			s.payload = saturatedBytes(s.payload, payload)
			required, err := result.checkResultBudget(len(s.p.columns), result.RowCount+1, s.payload)
			if err != nil {
				return err
			}
			result.resultBytesUsed = required
			for col := range s.p.columns {
				cell := result.ownFileCell(cellFromScalar(row.values[col]))
				result.Columns[col].Cells = append(result.Columns[col].Cells, cell)
			}
			result.RowCount++
			if result.RowCount == s.p.limit {
				return errFileExecutionStopped
			}
		}
	} else {
		var err error
		s.e.Result, err = s.p.fileRowResultInto(s.e.Result, part.rows, s.e.Options.Cancel)
		if err != nil {
			return err
		}
	}
	s.batch.advance()
	return nil
}

func (p *plan) fileStreamLimit() int {
	if p.hasLimit {
		return p.limit
	}
	return int(^uint(0) >> 1)
}

// runFileSmallAgg executes bounded single-table grouped or scalar aggregate
// queries directly over validated raw JSON candidate rows without building a
// temporary Segment or structural tape. It declines cleanly (before publishing
// any result) when paths are nested, keys are escaped, or the batch exceeds
// byte limits so the general spill-capable executor remains authoritative.
func (p *plan) runFileSmallAgg(
	e *Exec,
	snapshot *durable.Snapshot,
	span *FileRangeSource,
	masks []store.Mask,
	opts normalizedFileOptions,
	stats *ExecStats,
) (bool, error) {
	if len(p.valuePaths)+len(p.numPaths) == 0 ||
		(opts.batchRows > 0 && stats.CandidateRows > uint64(opts.batchRows)) ||
		!validateSmallRawPaths(p) {
		return false, nil
	}
	s := e.ensureSmallScan()
	s.beginScan(p, e, span, snapshot, opts, *stats, false, false)
	slot := &s.slots[0]
	slot.byKey.reset()
	clear(slot.groups)
	slot.groups = slot.groups[:0]
	slot.accs = resize(slot.accs, len(p.columns))
	resetAggs(slot.accs)
	s.arena.rewind()
	defer func() {
		s.span, s.vrtSchema = nil, nil
		slot.byKey.reset()
		clear(slot.groups)
		slot.groups = slot.groups[:0]
		clear(slot.accs)
		s.arena.rewind()
		clear(s.arena.heads)
		for i := range s.rawAllDst {
			clear(s.rawAllDst[i])
			s.rawAllDst[i] = s.rawAllDst[i][:0]
		}
		s.batch.advance()
		*stats = s.stats
		s.unbindWork()
	}()
	if p.hasLimit && p.limit == 0 && p.singleRow {
		s.stats.Workers = 1
		return true, e.Result.prepare(p, 0)
	}
	err := s.scanRawSpan(snapshot, span, masks, &e.file.overflow)
	if errors.Is(err, errFileSmallDeclined) {
		s.clearStats()
		return false, nil
	}
	if err != nil {
		return true, err
	}
	var groups []fileGroup
	if rows := s.batch.docs.Len(); rows > 0 {
		allPaths := append(s.rawAllPaths[:0], p.valuePaths...)
		numMap := resize(s.rawNumMap, len(p.numPaths))
		for i, np := range p.numPaths {
			found := -1
			for j := range allPaths {
				if allPaths[j].name == np.name {
					found = j
					break
				}
			}
			if found < 0 {
				found = len(allPaths)
				allPaths = append(allPaths, np)
			}
			numMap[i] = found
		}
		s.rawAllPaths, s.rawNumMap = allPaths, numMap
		allDst := resize(s.rawAllDst, len(allPaths))
		for col := range allPaths {
			dst := resize(allDst[col], rows)
			clear(dst)
			allDst[col] = dst
		}
		s.rawAllDst = allDst
		for row := range rows {
			if err := s.work.cancel.checkpoint(row); err != nil {
				return true, err
			}
			if !rawTopLevelScalars(s.batch.docs.Doc(row), allPaths, allDst, row) {
				s.clearStats()
				return false, nil
			}
		}
		w := &s.work
		ctx := &w.ctx
		ctx.s, ctx.rows = nil, rows
		w.raws = resize(w.raws, len(p.valuePaths))
		for col := range p.valuePaths {
			w.raws[col] = allDst[col][:rows]
		}
		ctx.values = resize(ctx.values, len(p.valuePaths))
		if err := p.classifyRawPhases(ctx, w); err != nil {
			return true, err
		}
		ctx.nums = resize(ctx.nums, len(p.numPaths))
		for i := range p.numPaths {
			ctx.nums[i], err = numericRawsCancelable(ctx.nums[i], allDst[numMap[i]][:rows], w.cancel)
			if err != nil {
				return true, err
			}
		}
		part := filePartial{seq: 0}
		if p.singleRow {
			part.accs = slot.accs
		}
		part = p.reduceFilePartial(part, s.batch, w, slot, &s.arena, &e.Workspace.aggregateBudget, filePartialDetached)
		s.stats.Batches = 1
		s.stats.BufferedBytes = max(s.stats.BufferedBytes, part.bytes)
		if part.err != nil {
			return true, part.err
		}
		groups = part.groups
	}
	s.stats.Workers = 1
	if p.grouped {
		e.Result, err = p.fileGroupResultInto(e.Result, groups, &e.Workspace)
		if err != nil {
			return true, err
		}
		return true, s.work.cancel.err()
	}
	if err := e.Result.prepare(p, 1); err != nil {
		return true, err
	}
	if err := p.fillAggregateCells(&e.Result, 0, slot.accs, nil, &e.Workspace); err != nil {
		return true, err
	}
	return true, s.work.cancel.err()
}
