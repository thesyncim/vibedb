package query

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tableaccess"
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
	ordered   bool
	covered   bool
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
	maskFellBack     bool
	maskBatchFn      func(sc *storeio.MaskProjectScratch) error
	maskRawFn        func(key, value []byte) error
	maskAggBatchFn   func(sc *storeio.MaskProjectScratch) error
	maskGroupBatchFn func(sc *storeio.MaskProjectScratch) error
	maskGroup        *maskGroupAggState
	maskAgg          maskSingleRowAggPlan
	maskAggCounts    [8]int
	maskAggSums      [8]int64
	maskAggNumN      [8]int
	maskProjCovered  [store.MaxIndexColumns]string
	maskProjCoveredN int
	maskProjMode     uint8 // 0=full, 1=singleRowAgg, 2=groupAgg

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

func (p *plan) runFileSmall(e *Exec, snapshot *durable.Snapshot, span *FileRangeSource, masks []store.Mask, opts normalizedFileOptions, stats *ExecStats, ordered bool) (bool, error) {
	if e.file.small == nil {
		e.file.small = &fileSmallScan{}
		e.file.small.row = e.file.small.appendRow
	}
	s := e.file.small
	s.p, s.e, s.stats, s.opts, s.ordered, s.covered, s.payload = p, e, *stats, opts, ordered,
		ordered && span != nil && span.predicatePath != "" && span.predicatePath == span.orderedPath, 0
	s.work.heapWorkParent = &e.Workspace.heapWorkBudget
	s.work.heapWorkTextReserved = 0
	s.projectionTextReserved = 0
	s.projectionLateTextReserved = 0
	s.projectionFallbackReserved = 0
	s.work.cancel = e.Options.Cancel
	s.work.eval.setWork(&e.Workspace.heapWorkBudget)
	s.work.eval.bindTo(nil)
	s.work.eval.bindMarks(nil)
	// ==> rechecks read the bound queries: without this every predMatch
	// evaluates false on the small lane, which is exactly where pruned
	// candidate sets land.
	s.work.eval.bindMatches(e.Workspace.matchQueries)
	s.work.eval.bindCorrelations(e.Workspace.correlations)
	s.batch = takeFileBatch(s.slots[:], 0, 0)
	defer func() {
		clear(s.arena.heads) // borrowed batch values must not retain old arenas
		clear(s.cells)
		clear(s.projectionScalars)
		clear(s.projectionSlots)
		s.projectionFallback = s.projectionFallback[:0]
		*stats = s.stats
		s.p, s.e = nil, nil
		s.work.heapWorkParent = nil
		s.work.eval.setWork(nil)
		s.work.eval.bindCorrelations(nil)
		s.work.cancel = nil
	}()
	if err := prepareResult(&e.Result, p, 0); err != nil {
		return true, err
	}
	s.span = span
	s.vrtSchema = snapshot.TypedTupleSchema()
	defer func() { s.span = nil; s.vrtSchema = nil }()
	if ordered && masks == nil && (span == nil || span.keep.filter == nil) {
		// The projected reader sees no keys, so a filtered span skips it.
		if handled, runErr := s.tryFileProjected(snapshot, span, opts, &s.stats); handled {
			return true, runErr
		}
	}
	var err error
	if span != nil && masks != nil {
		e.file.overflow, err = snapshot.RangeMasksBoundsRawBuffer(masks, span.lower, span.upper, e.file.overflow[:0], span.lowerExclusive, s.row)
	} else if span != nil {
		e.file.overflow, err = snapshot.RangeBoundsRawBuffer(span.lower, span.upper, e.file.overflow[:0], span.lowerExclusive, s.row)
	} else {
		e.file.overflow, err = snapshot.RangeMasksRawBuffer(masks, e.file.overflow[:0], s.row)
	}
	if errors.Is(err, errFileSmallDeclined) {
		// No batch has been evaluated on this lane before its complete candidate
		// set fits, so falling back cannot hide predicate errors or partial output.
		s.stats.RowsScanned, s.stats.Batches, s.stats.PeakBatchRows, s.stats.PeakBatchBytes, s.stats.BufferedBytes = 0, 0, 0, 0, 0
		return false, nil
	}
	if errors.Is(err, errFileExecutionStopped) {
		err = nil
	} else if err == nil {
		err = s.flush()
	}
	if errors.Is(err, errFileExecutionStopped) {
		err = nil
	}
	s.stats.Workers = 1
	if err == nil {
		err = s.work.checkCanceled()
	}
	return true, err
}

// runValidatedRawInto executes one storage-validated point document without
// rebuilding it into a Segment. The same raw-row evaluator used by small
// durable ranges keeps the complete predicate authoritative; its Segment
// fallback covers complex paths and uncommon JSON roots.
func (p *plan) runValidatedRawInto(e *Exec, raw []byte) error {
	if !e.pointMatchesBound {
		if err := rejectTinMatch(p, "a validated raw source"); err != nil {
			return err
		}
	}
	if e.file.small == nil {
		e.file.small = &fileSmallScan{}
		e.file.small.row = e.file.small.appendRow
	}
	if p.grouped || p.hasAggregate {
		docs := &e.file.small.docs
		docs.Reset()
		if _, err := docs.Append(raw); err != nil {
			return err
		}
		e.Stats = ExecStats{}
		return p.runSegmentInto(&e.Result, docs, &e.Workspace, e.Options.Workers, e.pointMatchesBound)
	}
	s := e.file.small
	s.p, s.e, s.stats, s.opts, s.ordered, s.covered, s.payload = p, e, ExecStats{}, normalizedFileOptions{}, false, false, 0
	s.work.heapWorkParent = &e.Workspace.heapWorkBudget
	s.work.heapWorkTextReserved = 0
	s.projectionFallbackReserved = 0
	s.work.cancel = e.Options.Cancel
	s.work.eval.setWork(&e.Workspace.heapWorkBudget)
	s.work.eval.bindTo(nil)
	s.work.eval.bindMarks(nil)
	// ==> rechecks read the bound queries: without this every predMatch
	// evaluates false on the small lane, which is exactly where pruned
	// candidate sets land.
	s.work.eval.bindMatches(e.Workspace.matchQueries)
	s.work.eval.bindCorrelations(e.Workspace.correlations)
	s.batch = takeFileBatch(s.slots[:], 0, 0)
	defer func() {
		s.batch.docs.Reset() // it borrows raw
		s.work.clearBorrowedViews()
		clear(s.arena.heads)
		clear(s.projectionScalars)
		clear(s.projectionSlots)
		s.projectionFallback = s.projectionFallback[:0]
		e.Stats = s.stats
		s.p, s.e = nil, nil
		s.work.heapWorkParent = nil
		s.work.eval.setWork(nil)
		s.work.eval.bindCorrelations(nil)
		s.work.cancel = nil
	}()
	if err := prepareResult(&e.Result, p, 0); err != nil {
		return err
	}
	tableaccess.AppendBorrowed(s.batch.docs, nil, raw)
	s.batch.bytes = int64(len(raw))
	s.stats = ExecStats{
		Workers: 1, RowsTotal: 1, RowsScanned: 1, CandidateRows: 1,
		PeakBatchRows: 1, PeakBatchBytes: s.batch.bytes,
	}
	var err error
	// One nongrouped point already satisfies every requested ordering. Let the raw
	// ordered materializer own the one-row result when its scalar shape is
	// supported; an unsupported shape keeps the established structural flush.
	// LIMIT 0 deliberately stays on that path because the direct materializer
	// receives no row budget to consume and the existing flush truncates it.
	if !p.hasLimit || p.limit > 0 {
		retained, handled, _, appendErr := p.appendFileRawOrderedResult(
			&e.Result, s.batch, &s.work, false, &s.payload, &s.cells,
		)
		if handled {
			s.stats.Batches++
			s.stats.BufferedBytes = max(s.stats.BufferedBytes, retained)
			s.batch.advance()
			err = appendErr
			if err == nil {
				err = s.work.checkCanceled()
			}
			return err
		}
	}
	err = s.flush()
	if err == nil {
		err = s.work.checkCanceled()
	}
	return err
}

func (s *fileSmallScan) appendRow(key, value []byte) error {
	if err := s.work.checkCanceled(); err != nil {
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
			if err := cancellationCheckpoint(s.work.cancel, i); err != nil {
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

// appendFileRawOrderedResult materializes a validated primary-order batch
// straight from classified columns into the retained Result. All documents are
// parsed before the first cell is published, so a complex JSON shape can still
// decline to the structural executor without exposing partial output. This
// removes the intermediate fileRow header arena and its second scalar walk from
// the latency-sensitive 32/64/256-row path.
func (p *plan) appendFileRawOrderedResult(
	result *Result,
	batch fileBatch,
	w *Workspace,
	predicateCovered bool,
	payload *int64,
	cells *[]Cell,
) (retained int64, handled, stopped bool, err error) {
	if predicateCovered {
		return p.appendFileRawCoveredResult(result, batch, w, payload, cells)
	}
	ctx, selected, complete, err := p.prepareFileRawRows(batch, w, predicateCovered)
	if !complete {
		return 0, false, false, nil
	}
	if err != nil {
		return 0, true, false, err
	}
	for at, row := range selected {
		if err := cancellationCheckpoint(w.cancel, at); err != nil {
			return retained, true, false, err
		}
		rowPayload := int64(0)
		rowRetained := int64(fileRowStructBytes)
		for col := range p.columns {
			value := scalar{}
			if p.columns[col].value >= 0 {
				value = ctx.values[p.columns[col].value][row]
			}
			add := resultCellPayloadBytes(cellFromScalar(value))
			if add < 0 || rowPayload > int64(^uint64(0)>>1)-add {
				return retained, true, false,
					result.resultByteBudgetError(result.RowCount+1, int64(^uint64(0)>>1))
			}
			rowPayload += add
			rowRetained = saturatedBytes(rowRetained, scalarBytes(value))
		}
		nextPayload := saturatedBytes(*payload, rowPayload)
		required, err := result.checkResultBudget(
			len(p.columns), result.RowCount+1, nextPayload,
		)
		if err != nil {
			return retained, true, false, err
		}
		result.resultBytesUsed = required
		for col := range p.columns {
			value := scalar{}
			if p.columns[col].value >= 0 {
				value = ctx.values[p.columns[col].value][row]
			}
			cell := result.ownFileCell(cellFromScalar(value))
			result.Columns[col].Cells = append(result.Columns[col].Cells, cell)
		}
		*payload = nextPayload
		retained = saturatedBytes(retained, rowRetained)
		result.RowCount++
		if result.RowCount == p.limit {
			return retained, true, true, nil
		}
	}
	return retained, true, false, nil
}

// appendFileRawCoveredResult projects a batch whose native primary bounds
// already prove the complete predicate. It classifies only the values returned
// to the client and immediately copies each cell into Result ownership, instead
// of building full scalar columns for a predicate that will not run.
func (p *plan) appendFileRawCoveredResult(
	result *Result,
	batch fileBatch,
	w *Workspace,
	payload *int64,
	cells *[]Cell,
) (retained int64, handled, stopped bool, err error) {
	_, complete, err := p.extractFileRawColumns(batch, w)
	if !complete {
		return 0, false, false, nil
	}
	if err != nil {
		return 0, true, false, err
	}
	textNeed := 0
	for _, column := range p.columns {
		if column.value < 0 {
			continue
		}
		need, err := escapedTextBytesCancelable(w.raws[column.value], w.cancel)
		if err != nil {
			return 0, true, false, err
		}
		textNeed += need
	}
	if err := w.admitDecodedText(textNeed); err != nil {
		return 0, true, false, err
	}
	w.text = w.text[:0]
	if cap(w.text) < textNeed {
		w.text = make([]byte, 0, growCap(cap(w.text), textNeed))
	}
	rowCells := resize((*cells)[:0], len(p.columns))
	*cells = rowCells
	defer clear(rowCells)
	for row := range batch.docs.Len() {
		if err := cancellationCheckpoint(w.cancel, row); err != nil {
			return retained, true, false, err
		}
		rowPayload := int64(0)
		for col, column := range p.columns {
			value := scalar{kind: kindNull}
			if column.value >= 0 {
				value = classifyRawInto(w.raws[column.value][row], &w.text)
			}
			cell := cellFromScalar(value)
			add := resultCellPayloadBytes(cell)
			if add < 0 || rowPayload > int64(^uint64(0)>>1)-add {
				return retained, true, false,
					result.resultByteBudgetError(result.RowCount+1, int64(^uint64(0)>>1))
			}
			rowPayload += add
			rowCells[col] = cell
		}
		nextPayload := saturatedBytes(*payload, rowPayload)
		required, err := result.checkResultBudget(
			len(p.columns), result.RowCount+1, nextPayload,
		)
		if err != nil {
			return retained, true, false, err
		}
		result.resultBytesUsed = required
		for col, cell := range rowCells {
			result.Columns[col].Cells = append(
				result.Columns[col].Cells, result.ownFileCell(cell),
			)
		}
		*payload = nextPayload
		retained = saturatedBytes(
			retained,
			int64(fileRowStructBytes+len(p.columns)*scalarStructBytes)+rowPayload,
		)
		result.RowCount++
		if result.RowCount == p.limit {
			return retained, true, true, nil
		}
	}
	return retained, true, false, nil
}

// makeFileRawRowsPartial runs the synchronous small-page lane directly over
// validated JSON bytes when every referenced path is one top-level member. It
// preserves the complete compiled predicate; only the temporary Segment and
// its structural tape are omitted. Unsupported roots and escaped object keys
// decline before any result row is published, so the ordinary path remains
// authoritative for the full JSON Pointer surface.
func (p *plan) makeFileRawRowsPartial(
	batch fileBatch,
	w *Workspace,
	slot *fileSlot,
	arena *fileArena,
	mode filePartialMode,
) (filePartial, bool) {
	part := filePartial{seq: batch.seq}
	ctx, selected, complete, err := p.prepareFileRawRows(
		batch, w, mode == filePartialOrderedCovered,
	)
	if !complete {
		return part, false
	}
	if err != nil {
		part.err = err
		return part, true
	}
	return p.makeFileRowsPartial(part, selected, ctx, batch, slot, arena, mode, w), true
}

// prepareFileRawRows extracts and classifies a synchronous validated batch.
// It performs all fallible shape checks before a caller publishes any cells,
// which lets the ordered result lane materialize directly without losing the
// ordinary Segment fallback for uncommon JSON shapes.
func (p *plan) prepareFileRawRows(
	batch fileBatch,
	w *Workspace,
	predicateCovered bool,
) (*execCtx, []int, bool, error) {
	ctx, complete, err := p.extractFileRawColumns(batch, w)
	if !complete || err != nil {
		return nil, nil, complete, err
	}
	rows := batch.docs.Len()
	ctx.values = resize(ctx.values, len(p.valuePaths))
	classify := func(cols []int, text *[]byte) error {
		need := 0
		for _, col := range cols {
			escaped, err := escapedTextBytesCancelable(w.raws[col], w.cancel)
			if err != nil {
				return err
			}
			need += escaped
		}
		return ctx.classifyColumns(p, cols, text, need, false, w)
	}
	w.text, w.lateText = w.text[:0], w.lateText[:0]
	if err := classify(p.filterCols, &w.text); err != nil {
		return nil, nil, true, err
	}
	if err := classify(p.lateCols, &w.lateText); err != nil {
		return nil, nil, true, err
	}
	var selected []int
	if predicateCovered {
		selected = w.selected[:0]
		for row := range rows {
			selected = append(selected, row)
		}
		w.selected = selected
	} else {
		selected, err = p.selectRows(ctx, nil, false, w)
		if err != nil {
			return nil, nil, true, err
		}
	}
	if err := w.eval.firstError(); err != nil {
		return nil, nil, true, err
	}
	return ctx, selected, true, nil
}

func (p *plan) extractFileRawColumns(
	batch fileBatch,
	w *Workspace,
) (*execCtx, bool, error) {
	if len(p.valuePaths) == 0 {
		return nil, false, nil
	}
	for _, path := range p.valuePaths {
		if _, ok := rawTopLevelPathName(path); !ok {
			return nil, false, nil
		}
	}

	rows := batch.docs.Len()
	w.raws = resize(w.raws, len(p.valuePaths))
	for col := range p.valuePaths {
		raws := resize(w.raws[col], rows)
		clear(raws)
		w.raws[col] = raws
	}
	for row := range rows {
		if err := cancellationCheckpoint(w.cancel, row); err != nil {
			return nil, true, err
		}
		if !rawTopLevelScalars(batch.docs.Doc(row), p.valuePaths, w.raws, row) {
			return nil, false, nil
		}
	}

	ctx := &w.ctx
	ctx.s, ctx.rows = nil, rows
	return ctx, true, nil
}

func (p *plan) makeFileRowsPartial(
	part filePartial,
	selected []int,
	ctx *execCtx,
	batch fileBatch,
	slot *fileSlot,
	arena *fileArena,
	mode filePartialMode,
	w *Workspace,
) filePartial {
	if len(p.order) != 0 && mode != filePartialOrdered && mode != filePartialOrderedCovered {
		if p.hasLimit && p.limit < len(selected) {
			var err error
			selected, err = topNFuncCancelable(selected, p.limit, w.cancel, func(a, b int) int {
				if c := p.compareRows(ctx, a, b); c != 0 {
					return c
				}
				return cmp.Compare(a, b)
			})
			if err != nil {
				part.err = err
				return part
			}
		} else {
			if err := w.checkCanceled(); err != nil {
				part.err = err
				return part
			}
			slices.SortStableFunc(selected, func(a, b int) int { return p.compareRows(ctx, a, b) })
			if err := w.checkCanceled(); err != nil {
				part.err = err
				return part
			}
		}
	}
	if p.hasLimit {
		keep := p.limit
		if len(p.order) == 0 || part.reader != nil && part.reader.job.orderedLimit {
			keep -= part.before + len(part.rows) // the first rows are the result
		}
		selected = selected[:min(len(selected), max(keep, 0))]
	}
	// Reserve the whole batch's scalar-header slab before handing out the
	// first row. Growing it a row at a time leaves every superseded array live
	// through the rows already pointing into it.
	order := p.order
	if mode != filePartialDetached {
		order = nil
	}
	headsPerRow := len(p.columns) + len(order)
	if headsPerRow != 0 && len(selected) > int(^uint(0)>>1)/headsPerRow {
		part.err = fmt.Errorf("query: durable result scalar arena overflows int")
		return part
	}
	if err := arena.reserveHeads(len(selected) * headsPerRow); err != nil {
		part.err = err
		return part
	}
	prev := slot.rows
	rows := prev[:len(part.rows)]
	for at, row := range selected {
		if err := cancellationCheckpoint(w.cancel, at); err != nil {
			part.err = err
			return part
		}
		r := fileRow{ordinal: batch.base + uint64(row)}
		var used int64
		var arenaErr error
		if mode != filePartialDetached {
			r.values, arenaErr = arena.takeHeads(len(p.columns))
			if arenaErr != nil {
				part.err = arenaErr
				return part
			}
			for col := range p.columns {
				r.values[col] = scalar{}
				if p.columns[col].value >= 0 {
					r.values[col] = ctx.values[p.columns[col].value][row]
				}
				used += scalarBytes(r.values[col])
			}
		} else {
			r.values, used, arenaErr = ownScalars(arena, ctx, row, p.columns, order, nil)
		}
		if arenaErr != nil {
			part.err = arenaErr
			return part
		}
		r.order = r.values[len(p.columns):len(r.values):len(r.values)]
		r.values = r.values[:len(p.columns):len(p.columns)]
		part.bytes += fileRowStructBytes + used
		rows = append(rows, r)
		if part.reader != nil && part.bytes >= part.reader.job.opts.batchBytes && at+1 < len(selected) {
			slot.rows, part.rows = rows, rows
			if err := part.reader.handOver(&part); err != nil {
				part.err = err
				return part
			}
			prev, rows, arena = slot.rows, slot.rows[:0], part.reader.arena
		}
	}
	clearTail(prev, len(rows))
	slot.rows, part.rows = rows, rows
	return part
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
	if len(p.valuePaths)+len(p.numPaths) == 0 {
		return false, nil
	}
	if opts.batchRows > 0 && stats.CandidateRows > uint64(opts.batchRows) {
		return false, nil
	}
	for _, path := range p.valuePaths {
		if _, ok := rawTopLevelPathName(path); !ok {
			return false, nil
		}
	}
	for _, path := range p.numPaths {
		if _, ok := rawTopLevelPathName(path); !ok {
			return false, nil
		}
	}
	if e.file.small == nil {
		e.file.small = &fileSmallScan{}
		e.file.small.row = e.file.small.appendRow
	}
	s := e.file.small
	s.p, s.e, s.stats, s.opts, s.ordered, s.covered, s.payload = p, e, *stats, opts, false, false, 0
	s.work.heapWorkParent = &e.Workspace.heapWorkBudget
	s.work.heapWorkTextReserved = 0
	s.work.cancel = e.Options.Cancel
	s.work.eval.setWork(&e.Workspace.heapWorkBudget)
	s.work.eval.bindTo(nil)
	s.work.eval.bindMarks(nil)
	s.work.eval.bindMatches(e.Workspace.matchQueries)
	s.work.eval.bindCorrelations(e.Workspace.correlations)
	s.batch = takeFileBatch(s.slots[:], 0, 0)
	slot := &s.slots[0]
	slot.byKey.reset()
	clear(slot.groups)
	slot.groups = slot.groups[:0]
	slot.accs = resize(slot.accs, len(p.columns))
	resetAggs(slot.accs)
	s.arena.rewind()
	s.span = span
	s.vrtSchema = snapshot.TypedTupleSchema()
	defer func() {
		s.span = nil
		s.vrtSchema = nil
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
		s.p, s.e = nil, nil
		s.work.heapWorkParent = nil
		s.work.eval.setWork(nil)
		s.work.eval.bindCorrelations(nil)
		s.work.cancel = nil
	}()
	if p.hasLimit && p.limit == 0 && p.singleRow {
		s.stats.Workers = 1
		return true, prepareResult(&e.Result, p, 0)
	}
	var err error
	if span != nil && masks != nil {
		e.file.overflow, err = snapshot.RangeMasksBoundsRawBuffer(masks, span.lower, span.upper, e.file.overflow[:0], span.lowerExclusive, s.row)
	} else if span != nil {
		e.file.overflow, err = snapshot.RangeBoundsRawBuffer(span.lower, span.upper, e.file.overflow[:0], span.lowerExclusive, s.row)
	} else {
		e.file.overflow, err = snapshot.RangeMasksRawBuffer(masks, e.file.overflow[:0], s.row)
	}
	if errors.Is(err, errFileSmallDeclined) {
		s.stats.RowsScanned, s.stats.Batches, s.stats.PeakBatchRows, s.stats.PeakBatchBytes, s.stats.BufferedBytes = 0, 0, 0, 0, 0
		return false, nil
	}
	if err != nil {
		return true, err
	}
	rows := s.batch.docs.Len()
	if rows > 0 {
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
			if err := cancellationCheckpoint(s.work.cancel, row); err != nil {
				return true, err
			}
			if !rawTopLevelScalars(s.batch.docs.Doc(row), allPaths, allDst, row) {
				s.stats.RowsScanned, s.stats.Batches, s.stats.PeakBatchRows, s.stats.PeakBatchBytes, s.stats.BufferedBytes = 0, 0, 0, 0, 0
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
		classify := func(cols []int, text *[]byte) error {
			need := 0
			for _, col := range cols {
				escaped, cerr := escapedTextBytesCancelable(w.raws[col], w.cancel)
				if cerr != nil {
					return cerr
				}
				need += escaped
			}
			return ctx.classifyColumns(p, cols, text, need, false, w)
		}
		w.text, w.lateText = w.text[:0], w.lateText[:0]
		if err := classify(p.filterCols, &w.text); err != nil {
			return true, err
		}
		if err := classify(p.lateCols, &w.lateText); err != nil {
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
		if p.grouped {
			e.Result, err = p.fileGroupResultInto(e.Result, part.groups, &e.Workspace)
			if err != nil {
				return true, err
			}
			s.stats.Workers = 1
			return true, s.work.checkCanceled()
		}
	}
	s.stats.Workers = 1
	if p.grouped {
		e.Result, err = p.fileGroupResultInto(e.Result, nil, &e.Workspace)
		if err != nil {
			return true, err
		}
		return true, s.work.checkCanceled()
	}
	if err := prepareResult(&e.Result, p, 1); err != nil {
		return true, err
	}
	if err := p.fillAggregateCells(&e.Result, 0, slot.accs, nil, &e.Workspace); err != nil {
		return true, err
	}
	return true, s.work.checkCanceled()
}
