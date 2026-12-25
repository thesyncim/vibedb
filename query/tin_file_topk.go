package query

import (
	"cmp"
	"errors"
	"math"
	"slices"
	"sort"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

var errFileTinBatchTooLarge = errors.New("query: durable tin top-K batch exceeded memory limit")

// fileTinParseCacheEntry remembers one parsed TINQL query keyed by
// (table router, snapshot generation, index path, raw pattern).
// Because a generation's dictionary is immutable, a cache hit avoids
// re-parsing TINQL and re-allocating term/AST slices on warm re-executions.
type fileTinParseCacheEntry struct {
	router  *storeio.ResidentPrimaryRouter
	gen     uint64
	path    string
	pattern string
	query   tin.Query
}

// fileTinEntry maps a resolved durable stable slot back to its BM25 score.
type fileTinEntry struct {
	chunk uint32
	bit   uint8
	score float64
}

// fileTinRow orders fetched documents from a single masked read by BM25 score
// with ties broken by lexical RangeRaw arrival order.
type fileTinRow struct {
	idx     int
	arrival int
	score   float64
}

// fileTinScratch holds reusable per-Exec scratch for durable TIN Top-K,
// parse caching, and TIN-driven durable joins. Living behind a lazy pointer on
// fileWorkspace keeps non-TIN Execs and joinBinding/Workspace layouts unchanged.
type fileTinScratch struct {
	parseCache []fileTinParseCacheEntry

	entries []fileTinEntry
	masks   []store.Mask
	slotTmp []durable.TinSlotHit
	maskTmp []store.Mask

	data       []byte
	ends       []int
	fetched    []fileTinRow
	batchBytes int64
	maxBytes   int64
	typed      *durable.TypedTupleSchema
	onRow      func(store.Location, []byte, []byte) error

	work  Workspace
	docs  store.Segment
	cells []Cell

	// Reusable inner-side state for durable TIN-driven joins (tin_file_join.go).
	joinInner *fileTinJoinInner
}

func (e *Exec) tinFileScratch() *fileTinScratch {
	if e.file.tin == nil {
		t := &fileTinScratch{}
		t.onRow = t.appendFetchedRow
		e.file.tin = t
	}
	return e.file.tin
}

func (t *fileTinScratch) appendFetchedRow(loc store.Location, _, value []byte) error {
	if err := t.work.checkCanceled(); err != nil {
		return err
	}
	if t.maxBytes > 0 && t.batchBytes+int64(len(value)) > t.maxBytes {
		return errFileTinBatchTooLarge
	}
	// Binary search t.entries sorted by (chunk, bit) to recover exact BM25 score.
	idx, ok := slices.BinarySearchFunc(t.entries, loc, func(e fileTinEntry, target store.Location) int {
		if e.chunk != target.Chunk {
			return cmp.Compare(e.chunk, target.Chunk)
		}
		return cmp.Compare(e.bit, target.Slot)
	})
	if !ok {
		return nil
	}
	rowIdx, start := len(t.ends), len(t.data)
	var err error
	if t.data, err = durable.AppendRowDocument(t.data, t.typed, value); err != nil {
		return err
	}
	t.ends = append(t.ends, len(t.data))
	t.batchBytes += int64(len(t.data) - start)
	t.fetched = append(t.fetched, fileTinRow{
		idx:     rowIdx,
		arrival: rowIdx,
		score:   t.entries[idx].score,
	})
	return nil
}

// resolveHitsToMasks resolves each scored ordinal in hits to its durable
// (Chunk, Bit) stable slot via TinBuild.AppendCandidateMasks (1 ordinal at a
// time to preserve exact ordinal->score correspondence and work down to 4-row
// snapshots), then sorts and folds them into strictly ascending store.Masks.
func (t *fileTinScratch) resolveHitsToMasks(
	build *durable.TinBuild,
	router *storeio.ResidentPrimaryRouter,
	hits []tin.Scored,
) bool {
	t.entries = t.entries[:0]
	var oneID [1]tin.DocID
	for i := range hits {
		oneID[0] = hits[i].Doc
		var ok bool
		t.maskTmp, t.slotTmp, ok = build.AppendCandidateMasks(
			router, oneID[:], t.maskTmp[:0], t.slotTmp[:0],
		)
		if !ok || len(t.slotTmp) != 1 {
			return false
		}
		slot := t.slotTmp[0]
		t.entries = append(t.entries, fileTinEntry{
			chunk: slot.Chunk,
			bit:   slot.Bit,
			score: hits[i].Score,
		})
	}
	if len(t.entries) == 0 {
		t.masks = t.masks[:0]
		return true
	}
	slices.SortFunc(t.entries, func(a, b fileTinEntry) int {
		if a.chunk != b.chunk {
			return cmp.Compare(a.chunk, b.chunk)
		}
		return cmp.Compare(a.bit, b.bit)
	})
	t.masks = t.masks[:0]
	cur := t.entries[0].chunk
	var bitsAcc uint64
	for i := range t.entries {
		e := t.entries[i]
		if e.chunk != cur {
			t.masks = append(t.masks, store.Mask{Chunk: cur, Bits: bitsAcc})
			cur, bitsAcc = e.chunk, 0
		}
		bitsAcc |= uint64(1) << e.bit
	}
	t.masks = append(t.masks, store.Mask{Chunk: cur, Bits: bitsAcc})
	return true
}

// fetchHitsBatch reads only the durable rows named by hits using a single
// RangeMasksRawRowsBuffer pass and orders t.fetched by (score, arrival).
// Returns ok=false if any slot declined or the batch exceeded maxBytes.
func (t *fileTinScratch) fetchHitsBatch(
	e *Exec,
	snapshot *durable.Snapshot,
	build *durable.TinBuild,
	router *storeio.ResidentPrimaryRouter,
	hits []tin.Scored,
	desc bool,
	maxBytes int64,
) (ok bool, err error) {
	if len(hits) == 0 {
		t.data = t.data[:0]
		t.ends = t.ends[:0]
		t.fetched = t.fetched[:0]
		t.batchBytes = 0
		return true, nil
	}
	if !t.resolveHitsToMasks(build, router, hits) {
		return false, nil
	}
	t.data = t.data[:0]
	t.ends = t.ends[:0]
	t.fetched = t.fetched[:0]
	t.batchBytes = 0
	t.maxBytes = maxBytes
	t.typed = snapshot.TypedTupleSchema()
	e.file.overflow, err = snapshot.RangeMasksRawRowsBuffer(t.masks, e.file.overflow[:0], t.onRow)
	if err != nil {
		if errors.Is(err, errFileTinBatchTooLarge) {
			return false, nil
		}
		return false, err
	}
	if len(t.fetched) != len(hits) {
		// Every indexed ordinal in a pinned generation must resolve to a live
		// row; decline cleanly to the full scan if anything disagreed.
		return false, nil
	}
	slices.SortFunc(t.fetched, func(a, b fileTinRow) int {
		if a.score != b.score {
			if desc {
				if a.score > b.score {
					return -1
				}
				return 1
			}
			if a.score < b.score {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.arrival, b.arrival)
	})
	return true, nil
}

// tryRunFileTinTopK pushes single-table SQL WHERE col ==> ? [AND residual]
// ORDER BY SCORE() DESC|ASC LIMIT K [OFFSET O] directly onto the durable
// TinBuild's Block-Max WAND scorer, hydrating only the winning Top-K rows in
// score order with precomputed BM25 scores (skipping re-tokenization and
// hidden body decoding). On any decline it aborts partial state and returns
// handled=false so the ordinary durable scan runs unchanged.
func (p *plan) tryRunFileTinTopK(
	e *Exec,
	snapshot *durable.Snapshot,
	n normalizedFileOptions,
	stats ExecStats,
) (handled bool, err error) {
	spec := p.tinTopK
	if !spec.set || spec.forJoin {
		return false, nil
	}
	w := &e.Workspace
	if spec.slot < 0 || spec.slot >= len(w.matchQueries) ||
		spec.slot >= len(w.matchTinBuilds) || w.matchTinBuilds[spec.slot] == nil {
		return false, nil
	}
	build := w.matchTinBuilds[spec.slot]
	router := w.matchTinRouter
	if !build.Ready() || router == nil {
		return false, nil
	}
	if err := w.checkCanceled(); err != nil {
		return true, err
	}

	// LIMIT 0 needs zero disk reads and zero scoring.
	if spec.limit == 0 {
		if err := prepareResult(&e.Result, p, 0); err != nil {
			return true, err
		}
		e.Result.tinScores = e.Result.tinScores[:0]
		e.Result.tinScoresActive = true
		e.Result.tinSkipOffset = 0
		w.tinTopKPlan = p
		stats.Workers = 1
		stats.IndexBounded = true
		e.Stats = stats
		return true, nil
	}

	need := spec.offset + spec.limit
	if need < spec.offset {
		// offset+limit overflowed int: unbounded.
		if spec.hasResidual {
			return false, nil
		}
		need = 0
	}

	q := w.matchQueries[spec.slot]
	t := e.tinFileScratch()
	t.work.heapWorkParent = &w.heapWorkBudget
	t.work.heapWorkTextReserved = 0
	t.work.cancel = e.Options.Cancel
	t.work.eval.setWork(&w.heapWorkBudget)
	t.work.eval.bindTo(nil)
	t.work.eval.bindMarks(nil)
	t.work.eval.bindMatches(w.matchQueries)
	t.work.eval.bindCorrelations(w.correlations)
	defer func() {
		t.work.heapWorkParent = nil
		t.work.eval.setWork(nil)
		t.work.eval.bindCorrelations(nil)
		t.work.cancel = nil
	}()

	maxBatchBytes := max(n.batchBytes, n.memoryBytes/2)
	if maxBatchBytes <= 0 {
		maxBatchBytes = 16 << 20
	}

	if err := prepareResult(&e.Result, p, 0); err != nil {
		return true, err
	}
	e.Result.tinScores = e.Result.tinScores[:0]
	e.Result.tinScoresActive = false
	e.Result.tinSkipOffset = 0

	if !spec.hasResidual {
		return p.runFileTinTopKPure(e, t, snapshot, build, router, q, spec, need, maxBatchBytes, stats)
	}
	return p.runFileTinTopKResidual(e, t, snapshot, build, router, q, spec, need, maxBatchBytes, stats)
}

func (p *plan) runFileTinTopKPure(
	e *Exec,
	t *fileTinScratch,
	snapshot *durable.Snapshot,
	build *durable.TinBuild,
	router *storeio.ResidentPrimaryRouter,
	q tin.Query,
	spec tinTopKSpec,
	need int,
	maxBatchBytes int64,
	stats ExecStats,
) (bool, error) {
	w := &e.Workspace
	var hits []tin.Scored
	var err error
	if spec.desc {
		hits, err = build.Score(q, need, w.tinScratch(build), w.matchScored[:0])
		if err != nil {
			e.Result.abortResult()
			return true, err
		}
		w.matchScored = hits
		if need > 0 && len(hits) > need {
			hits = hits[:need]
		}
	} else {
		hits, err = build.Score(q, 0, w.tinScratch(build), w.matchScored[:0])
		if err != nil {
			e.Result.abortResult()
			return true, err
		}
		w.matchScored = hits
		sort.SliceStable(hits, func(i, j int) bool { return hits[i].Score < hits[j].Score })
		if need > 0 && len(hits) > need {
			hits = hits[:need]
		}
	}

	if len(hits) == 0 || (spec.offset > 0 && len(hits) <= spec.offset) {
		e.Result.tinScores = e.Result.tinScores[:0]
		e.Result.tinScoresActive = true
		e.Result.tinSkipOffset = 0
		w.tinTopKPlan = p
		stats.Workers = 1
		stats.IndexBounded = true
		e.Stats = stats
		return true, nil
	}

	// When OFFSET > 0, skip hydrating rows strictly ahead of the offset tie
	// group so deep pages (e.g. OFFSET 500 LIMIT 20) only read ~20 documents.
	start := 0
	if spec.offset > 0 {
		start = spec.offset
		boundaryScore := hits[start].Score
		for start > 0 && hits[start-1].Score == boundaryScore {
			start--
		}
	}
	window := hits[start:]

	ok, err := t.fetchHitsBatch(e, snapshot, build, router, window, spec.desc, maxBatchBytes)
	if err != nil {
		e.Result.abortResult()
		return true, err
	}
	if !ok {
		e.Result.abortResult()
		return false, nil
	}

	var payload int64
	if err := p.emitFileTinTopKBatch(&e.Result, t, spec, false, len(t.fetched), &payload); err != nil {
		e.Result.abortResult()
		return true, err
	}
	e.Result.tinScoresActive = true
	e.Result.tinSkipOffset = start
	w.tinTopKPlan = p
	stats.Workers = 1
	stats.IndexBounded = true
	stats.CandidateRows = uint64(len(t.fetched))
	stats.RowsScanned = uint64(len(t.fetched))
	stats.Batches = 1
	stats.PeakBatchRows = len(t.fetched)
	stats.PeakBatchBytes = t.batchBytes
	e.Stats = stats
	return true, nil
}

// runFileTinTopKResidual executes WHERE col ==> ? AND <residual> ORDER BY
// SCORE() DESC LIMIT K [OFFSET O] using progressive Top-K batching
// (4*need -> 16*need -> 64*need) over the durable TinBuild's Block-Max WAND
// scorer. Only newly exposed hits are hydrated per round, so selective queries
// avoid scanning or re-scoring the full match set.
func (p *plan) runFileTinTopKResidual(
	e *Exec,
	t *fileTinScratch,
	snapshot *durable.Snapshot,
	build *durable.TinBuild,
	router *storeio.ResidentPrimaryRouter,
	q tin.Query,
	spec tinTopKSpec,
	need int,
	maxBatchBytes int64,
	stats ExecStats,
) (bool, error) {
	if !spec.desc || need <= 0 {
		e.Result.abortResult()
		return false, nil
	}
	w := &e.Workspace
	// Cap progressive probing to at most 25% of the table (and 2048 hits) so
	// ultra-selective residual predicates with secondary indexes decline
	// promptly to the index-intersected scan.
	snapRows := snapshot.Len()
	maxProbe := 2048
	if qtr := snapRows / 4; qtr < uint64(maxProbe) {
		maxProbe = int(qtr)
	}
	if maxProbe < need {
		// Table too small for 25% cap; allow up to snapshot size if >= 4 rows.
		if snapRows < 4 {
			e.Result.abortResult()
			return false, nil
		}
		maxProbe = min(int(snapRows), 2048)
	}

	batchK := max(need*4, 64)
	if batchK > maxProbe {
		batchK = maxProbe
	}

	evaluated := 0
	var payload int64
	var totalScanned uint64
	var batches uint64

	for {
		if err := w.checkCanceled(); err != nil {
			e.Result.abortResult()
			return true, err
		}
		hits, err := build.Score(q, batchK, w.tinScratch(build), w.matchScored[:0])
		if err != nil {
			e.Result.abortResult()
			return true, err
		}
		w.matchScored = hits
		exhausted := len(hits) < batchK

		if len(hits) > evaluated {
			newHits := hits[evaluated:]
			ok, err := t.fetchHitsBatch(e, snapshot, build, router, newHits, true, maxBatchBytes)
			if err != nil {
				e.Result.abortResult()
				return true, err
			}
			if !ok {
				e.Result.abortResult()
				return false, nil
			}
			remainingNeed := need - e.Result.RowCount
			if err := p.emitFileTinTopKBatch(&e.Result, t, spec, true, remainingNeed, &payload); err != nil {
				e.Result.abortResult()
				return true, err
			}
			totalScanned += uint64(len(t.fetched))
			batches++
			evaluated = len(hits)
		}

		if e.Result.RowCount >= need || exhausted {
			e.Result.tinScoresActive = true
			e.Result.tinSkipOffset = 0
			w.tinTopKPlan = p
			stats.Workers = 1
			stats.IndexBounded = true
			stats.CandidateRows = totalScanned
			stats.RowsScanned = totalScanned
			stats.Batches = batches
			e.Stats = stats
			return true, nil
		}
		if batchK >= maxProbe {
			// Escalation cap reached without finding enough survivors;
			// decline cleanly to the full/index-intersected durable scan.
			e.Result.abortResult()
			return false, nil
		}
		nextK := batchK * 4
		if nextK <= batchK || nextK > maxProbe {
			nextK = maxProbe
		}
		batchK = nextK
	}
}

// emitFileTinTopKBatch extracts columns for t.fetched (ordered by BM25 score),
// evaluates any residual plan predicates (skipping the already-proven ==>
// match slot), and appends up to maxRows surviving rows into result and
// result.tinScores.
func (p *plan) emitFileTinTopKBatch(
	result *Result,
	t *fileTinScratch,
	spec tinTopKSpec,
	evalResidual bool,
	maxRows int,
	payload *int64,
) error {
	if len(t.fetched) == 0 || maxRows <= 0 {
		return nil
	}
	skipVal := spec.skipScoreValue
	skipCol := spec.skipScoreCol

	if complete, err := p.emitFileTinRawBatch(result, t, skipVal, skipCol, spec.slot, evalResidual, maxRows, payload); complete || err != nil {
		return err
	}
	return p.emitFileTinSegmentBatch(result, t, skipVal, skipCol, spec.slot, evalResidual, maxRows, payload)
}

// emitFileTinRawBatch is the zero-Segment fast path when all needed valuePaths
// are simple unescaped top-level JSON members. It skips decoding/copying
// skipVal (the hidden SCORE()-only text column) completely.
func (p *plan) emitFileTinRawBatch(
	result *Result,
	t *fileTinScratch,
	skipVal, skipCol, matchSlot int,
	evalResidual bool,
	maxRows int,
	payload *int64,
) (bool, error) {
	if len(p.valuePaths) == 0 {
		return false, nil
	}
	for col, path := range p.valuePaths {
		if col == skipVal {
			continue
		}
		if _, ok := rawTopLevelPathName(path); !ok {
			return false, nil
		}
	}
	rows := len(t.ends)
	w := &t.work
	w.raws = resize(w.raws, len(p.valuePaths))
	for col := range p.valuePaths {
		if col == skipVal {
			continue
		}
		raws := resize(w.raws[col], rows)
		clear(raws)
		w.raws[col] = raws
	}
	start := 0
	for row, end := range t.ends {
		if err := cancellationCheckpoint(w.cancel, row); err != nil {
			return true, err
		}
		if !rawTopLevelScalarsSkip(t.data[start:end], p.valuePaths, skipVal, w.raws, row) {
			return false, nil
		}
		start = end
	}

	ctx := &w.ctx
	ctx.s, ctx.rows = nil, rows
	ctx.values = resize(ctx.values, len(p.valuePaths))

	if evalResidual {
		need := 0
		for _, col := range p.filterCols {
			if col == skipVal {
				continue
			}
			esc, err := escapedTextBytesCancelable(w.raws[col], w.cancel)
			if err != nil {
				return true, err
			}
			need += esc
		}
		w.text = w.text[:0]
		if err := classifyRawColsSkip(ctx, p, p.filterCols, skipVal, &w.text, need, w); err != nil {
			return true, err
		}
	}

	// Pre-size w.lateText for output columns (excluding skipVal).
	outNeed := 0
	for _, column := range p.columns {
		if column.value < 0 || column.value == skipVal {
			continue
		}
		if evalResidual && containsInt(p.filterCols, column.value) {
			continue
		}
		esc, err := escapedTextBytesCancelable(w.raws[column.value], w.cancel)
		if err != nil {
			return true, err
		}
		outNeed += esc
	}
	if err := w.admitDecodedText(outNeed); err != nil {
		return true, err
	}
	w.lateText = w.lateText[:0]
	if cap(w.lateText) < outNeed {
		w.lateText = make([]byte, 0, growCap(cap(w.lateText), outNeed))
	}

	rowCells := resize(t.cells[:0], len(p.columns))
	t.cells = rowCells
	defer clear(rowCells)

	emitted := 0
	for at, fr := range t.fetched {
		if emitted >= maxRows {
			break
		}
		if err := cancellationCheckpoint(w.cancel, at); err != nil {
			return true, err
		}
		if evalResidual {
			if !evalResidualPred(&w.eval, p.where, matchSlot, -1, ctx.values, fr.idx) {
				if err := w.eval.firstError(); err != nil {
					return true, err
				}
				continue
			}
			if err := w.eval.firstError(); err != nil {
				return true, err
			}
		}
		rowPayload := int64(0)
		for col, column := range p.columns {
			if col == skipCol {
				rowCells[col] = Cell{}
				continue
			}
			var value scalar
			if column.value >= 0 {
				if evalResidual && containsInt(p.filterCols, column.value) {
					value = ctx.values[column.value][fr.idx]
				} else {
					value = classifyRawInto(w.raws[column.value][fr.idx], &w.lateText)
				}
			} else {
				value = scalar{kind: kindNull}
			}
			cell := cellFromScalar(value)
			add := resultCellPayloadBytes(cell)
			if add < 0 || rowPayload > math.MaxInt64-add {
				return true, result.resultByteBudgetError(result.RowCount+1, math.MaxInt64)
			}
			rowPayload += add
			rowCells[col] = cell
		}
		nextPayload := saturatedBytes(*payload, rowPayload)
		required, err := result.checkResultBudget(len(p.columns), result.RowCount+1, nextPayload)
		if err != nil {
			return true, err
		}
		result.resultBytesUsed = required
		for col, cell := range rowCells {
			if col == skipCol {
				result.Columns[col].Cells = append(result.Columns[col].Cells, Cell{})
			} else {
				result.Columns[col].Cells = append(result.Columns[col].Cells, result.ownFileCell(cell))
			}
		}
		*payload = nextPayload
		result.RowCount++
		result.tinScores = append(result.tinScores, fr.score)
		emitted++
	}
	return true, nil
}

// emitFileTinSegmentBatch handles nested JSON Pointer paths or escaped JSON
// keys via a temporary store.Segment over only the <= batchK fetched documents.
func (p *plan) emitFileTinSegmentBatch(
	result *Result,
	t *fileTinScratch,
	skipVal, skipCol, matchSlot int,
	evalResidual bool,
	maxRows int,
	payload *int64,
) error {
	t.docs.Reset()
	for i, fr := range t.fetched {
		if err := cancellationCheckpoint(t.work.cancel, i); err != nil {
			return err
		}
		start := 0
		if fr.idx > 0 {
			start = t.ends[fr.idx-1]
		}
		if _, err := t.docs.Append(t.data[start:t.ends[fr.idx]]); err != nil {
			return err
		}
	}
	w := &t.work
	ctx := &w.ctx
	ctx.s, ctx.rows = &t.docs, t.docs.Len()
	if err := ctx.extract(p, nil, w); err != nil {
		return err
	}
	rowCells := resize(t.cells[:0], len(p.columns))
	t.cells = rowCells
	defer clear(rowCells)

	emitted := 0
	for row, fr := range t.fetched {
		if emitted >= maxRows {
			break
		}
		if err := cancellationCheckpoint(w.cancel, row); err != nil {
			return err
		}
		if evalResidual {
			if !evalResidualPred(&w.eval, p.where, matchSlot, -1, ctx.values, row) {
				if err := w.eval.firstError(); err != nil {
					return err
				}
				continue
			}
			if err := w.eval.firstError(); err != nil {
				return err
			}
		}
		rowPayload := int64(0)
		for col, column := range p.columns {
			if col == skipCol {
				rowCells[col] = Cell{}
				continue
			}
			value := scalar{kind: kindNull}
			if column.value >= 0 {
				value = ctx.values[column.value][row]
			}
			cell := cellFromScalar(value)
			add := resultCellPayloadBytes(cell)
			if add < 0 || rowPayload > math.MaxInt64-add {
				return result.resultByteBudgetError(result.RowCount+1, math.MaxInt64)
			}
			rowPayload += add
			rowCells[col] = cell
		}
		nextPayload := saturatedBytes(*payload, rowPayload)
		required, err := result.checkResultBudget(len(p.columns), result.RowCount+1, nextPayload)
		if err != nil {
			return err
		}
		result.resultBytesUsed = required
		for col, cell := range rowCells {
			if col == skipCol {
				result.Columns[col].Cells = append(result.Columns[col].Cells, Cell{})
			} else {
				result.Columns[col].Cells = append(result.Columns[col].Cells, result.ownFileCell(cell))
			}
		}
		*payload = nextPayload
		result.RowCount++
		result.tinScores = append(result.tinScores, fr.score)
		emitted++
	}
	return nil
}

// evalResidualPred evaluates pd on row while treating any top-level predMatch
// for skipMatchSlot (already proven by TinBuild.Score) and any top-level
// predInBound/predSQLInBound for skipJoinSlot (evaluated directly by
// runFileTinJoined) as true.
func evalResidualPred(s *evalScratch, pd *compiledPredicate, skipMatchSlot, skipJoinSlot int, cols [][]scalar, row int) bool {
	if pd == nil {
		return true
	}
	if pd.kind == predMatch && pd.slot == skipMatchSlot {
		return true
	}
	if skipJoinSlot >= 0 && (pd.kind == predInBound || pd.kind == predSQLInBound) && pd.slot == skipJoinSlot {
		return true
	}
	if pd.kind == predAnd {
		for _, kid := range pd.kids {
			if !evalResidualPred(s, kid, skipMatchSlot, skipJoinSlot, cols, row) {
				return false
			}
		}
		return true
	}
	return pd.eval(cols, row, s)
}

func classifyRawColsSkip(
	ctx *execCtx,
	p *plan,
	cols []int,
	skipVal int,
	text *[]byte,
	need int,
	w *Workspace,
) error {
	if err := w.admitDecodedText(need); err != nil {
		return err
	}
	if cap(*text) < need {
		*text = make([]byte, 0, growCap(cap(*text), need))
	}
	for _, col := range cols {
		if col == skipVal {
			continue
		}
		vals := resize(ctx.values[col], ctx.rows)
		raws := w.raws[col]
		for row := 0; row < ctx.rows; row++ {
			vals[row] = classifyRawInto(raws[row], text)
		}
		ctx.values[col] = vals
	}
	return nil
}

// rawTopLevelScalarsSkip mirrors rawTopLevelScalars while ignoring paths[skipCol]
// so hidden SCORE()-only text fields (even nested paths) do not force Segment
// fallback or unnecessary key matching.
func rawTopLevelScalarsSkip(
	src []byte,
	paths []compiledPath,
	skipCol int,
	dst [][]vibejson.RawValue,
	row int,
) bool {
	i := rawSkipSpace(src, 0)
	if i >= len(src) || src[i] != '{' {
		return false
	}
	i++
	for {
		i = rawSkipSpace(src, i)
		if i >= len(src) {
			return false
		}
		if src[i] == '}' {
			return true
		}
		if src[i] != '"' {
			return false
		}
		keyStart := i
		keyEnd, escaped, ok := rawScanString(src, i)
		if !ok || escaped {
			return false
		}
		i = rawSkipSpace(src, keyEnd)
		if i >= len(src) || src[i] != ':' {
			return false
		}
		i = rawSkipSpace(src, i+1)
		valueStart := i
		valueEnd, ok := rawSkipValue(src, i)
		if !ok {
			return false
		}
		key := src[keyStart+1 : keyEnd-1]
		value := vibejson.RawValue{Src: src[valueStart:valueEnd]}
		for col := range paths {
			if col == skipCol {
				continue
			}
			if rawEqualString(key, paths[col].name) {
				dst[col][row] = value
				break
			}
		}
		i = rawSkipSpace(src, valueEnd)
		if i >= len(src) {
			return false
		}
		switch src[i] {
		case ',':
			i++
		case '}':
			return true
		default:
			return false
		}
	}
}
