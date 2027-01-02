package query

import (
	"errors"
	"fmt"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/pkg/tableaccess"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// runFileInto executes p over a page-backed snapshot in parallel batches under
// e.Options and into e's Result, Workspace, and durable planning storage.
// catalog is the database cut the driving snapshot came from, empty when the
// Source named a single file; a join clause resolves its inner table out
// of it. Ordered projections and grouped reductions spill sorted runs once
// their merge frontier reaches MemoryBytes after any admitted index-planning
// capacity is debited; spill merges open at most 32 files at a time. Repeated
// calls reuse the Result's column cells and packed variable-width value arena,
// so once their observed high-water marks fit, result materialization allocates
// nothing. Materialized cells own their bytes and stay valid after the snapshot
// is closed, until e is reused or released. The snapshot stays owned by the
// caller.
func prepareFileExec(e *Exec, snapshot *durable.Snapshot, source string) (normalizedFileOptions, error) {
	e.Result.fileData.reset()
	e.Result.unpinVCSDCols()
	e.Stats = ExecStats{}
	e.Workspace.tinTopKPlan = nil
	if err := e.Workspace.cancel.err(); err != nil {
		return normalizedFileOptions{}, err
	}
	n, err := normalizeFileOptions(e.Options)
	if err != nil {
		return normalizedFileOptions{}, err
	}
	if snapshot == nil {
		return normalizedFileOptions{}, fmt.Errorf("query: %s was given a nil snapshot", source)
	}
	return n, nil
}

func (p *plan) runFileInto(
	e *Exec,
	snapshot *durable.Snapshot,
	catalog durable.DatabaseSnapshot,
	rangeSource *FileRangeSource,
) error {
	n, err := prepareFileExec(e, snapshot, "FromFile")
	if err != nil {
		return err
	}
	// ==> binds against the driving snapshot's generation-pinned tin
	// catalog before any scan starts, exactly like the heap sources.
	var tinScratch *fileTinScratch
	if p.matchCount > 0 {
		tinScratch = e.tinFileScratch()
	}
	if err := p.bindFileMatchesCached(&e.Workspace, tinScratch, snapshot, catalog); err != nil {
		return err
	}
	rowsTotal := snapshot.Len()
	stats := ExecStats{Workers: n.workers, RowsTotal: rowsTotal}
	if rangeSource == nil && len(p.joins) == 0 && len(p.marks) == 0 {
		if p.tinTopK.set && !p.tinTopK.forJoin {
			if !p.tinTopK.hasResidual && p.tinTopK.desc {
				if handled, bpErr := p.tryRunFileFTSBP128(e, snapshot, n, stats); handled {
					return bpErr
				}
			}
			if handled, topKErr := p.tryRunFileTinTopK(e, snapshot, n, stats); handled {
				return topKErr
			}
		}
		if rowsTotal > 0 {
			if e.Options.Cancel == nil {
				sb := snapshot.AutoSidecarBundle()
				if sb != nil && lookupFileBSI(snapshot) == nil {
					if fb := FileBSIBundleFromSidecar(sb); fb != nil {
						AttachFileBSI(snapshot, fb)
					}
				} else if sb == nil && rowsTotal >= durable.AutoSidecarMinRows &&
					((p.singleRow && !p.grouped) || p.grouped || (p.hasLimit && len(p.order) == 1)) {
					snapshot.PromoteAndRefreshAutoSidecar()
				}
				if handled, bsiErr := p.tryRunFileBSI(e, snapshot, stats); handled {
					return bsiErr
				}
			}
			if handled, colErr := p.tryRunFileColumnar(e, snapshot, nil, stats); handled {
				return colErr
			}
		}
	}
	if rangeSource != nil && p.requiresSQLDomainScan() {
		// A native primary range is an optimization hint over the complete
		// snapshot, not a semantic source boundary. Runtime SQL operator
		// resolution must see domains outside that range. Ownership is a
		// boundary: a filtered span falls back to the filtered snapshot.
		if rangeSource.keep.filter != nil {
			return p.runFileOverlayInto(e, snapshot, &rangeSource.keep)
		}
		rangeSource = nil
	}
	if rangeSource != nil {
		stats.PrimaryRangeBounded = true
		result, boundedStats, runErr := p.runFileSnapshotBatched(
			e, snapshot, nil, rangeSource, n, stats,
		)
		boundedStats.CandidateRows = boundedStats.RowsScanned
		e.Result, e.Stats = result, boundedStats
		return runErr
	}
	if len(p.joins) != 0 || len(p.marks) != 0 {
		// The direct dispatchers below answer straight out of the persistent
		// index or a covering projection, without ever evaluating the compiled
		// predicate row by row. A join leaf is only evaluated there, so a
		// covered count or aggregate would silently answer the query with the
		// join clause dropped. Skipping them is a cost decision reversed, not a
		// correctness workaround: they are unsafe here, not merely unprofitable.
		return p.runFileJoinedBatched(e, snapshot, catalog, n, stats)
	}
	if handled, directErr := p.tryRunFileDirect(e, snapshot, n.memoryBytes/2, &stats); handled {
		return directErr
	}
	result, stats, err := p.runFileSnapshotBatched(e, snapshot, nil, nil, n, stats)
	e.Result, e.Stats = result, stats
	return err
}

func (p *plan) tryRunFileDirect(
	e *Exec,
	snapshot *durable.Snapshot,
	plannerMemory int64,
	stats *ExecStats,
) (bool, error) {
	// At most half of work memory is offered to an index plan. The admitted
	// worst-case capacity is debited from the batched executor if the direct
	// lane declines, while the other half guarantees a scan fallback remains
	// available without turning an optional index into a resource error.
	directIndex, handled, directErr := p.runDirectFileIndexedCount(
		snapshot, e, plannerMemory,
	)
	if handled {
		stats.IndexBounded = directIndex.bounded
		stats.IndexLookups = directIndex.lookups
		stats.IndexPostingPages = directIndex.postingPages
		stats.IndexCertificateRows = directIndex.certificates
		stats.IndexRecheckRows = directIndex.rechecks
		stats.CandidateRows = directIndex.rows
		stats.CandidateChunks = directIndex.chunks
		e.Stats = *stats
		if directErr == nil {
			directErr = e.Workspace.cancel.err()
		}
		return true, directErr
	}
	coveringColumns, handled, directErr := p.runDirectFileAggregate(snapshot, e)
	if handled {
		stats.CoveringColumns = coveringColumns
		e.Stats = *stats
		if directErr == nil {
			directErr = e.Workspace.cancel.err()
		}
		return true, directErr
	}
	if packedStats, handled, directErr := p.tryRunFastColumnFilterPacked(snapshot, e, *stats); handled {
		e.Stats = packedStats
		if directErr == nil {
			directErr = e.Workspace.cancel.err()
		}
		return true, directErr
	}
	return false, nil
}

// runFileOverlayInto executes the exact merged view of one durable snapshot
// and a bounded staged-write overlay. It is intentionally a separate dispatch
// from runFileInto: ordinary and read-only transaction queries retain all
// persistent index, covering aggregate, zone-pruning, and direct-count paths
// without even consulting an overlay.
func (p *plan) runFileOverlayInto(e *Exec, snapshot *durable.Snapshot, overlay FileOverlay) error {
	n, err := prepareFileExec(e, snapshot, "FromFileOverlay")
	if err != nil {
		return err
	}
	// ==> binds against the driving snapshot only: the overlay path
	// carries no database cut, and staged writes hide terms from
	// parse-time expansions, so a pending overlay refuses loudly.
	if err := p.bindFileOverlayMatches(&e.Workspace, snapshot, overlay); err != nil {
		return err
	}
	if overlay == nil {
		return fmt.Errorf("query: FromFileOverlay was given a nil overlay")
	}
	if len(p.joins) != 0 {
		return fmt.Errorf("query: FromFileOverlay does not support joins")
	}
	rows := int64(snapshot.Len()) + overlay.LenDelta()
	if rows < 0 {
		return fmt.Errorf("query: FileOverlay LenDelta underflows the base snapshot")
	}
	stats := ExecStats{Workers: n.workers, RowsTotal: uint64(rows)}
	result, stats, err := p.runFileSnapshotBatched(e, snapshot, overlay, nil, n, stats)
	e.Result, e.Stats = result, stats
	return err
}

// A unique primary key supplies the entire ordering. Restrict this proof to
// plain projections: joins can multiply rows and aggregate LIMIT applies only
// after the complete input has been reduced.
func (p *plan) primaryOrderedLimit(source *FileRangeSource) bool {
	return p.hasLimit && p.limit > 0 && p.primaryOrdered(source)
}

// primaryOrdered reports whether a scan of source meets the plan's ORDER BY.
func (p *plan) primaryOrdered(source *FileRangeSource) bool {
	return source != nil && source.orderedPath != "" && !p.grouped && !p.hasAggregate &&
		len(p.joins) == 0 && len(p.marks) == 0 && !p.requiresSQLDomainScan() &&
		len(p.order) == 1 && p.order[0].dir == Asc &&
		p.valuePaths[p.order[0].value].pointer.String() == source.orderedPath
}

// runFileSnapshotBatched is kept outside the direct covering dispatcher so
// goroutine captures in the general executor cannot force the fast path's
// stats and fallback workspace onto the heap.
func (p *plan) planFileBatchFilters(
	e *Exec,
	snapshot *durable.Snapshot,
	overlay FileOverlay,
	rangeSource *FileRangeSource,
	work *heapWorkBudget,
	stats *ExecStats,
) (candidateMasks []store.Mask, skipFilter *durable.DataSkippingFilter, err error) {
	candidateMasks, plannerBytes, err := p.fileCandidateMasksBoundedWithStats(
		snapshot, &e.file.index, &e.Workspace, work.remaining()/2,
		e.Options.GrowWorkBudgetOnIndexDecline, e.Options.TableStats,
	)
	if err != nil {
		return nil, nil, err
	}
	if err := e.Workspace.cancel.err(); err != nil {
		return nil, nil, err
	}
	if plannerBytes != 0 {
		if err := work.admit("durable candidate-planner workspace", plannerBytes); err != nil {
			return nil, nil, err
		}
	}
	if candidateMasks == nil && overlay == nil && rangeSource == nil &&
		!p.requiresSQLDomainScan() &&
		work.remaining() >= durable.DataSkippingFilterMemoryBytes {
		var enabled bool
		enabled, err = p.fileDataSkippingFilter(
			snapshot, &e.file.skipFilter, e.file.skipPredicates[:],
		)
		if err != nil {
			return nil, nil, err
		}
		if enabled {
			if err := work.admit(
				"durable data-skipping workspace",
				durable.DataSkippingFilterMemoryBytes,
			); err != nil {
				return nil, nil, err
			}
			skipFilter = &e.file.skipFilter
		}
	}
	stats.IndexLookups = e.Workspace.storeIndexProbes
	stats.IndexBounded = candidateMasks != nil
	indexMetrics := e.file.index.Metrics()
	stats.IndexPostingPages = int(min(indexMetrics.PostingPages, uint64(^uint(0)>>1)))
	stats.IndexCertificateRows = indexMetrics.CertificateRows
	stats.IndexRecheckRows = indexMetrics.DocumentRecheckRows
	if stats.IndexBounded {
		for _, mask := range candidateMasks {
			rows := bits.OnesCount64(mask.Bits)
			if rows == 0 {
				continue
			}
			stats.CandidateRows += uint64(rows)
			stats.CandidateChunks++
		}
	}
	return candidateMasks, skipFilter, nil
}

func (p *plan) tryRunFileSmallPlans(
	e *Exec,
	snapshot *durable.Snapshot,
	rangeSource *FileRangeSource,
	candidateMasks []store.Mask,
	n normalizedFileOptions,
	stats *ExecStats,
	orderedLimit bool,
) (bool, error) {
	if len(p.joins) != 0 || len(p.marks) != 0 || p.requiresSQLDomainScan() {
		return false, nil
	}
	// Stream a fully covered bounded range in physical order when SQL
	// requires no other. The projected reader enforces result budgets.
	streamRange := rangeSource != nil && len(rangeSource.lower) > 0 && len(rangeSource.upper) > 0 &&
		rangeSource.predicatePath != "" && rangeSource.predicatePath == rangeSource.orderedPath &&
		!p.hasLimit && (len(p.order) == 0 || p.primaryOrdered(rangeSource)) && candidateMasks == nil
	if candidateMasks != nil && stats.CandidateRows <= fileSmallAggMaxRows {
		if handled, runErr := p.tryRunFileMasksProjected(e, snapshot, rangeSource, candidateMasks, n, stats); handled {
			return true, runErr
		}
	}
	if !p.grouped && !p.hasAggregate &&
		(streamRange || orderedLimit && p.limit <= fileSmallMaxRows || candidateMasks != nil && stats.CandidateRows <= fileSmallMaxRows) {
		if handled, runErr := p.runFileSmall(e, snapshot, rangeSource, candidateMasks, n, stats, orderedLimit || streamRange); handled {
			return true, runErr
		}
	}
	if (p.grouped || p.singleRow) && candidateMasks != nil && stats.CandidateRows <= fileSmallAggMaxRows {
		if handled, runErr := p.runFileSmallAgg(e, snapshot, rangeSource, candidateMasks, n, stats); handled {
			return true, runErr
		}
	}
	return false, nil
}

func (p *plan) tryRunFileColumnFastPaths(
	e *Exec,
	snapshot *durable.Snapshot,
	columns *tableaccess.Pushdown,
	rangeSource *FileRangeSource,
	skipFilter *durable.DataSkippingFilter,
	n normalizedFileOptions,
	stats ExecStats,
	inline bool,
) (Result, ExecStats, bool, error) {
	if p.grouped && rangeSource == nil && skipFilter == nil &&
		((inline && (e.Options.Workers <= 1 || n.memoryBytes <= 0)) ||
			(p.where == nil && len(p.groupCols) == 1 && e.Options.MemoryBytes == 0 && snapshot.Len() <= hyperDefaultRadixThreshold)) {
		if res, fastStats, handled, fastErr := p.tryRunFastIntGroups(e, snapshot, columns, &e.file.columns, skipFilter, n, stats); handled {
			return res, fastStats, true, fastErr
		}
	}
	if p.singleRow && rangeSource == nil && n.workers == 1 {
		if res, fastStats, handled, fastErr := p.tryRunFastColumnFilter(e, snapshot, columns, &e.file.columns, skipFilter, n, stats); handled {
			return res, fastStats, true, fastErr
		}
	}
	if inline && !p.grouped && !p.hasAggregate &&
		len(p.order) == 1 && p.hasLimit && p.limit > 0 && p.limit <= 4096 &&
		rangeSource == nil && skipFilter == nil &&
		!p.requiresSQLDomainScan() && len(p.joins) == 0 && len(p.marks) == 0 && p.matchCount == 0 {
		if res, fastStats, handled, fastErr := p.tryRunFileVecTopK(e, snapshot, columns, &e.file.columns, n, stats); handled {
			return res, fastStats, true, fastErr
		}
	}
	return Result{}, ExecStats{}, false, nil
}

func (p *plan) configureFileScanMode(
	e *Exec,
	snapshot *durable.Snapshot,
	overlay FileOverlay,
	rangeSource *FileRangeSource,
	candidateMasks []store.Mask,
	n *normalizedFileOptions,
	stats *ExecStats,
	oneBatch uint64,
) (columns *tableaccess.Pushdown, inline bool) {
	inline = stats.RowsTotal <= oneBatch ||
		overlay == nil && candidateMasks != nil && stats.CandidateRows <= oneBatch
	if overlay == nil && candidateMasks == nil && (rangeSource == nil || rangeSource.keep.filter == nil) &&
		snapshot.HasDocumentLeaves() {
		columns = p.columnScan(&e.file.columns)
	}
	if columns != nil {
		// Small full-table scans (<16k rows) run faster inline on the caller
		// than paying 16-worker pool wake/park and madvise overhead.
		if e.Options.Workers == 0 && stats.RowsTotal <= 16_384 {
			inline = true
		}
		inline = inline || n.workers == 1
		n.workers = int(min(uint64(n.workers), stats.RowsTotal/oneBatch+1))
		stats.Workers = n.workers
	}
	if inline {
		n.workers, stats.Workers = 1, 1
	}
	return columns, inline
}

func (p *plan) collectFilePoolOutcome(
	e *Exec,
	m *fileMerge,
	scan fileScanResult,
	skipFilter *durable.DataSkippingFilter,
	stats *ExecStats,
) error {
	stats.BufferedBytes = m.buffered
	// Hand frontier backing arrays back to Exec before any error return so warm
	// executions retain capacity without pinning previous-run arena entries.
	e.file.rows, e.file.rowRuns, e.file.groupRuns = m.rows, m.rowRuns, m.groupRuns
	e.file.groupSet = m.groups
	stats.RowsScanned = scan.rows + m.scanned
	if skipFilter != nil {
		skipped := skipFilter.Metrics()
		stats.DataSkippedRows = skipped.Rows
		stats.DataSkippedStripes = skipped.Stripes
		e.Options.EngineStats.AddZonemap(skipped.Stripes, 0)
	}
	stats.Batches = scan.batches + m.extra
	stats.PeakBatchRows = max(scan.peakRows, m.peakRows)
	stats.PeakBatchBytes = max(scan.peakBytes, m.peakBytes)
	firstErr := fileExecutionError(m.err, scan.err)
	if firstErr == nil {
		firstErr = e.Options.Cancel.err()
	}
	if firstErr != nil {
		clear(m.rows)
		e.file.rows = m.rows[:0]
		e.file.groupIndex.reset()
		clear(m.groups)
		e.file.groupSet = m.groups[:0]
	}
	return firstErr
}

func (p *plan) runFileSnapshotBatched(
	e *Exec,
	snapshot *durable.Snapshot,
	overlay FileOverlay,
	rangeSource *FileRangeSource,
	n normalizedFileOptions,
	base ExecStats,
) (result Result, stats ExecStats, err error) {
	// The result travels as a local value so the merge and materialization
	// tails below stay one expression each; the caller stores it back into the
	// Exec. Taking it from e keeps its retained cell and arena capacity.
	result, stats = e.Result, base
	orderedLimit, oneBatch := p.primaryOrderedLimit(rangeSource), uint64(n.batchRows)
	if orderedLimit {
		// Small pages must not start by decoding a full 4096-row batch. The
		// credit ring still bounds speculative work when filters reject rows.
		n.batchRows = min(n.batchRows, p.limit)
	}
	if err := e.Workspace.cancel.err(); err != nil {
		return result, stats, err
	}
	work := &e.Workspace.heapWorkBudget
	if !work.active {
		work.begin(n.memoryBytes)
	}
	if overlay == nil && !p.grouped && !p.hasAggregate && len(p.joins) == 0 && len(p.marks) == 0 &&
		!p.requiresSQLDomainScan() && p.hasLimit && p.limit > 0 && p.limit <= fileSmallMaxRows &&
		len(p.order) > 0 && p.where != nil && len(p.numPaths) == 0 {
		if res, fastStats, handled, fastErr := p.tryRunFileOrderedIndexTopK(e, snapshot, rangeSource, n, stats); handled {
			return res, fastStats, fastErr
		}
	}
	candidateMasks, skipFilter, err := p.planFileBatchFilters(e, snapshot, overlay, rangeSource, work, &stats)
	if err != nil {
		return result, stats, err
	}
	n.memoryBytes = work.remaining()
	// A fileArena's controlled growth retains earlier generations while the
	// merge frontier still references them. Its cumulative capacity is less
	// than four times the logical bytes the frontier reports, so spilling at a
	// quarter of the unreserved account leaves room for that real backing
	// storage rather than treating logical row bytes as allocated capacity.
	n.mergeBytes = max(int64(1), n.memoryBytes/4)
	if overlay == nil {
		if handled, runErr := p.tryRunFileSmallPlans(e, snapshot, rangeSource, candidateMasks, n, &stats, orderedLimit); handled {
			return e.Result, stats, runErr
		}
	}
	m := e.file.mergeFor()
	defer m.reset()
	m.p, m.e, m.opts, m.orderedLimit = p, e, n, orderedLimit
	spills := &m.spills
	*spills = newSpillManager(
		n.spillDir, e.file.spillFiles, p.columns, len(p.groupCols),
		&e.Workspace.aggregateBudget, n.spillBytes, e.Options.Cancel,
	)
	// The spill tallies are folded into the named result here, because the
	// function returns from a dozen places and every one of them has to report
	// what was written to disk — including the error paths, whose runs still
	// have to be accounted for and removed.
	defer func() {
		stats.SpillRuns, stats.SpilledBytes = spills.runs, spills.size
		var cleanupErr error
		e.file.spillFiles, cleanupErr = spills.cleanup()
		if cleanupErr != nil {
			err = errors.Join(err, cleanupErr)
		}
	}()

	columns, inline := p.configureFileScanMode(e, snapshot, overlay, rangeSource, candidateMasks, &n, &stats, oneBatch)
	pool := e.file.poolFor(n.workers, inline, columns != nil)
	m.pool = pool
	slotCount := 1
	if !inline {
		slotCount = fileSlotCount(cap(pool.credits))
	}
	slots := e.prepareFilePoolState(m, n.workers, slotCount, columns != nil, work)
	if columns != nil {
		if res, fastStats, handled, fastErr := p.tryRunFileColumnFastPaths(e, snapshot, columns, rangeSource, skipFilter, n, stats, inline); handled {
			return res, fastStats, fastErr
		}
	}
	if p.grouped && len(e.file.fastGroups.slots) != 0 {
		e.file.fastGroups.release()
	}
	var fastSum fastColumnSumPlan
	hasFastSum := false
	if columns != nil {
		fastSum, hasFastSum = p.fastColumnSum(&e.file.columns)
	}
	pool.job = fileJob{
		p: p, snapshot: snapshot, overlay: overlay, masks: candidateMasks,
		scanRange: rangeSource, skip: skipFilter, slots: slots,
		columns: columns, columnPlan: &e.file.columns, readers: e.file.spans,
		fastSum: fastSum, hasFastSum: hasFastSum,
		wholeSpan: stats.RowsTotal <= oneBatch || (n.workers == 1 && hasFastSum), orderedLimit: orderedLimit,
		spaces: e.file.workers, segments: e.file.segments,
		arenas: e.file.arenas, opts: n, active: n.workers,
		budget: &e.Workspace.aggregateBudget, cancel: e.Options.Cancel,
	}
	pool.stopped.Store(false)
	pool.dropped.Store(0)
	scan := runFilePool(pool, m, slots, inline, columns != nil)
	if firstErr := p.collectFilePoolOutcome(e, m, scan, skipFilter, &stats); firstErr != nil {
		return result, stats, firstErr
	}
	result, err = p.finalizeFileBatchedResult(e, result, spills, m.rows, m.groups, m.accs, m.rowRuns, m.groupRuns, m.resultRows, n.memoryBytes)
	return result, stats, err
}

func (e *Exec) prepareFilePoolState(m *fileMerge, nWorkers, slotCount int, hasColumns bool, work *heapWorkBudget) []fileSlot {
	slots := resize(e.file.slots, slotCount)
	e.file.slots = slots
	e.file.workers = resize(e.file.workers, nWorkers)
	e.file.segments = resize(e.file.segments, nWorkers)
	e.file.arenas = resize(e.file.arenas, nWorkers)
	if hasColumns {
		e.file.spans = resize(e.file.spans, nWorkers)
	}
	// Reset group index and frontier before rewinding arenas and waking workers.
	e.file.groupIndex.reset()
	clear(e.file.groupSet)
	m.groups = e.file.groupSet[:0]
	m.rows, m.rowRuns, m.groupRuns = e.file.rows[:0], e.file.rowRuns[:0], e.file.groupRuns[:0]
	for i := range e.file.arenas {
		e.file.arenas[i].reset()
	}
	for i := range e.file.compact {
		e.file.compact[i].rewind()
	}
	var binds []joinBinding
	if len(m.p.joins) != 0 {
		binds = e.Workspace.joins
	}
	var marks []markBinding
	if len(m.p.marks) != 0 {
		marks = e.Workspace.marks
	}
	// Workers this execution won't use must not keep the last one's bindings.
	for worker := nWorkers; worker < e.file.bound; worker++ {
		eval := &e.file.workers[:e.file.bound][worker].eval
		eval.setWork(nil)
		eval.bindTo(nil)
		eval.bindMarks(nil)
		eval.bindMatches(nil)
		eval.bindCorrelations(nil)
	}
	e.file.bound = nWorkers
	for worker := range e.file.workers {
		e.file.workers[worker].heapWorkParent = work
		e.file.workers[worker].heapWorkTextReserved = 0
		e.file.workers[worker].cancel = e.Options.Cancel
		e.file.workers[worker].eval.setWork(work)
		e.file.workers[worker].eval.bindTo(binds)
		e.file.workers[worker].eval.bindMarks(marks)
		e.file.workers[worker].eval.bindMatches(e.Workspace.matchQueries)
		e.file.workers[worker].eval.bindCorrelations(e.Workspace.correlations)
	}
	return slots
}

func runFilePool(pool *filePool, m *fileMerge, slots []fileSlot, inline, hasColumns bool) fileScanResult {
	if inline && hasColumns {
		pool.scanSpans(m)
		scan := pool.scan.out
		pool.job = fileJob{}
		return scan
	}
	if inline {
		pool.scanRows(m.sink)
		scan := pool.scan.out
		pool.job = fileJob{}
		return scan
	}
	// Partials arrive in completion order and must be consumed in sequence
	// order through the credit-bounded batch ring.
	var scan fileScanResult
	pool.start()
	scanDone := pool.scanDone
	for scanDone != nil || m.seq < scan.batches {
		select {
		case part := <-pool.partials:
			slots[part.seq%uint64(len(slots))].partial = part
			slots[part.seq%uint64(len(slots))].ready = true
			for {
				slot := &slots[m.seq%uint64(len(slots))]
				if !slot.ready {
					break
				}
				slot.ready = false
				part := slot.partial
				slot.partial = filePartial{}
				m.consume(part)
				if part.more {
					part.reader.resume <- m.err == nil && !m.done
					break
				}
				<-pool.credits
				m.seq++
			}
		case done := <-scanDone:
			scan, scanDone = done, nil
		}
	}
	if !pool.finish() && m.err == nil {
		m.err = errFileExecutionUnbalanced
	}
	return scan
}

func (p *plan) finalizeFileBatchedResult(
	e *Exec,
	result Result,
	spills *spillManager,
	rows []fileRow,
	groups []fileGroup,
	accs []aggAcc,
	rowRuns, groupRuns []spillRun,
	resultRows int,
	memoryBytes int64,
) (Result, error) {
	var err error
	switch {
	case p.grouped:
		if len(groupRuns) != 0 {
			if len(groups) != 0 {
				run, spillErr := spills.writeGroups(groups)
				if spillErr != nil {
					return result, spillErr
				}
				groupRuns = append(groupRuns, run)
			}
			groupRuns, err = spills.reduceGroupRuns(groupRuns)
			e.file.groupRuns = groupRuns
			if err != nil {
				return result, err
			}
			merged, err := spills.readMergedGroups(
				p, &result, e.file.mergedGroups[:0], groupRuns, memoryBytes,
			)
			if err == nil {
				result, err = p.fileGroupResultInto(result, merged, &e.Workspace)
			}
			// Result owns the cells. Keep the frontier capacity without
			// pinning the decoded frames and numeric state until the next query.
			clear(merged)
			e.file.mergedGroups = merged[:0]
			return result, err
		}
		// Unspilled, the frontier is already the group set, so materialization
		// sorts it where it stands rather than through a copy.
		return p.fileGroupResultInto(result, groups, &e.Workspace)
	case p.singleRow:
		if accs == nil {
			accs = resize(e.file.accs, len(p.columns))
			resetAggs(accs)
			e.file.accs = accs
		}
		outRows := 1
		if p.hasLimit && p.limit == 0 {
			outRows = 0
		}
		if err := result.prepare(p, outRows); err != nil {
			return result, err
		}
		if outRows != 0 {
			if err := p.fillAggregateCells(&result, 0, accs, nil, &e.Workspace); err != nil {
				return result, err
			}
		}
		return result, nil
	default:
		defer func() {
			clear(rows)
			e.file.rows = rows[:0]
		}()
		if len(rowRuns) != 0 {
			if len(rows) != 0 {
				run, spillErr := spills.writeRows(p, rows)
				if spillErr != nil {
					return result, spillErr
				}
				rowRuns = append(rowRuns, run)
			}
			rowRuns, err = spills.reduceRowRuns(p, rowRuns)
			e.file.rowRuns = rowRuns
			if err != nil {
				return result, err
			}
			return result, spills.readMergedRows(p, &result, rowRuns, resultRows)
		}
		limit := p.resultLimit()
		cmpFn := compareFileOrdinal
		if len(p.order) != 0 {
			cmpFn = p.compareFileRows
		}
		if limit >= 0 && limit < len(rows) {
			if len(p.order) != 0 {
				if top, handled := p.tryFileRowsVecTopK(rows, limit, &e.file); handled {
					clear(rows[len(top):])
					rows = top
					goto materialize
				}
			}
			top, topErr := topNFuncCancelable(rows, limit, e.Options.Cancel, cmpFn)
			if topErr != nil {
				return result, topErr
			}
			clear(rows[len(top):])
			rows = top
		} else if len(p.order) != 0 {
			slices.SortStableFunc(rows, cmpFn)
		} else {
			slices.SortFunc(rows, cmpFn)
		}
	materialize:
		if limit >= 0 && len(rows) > limit {
			clear(rows[limit:])
			rows = rows[:limit]
		}
		return p.fileRowResultInto(result, rows, e.Options.Cancel)
	}
}
