package query

import (
	"errors"
	"fmt"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/tableaccess"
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
func (p *plan) runFileInto(
	e *Exec,
	snapshot *durable.Snapshot,
	catalog durable.DatabaseSnapshot,
	rangeSource *FileRangeSource,
) error {
	e.Result.fileData.reset()
	e.Stats = ExecStats{}
	e.Workspace.tinTopKPlan = nil
	if err := e.Workspace.checkCanceled(); err != nil {
		return err
	}
	n, err := normalizeFileOptions(e.Options)
	if err != nil {
		return err
	}
	if snapshot == nil {
		return fmt.Errorf("query: FromFile was given a nil snapshot")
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
	// At most half of work memory is offered to an index plan. The admitted
	// worst-case capacity is debited from the batched executor if the direct
	// lane declines, while the other half guarantees a scan fallback remains
	// available without turning an optional index into a resource error.
	plannerMemory := n.memoryBytes / 2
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
		e.Stats = stats
		if directErr == nil {
			directErr = e.Workspace.checkCanceled()
		}
		return directErr
	}
	coveringColumns, handled, directErr := p.runDirectFileAggregate(snapshot, e)
	if handled {
		stats.CoveringColumns = coveringColumns
		e.Stats = stats
		if directErr == nil {
			directErr = e.Workspace.checkCanceled()
		}
		return directErr
	}
	if packedStats, handled, directErr := p.tryRunFastColumnFilterPacked(snapshot, e, stats); handled {
		e.Stats = packedStats
		if directErr == nil {
			directErr = e.Workspace.checkCanceled()
		}
		return directErr
	}
	result, stats, err := p.runFileSnapshotBatched(e, snapshot, nil, nil, n, stats)
	e.Result, e.Stats = result, stats
	return err
}

// runFileOverlayInto executes the exact merged view of one durable snapshot
// and a bounded staged-write overlay. It is intentionally a separate dispatch
// from runFileInto: ordinary and read-only transaction queries retain all
// persistent index, covering aggregate, zone-pruning, and direct-count paths
// without even consulting an overlay.
func (p *plan) runFileOverlayInto(e *Exec, snapshot *durable.Snapshot, overlay FileOverlay) error {
	e.Result.fileData.reset()
	e.Stats = ExecStats{}
	e.Workspace.tinTopKPlan = nil
	if err := e.Workspace.checkCanceled(); err != nil {
		return err
	}
	n, err := normalizeFileOptions(e.Options)
	if err != nil {
		return err
	}
	if snapshot == nil {
		return fmt.Errorf("query: FromFileOverlay was given a nil snapshot")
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
	if err := e.Workspace.checkCanceled(); err != nil {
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
	candidateMasks, plannerBytes, err := p.fileCandidateMasksBoundedWithStats(
		snapshot, &e.file.index, &e.Workspace, work.remaining()/2,
		e.Options.GrowWorkBudgetOnIndexDecline, e.Options.TableStats,
	)
	if err != nil {
		return result, stats, err
	}
	if err := e.Workspace.checkCanceled(); err != nil {
		return result, stats, err
	}
	if plannerBytes != 0 {
		if err := work.admit(
			"durable candidate-planner workspace",
			plannerBytes,
		); err != nil {
			return result, stats, err
		}
	}
	var skipFilter *durable.DataSkippingFilter
	if candidateMasks == nil && overlay == nil && rangeSource == nil &&
		!p.requiresSQLDomainScan() &&
		work.remaining() >= durable.DataSkippingFilterMemoryBytes {
		var enabled bool
		enabled, err = p.fileDataSkippingFilter(
			snapshot, &e.file.skipFilter, e.file.skipPredicates[:],
		)
		if err != nil {
			return result, stats, err
		}
		if enabled {
			if err := work.admit(
				"durable data-skipping workspace",
				durable.DataSkippingFilterMemoryBytes,
			); err != nil {
				return result, stats, err
			}
			skipFilter = &e.file.skipFilter
		}
	}
	n.memoryBytes = work.remaining()
	// A fileArena's controlled growth retains earlier generations while the
	// merge frontier still references them. Its cumulative capacity is less
	// than four times the logical bytes the frontier reports, so spilling at a
	// quarter of the unreserved account leaves room for that real backing
	// storage rather than treating logical row bytes as allocated capacity.
	n.mergeBytes = max(int64(1), n.memoryBytes/4)
	stats.IndexLookups = e.Workspace.storeIndexProbes
	stats.IndexBounded = candidateMasks != nil
	indexMetrics := e.file.index.Metrics()
	stats.IndexPostingPages = int(min(
		indexMetrics.PostingPages, uint64(^uint(0)>>1),
	))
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
	// Stream a fully covered bounded range in physical order when SQL
	// requires no other. The projected reader enforces result budgets.
	streamRange := rangeSource != nil && len(rangeSource.lower) > 0 && len(rangeSource.upper) > 0 &&
		rangeSource.predicatePath != "" && rangeSource.predicatePath == rangeSource.orderedPath &&
		!p.hasLimit && (len(p.order) == 0 || p.primaryOrdered(rangeSource)) && candidateMasks == nil
	if overlay == nil && candidateMasks != nil && len(p.joins) == 0 && len(p.marks) == 0 &&
		!p.requiresSQLDomainScan() && stats.CandidateRows <= fileSmallAggMaxRows {
		if handled, runErr := p.tryRunFileMasksProjected(e, snapshot, rangeSource, candidateMasks, n, &stats); handled {
			return e.Result, stats, runErr
		}
	}
	if overlay == nil && !p.grouped && !p.hasAggregate && len(p.joins) == 0 && len(p.marks) == 0 && !p.requiresSQLDomainScan() &&
		(streamRange || orderedLimit && p.limit <= fileSmallMaxRows || candidateMasks != nil && stats.CandidateRows <= fileSmallMaxRows) {
		if handled, runErr := p.runFileSmall(e, snapshot, rangeSource, candidateMasks, n, &stats, orderedLimit || streamRange); handled {
			return e.Result, stats, runErr
		}
	}
	if overlay == nil && (p.grouped || p.singleRow) && len(p.joins) == 0 && len(p.marks) == 0 &&
		!p.requiresSQLDomainScan() && candidateMasks != nil && stats.CandidateRows <= fileSmallAggMaxRows {
		if handled, runErr := p.runFileSmallAgg(e, snapshot, rangeSource, candidateMasks, n, &stats); handled {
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

	// Rows that fit in one batch leave nothing to overlap, and waking the
	// pool for them costs more than reducing them. If they reach the byte
	// bound first, they run as several batches.
	inline := stats.RowsTotal <= oneBatch ||
		overlay == nil && candidateMasks != nil && stats.CandidateRows <= oneBatch
	// A plan that needs only some paths reads them as columns. Every worker
	// then reads a span of the table's pages itself, so one worker needs no
	// goroutine beside the caller, and a small table no more than it has spans.
	var columns *tableaccess.Pushdown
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
	pool := e.file.poolFor(n.workers, inline, columns != nil)
	m.pool = pool
	// The ring is sized from the credit channel's capacity rather than from the
	// worker count, because the capacity is what the soundness argument is
	// actually about and the two are only equal by construction. See fileSlot.
	slotCount := 1
	if !inline {
		slotCount = fileSlotCount(cap(pool.credits))
	}
	slots := resize(e.file.slots, slotCount)
	e.file.slots = slots
	e.file.workers = resize(e.file.workers, n.workers)
	e.file.segments = resize(e.file.segments, n.workers)
	e.file.arenas = resize(e.file.arenas, n.workers)
	if columns != nil {
		e.file.spans = resize(e.file.spans, n.workers)
	}
	// The previous execution's group keys are views into the arenas, and the
	// index and frontier holding them are dropped here — before the arenas are
	// rewound and, more importantly, before any worker is woken to overwrite the
	// bytes those keys address. Doing it after would leave a live map whose keys
	// mutate underneath it: harmless today because clear neither hashes nor
	// compares, and a silent corruption the moment anything else touches the map
	// in that window.
	byKey := &e.file.groupIndex
	byKey.reset()
	clear(e.file.groupSet)
	m.groups = e.file.groupSet[:0]
	m.rows, m.rowRuns, m.groupRuns = e.file.rows[:0], e.file.rowRuns[:0], e.file.groupRuns[:0]
	// The arenas are rewound here, on the driver, before any worker is woken.
	// This is the point at which nothing can still be reading them: the previous
	// execution's Result copied every cell it kept into its own storage, and the
	// merge frontier it was built from has just been cleared.
	for i := range e.file.arenas {
		e.file.arenas[i].reset()
	}
	for i := range e.file.compact {
		e.file.compact[i].rewind()
	}
	// Each worker's evaluator is pointed at the one set of bindings the binder
	// produced, on this goroutine, before any worker is woken. That is the same
	// read-only/per-worker split bindScanWorkers performs for the heap filter
	// phase: the collected set and the Bloom filter are immutable after bind and
	// are shared, and everything a probe writes — its copy-out buffer, its
	// one-row columns, its tallies, its parked I/O error — lands in the
	// per-worker scratch installed here.
	//
	// A plan with no joins passes nil rather than the Workspace's retained
	// bindings. That is not tidiness: the pool parks its workers and their
	// Workspaces across executions by design, so an Exec reused for an unjoined
	// query after a joined one would otherwise leave every parked evaluator
	// still aliasing the previous execution's collected sets and Bloom filters,
	// pinning the inner table they were read from for the Exec's lifetime.
	var binds []joinBinding
	if len(p.joins) != 0 {
		binds = e.Workspace.joins
	}
	var marks []markBinding
	if len(p.marks) != 0 {
		marks = e.Workspace.marks
	}
	// Workers this execution won't use must not keep the last one's bindings.
	for worker := n.workers; worker < e.file.bound; worker++ {
		eval := &e.file.workers[:e.file.bound][worker].eval
		eval.setWork(nil)
		eval.bindTo(nil)
		eval.bindMarks(nil)
		eval.bindMatches(nil)
		eval.bindCorrelations(nil)
	}
	e.file.bound = n.workers
	for worker := range e.file.workers {
		e.file.workers[worker].heapWorkParent = work
		e.file.workers[worker].heapWorkTextReserved = 0
		e.file.workers[worker].cancel = e.Options.Cancel
		e.file.workers[worker].eval.setWork(work)
		e.file.workers[worker].eval.bindTo(binds)
		e.file.workers[worker].eval.bindMarks(marks)
		// Statement-global ==> queries, parsed against the driving and
		// inner generations before any worker woke. A plan without ==>
		// binds nil, so a reused Exec never leaks a previous execution.
		e.file.workers[worker].eval.bindMatches(e.Workspace.matchQueries)
		e.file.workers[worker].eval.bindCorrelations(e.Workspace.correlations)
	}
	if columns != nil && p.grouped && rangeSource == nil && skipFilter == nil &&
		((inline && (e.Options.Workers <= 1 || n.memoryBytes <= 0)) ||
			(p.where == nil && len(p.groupCols) == 1 && e.Options.MemoryBytes == 0 && snapshot.Len() <= hyperDefaultRadixThreshold)) {
		if res, fastStats, handled, fastErr := p.tryRunFastIntGroups(e, snapshot, columns, &e.file.columns, skipFilter, n, stats); handled {
			return res, fastStats, fastErr
		}
		if res, fastStats, handled, fastErr := p.tryRunFileAdaptiveIntGroups(e, snapshot, columns, &e.file.columns, skipFilter, n, stats); handled {
			return res, fastStats, fastErr
		}
	}
	if overlay == nil && columns != nil && p.singleRow && rangeSource == nil && n.workers == 1 {
		if skipFilter == nil {
			if res, fastStats, handled, fastErr := p.tryRunFileVecVMSum(e, snapshot, columns, &e.file.columns, n, stats); handled {
				return res, fastStats, fastErr
			}
		}
		if res, fastStats, handled, fastErr := p.tryRunFastColumnFilter(e, snapshot, columns, &e.file.columns, skipFilter, n, stats); handled {
			return res, fastStats, fastErr
		}
	}
	if inline && overlay == nil && columns != nil && !p.grouped && !p.hasAggregate &&
		len(p.order) == 1 && p.hasLimit && p.limit > 0 && p.limit <= 4096 &&
		rangeSource == nil && candidateMasks == nil && skipFilter == nil &&
		!p.requiresSQLDomainScan() && len(p.joins) == 0 && len(p.marks) == 0 && p.matchCount == 0 {
		if res, fastStats, handled, fastErr := p.tryRunFileVecTopK(e, snapshot, columns, &e.file.columns, n, stats); handled {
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
	var scan fileScanResult
	if inline && columns != nil {
		pool.scanSpans(m)
		scan = pool.scan.out
		pool.job = fileJob{}
	} else if inline {
		pool.scanRows(m.sink)
		scan = pool.scan.out
		pool.job = fileJob{}
	} else {
		// Partials arrive in completion order and must be consumed in sequence
		// order. The reorder buffer is the batch ring rather than a map keyed by
		// sequence: the credit protocol already bounds the number of in-flight
		// sequences to the ring's length, so a slot is always free when its
		// sequence arrives, and a fixed ring costs no hashing and no per-execution
		// map.
		//
		// The loop ends when the scanner has reported how many batches it published
		// and every one of them has been consumed. That is the same termination
		// condition closing the partials channel used to express, restated as a
		// count so the channel can outlive the execution — and it is what makes the
		// balance argument on filePool a fact about this loop rather than a hope:
		// every credit taken is released here, exactly once, before the loop can
		// decide it is finished. scanDone is read through a local the receive nils
		// out, so the arm stops being selectable once it has fired.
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
	}
	firstErr, rows, groups, accs, resultRows := m.err, m.rows, m.groups, m.accs, m.resultRows
	rowRuns, groupRuns := m.rowRuns, m.groupRuns
	stats.BufferedBytes = m.buffered
	// The frontier grew by append; handing its backing arrays back to
	// the Exec is what makes the next execution of the same shape find them
	// warm. The group frontier goes back here rather than in the grouped arm
	// below, because the error return between the two would otherwise leave
	// e.file.groupSet at a previous execution's length with this one's entries
	// past it — reachable through the retained capacity, never cleared by the
	// next execution's clear, and each pinning the arena storage of a group it
	// names, for the Exec's whole lifetime.
	e.file.rows, e.file.rowRuns, e.file.groupRuns = rows, rowRuns, groupRuns
	e.file.groupSet = groups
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
	firstErr = fileExecutionError(firstErr, scan.err)
	if firstErr == nil {
		firstErr = cancellationError(e.Options.Cancel)
	}
	if firstErr != nil {
		clear(rows)
		e.file.rows = rows[:0]
		byKey.reset()
		clear(groups)
		e.file.groupSet = groups[:0]
		return result, stats, firstErr
	}

	switch {
	case p.grouped:
		if len(groupRuns) != 0 {
			if len(groups) != 0 {
				run, spillErr := spills.writeGroups(groups)
				if spillErr != nil {
					return result, stats, spillErr
				}
				groupRuns = append(groupRuns, run)
			}
			groupRuns, err = spills.reduceGroupRuns(groupRuns)
			e.file.groupRuns = groupRuns
			if err != nil {
				return result, stats, err
			}
			merged, err := spills.readMergedGroups(
				p, &result, e.file.mergedGroups[:0], groupRuns, n.memoryBytes,
			)
			if err == nil {
				result, err = p.fileGroupResultInto(result, merged, &e.Workspace)
			}
			// Result owns the cells. Keep the frontier capacity without
			// pinning the decoded frames and numeric state until the next query.
			clear(merged)
			e.file.mergedGroups = merged[:0]
			return result, stats, err
		}
		// Unspilled, the frontier is already the group set, so materialization
		// sorts it where it stands rather than through a copy.
		result, err = p.fileGroupResultInto(result, groups, &e.Workspace)
		return result, stats, err
	case p.singleRow:
		if accs == nil {
			accs = resize(e.file.accs, len(p.columns))
			resetAggs(accs)
			e.file.accs = accs
		}
		resultRows := 1
		if p.hasLimit && p.limit == 0 {
			resultRows = 0
		}
		if err := prepareResult(&result, p, resultRows); err != nil {
			return result, stats, err
		}
		if resultRows != 0 {
			if err := p.fillAggregateCells(&result, 0, accs, nil, &e.Workspace); err != nil {
				return result, stats, err
			}
		}
		return result, stats, nil
	default:
		if len(rowRuns) != 0 {
			if len(rows) != 0 {
				run, spillErr := spills.writeRows(p, rows)
				if spillErr != nil {
					return result, stats, spillErr
				}
				rowRuns = append(rowRuns, run)
				clear(rows)
				rows = rows[:0]
			}
			rowRuns, err = spills.reduceRowRuns(p, rowRuns)
			e.file.rowRuns = rowRuns
			if err != nil {
				return result, stats, err
			}
			e.file.rows = rows[:0]
			err = spills.readMergedRows(p, &result, rowRuns, resultRows)
			return result, stats, err
		} else if len(p.order) != 0 {
			if limit := p.resultLimit(); limit >= 0 && limit < len(rows) {
				if top, handled := p.tryFileRowsVecTopK(rows, limit, &e.file); handled {
					clear(rows[len(top):])
					rows = top
				} else {
					top, topErr := topNFuncCancelable(rows, limit, e.Options.Cancel, p.compareFileRows)
					if topErr != nil {
						clear(rows)
						e.file.rows = rows[:0]
						return result, stats, topErr
					}
					clear(rows[len(top):])
					rows = top
				}
			} else {
				slices.SortStableFunc(rows, p.compareFileRows)
			}
		} else {
			if limit := p.resultLimit(); limit >= 0 && limit < len(rows) {
				top, topErr := topNFuncCancelable(rows, limit, e.Options.Cancel, compareFileOrdinal)
				if topErr != nil {
					clear(rows)
					e.file.rows = rows[:0]
					return result, stats, topErr
				}
				clear(rows[len(top):])
				rows = top
			} else {
				slices.SortFunc(rows, compareFileOrdinal)
			}
		}
		if limit := p.resultLimit(); limit >= 0 && len(rows) > limit {
			// Clearing before truncating, not after: the rows past the limit
			// are dropped here and the clear below only reaches the ones that
			// survive, so without this each of them would stay reachable
			// through the retained capacity and pin the arena generation its
			// scalars were packed into.
			clear(rows[limit:])
			rows = rows[:limit]
		}
		result, err = p.fileRowResultInto(result, rows, e.Options.Cancel)
		if err != nil {
			clear(rows)
			e.file.rows = rows[:0]
			return result, stats, err
		}
		// Every cell now owns its bytes inside the Result's arena, so the
		// frontier's detached scalars have no reader left. Keeping the header
		// array but clearing it retains the capacity that makes the next
		// execution allocation-free without pinning a whole result's worth of
		// copied document bytes between calls.
		clear(rows)
		e.file.rows = rows[:0]
		return result, stats, nil
	}
}
