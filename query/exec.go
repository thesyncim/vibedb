package query

import (
	"fmt"
	"unsafe"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// A sourceKind discriminates the table a Source names. The invalid state
// is deliberately the zero value, so a Source that was declared but never
// constructed is rejected by RunInto instead of silently executing over an
// empty Segment and returning a plausible, wrong, empty result.
type sourceKind uint8

const (
	sourceInvalid sourceKind = iota
	sourceSegment
	sourceValidatedRaw
	sourceHeapSnapshot
	sourceFileSnapshot
	sourceFileRange
	sourceFileOverlay
	sourceDatabase
	sourceFileDatabase
	sourceRelationSpool
	sourceFileFiltered
	sourceFileColumnar
	sourceMultiFileColumnar
	sourceTableBatches
)

// A Source is the table a compiled query runs over. Construct one with
// exactly one of [FromSegment], [FromSnapshot], [FromFile], [FromFileRange],
// [FromValidatedRaw], [FromFileOverlay], [FromDatabase],
// or [FromFileDatabase]; the zero Source names nothing and every execution
// rejects it.
//
// Source is a concrete discriminated struct rather than an interface. A
// Segment, a heap snapshot, a durable snapshot, an overlay, and a coherent
// multi-table snapshot expose materially different operations and
// lifetimes; an interface would not remove their dispatch. Keeping the handle
// concrete also preserves [Query.RunInto]'s warmed allocation-free boundary
// without relying on whether a particular snapshot value can be boxed without
// escaping.
type Source struct {
	kind sourceKind
	// payload is a *[]TableBatch for sourceTableBatches, which only the root of
	// a join reads, a *store.Segment for sourceSegment, a *ValidatedRawSource for
	// sourceValidatedRaw, a *FileRangeSource for sourceFileRange, and a
	// *FileOverlaySource for sourceFileOverlay. Those variants are
	// disjoint, so one GC-visible pointer keeps Source the same size it had
	// before overlay support; adding an interface field here made every
	// ordinary database/sql query retain 16 extra bytes even though it never
	// used an overlay.
	payload sourcePayload
	heap    store.Snapshot
	file    *durable.Snapshot
	catalog heapCatalog
	files   durable.DatabaseSnapshot
	name    string
}

type sourcePayload = unsafe.Pointer

func newPayloadSource[T any](kind sourceKind, p *T) Source {
	return Source{kind: kind, payload: unsafe.Pointer(p)}
}

func newFilePayloadSource[T any](kind sourceKind, file *durable.Snapshot, p *T) Source {
	return Source{kind: kind, file: file, payload: unsafe.Pointer(p)}
}

// An Exec is the caller-owned storage one execution stream runs against: the
// destination Result, the transient Workspace, the bounded execution Options,
// and the Stats only backends that measure physical work write. The zero Exec
// is ready to use.
//
// An Exec is single-consumer, exactly like the Result and Workspace it
// contains. It holds the high-water buffers that make a warmed [Query.RunInto]
// allocation-free, so two goroutines sharing one Exec would interleave writes
// into a single set of column, posting, group, and result buffers. A compiled
// Query stays safe for concurrent execution; give each goroutine its own Exec.
//
// Result cells produced from a Segment or a heap snapshot borrow that
// table and this Exec's Workspace, and stay valid until the table is
// modified or the next RunInto reuses this Exec. Cells produced from a durable
// snapshot are copied into Result-owned storage instead, because the page
// frames they were read from may be evicted as soon as the snapshot is closed.
type Exec struct {
	// Result is the execution destination. RunInto overwrites it while keeping
	// its column and cell capacity.
	Result Result
	// Workspace is the transient scan, predicate, grouping, and ordering
	// storage for every backend, including the durable backend's index
	// planning. Retaining it across calls is what makes the steady state
	// allocation-free.
	Workspace Workspace
	// Options tune bounded execution. Workers and MemoryBytes apply to every
	// backend: durable execution uses MemoryBytes as its batch/merge frontier,
	// while Segment and heap-snapshot execution admit their row-proportional
	// columns, selections, ordering/grouping state, decoded text, and join
	// memberships against it before growth. The durable frontier is a target,
	// not a total resident-capacity quota over fixed worker/ring storage;
	// data-dependent planner, join, and containment additions still fail
	// admission explicitly. BatchRows, BatchBytes, SpillDirectory, and
	// SpillBytes are durable-only; result, aggregate, and fan-out pair limits
	// apply wherever their corresponding operation runs.
	Options ExecOptions
	// Stats reports the physical work the last execution performed. Only
	// backends that measure a field write it, and every execution resets the
	// whole struct first, so a previous durable execution's numbers can never be
	// read back as if they described a Segment scan — and the join fields a heap
	// execution does write describe that execution alone.
	Stats ExecStats

	// file is the durable backend's persistent-index planning storage. It is
	// unexported because it has no caller-serviceable parts: unlike Options it
	// is not configuration, and unlike Result it is not output. Folding it in
	// here is what lets the durable entry point drop the separate workspace
	// handle its options used to carry, and it shares the general Workspace for
	// candidate planning rather than nesting a second copy of one.
	file fileWorkspace

	// columns is the reusable state of StreamColumns.
	columns columnStream

	// colScratch retains high-cardinality document column-plan scratch buffers
	// on this Exec so sharedPlanCache keeps <= colPlanKeepBytes per statement
	// while warmed executions reuse capacity at 0 allocs/op.
	colScratch *colExecScratch

	// pointOverlay is the transaction overlay a point source's ==> slots
	// parse against beside the snapshot, for one execution only.
	pointOverlay FileOverlay

	// pointMatchesBound reports that this execution bound its ==> slots for
	// a primary-key point source against the table's durable snapshot.
	pointMatchesBound  bool
	deferDistinctOrder bool
}

// Release drops every buffer e retains, returning it to its zero state.
// Reusing a warm Exec normally gives better throughput, since the retained
// high-water capacity is exactly what makes a steady-state execution
// allocation-free; Release is for after one unusually large execution whose
// working set should not stay pinned for the rest of e's lifetime. It also
// drops the document bytes and decoded text the last Result borrowed, letting
// the table those views point into be collected.
func (e *Exec) Release() {
	if e == nil {
		return
	}
	e.Result.Release()
	e.Workspace.Release()
	e.file.release()
	e.columns = columnStream{}
	if e.colScratch != nil {
		e.colScratch.release()
		e.colScratch = nil
	}
	e.Stats = ExecStats{}
}

// Run executes q over src and returns the column-oriented result, compiling q
// on first use. It owns the transient storage for the call, which makes it the
// form to reach for when a query runs once; [Query.RunInto] is the form for a
// hot loop and the only one that reports [ExecStats]. Run does not modify src
// and may be called concurrently on one compiled Query, each call using its
// own execution state.
func (q *Query) Run(src Source) (Result, error) {
	var e Exec
	err := q.RunInto(&e, src)
	// A durable execution parks a scanner and one worker per configured worker
	// in the Exec, so that a hot loop through RunInto starts none. Run has no
	// second call to amortize them against and no Release to retire them with —
	// it returns the Result and drops the Exec — so it retires them itself.
	// Leaving that to the cleanup registered against an abandoned Exec would
	// make a loop of one-shot queries accumulate parked goroutines until a
	// table it does not allocate enough to provoke. The Result is
	// unaffected: a durable execution's cells own their bytes.
	e.file.stopPool()
	return e.Result, err
}

// RunInto executes q into e's caller-owned storage. After one warm-up, an
// execution over a Segment or a heap snapshot whose row count, posting
// frontier, decoded text, and group count fit e's retained high-water marks
// allocates no heap memory at all — stable ordering, grouping, containment
// indexing, typed aggregates, and escaped-string decoding included. Use
// [Cell.AppendJSON] with a retained destination to consume computed aggregates
// without allocating either. Exact decimal aggregate state and encodings share
// the whole-execution [ExecOptions.AggregateBytes] budget.
//
// RunInto overwrites e.Result and e.Stats and leaves e.Options alone. It
// rejects the zero Source, which names no table at all: a query that
// forgets its source must fail rather than report an empty result.
func (q *Query) RunInto(e *Exec, src Source) (err error) {
	if e != nil {
		e.Result.borrow(src)
	}
	return q.runInto(e, src, nil, nil)
}

// runIntoCorrelations is the private APPLY execution boundary. values is one
// immutable tuple for this synchronous call; the public builder path always
// passes nil and therefore cannot manufacture correlation state.
func (q *Query) runIntoCorrelations(
	e *Exec,
	src Source,
	values []scalar,
) error {
	return q.runInto(e, src, values, nil)
}

func (q *Query) runIntoTableBatches(
	e *Exec,
	src Source,
	tb *tableBatchPlan,
	values []scalar,
) error {
	return q.runIntoWithTableBatch(e, src, values, nil, tb)
}

func (q *Query) runInto(e *Exec, src Source, correlations []scalar, pages *AggregatePages) error {
	return q.runIntoWithTableBatch(e, src, correlations, pages, nil)
}

var singleTableSourceNames = [...]string{
	sourceSegment:           "FromSegment",
	sourceValidatedRaw:      "FromValidatedRaw",
	sourceHeapSnapshot:      "FromSnapshot",
	sourceFileSnapshot:      "FromFile",
	sourceFileRange:         "FromFileRange",
	sourceFileOverlay:       "FromFileOverlay",
	sourceRelationSpool:     "relation spool",
	sourceFileFiltered:      "FromFileFiltered",
	sourceFileColumnar:      "FromFileColumnar",
	sourceMultiFileColumnar: "FromMultiFileColumnar",
	sourceTableBatches:      "FromTableBatches",
}

func (q *Query) runIntoWithTableBatch(e *Exec, src Source, correlations []scalar, pages *AggregatePages, tb *tableBatchPlan) (err error) {
	if e == nil {
		return fmt.Errorf("query: RunInto requires a non-nil Exec")
	}
	// Invalidate the previous logical result immediately. If any later phase
	// fails, abortResult clears its borrowed cell references while preserving
	// capacity for reuse; callers can never mistake an earlier success for the
	// result of this failed execution.
	e.Result.RowCount = 0
	e.Stats = ExecStats{}
	defer func() {
		// Candidate planning retains only reusable scratch. Unbind its borrowed
		// durable snapshot at the call boundary so a warm Exec never keeps a
		// closed table graph alive between executions.
		e.file.index.Reset(nil)
		if err != nil {
			e.Result.abortResult()
			// Any failed bind or execution can leave earlier clauses fully
			// bound, not only cancellation. Drop every borrowed inner snapshot
			// and worker evaluator binding now so a warm Exec never pins a
			// closed table graph until its next successful run. Retained
			// owned capacity remains warm.
			e.Workspace.clearBorrowedViews()
			e.Workspace.resetJoinBindings()
			e.Workspace.resetMarkBindings()
			e.file.abort()
		}
	}()
	e.Workspace.clearBorrowedViews()
	for i := range e.file.workers {
		e.file.workers[i].clearBorrowedViews()
	}
	e.Workspace.cancel = e.Options.Cancel
	e.bindNodeMemory()
	if err := e.Workspace.cancel.err(); err != nil {
		return err
	}
	e.Workspace.resetJoinBindings()
	e.Workspace.resetMarkBindings()
	p, err := q.compiled()
	if err != nil {
		return err
	}
	if len(correlations) != p.correlationSlots {
		return fmt.Errorf(
			"query: compiled plan requires %d correlation slot(s), got %d",
			p.correlationSlots, len(correlations),
		)
	}
	if err := e.Workspace.bindCorrelations(correlations); err != nil {
		return err
	}
	resultRows, resultBytes, limitErr := normalizeResultBudget(e.Options)
	if limitErr != nil {
		return limitErr
	}
	e.Result.beginResultBudget(resultRows, resultBytes)
	if p.hasAggregate {
		aggregateBytes, limitErr := normalizeAggregateBytes(e.Options)
		if limitErr != nil {
			return limitErr
		}
		if pages == nil || pages.accs == nil {
			e.Workspace.aggregateBudget.begin(aggregateBytes)
		}
		e.Workspace.aggregateOut = e.Workspace.aggregateOut[:0]
	}
	e.Workspace.heapWorkParent = nil
	switch src.kind {
	case sourceSegment, sourceValidatedRaw, sourceHeapSnapshot, sourceDatabase, sourceRelationSpool, sourceTableBatches:
		memoryBytes, limitErr := normalizeHeapMemoryBytes(e.Options)
		if limitErr != nil {
			return limitErr
		}
		e.Workspace.heapWorkBudget.begin(memoryBytes)
	default:
		e.Workspace.heapWorkBudget.disable()
	}
	e.Workspace.eval.setWork(e.Workspace.activeHeapWorkBudget())
	e.Workspace.clearColumnarGroupOrdered()
	if err := e.Workspace.buildCorrelationNeedles(); err != nil {
		return err
	}
	e.pointMatchesBound = false
	overlay := e.pointOverlay
	e.pointOverlay = nil
	if (src.kind == sourceSegment || src.kind == sourceValidatedRaw) && p.matchCount > 0 && src.file != nil {
		// Parse against the table's tin builds for statistics and SCORE(),
		// but never prune candidates: the router speaks durable slots, not
		// the fetched rows' positions. Every fetched row is rechecked.
		var err error
		if overlay != nil {
			err = p.bindFileOverlayMatches(&e.Workspace, src.file, overlay)
		} else {
			err = p.bindFileMatches(&e.Workspace, src.file, durable.DatabaseSnapshot{})
		}
		if err != nil {
			return err
		}
		e.Workspace.matchTinRouter = nil
		e.pointMatchesBound = true
	}
	if int(src.kind) < len(singleTableSourceNames) {
		if name := singleTableSourceNames[src.kind]; name != "" {
			if err := p.rejectJoins(name); err != nil {
				return err
			}
		}
	}
	switch src.kind {
	case sourceSegment:
		docs := (*store.Segment)(src.payload)
		if docs == nil {
			return fmt.Errorf("query: FromSegment was given a nil Segment")
		}
		e.Stats = ExecStats{}
		if pages != nil {
			return pages.reduce(p, docs, e)
		}
		return p.runSegmentInto(&e.Result, docs, &e.Workspace, e.Options.Workers, e.pointMatchesBound)
	case sourceValidatedRaw:
		raw := (*ValidatedRawSource)(src.payload)
		if raw == nil || len(raw.value) == 0 {
			return fmt.Errorf("query: FromValidatedRaw was given an empty source")
		}
		return p.runValidatedRawInto(e, raw.value)
	case sourceRelationSpool:
		spool := (*relationSpool)(src.payload)
		if spool == nil {
			return fmt.Errorf("query: relation spool source is nil")
		}
		e.Stats = ExecStats{}
		e.Workspace.joinPairBudget.configure(-1) // the relation has its own limit
		err := p.runRelationInto(&e.Result, spool, &e.Workspace)
		if err == nil {
			e.Stats.JoinBuilds += spool.joinStats.builds
			e.Stats.JoinBuildRows += spool.joinStats.buildRows
			e.Stats.JoinPairs += spool.joinStats.pairs
			e.Stats.JoinLookups += spool.joinStats.lookups
			e.Stats.JoinProbes += spool.joinStats.probes
		}
		return err
	case sourceTableBatches:
		if tb == nil {
			return errTableBatch
		}
		e.Stats = ExecStats{}
		return p.runTableBatchesInto(&e.Result, *(*[]TableBatch)(src.payload), tb, &e.Workspace)
	case sourceHeapSnapshot:
		e.Stats = ExecStats{}
		return p.runSnapshotInto(e, src.heap, heapCatalog{})
	case sourceFileSnapshot:
		return p.runFileInto(e, src.file, durable.DatabaseSnapshot{}, nil)
	case sourceFileColumnar:
		schema := (*ColumnarSchema)(src.payload)
		return p.runFileColumnarSourceInto(e, src.file, schema)
	case sourceMultiFileColumnar:
		mp := (*multiFileColumnarPayload)(src.payload)
		if mp == nil {
			return fmt.Errorf("query: FromMultiFileColumnar was given a nil payload")
		}
		return p.runMultiFileColumnarSourceInto(e, mp.snaps, mp.schema)
	case sourceFileRange:
		if src.payload == nil {
			return fmt.Errorf("query: FromFileRange was given a nil range source")
		}
		rangeSource := (*FileRangeSource)(src.payload)
		if len(rangeSource.lower) == 0 && len(rangeSource.upper) == 0 {
			return fmt.Errorf("query: FromFileRange requires at least one bound")
		}
		return p.runFileInto(e, src.file, durable.DatabaseSnapshot{}, rangeSource)
	case sourceFileFiltered:
		filter := (*FileFilterSource)(src.payload)
		if filter == nil || filter.filter == nil {
			return fmt.Errorf("query: FromFileFiltered was given a nil filter")
		}
		return p.runFileOverlayInto(e, src.file, filter)
	case sourceFileOverlay:
		var overlay FileOverlay
		if src.payload != nil {
			overlay = (*FileOverlaySource)(src.payload).overlay
		}
		return p.runFileOverlayInto(e, src.file, overlay)
	case sourceFileDatabase:
		driving, ok := src.files.Table(src.name)
		if !ok {
			return fmt.Errorf(
				"query: FromFileDatabase names table %q, which the database snapshot does not hold",
				src.name)
		}
		if driving == nil {
			return p.runEmptyFileDatabaseInto(e, src.files)
		}
		return p.runFileInto(e, driving, src.files, nil)
	case sourceDatabase:
		driving, ok := src.catalog.Table(src.name)
		if !ok {
			return fmt.Errorf(
				"query: FromDatabase names table %q, which the database snapshot does not hold",
				src.name)
		}
		e.Stats = ExecStats{}
		return p.runSnapshotInto(e, driving, src.catalog)
	default:
		return fmt.Errorf(
			"query: the zero Source names no table; " +
				"build one with FromSegment, FromSnapshot, FromFile, FromFileRange, FromFileOverlay, " +
				"FromDatabase, or FromFileDatabase",
		)
	}
}

// runEmptyFileDatabaseInto executes a cataloged durable table whose
// representation is nil because no durable file has ever been allocated for
// it. This state is distinct from an absent table: the source dispatch
// above proves the driving name is present, and this method proves every join
// dependency is present before taking the zero-row path.
//
// No join side is read because an empty driving relation cannot produce a pair
// or invoke a membership leaf. The ordinary heap zero-snapshot reducer remains
// authoritative for aggregate-over-empty and projection schema semantics.
func (p *plan) runEmptyFileDatabaseInto(
	e *Exec,
	catalog durable.DatabaseSnapshot,
) error {
	e.Result.fileData.reset()
	e.Result.unpinVCSDCols()
	e.Stats = ExecStats{}
	if err := e.Workspace.cancel.err(); err != nil {
		return err
	}
	if err := p.rejectTinMatch("a durable snapshot"); err != nil {
		return err
	}
	n, err := normalizeFileOptions(e.Options)
	if err != nil {
		return err
	}
	for i := range p.joins {
		if _, ok := catalog.Table(p.joins[i].collection); !ok {
			return fmt.Errorf(
				"query: join: table %q is not in the database snapshot",
				p.joins[i].collection,
			)
		}
	}
	if err := p.validateFileMarkDependencies(catalog); err != nil {
		return err
	}
	e.Workspace.joinPairBudget.configure(-1)
	for len(e.Workspace.joins) < len(p.joins) {
		e.Workspace.joins = append(e.Workspace.joins, joinBinding{})
	}
	e.Workspace.eval.bindTo(e.Workspace.joins[:len(p.joins)])
	e.Workspace.eval.bindMarks(nil)
	e.Stats = ExecStats{Workers: n.workers}
	err = p.runSnapshotRows(
		&e.Result, store.Snapshot{}, heapCatalog{},
		&e.Workspace, n.workers,
	)
	e.Workspace.collectJoinStats(p, &e.Stats)
	return err
}

// rejectJoins refuses a join plan on a Source that names one table. There
// is no catalog behind such a Source to resolve the inner table from, and
// resolving it from a second, independently taken snapshot is precisely the
// skew a join must not be able to express — so this is a hard rejection rather
// than a fallback that would quietly answer a different question.
func (p *plan) rejectJoins(constructor string) error {
	if len(p.joins) == 0 && len(p.marks) == 0 {
		return nil
	}
	reason, table := "joins table", ""
	if len(p.joins) == 0 {
		reason, table = "has a correlated subquery over table", p.marks[0].collection
	} else {
		table = p.joins[0].collection
	}
	return fmt.Errorf(
		"query: this query %s %q, so both sides must come from one "+
			"database snapshot; build the Source with FromDatabase or "+
			"FromFileDatabase instead of %s",
		reason, table, constructor)
}
