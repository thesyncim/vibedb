package query

import (
	"fmt"
	"sync"
	"unsafe"

	"github.com/thesyncim/vibecodec/columnbatch"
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

// NamedSnapshot pairs a table name with its immutable heap snapshot for
// multi-table execution constructed directly via [store.Builder].
type NamedSnapshot struct {
	Name     string
	Snapshot store.Snapshot
}

type heapCatalog struct {
	db    store.DatabaseSnapshot
	named []NamedSnapshot
}

func (c heapCatalog) Table(name string) (store.Snapshot, bool) {
	if len(c.named) != 0 {
		for i := range c.named {
			if c.named[i].Name == name {
				return c.named[i].Snapshot, true
			}
		}
		return store.Snapshot{}, false
	}
	return c.db.Table(name)
}

// ValidatedRawSource holds one validated JSON document for synchronous point
// execution. The bytes are borrowed until RunInto returns.
type ValidatedRawSource struct {
	value []byte
}

// Bind replaces the borrowed validated document.
func (s *ValidatedRawSource) Bind(value []byte) {
	if s != nil {
		s.value = value
	}
}

// FromValidatedRaw names one JSON document already validated by its storage
// reader. source must remain alive and unchanged until execution returns.
func FromValidatedRaw(source *ValidatedRawSource) Source {
	return Source{kind: sourceValidatedRaw, payload: unsafe.Pointer(source)}
}

func (s Source) subquerySource(outer, collection string) (Source, error) {
	if collection == "" {
		// A FROM-less child still needs the incoming database source while it
		// resolves its own CTEs, derived relations, set leaves, or predicate
		// subqueries. Statement substitutes the synthetic unit row only for that
		// child's final scalar scan; replacing the source here destroys the
		// catalog before deeper physical reads can bind.
		return s, nil
	}
	switch s.kind {
	case sourceTableBatches:
		return s, nil
	case sourceDatabase:
		return Source{kind: sourceDatabase, catalog: s.catalog, name: collection}, nil
	case sourceFileDatabase:
		return FromFileDatabase(s.files, collection), nil
	case sourceHeapSnapshot, sourceFileSnapshot, sourceFileColumnar, sourceMultiFileColumnar, sourceSegment, sourceFileFiltered:
		if collection == outer {
			return s, nil
		}
	}
	return Source{}, fmt.Errorf(
		"query: subquery reads table %q beside %q, so both must come from one database snapshot; use FromDatabase or FromFileDatabase",
		collection, outer)
}

// FromSegment names an in-memory [store.Segment]. The Segment is not modified by
// execution, and projected result cells borrow its bytes.
func FromSegment(s *store.Segment) Source {
	return Source{kind: sourceSegment, payload: unsafe.Pointer(s)}
}

// WithFullTextSnapshot names the durable snapshot whose tin indexes a point
// source's ==> predicates parse against. Point sources ([FromSegment],
// [FromValidatedRaw]) hold the rows a primary-key read fetched but no index
// catalog; with this snapshot each ==> binds as it does over [FromFile] and
// rechecks every fetched row. Other sources are returned unchanged.
func (s Source) WithFullTextSnapshot(snapshot *durable.Snapshot) Source {
	if s.kind == sourceSegment || s.kind == sourceValidatedRaw {
		s.file = snapshot
	}
	return s
}

// BindPointFullTextOverlay names the transaction overlay for the next
// execution of a point source carrying [Source.WithFullTextSnapshot]. The
// staged rows' text is indexed beside the snapshot's tin index, so a search
// over rows a transaction wrote parses against their terms too. The binding
// applies to exactly one execution and is cleared when it returns.
func (e *Exec) BindPointFullTextOverlay(overlay FileOverlay) {
	e.pointOverlay = overlay
}

var sqlUnit struct {
	once    sync.Once
	segment store.Segment
}

// sourceIndependentSQLSource lazily builds the immutable one-row relation used
// only by a FROM-less SQL SELECT. Keeping it private preserves Source{} as an
// invalid caller value while letting the statement layer run its ordinary
// scalar plan over exactly one input row. Laziness keeps ordinary builder-only
// users from paying for an SQL-only Segment.
func sourceIndependentSQLSource() Source {
	sqlUnit.once.Do(func() {
		if _, err := sqlUnit.segment.Append([]byte("{}")); err != nil {
			panic("query: invalid internal SQL unit document: " + err.Error())
		}
	})
	return FromSegment(&sqlUnit.segment)
}

// source binds the private statement-owned columnar relation
// source. It is intentionally unexported: callers cannot provide the lifetime
// and ownership guarantees Statement establishes before returning this handle.
func (s *relationSpool) source() Source {
	return Source{kind: sourceRelationSpool, payload: unsafe.Pointer(s)}
}

// FromSnapshot names an immutable heap [store.Snapshot]. Declared exact
// indexes are bound from that snapshot's catalog at execution time, so a Query
// compiled before an online index creation can use the index as soon as it is
// Ready without being recompiled. Candidate predicates combine native
// stable-slot masks and only surviving rows are decoded, before exact
// predicate recheck and late projection, grouping, aggregation, ordering, and
// limiting.
func FromSnapshot(s store.Snapshot) Source {
	return Source{kind: sourceHeapSnapshot, heap: s}
}

// FromFile names a page-backed [durable.Snapshot]. The snapshot stays owned by
// the caller; execution reads it in bounded parallel batches under
// [Exec.Options] and copies every selected value into Result-owned storage, so
// result cells survive snapshot close and page eviction.
func FromFile(s *durable.Snapshot) Source {
	return Source{kind: sourceFileSnapshot, file: s}
}

// ColumnarSchema describes the ordered column names of a "VCSB" columnar
// durable table so query execution can push down column projections
// directly to ScanColumnarInto without probing the first leaf on every call.
type ColumnarSchema struct {
	Columns []string
	Types   []columnbatch.ColType
}

// TypeAt returns the declared ColType for column ordinal idx, or TypeDynamic
// if Types is not populated or idx is out of bounds.
func (s *ColumnarSchema) TypeAt(idx int) columnbatch.ColType {
	if s == nil || idx < 0 || idx >= len(s.Types) {
		return columnbatch.TypeDynamic
	}
	return s.Types[idx]
}

// IndexOf returns the 0-based column ordinal for name, or -1 if absent.
func (s *ColumnarSchema) IndexOf(name string) int {
	if s == nil {
		return -1
	}
	for i, c := range s.Columns {
		if c == name {
			return i
		}
	}
	return -1
}

// FromFileColumnar names a page-backed [durable.Snapshot] backed by "VCSB"
// on-disk columnar leaves along with its known column layout. schema may be nil,
// in which case execution discovers the schema from the first leaf.
func FromFileColumnar(s *durable.Snapshot, schema *ColumnarSchema) Source {
	return Source{kind: sourceFileColumnar, file: s, payload: unsafe.Pointer(schema)}
}

type multiFileColumnarPayload struct {
	snaps  []*durable.Snapshot
	schema *ColumnarSchema
}

// FromMultiFileColumnar names zero, one, or more page-backed [durable.Snapshot]
// partitions backed by "VCSB" columnar leaves along with their shared column
// layout. Execution prunes wide blocks via WSK1/VTT1 metadata, evaluates
// conjunctive predicates directly on compressed stripes, and late-materializes
// surviving rows in parallel across cores without JSON conversion.
func FromMultiFileColumnar(snaps []*durable.Snapshot, schema *ColumnarSchema) Source {
	p := &multiFileColumnarPayload{snaps: snaps, schema: schema}
	return Source{kind: sourceMultiFileColumnar, payload: unsafe.Pointer(p)}
}

// FileRangeSource is one reusable native ordered-primary scan bound. Its lower
// endpoint is inclusive unless configured as exclusive; its upper endpoint is
// always exclusive. A nil endpoint is unbounded. The bytes are borrowed rather
// than copied, so keep them alive and do not mutate them until execution returns.
//
// The holder keeps ordinary [Source] values compact: only the uncommon range
// source pays for two slice headers, while FromFile and every heap source retain
// their existing size and allocation behavior.
type FileRangeSource struct {
	orderedPath    string
	predicatePath  string
	lower          []byte
	upper          []byte
	lowerExclusive bool
	// keep, when set, drops keys outside the reader's ownership. A replica
	// that owns part of a table's placement reads its span through it.
	keep FileFilterSource
}

// NewFileRangeSource returns a holder bound to one native ordered-primary span.
func NewFileRangeSource(lower, upper []byte, lowerExclusive bool) FileRangeSource {
	return FileRangeSource{
		lower: lower, upper: upper, lowerExclusive: lowerExclusive,
	}
}

// Bind replaces the holder's borrowed bounds for reuse by another execution.
func (s *FileRangeSource) Bind(lower, upper []byte, lowerExclusive bool) {
	if s != nil {
		s.lower, s.upper, s.lowerExclusive = lower, upper, lowerExclusive
		s.orderedPath = ""
		s.predicatePath = ""
		s.keep = FileFilterSource{}
	}
}

// BindKeyFilter restricts the span to the keys filter keeps. Bind clears it.
func (s *FileRangeSource) BindKeyFilter(filter FileKeyFilter) {
	if s != nil {
		s.keep = FileFilterSource{filter: filter}
	}
}

// kept reports whether key survives the span's key filter.
func (s *FileRangeSource) kept(key []byte) bool {
	return s == nil || s.keep.filter == nil || s.keep.filter.Keep(key)
}

// BindPrimaryOrder certifies that the snapshot's native keys encode this unique
// document path (an RFC 6901 pointer) in the query scalar's ascending order.
// Callers must own that schema invariant; arbitrary durable tables need not store matching keys.
// Bind clears the certificate before every reuse.
func (s *FileRangeSource) BindPrimaryOrder(path string) {
	if s != nil {
		s.orderedPath = path
	}
}

// BindPrimaryPredicate certifies that the complete compiled predicate is the
// conjunction represented by this source's native bounds on path. The query
// executor may therefore omit a redundant row-by-row predicate evaluation.
// Callers must own both that predicate proof and the primary-key schema
// invariant; Bind clears the certificate before every reuse.
func (s *FileRangeSource) BindPrimaryPredicate(path string) {
	if s != nil {
		s.predicatePath = path
	}
}

// FromFileRange names a page-backed snapshot restricted to one native ordered-
// primary span. The complete compiled predicate remains authoritative after the
// seek unless the caller also supplies [FileRangeSource.BindPrimaryPredicate]'s
// explicit coverage certificate. rangeSource must remain alive and unchanged
// until execution returns.
func FromFileRange(s *durable.Snapshot, rangeSource *FileRangeSource) Source {
	return Source{
		kind: sourceFileRange, file: s, payload: unsafe.Pointer(rangeSource),
	}
}

// FileOverlay is the bounded staged-write layer over a durable snapshot.
//
// Lookup is called once for each row in the base snapshot. shadowed reports
// whether the overlay owns the key; present then distinguishes a replacement
// from a delete. RangePresent visits every present staged document. A scan
// leaves out the shadowed base rows and delivers these after the others, so a
// replacement is considered exactly once, also when a list of candidates left
// out its base row. LenDelta is the signed difference between overlay-visible
// and base rows.
//
// Implementations may lend key and value bytes only for the duration of each
// call. Query execution copies every admitted document into its bounded batch
// storage before returning to the overlay.
type FileOverlay interface {
	Lookup(key []byte) (value []byte, present, shadowed bool)
	RangePresent(visit func(key, value []byte) error) error
	LenDelta() int64
}

// FileOverlaySource binds a reusable overlay implementation to Sources. Its
// zero value is unbound. Keep it alive and unchanged until query execution
// returns.
//
// The holder exists so Source can retain one pointer rather than one interface:
// that preserves the size and allocation cost of every non-overlay Source.
type FileOverlaySource struct {
	overlay FileOverlay
}

// NewFileOverlaySource returns a holder bound to overlay.
func NewFileOverlaySource(overlay FileOverlay) FileOverlaySource {
	return FileOverlaySource{overlay: overlay}
}

// Bind replaces the holder's overlay. Binding nil makes it invalid until a
// non-nil overlay is installed.
func (s *FileOverlaySource) Bind(overlay FileOverlay) {
	if s != nil {
		s.overlay = overlay
	}
}

// FromFileOverlay names one page-backed snapshot plus a bounded staged-write
// layer. The durable executor merges them in one pass: writes hide their base
// row, and the rows they stored follow the others.
// Persistent candidate masks remain useful: shadowed base candidates are
// suppressed and every present staged document is exact-evaluated separately,
// preserving O(base candidates + staged writes) work without trusting a
// base-only posting as the final answer. Covering shortcuts are bypassed because
// their aggregates describe the base generation alone.
//
// The snapshot and overlay stay owned by the caller and must remain valid until
// execution returns. A nil overlay is rejected; callers with no writes use
// [FromFile], which retains the ordinary durable fast path unchanged.
func FromFileOverlay(s *durable.Snapshot, overlay *FileOverlaySource) Source {
	return Source{
		kind: sourceFileOverlay, file: s,
		payload: unsafe.Pointer(overlay),
	}
}

// FromDatabase names table as the driving side of a query executed
// against catalog, a [store.DatabaseSnapshot] capturing every table at one
// instant. Execution over the driving table is exactly [FromSnapshot]'s;
// what the catalog adds is the ability to resolve a join clause's inner
// table at that same instant.
//
// This is the heap Source a query with a join accepts. The durable counterpart
// is [FromFileDatabase]. Requiring one of those catalog snapshots is the reason
// snapshot skew across a join is not expressible rather than merely
// discouraged. Two separately taken snapshots can disagree — one table
// observed before a commit and another after it — and a join resolving
// references against a state its driving side never saw would return rows that
// were never simultaneously true. Taking the catalog and the driving name
// together makes the consistent cut the only thing there is to pass.
//
// A query with no join is unaffected and may use whichever Source is
// convenient.
func FromDatabase(catalog store.DatabaseSnapshot, collection string) Source {
	return Source{kind: sourceDatabase, catalog: heapCatalog{db: catalog}, name: collection}
}

// FromNamedSnapshots names table as the driving side of a query executed
// against a caller-assembled set of immutable heap snapshots (for example,
// materialized in bulk via [store.NewBuilder]).
func FromNamedSnapshots(snapshots []NamedSnapshot, collection string) Source {
	return Source{kind: sourceDatabase, catalog: heapCatalog{named: snapshots}, name: collection}
}

// FromFileDatabase names table as the driving side of a query executed
// against catalog, a [durable.DatabaseSnapshot] capturing every collection in a
// durable database at one instant. It is [FromDatabase] for the persistent
// backend: execution over the driving table is exactly [FromFile]'s, and
// what the catalog adds is the ability to resolve a join clause's inner
// table at that same instant.
//
// It is the only durable Source a query with a join accepts, for the reason
// [FromDatabase] gives — two separately taken durable snapshots can disagree,
// and a join resolving references against a state its driving side never saw
// would return rows that were never simultaneously true. Taking the catalog and
// the driving name together makes the consistent cut the only thing there is to
// pass.
//
// The caller owns the catalog and must close it; every result cell is copied
// into Result-owned storage before execution returns, exactly as [FromFile]'s
// are, so a Result outlives the snapshots it was read from.
func FromFileDatabase(catalog durable.DatabaseSnapshot, collection string) Source {
	return Source{kind: sourceFileDatabase, files: catalog, name: collection}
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
	switch src.kind {
	case sourceSegment:
		docs := (*store.Segment)(src.payload)
		if docs == nil {
			return fmt.Errorf("query: FromSegment was given a nil Segment")
		}
		if err := p.rejectJoins("FromSegment"); err != nil {
			return err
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
		if err := p.rejectJoins("FromValidatedRaw"); err != nil {
			return err
		}
		return p.runValidatedRawInto(e, raw.value)
	case sourceRelationSpool:
		spool := (*relationSpool)(src.payload)
		if spool == nil {
			return fmt.Errorf("query: relation spool source is nil")
		}
		if err := p.rejectJoins("relation spool"); err != nil {
			return err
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
		if err := p.rejectJoins("FromTableBatches"); err != nil {
			return err
		}
		e.Stats = ExecStats{}
		return p.runTableBatchesInto(&e.Result, *(*[]TableBatch)(src.payload), tb, &e.Workspace)
	case sourceHeapSnapshot:
		if err := p.rejectJoins("FromSnapshot"); err != nil {
			return err
		}
		e.Stats = ExecStats{}
		return p.runSnapshotInto(e, src.heap, heapCatalog{})
	case sourceFileSnapshot:
		if err := p.rejectJoins("FromFile"); err != nil {
			return err
		}
		return p.runFileInto(e, src.file, durable.DatabaseSnapshot{}, nil)
	case sourceFileColumnar:
		if err := p.rejectJoins("FromFileColumnar"); err != nil {
			return err
		}
		schema := (*ColumnarSchema)(src.payload)
		return p.runFileColumnarSourceInto(e, src.file, schema)
	case sourceMultiFileColumnar:
		if err := p.rejectJoins("FromMultiFileColumnar"); err != nil {
			return err
		}
		mp := (*multiFileColumnarPayload)(src.payload)
		if mp == nil {
			return fmt.Errorf("query: FromMultiFileColumnar was given a nil payload")
		}
		return p.runMultiFileColumnarSourceInto(e, mp.snaps, mp.schema)
	case sourceFileRange:
		if err := p.rejectJoins("FromFileRange"); err != nil {
			return err
		}
		if src.payload == nil {
			return fmt.Errorf("query: FromFileRange was given a nil range source")
		}
		rangeSource := (*FileRangeSource)(src.payload)
		if len(rangeSource.lower) == 0 && len(rangeSource.upper) == 0 {
			return fmt.Errorf("query: FromFileRange requires at least one bound")
		}
		return p.runFileInto(
			e, src.file, durable.DatabaseSnapshot{}, rangeSource,
		)
	case sourceFileFiltered:
		if err := p.rejectJoins("FromFileFiltered"); err != nil {
			return err
		}
		filter := (*FileFilterSource)(src.payload)
		if filter == nil || filter.filter == nil {
			return fmt.Errorf("query: FromFileFiltered was given a nil filter")
		}
		return p.runFileOverlayInto(e, src.file, filter)
	case sourceFileOverlay:
		if err := p.rejectJoins("FromFileOverlay"); err != nil {
			return err
		}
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
	if len(p.joins) == 0 {
		return fmt.Errorf(
			"query: this query has a correlated subquery over table %q, so both sides must come from one "+
				"database snapshot; build the Source with FromDatabase or FromFileDatabase instead of %s",
			p.marks[0].collection, constructor,
		)
	}
	return fmt.Errorf(
		"query: this query joins table %q, so both sides must come from one "+
			"database snapshot; build the Source with FromDatabase or "+
			"FromFileDatabase instead of %s",
		p.joins[0].collection, constructor)
}

// FileKeyFilter restricts physical visibility before SQL evaluation. The
// filter must remain immutable while an execution uses it, including workers.
type FileKeyFilter interface {
	Keep([]byte) bool
}

// FileFilterSource owns the reusable adapter for a filtered durable source.
// Filtering preserves persistent candidate indexes, but bypasses base-only
// covering/count shortcuts. Stats.RowsTotal reports the physical base count.
type FileFilterSource struct{ filter FileKeyFilter }

func NewFileFilterSource(filter FileKeyFilter) FileFilterSource {
	return FileFilterSource{filter: filter}
}

func FromFileFiltered(snapshot *durable.Snapshot, filter *FileFilterSource) Source {
	return newFilePayloadSource(sourceFileFiltered, snapshot, filter)
}

// Reuse the existing bounded candidate/batch executor's deletion mechanism.
// There are no staged rows, and cardinality metadata remains a physical bound;
// COUNT and other SQL aggregates are computed from the filtered batches.
func (filter *FileFilterSource) Lookup(key []byte) ([]byte, bool, bool) {
	return nil, false, !filter.filter.Keep(key)
}
func (*FileFilterSource) RangePresent(func(key, value []byte) error) error { return nil }
func (*FileFilterSource) LenDelta() int64                                  { return 0 }
