package query

import (
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/cores"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// ExecOptions controls execution resource bounds. The zero value selects one
// worker per GOMAXPROCS, the default batch, memory, result, exact-aggregate,
// spill, and join budgets, so a caller who does not care never has to fill it
// in. MemoryBytes applies to every source: it is the durable batch/merge target
// and the admission limit for heap/Segment row-proportional work, decoded text,
// grouping, join memberships, and durable index planning. IntermediateBytes
// is one statement-wide account for relation-valued child plans. BatchRows,
// BatchBytes apply only to durable scans. SpillDirectory and SpillBytes
// also cover paged sorts and grouped aggregates.
//
// For durable sources MemoryBytes is deliberately a batch/merge target, not a
// total resident-capacity ceiling: fixed worker/ring minima and one document
// bounded by the table's MaxDocumentBytes schema may exceed it. Optional
// index planning, join membership, and containment tapes are data-dependent
// additions and still use fail-closed admission. MemoryBytes is separate from
// the returned Result; ResultRows and ResultBytes independently bound
// materialized output for every source.
// SequenceProvider evaluates PostgreSQL sequence functions (nextval, currval,
// setval, lastval) against the caller's catalog and session state.
type SequenceProvider interface {
	NextVal(name string) (int64, error)
	CurrVal(name string) (int64, error)
	SetVal(name string, value int64, isCalled bool) (int64, error)
	LastVal() (int64, error)
}

// CatalogFuncProvider resolves PostgreSQL session and catalog introspection
// scalar functions (current_database, current_user, session_user,
// current_schema, pg_get_serial_sequence, pg_get_indexdef,
// pg_get_constraintdef) against the active database or cluster catalog.
type CatalogFuncProvider interface {
	CurrentDatabase() string
	CurrentUser() string
	CurrentSchema() string
	SerialSequence(table, column string) (string, bool)
	IndexDef(indexOID int64, columnNo int) (string, bool)
	ConstraintDef(constraintOID int64) (string, bool)
}

type ExecOptions struct {
	Workers     int
	BatchRows   int
	BatchBytes  int64
	MemoryBytes int64
	// Cancel is an optional reusable cooperative cancellation signal. A nil
	// flag is the default and adds no allocation or atomic operation to the
	// execution path. When non-nil, cancellation returns [ErrCanceled] only
	// after workers, reusable channels, spill files, and borrowed resources
	// have been cleaned up. Clear a canceled flag with [CancelFlag.Reset] only
	// after the execution has returned.
	Cancel *CancelFlag
	// Memory is the optional statement reservation against the node memory
	// plan's query share. When it is active, the result, heap-work,
	// aggregate, and join-pair budgets charge it as they grow, in whole
	// quanta, before the storage they describe is grown; a quantum that does
	// not fit the share fails the execution with *nodemem.QueryShareError.
	// The caller owns its lifetime (Begin before the statement, Release after
	// its result is consumed). Nil, the default, adds one pointer comparison.
	Memory *nodemem.Reservation
	// Sequences evaluates PostgreSQL sequence functions (nextval, currval,
	// setval, lastval) against the caller's catalog and session state.
	Sequences SequenceProvider
	Graph     *GraphBinding
	// CatalogFuncs evaluates PostgreSQL session and catalog introspection
	// functions against the caller's live catalog metadata when present.
	CatalogFuncs CatalogFuncProvider
	// Clock is the transaction and statement start the SQL date/time value
	// functions report. The zero value pins the current time once per
	// top-level execution; see [Clock].
	Clock Clock
	// Replay refuses with [ErrNotReplayable] any function that would read
	// local state: an unset Clock field, randomness or a sequence. Replicated
	// apply sets it, because replicas must compute the same result.
	Replay bool
	// Extensions evaluates enabled built-in ext/ scalar extension functions
	// (uuid-ossp, pgcrypto, pg_trgm, citext, vector, pg_stat_statements).
	Extensions *ext.Manager
	// CustomFuncs evaluates dynamically registered runtime scalar and batch
	// functions (such as TinyGo WASM UDFs).
	CustomFuncs CustomFuncProvider
	// TrgmSimilarityThreshold overrides pg_trgm's default 0.3 similarity
	// threshold for the string `%` operator when TrgmSimilarityThresholdSet is
	// true (SET [LOCAL] pg_trgm.similarity_threshold = ...).
	TrgmSimilarityThreshold    float32
	TrgmSimilarityThresholdSet bool
	// ResultRows bounds rows materialized before HAVING/OFFSET cursor filtering.
	// ResultBytes bounds logical ResultColumn/Cell storage plus every cell's
	// retained variable-width representation, including bytes borrowed from a
	// heap Segment and bytes copied out of durable snapshots. A string charges
	// both its exact JSON spelling and decoded contents when those are separate
	// representations; a clean string shares its decoded view with the JSON
	// payload and is charged once. Zero and -1 leave the result unlimited. Exceeding either
	// returns *ResultBudgetError before the rejected result storage is grown.
	ResultRows  int
	ResultBytes int64
	// IntermediateBytes bounds relation-valued subplans shared by one SQL
	// statement, including nested derived tables and future materialized CTEs.
	// Zero and -1 leave them unbounded. It is
	// separate from ResultBytes because an intermediate relation is not caller
	// output and may be released before the final Result is materialized.
	IntermediateBytes int64
	// AggregateBytes bounds the whole execution's retained exact-decimal
	// coefficient, exponent, extremum, and result-digit storage across every
	// group and worker partial. Zero leaves it unbounded.
	// Exceeding it returns *AggregateBudgetError before an unbounded decimal
	// alignment or zero run can be allocated.
	AggregateBytes int64
	SpillDirectory string
	// SpillBytes bounds live temporary run files for durable and paged ORDER BY and GROUP
	// BY execution. Zero selects 1 GiB; -1 explicitly disables the quota.
	// Writers enforce it before a file grows past the remaining allowance,
	// including the old and new runs that coexist during a merge.
	SpillBytes int64

	// JoinMembershipMax is how many inner join-key values a semi-join collects
	// before it abandons the membership strategy and drives the join as a
	// per-row keyed lookup instead. Zero selects the measured default; see
	// joinMembershipMax in join.go for how that number was arrived at.
	//
	// It is exposed because it is the one knob whose right value depends on the
	// caller's data rather than on this package's measurements, and because the
	// two strategies must be independently exercisable: forcing it to either
	// extreme makes the same query take the other branch, which is how the
	// differential proves the adaptive choice changes cost and never the answer.
	// It never changes which rows a query returns.
	JoinMembershipMax int

	// JoinPairBytes bounds the retained pair-address, gathered-column, and
	// decoded-text workspace of an inner join. Zero and -1 leave
	// it unbounded. A multiplicative fan-out that exceeds it
	// returns *JoinPairBudgetError rather than allocating until OOM. This is
	// separate from ResultBytes because COUNT(*) may have one result cell while
	// still needing to inspect every joined pair.
	JoinPairBytes int64

	// JoinFilterScanRatio is how many inner rows a semi-join clause that has
	// outgrown its membership will scan, per outer row, to build the prefilter
	// that lets it skip probes. Zero selects the measured default
	// (joinBloomScanRatio); a negative value declines the filter outright and
	// probes every outer row.
	//
	// It bounds the work spent on a filter whose selectivity cannot be known
	// until it is used, and it is exposed for the same two reasons the
	// threshold above is: a caller whose inner rows are unusually cheap or
	// unusually expensive to scan knows something this package cannot, and both
	// arms have to be independently exercisable to be independently measured.
	// Like the threshold, it never changes which rows a query returns — the
	// filter's error is one-sided and the exact probe behind it is
	// authoritative.
	JoinFilterScanRatio int

	// GrowWorkBudgetOnIndexDecline requests ErrWorkBudget instead of a silent
	// full-table-scan fallback when a durable secondary-index candidate plan
	// exceeds the current MemoryBytes budget. Tiered callers (such as RF3
	// shard reads on non-final tiers) can then escalate to a larger tier and
	// cache the hint instead of scanning the full table.
	GrowWorkBudgetOnIndexDecline bool

	// TableStats is an optional immutable statistics handle for the scanned
	// table (from planner.StatisticsCatalog.Table). When present, the
	// candidate-index planner combines column distinct counts, MCV frequencies,
	// and histograms with structural index metadata to order multi-index probes;
	// the zero value falls back cleanly to structural selectivity heuristics.
	TableStats planner.TableStatistic

	// RowExecutor keeps a SELECT off its column plan. See [ExecStats.ColumnPlan].
	RowExecutor bool

	// JoinIndexSource optionally provides pinned-snapshot Primary Key and Exact
	// Secondary Index probes for streaming Index Nested-Loop Join (INLJ) without
	// full inner-table materialization. Nil falls back to built-in snapshot
	// exact-index probing when available.
	JoinIndexSource IndexedJoinSource
	// PrimaryPath, if not empty, is the pointer of the column that the rows of
	// a single-table source are stored in the order of.
	PrimaryPath string

	// EngineStats optionally records execution-engine observability counters
	// for EXPLAIN (ANALYZE, BUFFERS). Nil imposes zero overhead and zero allocs.
	EngineStats *ExplainEngineStats
}

// fileWorkspace owns the reusable storage one durable execution needs beyond
// the general [Workspace]: the persistent-index probe I/O workspace, the
// residual bitmap, the group frontier, and — since
// the batched executor stopped minting its scan storage per batch — the
// per-worker scan workspaces, the in-flight batch ring, and the merge
// frontier. It lives unexported inside [Exec] because it is neither
// configuration nor output — the previous separate handle in the options
// struct only made callers carry a second workspace whose lifetime already
// matched the Exec's.
//
// Everything here is high-water capacity, retained so a second execution of
// the same shape finds it warm. That is the whole point: the batched executor
// used to declare a Workspace, a batch pair of buffers, and an accumulator
// inside each batch, which meant no amount of Exec reuse could ever warm the
// scan — every BatchRows documents re-grew all of it from empty.
type fileWorkspace struct {
	small          *fileSmallScan
	tin            *fileTinScratch
	index          durable.IndexSession
	skipFilter     durable.DataSkippingFilter
	skipPredicates [16]durable.DataSkippingPredicate
	overflow       []byte
	accs           []aggAcc
	fileGroups     []fileGroup

	// tokenFilter is the reusable full-scan equality kernel for the narrow
	// scalar COUNT lane. It is deliberately execution-local: EqFilter is
	// single-consumer, while a compiled Query may be shared by concurrent
	// Execs. The path and needle copies let an Exec reused with freshly
	// compiled equivalent queries retain the warmed filter without pinning any
	// one query plan.
	tokenFilter         *durable.EqFilter
	tokenFilterPath     string
	tokenFilterNeedle   []byte
	orderedFilter       *durable.IntegerOrderFilter
	orderedFilterPath   string
	orderedFilterOp     durable.IntegerOrder
	orderedFilterNeedle int64
	intervalFilter      *durable.IntegerIntervalFilter
	intervalFilterPath  string
	intervalLower       int64
	intervalUpper       int64
	intervalUnbounded   bool
	extremaFilter       *durable.IntegerExtremaFilter
	extremaFilterPath   string

	// workers is one scan Workspace per worker goroutine, indexed by worker
	// number. Indexing by worker rather than by batch is deliberate: nothing a
	// Workspace holds outlives the makeFilePartial call that filled it (every
	// value a partial keeps is detached first), so a worker can reuse its own
	// across consecutive batches and keep its column, text, selection, and
	// shape-cache storage warm for the whole execution.
	workers []Workspace
	// bound is how many of workers the last execution bound its joins to.
	bound int
	// segments is one scan Segment per worker goroutine, indexed like workers
	// and reset rather than rebuilt between batches. It is a slice of pointers
	// because a Segment carries a mutex, so a slice of values could not be grown
	// by copy, and because a worker's segment must keep its arena identity across
	// a resize.
	//
	// This is the same argument as workers, and it is where the batched
	// executor's remaining cost lived: nothing the Segment holds outlives the
	// makeFilePartial call that filled it, because every value a partial keeps is
	// copied out of the batch by ownScalars first, so a worker may reuse its own
	// across consecutive batches. Minting one per batch instead meant every batch
	// re-grew a source arena from 8 KiB and an entry arena from 512 entries,
	// doubling and discarding all the way to the batch's size — 411 of the 430
	// allocations a warm execution made, and essentially all of its bytes.
	segments []*store.Segment
	// arenas is one set of arena generations per worker goroutine, indexed like
	// workers, for the row and group storage the consumer keeps past the batch
	// that produced it. See fileArenaSet.
	arenas []fileArenaSet
	// compact is the consumer's own pair of arenas, for the rows that survive an
	// unordered LIMIT's trim. It is the consumer's rather than a worker's
	// because only the owning goroutine may write a worker's storage, and it is
	// a pair because a trim reads the previous trim's output while writing the
	// next. Both are bounded by the limit.
	compact [2]fileArena
	// slots is the in-flight batch ring, indexed by batch sequence modulo its
	// length. See fileSlot for why the modulus is safe.
	slots []fileSlot
	// rows and groupSet are the ordered-projection and grouped merge frontiers,
	// groupIndex addresses the latter by key, and mergedGroups is the flattened
	// group set a spilled execution's merge produces.
	//
	// The frontier is a slice with a key-to-position index rather than a map of
	// pointers because a map of pointers costs one allocation per distinct group
	// per execution, and nothing here needs a group's address to be stable: a
	// slice that grows moves its elements, but an index into it does not change.
	rows         []fileRow
	groupIndex   fileGroupIndex
	groupSet     []fileGroup
	mergedGroups []fileGroup
	rowRuns      []spillRun
	groupRuns    []spillRun
	spillFiles   *bytemap.Set

	// pool holds the parked scanner and worker goroutines, and the channels
	// between them. It is a pointer to a separate object because parked
	// goroutines have to outlive any one execution while holding nothing that
	// points back at this workspace; see filePool.
	pool *filePool
	// merge is the consumer's side of an execution.
	merge *fileMerge
	// columns is the last plan's column scan.
	columns fileColumns
	// spans is one column reader per worker, indexed like workers.
	spans []*fileSpanReader
	// fastGroups is the zero-alloc open-addressed table for single-int GROUP BY.
	fastGroups fastIntGroupTable
	// fastFilter holds reusable sink state for single-column fast COUNT/MIN/MAX.
	fastFilter fastColumnFilterState

	// columnar holds reusable scratch buffers for direct "VCSB" columnar scans.
	columnar *fileColumnarScratch

	// Reusable SOTA vectorized execution state (VecVM, AdaptiveInt64GroupBy, VecTopK).
	vecTopKState  fileVecTopKState
	vecVMSumState fileVecVMSumState
	adaptiveState fileAdaptiveGroupState
	vecTopKSc     vecTopKScratch
	vecTopKI64    []int64
	vecTopKIdx    []uint32
}

// release drops storage retained by durable index planning and batch scanning.
func (w *fileWorkspace) release() {
	if w == nil {
		return
	}
	// The parked goroutines are retired before the fields are dropped, because
	// dropping them is what makes the pool unreachable.
	w.stopPool()
	if w.small != nil {
		w.small.releaseFileProjection()
		w.small.work.Release()
	}
	w.small = nil
	if w.columnar != nil {
		w.columnar.release()
		w.columnar = nil
	}
	w.index.Release()
	w.skipFilter = durable.DataSkippingFilter{}
	clear(w.skipPredicates[:])
	w.overflow = nil
	w.accs = nil
	w.fileGroups = nil
	w.tokenFilter = nil
	w.tokenFilterPath = ""
	w.tokenFilterNeedle = nil
	w.orderedFilter = nil
	w.orderedFilterPath = ""
	w.orderedFilterOp = 0
	w.orderedFilterNeedle = 0
	w.intervalFilter = nil
	w.intervalFilterPath = ""
	w.intervalLower = 0
	w.intervalUpper = 0
	w.intervalUnbounded = false
	w.extremaFilter = nil
	w.extremaFilterPath = ""
	w.workers, w.bound, w.merge = nil, 0, nil
	w.columns, w.spans = fileColumns{}, nil
	w.fastGroups.release()
	w.fastFilter.release()
	w.vecTopKState = fileVecTopKState{}
	w.vecVMSumState = fileVecVMSumState{}
	w.adaptiveState = fileAdaptiveGroupState{}
	w.vecTopKSc = vecTopKScratch{}
	w.vecTopKI64 = nil
	w.vecTopKIdx = nil
	w.segments = nil
	w.arenas = nil
	w.compact = [2]fileArena{}
	w.slots = nil
	w.rows = nil
	w.groupIndex.release()
	w.groupSet = nil
	w.mergedGroups = nil
	w.rowRuns = nil
	w.groupRuns = nil
	w.spillFiles = nil
}

func (w *fileWorkspace) tokenEqFilterFor(path string, needle []byte) (*durable.EqFilter, error) {
	if w.tokenFilter != nil && w.tokenFilterPath == path &&
		slices.Equal(w.tokenFilterNeedle, needle) {
		return w.tokenFilter, nil
	}
	filter, err := durable.NewScalarEqFilter(path, needle)
	if err != nil {
		return nil, err
	}
	w.tokenFilter = filter
	w.tokenFilterPath = strings.Clone(path)
	w.tokenFilterNeedle = append(w.tokenFilterNeedle[:0], needle...)
	return filter, nil
}

func (w *fileWorkspace) tokenIntegerOrderFilterFor(
	path string, needle int64, op durable.IntegerOrder,
) (*durable.IntegerOrderFilter, error) {
	if w.orderedFilter != nil && w.orderedFilterPath == path &&
		w.orderedFilterNeedle == needle && w.orderedFilterOp == op {
		return w.orderedFilter, nil
	}
	filter, err := durable.NewIntegerOrderFilter(path, needle, op)
	if err != nil {
		return nil, err
	}
	w.orderedFilter = filter
	w.orderedFilterPath = strings.Clone(path)
	w.orderedFilterNeedle = needle
	w.orderedFilterOp = op
	return filter, nil
}

func (w *fileWorkspace) tokenIntegerIntervalFilterFor(
	path string, interval durable.IntegerInterval,
) (*durable.IntegerIntervalFilter, error) {
	if w.intervalFilter != nil && w.intervalFilterPath == path &&
		w.intervalLower == interval.Lower &&
		w.intervalUpper == interval.Upper &&
		w.intervalUnbounded == interval.UpperUnbounded {
		return w.intervalFilter, nil
	}
	filter, err := durable.NewIntegerIntervalFilter(path, interval)
	if err != nil {
		return nil, err
	}
	w.intervalFilter = filter
	w.intervalFilterPath = strings.Clone(path)
	w.intervalLower = interval.Lower
	w.intervalUpper = interval.Upper
	w.intervalUnbounded = interval.UpperUnbounded
	return filter, nil
}

func (w *fileWorkspace) tokenIntegerExtremaFilterFor(
	path string,
) (*durable.IntegerExtremaFilter, error) {
	if w.extremaFilter != nil && w.extremaFilterPath == path {
		return w.extremaFilter, nil
	}
	filter, err := durable.NewIntegerExtremaFilter(path)
	if err != nil {
		return nil, err
	}
	w.extremaFilter = filter
	w.extremaFilterPath = strings.Clone(path)
	return filter, nil
}

// abort severs every logical value a canceled durable execution retained while
// preserving the top-level high-water buffers and parked worker pool for
// reuse. Spill files are removed by spillManager's defer before this runs.
func (w *fileWorkspace) abort() {
	if w == nil {
		return
	}
	resetAggs(w.accs)
	clear(w.fileGroups)
	w.fileGroups = w.fileGroups[:0]
	for i := range w.workers {
		w.workers[i].clearBorrowedViews()
	}
	for i := range w.slots {
		resetAggs(w.slots[i].accs)
		clear(w.slots[i].rows)
		w.slots[i].rows = w.slots[i].rows[:0]
		clear(w.slots[i].groups)
		w.slots[i].groups = w.slots[i].groups[:0]
		w.slots[i].byKey.reset()
		w.slots[i].partial = filePartial{}
		w.slots[i].ready = false
	}
	clear(w.rows)
	w.rows = w.rows[:0]
	w.groupIndex.reset()
	clear(w.groupSet)
	w.groupSet = w.groupSet[:0]
	clear(w.mergedGroups)
	w.mergedGroups = w.mergedGroups[:0]
	clear(w.rowRuns)
	w.rowRuns = w.rowRuns[:0]
	clear(w.groupRuns)
	w.groupRuns = w.groupRuns[:0]
}

// A fileSlot is the scratch one in-flight batch sequence owns: the scan
// buffers the scanner fills, the partial-result storage the worker fills, and
// the reorder buffer the consumer parks the finished partial in until its turn
// comes. Slots form a ring indexed by batch sequence modulo len(slots).
//
// The ring is what makes batch storage reusable without a pool or a free list,
// and its correctness rests entirely on the credit protocol. Write C for the
// credit channel's capacity and L = C+1 for the ring's length.
//
// The scanner sends one credit and then publishes one batch, with nothing
// between the two that can fail or return, so the number of credits held is
// exactly (batches published) - (batches whose credit the consumer has
// released). The consumer releases a batch's credit only after consuming its
// partial in sequence order. Therefore, at the moment the scanner takes the slot
// for sequence t, sequences 0..t-1 have been published and at most C of them are
// unconsumed — so every unconsumed sequence lies in [t-C, t-1]. Those, together
// with t itself, are C+1 = L consecutive sequences, which occupy L distinct
// slots modulo L. Sequence t-L = t-C-1 is outside the window and has therefore
// been scanned, reduced, and consumed: nothing still refers to the slot about to
// be rewound.
//
// The +1 is load-bearing:
// TestRunFileSnapshotBatchRingReuseDifferential exercises the wraparound with
// the current narrow window. The executor derives L from cap(pool.credits), so
// a pool whose channels were built for a different width cannot leave the
// credit window and ring disagreeing.
//
// Reusing the pool across executions does not weaken any of this. The credit
// channel is empty at the start of every execution (see filePool for why),
// so the count of held credits starts at zero exactly as it did when the channel
// was minted per call.
//
// Only storage the consumer copies out of belongs here. A projected row's
// detached scalars and a group's accumulators do not: the consumer retains those
// until the execution materializes its Result, so they live in the per-worker
// fileArena, which is rewound at the start of an execution and retired by a
// spill — which is what lets a spill hand their bytes back.
type fileSlot struct {
	docs    tableaccess.RowBatch
	span    tableaccess.Span // the keys to read, when the worker reads
	lower   []byte           // span's own copies
	upper   []byte
	accs    []aggAcc
	rows    []fileRow
	groups  []fileGroup
	byKey   fileGroupIndex
	partial filePartial
	ready   bool
}

// fileSlotCount is the batch ring length for a credit bound of credits. See
// fileSlot for the derivation of the +1.
func fileSlotCount(credits int) int { return credits + 1 }

// clearTail zeroes the elements of s past n, releasing whatever a shorter
// refill left reachable through retained capacity while keeping the storage.
func clearTail[T any](s []T, n int) {
	if n < len(s) {
		clear(s[n:])
	}
}

// ExecStats describes the physical work performed by the last execution into
// an [Exec]. The durable backend measures the scan and index fields; heap
// sources reset them. The Join fields are the exception: they are written by
// either coherent database source, because which strategy a join measured its
// way into is the one execution decision this package makes that a caller
// cannot predict from the plan.
// RowsTotal is the snapshot cardinality while RowsScanned is the number of
// logical documents visited after persistent-index pushdown. A token-filter
// scan can visit one without reconstructing its JSON spelling.
// IndexCertificateRows were decided from a
// collision-free posting representative or compact categorical cover without
// opening JSON;
// IndexRecheckRows required exact document comparison. An ordinary
// IndexBounded execution still evaluates the complete predicate. BufferedBytes
// is the largest observed batch or in-memory merge frontier; it excludes the
// caller-owned final Result. CoveringColumns counts distinct typed columns
// reduced without admitting JSON.
type ExecStats struct {
	// ColumnPlan reports that the statement ran over whole columns of its
	// tables, rather than a row at a time.
	ColumnPlan bool

	Workers     int
	RowsTotal   uint64
	RowsScanned uint64
	// ProjectedRows counts rows delivered by the storage-native scalar
	// projection lane. It is separate from RowsScanned so benchmark and
	// diagnostic callers can tell a projected primary-range read from the raw
	// JSON small-page lane while both report the same bounded scan count.
	ProjectedRows        uint64
	Batches              uint64
	PeakBatchRows        int
	PeakBatchBytes       int64
	BufferedBytes        int64
	SpillRuns            uint64
	SpilledBytes         int64
	PrimaryRangeBounded  bool
	IndexBounded         bool
	IndexLookups         int
	IndexPostingPages    int
	IndexCertificateRows uint64
	IndexRecheckRows     uint64
	CandidateRows        uint64
	CandidateChunks      int
	// CoveringColumns counts distinct typed columns reduced without admitting JSON.
	CoveringColumns int
	// ColumnarScan is true when execution streamed directly from "VCSB"
	// on-disk columnar leaves without JSON materialization.
	ColumnarScan          bool
	ColumnarProjectedCols int
	// DataSkippedRows/DataSkippedStripes are compact primary stripes rejected
	// from persisted scalar min/max metadata before document reconstruction.
	DataSkippedRows    uint64
	DataSkippedStripes uint64
	// TokenFilterRows were evaluated directly from durable leaf templates and
	// scalar tokens during an honest full scan. TokenFilterFallbackRows were
	// scanned by the same lane but required canonical document rendering. Their
	// sum is RowsScanned for a token-filter execution; neither is an index hit.
	TokenFilterRows         uint64
	TokenFilterFallbackRows uint64
	// GroupedIntegerRows counts rows consumed by the strict compact integer
	// GROUP BY lane. It is zero for the generic grouped executor and for a
	// declined native attempt.
	GroupedIntegerRows uint64

	// JoinMemberships counts the join clauses whose inner side fit under the
	// threshold and were pushed into the outer predicate as a membership;
	// JoinLookups counts those that overflowed it and are answered by a probe
	// per outer row. The two sum to the plan's join count.
	JoinMemberships int
	JoinLookups     int
	// JoinKeys is the total number of distinct inner join-key values collected
	// by the membership-bound clauses, after deduplication. JoinProbes is the
	// number of inner-table lookups the lookup-bound clauses performed —
	// after any prefilter, so it is the probes that actually ran rather than
	// the outer rows that reached the join.
	JoinKeys   uint64
	JoinProbes uint64
	// JoinFilters counts the lookup-bound clauses that also built a semi-join
	// reduction filter, and JoinFilterKeys the inner keys those filters
	// summarize. JoinFilterRejected is how many outer rows the filters answered
	// on their own; it is the work the filters saved, and it is zero for a
	// filter that turned out to admit everything.
	JoinFilters        int
	JoinFilterKeys     uint64
	JoinFilterRejected uint64
	// JoinBuilds counts the clauses that fanned out, and JoinBuildRows the
	// joined rows those builds materialized. JoinPairs is how many (driving,
	// joined) pairs the expansion produced, which is the result's row count
	// before grouping, ordering, and limiting. A query with no fan-out reports
	// zero for all three, which is how a caller tells the two operators apart
	// without inspecting the plan.
	JoinBuilds    int
	JoinBuildRows uint64
	JoinPairs     uint64
}

const (
	defaultFileMemory = int64(64 << 20)
	minimumFileMemory = int64(64 << 10)
	defaultSpillBytes = int64(1 << 30)
	defaultBatchRows  = 4096
	maxSpillFanIn     = 32
)

var errFileExecutionStopped = errors.New("query: file execution stopped")

// errFileExecutionUnbalanced reports that an execution left one of the pool's
// reused channels non-empty. It is a bug in this package rather than anything a
// caller did, and it is surfaced as an error rather than a panic because the
// pool has already been drained by the time it is raised: the execution that
// detected it is the one with the doubtful result, and the next one is clean.
var errFileExecutionUnbalanced = errors.New(
	"query: file execution left its batch pipeline unbalanced")

type normalizedFileOptions struct {
	workers     int
	batchRows   int
	batchBytes  int64
	memoryBytes int64
	mergeBytes  int64
	spillBytes  int64
	spillDir    string
}

func normalizeFileOptions(opts ExecOptions) (normalizedFileOptions, error) {
	workers := opts.Workers
	if workers == 0 {
		workers = cores.Count()
	}
	if workers < 1 {
		return normalizedFileOptions{}, fmt.Errorf("query: Workers must be positive")
	}
	memoryBytes := opts.MemoryBytes
	if memoryBytes == 0 {
		memoryBytes = defaultFileMemory
	}
	if memoryBytes < minimumFileMemory {
		return normalizedFileOptions{}, fmt.Errorf("query: MemoryBytes must be at least 64 KiB")
	}
	batchRows := opts.BatchRows
	if batchRows == 0 {
		batchRows = defaultBatchRows
	}
	if batchRows < 1 {
		return normalizedFileOptions{}, fmt.Errorf("query: BatchRows must be positive")
	}
	batchBytes := opts.BatchBytes
	if batchBytes == 0 {
		// Leave half the target for indexes, worker columns, and the merge
		// frontier. The pool's smaller credit window separately bounds how many
		// raw batches can remain resident in the ring.
		batchBytes = memoryBytes / int64(workers*4)
		if batchBytes < 16<<10 {
			batchBytes = 16 << 10
		}
	}
	if batchBytes < 1 {
		return normalizedFileOptions{}, fmt.Errorf("query: BatchBytes must be positive")
	}
	spillBytes := opts.SpillBytes
	switch {
	case spillBytes < -1:
		return normalizedFileOptions{}, fmt.Errorf(
			"query: SpillBytes must be -1, zero, or positive",
		)
	case spillBytes == 0:
		spillBytes = defaultSpillBytes
	}
	return normalizedFileOptions{
		workers: workers, batchRows: batchRows, batchBytes: batchBytes,
		memoryBytes: memoryBytes, mergeBytes: memoryBytes / 2,
		spillBytes: spillBytes, spillDir: opts.SpillDirectory,
	}, nil
}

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
	return source != nil && source.orderedPath != "" && p.hasLimit &&
		p.limit > 0 && !p.grouped && !p.hasAggregate &&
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
	// requires no sort. The projected reader enforces result budgets.
	streamRange := rangeSource != nil && len(rangeSource.lower) > 0 && len(rangeSource.upper) > 0 &&
		rangeSource.predicatePath != "" && rangeSource.predicatePath == rangeSource.orderedPath &&
		!p.hasLimit && len(p.order) == 0 && candidateMasks == nil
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

// fileExecutionError combines the consumer/worker outcome with the scanner's
// terminal error. A real storage or overlay failure wins over cancellation:
// the scanner may have observed it first but still be delayed publishing
// scanDone while a queued partial notices the flag. Stopped is only the
// pipeline's internal response to an error already held by the consumer.
func fileExecutionError(first, scan error) error {
	if scan == nil || errors.Is(scan, errFileExecutionStopped) {
		return first
	}
	if first == nil ||
		errors.Is(first, ErrCanceled) && !errors.Is(scan, ErrCanceled) {
		return scan
	}
	return first
}

// fileVecTopKEntry is a 24-byte pointer-free (noscan) heap entry for live
// durable ORDER BY <int64> LIMIT K selection without fileRow materialization.
type fileVecTopKEntry struct {
	key     int64
	ordinal uint64
	slot    uint32
	_       uint32
}

func fileVecTopKWorse(a, b fileVecTopKEntry, desc bool) bool {
	if a.key != b.key {
		if desc {
			return a.key < b.key
		}
		return a.key > b.key
	}
	return a.ordinal > b.ordinal
}

func fileVecTopKSiftDown(heap []fileVecTopKEntry, root, n int, desc bool) {
	for {
		child := root*2 + 1
		if child >= n {
			return
		}
		if right := child + 1; right < n && fileVecTopKWorse(heap[right], heap[child], desc) {
			child = right
		}
		if !fileVecTopKWorse(heap[child], heap[root], desc) {
			return
		}
		heap[root], heap[child] = heap[child], heap[root]
		root = child
	}
}

func (p *plan) fileSpanReader0(e *Exec) *fileSpanReader {
	if len(e.file.spans) < 1 {
		e.file.spans = resize(e.file.spans, 1)
	}
	r := e.file.spans[0]
	if r == nil {
		r = &fileSpanReader{reader: tableaccess.NewDurableReader(nil), resume: make(chan bool, 1)}
		r.sink = r.reduce
		e.file.spans[0] = r
	}
	return r
}

func opToVecCmp(op Op) (VecCmpOp, bool) {
	switch op {
	case Eq:
		return VecCmpEQ, true
	case Ne:
		return VecCmpNE, true
	case Lt:
		return VecCmpLT, true
	case Le:
		return VecCmpLE, true
	case Gt:
		return VecCmpGT, true
	case Ge:
		return VecCmpGE, true
	default:
		return 0, false
	}
}

// int64BlockFitsInt32Abs checks branchlessly whether every value satisfies
// |v| < 2^32 so summing up to 2^30 rows in int64 cannot mathematically overflow.
func int64BlockFitsInt32Abs(vals []int64) bool {
	var orMask uint64
	for _, v := range vals {
		orMask |= uint64(v ^ (v >> 63))
	}
	return orMask < (1 << 32)
}

type fileVecTopKState struct {
	sink        func(*tableaccess.RowBatch) error
	heap        []fileVecTopKEntry
	vals        []int64
	orderCol    int
	projCols    [8]int
	numProj     int
	hasFilter   bool
	filterCol   int
	filterOp    Op
	filterVal   int64
	k           int
	desc        bool
	cutKey      int64
	full        bool
	declined    bool
	rowsScanned uint64
	batches     uint64
	peakRows    int
}

func (st *fileVecTopKState) consume(b *tableaccess.RowBatch) error {
	blocks := b.Columns()
	if blocks == nil {
		st.declined = true
		return tableaccess.ErrStop
	}
	cnt := b.Len()
	if cnt == 0 {
		return nil
	}
	ob := &blocks[st.orderCol]
	if ob.Kind != storeio.ColumnBlockInts || ob.Count != cnt {
		st.declined = true
		return tableaccess.ErrStop
	}
	var fvals []int64
	if st.hasFilter {
		fb := &blocks[st.filterCol]
		if fb.Kind != storeio.ColumnBlockInts || fb.Count != cnt {
			st.declined = true
			return tableaccess.ErrStop
		}
		fvals = fb.Ints[:cnt]
	}
	numProj := st.numProj
	for c := range numProj {
		pb := &blocks[st.projCols[c]]
		if pb.Kind != storeio.ColumnBlockInts || pb.Count != cnt {
			st.declined = true
			return tableaccess.ErrStop
		}
	}
	ovals := ob.Ints[:cnt]
	baseOrd := st.rowsScanned
	heap := st.heap
	vals := st.vals
	k := st.k
	desc := st.desc
	full := st.full
	cutKey := st.cutKey
	hasFilter := st.hasFilter
	filterOp := st.filterOp
	filterVal := st.filterVal
	for i, v := range ovals {
		if hasFilter && !fastColumnSumMatches(filterOp, fvals[i], filterVal) {
			continue
		}
		if full {
			if desc {
				if v <= cutKey {
					continue
				}
			} else if v >= cutKey {
				continue
			}
			slot := heap[0].slot
			heap[0] = fileVecTopKEntry{key: v, ordinal: baseOrd + uint64(i), slot: slot}
			base := int(slot) * numProj
			for c := range numProj {
				vals[base+c] = blocks[st.projCols[c]].Ints[i]
			}
			fileVecTopKSiftDown(heap, 0, k, desc)
			cutKey = heap[0].key
			continue
		}
		slot := uint32(len(heap))
		heap = append(heap, fileVecTopKEntry{key: v, ordinal: baseOrd + uint64(i), slot: slot})
		base := int(slot) * numProj
		for c := range numProj {
			vals[base+c] = blocks[st.projCols[c]].Ints[i]
		}
		if len(heap) == k {
			for h := k/2 - 1; h >= 0; h-- {
				fileVecTopKSiftDown(heap, h, k, desc)
			}
			cutKey = heap[0].key
			full = true
		}
	}
	st.heap = heap
	st.full = full
	st.cutKey = cutKey
	st.rowsScanned += uint64(cnt)
	st.batches++
	if cnt > st.peakRows {
		st.peakRows = cnt
	}
	return nil
}

// tryRunFileVecTopK executes durable file-backed
// SELECT <int64 cols> [WHERE <int64> <cmp> imm] ORDER BY <int64> [ASC|DESC] LIMIT K
// directly over ColumnBlockInts with a register-cutoff VecTopK heap. Rejected
// rows never touch the heap or read projected columns.
func (p *plan) tryRunFileVecTopK(
	e *Exec,
	snapshot *durable.Snapshot,
	columns *tableaccess.Pushdown,
	colPlan *fileColumns,
	n normalizedFileOptions,
	stats ExecStats,
) (Result, ExecStats, bool, error) {
	ordSpec := p.order[0]
	var desc bool
	switch ordSpec.dir {
	case Asc, AscNullsFirst:
		desc = false
	case Desc, DescNullsLast:
		desc = true
	default:
		return Result{}, ExecStats{}, false, nil
	}
	if ordSpec.value < 0 || ordSpec.value >= len(colPlan.values) || len(p.columns) == 0 || len(p.columns) > 8 {
		return Result{}, ExecStats{}, false, nil
	}
	st := &e.file.vecTopKState
	if st.sink == nil {
		st.sink = st.consume
	}
	st.orderCol = colPlan.values[ordSpec.value]
	st.numProj = len(p.columns)
	for i, c := range p.columns {
		if c.agg != aggNone || c.value < 0 || c.value >= len(colPlan.values) {
			return Result{}, ExecStats{}, false, nil
		}
		st.projCols[i] = colPlan.values[c.value]
	}
	st.hasFilter = false
	if p.where != nil {
		w := p.where
		if w.kind != predCmp || len(w.kids) != 0 || w.col < 0 || w.col >= len(colPlan.values) ||
			w.lit.kind != kindNumber || !w.lit.isInt {
			return Result{}, ExecStats{}, false, nil
		}
		if _, ok := opToVecCmp(w.op); !ok {
			return Result{}, ExecStats{}, false, nil
		}
		st.hasFilter = true
		st.filterCol = colPlan.values[w.col]
		st.filterOp = w.op
		st.filterVal = w.lit.ival
	}
	k := p.limit
	if cap(st.heap) < k {
		st.heap = make([]fileVecTopKEntry, 0, k)
	} else {
		st.heap = st.heap[:0]
	}
	needVals := k * st.numProj
	if cap(st.vals) < needVals {
		st.vals = make([]int64, needVals)
	} else {
		st.vals = st.vals[:needVals]
	}
	st.k = k
	st.desc = desc
	st.cutKey = 0
	st.full = false
	st.declined = false
	st.rowsScanned = 0
	st.batches = 0
	st.peakRows = 0

	r := p.fileSpanReader0(e)
	r.cancel.flag = e.Options.Cancel
	r.reader.Reset(snapshot)
	r.reader.Narrow.Skip = nil
	r.reader.MaxBytes = int(n.batchBytes)
	err := r.reader.Scan(&r.cancel, tableaccess.Span{}, columns, n.batchRows, st.sink)
	r.reader.Reset(nil)
	r.cancel.flag = nil
	if err != nil {
		return Result{}, ExecStats{}, true, err
	}
	if st.declined {
		return Result{}, ExecStats{}, false, nil
	}
	if err := e.Workspace.checkCanceled(); err != nil {
		return Result{}, ExecStats{}, true, err
	}

	heap := st.heap
	m := len(heap)
	if m > 1 {
		if !st.full {
			for h := m/2 - 1; h >= 0; h-- {
				fileVecTopKSiftDown(heap, h, m, desc)
			}
		}
		for end := m - 1; end > 0; end-- {
			heap[0], heap[end] = heap[end], heap[0]
			fileVecTopKSiftDown(heap, 0, end, desc)
		}
	}
	if err := prepareResult(&e.Result, p, m); err != nil {
		return Result{}, ExecStats{}, true, err
	}
	vals := st.vals
	numProj := st.numProj
	for c := range numProj {
		cells := e.Result.Columns[c].Cells
		for row := range m {
			base := int(heap[row].slot) * numProj
			cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(vals[base+c])}
		}
	}
	stats.Workers = 1
	stats.RowsScanned = st.rowsScanned
	stats.Batches = st.batches
	stats.PeakBatchRows = st.peakRows
	return e.Result, stats, true, nil
}

// tryFileRowsVecTopK accelerates single-key int64 ORDER BY ... LIMIT K over an
// already-materialized fileRow slice using the register-cutoff vecTopKInt64 kernel.
func (p *plan) tryFileRowsVecTopK(rows []fileRow, limit int, fw *fileWorkspace) ([]fileRow, bool) {
	if limit <= 0 || len(p.order) != 1 {
		return nil, false
	}
	var desc bool
	switch p.order[0].dir {
	case Asc, AscNullsFirst:
		desc = false
	case Desc, DescNullsLast:
		desc = true
	default:
		return nil, false
	}
	n := len(rows)
	if cap(fw.vecTopKI64) < n {
		fw.vecTopKI64 = make([]int64, n)
	}
	vals := fw.vecTopKI64[:n]
	for i := range n {
		s := rows[i].order[0]
		if s.kind != kindNumber || !s.isInt {
			return nil, false
		}
		vals[i] = s.ival
	}
	idx := vecTopKInt64(fw.vecTopKIdx, vals, limit, desc, &fw.vecTopKSc)
	fw.vecTopKIdx = idx
	if len(idx) != limit {
		return nil, false
	}
	// Permute winners in-place into rows[:limit] via a stack copy when limit <= 64.
	var tmp [64]fileRow
	if limit <= len(tmp) {
		for i, src := range idx {
			tmp[i] = rows[src]
		}
		copy(rows[:limit], tmp[:limit])
		return rows[:limit], true
	}
	return nil, false
}

type fileVecVMSumState struct {
	sink        func(*tableaccess.RowBatch) error
	vm          *VecVM
	prog        [2]VecInstr
	i64Cols     [2][]int64
	filterCol   int
	valCol      int
	rowsScanned uint64
	batches     uint64
	peakRows    int
	declined    bool
}

func (st *fileVecVMSumState) consume(b *tableaccess.RowBatch) error {
	blocks := b.Columns()
	if blocks == nil {
		st.declined = true
		return tableaccess.ErrStop
	}
	cnt := b.Len()
	if cnt == 0 {
		return nil
	}
	fb := &blocks[st.filterCol]
	vb := &blocks[st.valCol]
	if fb.Kind != storeio.ColumnBlockInts || fb.Count != cnt ||
		vb.Kind != storeio.ColumnBlockInts || vb.Count != cnt {
		st.declined = true
		return tableaccess.ErrStop
	}
	vvals := vb.Ints[:cnt]
	if st.rowsScanned+uint64(cnt) >= (1<<30) || !int64BlockFitsInt32Abs(vvals) {
		st.declined = true
		return tableaccess.ErrStop
	}
	st.i64Cols[0] = fb.Ints[:cnt]
	st.i64Cols[1] = vvals
	in := VecVMInput{I64: st.i64Cols[:]}
	if runErr := st.vm.Run(st.prog[:], &in, cnt); runErr != nil {
		st.declined = true
		return tableaccess.ErrStop
	}
	st.rowsScanned += uint64(cnt)
	st.batches++
	if cnt > st.peakRows {
		st.peakRows = cnt
	}
	return nil
}

// tryRunFileVecVMSum executes durable single-table Filter+Sum(+Count) queries
// directly through VecVM (VecOpFilterAndSumI64) over 1024-row tiles of
// ColumnBlockInts with exact branchless overflow guarding.
func (p *plan) tryRunFileVecVMSum(
	e *Exec,
	snapshot *durable.Snapshot,
	columns *tableaccess.Pushdown,
	colPlan *fileColumns,
	n normalizedFileOptions,
	stats ExecStats,
) (Result, ExecStats, bool, error) {
	fs, ok := p.fastColumnSum(colPlan)
	if !ok || !fs.hasFilter {
		return Result{}, ExecStats{}, false, nil
	}
	cmpOp, ok := opToVecCmp(fs.filterOp)
	if !ok {
		return Result{}, ExecStats{}, false, nil
	}
	sumIdx := -1
	for i, col := range p.columns {
		if col.agg == aggSum {
			if sumIdx >= 0 {
				return Result{}, ExecStats{}, false, nil
			}
			sumIdx = i
		}
	}
	if sumIdx < 0 {
		return Result{}, ExecStats{}, false, nil
	}
	st := &e.file.vecVMSumState
	if st.sink == nil {
		st.sink = st.consume
	}
	if st.vm == nil {
		st.vm = NewVecVM()
	}
	st.vm.Reset()
	st.filterCol = fs.filterCol
	st.valCol = colPlan.nums[p.columns[sumIdx].num]
	st.prog = [2]VecInstr{
		{
			Op:    VecOpFilterAndSumI64,
			Dst:   0,
			SrcA:  0,
			Aux:   1,
			Cmp:   cmpOp,
			Flags: VecFlagDirectCol,
			Imm:   fs.filterVal,
		},
		{Op: VecOpHalt},
	}
	st.rowsScanned = 0
	st.batches = 0
	st.peakRows = 0
	st.declined = false

	r := p.fileSpanReader0(e)
	r.cancel.flag = e.Options.Cancel
	r.reader.Reset(snapshot)
	r.reader.Narrow.Skip = nil
	r.reader.MaxBytes = int(n.batchBytes)
	err := r.reader.Scan(&r.cancel, tableaccess.Span{}, columns, n.batchRows, st.sink)
	r.reader.Reset(nil)
	r.cancel.flag = nil
	if err != nil {
		return Result{}, ExecStats{}, true, err
	}
	if st.declined {
		return Result{}, ExecStats{}, false, nil
	}
	if err := e.Workspace.checkCanceled(); err != nil {
		return Result{}, ExecStats{}, true, err
	}
	totalSum := st.vm.AccSum(0)
	totalCount := st.vm.AccCount(0)
	e.file.accs = resize(e.file.accs, len(p.columns))
	resetAggs(e.file.accs)
	for i, col := range p.columns {
		switch col.agg {
		case aggCount:
			e.file.accs[i].count = int(totalCount)
		case aggSum:
			if totalCount > 0 {
				if err := e.file.accs[i].addInt64Chunk(totalSum, int(totalCount), &e.Workspace.aggregateBudget); err != nil {
					return Result{}, ExecStats{}, true, err
				}
			}
		}
	}
	if err := prepareResult(&e.Result, p, 1); err != nil {
		return Result{}, ExecStats{}, true, err
	}
	if err := p.fillAggregateCells(&e.Result, 0, e.file.accs, nil, &e.Workspace); err != nil {
		return Result{}, ExecStats{}, true, err
	}
	stats.Workers = 1
	stats.RowsScanned = st.rowsScanned
	stats.Batches = st.batches
	stats.PeakBatchRows = st.peakRows
	return e.Result, stats, true, nil
}

type fileAdaptiveGroupState struct {
	sink        func(*tableaccess.RowBatch) error
	forEach     func(int64, SwissAgg)
	groups      *AdaptiveInt64GroupBy
	out         []fastIntGroupEntry
	keyCol      int
	valCol      int
	hasSum      bool
	rowsScanned uint64
	batches     uint64
	peakRows    int
	declined    bool
}

func (st *fileAdaptiveGroupState) collect(key int64, agg SwissAgg) {
	st.out = append(st.out, fastIntGroupEntry{key: key, count: int(agg.Count), sum: agg.Sum})
}

func (st *fileAdaptiveGroupState) consume(b *tableaccess.RowBatch) error {
	blocks := b.Columns()
	if blocks == nil {
		st.declined = true
		return tableaccess.ErrStop
	}
	cnt := b.Len()
	if cnt == 0 {
		return nil
	}
	kb := &blocks[st.keyCol]
	if kb.Kind != storeio.ColumnBlockInts || kb.Count != cnt {
		st.declined = true
		return tableaccess.ErrStop
	}
	var vals []int64
	if st.hasSum {
		vb := &blocks[st.valCol]
		if vb.Kind != storeio.ColumnBlockInts || vb.Count != cnt {
			st.declined = true
			return tableaccess.ErrStop
		}
		vals = vb.Ints[:cnt]
		if st.rowsScanned+uint64(cnt) >= (1<<30) || !int64BlockFitsInt32Abs(vals) {
			st.declined = true
			return tableaccess.ErrStop
		}
	}
	st.groups.AddInt64Batch(kb.Ints[:cnt], vals, nil)
	st.rowsScanned += uint64(cnt)
	st.batches++
	if cnt > st.peakRows {
		st.peakRows = cnt
	}
	return nil
}

// tryRunFileAdaptiveIntGroups executes single-integer-key GROUP BY directly
// through AdaptiveInt64GroupBy (zero-hash L1d direct array for dense keys with
// automatic promotion to SIMD SwissTable) over ColumnBlockInts.
func (p *plan) tryRunFileAdaptiveIntGroups(
	e *Exec,
	snapshot *durable.Snapshot,
	columns *tableaccess.Pushdown,
	colPlan *fileColumns,
	skipFilter *durable.DataSkippingFilter,
	n normalizedFileOptions,
	stats ExecStats,
) (Result, ExecStats, bool, error) {
	shape, ok := p.integerGroupsPlan()
	if !ok || (p.hasLimit && p.limit == 0) {
		return Result{}, ExecStats{}, false, nil
	}
	if n.memoryBytes > 0 && n.memoryBytes < 64*16+32 {
		return Result{}, ExecStats{}, false, nil
	}
	groupColIdx := p.groupCols[0]
	if groupColIdx < 0 || groupColIdx >= len(colPlan.values) {
		return Result{}, ExecStats{}, false, nil
	}
	keyCol := colPlan.values[groupColIdx]
	valCol := -1
	if shape.hasSum {
		sumNumIdx := -1
		for _, c := range p.columns {
			if c.agg == aggSum {
				sumNumIdx = c.num
				break
			}
		}
		if sumNumIdx < 0 || sumNumIdx >= len(colPlan.nums) {
			return Result{}, ExecStats{}, false, nil
		}
		valCol = colPlan.nums[sumNumIdx]
	}

	st := &e.file.adaptiveState
	if st.sink == nil {
		st.sink = st.consume
		st.forEach = st.collect
	}
	if st.groups == nil {
		st.groups = NewAdaptiveInt64GroupBy(2048, false)
	}
	st.groups.Reset()
	st.keyCol = keyCol
	st.valCol = valCol
	st.hasSum = shape.hasSum
	st.rowsScanned = 0
	st.batches = 0
	st.peakRows = 0
	st.declined = false

	r := p.fileSpanReader0(e)
	r.cancel.flag = e.Options.Cancel
	r.reader.Reset(snapshot)
	r.reader.Narrow.Skip = skipFilter
	r.reader.MaxBytes = int(n.batchBytes)
	err := r.reader.Scan(&r.cancel, tableaccess.Span{}, columns, n.batchRows, st.sink)
	r.reader.Reset(nil)
	r.reader.Narrow.Skip = nil
	r.cancel.flag = nil
	if err != nil {
		return Result{}, ExecStats{}, true, err
	}
	if st.declined || st.rowsScanned != snapshot.Len() ||
		(n.memoryBytes > 0 && int64(st.groups.BytesUsed()) > n.memoryBytes) {
		return Result{}, ExecStats{}, false, nil
	}
	if err := e.Workspace.checkCanceled(); err != nil {
		return Result{}, ExecStats{}, true, err
	}

	numGroups := st.groups.Len()
	if cap(st.out) < numGroups {
		st.out = make([]fastIntGroupEntry, 0, numGroups)
	} else {
		st.out = st.out[:0]
	}
	st.groups.ForEachInt64(st.forEach)
	out := st.out
	if len(p.order) > 0 {
		if p.order[0].dir.descending() {
			slices.SortFunc(out, compareFastIntGroupDesc)
		} else {
			slices.SortFunc(out, compareFastIntGroupAsc)
		}
	}
	outRows := len(out)
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	if shape.hasSum && outRows > 0 {
		if err := e.file.fastGroups.lease.reserve(&e.Workspace.aggregateBudget, int64(outRows)*aggregateAccBaseBytes); err != nil {
			return Result{}, ExecStats{}, true, err
		}
	}
	if err := prepareResult(&e.Result, p, outRows); err != nil {
		return Result{}, ExecStats{}, true, err
	}
	for colIdx, col := range p.columns {
		cells := e.Result.Columns[colIdx].Cells
		switch col.agg {
		case aggNone:
			for row := range outRows {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(out[row].key)}
			}
		case aggCount:
			for row := range outRows {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(out[row].count)}
			}
		case aggSum:
			for row := range outRows {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(out[row].sum)}
			}
		}
	}
	stats.Workers = 1
	stats.RowsScanned = st.rowsScanned
	stats.GroupedIntegerRows = st.rowsScanned
	stats.BufferedBytes = int64(st.groups.BytesUsed())
	stats.Batches = st.batches
	stats.PeakBatchRows = st.peakRows
	return e.Result, stats, true, nil
}

// ============================================================================
// Live Wave F7 Execution Hooks (CDE, FSE1, UniversalVecVM)
// ============================================================================

// ExecFileCDERLEAgg evaluates exact SUM/COUNT/MIN/MAX directly over a
// run-length-encoded int64 column without decompressing runs. Zero allocs.
func ExecFileCDERLEAgg(rle *CDERLEInt64) (CDEAggI64, error) {
	if rle == nil {
		return CDEAggI64{}, nil
	}
	return rle.SumCountMinMax()
}

// ExecFileCDEDictFilterEq evaluates an exact equality count directly over a
// dictionary-encoded column without decoding row payloads. Zero allocs warm.
func ExecFileCDEDictFilterEq(col *CDEDictColumn, needle []byte, sc *CDEDictFilterScratch) (uint64, error) {
	if col == nil {
		return 0, nil
	}
	if err := col.PrepareEq(needle, sc); err != nil {
		return 0, err
	}
	return col.CountMatching(sc), nil
}

// ExecFileCDEFORSum computes an exact 128-bit sum directly over a FOR bit-packed
// int64 column without materializing per-row values. Zero allocs.
func ExecFileCDEFORSum(col *CDEFORColumn) (CDEInt128, uint64, error) {
	if col == nil {
		return CDEInt128{}, 0, nil
	}
	return col.Sum()
}

// ExecFileFSEStarJoinAgg dispatches a factorized star-join aggregate pushdown
// (A |><| B |><| C) without materializing the Cartesian join product.
// Zero allocs warm with caller-owned FSEScratch.
func ExecFileFSEStarJoinAgg(a, b, c *FSERelation, sc *FSEScratch) (FSEJoinAggResult, error) {
	return FSEStarJoinAgg(a, b, c, sc)
}

// ExecFileFSEChainJoinAgg dispatches a factorized chain-join aggregate pushdown
// without materializing intermediate join pairs. Zero allocs warm.
func ExecFileFSEChainJoinAgg(b *FSERelation, a *FSEChainBridge, c *FSERelation, sc *FSEScratch) (FSEJoinAggResult, error) {
	return FSEChainJoinAgg(b, a, c, sc)
}

// ExecFileUniversalVecVM executes a vectorized string/date/3-valued-NULL
// bytecode program over a 1,024-row batch and optionally extracts strictly
// TRUE rows into selDst[:0] when condReg >= 0. Zero allocs warm.
func ExecFileUniversalVecVM(
	vm *UniversalVecVM,
	prog *UVecProgram,
	batch *UVecBatch,
	condReg int,
	selDst []uint16,
) ([]uint16, error) {
	if err := vm.EvalBatch(prog, batch); err != nil {
		return selDst[:0], err
	}
	if condReg >= 0 {
		return vm.FilterInto(selDst, condReg, batch.Rows), nil
	}
	return selDst[:0], nil
}

// ExecFileUniversalGroupBy accumulates a 1,024-row batch across arbitrary
// composite (int64, float64, GermanString, date, timestamp, nullable) keys
// into the reusable 8-way SWAR noscan UniversalGroupBy table. Zero allocs warm.
func ExecFileUniversalGroupBy(
	gb *UniversalGroupBy,
	keyCols []UVecReg,
	valCol *UVecReg,
	rows int,
	sel []uint16,
	strArena []byte,
) {
	gb.AddBatch(keyCols, valCol, rows, sel, strArena)
}
