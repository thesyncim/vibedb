package query

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/cores"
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

// SessionSettingProvider evaluates PostgreSQL run-time parameter functions
// (current_setting, set_config) against the active session's parameter
// registry. A nil provider leaves current_setting reporting 42704 (or NULL
// when missing_ok is true) and preserves legacy echo behavior for set_config.
type SessionSettingProvider interface {
	CurrentSetting(name string, missingOK bool) (value string, valid bool, err error)
	SetConfig(name, value string, valueValid, isLocal bool) (outValue string, outValid bool, err error)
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
	// Settings evaluates PostgreSQL run-time parameter functions
	// (current_setting, set_config) when present. Nil adds one pointer copy.
	Settings SessionSettingProvider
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
	vecTopKState fileVecTopKState
	vecTopKSc    vecTopKScratch
	vecTopKI64   []int64
	vecTopKIdx   []uint32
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
	if w.tin != nil {
		w.tin.release()
		w.tin = nil
	}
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

	PrimaryRangeBounded bool
	IndexBounded        bool
	// ColumnarScan is true when execution streamed directly from "VCSB"
	// on-disk columnar leaves without JSON materialization.
	ColumnarScan bool
	Workers      int
	RowsTotal    uint64
	RowsScanned  uint64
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
	IndexLookups         int
	IndexPostingPages    int
	IndexCertificateRows uint64
	IndexRecheckRows     uint64
	CandidateRows        uint64
	CandidateChunks      int
	// CoveringColumns counts distinct typed columns reduced without admitting JSON.
	CoveringColumns       int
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
