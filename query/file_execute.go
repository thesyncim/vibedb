package query

import (
	"bufio"
	"container/heap"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibejson/x/keyhash"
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
	// payload and is charged once. Zero selects the conservative defaults [DefaultResultRows] and
	// [DefaultResultBytes]; -1 explicitly disables that limit. Exceeding either
	// returns *ResultBudgetError before the rejected result storage is grown.
	ResultRows  int
	ResultBytes int64
	// IntermediateBytes bounds relation-valued subplans shared by one SQL
	// statement, including nested derived tables and future materialized CTEs.
	// Zero selects [DefaultIntermediateBytes]; -1 disables the bound. It is
	// separate from ResultBytes because an intermediate relation is not caller
	// output and may be released before the final Result is materialized.
	IntermediateBytes int64
	// AggregateBytes bounds the whole execution's retained exact-decimal
	// coefficient, exponent, extremum, and result-digit storage across every
	// group and worker partial. Zero selects a conservative 16 MiB default.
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
	// decoded-text workspace of an inner join. Zero selects 64 MiB; -1
	// explicitly disables the bound. A multiplicative fan-out that exceeds it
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

	// JoinIndexSource optionally provides pinned-snapshot Primary Key and Exact
	// Secondary Index probes for streaming Index Nested-Loop Join (INLJ) without
	// full inner-table materialization. Nil falls back to built-in snapshot
	// exact-index probing when available.
	JoinIndexSource IndexedJoinSource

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
	spillFiles   map[string]struct{}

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
		workers = runtime.GOMAXPROCS(0)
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
	stats := ExecStats{Workers: n.workers, RowsTotal: snapshot.Len()}
	if rangeSource == nil && len(p.joins) == 0 && len(p.marks) == 0 && p.tinTopK.set && !p.tinTopK.forJoin {
		if !p.tinTopK.hasResidual && p.tinTopK.desc {
			if handled, bpErr := p.tryRunFileFTSBP128(e, snapshot, n, stats); handled {
				return bpErr
			}
		}
		if handled, topKErr := p.tryRunFileTinTopK(e, snapshot, n, stats); handled {
			return topKErr
		}
	}
	if rangeSource == nil && len(p.joins) == 0 && len(p.marks) == 0 && snapshot.Len() > 0 && e.Options.Cancel == nil {
		sb := snapshot.AutoSidecarBundle()
		if sb != nil && lookupFileBSI(snapshot) == nil {
			if fb := FileBSIBundleFromSidecar(sb); fb != nil {
				AttachFileBSI(snapshot, fb)
			}
		} else if sb == nil && snapshot.Len() >= durable.AutoSidecarMinRows &&
			((p.singleRow && !p.grouped) || p.grouped || (p.hasLimit && len(p.order) == 1)) {
			snapshot.PromoteAndRefreshAutoSidecar()
		}
		if handled, bsiErr := p.tryRunFileBSI(e, snapshot, stats); handled {
			return bsiErr
		}
	}
	if rangeSource == nil && len(p.joins) == 0 && len(p.marks) == 0 && snapshot.Len() > 0 {
		if handled, colErr := p.tryRunFileColumnar(e, snapshot, nil, stats); handled {
			return colErr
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
	if overlay == nil && !p.grouped && !p.hasAggregate && len(p.joins) == 0 && len(p.marks) == 0 && !p.requiresSQLDomainScan() &&
		(streamRange || orderedLimit && p.limit <= fileSmallMaxRows || rangeSource == nil && candidateMasks != nil && stats.CandidateRows <= fileSmallMaxRows) {
		if handled, runErr := p.runFileSmall(e, snapshot, rangeSource, candidateMasks, n, &stats, orderedLimit || streamRange); handled {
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
	if inline && columns != nil && p.grouped && rangeSource == nil && skipFilter == nil {
		if res, fastStats, handled, fastErr := p.tryRunFastIntGroups(e, snapshot, columns, &e.file.columns, skipFilter, n, stats); handled {
			return res, fastStats, fastErr
		}
	}
	if overlay == nil && columns != nil && p.singleRow && rangeSource == nil && n.workers == 1 {
		if res, fastStats, handled, fastErr := p.tryRunFastColumnFilter(e, snapshot, columns, &e.file.columns, skipFilter, n, stats); handled {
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
				top, topErr := topNFuncCancelable(rows, limit, e.Options.Cancel, p.compareFileRows)
				if topErr != nil {
					clear(rows)
					e.file.rows = rows[:0]
					return result, stats, topErr
				}
				clear(rows[len(top):])
				rows = top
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

// A fileBatch is one batch of documents on its way to a worker. Its slot owns
// docs; keys are empty when the scan had no use for them.
type fileBatch struct {
	seq   uint64
	base  uint64 // rows in the batches before this one
	docs  *tableaccess.RowBatch
	bytes int64
	// span is set instead of docs when the worker reads the rows itself.
	span *tableaccess.Span
}

// takeFileBatch empties the ring slot of sequence seq and returns it ready to
// fill. The slot keeps its buffers, so a warm execution allocates none.
func takeFileBatch(slots []fileSlot, seq, base uint64) fileBatch {
	docs := &slots[seq%uint64(len(slots))].docs
	docs.Reset()
	return fileBatch{seq: seq, base: base, docs: docs}
}

// advance empties a batch the caller is done with and starts the next one.
func (b *fileBatch) advance() {
	b.base += uint64(b.docs.Len())
	b.bytes = 0
	b.docs.Reset()
}

type fileScanResult struct {
	err       error
	rows      uint64
	batches   uint64
	peakRows  int
	peakBytes int64
}

type filePartial struct {
	seq    uint64
	rows   []fileRow
	groups []fileGroup
	accs   []aggAcc
	bytes  int64
	err    error
	// What a worker read itself; see fileBatch.span.
	scanned   uint64
	readBytes int64
	// more says that the rest of the span follows once this part is consumed,
	// and before how many rows of the span were in the parts before it.
	more   bool
	before int
	at     uint64          // parts of the span before this one
	reader *fileSpanReader // hands the part over when it is full
}

// spanPartBits leaves room in a key for the parts of one span.
const spanPartBits = 24

// key orders parts as they are consumed. It names the arena generation that
// holds a part's rows.
func (part *filePartial) key() uint64 { return part.seq<<spanPartBits + part.at }

type fileRow struct {
	values  []scalar
	order   []scalar
	ordinal uint64
}

type fileGroup struct {
	key     string
	scalars []scalar
	accs    []aggAcc
	first   uint64
	bytes   int64
}

type filePartialMode uint8

const (
	filePartialDetached       filePartialMode = iota // worker rows outlive the batch
	filePartialBorrowed                              // synchronous consumer owns cells before reuse
	filePartialOrdered                               // synchronous consumer, certified primary order
	filePartialOrderedCovered                        // ordered and native bounds cover the predicate
)

// makeFilePartial reduces one batch of raw documents. Workers detach rows
// into an arena because the batch can be reused before the consumer finishes.
// Synchronous small scans borrow scalar bytes until immediate materialization;
// certified primary order also avoids sorting and copying ordering columns.
func (p *plan) makeFilePartial(
	batch fileBatch,
	w *Workspace,
	docs *store.Segment,
	slots []fileSlot,
	arena *fileArena,
	budget *aggregateBudget,
	mode filePartialMode,
) filePartial {
	part := filePartial{seq: batch.seq}
	if err := w.checkCanceled(); err != nil {
		part.err = err
		return part
	}
	if path, lit, ok := p.scalarCountPath(); ok {
		if fast, handled := p.makeFileRawScalarPartial(
			batch, w, slots, path.name, lit,
		); handled {
			return fast
		}
	}
	slot := &slots[batch.seq%uint64(len(slots))]
	if mode != filePartialDetached {
		if fast, handled := p.makeFileRawRowsPartial(
			batch, w, slot, arena, mode,
		); handled {
			return fast
		}
	}
	// The batch Segment carries no postings, and that is a decision, not an
	// omission. Postings are an inverted index over a Segment's top-level keys
	// and scalars; building one costs a hash and a bucket append per member of
	// every document, and this Segment is probed exactly once and then dropped,
	// so the build can never amortize. The filtered-count benchmark covers the
	// most favorable pruning case and still makes the temporary index slower
	// and allocation-heavy; exact results live in docs/performance.md. Real
	// pushdown happens before the scan, against the snapshot's persistent
	// indexes (fileCandidateMasks); once a batch is in hand the compiled
	// predicate's single pass over at most BatchRows rows is already cheaper
	// than indexing them. Candidate selection and the full scan return the same
	// rows by construction, so this changes cost only.
	docs.Reset()
	if mode != filePartialDetached {
		docs.Reserve(batch.docs.Len(), int(batch.bytes), batch.docs.Len()*16)
	}
	ctx := &w.ctx
	if err := ctx.index(batch.docs, docs, w); err != nil {
		part.err = err
		return part
	}
	if path, lit, ok := p.scalarCountPath(); ok {
		w.raws = resize(w.raws, 1)
		raws := w.ctx.cache.AppendField(w.raws[0][:0], docs, path.name)
		w.raws[0] = raws
		w.text = w.text[:0]
		count := 0
		for row, raw := range raws {
			if err := cancellationCheckpoint(w.cancel, row); err != nil {
				part.err = err
				return part
			}
			if rawEqualsScalar(raw, lit, &w.text) {
				count++
			}
		}
		accs := resize(slot.accs, len(p.columns))
		resetAggs(accs)
		for i := range accs {
			accs[i].count = count
		}
		slot.accs, part.accs = accs, accs
		part.bytes = int64(len(accs)) * aggAccStructBytes
		return part
	}
	if err := ctx.extract(p, nil, w); err != nil {
		part.err = err
		return part
	}
	return p.reduceFilePartial(part, batch, w, slot, arena, budget, mode)
}

// index points ctx at rows, parsed into docs.
func (ctx *execCtx) index(rows *tableaccess.RowBatch, docs *store.Segment, w *Workspace) error {
	for row := range rows.Len() {
		if err := cancellationCheckpoint(w.cancel, row); err != nil {
			return err
		}
		if _, err := docs.Append(rows.Doc(row)); err != nil {
			return err
		}
	}
	w.text = w.text[:0]
	w.groupKey = w.groupKey[:0]
	ctx.s, ctx.rows = docs, docs.Len()
	return nil
}

// reduceFilePartial filters the rows extracted into w.ctx and folds them into
// part, which is new or what this function returned for rows before them.
func (p *plan) reduceFilePartial(
	part filePartial,
	batch fileBatch,
	w *Workspace,
	slot *fileSlot,
	arena *fileArena,
	budget *aggregateBudget,
	mode filePartialMode,
) filePartial {
	ctx := &w.ctx
	if err := w.checkCanceled(); err != nil {
		part.err = err
		return part
	}
	var (
		selected []int
		err      error
	)
	if mode == filePartialOrderedCovered {
		selected = w.selected[:0]
		for row := range ctx.rows {
			selected = append(selected, row)
		}
		w.selected = selected
	} else {
		selected, err = p.selectRows(ctx, nil, false, w)
		if err != nil {
			part.err = err
			return part
		}
	}
	if err := w.eval.firstError(); err != nil {
		part.err = err
		return part
	}
	switch {
	case p.grouped:
		byKey := &slot.byKey
		if len(part.groups) == 0 {
			byKey.reset()
		}
		prev := slot.groups
		groups := prev[:len(part.groups)]
		for at, row := range selected {
			if err := cancellationCheckpoint(w.cancel, at); err != nil {
				part.err = err
				return part
			}
			// The grown key buffer goes back into the Workspace. Building the
			// key into w.groupKey[:0] and dropping the result meant every row
			// re-grew the encoding from zero capacity — one to two allocations
			// per grouped row, which no amount of Exec reuse could warm away
			// because nothing retained what the growth bought.
			w.groupKey = p.groupKey(w.groupKey[:0], ctx, row)
			h := keyhash.Bytes(w.groupKey)
			id, pos, ok := byKey.lookupBytesSlot(w.groupKey, h, groups)
			if !ok {
				id = len(groups)
				// One copy serves both the lookup key and the group's own
				// key. Copying twice stored the same bytes twice for every
				// distinct group in every batch.
				key, arenaErr := arena.takeString(w.groupKey)
				if arenaErr != nil {
					part.err = arenaErr
					return part
				}
				g := fileGroup{key: key, first: batch.base + uint64(row)}
				g.scalars, g.bytes, arenaErr = ownScalars(
					arena, ctx, row, nil, nil, p.groupCols,
				)
				if arenaErr != nil {
					part.err = arenaErr
					return part
				}
				g.accs, arenaErr = arena.takeAccs(len(p.columns))
				if arenaErr != nil {
					part.err = arenaErr
					return part
				}
				g.bytes += int64(len(g.key)) + int64(len(g.accs))*aggAccStructBytes + 64
				groups = append(groups, g)
				byKey.insertAt(pos, h, id)
				part.bytes += g.bytes
			}
			if err := p.accumulate(groups[id].accs, ctx, row, budget); err != nil {
				part.err = err
				return part
			}
		}
		// Entries past this batch's group count still hold the previous
		// batch's key, detached scalars, and accumulators. Truncating alone
		// leaves them reachable through the retained capacity, so every ring
		// slot would pin one stale group set for the Exec's whole lifetime;
		// clearing releases them and keeps the storage.
		clearTail(prev, len(groups))
		slot.groups, part.groups = groups, groups
	case p.singleRow:
		accs := part.accs
		if accs == nil {
			accs = resize(slot.accs, len(p.columns))
			resetAggs(accs)
		}
		if err := p.accumulateColumnBatch(accs, ctx, selected, false, budget, w); err != nil {
			part.err = err
			return part
		}
		slot.accs, part.accs = accs, accs
		part.bytes = int64(len(accs)) * aggAccStructBytes
	default:
		return p.makeFileRowsPartial(part, selected, ctx, batch, slot, arena, mode, w)
	}
	return part
}

// makeFileRawScalarPartial is the no-tape lane for a durable COUNT(*) over a
// single top-level scalar equality. The durable source has already validated
// each JSON value, so the common flat-object shape needs only one pass over the
// member/value stream; it does not need a temporary Segment or a column of
// RawValues. A document with an escaped key is handed back to the ordinary
// path, because its decoded spelling may equal the query key.
func (p *plan) makeFileRawScalarPartial(
	batch fileBatch,
	w *Workspace,
	slots []fileSlot,
	key string,
	lit scalar,
) (filePartial, bool) {
	part := filePartial{seq: batch.seq}
	slot := &slots[batch.seq%uint64(len(slots))]
	w.text = w.text[:0]
	count := 0
	for row := range batch.docs.Len() {
		if err := cancellationCheckpoint(w.cancel, row); err != nil {
			part.err = err
			return part, true
		}
		matched, complete := rawTopLevelScalarMatch(
			batch.docs.Doc(row), key, lit, &w.text,
		)
		if !complete {
			return filePartial{}, false
		}
		if matched {
			count++
		}
	}
	accs := resize(slot.accs, len(p.columns))
	resetAggs(accs)
	for i := range accs {
		accs[i].count = count
	}
	slot.accs, part.accs = accs, accs
	part.bytes = int64(len(accs)) * aggAccStructBytes
	return part, true
}

// A fileArena is one batch's bump storage for everything its partial detaches
// and hands to the consumer: the scalar bytes of projected rows and group keys,
// the scalar headers addressing them, and the group accumulators.
//
// The consumer holds what it is given until the execution materializes its
// Result, and that retention is the reason to own the storage rather than an
// argument against it: "the consumer keeps it" says the bytes must outlive the
// batch ring, not that they must be bought fresh. Before these arenas existed a
// projected row cost two allocations and a distinct group four, per row and per
// batch — 1,564 and 6,784 allocations on the two shapes the alloc test measures,
// which no amount of Exec reuse could warm away because nothing retained what
// they bought.
//
// Growth replaces the backing array rather than copying it: views already handed
// out keep pointing at the superseded array, which stays alive exactly as long
// as the rows referencing it do, and the successor starts empty. The successor
// is sized to hold everything handed out since the arena was last rewound, not
// merely the request that overflowed, so a batch that needs the same total again
// finds it in one array instead of growing through the same sequence forever.
type fileArena struct {
	bytes []byte
	heads []scalar
	accs  []aggAcc
	// used is how many bytes this array and every array it superseded have
	// handed out since the last rewind. It is the growth target; see above.
	used int
	// seq is the key of the part whose storage this is, and live says whether it
	// holds any. See fileArenaSet.
	seq  uint64
	live bool
}

// A fileArenaSet is one worker's arena generations, one per batch in flight.
//
// A single bump arena per worker cannot work, and the reason is worth stating
// because the obvious repair does not work either. The arena has to be rewound
// somewhere, or a LIMIT over a large corpus accumulates every row it ever
// discarded; but a worker's storage may only be rewound once the consumer has
// dropped every row in it, and the newest thing in a single arena is always the
// batch the worker just finished — which is by construction one the consumer has
// not reached. A rewind conditioned on that never fires when the pipeline is
// busy: the race-detector regression test showed retention depending on whether
// the scheduler happened to leave workers idle. A bound that holds only when
// the machine is not busy is not a bound; measured provenance lives in
// docs/performance.md.
//
// Giving each batch its own generation makes the question answerable. A
// generation is reusable once the consumer's drop frontier has passed the batch
// it belongs to, which is a fact about that batch alone and becomes true in
// finite time for every one of them. Sets grow to the number of generations
// actually in flight: for a shape that drops — a spill, or an unordered LIMIT's
// trim — that is a handful, and for one that never drops it is one per batch,
// which is correct, because such an execution really does retain every row it
// selected. Either way the set is retained by the Exec, so the next execution of
// the same shape reuses all of them and allocates nothing.
type fileArenaSet struct {
	gens []fileArena
	at   int
	// full is the drop frontier at which every generation was in use, or -1.
	full int64
}

// reset marks every generation free for a new execution. The buffers keep their
// capacity; each is rewound when begin hands it out.
func (s *fileArenaSet) reset() {
	for i := range s.gens {
		s.gens[i].live = false
	}
	s.at, s.full = 0, -1
}

// begin returns the generation batch seq will pack into, given the consumer's
// drop frontier. It prefers a generation the consumer has finished with, and
// adds one only when every existing generation still holds rows someone can
// read.
//
// The scan starts after the generation used last so that the set is walked in
// age order, which is the order generations become reusable in: the oldest is
// the likeliest to have been dropped.
func (s *fileArenaSet) begin(seq, dropped uint64) *fileArena {
	for i := range s.gens {
		if s.full == int64(dropped) {
			break // nothing was dropped since the last look
		}
		at := (s.at + 1 + i) % len(s.gens)
		g := &s.gens[at]
		if g.live && g.seq >= dropped {
			continue
		}
		s.at = at
		g.rewind()
		g.seq, g.live = seq, true
		return g
	}
	s.full = int64(dropped)
	s.gens = append(s.gens, fileArena{seq: seq, live: true})
	s.at = len(s.gens) - 1
	return &s.gens[s.at]
}

// retained is how many bytes the set's generations hold, for the tests that
// assert the bound.
func (s *fileArenaSet) retained() int {
	n := 0
	for i := range s.gens {
		n += cap(s.gens[i].bytes)
	}
	return n
}

// rewind empties one generation.
//
// The stale headers past the new length are deliberately not cleared. Every
// pointer a detached scalar holds points into this generation's own byte
// storage, so once its capacity has converged and no array is being superseded,
// a stale header pins nothing the generation was not keeping anyway — and
// clearing would cost a pass over the whole high-water frontier on every batch.
func (a *fileArena) rewind() {
	a.bytes, a.heads, a.accs = a.bytes[:0], a.heads[:0], a.accs[:0]
	a.used = 0
}

// takeBytes reserves exactly n bytes and returns them as an empty slice capped
// at n, so appends into it land in the arena and cannot be seen past their
// reservation. The exact capping is what lets one reservation serve a whole row:
// see ownScalarInto for why the storage a row is packed into must never move
// while the row is being packed.
func (a *fileArena) takeBytes(n int) ([]byte, error) {
	if n < 0 || a.used > int(^uint(0)>>1)-n {
		return nil, fmt.Errorf("query: durable result arena byte size overflows int")
	}
	nextUsed := a.used + n
	nextCapacity := cap(a.bytes)
	if cap(a.bytes)-len(a.bytes) < n {
		nextCapacity = growCap(cap(a.bytes), nextUsed)
	}
	a.used = nextUsed
	if cap(a.bytes)-len(a.bytes) < n {
		a.bytes = make([]byte, 0, nextCapacity)
	}
	at := len(a.bytes)
	a.bytes = a.bytes[:at+n]
	return a.bytes[at : at : at+n], nil
}

// reserveHeads ensures n more scalar headers fit without extending the active
// span. It lets a batch reserve once before any returned row can pin the
// current array; takeHeads remains the per-row partitioning operation.
func (a *fileArena) reserveHeads(n int) error {
	if n < 0 || len(a.heads) > int(^uint(0)>>1)-n {
		return fmt.Errorf("query: durable result scalar arena overflows int")
	}
	required := len(a.heads) + n
	nextCapacity := cap(a.heads)
	if cap(a.heads)-len(a.heads) < n {
		nextCapacity = growCap(cap(a.heads), required)
	}
	if cap(a.heads)-len(a.heads) < n {
		a.heads = make([]scalar, 0, nextCapacity)
	}
	return nil
}

// takeHeads reserves n scalar headers. Their contents are whatever a previous
// batch left; every caller fills each header it takes before anyone reads it.
func (a *fileArena) takeHeads(n int) ([]scalar, error) {
	if err := a.reserveHeads(n); err != nil {
		return nil, err
	}
	at := len(a.heads)
	a.heads = a.heads[:at+n]
	return a.heads[at : at+n : at+n], nil
}

// takeAccs reserves n zeroed accumulators. These are zeroed where the headers
// are not, because an accumulator is folded into rather than assigned, so a
// previous batch's tallies would be counted as this one's.
func (a *fileArena) takeAccs(n int) ([]aggAcc, error) {
	if n < 0 || len(a.accs) > int(^uint(0)>>1)-n {
		return nil, fmt.Errorf("query: durable result aggregate arena overflows int")
	}
	required := len(a.accs) + n
	nextCapacity := cap(a.accs)
	if cap(a.accs)-len(a.accs) < n {
		nextCapacity = growCap(cap(a.accs), required)
	}
	if cap(a.accs)-len(a.accs) < n {
		a.accs = make([]aggAcc, 0, nextCapacity)
	}
	at := len(a.accs)
	a.accs = a.accs[:at+n]
	out := a.accs[at : at+n : at+n]
	resetAggs(out)
	return out, nil
}

// takeString copies src into the arena and returns it as a string. The result is
// used as a map key by both the per-batch group index and the consumer's group
// frontier, so it stays valid exactly as long as the generation does — which is
// until the consumer has dropped the batch, and every map holding such a key is
// cleared by the same drop.
func (a *fileArena) takeString(src []byte) (string, error) {
	dst, err := a.takeBytes(len(src))
	if err != nil {
		return "", err
	}
	return byteview.String(append(dst, src...)), nil
}

// ownScalars detaches one row's scalars — the value column of each entry in
// cols, then of each entry in order, then each of groupCols — into a single
// span of the worker's scalar headers backed by a single span of its byte
// arena, and reports the retained size the spill accounting charges for them.
// Callers pass the two roles they have: a projected row passes cols and order,
// a group passes groupCols.
//
// Packing is what makes it worth having: the headers and the bytes are one
// reservation each regardless of how many columns a row projects or orders by,
// and the byte span is sized exactly, in one sizing pass, from the same aliasing
// tests ownScalarInto applies — so the two passes cannot disagree and overrun
// the reservation. Sizing exactly also means the span is never grown, which is
// the invariant the returned views depend on: a later append that moved it would
// silently repoint every scalar handed out for an earlier column of the row.
func ownScalars(
	a *fileArena,
	ctx *execCtx,
	row int,
	cols []planColumn,
	order []planOrder,
	groupCols []int,
) ([]scalar, int64, error) {
	n := len(cols) + len(order) + len(groupCols)
	if n == 0 {
		return nil, 0, nil
	}
	need := 0
	for i := range cols {
		if cols[i].value >= 0 {
			need += scalarOwnBytes(ctx.values[cols[i].value][row])
		}
	}
	for i := range order {
		need += scalarOwnBytes(ctx.values[order[i].value][row])
	}
	for _, col := range groupCols {
		need += scalarOwnBytes(ctx.values[col][row])
	}
	// A zero-length reservation still has to be non-nil, so that a scalar whose
	// raw bytes are empty but not nil keeps that shape — Cell.JSON distinguishes
	// the two. Hence the floor of one byte.
	arena, err := a.takeBytes(max(need, 1))
	if err != nil {
		return nil, 0, err
	}
	out, err := a.takeHeads(n)
	if err != nil {
		return nil, 0, err
	}
	out = out[:0]
	for i := range cols {
		var s scalar
		if cols[i].value >= 0 {
			arena, s = ownScalarInto(arena, ctx.values[cols[i].value][row])
		}
		out = append(out, s)
	}
	for i := range order {
		var s scalar
		arena, s = ownScalarInto(arena, ctx.values[order[i].value][row])
		out = append(out, s)
	}
	for _, col := range groupCols {
		var s scalar
		arena, s = ownScalarInto(arena, ctx.values[col][row])
		out = append(out, s)
	}
	return out, int64(n)*scalarStructBytes + int64(need), nil
}

// repackRow re-detaches a surviving row into a, so that the storage a worker
// packed it into can be abandoned. It is ownScalars applied to an already
// detached row rather than to a batch column, and it holds the same invariant:
// the byte span is sized exactly first, so it is never grown while the views
// into it are being handed out.
func repackRow(a *fileArena, r fileRow) (fileRow, error) {
	n := len(r.values) + len(r.order)
	if n == 0 {
		return r, nil
	}
	need := 0
	for _, s := range r.values {
		need += scalarOwnBytes(s)
	}
	for _, s := range r.order {
		need += scalarOwnBytes(s)
	}
	arena, err := a.takeBytes(max(need, 1))
	if err != nil {
		return fileRow{}, err
	}
	out, err := a.takeHeads(n)
	if err != nil {
		return fileRow{}, err
	}
	out = out[:0]
	for _, s := range r.values {
		var d scalar
		arena, d = ownScalarInto(arena, s)
		out = append(out, d)
	}
	for _, s := range r.order {
		var d scalar
		arena, d = ownScalarInto(arena, s)
		out = append(out, d)
	}
	values := len(r.values)
	return fileRow{
		values:  out[:values:values],
		order:   out[values:len(out):len(out)],
		ordinal: r.ordinal,
	}, nil
}

// A classified scalar's fields overlap: classifyRawInto gives a number the same
// slice for num and raw, and gives an unescaped string an sval that points
// inside raw, between the quotes. Detaching each field independently would
// therefore store a number's digits twice and an unescaped string's content
// twice. Copying raw once and re-deriving the views that came from it keeps
// every field's contents identical while copying each byte once.
//
// The alias tests are exact rather than heuristic. A number's num is raw by
// construction, checked by pointer identity. An unescaped string is exactly its
// raw bytes minus the two quotes, and any escape shrinks the decoded form by at
// least one byte, so len(sval)+2 == len(raw) holds precisely when no escape was
// resolved — which is the only case where sval points into raw. An escaped
// string's sval lives in the classification arena and is detached on its own.
//
// They are functions rather than inline expressions because three places must
// agree on them exactly: the sizing pass, the packing pass, and the spill
// accounting. A disagreement between the first two would overrun a row's arena
// and silently repoint scalars already handed out; a disagreement with the
// third would mis-budget the spill threshold.
func numAliasesRaw(s scalar) bool {
	return len(s.num) != 0 && len(s.num) == len(s.raw) && &s.num[0] == &s.raw[0]
}

func svalAliasesRaw(s scalar) bool {
	return s.kind == kindString && len(s.raw) == len(s.sval)+2
}

// scalarOwnBytes is the number of arena bytes detaching s copies.
func scalarOwnBytes(s scalar) int {
	n := len(s.raw)
	if !numAliasesRaw(s) {
		n += len(s.num)
	}
	if !svalAliasesRaw(s) {
		n += len(s.sval)
	}
	return n
}

// ownScalarInto detaches s from the document it was classified against, so it
// can outlive the batch that produced it, by packing the bytes it must own into
// arena. It returns the extended arena and the detached scalar.
//
// The caller must have reserved scalarOwnBytes(s) of spare capacity: the views
// returned for earlier scalars point into arena, so an append that grew it
// would leave them addressing freed storage. Reserving exactly what the whole
// row needs up front is what makes one allocation serve every column of a row.
func ownScalarInto(arena []byte, s scalar) ([]byte, scalar) {
	numAliases, svalAliases := numAliasesRaw(s), svalAliasesRaw(s)
	raw := arena
	if s.raw != nil {
		arena, raw = appendArena(arena, s.raw)
	} else {
		raw = nil
	}
	s.raw = raw
	switch {
	case numAliases:
		s.num = raw
	case s.num != nil:
		arena, s.num = appendArena(arena, s.num)
	}
	switch {
	case svalAliases:
		s.sval = byteview.String(raw[1 : len(raw)-1])
	case s.sval != "":
		var view []byte
		arena, view = appendArena(arena, byteview.Bytes(s.sval))
		s.sval = byteview.String(view)
	}
	return arena, s
}

// appendArena copies src onto arena and returns the extended arena together
// with a capacity-clipped view of the copy, so a later append into the arena
// can never be seen through the view.
func appendArena(arena, src []byte) ([]byte, []byte) {
	start := len(arena)
	arena = append(arena, src...)
	return arena, arena[start:len(arena):len(arena)]
}

// The struct sizes the spill accounting charges. They are constants rather
// than unsafe.Sizeof so this package keeps no unsafe scope of its own;
// TestSpillAccountingStructSizes asserts they still match the real layouts, so
// a field added to either type cannot silently un-budget the spill threshold.
//
// The previous constant here was 48 for both, which under-charged a scalar by
// 40 bytes and made a spill trigger at roughly twice its configured target.
//
// Each size is the 32-bit layout plus the extra bytes 64-bit words and
// alignment add; wordIs64 is 1 on a 64-bit target and 0 otherwise.
const (
	wordIs64           = bits.UintSize / 64
	scalarStructBytes  = 48 + 40*wordIs64
	fileRowStructBytes = 32 + 24*wordIs64
	aggAccStructBytes  = 52 + (64-52)*wordIs64
)

// scalarBytes is the retained size of one detached scalar: the struct itself
// plus the storage ownScalar cloned for it. num and sval are counted only when
// they are separate allocations, mirroring ownScalar's aliasing exactly, so the
// spill threshold reflects bytes actually held.
func scalarBytes(s scalar) int64 {
	return int64(scalarStructBytes) + int64(scalarOwnBytes(s))
}

func rowBytes(r fileRow) int64 {
	n := int64(fileRowStructBytes)
	for _, s := range r.values {
		n += scalarBytes(s)
	}
	for _, s := range r.order {
		n += scalarBytes(s)
	}
	return n
}

func fileResultPayloadBytes(r fileRow) (int64, bool) {
	var bytes int64
	for i := range r.values {
		add := resultCellPayloadBytes(cellFromScalar(r.values[i]))
		if add < 0 || bytes > int64(^uint64(0)>>1)-add {
			return 0, false
		}
		bytes += add
	}
	return bytes, true
}

func estimateRows(rows []fileRow) int64 {
	var n int64
	for i := range rows {
		n += rowBytes(rows[i])
	}
	return n
}

func mergeAggs(
	dst, src []aggAcc,
	columns []planColumn,
	budget *aggregateBudget,
) error {
	for i := range dst {
		d := &dst[i]
		s := src[i]
		d.count += s.count
		if !s.hasNumber() {
			continue
		}
		switch columns[i].agg {
		case aggSum, aggAvg:
			if s.flags&aggFlagFloat8 != 0 {
				// Partial float8 sums combine by float8pl, as PostgreSQL's
				// parallel float8_combine does.
				if err := d.addFloat(math.Float64frombits(uint64(s.smallCoeff)), s.numN); err != nil {
					return err
				}
				continue
			}
			d.noteScale(s.dscale)
			if d.flags&aggFlagOverflow == 0 && s.flags&aggFlagOverflow == 0 && s.flags&aggFlagInlineSum != 0 {
				if err := d.lease.reserve(budget, aggregateAccBaseBytes); err != nil {
					return err
				}
				if d.flags&aggFlagInlineSum == 0 {
					d.flags |= aggFlagInlineSum
					d.smallCoeff = s.smallCoeff
					d.smallScale = s.smallScale
					d.numN = s.numN
					continue
				}
				if sum, scale, ok := addSmallDecimals(d.smallCoeff, d.smallScale, s.smallCoeff, s.smallScale); ok {
					d.smallCoeff = sum
					d.smallScale = scale
					d.numN += s.numN
					continue
				}
			}
			dn, err := d.number(budget)
			if err != nil {
				return err
			}
			if s.flags&aggFlagOverflow == 0 && s.flags&aggFlagInlineSum != 0 {
				if err := dn.sum.addCompact(s.smallCoeff, s.smallScale, intDigits64(s.smallCoeff), &d.lease, budget); err != nil {
					return err
				}
				dn.n += s.numN
			} else if s.num != nil {
				if err := dn.sum.addSum(&s.num.sum, &d.lease, budget); err != nil {
					return err
				}
				dn.n += s.num.n
			}
		case aggMin, aggMax:
			if err := d.mergeExtreme(columns[i].agg, ExtremeOrderOf(columns[i].argType), &s, budget); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *plan) compareFileRows(a, b fileRow) int {
	for i, o := range p.order {
		c := compareOrderedScalar(a.order[i], b.order[i], o.dir)
		if c != 0 {
			return c
		}
	}
	return compareFileOrdinal(a, b)
}

func compareFileOrdinal(a, b fileRow) int {
	switch {
	case a.ordinal < b.ordinal:
		return -1
	case a.ordinal > b.ordinal:
		return 1
	default:
		return 0
	}
}

func (p *plan) compareFileGroups(a, b fileGroup) int {
	for _, o := range p.order {
		c := compareOrderedScalar(a.scalars[o.slot], b.scalars[o.slot], o.dir)
		if c != 0 {
			return c
		}
	}
	switch {
	case a.first < b.first:
		return -1
	case a.first > b.first:
		return 1
	default:
		return 0
	}
}

func (p *plan) compareResultGroups(a, b fileGroup) int {
	if len(p.order) != 0 {
		return p.compareFileGroups(a, b)
	}
	switch {
	case a.first < b.first:
		return -1
	case a.first > b.first:
		return 1
	default:
		return 0
	}
}

func (p *plan) resultLimit() int {
	if p.hasLimit {
		return p.limit
	}
	return -1
}

func (p *plan) fileRowResultInto(result Result, rows []fileRow, cancel *CancelFlag) (Result, error) {
	if err := cancellationError(cancel); err != nil {
		return result, err
	}
	if err := prepareResult(&result, p, len(rows)); err != nil {
		return result, err
	}
	for row := range rows {
		if err := cancellationCheckpoint(cancel, row); err != nil {
			return result, err
		}
		if err := result.fillFileRow(row, rows[row]); err != nil {
			return result, err
		}
	}
	return result, nil
}

func (result *Result) fillFileRow(row int, src fileRow) error {
	for col := range result.Columns {
		cell := cellFromScalar(src.values[col])
		if err := result.admitResultCell(cell); err != nil {
			return err
		}
		result.Columns[col].Cells[row] = result.ownFileCell(cell)
	}
	return nil
}

func (p *plan) fileGroupResultInto(
	result Result,
	groups []fileGroup,
	w *Workspace,
) (Result, error) {
	if err := w.checkCanceled(); err != nil {
		return result, err
	}
	if p.hasLimit && p.limit < len(groups) {
		var topErr error
		groups, topErr = topNFuncCancelable(groups, p.limit, w.cancel, p.compareResultGroups)
		if topErr != nil {
			return result, topErr
		}
	} else {
		slices.SortStableFunc(groups, p.compareResultGroups)
		if err := w.checkCanceled(); err != nil {
			return result, err
		}
	}
	if p.hasLimit && len(groups) > p.limit {
		groups = groups[:p.limit]
	}
	if err := prepareResult(&result, p, len(groups)); err != nil {
		return result, err
	}
	for row := range groups {
		if err := cancellationCheckpoint(w.cancel, row); err != nil {
			return result, err
		}
		if err := p.fillAggregateCells(&result, row, groups[row].accs, groups[row].scalars, w); err != nil {
			return result, err
		}
		for column := range result.Columns {
			result.Columns[column].Cells[row] =
				result.ownFileCell(result.Columns[column].Cells[row])
		}
	}
	return result, nil
}

// Flat binary spill codec: zero-reflection length-prefixed framing with magic
// headers and fail-closed validation on every record.
var (
	spillRowsMagic   = [4]byte{'V', 'S', 'R', 1}
	spillGroupsMagic = [4]byte{'V', 'S', 'G', 1}
)

const (
	spillScalarKindMask       byte = 0x0f
	spillScalarBoolTrue       byte = 0x10
	spillScalarIsInt          byte = 0x20
	spillScalarRawIsNum       byte = 0x40
	spillScalarHasRaw         byte = 0x80
	spillAggModeNone          byte = 0
	spillAggModeInline        byte = 1
	spillAggModeNumber        byte = 2
	spillAggModeInlineExtreme byte = 3
	spillAggModeFloat8        byte = 4
	spillNumFlagSumSet        byte = 1 << 0
	spillNumFlagSumIsBig      byte = 1 << 1
)

func appendSpillBytes(dst, b []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(b)))
	return append(dst, b...)
}

func appendSpillString(dst []byte, s string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

func appendSpillScalar(dst []byte, s scalar) []byte {
	tag := byte(s.kind)
	switch s.kind {
	case kindNull:
		return append(dst, tag)
	case kindBool:
		if s.bval {
			tag |= spillScalarBoolTrue
		}
		return append(dst, tag)
	case kindNumber:
		if s.isInt {
			tag |= spillScalarIsInt
		}
		if len(s.raw) > 0 && equalBytes(s.raw, s.num) {
			tag |= spillScalarRawIsNum
		} else if len(s.raw) > 0 {
			tag |= spillScalarHasRaw
		}
		var digits [20]byte
		if s.isInt && len(s.num) == 0 {
			// An integer read from a column has no spelling of its own.
			s.num = strconv.AppendInt(digits[:0], s.ival, 10)
			tag |= spillScalarRawIsNum
		}
		dst = append(dst, tag)
		if s.isInt {
			dst = binary.AppendVarint(dst, s.ival)
		}
		dst = appendSpillBytes(dst, s.num)
		if tag&spillScalarHasRaw != 0 {
			dst = appendSpillBytes(dst, s.raw)
		}
		return dst
	case kindString:
		if len(s.raw) > 0 {
			tag |= spillScalarHasRaw
		}
		dst = append(dst, tag)
		dst = appendSpillString(dst, s.sval)
		if tag&spillScalarHasRaw != 0 {
			dst = appendSpillBytes(dst, s.raw)
		}
		return dst
	case kindContainer:
		dst = append(dst, tag)
		return appendSpillBytes(dst, s.raw)
	default:
		return append(dst, tag)
	}
}

func appendSpillRow(dst []byte, r fileRow) []byte {
	dst = binary.AppendUvarint(dst, r.ordinal)
	dst = binary.AppendUvarint(dst, uint64(len(r.values)))
	for i := range r.values {
		dst = appendSpillScalar(dst, r.values[i])
	}
	dst = binary.AppendUvarint(dst, uint64(len(r.order)))
	for i := range r.order {
		dst = appendSpillScalar(dst, r.order[i])
	}
	return dst
}

func appendSpillAgg(dst []byte, a aggAcc, numScratch *[]byte) []byte {
	dst = binary.AppendVarint(dst, int64(a.count))
	dst = binary.AppendUvarint(dst, uint64(a.dscale))
	if a.flags&aggFlagFloat8 != 0 {
		dst = append(dst, spillAggModeFloat8)
		dst = binary.AppendVarint(dst, int64(a.numN))
		return binary.AppendVarint(dst, a.smallCoeff)
	}
	if a.flags&aggFlagOverflow == 0 {
		if a.flags&aggFlagInlineSum != 0 {
			dst = append(dst, spillAggModeInline)
			dst = binary.AppendVarint(dst, int64(a.numN))
			dst = binary.AppendVarint(dst, a.smallCoeff)
			dst = binary.AppendVarint(dst, a.smallScale)
			return dst
		}
		if a.flags&aggFlagInlineExtreme != 0 {
			dst = append(dst, spillAggModeInlineExtreme)
			dst = binary.AppendVarint(dst, int64(a.numN))
			dst = binary.AppendVarint(dst, a.smallCoeff)
			return dst
		}
		if a.num == nil {
			return append(dst, spillAggModeNone)
		}
	}
	if a.num == nil {
		return append(dst, spillAggModeNone)
	}
	dst = append(dst, spillAggModeNumber)
	dst = binary.AppendVarint(dst, int64(a.num.n))
	var nf byte
	if a.num.sum.set {
		nf |= spillNumFlagSumSet
		if a.num.sum.big {
			nf |= spillNumFlagSumIsBig
		}
	}
	dst = append(dst, nf)
	if a.num.sum.set {
		if a.num.sum.big {
			*numScratch = a.num.sum.coeff.Append((*numScratch)[:0], 10)
			dst = appendSpillBytes(dst, *numScratch)
			*numScratch = a.num.sum.scale.Append((*numScratch)[:0], 10)
			dst = appendSpillBytes(dst, *numScratch)
		} else {
			dst = binary.AppendVarint(dst, a.num.sum.smallCoeff)
			dst = binary.AppendVarint(dst, a.num.sum.smallScale)
		}
	}
	return appendSpillScalar(dst, a.num.extreme)
}

func appendSpillGroup(dst []byte, g fileGroup, numScratch *[]byte) []byte {
	dst = appendSpillString(dst, g.key)
	dst = binary.AppendUvarint(dst, g.first)
	dst = binary.AppendVarint(dst, g.bytes)
	dst = binary.AppendUvarint(dst, uint64(len(g.scalars)))
	for i := range g.scalars {
		dst = appendSpillScalar(dst, g.scalars[i])
	}
	dst = binary.AppendUvarint(dst, uint64(len(g.accs)))
	for i := range g.accs {
		dst = appendSpillAgg(dst, g.accs[i], numScratch)
	}
	return dst
}

func writeSpillFrame(w *bufio.Writer, buf []byte) error {
	payloadLen := len(buf) - 4
	if uint64(payloadLen) > uint64(^uint32(0)) {
		return fmt.Errorf("query: spill record exceeds 4GiB frame limit")
	}
	binary.LittleEndian.PutUint32(buf[:4], uint32(payloadLen))
	_, err := w.Write(buf)
	return err
}

type spillFrameReader struct {
	r         *bufio.Reader
	remaining int64
	hdr       [4]byte
	buf       []byte
}

func openSpillFrameReader(f *os.File, wantMagic [4]byte) (spillFrameReader, error) {
	info, err := f.Stat()
	if err != nil {
		return spillFrameReader{}, err
	}
	// Group merges hold one reader per input run concurrently.
	size := 64 << 10
	if wantMagic == spillGroupsMagic {
		size = 8 << 10
	}
	fr := spillFrameReader{
		r:         bufio.NewReaderSize(f, size),
		remaining: info.Size(),
	}
	if fr.remaining < 4 {
		return spillFrameReader{}, fmt.Errorf("%w: truncated spill header", ErrSpillCorrupt)
	}
	var magic [4]byte
	if _, err := io.ReadFull(fr.r, magic[:]); err != nil {
		return spillFrameReader{}, fmt.Errorf("%w: %v", ErrSpillCorrupt, err)
	}
	if magic != wantMagic {
		return spillFrameReader{}, fmt.Errorf("%w: invalid spill stream header", ErrSpillCorrupt)
	}
	fr.remaining -= 4
	return fr, nil
}

func (fr *spillFrameReader) readFrame() ([]byte, error) {
	_, err := io.ReadFull(fr.r, fr.hdr[:])
	if err == io.EOF {
		return nil, io.EOF
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSpillCorrupt, err)
	}
	fr.remaining -= 4
	frameLen := int64(binary.LittleEndian.Uint32(fr.hdr[:]))
	if frameLen > fr.remaining || frameLen > int64(math.MaxInt) {
		return nil, fmt.Errorf(
			"%w: frame length %d exceeds remaining %d bytes",
			ErrSpillCorrupt, frameLen, fr.remaining,
		)
	}
	n := int(frameLen)
	if cap(fr.buf) < n {
		// Varints often grow by one byte as the merge advances. Readers
		// exchange frames, so round small capacities to a shared size.
		size := n
		if n < 1024 {
			size = (n + 63) &^ 63
		}
		fr.buf = make([]byte, n, size)
	} else {
		fr.buf = fr.buf[:n]
	}
	if _, err := io.ReadFull(fr.r, fr.buf); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSpillCorrupt, err)
	}
	fr.remaining -= frameLen
	return fr.buf, nil
}

type spillDecoder struct {
	b   []byte
	pos int
}

func (d *spillDecoder) readByte() (byte, error) {
	if d.pos >= len(d.b) {
		return 0, fmt.Errorf("%w: unexpected end of spill record", ErrSpillCorrupt)
	}
	v := d.b[d.pos]
	d.pos++
	return v, nil
}

func (d *spillDecoder) readUvarint() (uint64, error) {
	v, n := binary.Uvarint(d.b[d.pos:])
	if n <= 0 {
		return 0, fmt.Errorf("%w: invalid uvarint in spill record", ErrSpillCorrupt)
	}
	d.pos += n
	return v, nil
}

func (d *spillDecoder) readVarint() (int64, error) {
	v, n := binary.Varint(d.b[d.pos:])
	if n <= 0 {
		return 0, fmt.Errorf("%w: invalid varint in spill record", ErrSpillCorrupt)
	}
	d.pos += n
	return v, nil
}

func (d *spillDecoder) readBytes() ([]byte, error) {
	length, err := d.readUvarint()
	if err != nil {
		return nil, err
	}
	rem := uint64(len(d.b) - d.pos)
	if length > rem {
		return nil, fmt.Errorf("%w: truncated byte slice in spill record", ErrSpillCorrupt)
	}
	if length == 0 {
		return nil, nil
	}
	start := d.pos
	end := d.pos + int(length)
	d.pos = end
	return d.b[start:end:end], nil
}

func (d *spillDecoder) readString() (string, error) {
	b, err := d.readBytes()
	if err != nil || len(b) == 0 {
		return "", err
	}
	return byteview.String(b), nil
}

func (d *spillDecoder) readScalar() (scalar, error) {
	tag, err := d.readByte()
	if err != nil {
		return scalar{}, err
	}
	kind := scalarKind(tag & spillScalarKindMask)
	if kind > kindContainer {
		return scalar{}, fmt.Errorf("%w: invalid scalar kind %d", ErrSpillCorrupt, kind)
	}
	switch kind {
	case kindNull:
		if tag != byte(kindNull) {
			return scalar{}, fmt.Errorf("%w: invalid null scalar flags", ErrSpillCorrupt)
		}
		return scalar{kind: kindNull}, nil
	case kindBool:
		if tag&^(spillScalarKindMask|spillScalarBoolTrue) != 0 {
			return scalar{}, fmt.Errorf("%w: invalid bool scalar flags", ErrSpillCorrupt)
		}
		return scalar{kind: kindBool, bval: tag&spillScalarBoolTrue != 0}, nil
	case kindNumber:
		if tag&spillScalarBoolTrue != 0 || (tag&spillScalarRawIsNum != 0 && tag&spillScalarHasRaw != 0) {
			return scalar{}, fmt.Errorf("%w: invalid number scalar flags", ErrSpillCorrupt)
		}
		s := scalar{kind: kindNumber, isInt: tag&spillScalarIsInt != 0}
		if s.isInt {
			ival, err := d.readVarint()
			if err != nil {
				return scalar{}, err
			}
			s.ival = ival
		}
		num, err := d.readBytes()
		if err != nil {
			return scalar{}, err
		}
		if !validJSONNumber(byteview.String(num)) {
			return scalar{}, fmt.Errorf("%w: invalid JSON number", ErrSpillCorrupt)
		}
		s.num = num
		if tag&spillScalarRawIsNum != 0 {
			s.raw = num
		} else if tag&spillScalarHasRaw != 0 {
			raw, err := d.readBytes()
			if err != nil {
				return scalar{}, err
			}
			s.raw = raw
		}
		return s, nil
	case kindString:
		if tag&^(spillScalarKindMask|spillScalarHasRaw) != 0 {
			return scalar{}, fmt.Errorf("%w: invalid string scalar flags", ErrSpillCorrupt)
		}
		sval, err := d.readString()
		if err != nil {
			return scalar{}, err
		}
		s := scalar{kind: kindString, sval: sval}
		if tag&spillScalarHasRaw != 0 {
			raw, err := d.readBytes()
			if err != nil {
				return scalar{}, err
			}
			s.raw = raw
		}
		return s, nil
	case kindContainer:
		if tag != byte(kindContainer) {
			return scalar{}, fmt.Errorf("%w: invalid container scalar flags", ErrSpillCorrupt)
		}
		raw, err := d.readBytes()
		if err != nil {
			return scalar{}, err
		}
		return scalar{kind: kindContainer, raw: raw}, nil
	default:
		return scalar{}, fmt.Errorf("%w: invalid scalar kind %d", ErrSpillCorrupt, kind)
	}
}

func (d *spillDecoder) readAgg(kind aggKind, budget *aggregateBudget) (aggAcc, error) {
	count, err := d.readVarint()
	if err != nil {
		return aggAcc{}, err
	}
	if count < 0 || int64(int(count)) != count {
		return aggAcc{}, fmt.Errorf("%w: negative aggregate count", ErrSpillCorrupt)
	}
	dscale, err := d.readUvarint()
	if err != nil {
		return aggAcc{}, err
	}
	if dscale > math.MaxInt32 {
		return aggAcc{}, fmt.Errorf("%w: aggregate display scale out of range", ErrSpillCorrupt)
	}
	out := aggAcc{count: int(count), dscale: int32(dscale)}
	mode, err := d.readByte()
	if err != nil {
		return aggAcc{}, err
	}
	switch mode {
	case spillAggModeNone:
		return out, nil
	case spillAggModeInline:
		if kind != aggSum && kind != aggAvg {
			return aggAcc{}, fmt.Errorf("%w: inline numeric aggregate invalid for kind %d", ErrSpillCorrupt, kind)
		}
		numN, err := d.readVarint()
		if err != nil {
			return aggAcc{}, err
		}
		if numN < 0 || int64(int(numN)) != numN {
			return aggAcc{}, fmt.Errorf("%w: negative numeric aggregate count", ErrSpillCorrupt)
		}
		smallCoeff, err := d.readVarint()
		if err != nil {
			return aggAcc{}, err
		}
		smallScale, err := d.readVarint()
		if err != nil {
			return aggAcc{}, err
		}
		if err := out.lease.reserve(budget, aggregateAccBaseBytes); err != nil {
			return aggAcc{}, err
		}
		out.numN = int(numN)
		out.smallCoeff = smallCoeff
		out.smallScale = smallScale
		out.flags = aggFlagInlineSum
		return out, nil
	case spillAggModeFloat8:
		if kind != aggSum && kind != aggAvg {
			return aggAcc{}, fmt.Errorf("%w: float8 aggregate invalid for kind %d", ErrSpillCorrupt, kind)
		}
		numN, err := d.readVarint()
		if err != nil {
			return aggAcc{}, err
		}
		if numN < 0 || int64(int(numN)) != numN {
			return aggAcc{}, fmt.Errorf("%w: negative numeric aggregate count", ErrSpillCorrupt)
		}
		bits, err := d.readVarint()
		if err != nil {
			return aggAcc{}, err
		}
		out.numN = int(numN)
		out.smallCoeff = bits
		out.flags = aggFlagFloat8
		return out, nil
	case spillAggModeInlineExtreme:
		if kind != aggMin && kind != aggMax {
			return aggAcc{}, fmt.Errorf("%w: inline extreme aggregate invalid for kind %d", ErrSpillCorrupt, kind)
		}
		numN, err := d.readVarint()
		if err != nil {
			return aggAcc{}, err
		}
		if numN < 0 || int64(int(numN)) != numN {
			return aggAcc{}, fmt.Errorf("%w: negative numeric aggregate count", ErrSpillCorrupt)
		}
		extremeVal, err := d.readVarint()
		if err != nil {
			return aggAcc{}, err
		}
		if err := out.lease.reserve(budget, aggregateAccBaseBytes); err != nil {
			return aggAcc{}, err
		}
		out.numN = int(numN)
		out.smallCoeff = extremeVal
		out.flags = aggFlagInlineExtreme
		return out, nil
	case spillAggModeNumber:
		if kind != aggSum && kind != aggAvg && kind != aggMin && kind != aggMax {
			return aggAcc{}, fmt.Errorf("%w: numeric aggregate invalid for kind %d", ErrSpillCorrupt, kind)
		}
		numN, err := d.readVarint()
		if err != nil {
			return aggAcc{}, err
		}
		if numN < 0 || int64(int(numN)) != numN {
			return aggAcc{}, fmt.Errorf("%w: negative numeric aggregate count", ErrSpillCorrupt)
		}
		nf, err := d.readByte()
		if err != nil {
			return aggAcc{}, err
		}
		if nf&^(spillNumFlagSumSet|spillNumFlagSumIsBig) != 0 {
			return aggAcc{}, fmt.Errorf("%w: invalid numeric aggregate flags", ErrSpillCorrupt)
		}
		var coeffBytes, scaleBytes []byte
		var smallCoeff, smallScale int64
		sumSet := nf&spillNumFlagSumSet != 0
		sumBig := nf&spillNumFlagSumIsBig != 0
		if sumBig && !sumSet {
			return aggAcc{}, fmt.Errorf("%w: big flag without sum set", ErrSpillCorrupt)
		}
		if (kind == aggSum || kind == aggAvg) && numN > 0 && !sumSet {
			return aggAcc{}, fmt.Errorf("%w: missing sum for numeric aggregate", ErrSpillCorrupt)
		}
		if sumSet {
			if sumBig {
				coeffBytes, err = d.readBytes()
				if err != nil {
					return aggAcc{}, err
				}
				scaleBytes, err = d.readBytes()
				if err != nil {
					return aggAcc{}, err
				}
			} else {
				smallCoeff, err = d.readVarint()
				if err != nil {
					return aggAcc{}, err
				}
				smallScale, err = d.readVarint()
				if err != nil {
					return aggAcc{}, err
				}
			}
		}
		extreme, err := d.readScalar()
		if err != nil {
			return aggAcc{}, err
		}
		if (kind == aggMin || kind == aggMax) && numN > 0 && extreme.kind != kindNumber && extreme.kind != kindString {
			return aggAcc{}, fmt.Errorf("%w: min/max extreme of kind %d", ErrSpillCorrupt, extreme.kind)
		}
		payload := saturatedBytes(int64(len(coeffBytes)), int64(len(scaleBytes)))
		payload = saturatedBytes(payload, int64(len(extreme.num)+len(extreme.sval)))
		payload = saturatedBytes(payload, 32)
		need := saturatedBytes(aggregateAccBaseBytes, saturatedProduct(8, payload))
		if err := out.lease.reserve(budget, need); err != nil {
			return aggAcc{}, err
		}
		out.flags = aggFlagOverflow
		out.num = &numberAcc{n: int(numN)}
		if kind == aggMin || kind == aggMax {
			// The decoded extreme borrows the spill frame; the state owns a copy.
			copyAggregateExtreme(out.num, extreme)
		}
		if !sumSet {
			return out, nil
		}
		out.num.sum.set = true
		if !sumBig {
			out.num.sum.smallCoeff = smallCoeff
			out.num.sum.smallScale = smallScale
			out.num.sum.digits = intDigits64(smallCoeff)
			return out, nil
		}
		if _, ok := out.num.sum.coeff.SetString(byteview.String(coeffBytes), 10); !ok {
			return aggAcc{}, fmt.Errorf(
				"%w: invalid exact aggregate coefficient", ErrSpillCorrupt)
		}
		if _, ok := out.num.sum.scale.SetString(byteview.String(scaleBytes), 10); !ok {
			return aggAcc{}, fmt.Errorf(
				"%w: invalid exact aggregate exponent", ErrSpillCorrupt)
		}
		out.num.sum.big = true
		out.num.sum.normalizeBig()
		return out, nil
	default:
		return aggAcc{}, fmt.Errorf("%w: invalid aggregate mode %d", ErrSpillCorrupt, mode)
	}
}

func decodeSpillRow(frame []byte, wantCols, wantOrder int) (fileRow, error) {
	return decodeSpillRowInto(append([]byte(nil), frame...), make([]scalar, wantCols+wantOrder), wantCols, wantOrder)
}

// decodeSpillRowInto borrows the frame and caller-provided scalar storage.
func decodeSpillRowInto(frame []byte, scalars []scalar, wantCols, wantOrder int) (fileRow, error) {
	d := spillDecoder{b: frame}
	ordinal, err := d.readUvarint()
	if err != nil {
		return fileRow{}, err
	}
	nVals, err := d.readUvarint()
	if err != nil {
		return fileRow{}, err
	}
	if nVals != uint64(wantCols) {
		return fileRow{}, fmt.Errorf(
			"%w: row shape has %d values, want %d",
			ErrSpillCorrupt, nVals, wantCols,
		)
	}
	values := scalars[:wantCols]
	order := scalars[wantCols:]
	for i := range values {
		values[i], err = d.readScalar()
		if err != nil {
			return fileRow{}, err
		}
	}
	nOrder, err := d.readUvarint()
	if err != nil {
		return fileRow{}, err
	}
	if nOrder != uint64(wantOrder) {
		return fileRow{}, fmt.Errorf(
			"%w: row shape is %d values/%d order keys, want %d/%d",
			ErrSpillCorrupt, nVals, nOrder, wantCols, wantOrder,
		)
	}
	for i := range order {
		order[i], err = d.readScalar()
		if err != nil {
			return fileRow{}, err
		}
	}
	if d.pos != len(d.b) {
		return fileRow{}, fmt.Errorf("%w: trailing bytes in spill row", ErrSpillCorrupt)
	}
	return fileRow{values: values, order: order, ordinal: ordinal}, nil
}

// decodeSpillGroupInto borrows the frame and reuses the supplied headers.
func decodeSpillGroupInto(frame []byte, budget *aggregateBudget, columns []planColumn, wantScalars int, dst fileGroup) (fileGroup, error) {
	d := spillDecoder{b: frame}
	key, err := d.readString()
	if err != nil {
		return fileGroup{}, err
	}
	first, err := d.readUvarint()
	if err != nil {
		return fileGroup{}, err
	}
	bytes, err := d.readVarint()
	if err != nil {
		return fileGroup{}, err
	}
	if bytes < 0 {
		return fileGroup{}, fmt.Errorf("%w: negative group bytes", ErrSpillCorrupt)
	}
	nScalars, err := d.readUvarint()
	if err != nil {
		return fileGroup{}, err
	}
	if nScalars != uint64(wantScalars) {
		return fileGroup{}, fmt.Errorf(
			"%w: group shape has %d scalars, want %d",
			ErrSpillCorrupt, nScalars, wantScalars,
		)
	}
	scalars := dst.scalars
	if len(scalars) != wantScalars {
		scalars = make([]scalar, wantScalars)
	}
	for i := range scalars {
		scalars[i], err = d.readScalar()
		if err != nil {
			return fileGroup{}, err
		}
	}
	nAccs, err := d.readUvarint()
	if err != nil {
		return fileGroup{}, err
	}
	if nAccs != uint64(len(columns)) {
		return fileGroup{}, fmt.Errorf(
			"%w: group shape is %d scalars/%d accumulators, want %d/%d",
			ErrSpillCorrupt, nScalars, nAccs, wantScalars, len(columns),
		)
	}
	accs := dst.accs
	if len(accs) != len(columns) {
		accs = make([]aggAcc, len(columns))
	}
	for i := range accs {
		accs[i], err = d.readAgg(columns[i].agg, budget)
		if err != nil {
			return fileGroup{}, err
		}
	}
	if d.pos != len(d.b) {
		return fileGroup{}, fmt.Errorf("%w: trailing bytes in spill group", ErrSpillCorrupt)
	}
	return fileGroup{key: key, scalars: scalars, accs: accs, first: first, bytes: bytes}, nil
}

type spillRun struct {
	section *groupSection
	path    string
	size    int64
}

type spillManager struct {
	batch        [2]*groupBatch
	phase        int
	output       *spillOutput
	dir          string
	files        map[string]struct{}
	columns      []planColumn
	groupScalars int
	budget       *aggregateBudget
	limit        int64
	live         int64
	cancel       *CancelFlag
	// removeFile is a test seam for hostile-filesystem cleanup failures. A nil
	// hook is the production fast path and calls os.Remove directly.
	removeFile func(string) error
	// runs and size tally what this execution spilled, and are folded into
	// ExecStats when it ends. The manager counts into itself rather than
	// through a pointer to the caller's ExecStats because that pointer was the
	// last thing forcing a warm execution to allocate: an ExecStats is a
	// quarter-kilobyte struct, and addressing the local one made escape
	// analysis move it to the heap on every single call, spilling or not.
	runs uint64
	size int64
}

// newSpillManager reuses files as its live-run set. An execution that never
// spills — the overwhelming majority — must not pay for a map it never writes
// to, so the set is created on the first create and handed back by cleanup for
// the next execution to reuse.
func newSpillManager(
	dir string,
	files map[string]struct{},
	columns []planColumn,
	groupScalars int,
	budget *aggregateBudget,
	limit int64,
	cancel *CancelFlag,
) spillManager {
	manager := spillManager{
		dir: dir, files: files, columns: columns, groupScalars: groupScalars,
		budget: budget, limit: limit, cancel: cancel,
	}
	for path := range files {
		info, err := os.Stat(path)
		switch {
		case err == nil:
			manager.live = saturatedBytes(manager.live, info.Size())
		case errors.Is(err, os.ErrNotExist):
			delete(files, path)
		default:
			// An unstatable leftover still consumes unknown storage. Charge
			// the whole quota so another run cannot be admitted on the
			// assumption that it disappeared.
			if limit >= 0 {
				manager.live = limit
			}
		}
	}
	return manager
}

type spillQuotaWriter struct {
	dst       io.Writer
	remaining int64
	limit     int64
	cancel    *CancelFlag
}

func (w *spillQuotaWriter) Write(src []byte) (int, error) {
	if err := cancellationError(w.cancel); err != nil {
		return 0, err
	}
	if w.limit >= 0 && int64(len(src)) > w.remaining {
		return 0, &SpillBudgetError{
			Bytes: saturatedBytes(w.limit, 1),
			Limit: w.limit,
		}
	}
	n, err := w.dst.Write(src)
	if w.limit >= 0 {
		w.remaining -= int64(n)
	}
	return n, err
}

// A manager writes one run at a time. Allocate the writer only on first
// spill and reset its budget after each merge changes the live byte count.
type spillOutput struct {
	buf   *bufio.Writer
	quota spillQuotaWriter
}

func (s *spillManager) writer(file *os.File) io.Writer {
	if s.limit < 0 && s.cancel == nil {
		return file
	}
	if s.output == nil {
		s.output = new(spillOutput)
	}
	s.output.quota = spillQuotaWriter{
		dst: file, remaining: max(s.limit-s.live, 0), limit: s.limit,
		cancel: s.cancel,
	}
	return &s.output.quota
}

func (s *spillManager) runWriter(f *os.File, size int) *bufio.Writer {
	if s.output == nil {
		s.output = new(spillOutput)
	}
	dst := s.writer(f)
	if s.output.buf == nil {
		s.output.buf = bufio.NewWriterSize(dst, size)
	} else {
		s.output.buf.Reset(dst)
	}
	return s.output.buf
}

func (s *spillManager) create(pattern string) (*os.File, error) {
	if err := cancellationError(s.cancel); err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(s.dir, pattern)
	if err == nil {
		if s.files == nil {
			s.files = make(map[string]struct{})
		}
		s.files[f.Name()] = struct{}{}
	}
	return f, err
}

func (s *spillManager) unlink(path string) error {
	if s.removeFile != nil {
		return s.removeFile(path)
	}
	return os.Remove(path)
}

func (s *spillManager) finish(f *os.File) (spillRun, error) {
	if err := cancellationError(s.cancel); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	// A run is scratch that dies with the statement: it is never synced.
	info, err := f.Stat()
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return spillRun{}, err
	}
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	run := spillRun{path: f.Name(), size: info.Size()}
	if s.limit >= 0 && (run.size > s.limit-s.live) {
		budgetErr := &SpillBudgetError{
			Bytes: saturatedBytes(s.live, run.size),
			Limit: s.limit,
		}
		if removeErr := s.unlink(run.path); removeErr != nil &&
			!errors.Is(removeErr, os.ErrNotExist) {
			// The rejected run still occupies disk. Keep it tracked and charge
			// its actual size so cleanup and the next execution cannot pretend
			// the quota was reclaimed.
			s.live = saturatedBytes(s.live, run.size)
			return spillRun{}, errors.Join(budgetErr, removeErr)
		}
		delete(s.files, run.path)
		return spillRun{}, budgetErr
	}
	s.runs++
	s.size = saturatedBytes(s.size, run.size)
	s.live = saturatedBytes(s.live, run.size)
	return run, nil
}

func (s *spillManager) remove(run spillRun) error {
	if run.section != nil {
		b := run.section.batch
		b.live--
		if b.live == 0 {
			s.live = max(0, s.live-b.file.offset)
			return b.file.close()
		}
		return nil
	}
	if err := s.unlink(run.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	delete(s.files, run.path)
	s.live = max(s.live-run.size, 0)
	return nil
}

// cleanup removes every run this execution left behind and returns the emptied
// set so the next execution can reuse its buckets.
func (s *spillManager) cleanup() (map[string]struct{}, error) {
	var cleanupErr error
	for phase, b := range s.batch {
		if b != nil {
			if err := b.release(phase); err != nil {
				cleanupErr = errors.Join(cleanupErr, err)
			}
			s.batch[phase] = nil
		}
	}
	for path := range s.files {
		if err := s.unlink(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			cleanupErr = errors.Join(cleanupErr, err)
			continue
		}
		delete(s.files, path)
	}
	if cleanupErr == nil {
		s.live = 0
	}
	return s.files, cleanupErr
}

func (s *spillManager) writeRows(p *plan, rows []fileRow) (spillRun, error) {
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	slices.SortStableFunc(rows, p.compareFileRows)
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	f, err := s.create("vibejson-query-rows-*")
	if err != nil {
		return spillRun{}, err
	}
	w := s.runWriter(f, 64<<10)
	if _, err := w.Write(spillRowsMagic[:]); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	buf := make([]byte, 4, 4096)
	for i := range rows {
		if err := cancellationCheckpoint(s.cancel, i); err != nil {
			_ = f.Close()
			return spillRun{}, err
		}
		buf = appendSpillRow(buf[:4], rows[i])
		if err := writeSpillFrame(w, buf); err != nil {
			_ = f.Close()
			return spillRun{}, err
		}
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	return s.finish(f)
}

// writeGroups sorts the group frontier by key and streams it to a run file.
//
// The sort is in place, which invalidates the caller's key-to-position index —
// so every caller either clears that index immediately after a success or is
// abandoning the execution on a failure. Sorting a copy instead would cost one
// allocation per spill for a frontier the caller is about to drop anyway.
func (s *spillManager) writeGroups(groups []fileGroup) (spillRun, error) {
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	if b := s.batch[s.phase]; b != nil && b.heap.order != nil {
		slices.SortFunc(groups, b.heap.order.compareFileGroups)
	} else {
		slices.SortFunc(groups, func(a, b fileGroup) int { return strings.Compare(a.key, b.key) })
	}
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	if b := s.batch[s.phase]; b != nil && b.used < maxSpillFanIn {
		return b.write(s, groups)
	}
	f, err := s.create("vibejson-query-groups-*")
	if err != nil {
		return spillRun{}, err
	}
	w := s.runWriter(f, 16<<10)
	if _, err := w.Write(spillGroupsMagic[:]); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	buf := make([]byte, 4, 4096)
	var numScratch []byte
	for i := range groups {
		if err := cancellationCheckpoint(s.cancel, i); err != nil {
			_ = f.Close()
			return spillRun{}, err
		}
		buf = appendSpillGroup(buf[:4], groups[i], &numScratch)
		if err := writeSpillFrame(w, buf); err != nil {
			_ = f.Close()
			return spillRun{}, err
		}
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	return s.finish(f)
}

type rowCursor struct {
	file *os.File
	fr   spillFrameReader
	row  fileRow
	p    *plan
}

func openRowCursor(p *plan, run spillRun) (*rowCursor, error) {
	f, err := os.Open(run.path)
	if err != nil {
		return nil, err
	}
	fr, err := openSpillFrameReader(f, spillRowsMagic)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	c := &rowCursor{
		file: f,
		fr:   fr,
		p:    p,
	}
	if err := c.next(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return c, nil
}

// A materialized result owns its frames and scalar headers. Carve them
// from bounded chunks so a single wide row cannot resize the next chunk.
type spillResultStorage struct {
	frames []byte
	heads  []scalar
	accs   []aggAcc
}

// Keep only the selected result, independently of the input frame. An
// overflow accumulator owns its number and its extremum.
func (s *spillResultStorage) ownGroup(g fileGroup, columns []planColumn) fileGroup {
	key := takeSpillSpan(&s.frames, len(g.key), 16<<10)
	copy(key, g.key)
	g.key = byteview.String(key)
	heads := takeSpillSpan(&s.heads, len(g.scalars), 256)
	for i, v := range g.scalars {
		buf := takeSpillSpan(&s.frames, scalarOwnBytes(v), 16<<10)
		_, heads[i] = ownScalarInto(buf[:0], v)
	}
	g.scalars = heads
	accs := takeSpillSpan(&s.accs, len(g.accs), 256)
	copy(accs, g.accs)
	g.accs = accs
	return g
}

func takeSpillSpan[T any](tail *[]T, n, size int) []T {
	if len(*tail) < n {
		if n > size {
			return make([]T, n)
		}
		*tail = make([]T, size)
	}
	out := (*tail)[:n:n]
	*tail = (*tail)[n:]
	return out
}

func (c *rowCursor) next() error { return c.advance(false) }

func (c *rowCursor) advance(borrow bool) error {
	frame, err := c.fr.readFrame()
	if err != nil {
		return spillDecodeError(err)
	}
	cols, order := len(c.p.columns), len(c.p.order)
	if borrow {
		// The merge consumed the previous frame before advancing.
		c.row, err = decodeSpillRowInto(frame, c.row.values[:cols+order], cols, order)
	} else {
		c.row, err = decodeSpillRow(frame, cols, order)
	}
	return err
}

func spillDecodeError(err error) error {
	if errors.Is(err, io.EOF) {
		return err
	}
	return fmt.Errorf("%w: %v", ErrSpillCorrupt, err)
}

type rowHeap struct {
	p     *plan
	items []*rowCursor
}

func (h rowHeap) Len() int           { return len(h.items) }
func (h rowHeap) Less(i, j int) bool { return h.p.compareFileRows(h.items[i].row, h.items[j].row) < 0 }
func (h rowHeap) Swap(i, j int)      { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *rowHeap) Push(x any)        { h.items = append(h.items, x.(*rowCursor)) }
func (h *rowHeap) Pop() any {
	n := len(h.items) - 1
	x := h.items[n]
	h.items = h.items[:n]
	return x
}

func openRowHeap(p *plan, runs []spillRun) (*rowHeap, error) {
	h := &rowHeap{p: p}
	for _, run := range runs {
		c, err := openRowCursor(p, run)
		if errors.Is(err, io.EOF) {
			continue
		}
		if err != nil {
			closeRowHeap(h)
			return nil, err
		}
		heap.Push(h, c)
	}
	return h, nil
}

func closeRowHeap(h *rowHeap) {
	for _, c := range h.items {
		_ = c.file.Close()
	}
}

func (s *spillManager) mergeRowRuns(p *plan, runs []spillRun) (spillRun, error) {
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	h, err := openRowHeap(p, runs)
	if err != nil {
		return spillRun{}, err
	}
	defer closeRowHeap(h)
	f, err := s.create("vibejson-query-rowmerge-*")
	if err != nil {
		return spillRun{}, err
	}
	w := s.runWriter(f, 64<<10)
	if _, err := w.Write(spillRowsMagic[:]); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	at := 0
	for h.Len() != 0 {
		if err := cancellationCheckpoint(s.cancel, at); err != nil {
			_ = f.Close()
			return spillRun{}, err
		}
		at++
		c := heap.Pop(h).(*rowCursor)
		// The row was validated on input. Forward its original encoding.
		_, err := w.Write(c.fr.hdr[:])
		if err == nil {
			_, err = w.Write(c.fr.buf)
		}
		if err != nil {
			_ = c.file.Close()
			_ = f.Close()
			return spillRun{}, err
		}
		if err := c.advance(true); err == nil {
			heap.Push(h, c)
		} else if errors.Is(err, io.EOF) {
			_ = c.file.Close()
		} else {
			_ = c.file.Close()
			_ = f.Close()
			return spillRun{}, err
		}
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	return s.finish(f)
}

func (s *spillManager) reduceRowRuns(p *plan, runs []spillRun) ([]spillRun, error) {
	return s.reduceRuns(runs, func(batch []spillRun) (spillRun, error) { return s.mergeRowRuns(p, batch) })
}

// Own each projected cell before advancing the input. The row count
// comes from the source batches, never from untrusted spill bytes.
func (s *spillManager) readMergedRows(p *plan, result *Result, runs []spillRun, count int) error {
	if err := cancellationError(s.cancel); err != nil {
		return err
	}
	n := count
	if p.hasLimit {
		n = min(n, p.limit)
	}
	if err := prepareResult(result, p, n); err != nil {
		return err
	}
	h, err := openRowHeap(p, runs)
	if err != nil {
		return err
	}
	defer closeRowHeap(h)
	for i := 0; i < n; i++ {
		if err := cancellationCheckpoint(s.cancel, i); err != nil {
			return err
		}
		if h.Len() == 0 {
			return ErrSpillCorrupt
		}
		c := h.items[0]
		if err := result.fillFileRow(i, c.row); err != nil {
			return err
		}
		if i+1 == n && n < count {
			return nil
		}
		if err := c.advance(true); err == nil {
			heap.Fix(h, 0)
		} else if errors.Is(err, io.EOF) {
			heap.Pop(h)
			_ = c.file.Close()
		} else {
			return err
		}
	}
	if n == count && h.Len() != 0 {
		return ErrSpillCorrupt
	}
	return nil
}

type groupCursor struct {
	file         *os.File
	fr           spillFrameReader
	group        fileGroup
	budget       *aggregateBudget
	columns      []planColumn
	groupScalars int
}

func (c *groupCursor) close() {
	if c.file != nil {
		_ = c.file.Close()
	}
}

func openGroupCursor(
	run spillRun,
	budget *aggregateBudget,
	columns []planColumn,
	groupScalars int,
) (*groupCursor, error) {
	if run.section != nil {
		return run.section.open(budget, columns, groupScalars)
	}
	f, err := os.Open(run.path)
	if err != nil {
		return nil, err
	}
	fr, err := openSpillFrameReader(f, spillGroupsMagic)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	c := &groupCursor{
		file: f, fr: fr,
		budget: budget, columns: columns, groupScalars: groupScalars,
	}
	if err := c.next(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return c, nil
}

func (c *groupCursor) next() error {
	frame, err := c.fr.readFrame()
	if err != nil {
		return spillDecodeError(err)
	}
	c.group, err = decodeSpillGroupInto(frame, c.budget, c.columns, c.groupScalars, c.group)
	return err
}

type groupHeap struct {
	items []*groupCursor
	order *plan
}

func (h groupHeap) Len() int { return len(h.items) }
func (h groupHeap) Less(i, j int) bool {
	if h.order != nil {
		return h.order.compareFileGroups(h.items[i].group, h.items[j].group) < 0
	}
	return h.items[i].group.key < h.items[j].group.key
}
func (h groupHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *groupHeap) Push(x any)   { h.items = append(h.items, x.(*groupCursor)) }
func (h *groupHeap) Pop() any {
	n := len(h.items) - 1
	x := h.items[n]
	h.items = h.items[:n]
	return x
}

func openGroupHeap(
	runs []spillRun,
	budget *aggregateBudget,
	columns []planColumn,
	groupScalars int,
) (*groupHeap, error) {
	var h *groupHeap
	if len(runs) > 0 && runs[0].section != nil {
		b := runs[0].section.batch
		h = &b.heap
		h.items = b.heads[:0]
	} else {
		h = &groupHeap{}
	}
	for _, run := range runs {
		c, err := openGroupCursor(run, budget, columns, groupScalars)
		if errors.Is(err, io.EOF) {
			continue
		}
		if err != nil {
			closeGroupHeap(h)
			return nil, err
		}
		heap.Push(h, c)
	}
	return h, nil
}

func closeGroupHeap(h *groupHeap) {
	for _, c := range h.items {
		c.close()
	}
}

// mergeGroups lends each group to emit until the callback returns.
// Synchronous writers and page builders consume or copy the group there.
func (s *spillManager) mergeGroups(runs []spillRun, emit func(fileGroup) error) error {
	if err := cancellationError(s.cancel); err != nil {
		return err
	}
	h, err := openGroupHeap(
		runs, s.budget, s.columns, s.groupScalars,
	)
	if err != nil {
		return err
	}
	defer closeGroupHeap(h)
	var current fileGroup
	var carry []byte
	if len(runs) > 0 && runs[0].section != nil {
		b := runs[0].section.batch
		current, carry = b.spare, b.carry
		defer func() { b.spare, b.carry = current, carry }()
	}
	have := false
	at := 0
	for h.Len() != 0 {
		if err := cancellationCheckpoint(s.cancel, at); err != nil {
			return err
		}
		at++
		c := heap.Pop(h).(*groupCursor)
		g := c.group
		if !have || current.key != g.key {
			if have {
				if err := emit(current); err != nil {
					c.close()
					return err
				}
			}
			// Keep the incoming frame alive while advancing its reader.
			// Recycle only storage the previous consumer has released.
			c.group = current
			carry, c.fr.buf = c.fr.buf, carry
			current = g
			have = true
		} else {
			if err := mergeAggs(current.accs, g.accs, s.columns, s.budget); err != nil {
				c.close()
				return err
			}
			if s.budget != nil {
				releasePageGroup(s.budget, g)
			}
			if g.first < current.first {
				current.first = g.first
			}
		}

		if err := c.next(); err == nil {
			heap.Push(h, c)
		} else if errors.Is(err, io.EOF) {
			c.close()
		} else {
			c.close()
			return err
		}
	}
	if have {
		return emit(current)
	}
	return nil
}

func (s *spillManager) mergeGroupRuns(runs []spillRun) (spillRun, error) {
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	f, err := s.create("vibejson-query-groupmerge-*")
	if err != nil {
		return spillRun{}, err
	}
	w := s.runWriter(f, 16<<10)
	if _, err := w.Write(spillGroupsMagic[:]); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	buf := make([]byte, 4, 4096)
	var numScratch []byte
	err = s.mergeGroups(runs, func(g fileGroup) error {
		buf = appendSpillGroup(buf[:4], g, &numScratch)
		if s.budget != nil {
			releasePageGroup(s.budget, g)
		}
		return writeSpillFrame(w, buf)
	})
	if err == nil {
		err = w.Flush()
	}
	if err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	return s.finish(f)
}

func (s *spillManager) reduceGroupRuns(runs []spillRun) ([]spillRun, error) {
	return s.reduceRuns(runs, s.mergeGroupRuns)
}

// reduceRuns consumes runs. Each output replaces an already consumed input
// so later batches remain intact. A singleton needs no rewrite or extra quota.
func (s *spillManager) reduceRuns(runs []spillRun, merge func([]spillRun) (spillRun, error)) ([]spillRun, error) {
	for len(runs) > maxSpillFanIn {
		next := runs[:0]
		for start := 0; start < len(runs); start += maxSpillFanIn {
			if err := cancellationError(s.cancel); err != nil {
				return nil, err
			}
			batch := runs[start:min(start+maxSpillFanIn, len(runs))]
			if len(batch) == 1 {
				next = append(next, batch[0])
				break
			}
			merged, err := merge(batch)
			if err != nil {
				return nil, err
			}
			for _, run := range batch {
				if err := s.remove(run); err != nil {
					return nil, err
				}
			}
			next = append(next, merged)
		}
		clear(runs[len(next):])
		runs = next
	}
	return runs, nil
}

type resultGroupHeap struct {
	p      *plan
	groups []fileGroup
}

func (h resultGroupHeap) Len() int { return len(h.groups) }
func (h resultGroupHeap) Less(i, j int) bool {
	// The worst retained group is the root, so a better candidate can replace
	// it in O(log LIMIT) while the merged key stream is read once.
	return h.p.compareResultGroups(h.groups[i], h.groups[j]) > 0
}
func (h resultGroupHeap) Swap(i, j int) { h.groups[i], h.groups[j] = h.groups[j], h.groups[i] }
func (h *resultGroupHeap) Push(value any) {
	h.groups = append(h.groups, value.(fileGroup))
}
func (h *resultGroupHeap) Pop() any {
	last := len(h.groups) - 1
	value := h.groups[last]
	h.groups[last] = fileGroup{}
	h.groups = h.groups[:last]
	return value
}

func retainedGroupBytes(group fileGroup) int64 {
	return max(group.bytes, 64)
}

func saturatedBytes(a, b int64) int64 {
	if a < 0 || b < 0 || a > int64(^uint64(0)>>1)-b {
		return int64(^uint64(0) >> 1)
	}
	return a + b
}

func (s *spillManager) readMergedGroups(
	p *plan,
	result *Result,
	groups []fileGroup,
	runs []spillRun,
	memoryBytes int64,
) ([]fileGroup, error) {
	if err := cancellationError(s.cancel); err != nil {
		return groups, err
	}
	h := resultGroupHeap{p: p, groups: groups}
	// Merged groups are the immediate representation of the final output, not
	// an independent hash/sort workspace: fileGroupResultInto consumes them
	// directly into Result. Let that frontier use the finite result allowance
	// in addition to work memory. This preserves work_mem-style semantics for
	// results larger than MemoryBytes while keeping hostile executions bounded.
	// When ResultBytes is explicitly disabled, the frontier remains strictly
	// capped by MemoryBytes.
	frontierBytes := memoryBytes
	if result.resultBytesLimit >= 0 {
		frontierBytes = saturatedBytes(frontierBytes, result.resultBytesLimit)
	}

	keep := -1
	if p.hasLimit {
		keep = p.limit
	}
	hardRows := -1
	if result.resultRowsLimit >= 0 &&
		(!p.hasLimit || p.limit > result.resultRowsLimit) {
		hardRows = result.resultRowsLimit
		if keep < 0 || hardRows < keep {
			keep = hardRows
		}
	}
	if keep >= 0 {
		heap.Init(&h)
	}

	total := 0
	var retained int64
	var storage spillResultStorage
	err := s.mergeGroups(runs, func(group fileGroup) error {
		if cancelErr := cancellationCheckpoint(s.cancel, total); cancelErr != nil {
			return cancelErr
		}
		total++
		if hardRows >= 0 && total > hardRows {
			return &ResultBudgetError{
				Rows: total, RowLimit: result.resultRowsLimit,
			}
		}
		if keep == 0 {
			if s.budget != nil {
				releasePageGroup(s.budget, group)
			}
			return nil
		}

		groupBytes := retainedGroupBytes(group)
		switch {
		case keep < 0 || len(h.groups) < keep:
			next := saturatedBytes(retained, groupBytes)
			if next > frontierBytes {
				return &WorkBudgetError{
					Resource: "merged group frontier",
					Bytes:    next,
					Limit:    frontierBytes,
				}
			}
			retained = next
			h.groups = append(h.groups, storage.ownGroup(group, s.columns))
			if keep >= 0 {
				heap.Fix(&h, len(h.groups)-1)
			}
		case p.compareResultGroups(group, h.groups[0]) < 0:
			next := retained - retainedGroupBytes(h.groups[0])
			next = saturatedBytes(next, groupBytes)
			if next > frontierBytes {
				return &WorkBudgetError{
					Resource: "merged group frontier",
					Bytes:    next,
					Limit:    frontierBytes,
				}
			}
			retained = next
			if s.budget != nil {
				releasePageGroup(s.budget, h.groups[0])
			}
			h.groups[0] = storage.ownGroup(group, s.columns)
			heap.Fix(&h, 0)
		default:
			if s.budget != nil {
				releasePageGroup(s.budget, group)
			}
		}
		return nil
	})
	return h.groups, err
}

// FileBP128Bundle binds a generation-pinned durable.BP128TableIndex to a table
// snapshot for wait-free live BM25 top-K dispatch in query.RunInto. Any
// generation, router, row-count, or field-path mismatch fails closed to the
// existing tin execution path.
type FileBP128Bundle struct {
	Generation uint64
	DocCount   uint64
	FieldPath  string
	Router     *storeio.ResidentPrimaryRouter
	Table      *durable.BP128TableIndex
}

func (b *FileBP128Bundle) matchesSnapshot(s *durable.Snapshot, fieldPath string) bool {
	if b == nil || s == nil || b.Table == nil || b.Table.Index() == nil {
		return false
	}
	return b.Router != nil &&
		b.Router == s.PrimaryRouter() &&
		b.Generation == s.Generation() &&
		b.DocCount == s.Len() &&
		b.FieldPath == fieldPath
}

var fileBP128Pool = sync.Pool{
	New: func() any { return &fileBP128Scratch{} },
}

type fileBP128Term struct {
	hash uint64
	idf  float64
	tf   uint32
}

type fileBP128Scratch struct {
	tsq          pgfts.TSQuery
	tableScratch durable.BP128TableScratch
	hits         []durable.BP128TableHit
	docBuf       []byte
	terms        []fileBP128Term
}

// AttachFileBP128 registers (or replaces) a snapshot-pinned BP128TableIndex
// for live zero-decode BM25 top-K dispatch in RunInto. Returns false if the
// snapshot has no primary router, the generation/row count disagrees, or the
// index config is not pgfts.ConfigSimple.
func AttachFileBP128(snapshot *durable.Snapshot, idx *durable.BP128TableIndex) bool {
	if snapshot == nil || idx == nil || idx.Index() == nil {
		return false
	}
	router := snapshot.PrimaryRouter()
	if router == nil {
		return false
	}
	if idx.Generation() != snapshot.Generation() || uint64(idx.NumDocs()) != snapshot.Len() {
		return false
	}
	if idx.Index().Config() != pgfts.ConfigSimple {
		return false
	}
	bundle := &FileBP128Bundle{
		Generation: idx.Generation(),
		DocCount:   snapshot.Len(),
		FieldPath:  idx.FieldPath(),
		Router:     router,
		Table:      idx,
	}
	snapshot.UpdateAttachedBP128(func(cur any) any {
		var old []*FileBP128Bundle
		if s, ok := cur.([]*FileBP128Bundle); ok {
			old = s
		}
		next := make([]*FileBP128Bundle, 0, len(old)+1)
		for _, item := range old {
			if item.Router == router && item.FieldPath == bundle.FieldPath {
				continue
			}
			next = append(next, item)
		}
		next = append(next, bundle)
		return next
	})
	return true
}

// DetachFileBP128 removes any registered FileBP128Bundle on snapshot's Table instance.
func DetachFileBP128(snapshot *durable.Snapshot) {
	if snapshot == nil {
		return
	}
	snapshot.SetAttachedBP128(nil)
}

func lookupFileBP128(s *durable.Snapshot, fieldPath string) *FileBP128Bundle {
	if s == nil {
		return nil
	}
	raw := s.AttachedBP128()
	if raw == nil {
		return nil
	}
	list, ok := raw.([]*FileBP128Bundle)
	if !ok {
		return nil
	}
	for _, b := range list {
		if b.matchesSnapshot(s, fieldPath) {
			return b
		}
	}
	return nil
}

const (
	fileBP128FNVOffset uint64 = 14695981039346656037
	fileBP128FNVPrime  uint64 = 1099511628211
)

func fileBP128IsWordByte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_'
}

func fileBP128FoldASCII(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

func fileBP128IsWS(b byte) bool {
	switch b {
	case ' ', '\t', '\n', '\r', '\v', '\f':
		return true
	}
	return false
}

func fileBP128IsReservedKeyword(w string) bool {
	switch w {
	case "OR", "AND", "NOT", "THEN", "NEAR", "WITHIN",
		"IN", "TO", "ENCLOSES", "ENCLOSED", "OVERLAPPING",
		"BEFORE", "AFTER", "OF", "LEAST", "FIRST", "LAST",
		"MIDDLE", "WORDS", "BY", "AT", "MATCHES":
		return true
	}
	return false
}

// translateFileTINQLToPGFTS converts a pure ASCII alphanumeric boolean TINQL
// query (single term, explicit/implicit AND, or OR with AND binding tighter
// than OR) into dst with zero warm allocations. Declines phrases, prefixes,
// negation, wildcards, boosts, parens, duplicate terms, and non-ASCII text.
func translateFileTINQLToPGFTS(dst *pgfts.TSQuery, raw string, termsOut *[]fileBP128Term) bool {
	dst.Reset()
	dst.Config = pgfts.ConfigSimple
	terms := (*termsOut)[:0]
	n := len(raw)
	i := 0
	skipWS := func() {
		for i < n && fileBP128IsWS(raw[i]) {
			i++
		}
	}
	nextWord := func() (string, bool) {
		skipWS()
		if i >= n {
			return "", false
		}
		start := i
		for i < n && !fileBP128IsWS(raw[i]) {
			if !fileBP128IsWordByte(raw[i]) {
				return "", false
			}
			i++
		}
		return raw[start:i], true
	}

	var curRoot int32 = pgfts.NoNode
	hasAny := false
	for {
		var andRoot int32 = pgfts.NoNode
		expectTerm := true
		for {
			save := i
			w, ok := nextWord()
			if !ok {
				if i < n || expectTerm {
					dst.Reset()
					*termsOut = terms[:0]
					return false
				}
				break
			}
			if w == "OR" {
				if expectTerm {
					dst.Reset()
					*termsOut = terms[:0]
					return false
				}
				i = save
				break
			}
			if w == "AND" {
				if expectTerm {
					dst.Reset()
					*termsOut = terms[:0]
					return false
				}
				expectTerm = true
				continue
			}
			if fileBP128IsReservedKeyword(w) {
				dst.Reset()
				*termsOut = terms[:0]
				return false
			}
			lexOff := uint32(len(dst.Arena))
			h := fileBP128FNVOffset
			for k := range len(w) {
				lb := fileBP128FoldASCII(w[k])
				dst.Arena = append(dst.Arena, lb)
				h = (h ^ uint64(lb)) * fileBP128FNVPrime
			}
			for k := range terms {
				if terms[k].hash == h {
					dst.Reset()
					*termsOut = terms[:0]
					return false
				}
			}
			terms = append(terms, fileBP128Term{hash: h})
			nodeIdx := int32(len(dst.Nodes))
			dst.Nodes = append(dst.Nodes, pgfts.QueryNode{
				Op:     pgfts.OpLexeme,
				Left:   pgfts.NoNode,
				Right:  pgfts.NoNode,
				LexOff: lexOff,
				LexLen: uint32(len(w)),
				RawOff: lexOff,
				RawLen: uint32(len(w)),
			})
			if andRoot == pgfts.NoNode {
				andRoot = nodeIdx
			} else {
				parent := int32(len(dst.Nodes))
				dst.Nodes = append(dst.Nodes, pgfts.QueryNode{
					Op:    pgfts.OpAnd,
					Left:  andRoot,
					Right: nodeIdx,
				})
				andRoot = parent
			}
			expectTerm = false
			hasAny = true
		}

		if curRoot == pgfts.NoNode {
			curRoot = andRoot
		} else {
			parent := int32(len(dst.Nodes))
			dst.Nodes = append(dst.Nodes, pgfts.QueryNode{
				Op:    pgfts.OpOr,
				Left:  curRoot,
				Right: andRoot,
			})
			curRoot = parent
		}

		w, ok := nextWord()
		if !ok {
			if i < n {
				dst.Reset()
				*termsOut = terms[:0]
				return false
			}
			break
		}
		if w != "OR" {
			dst.Reset()
			*termsOut = terms[:0]
			return false
		}
	}
	if !hasAny || curRoot == pgfts.NoNode {
		dst.Reset()
		*termsOut = terms[:0]
		return false
	}
	dst.Root = curRoot
	*termsOut = terms
	return true
}

// tryRunFileFTSBP128 serves eligible pure single-table SQL WHERE col ==> ?
// ORDER BY SCORE() DESC LIMIT K [OFFSET O] queries directly from a
// snapshot-pinned durable.BP128TableIndex. Any ineligible query, missing/stale
// bundle, or unsupported shape returns handled=false so tryRunFileTinTopK runs
// unchanged.
func (p *plan) tryRunFileFTSBP128(
	e *Exec,
	snapshot *durable.Snapshot,
	n normalizedFileOptions,
	stats ExecStats,
) (handled bool, err error) {
	if snapshot.AttachedBP128() == nil {
		return false, nil
	}
	spec := p.tinTopK
	if !spec.set || spec.forJoin || spec.hasResidual || !spec.desc {
		return false, nil
	}
	match := findPredMatchNode(p.where, spec.slot)
	if match == nil || match.col < 0 || match.col >= len(p.valuePaths) {
		return false, nil
	}
	fieldPath := p.valuePaths[match.col].indexPath()
	bundle := lookupFileBP128(snapshot, fieldPath)
	if bundle == nil {
		return false, nil
	}
	w := &e.Workspace
	if err := w.checkCanceled(); err != nil {
		return true, err
	}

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
		return false, nil
	}

	sc := fileBP128Pool.Get().(*fileBP128Scratch)
	defer fileBP128Pool.Put(sc)

	if !translateFileTINQLToPGFTS(&sc.tsq, match.pattern, &sc.terms) {
		return false, nil
	}
	hits, ok, searchErr := bundle.Table.SearchBP128TopKInto(&sc.tsq, need, sc.hits[:0], &sc.tableScratch)
	sc.hits = hits
	if searchErr != nil || !ok {
		return false, nil
	}
	if err := prepareResult(&e.Result, p, 0); err != nil {
		return true, err
	}
	e.Result.tinScores = e.Result.tinScores[:0]
	e.Result.tinScoresActive = false
	e.Result.tinSkipOffset = 0

	if len(hits) == 0 || (spec.offset > 0 && len(hits) <= spec.offset) {
		e.Result.tinScoresActive = true
		w.tinTopKPlan = p
		stats.Workers = 1
		stats.IndexBounded = true
		e.Stats = stats
		return true, nil
	}

	start := 0
	if spec.offset > 0 {
		start = spec.offset
		boundary := hits[start].Score
		for start > 0 && hits[start-1].Score == boundary {
			start--
		}
	}
	window := hits[start:]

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
	t.data = t.data[:0]
	t.ends = t.ends[:0]
	t.fetched = t.fetched[:0]
	t.batchBytes = 0
	t.maxBytes = maxBatchBytes

	for idx, hit := range window {
		if err := w.checkCanceled(); err != nil {
			e.Result.abortResult()
			return true, err
		}
		var found bool
		sc.docBuf, found, err = snapshot.AppendRaw(sc.docBuf[:0], hit.Key)
		if err != nil {
			e.Result.abortResult()
			return true, err
		}
		if !found {
			// Snapshot disagreement: fail closed to tin.
			e.Result.abortResult()
			return false, nil
		}
		if t.maxBytes > 0 && t.batchBytes+int64(len(sc.docBuf)) > t.maxBytes {
			e.Result.abortResult()
			return false, nil
		}
		t.data = append(t.data, sc.docBuf...)
		t.ends = append(t.ends, len(t.data))
		t.batchBytes += int64(len(sc.docBuf))
		t.fetched = append(t.fetched, fileTinRow{
			idx:     idx,
			arrival: idx,
			score:   float64(hit.Score),
		})
	}

	var payload int64
	if err := p.emitFileTinTopKBatch(&e.Result, t, spec, false, len(t.fetched), &payload); err != nil {
		e.Result.abortResult()
		return true, err
	}
	e.Result.tinScoresActive = true
	e.Result.tinSkipOffset = start
	w.tinTopKPlan = p
	e.Options.EngineStats.SetEngine(ExplainEngineBP128)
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
