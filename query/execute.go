package query

import (
	"fmt"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// Workspace owns all transient query execution storage. It reaches execution
// as a field of an [Exec], which is where a caller normally retains it; its
// zero value is ready to use. Reusing one Workspace turns a warmed execution
// whose row, posting-frontier, decoded-text, and group high-water marks fit the
// retained capacity into a zero-allocation operation. That contract includes
// posting merges, escaped-string classification, containment indexing, stable
// ordering, aggregation, grouping, and result materialization. Every backend
// uses it, the durable one for its persistent-index planning as well.
//
// A Workspace is single-consumer and not safe for concurrent use. A compiled
// Query remains safe for concurrent use when each goroutine supplies a distinct
// Exec. Storage borrowed by a Result written by [Query.RunInto] is valid only
// until the next execution reusing the same Workspace or Result.
//
// A query with a [Join] clause also runs its inner side out of this Workspace,
// through one nested set of buffers per clause. That is where a join's
// collected key set, its index needles, and its per-row probe scratch live —
// never in the compiled plan, which is shared by every concurrent execution.
//
// Retained capacity is a high-water mark: it grows to the largest execution the
// Workspace has served and is never reduced by a smaller one, which is what
// makes the steady state allocation-free. One unusually large execution
// therefore pins its working set for the Workspace's lifetime. Call [Workspace.Release]
// to give that memory back, the same trade-off [Result.Release] offers.
type Workspace struct {
	// Shared across short-lived mutation plans on this single-consumer workspace.
	pointFilterDocs *store.Segment
	orderedPages    *OrderedPages   // installed only during a streamed ordered projection
	topKScratch     *vecTopKScratch // allocated lazily on ORDER BY ... LIMIT top-K

	ctx execCtx

	// cancel is the caller-owned signal for the execution currently borrowing
	// this Workspace. Nested join scans and parked workers receive the same
	// pointer while active; no execution path owns or resets it.
	cancel *CancelFlag

	raws               [][]vibejson.RawValue
	numRaws            []vibejson.RawValue
	selected           []int
	candidates         [][]int
	candidateUsed      int
	storeMasks         [][]store.Mask
	storeMaskUsed      int
	storeIndexProbes   int
	storeCoveredEqCols []string
	storeTopLevelAnd   bool
	storeRows          []store.Location
	storeIndexes       []store.IndexInfo
	emptyStoreMask     [1]store.Mask
	// needleScratch backs every AppendIndexMasks/AppendIndexCandidateMasks
	// call the generic candidate planner (candidates_mask.go) makes: passing
	// an already-existing, reused slice instead of building one from scalars
	// keeps those variadic calls allocation-free across a generic dictionary
	// dispatch, where Go's escape analysis otherwise can't prove a
	// freshly-built variadic backing array stays off the heap.
	// needleScratch backs 1..4-column AppendIndexMasks/AppendIndexCandidateMasks
	// calls without growing Workspace or joinBinding past its pinned layout;
	// 5..8-column probes borrow the caller's [store.MaxIndexColumns] scratch.
	needleScratch [4]vibejson.Index

	// eval is the calling goroutine's own evaluator scratch: the containment
	// indexer's entry storage, plus the probe state a join leaf writes. The
	// filter phase's workers each carry their own; this is the one the serial
	// path and every non-filter recheck use.
	eval evalScratch

	// text and lateText are the decoded-string arenas of the two extraction
	// phases: text holds the columns WHERE reads, lateText the columns only the
	// output reads. They are two arenas rather than one because each phase
	// pre-grows its arena from a prescan of its own raw values and then appends
	// without reallocating, which is what keeps a string view handed to an
	// earlier column pointing at storage the later columns cannot move. One
	// shared arena would have to be grown a second time, between the phases, at
	// a size the first phase could not have predicted — and a grow that lands
	// on a fresh backing array leaves the second phase writing somewhere the
	// first phase's views do not live, so the two would ping-pong reallocations
	// forever instead of settling on a high-water mark.
	text     []byte
	lateText []byte

	// lateRows and lateStoreRows address the surviving rows for the late
	// materialization gather, and liveMasks is the stable-slot universe a
	// snapshot scan resolves scan ordinals through. They are separate from the
	// candidate and storeRows buffers because a gather reads those while
	// writing these.
	lateRows      []int
	lateStoreRows []store.Location
	liveMasks     []store.Mask

	// The fan-out expansion's pair space: per output row, the driving scan
	// ordinal its filter columns are at, the driving address its output columns
	// are read from, and the joined address the joined table's columns are
	// read from. pairValues is the spread destination for the filter columns,
	// swapped with ctx.values so both buffers keep their high-water capacity.
	//
	// These are the buffers a fan-out join scales its output through, and they
	// are retained for exactly that reason: a fan-out produces more rows than
	// the driving table has, so anything allocated per pair would scale
	// with the result rather than with the table.
	pairOuterScan []int
	pairOuterRows []store.Location
	pairInner     []store.Location
	pairInnerPair []int
	pairValues    [][]scalar
	pairNums      [][]scalar

	// pool holds the parked filter-phase workers, and identity is the row
	// permutation a segment worker addresses its share of an uncompacted scan
	// through. The pool is a pointer to a separate object because parked
	// goroutines have to outlive any one execution while holding nothing that
	// points back at this Workspace; see scanPool.
	pool     *scanPool
	identity []int
	// scanUsed is how many of the pool's workers the last filter phase woke.
	// The pool is a high-water mark, so a tally summed across it has to stop
	// here or it reports a previous, wider execution's work as this one's.
	scanUsed int

	// joins is one execution-time binding per compiled join clause, indexed by
	// the slot its predInBound leaf carries. It lives here rather than in the
	// plan because a compiled Query is shared by every concurrent execution
	// while a join's collected set, its probe scratch, and its inner snapshot
	// belong to exactly one of them.
	joins []joinBinding
	// marks is the immutable-after-bind grouped state for correlated predicate
	// subqueries. Each evaluator aliases it read-only during the outer scan.
	marks []markBinding
	// matchQueries is one parsed TINQL query per ==> slot, in the order
	// assignMatchSlots numbered. It lives here rather than in the plan
	// because expansions resolve against the executing snapshot's index
	// dictionary: a compiled Query is shared by every concurrent execution
	// while the parse belongs to exactly one of them.
	matchQueries []tin.Query
	// matchIndexes parallels matchQueries: the generation-pinned tin index
	// each ==> slot parsed against, for index-pruned candidate masks. It
	// lives here rather than in the plan because the build belongs to the
	// executing snapshot's generation; nil entries decline to the full
	// scan. Like matchQueries it is rebound every execution and cleared
	// when the plan carries no ==> node, so a reused Workspace never
	// retains a build past its snapshot.
	matchIndexes []*tin.Index
	// matchShards parallels matchQueries on the segmented heap path: one
	// tin.Shard per segment index of the executing snapshot, searched in
	// parallel and merged exactly (ScoreSegmented for unexpanded term/AND
	// top-K, MatchGathered for masks). Empty entries decline to the
	// single index or the full scan. Result buffers persist across
	// executions for warm reuse; only the index pointers rebind.
	matchShards [][]tin.Shard
	// matchPatterns parallels matchQueries: the raw TINQL pattern each
	// slot parsed, for per-shard expansion when the shared parse reports
	// Expanded. Set alongside every binding; empty when unbound.
	matchPatterns [][]byte
	// matchTinBuilds parallels matchQueries on the durable path: the
	// generation-pinned build each ==> slot parsed against, carrying the
	// ordinal-to-stable-slot map for pruned candidate masks. Nil entries
	// decline to the full scan. It lives here rather than in the plan
	// because the build belongs to the executing snapshot's generation;
	// like matchQueries it is rebound every execution and cleared when the
	// plan carries no ==> node, so a reused Workspace never retains a
	// build past its snapshot.
	matchTinBuilds []*durable.TinBuild
	// matchTinScratch stages streaming sidecar reads for the durable
	// probe and SCORE() statistics; both run once per execution, on the
	// executing goroutine, so one warm scratch serves every slot. It is
	// allocated on first durable ==> use (see tinScratch), so executions
	// without full text never carry it.
	matchTinScratch *tin.SealedReadScratch
	// matchTinRouter is the live primary router the durable probe
	// validates candidate buckets against at plan time. It is set before
	// planning and read-only after, like matchQueries; a stale resolution
	// only ever declines a probe, never misroutes one.
	matchTinRouter *storeio.ResidentPrimaryRouter
	// matchTinHits is scratch for ordinal-to-slot resolution during ==>
	// pruning on the durable path.
	matchTinHits []durable.TinSlotHit
	// matchDocIDs is scratch for tin Match enumeration during ==> pruning.
	matchDocIDs []tin.DocID
	// matchScored is scratch for tin Score rankings during index-driven
	// top-K restriction. It lives on the Workspace so warm executions
	// reuse its capacity; entries are valid only for the execution that
	// filled them.
	matchScored []tin.Scored
	// tinTopKPlan is the plan whose index-driven top-K restriction engaged
	// in the last execution, or nil when none did. The pointer is the whole
	// signal: sort-skip readers match it against their own statement's
	// plan, so a restriction decided for one plan can never skip work for
	// another sharing this Workspace.
	tinTopKPlan *plan
	// matchScoreStats parallels matchQueries: the BM25 statistics for the
	// SCORE() slot, refreshed per execution by the scalar stage (not by
	// bindMatches) so statements without SCORE() pay nothing. Like
	// matchQueries it is rebound every execution; entries beyond the live
	// slots keep warm idf buffers for the next execution.
	matchScoreStats []tin.ScoreStats
	// correlations is the execution-local scalar tuple supplied by a containing
	// APPLY. Compiled plans carry only slot ordinals; values are copied here at
	// the synchronous child boundary and cleared before the Workspace is reused.
	correlations           []scalar
	correlationNeedles     []vibejson.Index
	correlationNeedleText  []byte
	correlationStarts      []int
	correlationEntries     []vibejson.IndexEntry
	correlationNeedleBytes int64

	// joinPairBudget bounds the multiplicative workspace of the one supported
	// fan-out join. It is configured before join binding and activated only
	// when pair materialization begins, so ordinary filter-column extraction
	// is not charged as pair storage.
	joinPairBudget joinPairBudget

	accs       []aggAcc
	interner   store.KeyInterner
	groups     []group
	groupKey   []byte
	groupOrder []int
	grouped    *groupedScratch

	// heapWorkBudget bounds the fixed row-proportional columns, selections,
	// ordering/grouping state, decoded text, and distinct group keys retained
	// by Segment and heap-snapshot execution. A durable database join also uses
	// it for the joined side's membership, Bloom filter, and reusable batch;
	// the driving durable scan keeps its own batch/spill accounting.
	heapWorkBudget heapWorkBudget
	// heapWorkParent is non-nil only on a join binding's nested scan Workspace.
	// Its decoded-text growth belongs to the parent execution's one account,
	// not to an independent per-clause limit.
	heapWorkParent       *heapWorkBudget
	heapWorkTextReserved int64

	aggregateBudget aggregateBudget
	aggregateOut    []byte
	// numeric is the decimal scratch for exact SUM and AVG output, allocated
	// on first use so plans without them pay one pointer.
	numeric        *sqlScalarDecimal
	aggregateLease aggregateLease
	liveComplex    *liveComplexScratch
}

func (w *Workspace) activeHeapWorkBudget() *heapWorkBudget {
	if w.heapWorkParent != nil {
		return w.heapWorkParent
	}
	return &w.heapWorkBudget
}

func (w *Workspace) checkCanceled() error {
	return cancellationError(w.cancel)
}

func (w *Workspace) admitDecodedText(bytes int) error {
	if w.heapWorkParent == nil {
		return w.heapWorkBudget.admitDecodedText(bytes)
	}
	return w.heapWorkParent.admitHighWater(
		"heap join decoded-text workspace",
		saturatedProduct(int64(bytes), 2),
		&w.heapWorkTextReserved,
	)
}

// clearBorrowedViews severs every document-backed view retained by a nested
// join scan while preserving its capacities. It is intentionally narrower
// than Release: decoded-text arenas, index tapes, masks, and ordinal buffers
// own their storage and remain warm; RawValue and scalar columns do not.
func (w *Workspace) clearBorrowedViews() {
	resetAggs(w.accs)
	for i := range w.raws {
		clear(w.raws[i])
		w.raws[i] = w.raws[i][:0]
	}
	clear(w.numRaws)
	w.numRaws = w.numRaws[:0]
	for i := range w.ctx.values {
		clear(w.ctx.values[i])
		w.ctx.values[i] = w.ctx.values[i][:0]
	}
	if w.ctx.cb != nil {
		for i := range w.ctx.cb.denseCols {
			w.ctx.cb.denseCols[i].reset()
		}
		w.ctx.cb.sel = w.ctx.cb.sel[:0]
	}
	for i := range w.ctx.nums {
		w.ctx.nums[i].reset()
	}
	for i := range w.pairValues {
		clear(w.pairValues[i])
		w.pairValues[i] = w.pairValues[i][:0]
	}
	for i := range w.pairNums {
		clear(w.pairNums[i])
		w.pairNums[i] = w.pairNums[i][:0]
	}
	if w.grouped != nil {
		clear(w.grouped.scalars)
		w.grouped.scalars = w.grouped.scalars[:0]
		resetAggs(w.grouped.accs)
		w.grouped.accs = w.grouped.accs[:0]
		w.grouped.columnarGroupOrdered = false
		w.grouped.columnarGroupOrderedPlan = nil
	}
	w.groups = w.groups[:0]
	clear(w.storeIndexes)
	w.storeIndexes = w.storeIndexes[:0]
	w.ctx.s = nil
	w.ctx.rows = 0
	w.eval.bindTo(nil)
	w.eval.bindMarks(nil)
	w.eval.bindMatches(nil)
	w.resetCorrelationBindings()
	w.eval.setWork(nil)
	if w.pool != nil {
		for i := range w.pool.workers {
			w.pool.workers[i].eval.bindTo(nil)
			w.pool.workers[i].eval.bindMarks(nil)
			w.pool.workers[i].eval.bindMatches(nil)
			w.pool.workers[i].eval.bindCorrelations(nil)
			w.pool.workers[i].eval.setWork(nil)
			w.pool.workers[i].release()
		}
	}
}

// Release drops all storage retained by w, returning it to its zero value.
// Reusing a warm Workspace normally gives better throughput, since
// the retained capacity is what makes a steady-state execution allocation-free;
// Release is for after an unusually large execution whose high-water capacity
// should not be pinned for the rest of the Workspace's lifetime.
//
// A Workspace also holds raw bytes and strings borrowed from the documents of
// the execution that filled it, so releasing one lets the source those views
// point into be collected.
func (w *Workspace) Release() {
	if w == nil {
		return
	}
	// The parked scan workers are retired before the reset, because the reset
	// is what makes them unreachable.
	w.releaseScanPool()
	*w = Workspace{}
}

func (w *Workspace) nextStoreMasks() []store.Mask {
	if w.storeMaskUsed == len(w.storeMasks) {
		w.storeMasks = append(w.storeMasks, nil)
	}
	i := w.storeMaskUsed
	w.storeMaskUsed++
	return w.storeMasks[i][:0]
}

func (w *Workspace) allocStoreMaskSlot() int {
	if w.storeMaskUsed == len(w.storeMasks) {
		w.storeMasks = append(w.storeMasks, nil)
	}
	i := w.storeMaskUsed
	w.storeMaskUsed++
	w.storeMasks[i] = w.storeMasks[i][:0]
	return i
}

func (w *Workspace) keepStoreMasks(masks []store.Mask) {
	w.storeMasks[w.storeMaskUsed-1] = masks
}

// execCtx is the columnar state for one execution. Its inner column slices
// persist inside Workspace and are overwritten on the next call.
type execCtx struct {
	s      *store.Segment
	cache  store.ShapeCache
	rows   int
	values [][]scalar
	nums   []numColumn
	cb     *columnBatchScratch
}

type numColumn struct {
	vals     []scalar
	i64      []int64
	nulls    []uint64
	rows     int
	hasNulls bool
	denseInt bool
}

// An evalScratch is everything a predicate mutates while evaluating a row, as
// opposed to the plan it reads, which is immutable and shared.
//
// It exists as one parameter rather than as Workspace fields because the filter
// phase runs on several goroutines over disjoint row ranges. Each worker has
// its own, so two workers evaluating the same predicate touch no common
// mutable state. That was already true of the containment indexer's entry
// scratch; a join leaf makes it load-bearing, because a lookup-bound one
// resolves a document and counts a probe on every row it sees.
//
// binds is the exception, and deliberately so: it is aliased from the
// Workspace rather than copied, because a binding is read-only once bindJoins
// has finished and copying the collected set or the Bloom filter per worker
// would undo the whole point of summarizing them once. What is per worker is
// probes, which is where every write during evaluation lands.
type evalScratch struct {
	entries []vibejson.IndexEntry
	// work is the one whole-execution account shared by every evaluator.
	// entriesReserved is this evaluator's current-execution high-water, so
	// several parallel tapes are summed rather than each receiving the limit.
	work            *heapWorkBudget
	entriesReserved int64
	err             error
	// text is the decoded-string arena a nested evaluation classifies through.
	// Only a join probe uses it; a top-level scan classifies into the phase
	// arenas the extraction owns.
	text         []byte
	binds        []joinBinding
	probes       []joinProbe
	marks        []markBinding
	correlations []scalar
	// matchQueries aliases the executing Workspace's parsed TINQL queries,
	// shared read-only across evaluators; matchScratch is this evaluator's
	// own transient per-slot scratch. bindMatches installs both together so
	// a worker can never see queries without scratch for them.
	matchQueries      []tin.Query
	matchScratch      []tin.TextScratch
	markLeftEntries   []vibejson.IndexEntry
	markRightEntries  []vibejson.IndexEntry
	markLeftReserved  int64
	markRightReserved int64
}

// containsTape indexes one containment haystack into the evaluator's reused
// entry storage and returns the resulting Index, which borrows src.
//
// It builds first and grows on [document.ErrIndexFull] rather than sizing the
// tape with [vibejson.RequiredIndexEntries] first. That count is a second
// complete validation pass over the same bytes, and it runs once per row here.
// The containment benchmark shows that exact pre-sizing costs more than the
// build it sizes. Build-and-retry is the shape store.Table.validateDocument
// and store.Segment.buildDoc already use, for exactly this reason; measured
// results live in docs/performance.md.
//
// The scratch outlives the scan, so a retry is a warmup cost and not a
// per-row one: the cold rows of a scan double the buffer a few times, and
// every row after that builds once into a buffer already big enough. The
// buffer only ever grows, so no size outlier can make it thrash, and growth
// doubles and stops at the width no document can exceed — the tape records
// one entry per value and per object key, and each of those spans at least
// one distinct source byte, so len(src)+2 entries always suffice — which is
// what bounds the loop.
func (s *evalScratch) containsTape(src []byte) (vibejson.Index, error) {
	return s.containsTapeFrom(src, len(src)/8+8)
}

// containsTapeFrom is containsTape with the cold-start width spelled out, the
// seam its growth test drives with a width too small for any real haystack.
//
// seed is deliberately an underestimate of a dense document rather than a
// bound on one: it is the same len/8+8 store.Table.validateDocument
// opens with, and it is what keeps the retained buffer near the widest
// haystack actually seen instead of near the widest one imaginable. A tape
// sized to the theoretical maximum would be five times the true width on
// ordinary documents and would stay that way for the evaluator's life, which
// is the cost this shape is meant to avoid, not to move somewhere else.
func (s *evalScratch) containsTapeFrom(src []byte, seed int) (vibejson.Index, error) {
	need := max(seed, 1)
	limit := len(src)
	if limit > int(^uint(0)>>1)-2 {
		limit = int(^uint(0) >> 1)
	} else {
		limit += 2
	}
	for {
		if cap(s.entries) < need {
			peak := saturatedBytes(int64(cap(s.entries)), int64(need))
			if s.work != nil {
				if err := s.work.admitContainmentTape(
					peak,
					&s.entriesReserved,
				); err != nil {
					s.parkError(err)
					return vibejson.Index{}, err
				}
			}
			s.entries = make([]vibejson.IndexEntry, need)
		}
		index, err := vibejson.BuildIndex(src, s.entries[:cap(s.entries)])
		if err != document.ErrIndexFull || cap(s.entries) >= limit {
			// At or above limit the buffer cannot be the reason a build
			// failed, so the error is reported rather than retried; that is
			// what keeps a broken width invariant from spinning here forever.
			if err == nil && s.work != nil {
				if budgetErr := s.work.admitContainmentTape(
					int64(len(index.Entries)),
					&s.entriesReserved,
				); budgetErr != nil {
					s.parkError(budgetErr)
					return vibejson.Index{}, budgetErr
				}
			}
			if err != nil {
				s.parkError(err)
			}
			return index, err
		}
		current := cap(s.entries)
		if current >= limit-current {
			need = limit
		} else {
			need = current * 2
		}
	}
}

func (s *evalScratch) setWork(work *heapWorkBudget) {
	s.work = work
	s.entriesReserved = 0
	s.err = nil
	s.markLeftReserved = 0
	s.markRightReserved = 0
	for i := range s.probes {
		s.probes[i].inner.setWork(work)
	}
}

func (s *evalScratch) parkError(err error) {
	if err != nil && s.err == nil {
		s.err = err
	}
}

func (s *evalScratch) firstError() error {
	if s.err != nil {
		return s.err
	}
	for i := range s.probes {
		if s.probes[i].err != nil {
			return s.probes[i].err
		}
		if s.probes[i].inner.err != nil {
			return s.probes[i].inner.err
		}
	}
	return nil
}

// errorOr preserves an error the evaluator already observed over a later
// cooperative cancellation. In particular, a durable join probe can park an
// I/O error in a bool-valued predicate; cancellation arriving after that read
// must not relabel storage failure as an ordinary client abort.
func (s *evalScratch) errorOr(fallback error) error {
	if err := s.firstError(); err != nil {
		return err
	}
	return fallback
}

// bindTo points s at the executing Workspace's join bindings and gives it one
// probe scratch per clause. It is called once per evaluator per execution —
// once on the calling goroutine, once per filter-phase worker — before any row
// is evaluated.
func (s *evalScratch) bindTo(binds []joinBinding) {
	for i := range s.probes {
		s.probes[i].reset()
	}
	s.binds = binds
	if len(binds) == 0 {
		s.probes = s.probes[:0]
		return
	}
	s.probes = resize(s.probes, len(binds))
	for i := range s.probes {
		s.probes[i].inner.setWork(s.work)
	}
}

// collectJoinStats folds every evaluator's probe tallies into the execution's
// stats. The counters live on the per-worker scratch rather than being written
// through a shared pointer during the scan, because a lookup binding counts a
// probe in the tightest loop this package has — and because a shared counter
// incremented from several workers would be a data race rather than a slow
// path.
func (w *Workspace) collectJoinStats(p *plan, stats *ExecStats) {
	if len(p.joins) == 0 {
		return
	}
	if p.fanOutJoin >= 0 {
		stats.JoinPairs = uint64(len(w.pairOuterScan))
	}
	for i := range p.joins {
		slot := p.joins[i].slot
		probe := &w.eval.probes[slot]
		stats.JoinProbes += probe.probes
		stats.JoinFilterRejected += probe.tested - probe.admitted
		w.eachScanWorker(func(sw *scanWorker) {
			if slot < len(sw.eval.probes) {
				stats.JoinProbes += sw.eval.probes[slot].probes
				stats.JoinFilterRejected += sw.eval.probes[slot].tested - sw.eval.probes[slot].admitted
			}
		})
	}
}

// nextCandidates returns an independent empty posting buffer. Candidate-tree
// evaluation never aliases its inputs with a merge output, so AND/OR can be
// assembled in linear passes without allocations after the buffers warm.
func (w *Workspace) nextCandidates() []int {
	if w.candidateUsed == len(w.candidates) {
		w.candidates = append(w.candidates, nil)
	}
	i := w.candidateUsed
	w.candidateUsed++
	return w.candidates[i][:0]
}

func (w *Workspace) keepCandidates(rows []int) {
	w.candidates[w.candidateUsed-1] = rows
}

// runInto executes p, overwriting dst while retaining its column and cell
// capacity. Callers must not reuse dst or w concurrently.
func (p *plan) runInto(dst *Result, s *store.Segment, w *Workspace, workers int) error {
	return p.runSegmentInto(dst, s, w, workers, false)
}

// runSegmentInto is runInto for a caller that may already have bound the
// plan's ==> slots, as a primary-key point source does against its table's
// durable snapshot.
func (p *plan) runSegmentInto(dst *Result, s *store.Segment, w *Workspace, workers int, matchesBound bool) error {
	if err := w.checkCanceled(); err != nil {
		return err
	}
	// A bare segment carries no index catalog, so ==> has nothing to parse
	// against here unless the caller bound it from a snapshot.
	if !matchesBound {
		if err := rejectTinMatch(p, "a bare segment"); err != nil {
			return err
		}
	}
	if p.hasLimit && p.limit == 0 && !p.requiresSQLDomainScan() {
		return prepareResult(dst, p, 0)
	}
	if err := w.activeHeapWorkBudget().admitPlanner(
		p, s.Len(), heapWorkSegment, s.Postings, 0,
	); err != nil {
		return err
	}
	w.candidateUsed = 0
	w.text = w.text[:0]
	w.lateText = w.lateText[:0]
	w.groupKey = w.groupKey[:0]
	w.groupOrder = w.groupOrder[:0]
	w.interner.Reset()

	candidates := p.candidateRows(s, w)
	if err := w.checkCanceled(); err != nil {
		return err
	}
	if candidates == nil {
		if handled, err := p.runDirectSegmentScalarCount(dst, s, w); err != nil {
			return err
		} else if handled {
			return nil
		}
	}
	compact := preferSparseRows(len(candidates), s.Len(), candidates != nil)
	var sourceRows []int
	if compact {
		sourceRows = candidates
	}
	scanRows := s.Len()
	if compact {
		scanRows = len(candidates)
	}
	if err := w.activeHeapWorkBudget().admitRows(
		p, scanRows, heapWorkSegment, workers,
	); err != nil {
		return err
	}

	ctx := &w.ctx
	ctx.s, ctx.rows = s, s.Len()
	if compact {
		ctx.rows = len(sourceRows)
	}
	if p.where == nil {
		// An unfiltered plan has no filter phase: every scanned row survives,
		// so splitting the extraction in two would only push the selection
		// out of cache between the pass that writes it and the pass that reads
		// it back. Materialize first, exactly as a scan always did.
		if err := ctx.extract(p, sourceRows, w); err != nil {
			return err
		}
		if p.singleRow && !p.grouped && !p.requiresSQLDomainScan() && len(p.joins) == 0 && (compact || candidates == nil) {
			return p.runAggregateDenseInto(dst, ctx, w)
		}
		if p.grouped && !p.requiresSQLDomainScan() && len(p.joins) == 0 && (compact || candidates == nil) {
			return p.runGroupedMode(dst, ctx, nil, true, w)
		}
		selected, err := p.selectRows(ctx, candidates, compact, w)
		if err != nil {
			return err
		}
		return p.emit(dst, ctx, selected, w)
	}
	if p.isFilteredCountStar() && (compact || candidates == nil) {
		n := scanWorkerCount(ctx.rows, workers)
		if n > 1 && len(p.filterCols) > 0 {
			rows := sourceRows
			if !compact {
				rows = w.identityRows(ctx.rows)
			}
			count, err := p.countSegmentParallel(ctx, w, rows, n)
			if err != nil {
				return err
			}
			return p.emitCountStarResult(dst, count)
		}
		if err := ctx.extractValues(p, p.filterCols, sourceRows, compact, &w.text, w); err != nil {
			return err
		}
		if count, ok, err := p.where.countSpanColumnBatch(ctx, 0, ctx.rows, w.cancel); err != nil {
			return err
		} else if ok {
			return p.emitCountStarResult(dst, count)
		}
		selected, err := p.selectRows(ctx, candidates, compact, w)
		if err != nil {
			return err
		}
		if err := w.eval.firstError(); err != nil {
			return err
		}
		return p.emitCountStarResult(dst, len(selected))
	}
	selected, err := p.filterSegmentRows(ctx, w, candidates, sourceRows, compact, workers)
	if err != nil {
		return err
	}
	selected, err = ctx.materialize(p, selected, sourceRows, compact, w)
	if err != nil {
		return err
	}
	return p.emit(dst, ctx, selected, w)
}

// emit reduces the selection to the result, whichever shape the plan has.
func (p *plan) emit(dst *Result, ctx *execCtx, selected []int, w *Workspace) error {
	if err := w.checkCanceled(); err != nil {
		return err
	}
	switch {
	case p.grouped:
		return p.runGroupedInto(dst, ctx, selected, w)
	case p.singleRow:
		return p.runAggregateInto(dst, ctx, selected, w)
	default:
		return p.runProjectionInto(dst, ctx, selected, w)
	}
}

// filterSegmentRows runs the filter phase over a Segment, in parallel when the
// scan is large enough to pay for the split. Parallelism is confined to the
// dense forms — a whole scan, or a compacted candidate list — because a
// candidate list walked in place is already a sparse read whose cost is the
// indirection rather than the per-row work a split would divide.
func (p *plan) filterSegmentRows(ctx *execCtx, w *Workspace, candidates, sourceRows []int, compact bool, workers int) ([]int, error) {
	n := scanWorkerCount(ctx.rows, workers)
	if n > 1 && len(p.filterCols) > 0 && (compact || candidates == nil) {
		rows := sourceRows
		if !compact {
			rows = w.identityRows(ctx.rows)
		}
		return p.selectSegmentParallel(ctx, w, rows, n)
	}
	if err := ctx.extractValues(p, p.filterCols, sourceRows, compact, &w.text, w); err != nil {
		return nil, err
	}
	selected, err := p.selectRows(ctx, candidates, compact, w)
	if err != nil {
		return nil, err
	}
	return selected, w.eval.firstError()
}

// runSnapshotInto executes p over one heap snapshot. catalog is the database
// snapshot that snapshot was captured with, or the zero value when the source
// named a single table; it is what a join clause resolves its inner
// table out of, and a plan carrying one never reaches here without it.
func (p *plan) runSnapshotInto(e *Exec, snapshot store.Snapshot, catalog heapCatalog) error {
	if err := e.Workspace.checkCanceled(); err != nil {
		return err
	}
	// An empty physical input cannot contribute a projected row. Binding has
	// already validated SQL arguments; keep aggregates, joins, marks and domain
	// scans on their ordinary paths, where empty-input semantics can differ.
	if snapshot.Len() == 0 && !p.grouped && !p.hasAggregate && len(p.joins) == 0 &&
		len(p.marks) == 0 && !p.requiresSQLDomainScan() {
		e.Stats = ExecStats{}
		return prepareResult(&e.Result, p, 0)
	}
	e.Workspace.joinPairBudget.configure(-1)
	if p.fanOutJoin >= 0 {
		pairBytes, err := normalizeJoinPairBytes(e.Options)
		if err != nil {
			return err
		}
		e.Workspace.joinPairBudget.configure(pairBytes)
	}
	// Joins bind before anything else looks at the predicate: every later stage,
	// from the direct-answer lanes through candidate masks to the filter phase's
	// per-row recheck, reads a join leaf as an ordinary membership, and it is
	// only an ordinary membership once its slot is filled. Binding here also
	// means it happens on the calling goroutine, before any worker exists, which
	// is what lets the bindings be shared read-only across the filter phase.
	// Runtime-typed SQL joins still bind and scan at LIMIT 0: PostgreSQL resolves
	// the ON operator before LIMIT can discard its rows.
	if p.hasLimit && p.limit == 0 && !p.requiresSQLDomainScan() {
		for i := range p.joins {
			if _, ok := catalog.Table(p.joins[i].collection); !ok {
				return fmt.Errorf(
					"query: join: table %q is not in the database snapshot",
					p.joins[i].collection,
				)
			}
		}
		if err := p.validateHeapMarkDependencies(catalog); err != nil {
			return err
		}
		e.Stats = ExecStats{}
		return prepareResult(&e.Result, p, 0)
	}
	if e.Workspace.liveComplex != nil {
		if handled, err := p.tryRunLiveComplexSnapshot(e, snapshot, catalog); err != nil {
			return err
		} else if handled {
			e.Workspace.collectJoinStats(p, &e.Stats)
			return nil
		}
	}
	if err := p.bindMatches(&e.Workspace, snapshot, catalog); err != nil {
		return err
	}
	if err := p.bindJoins(
		&e.Workspace, snapshot, catalog,
		e.Options.JoinMembershipMax, e.Options.JoinFilterScanRatio,
		&e.Workspace.joinPairBudget,
		e.Workspace.activeHeapWorkBudget(),
		&e.Stats,
	); err != nil {
		return err
	}
	if err := p.bindMarks(
		&e.Workspace, snapshot, catalog, e.Workspace.activeHeapWorkBudget(),
	); err != nil {
		return err
	}
	if err := e.Workspace.checkCanceled(); err != nil {
		return err
	}
	err := p.runSnapshotRowsWithStats(&e.Result, snapshot, catalog, &e.Workspace, e.Options.Workers, e.Options.TableStats)
	e.Workspace.collectJoinStats(p, &e.Stats)
	return err
}

func (p *plan) runSnapshotRows(dst *Result, snapshot store.Snapshot, catalog heapCatalog, w *Workspace, workers int) error {
	return p.runSnapshotRowsWithStats(dst, snapshot, catalog, w, workers, planner.TableStatistic{})
}

func (p *plan) runSnapshotRowsWithStats(dst *Result, snapshot store.Snapshot, catalog heapCatalog, w *Workspace, workers int, tableStats planner.TableStatistic) error {
	if err := w.checkCanceled(); err != nil {
		return err
	}
	w.candidateUsed = 0
	w.storeMaskUsed = 0
	w.tinTopKPlan = nil
	w.clearColumnarGroupOrdered()
	w.text = w.text[:0]
	w.lateText = w.lateText[:0]
	w.groupKey = w.groupKey[:0]
	w.groupOrder = w.groupOrder[:0]
	// The pair space is emptied here rather than in the expansion, so that a
	// plan that never reaches the expansion — a direct-answer lane, or an error
	// on the way — cannot leave the previous execution's pair count to be read
	// back as this one's.
	w.pairInner = w.pairInner[:0]
	w.pairInnerPair = w.pairInnerPair[:0]
	w.interner.Reset()
	if p.fanOutJoin < 0 && len(p.marks) == 0 {
		if handled, err := p.runDirectSnapshotAggregate(dst, snapshot, w); err != nil {
			return err
		} else if handled {
			return nil
		}
	}
	if p.fanOutJoin < 0 && len(p.marks) == 0 {
		if handled, err := p.runDirectSnapshotStringCountGroups(dst, snapshot, w); err != nil {
			return err
		} else if handled {
			return nil
		}
	}
	chunks := snapshot.Chunks()
	if err := w.activeHeapWorkBudget().admitPlanner(
		p, snapshot.Len(), heapWorkSnapshot, false, chunks,
	); err != nil {
		return err
	}
	if p.fanOutJoin < 0 && len(p.marks) == 0 {
		// The direct-answer lanes count and reduce the driving table's
		// rows. A fan-out plan's row count is its pairs, which those lanes have
		// no way to reach, so they decline rather than answer confidently about
		// the wrong cardinality.
		if handled, err := p.runDirectSnapshotIndexedCountWithStats(dst, snapshot, w, tableStats); err != nil {
			return err
		} else if handled {
			return nil
		}
	}
	if p.fanOutJoin < 0 && len(p.marks) == 0 {
		if handled, err := p.runDirectSnapshotScalarCount(dst, snapshot, w); err != nil {
			return err
		} else if handled {
			return nil
		}
	}
	// An index-driven top-K restriction replaces the mask probe outright:
	// the ranked survivors arrive in score order, so no candidate
	// enumeration runs at all. Any decline falls through to the ordinary
	// mask scan below, which resets the row list first.
	topK := p.tinTopK.set && applyTinTopK(w, p.tinTopK)
	if topK {
		w.tinTopKPlan = p
	}
	compact := topK
	scanRows := len(w.storeRows)
	var masks []store.Mask
	var maskExact bool
	if !topK {
		var err error
		masks, maskExact, err = p.storeCandidateMasksModeWithStats(snapshot, w, false, tableStats)
		if err != nil {
			return err
		}
		if err := w.checkCanceled(); err != nil {
			return err
		}
		candidateCount := 0
		for i, mask := range masks {
			if err := cancellationCheckpoint(w.cancel, i); err != nil {
				return err
			}
			candidateCount += bits.OnesCount64(mask.Bits)
		}
		// A lone ==> over an exact mask compacts at any selectivity:
		// the row list costs nanoseconds per row while the recheck it
		// replaces costs a retokenize, so enumerating the verdict set
		// wins even when it names nearly every row. Downstream paths
		// keep their selective tuning, which stays correct (only
		// cheaper than the scan it replaces), and the identity
		// selection below stays valid because storeRows still
		// enumerates exactly the verdict set.
		loneMatch := p.where != nil && p.where.kind == predMatch && len(p.where.kids) == 0
		compact = masks != nil && (candidateCount <= snapshot.Len()/2 ||
			(loneMatch && maskExact))
		scanRows = snapshot.Len()
		if compact {
			scanRows = candidateCount
		}
	}
	if err := w.activeHeapWorkBudget().admitRows(
		p, scanRows, heapWorkSnapshot, workers,
	); err != nil {
		return err
	}
	if !topK {
		w.storeRows = w.storeRows[:0]
		if compact {
			for i, mask := range masks {
				if err := cancellationCheckpoint(w.cancel, i); err != nil {
					return err
				}
				for word := mask.Bits; word != 0; word &= word - 1 {
					w.storeRows = append(w.storeRows, store.Location{
						Chunk: mask.Chunk,
						Slot:  uint8(bits.TrailingZeros64(word)),
					})
				}
			}
		}
	}

	ctx := &w.ctx
	ctx.s, ctx.rows = nil, snapshot.Len()
	if compact {
		ctx.rows = len(w.storeRows)
	}
	if p.where == nil && p.fanOutJoin < 0 {
		if err := ctx.extractSnapshotValues(p, snapshot, p.lateCols, w.storeRows, compact, &w.lateText, w); err != nil {
			return err
		}
		if err := ctx.extractSnapshotNums(p, snapshot, w.storeRows, compact, w); err != nil {
			return err
		}
		if !p.requiresSQLDomainScan() && len(p.joins) == 0 {
			if p.singleRow && !p.grouped {
				return p.runAggregateDenseInto(dst, ctx, w)
			}
			if p.grouped {
				return p.runGroupedMode(dst, ctx, nil, true, w)
			}
		}
		selected, err := p.selectRows(ctx, nil, compact, w)
		if err != nil {
			return err
		}
		return p.emit(dst, ctx, selected, w)
	}
	if p.where == nil {
		if err := ctx.extractSnapshotValues(
			p, snapshot, p.filterCols, w.storeRows, compact, &w.text, w,
		); err != nil {
			return err
		}
		selected, err := p.selectRows(ctx, nil, compact, w)
		if err != nil {
			return err
		}
		selected, err = ctx.materializeFanOut(
			p, snapshot, catalog, selected, compact, w,
		)
		if err != nil {
			return err
		}
		return p.emit(dst, ctx, selected, w)
	}
	var selected []int
	var err error
	// A lone ==> over an exact mask is verdict-proven twice: the top-K
	// restriction ranked exactly the admitted rows, and an exact
	// candidate mask enumerates exactly them (state-keyed index,
	// injective slot addresses, Match/transient differential). Either
	// way every scanned row keeps, so the identity selection skips the
	// per-row re-tokenize. Compact is load-bearing for the mask half:
	// only compact mode enumerates the verdict set in storeRows; a
	// non-compact scan leaves storeRows empty and filters by mask probe
	// plus recheck, so it stays on the rechecked path.
	proven := topK || (compact && maskExact && masks != nil)
	if proven && !p.hasSQLJoinComparison() && !p.runtimeSQLPaths && len(p.joins) == 0 &&
		p.where != nil && p.where.kind == predMatch && len(p.where.kids) == 0 {
		// Extract the filter columns the later stages still read and
		// take the identity selection. The shape guards re-prove the
		// pushdown contract locally (no joins, no runtime path domains,
		// a bare match predicate), so a plan that ever diverges from
		// its spec falls back to the rechecked scan.
		if err := ctx.extractSnapshotValues(p, snapshot, p.filterCols, w.storeRows, compact, &w.text, w); err != nil {
			return err
		}
		if err := cancellationCheckpoint(w.cancel, ctx.rows); err != nil {
			return err
		}
		selected = resize(w.selected[:0], ctx.rows)
		for row := range selected {
			selected[row] = row
		}
		w.selected = selected
		if err := w.eval.firstError(); err != nil {
			return err
		}
	} else {
		if p.isFilteredCountStar() {
			if n := scanWorkerCount(ctx.rows, workers); n > 1 && len(p.filterCols) > 0 {
				if count, ok, cerr := p.countSnapshotParallel(ctx, w, snapshot, compact, n); cerr != nil {
					return cerr
				} else if ok {
					return p.emitCountStarResult(dst, count)
				}
			} else {
				if err := ctx.extractSnapshotValues(p, snapshot, p.filterCols, w.storeRows, compact, &w.text, w); err != nil {
					return err
				}
				if count, ok, cerr := p.where.countSpanColumnBatch(ctx, 0, ctx.rows, w.cancel); cerr != nil {
					return cerr
				} else if ok {
					return p.emitCountStarResult(dst, count)
				}
				selected, err = p.selectRows(ctx, nil, compact, w)
				if err != nil {
					return err
				}
				if err := w.eval.firstError(); err != nil {
					return err
				}
				return p.emitCountStarResult(dst, len(selected))
			}
		}
		selected, err = p.filterSnapshotRows(ctx, w, snapshot, compact, workers)
		if err != nil {
			return err
		}
	}
	if p.fanOutJoin >= 0 {
		selected, err = ctx.materializeFanOut(p, snapshot, catalog, selected, compact, w)
	} else {
		selected, err = ctx.materializeSnapshot(p, snapshot, selected, compact, w)
	}
	if err != nil {
		return err
	}
	return p.emit(dst, ctx, selected, w)
}

// filterSnapshotRows is filterSegmentRows over a heap snapshot. The parallel
// path may decline, which is why it answers with a flag rather than a nil
// selection: a filter that selected nothing is a real answer and must not be
// mistaken for one.
func (p *plan) filterSnapshotRows(ctx *execCtx, w *Workspace, snapshot store.Snapshot, compact bool, workers int) ([]int, error) {
	if n := scanWorkerCount(ctx.rows, workers); n > 1 && len(p.filterCols) > 0 {
		selected, ok, err := p.selectSnapshotParallel(ctx, w, snapshot, compact, n)
		if err != nil || ok {
			return selected, err
		}
	}
	if err := ctx.extractSnapshotValues(p, snapshot, p.filterCols, w.storeRows, compact, &w.text, w); err != nil {
		return nil, err
	}
	selected, err := p.selectRows(ctx, nil, compact, w)
	if err != nil {
		return nil, err
	}
	return selected, w.eval.firstError()
}

func preferSparseRows(candidates, total int, hasBound bool) bool {
	return hasBound && candidates <= total/2
}
