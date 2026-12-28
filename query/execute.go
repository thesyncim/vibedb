package query

import (
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tin"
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
	return w.storeMasks[w.allocStoreMaskSlot()]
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
