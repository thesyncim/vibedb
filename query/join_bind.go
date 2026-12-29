package query

import (
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibetin/tin"
)

// --- execution-time binding -------------------------------------------------

// joinMembershipMax is how many inner join-key values the binder collects
// before it abandons the membership strategy and drives the join as a per-row
// keyed lookup instead.
//
// BenchmarkJoinThresholdSweep establishes the crossover. The threshold counts
// values rather than bytes because comparison work and cache footprint scale
// with entry count, not spelling. Exact measurements and the reason for using
// one conservative threshold for indexed and unindexed joins live in
// docs/performance.md.
const joinMembershipMax = 2048

// joinBloomScanRatio is how many inner rows the binder will scan, per outer row,
// to build a semi-join reduction filter.
//
// BenchmarkJoinCostModel establishes the break-even. This is not a cardinality
// estimate: both inputs are exact counts already materialized before the scan,
// and keepFiltering measures rejection on real rows. The gate only bounds how
// much pre-scan work may be spent before that evidence exists. Exact cost tables
// and reproduction commands live in docs/performance.md.
const joinBloomScanRatio = 4

// joinBatchRows is how many inner rows are extracted, filtered, and collected
// per pass. Batching is what makes "bounded by a threshold" true of work and
// memory and not only of the answer: an unbatched inner run would materialize a
// column per path over the whole inner table before the first value was
// collected, so the threshold would bound what was kept after the scan had
// already paid for everything.
const joinBatchRows = 1024

// A joinBindMode is the strategy the binder measured its way into.
type joinBindMode uint8

const (
	// joinBindNone is an unbound clause. It matches no outer row, so a binding
	// that was somehow never filled fails closed rather than admitting
	// everything.
	joinBindNone joinBindMode = iota
	// joinBindSet pushed the collected values down as a membership.
	joinBindSet
	// joinBindProbe drives the join as a per-row keyed lookup.
	joinBindProbe
	// joinBindBuild materialized the joined side so the pairs can be produced.
	// It is not one of the strategies the binder measures between: a clause
	// that fans out has no choice, because the question it answers is which
	// rows match rather than whether any do.
	joinBindBuild
)

// A joinBinding is one join clause's execution-time state. It lives in the
// executing [Workspace] rather than in the compiled plan, because the plan is
// immutable and shared by every concurrent execution while these values belong
// to exactly one.
//
// Its retained capacity follows the Workspace's high-water rule, with the
// threshold as a ceiling the rest of the Workspace does not have: a binding
// never holds more than joinMembershipMax alternatives, so the storage a join
// pins is bounded by configuration rather than by the size of the largest
// table it ever ran against. [Workspace.Release] gives it back.
type joinBinding struct {
	// sqlInnerKinds consumes the padding that already preceded lits, so SQL's
	// cold diagnostic provenance does not widen a Workspace binding on either
	// 32- or 64-bit targets. The compiled leaf/plan supplies its existing slot;
	// this byte records only live domains observed on the build side.
	mode          joinBindMode
	sqlInnerKinds uint8
	sem           semanticOrder
	// Pack both scan flags into the remaining padding before lits.
	filtering, overflowed bool

	// lits is the collected inner join-key set, sorted by compareScalar and
	// deduplicated exactly like a compile-time membership's. The deduplication
	// is also what makes the semi-join contract hold: two inner documents with
	// the same key are one alternative, so they cannot select an outer row
	// twice.
	lits []scalar
	// needles is the exact-index needle per alternative, in lits' order, or
	// empty when the set cannot be probed through an index — because the outer
	// path has no ready single-column exact index, or because an alternative is
	// a container and exact indexes hold scalars. A partial needle list would be
	// an unsound candidate bound, so it is all or nothing.
	needles []vibejson.Index
	// text owns every byte lits views, and needleText every byte needles views.
	// The values are copied out of the inner extraction because that
	// extraction's buffers are reused batch to batch and by nothing else;
	// appending never rewrites what an earlier value already views, and a
	// reallocation leaves the old array alive behind the views holding it, so a
	// collected value stays correct for the whole execution.
	text       []byte
	needleText []byte
	starts     []int
	entries    []vibejson.IndexEntry
	// textReserved is the largest live-plus-growing text arena footprint this
	// binding admitted in the current execution. It is per binding because all
	// joined sides coexist; one global high-water mark would undercount them.
	textReserved int64

	// snapshot and plan are the probe mode's state: the inner table at the
	// joined instant, and the compiled filter a probe evaluates against one of
	// its documents. Both are read-only once bind has finished, which is what
	// lets the filter phase's workers share this whole binding; everything a
	// probe writes lives in the per-worker joinProbe instead.
	snapshot store.Snapshot
	plan     *plan

	// bloom is the semi-join reduction filter a lookup binding may carry: a
	// fixed-size summary of every inner join key that survived the inner
	// filter, consulted before each probe. It is only ever a prefilter — the
	// probe behind it stays authoritative — so its one-sided error costs
	// probes and never rows. See join_bloom.go.
	bloom joinBloom
	// build is the fan-out side: every surviving joined row, indexed by its
	// join value. It is filled instead of lits and bloom, never alongside
	// them — a clause either produces rows or decides existence.
	build joinBuild
	// candidates is the exact number of inner rows this bind will scan,
	// filtering is whether it is scanning them into a filter, and overflowed
	// is whether it has already crossed the membership threshold. The three
	// exist as fields rather than locals because the table loop is split
	// across collect and drain, which run once per batch.
	candidates int
	// scanned counts the inner candidate rows read so far and outerRows the
	// driving table's length. Together with the filter's insert count they
	// are what the mid-scan abandon check reads: the inner predicate's observed
	// selectivity, measured on the rows already paid for.
	scanned   int
	outerRows int
	ratio     int

	// scan is the inner side's own transient storage. It is a Workspace per
	// join clause rather than one shared with the outer run because the outer
	// run overwrites its own buffers, and because two join clauses in one query
	// would otherwise overwrite each other's.
	scan  Workspace
	masks []store.Mask
	rows  []store.Location
	keys  []string

	// file is the durable inner side, filled instead of snapshot when the join
	// resolves against a durable database. Exactly one of the two is live: a
	// clause binds against one catalog, and file.snapshot being non-nil is what
	// routes matches to the durable probe. See join_file.go.
	file fileJoinSide
}

// reset returns b to an unbound state while keeping its storage. Everything
// that can hold a borrowed view is cleared rather than only truncated: the
// collected alternatives, the probe's one-row columns, and the batch's borrowed
// keys all point into the previous execution's inner snapshot, and leaving them
// reachable through the retained capacity would pin that whole table's
// byte arena for the Workspace's lifetime. This is the discipline
// runGroupedInto already applies to stale groups and Result.prepare to stale
// cells; a join has three more places to apply it because it borrows from a
// second table.
func (b *joinBinding) reset() {
	clear(b.lits)
	b.lits = b.lits[:0]
	b.needles = b.needles[:0]
	b.text = b.text[:0]
	b.textReserved = 0
	b.needleText = b.needleText[:0]
	clear(b.keys)
	b.keys = b.keys[:0]
	b.mode = joinBindNone
	b.sqlInnerKinds = 0
	b.sem = semanticDefault
	b.build.sem = semanticDefault
	b.snapshot = store.Snapshot{}
	b.plan = nil
	b.candidates = 0
	b.filtering = false
	b.overflowed = false
	b.scanned = 0
	b.outerRows = 0
	b.scan.clearBorrowedViews()
	b.scan.cancel = nil
	b.scan.heapWorkParent = nil
	b.scan.heapWorkTextReserved = 0
	b.bloom.disable()
	b.build.reset()
	b.file.reset()
}

// resetJoinBindings clears every logical binding before a reused Exec starts
// another query. The slice and all of its buffers remain as warm high-water
// storage, but no prior heap or durable snapshot, borrowed scalar, or built
// row stays reachable when the next plan has fewer joins, no joins, LIMIT 0,
// or fails before binding.
func (w *Workspace) resetJoinBindings() {
	for i := range w.joins {
		w.joins[i].reset()
	}
	w.eval.bindTo(nil)
	if w.pool != nil {
		for i := range w.pool.workers {
			w.pool.workers[i].eval.bindTo(nil)
		}
	}
	w.scanUsed = 0
}

// bindJoins resolves every join clause against catalog and fills w's bindings,
// so that by the time the outer scan starts each predInBound leaf is either a
// membership it can search (and candidate generation can lower to a mask
// intersection) or a probe it can call.
//
// outer is the driving table's own view, consulted only for its declared
// index catalog: whether the outer join path carries a ready exact index is
// what decides if building needles for the collected set can pay for itself.
func (p *plan) bindJoinsWith(
	w *Workspace,
	limit int,
	workBudget *heapWorkBudget,
	indexes func() []store.IndexInfo,
	bindOne func(j *planJoin, b *joinBinding, limit int) error,
) error {
	if err := w.cancel.err(); err != nil {
		return err
	}
	if len(p.joins) == 0 {
		w.eval.bindTo(nil)
		w.scanUsed = 0
		return nil
	}
	if limit <= 0 {
		limit = joinMembershipMax
	}
	for len(w.joins) < len(p.joins) {
		w.joins = append(w.joins, joinBinding{})
	}
	defer func() { w.eval.bindTo(w.joins[:len(p.joins)]) }()
	w.storeIndexes = indexes()
	for i := range p.joins {
		if err := w.cancel.checkpoint(i); err != nil {
			return err
		}
		j := &p.joins[i]
		b := &w.joins[j.slot]
		b.sem = j.sem
		b.build.sem = j.sem
		if err := bindOne(j, b, limit); err != nil {
			return err
		}
		if b.mode == joinBindSet {
			if err := b.buildNeedles(p.valuePaths[j.outerPath].indexPath(), w.storeIndexes, workBudget); err != nil {
				if !errors.Is(err, ErrWorkBudget) {
					return err
				}
				b.needles = b.needles[:0]
			}
		}
	}
	return nil
}

func (j *planJoin) finishBindCollect(
	b *joinBinding,
	stoppable, overflowed bool,
	workBudget *heapWorkBudget,
	workMark int64,
	stats *ExecStats,
	err error,
) error {
	if err != nil {
		if !stoppable || !errors.Is(err, ErrWorkBudget) {
			return err
		}
		heapSnap, fileSnap := b.snapshot, b.file.snapshot
		b.discardJoinAttempt()
		b.snapshot, b.file.snapshot = heapSnap, fileSnap
		workBudget.rollback(workMark)
		overflowed = true
		b.filtering = false
		b.bloom.disable()
	}
	b.plan = j.inner
	b.sem = j.sem
	b.build.sem = j.sem
	j.installStrategy(b, overflowed, stats)
	j.recordSQLInnerKinds(b)
	return b.scan.cancel.err()
}

func (p *plan) bindJoins(
	w *Workspace,
	outer store.Snapshot,
	catalog heapCatalog,
	limit, ratio int,
	pairBudget *joinPairBudget,
	workBudget *heapWorkBudget,
	stats *ExecStats,
) error {
	return p.bindJoinsWith(w, limit, workBudget,
		func() []store.IndexInfo { return outer.AppendIndexes(w.storeIndexes[:0]) },
		func(j *planJoin, b *joinBinding, limit int) error {
			return j.bind(b, catalog, limit, outer.Len(), ratio, pairBudget, workBudget, w.cancel, stats, w.matchQueries)
		})
}

func (j *planJoin) beginBind(b *joinBinding, cancel *CancelFlag, matches []tin.Query, ok bool) error {
	b.reset()
	b.sem = j.sem
	b.build.sem = j.sem
	b.scan.cancel = cancel
	// Slots are statement-global, so the clause's inner scan aliases the
	// outer binding: bindMatches already parsed its ==> nodes against this
	// same inner snapshot. Installed after reset, which clears the scan.
	if matches != nil {
		b.scan.eval.bindMatches(matches)
	}
	if err := b.scan.cancel.err(); err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf(
			"query: join: table %q is not in the database snapshot", j.collection)
	}
	if j.runtimeSQLJoinComparison() && j.innerPath == joinPrimaryKey {
		// Table keys are a declared text domain even when the inner WHERE
		// has no survivor (or the table is empty).
		b.sqlInnerKinds |= 1 << uint(kindString-1)
	}
	return nil
}

// bind runs one join clause's inner side and installs the strategy it measured.
func (j *planJoin) bind(
	b *joinBinding,
	catalog heapCatalog,
	limit, outerRows, ratio int,
	pairBudget *joinPairBudget,
	workBudget *heapWorkBudget,
	cancel *CancelFlag,
	stats *ExecStats,
	matches []tin.Query,
) error {
	inner, ok := catalog.Table(j.collection)
	if err := j.beginBind(b, cancel, matches, ok); err != nil {
		return err
	}

	if j.fanOut {
		// A fan-out clause has nothing to measure: the pairs have to be
		// produced, so the joined side has to be materialized whatever its
		// size. The whole adaptive apparatus above it is for the question this
		// clause is not asking.
		if err := j.buildSide(b, inner, pairBudget, workBudget); err != nil {
			return err
		}
		b.mode = joinBindBuild
		j.recordSQLInnerKinds(b)
		if stats != nil {
			stats.JoinBuilds++
			stats.JoinBuildRows += uint64(len(b.build.rows))
		}
		return nil
	}

	// The inner side may stop early only where the join can fall back to a
	// lookup, which needs the O(1) keyed probe. Joining against an inner field
	// has no such probe — an exact index answers one value per call, and without
	// one the fallback degrades to an inner scan per outer row — so that set is
	// collected in full rather than truncated. A join never returns partial
	// results; the threshold picks between strategies where two exist.
	stoppable := j.innerPath == joinPrimaryKey
	workMark := int64(0)
	if workBudget != nil {
		workMark = workBudget.checkpoint()
	}
	overflowed, err := j.collect(
		b, inner, limit, outerRows, ratio, stoppable, workBudget,
	)
	b.snapshot = inner
	return j.finishBindCollect(b, stoppable, overflowed, workBudget, workMark, stats, err)
}

// discardJoinAttempt makes an adaptive primary-key build's storage unreachable
// before its budget reservation is rolled back. This is an exhaustion path,
// so correctness wins over warm reuse: retaining the abandoned capacities
// would let the driving scan allocate the rolled-back bytes alongside them and
// exceed the execution limit in real memory.
func (b *joinBinding) discardJoinAttempt() {
	b.lits = nil
	b.needles = nil
	b.text = nil
	b.textReserved = 0
	b.needleText = nil
	b.starts = nil
	b.entries = nil
	b.rows = nil
	b.keys = nil
	b.masks = nil
	b.scan.Release()
	b.file.index.Release()
	b.file.docs = store.Segment{}
	b.file.data = nil
	b.file.ends = nil
	b.file.keys = nil
	b.file.keyText = nil
	b.file.overflow = nil
	b.file.masks = nil
	b.file.batchRows = 0
	b.file.snapshot = nil
	b.bloom.blocks = nil
	b.bloom.disable()
}

// installStrategy turns a finished inner table into the binding the outer
// scan will read: a lookup if the set overflowed its threshold, a sorted
// membership if it did not.
//
// It is shared by the heap and durable binders rather than written twice
// because the strategy choice is a property of the measured cardinalities, not
// of the storage backend. Two copies would be two places for the threshold, the
// deduplication, and the filter's arming to drift — and the differential tests
// compare results, which would not notice a backend quietly choosing the other
// sound strategy. The caller has already installed whichever inner snapshot a
// probe would resolve against.
func (j *planJoin) installStrategy(b *joinBinding, overflowed bool, stats *ExecStats) {
	if overflowed {
		// The partial set is dropped rather than kept and topped up: it is a
		// prefix of the inner side in chunk order, and a prefix is exactly the
		// silent truncation this must not produce. What survives it is the
		// filter, which summarizes every surviving key rather than a prefix of
		// them and is therefore not a truncation of anything.
		clear(b.lits)
		b.lits = b.lits[:0]
		b.text = b.text[:0]
		b.mode = joinBindProbe
		if stats != nil {
			stats.JoinLookups++
			if b.bloom.active {
				stats.JoinFilters++
				stats.JoinFilterKeys += b.bloom.inserted
			}
		}
		return
	}

	// A membership never consults the filter, and leaving one armed would only
	// invite a future reader to wire it into a path where a false positive has
	// no exact probe behind it to correct it.
	b.bloom.disable()
	if b.sem != semanticDefault {
		slices.SortFunc(b.lits, func(a, c scalar) int { return compareSemantic(b.sem, a, c) })
		b.lits = slices.CompactFunc(b.lits, func(a, c scalar) bool { return compareSemantic(b.sem, a, c) == 0 })
	} else {
		slices.SortFunc(b.lits, compareScalar)
		b.lits = slices.CompactFunc(b.lits, func(a, c scalar) bool { return compareScalar(a, c) == 0 })
	}
	b.mode = joinBindSet
	if stats != nil {
		stats.JoinMemberships++
		stats.JoinKeys += uint64(len(b.lits))
	}
}
