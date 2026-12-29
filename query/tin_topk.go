package query

import (
	"cmp"
	"math"
	"runtime"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/store"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibemem/memlife"
	"github.com/thesyncim/vibetin/tin"
)

const (
	tinTopKPoolMaxElems = 1 << 20
	tinTopKVibeExprMaxK = 1024
	maxTinTopKExecPools = 64
)

type tinTopKExecKey struct {
	k       int
	minMode bool
}

type tinTopKScratch struct {
	scores    *exprjit.OffHeapFloat64Slice
	idx       []int32
	outScores []float64
	out       []tin.Scored
}

func (sc *tinTopKScratch) reset() bool {
	if sc.scores != nil && sc.scores.Cap() > tinTopKPoolMaxElems ||
		cap(sc.idx) > tinTopKPoolMaxElems || cap(sc.out) > tinTopKPoolMaxElems {
		sc.scores.Release()
		sc.scores = nil
		return false
	}
	sc.scores.Reset()
	sc.idx = sc.idx[:0]
	sc.outScores = sc.outScores[:0]
	sc.out = sc.out[:0]
	return true
}

func (sc *tinTopKScratch) ensureOut(k int) ([]int32, []float64) {
	sc.idx = resize(sc.idx[:0], k)
	sc.outScores = resize(sc.outScores[:0], k)
	return sc.idx, sc.outScores
}

var (
	tinTopKCodeCache = exprjit.NewCodeCache(exprjit.DefaultCodeCacheBytes)
	tinTopKScoreProg = &exprjit.Program{
		Nodes:      []exprjit.Node{exprjit.F64ColRef(0)},
		NumCols:    1,
		FilterNode: -1,
		ValueNode:  0,
		Sink:       exprjit.SinkTopKF64,
	}
	tinTopKScratchPool = memlife.NewPool(nil, (*tinTopKScratch).reset)
	tinTopKExecPoolsMu sync.RWMutex
	tinTopKExecPools   = make(map[tinTopKExecKey]*memlife.Pool[exprjit.DynamicTopKExecutor], 16)
)

func newTinTopKExecPool(need int, minMode bool) *memlife.Pool[exprjit.DynamicTopKExecutor] {
	p := memlife.NewPool(
		func() *exprjit.DynamicTopKExecutor {
			e, err := exprjit.NewDynamicTopKExecutor(exprjit.DynamicTopKConfig{
				K:       need,
				MinMode: minMode,
				Cache:   tinTopKCodeCache,
			})
			if err != nil {
				return nil
			}
			return e
		},
		func(e *exprjit.DynamicTopKExecutor) bool {
			return e != nil
		},
	)
	return &p
}

func acquireTinTopKExec(need int, minMode bool) (*exprjit.DynamicTopKExecutor, *memlife.Pool[exprjit.DynamicTopKExecutor], error) {
	key := tinTopKExecKey{k: need, minMode: minMode}
	tinTopKExecPoolsMu.RLock()
	pool := tinTopKExecPools[key]
	tinTopKExecPoolsMu.RUnlock()
	if pool == nil {
		tinTopKExecPoolsMu.Lock()
		pool = tinTopKExecPools[key]
		if pool == nil && len(tinTopKExecPools) < maxTinTopKExecPools {
			pool = newTinTopKExecPool(need, minMode)
			tinTopKExecPools[key] = pool
		}
		tinTopKExecPoolsMu.Unlock()
	}
	if pool != nil {
		if exec := pool.Get(); exec != nil {
			return exec, pool, nil
		}
		return nil, nil, exprjit.ErrInvalidIR
	}
	exec, err := exprjit.NewDynamicTopKExecutor(exprjit.DynamicTopKConfig{
		K:       need,
		MinMode: minMode,
		Cache:   tinTopKCodeCache,
	})
	return exec, nil, err
}

func releaseTinTopKExec(exec *exprjit.DynamicTopKExecutor, pool *memlife.Pool[exprjit.DynamicTopKExecutor]) {
	if exec == nil {
		return
	}
	if pool != nil {
		pool.Put(exec)
		return
	}
	_ = exec.Close()
}

// tinBM25TopKRequest describes a columnar hybrid BM25 + optional SQL filter
// Top-K query executed through vibeexpr BuildTINBM25TopKProgram and
// DynamicTopKExecutor (or the specialized no-NULL bitset-skipping kernel when
// unfiltered). Callers may back Input slices with off-heap vibemem buffers
// for zero-copy execution.
type tinBM25TopKRequest struct {
	Spec     exprjit.BM25TopKSpec
	Input    exprjit.EvalInput
	TopK     int
	Offset   int
	Desc     bool
	ZoneMaps []exprjit.ZoneMap
}

// execTinBM25TopK executes req via vibeexpr and appends the ranked (DocID, Score)
// window [Offset : Offset+TopK] to out. Returns ok=false for unsupported shapes
// (overflowed window, > MaxBitsets terms, > MaxInt32 rows) so callers fall back
// cleanly without changing semantics.
func execTinBM25TopK(req *tinBM25TopKRequest, out []tin.Scored) ([]tin.Scored, bool, error) {
	if req == nil || req.TopK < 0 || req.Offset < 0 || req.Input.RowCount < 0 {
		return nil, false, nil
	}
	if req.TopK == 0 || req.Input.RowCount == 0 {
		return out[:0], true, nil
	}
	need := req.Offset + req.TopK
	if need < req.Offset || req.Input.RowCount > math.MaxInt32 {
		return nil, false, nil
	}
	if len(req.Spec.Terms) == 0 || len(req.Spec.Terms) > exprjit.MaxBitsets {
		return nil, false, nil
	}
	prog, err := exprjit.BuildTINBM25TopKProgram(req.Spec)
	if err != nil {
		return nil, false, err
	}
	sc := tinTopKScratchPool.Get()
	defer tinTopKScratchPool.Put(sc)
	idx, scores := sc.ensureOut(need)
	in := req.Input
	in.TopK = need
	in.TopKMinMode = !req.Desc
	in.OutTopKIdx = idx
	in.OutTopKScore = scores

	var count int
	if len(req.ZoneMaps) > 0 || !req.Desc || len(req.Spec.Filter) > 0 {
		var (
			exec     *exprjit.DynamicTopKExecutor
			execPool *memlife.Pool[exprjit.DynamicTopKExecutor]
			err      error
		)
		if len(req.ZoneMaps) == 0 {
			exec, execPool, err = acquireTinTopKExec(need, !req.Desc)
		} else {
			exec, err = exprjit.NewDynamicTopKExecutor(exprjit.DynamicTopKConfig{
				K:        need,
				MinMode:  !req.Desc,
				Cache:    tinTopKCodeCache,
				ZoneMaps: req.ZoneMaps,
			})
		}
		if err != nil {
			return nil, false, err
		}
		count, _, err = exec.EvalTopKF64(prog, &in, idx, scores)
		releaseTinTopKExec(exec, execPool)
		if err != nil {
			return nil, false, err
		}
	} else {
		cp, err := tinTopKCodeCache.Compile(prog)
		if err != nil {
			return nil, false, err
		}
		defer cp.Release()
		var res exprjit.EvalResult
		if err := cp.Eval(&in, &res); err != nil {
			return nil, false, err
		}
		count = int(res.Count)
	}
	if count <= req.Offset {
		return out[:0], true, nil
	}
	idx, scores = idx[:count], scores[:count]
	sortTopKIdxScore(idx, scores, req.Desc)
	docIDs := req.Input.Cols[req.Spec.DocIDCol]
	base := req.Input.RowBase
	out = out[:0]
	for i := req.Offset; i < count; i++ {
		out = append(out, tin.Scored{
			Doc:   tin.DocID(docIDs[int(idx[i])-base]),
			Score: scores[i],
		})
	}
	return out, true, nil
}

// sortTopKIdxScore sorts parallel (rowIdx, score) Top-K winners in rank order
// with deterministic lowest-rowIdx tie-breaking.
func sortTopKIdxScore(idx []int32, scores []float64, desc bool) {
	if desc {
		exprjit.SortTopKF64Desc(idx, scores)
		return
	}
	for i := 1; i < len(idx); i++ {
		ki, ks := idx[i], scores[i]
		j := i - 1
		for j >= 0 && (scores[j] > ks || (scores[j] == ks && idx[j] > ki)) {
			idx[j+1], scores[j+1] = idx[j], scores[j]
			j--
		}
		idx[j+1], scores[j+1] = ki, ks
	}
}

// rankTinTopKHits orders pre-scored hits (shared by heap applyTinTopK and
// durable runFileTinTopKPure) and truncates to need when need > 0. For large
// sets with small need it runs vibeexpr DynamicTopKExecutor over an off-heap
// score buffer; otherwise it uses allocation-free stable sorting, preserving
// bit-identical (score, DocID) order in both paths.
func rankTinTopKHits(hits []tin.Scored, desc bool, need int) []tin.Scored {
	if need > 0 && need < len(hits) && len(hits) >= exprjit.MorselRows && need <= tinTopKVibeExprMaxK {
		if out, ok := rankTinTopKVibeExpr(hits, desc, need); ok {
			return out
		}
	}
	slices.SortStableFunc(hits, func(a, b tin.Scored) int {
		if desc {
			return cmp.Compare(b.Score, a.Score)
		}
		return cmp.Compare(a.Score, b.Score)
	})
	if need > 0 && len(hits) > need {
		return hits[:need]
	}
	return hits
}

func rankTinTopKVibeExpr(hits []tin.Scored, desc bool, need int) ([]tin.Scored, bool) {
	n := len(hits)
	sc := tinTopKScratchPool.Get()
	defer tinTopKScratchPool.Put(sc)
	if sc.scores == nil {
		s, err := exprjit.NewOffHeapFloat64Slice(nil, n)
		if err != nil {
			return nil, false
		}
		sc.scores = s
	} else if sc.scores.Cap() < n {
		if err := sc.scores.Grow(n - sc.scores.Len()); err != nil {
			return nil, false
		}
	}
	if err := sc.scores.SetLen(n); err != nil {
		return nil, false
	}
	col := sc.scores.Data()
	for i := range n {
		s := hits[i].Score
		if math.IsNaN(s) {
			return nil, false
		}
		col[i] = s
	}
	exec, execPool, err := acquireTinTopKExec(need, !desc)
	if err != nil {
		return nil, false
	}
	idx, outScores := sc.ensureOut(need)
	var in exprjit.EvalInput
	in.RowCount = n
	in.F64Cols[0] = col
	count, _, err := exec.EvalTopKF64(tinTopKScoreProg, &in, idx, outScores)
	releaseTinTopKExec(exec, execPool)
	if err != nil || count == 0 {
		return nil, err == nil
	}
	idx, outScores = idx[:count], outScores[:count]
	sortTopKIdxScore(idx, outScores, desc)
	sc.out = resize(sc.out[:0], count)
	for i := range count {
		sc.out[i] = hits[idx[i]]
	}
	copy(hits[:count], sc.out)
	return hits[:count], true
}

// tinSegPool is the process-wide worker set for segmented tin search:
// one pool sized to the machine's threads serves every execution, so
// segmented queries never spawn per-shard goroutines per call. Workers
// stride over shards deterministically, so rankings never depend on
// pool size; the pool lives for the process and is never closed.
var tinSegPool = tin.NewGatherPool(runtime.NumCPU())

// Index-driven top-K restriction for ORDER BY SCORE() ... LIMIT.
//
// A full-text ORDER BY SCORE() LIMIT query used to scan every row, retokenize
// every matched body twice (once to recheck the ==> predicate, once to score
// it), materialize every survivor, and sort them all for a LIMIT that keeps
// a handful. The tin index already ranks the same documents with
// bit-identical BM25 (the Score/ScoreSingle mirror rule) in (score, DocID)
// order, and DocIDs pack the scan's own (chunk, slot) addresses in scan
// order, so the scan can read exactly the ranked survivors instead.
//
// The restriction only narrows the scanned row set: every downstream stage —
// the per-row ==> recheck, SCORE() evaluation, the stable sort, OFFSET/LIMIT
// slicing — runs unchanged over the survivors. Output is therefore identical
// to the full pipeline by construction, as long as the index ranking agrees
// with the full sort's prefix (scores bit-identical, ties in scan order).
// TestTinTopKMatchesFullSortPrefix proves that agreement over ties,
// multi-chunk corpora, deletes, both directions, offsets, and worker counts.
// Any shape outside the proven contract declines to the ordinary scan; an
// index is an optimization, never a semantic.

// tinTopKSpec records one proven pushdown shape on the plan: the ==> slot
// whose index ranks the scan, the sort direction, and the caller-visible
// window. The zero value disables the restriction. The spec names shapes,
// never snapshot data, so a cached lowering stays valid across snapshots;
// enforcement re-reads the execution's bound query and index.
type tinTopKSpec struct {
	set            bool
	slot           int
	desc           bool
	offset         int
	limit          int
	hasResidual    bool // WHERE has extra top-level AND conjuncts beyond ==> (and join bound)
	forJoin        bool // 2-table legacy fan-out join (len(p.joins) == 1)
	skipScoreCol   int  // p.columns index of SCORE()-only hidden text column, or -1
	skipScoreValue int  // p.valuePaths index of match.col when skipScoreCol >= 0, or -1
}

// decideTinTopK recognizes WHERE <==> [AND <residual>] with a single ORDER BY
// SCORE() key and a LIMIT. Every other shape — multi-way joins, marks, grouping,
// aggregates, DISTINCT, HAVING, scalar WHERE predicates, plan-level ordering,
// multi-key orders, unordered or unlimited sorts, non-conjunctive ==> — returns
// the zero spec and keeps the ordinary scan. The caller runs inside
// bindScorePlan, where the finished plan, the scalar program, and the numbered
// ==> slot are all visible; match is the bound slot's predicate, and
// scoreDepOnly is the p.columns index used exclusively by SCORE() (or -1).
func (s *Statement) decideTinTopK(p *plan, r *statementScalar, match *compiledPredicate, scoreDepOnly int) tinTopKSpec {
	if r == nil || r.ordered == nil || r.ordered.having != nil || len(r.ordered.order) != 1 {
		return tinTopKSpec{}
	}
	// Scalar-stage WHERE predicates (e.g. LENGTH(body) > 10 or SCORE() < 1.5)
	// drop rows after the scan, so scan-level Top-K must not truncate ahead of
	// them.
	if r.predicateNodes > 0 || len(r.predRoots) > 0 {
		return tinTopKSpec{}
	}
	o := &r.ordered.order[0]
	if o.root < 0 || int(o.root) >= len(r.nodes) || r.nodes[o.root].kind != statementScalarScore {
		return tinTopKSpec{}
	}
	// Without a LIMIT the sort still needs every row's key, so there is no
	// window to restrict to; the ordinary scan serves it.
	if !s.hasLimit {
		return tinTopKSpec{}
	}
	if s.tree == nil || s.tree.Distinct || s.tree.FetchWithTies() || s.tree.Having != nil || len(s.tree.GroupBy) != 0 {
		return tinTopKSpec{}
	}
	if r.hasAggregate || p.grouped || p.hasAggregate || p.singleRow || p.runtimeSQLPaths {
		return tinTopKSpec{}
	}
	if len(p.marks) != 0 || len(p.order) != 0 {
		return tinTopKSpec{}
	}
	forJoin := false
	if len(p.joins) == 0 && p.fanOutJoin < 0 {
		forJoin = false
	} else if len(p.joins) == 1 && p.fanOutJoin == 0 && !p.joins[0].anti && o.desc {
		forJoin = true
	} else {
		return tinTopKSpec{}
	}
	if p.where == nil || match == nil || match.slot < 0 {
		return tinTopKSpec{}
	}
	foundMatch, hasResidual := p.where.classifyTinWhere(match, forJoin)
	if !foundMatch {
		return tinTopKSpec{}
	}
	if hasResidual && !o.desc {
		return tinTopKSpec{}
	}
	skipCol, skipVal := -1, -1
	if scoreDepOnly >= 0 && scoreDepOnly < len(p.columns) && p.columns[scoreDepOnly].value == match.col &&
		p.canSkipTinScoreValue(match, scoreDepOnly, forJoin) {
		skipCol, skipVal = scoreDepOnly, match.col
	}
	return tinTopKSpec{
		set:            true,
		slot:           match.slot,
		desc:           o.desc,
		offset:         s.offset,
		limit:          s.limit,
		hasResidual:    hasResidual,
		forJoin:        forJoin,
		skipScoreCol:   skipCol,
		skipScoreValue: skipVal,
	}
}

// classifyTinWhere walks top-level predAnd chains from pd to prove that match
// is a required top-level conjunct (never inside OR or NOT) and reports whether
// any additional local driving-side residual predicates exist. Join membership
// leaves (predInBound / predSQLInBound) are excluded when allowJoinBound is set.
func (pd *compiledPredicate) classifyTinWhere(match *compiledPredicate, allowJoinBound bool) (foundMatch, hasResidual bool) {
	if pd == nil {
		return false, false
	}
	if pd == match && pd.kind == predMatch && len(pd.kids) == 0 {
		return true, false
	}
	if pd.kind == predAnd {
		for _, kid := range pd.kids {
			fm, hr := kid.classifyTinWhere(match, allowJoinBound)
			if fm {
				foundMatch = true
			}
			if hr {
				hasResidual = true
			}
		}
		return foundMatch, hasResidual
	}
	if allowJoinBound && (pd.kind == predInBound || pd.kind == predSQLInBound) {
		return false, false
	}
	return false, true
}

// canSkipTinScoreValue reports whether match.col is referenced exclusively by
// match and the single hidden SCORE() column at skipCol, allowing durable
// pre-scored Top-K paths to skip decoding/copying the full text column.
func (p *plan) canSkipTinScoreValue(match *compiledPredicate, skipCol int, forJoin bool) bool {
	if forJoin && p.joins[0].outerPath == match.col {
		return false
	}
	for i := range p.columns {
		if i == skipCol {
			continue
		}
		if p.columns[i].value == match.col {
			return false
		}
	}
	return !p.where.usesValueColOtherThan(match, match.col)
}

func (pd *compiledPredicate) usesValueColOtherThan(skip *compiledPredicate, col int) bool {
	if pd == nil || pd == skip {
		return false
	}
	switch pd.kind {
	case predAnd, predOr, predNot, predCorrelationKnown:
	case predCmpPath:
		if pd.col == col || pd.slot == col {
			return true
		}
	default:
		if pd.col == col {
			return true
		}
	}
	for _, kid := range pd.kids {
		if kid.usesValueColOtherThan(skip, col) {
			return true
		}
	}
	return false
}

// applyTinTopK fills the workspace's compact row list with the index's ranked
// survivors for spec, in rank order, and reports true. On any miss — no bound
// index for the slot, an unrepresentable slot address — it reports false and
// leaves the ordinary mask scan to run; callers must reset w.storeRows before
// reusing it on that path. The tin build is pinned to the executing
// snapshot's own state, so the ranking describes exactly the rows the scan
// would visit; the downstream ==> recheck still verdicts every survivor.
func (w *Workspace) applyTinTopK(spec tinTopKSpec) bool {
	if spec.hasResidual || spec.forJoin {
		return false
	}
	if spec.slot < 0 || spec.slot >= len(w.matchQueries) {
		return false
	}
	q := w.matchQueries[spec.slot]
	// Heap executions only (runSnapshotRows): durable builds never bind
	// here, since the heap binder clears matchTinBuilds.
	var ix *tin.Index
	if spec.slot < len(w.matchIndexes) && w.matchIndexes[spec.slot] != nil {
		ix = w.matchIndexes[spec.slot]
	}
	var survivors []tin.Scored
	haveSeg := !q.Expanded && spec.slot < len(w.matchShards) && len(w.matchShards[spec.slot]) > 0
	need := spec.offset + spec.limit
	if need < spec.offset {
		// offset+limit overflowed past any reachable rank: the full
		// ranking covers every rank, sliced below.
		need = 0
	}
	if spec.limit == 0 {
		if ix == nil && !haveSeg {
			return false
		}
		w.storeRows = w.storeRows[:0]
		return true
	}
	if spec.desc {
		// Segmented heap path first: one shared statistics view makes
		// the gathered top-K exactly the single index's, with global
		// document identities the row mapping below already speaks.
		// Expanding queries lower per shard, so only unexpanded
		// shapes serve from the shared parse; anything else declines
		// to the single index.
		segServed := false
		if haveSeg {
			if hits, ok := tin.ScoreSegmentedPool(tinSegPool, w.matchShards[spec.slot], q, need, w.matchScored[:0]); ok {
				w.matchScored = hits
				if need > 0 && len(hits) > need {
					hits = hits[:need]
				}
				survivors = hits
				segServed = true
			}
		}
		if !segServed {
			if ix == nil {
				return false
			}
			hits := ix.Score(q, need, w.matchScored[:0])
			w.matchScored = hits
			if need > 0 && len(hits) > need {
				hits = hits[:need]
			}
			survivors = hits
		}
	} else {
		// Ascending keeps scan order inside ties, which is the reverse of
		// nothing the descending ranking offers directly: re-rank the full
		// ranking by score alone (stably on ties, so equal scores retain the
		// ranking's DocID order — the scan order the full sort breaks ties
		// with). Scoring the full match set still skips every per-row
		// retokenization, which is where the time used to go. Segmented
		// snapshots serve lone terms (bit-identical merge) and
		// all-term conjunctions (shortest-first intersection summed in
		// query-kid order, so scores are bit-identical; see
		// tin.ScoreSegmentedFull); anything else declines to the single
		// index, and to the ordinary scan when it is unbuilt.
		segServed := false
		if haveSeg {
			if hits, ok := tin.ScoreSegmentedFullPool(tinSegPool, w.matchShards[spec.slot], q, w.matchScored[:0]); ok {
				w.matchScored = hits
				segServed = true
			}
		}
		var hits []tin.Scored
		if segServed {
			hits = w.matchScored
		} else {
			if ix == nil {
				return false
			}
			hits = ix.Score(q, 0, w.matchScored[:0])
			w.matchScored = hits
		}
		survivors = rankTinTopKHits(hits, false, need)
	}
	rows := w.storeRows[:0]
	for _, hit := range survivors {
		chunk := uint32(hit.Doc >> 32)
		slot := uint64(hit.Doc & 0xffffffff)
		if slot > 255 {
			// Outside the row-address universe the compact scan speaks:
			// decline rather than emit a truncated set.
			return false
		}
		rows = append(rows, store.Location{Chunk: chunk, Slot: uint8(slot)})
	}
	w.storeRows = rows
	return true
}
