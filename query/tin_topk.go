package query

import (
	"runtime"
	"sort"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibetin/tin"
)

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
	if r.predicateNodes > 0 || len(r.state.PredRoots) > 0 {
		return tinTopKSpec{}
	}
	o := &r.ordered.order[0]
	if o.root < 0 || int(o.root) >= len(r.state.Nodes) || r.state.Nodes[o.root].Kind != statementScalarScore {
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
	} else if len(p.joins) == 1 && p.fanOutJoin == 0 && !p.joins[0].anti && o.dir.descending() {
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
	if hasResidual && !o.dir.descending() {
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
		desc:           o.dir.descending(),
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
	if spec.desc {
		if spec.limit == 0 {
			if ix == nil && !haveSeg {
				return false
			}
			w.storeRows = w.storeRows[:0]
			return true
		}
		need := spec.offset + spec.limit
		if need < spec.offset {
			// offset+limit overflowed past any reachable rank: the full
			// ranking covers every rank, sliced below.
			need = 0
		}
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
		// nothing the descending ranking offers directly: re-sort the full
		// ranking by score alone, stably, so equal scores retain the
		// ranking's DocID order — the scan order the full sort breaks ties
		// with. Scoring the full match set still skips every per-row
		// retokenization, which is where the time used to go. Segmented
		// snapshots serve lone terms (bit-identical merge) and
		// all-term conjunctions (shortest-first intersection summed in
		// query-kid order, so scores are bit-identical; see
		// tin.ScoreSegmentedFull); anything else
		// declines to the single index, and to the ordinary scan
		// when it is unbuilt.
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
		sort.SliceStable(hits, func(i, j int) bool { return hits[i].Score < hits[j].Score })
		// Keep the offset+limit prefix, exactly like the plan-level bound:
		// the cursor still skips the offset itself downstream.
		hi := spec.offset + spec.limit
		if hi < spec.offset || hi > len(hits) {
			hi = len(hits)
		}
		survivors = hits[:hi]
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
