package query

import (
	"github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibetin/tin"
)

func probeCompoundOnce[S store.IndexSource](
	dst []store.Mask,
	plan compoundPlan,
	probeNeedles []vibejson.Index,
	snapshot S,
	caps sourceCaps,
	requireExact bool,
) ([]store.Mask, bool, error) {
	switch {
	case plan.fullExact:
		var err error
		if requireExact {
			dst, err = snapshot.AppendIndexMasks(dst, plan.index.Name, probeNeedles...)
		} else {
			dst, err = snapshot.AppendIndexCandidateMasks(dst, plan.index.Name, probeNeedles...)
		}
		return dst, true, err
	case plan.hasRange:
		var prefix []vibejson.Index
		if len(probeNeedles) > 0 {
			prefix = probeNeedles
		}
		return caps.prefixRanges.AppendIndexPrefixRangeCandidateMasks(
			dst, plan.index.Name, prefix, plan.span,
		)
	default:
		return caps.prefixRanges.AppendIndexPrefixCandidateMasks(
			dst, plan.index.Name, probeNeedles...,
		)
	}
}

func (w *Workspace) recordCoveredCompoundCols(plan compoundPlan, skipPos int) {
	if !w.storeTopLevelAnd || plan.index.Kind != store.IndexExact || plan.index.State != store.IndexReady {
		return
	}
	for k := range plan.prefixLen {
		if k == skipPos {
			continue
		}
		w.storeCoveredEqCols = append(w.storeCoveredEqCols, plan.index.Columns[k])
	}
}

func (cp *candidatePlanner[S]) evalCompoundPlan(
	plan compoundPlan,
	values *[store.MaxIndexColumns]vibejson.Index,
	requireExact bool,
) ([]store.Mask, bool, bool, error) {
	snapshot, caps, w := cp.snapshot, cp.caps, cp.work
	var probeNeedles []vibejson.Index
	if plan.prefixLen <= len(w.needleScratch) {
		copy(w.needleScratch[:plan.prefixLen], values[:plan.prefixLen])
		probeNeedles = w.needleScratch[:plan.prefixLen]
	} else {
		// Copy into an independent slice rather than aliasing values so Go's
		// escape analysis keeps the caller's stack [store.MaxIndexColumns] array
		// off the heap on the 1..4-column hot path.
		wide := make([]vibejson.Index, plan.prefixLen)
		copy(wide, values[:plan.prefixLen])
		probeNeedles = wide
	}
	if plan.inPos >= 0 {
		_, needles, bindable := plan.inLeaf.membership(w)
		if !bindable || len(needles) == 0 {
			return nil, false, false, nil
		}
		if len(needles) > 1 {
			pp := w.newMaskPingPong()
			for i := range needles {
				probeNeedles[plan.inPos] = needles[i]
				probe, bounded, err := probeCompoundOnce(
					w.storeMasks[pp.probeSlot][:0], plan, probeNeedles, snapshot, caps, requireExact,
				)
				if err != nil {
					w.storeMasks[pp.probeSlot] = probe
					return nil, false, false, err
				}
				if !bounded {
					w.storeMasks[pp.probeSlot] = probe
					return nil, false, false, nil
				}
				w.storeIndexProbes++
				pp.fold(w, i, probe)
			}
			w.recordCoveredCompoundCols(plan, plan.inPos)
			return pp.acc, true, plan.fullExact && requireExact, nil
		}
		probeNeedles[plan.inPos] = needles[0]
	}

	compoundMasks, bounded, err := probeCompoundOnce(
		w.nextStoreMasks(), plan, probeNeedles, snapshot, caps, requireExact,
	)
	if err != nil {
		return nil, false, false, err
	}
	if !bounded {
		return nil, false, false, nil
	}
	w.storeIndexProbes++
	w.keepStoreMasks(compoundMasks)
	w.recordCoveredCompoundCols(plan, -1)
	return compoundMasks, true, plan.fullExact && requireExact, nil
}

func (cp *candidatePlanner[S]) fallbackLeaves(
	root *compiledPredicate,
	compound compoundPlan,
	requireExact bool,
	acc []store.Mask,
	have bool,
	allExact bool,
) ([]store.Mask, bool, bool, error) {
	w := cp.work
	paths, indexes, caps := cp.plan.valuePaths, w.storeIndexes, cp.caps
	for i := 0; i < compound.prefixLen; i++ {
		leaf := compound.eqLeaves[i]
		if leaf == nil {
			continue
		}
		rows, bounded, exact, err := cp.candidatesFor(leaf, requireExact)
		if err != nil {
			return nil, false, false, err
		}
		if !bounded {
			allExact = false
			continue
		}
		allExact = allExact && exact
		if len(rows) == 0 {
			return nil, true, true, nil
		}
		acc, have = w.intersectInto(acc, have, rows)
		if maskRowCountUpTo(acc, 0) == 0 {
			return nil, true, true, nil
		}
		if !requireExact && maskRowCountUpTo(acc, andIntersectShortCircuitRows) <= andIntersectShortCircuitRows {
			return acc, true, false, nil
		}
	}
	if compound.hasRange && !requireExact && caps.ranges != nil &&
		compound.prefixLen < int(compound.index.ColumnCount) {
		rangePath := compound.index.Columns[compound.prefixLen]
		if index, ok := singleColumnIndex(rangePath, indexes); ok {
			if span, ok := root.findRangeBounds(rangePath, paths, w); ok {
				out := w.nextStoreMasks()
				out, bounded, err := caps.ranges.AppendIndexRangeCandidateMasks(out, index.Name, span)
				if err != nil {
					return nil, false, false, err
				}
				if bounded {
					w.storeIndexProbes++
					w.keepStoreMasks(out)
					allExact = false
					acc, have = w.intersectInto(acc, have, out)
				}
			}
		}
	}
	return acc, have, allExact, nil
}

func (cp *candidatePlanner[S]) intersect(p *compiledPredicate, requireExact bool) ([]store.Mask, bool, bool, error) {
	w := cp.work
	paths, indexes, caps := cp.plan.valuePaths, w.storeIndexes, cp.caps
	if p.hasEmptyConjunct(w) {
		return nil, true, true, nil
	}

	var compound compoundPlan
	var compoundValues [store.MaxIndexColumns]vibejson.Index
	haveCompoundPlan := false
	allowPrefixRange := !requireExact && caps.prefixRanges != nil
	if plan, ok := p.bestCompoundPlanIntoWithStats(paths, indexes, w, allowPrefixRange, &compoundValues, caps.stats); ok {
		compound = plan
		haveCompoundPlan = true
	}

	var stackTasks [8]andCandidateTask
	tasks := stackTasks[:0]
	if haveCompoundPlan {
		tasks = append(tasks, andCandidateTask{
			kind:  andTaskCompound,
			score: scoreCompoundPlan(compound, p, paths, w, caps.stats),
		})
	}
	hasUnbounded := false
	tasks = p.collectAndTasks(p, caps, paths, indexes, w, requireExact,
		compound, haveCompoundPlan, tasks, &hasUnbounded,
	)
	if len(tasks) == 0 {
		return nil, false, false, nil
	}

	// Sort candidate tasks most-selective-first (stable insertion sort, zero allocs).
	for i := 1; i < len(tasks); i++ {
		cur := tasks[i]
		j := i - 1
		for j >= 0 && betterCandidateScore(cur.score, tasks[j].score) {
			tasks[j+1] = tasks[j]
			j--
		}
		tasks[j+1] = cur
	}

	var acc []store.Mask
	have := false
	allExact := !hasUnbounded
	compoundFailed := false
	shortCircuited := false

	for i := range tasks {
		task := &tasks[i]
		var rows []store.Mask
		var bounded bool
		var exact bool
		var err error
		switch task.kind {
		case andTaskCompound:
			rows, bounded, exact, err = cp.evalCompoundPlan(compound, &compoundValues, requireExact)
		case andTaskRange:
			var out []store.Mask
			if indexes[task.indexIdx].ColumnCount == 1 {
				out, bounded, err = caps.ranges.AppendIndexRangeCandidateMasks(
					w.nextStoreMasks(), indexes[task.indexIdx].Name, task.span,
				)
			} else {
				out, bounded, err = caps.prefixRanges.AppendIndexPrefixRangeCandidateMasks(
					w.nextStoreMasks(), indexes[task.indexIdx].Name, nil, task.span,
				)
			}
			rows, bounded, exact, err = finishCandidateProbe(w, out, bounded, err)
		case andTaskLeaf:
			rows, bounded, exact, err = cp.candidatesFor(task.pred, requireExact)
		}
		if err != nil {
			return nil, false, false, err
		}
		if !bounded {
			if task.kind == andTaskCompound {
				compoundFailed = true
			}
			allExact = false
			continue
		}

		allExact = allExact && exact
		if len(rows) == 0 {
			return nil, true, true, nil
		}
		acc, have = w.intersectInto(acc, have, rows)

		// An empty intersection is exact regardless of remaining conjuncts
		// (0 AND X = 0), even when requireExact is true.
		if maskRowCountUpTo(acc, 0) == 0 {
			return nil, true, true, nil
		}

		// When full predicate recheck is guaranteed (!requireExact) and the
		// current candidate set is already tiny, skip remaining index probes
		// and let the per-row WHERE recheck evaluate skipped conjuncts directly.
		if !requireExact && i+1 < len(tasks) &&
			maskRowCountUpTo(acc, andIntersectShortCircuitRows) <= andIntersectShortCircuitRows {
			allExact = false
			shortCircuited = true
			break
		}
	}

	if compoundFailed && !shortCircuited {
		if !requireExact && have &&
			maskRowCountUpTo(acc, andIntersectShortCircuitRows) <= andIntersectShortCircuitRows {
			allExact = false
		} else {
			var err error
			acc, have, allExact, err = cp.fallbackLeaves(
				p, compound, requireExact,
				acc, have, allExact,
			)
			if err != nil {
				return nil, false, false, err
			}
			if have && maskRowCountUpTo(acc, 0) == 0 {
				return nil, true, true, nil
			}
		}
	}

	if !have {
		return nil, false, false, nil
	}
	return acc, true, allExact, nil
}

func (cp *candidatePlanner[S]) union(p *compiledPredicate, requireExact bool) ([]store.Mask, bool, bool, error) {
	w := cp.work
	savedTop := w.storeTopLevelAnd
	w.storeTopLevelAnd = false
	defer func() { w.storeTopLevelAnd = savedTop }()
	var acc []store.Mask
	allExact := true
	for i, kid := range p.kids {
		rows, bounded, exact, err := cp.candidatesFor(kid, requireExact)
		if err != nil {
			return nil, false, false, err
		}
		if !bounded {
			return nil, false, false, nil
		}
		allExact = allExact && exact
		if i == 0 {
			acc = rows
			continue
		}
		acc = unionStoreMasks(w.nextStoreMasks(), acc, rows)
		w.keepStoreMasks(acc)
	}
	return acc, true, allExact, nil
}

// matchCandidateMasks prunes ==> with the slot's generation-pinned tin
// postings. Match enumerates every document the bound query accepts as DocIDs
// packing (chunk, slot); folding them into ascending chunk masks feeds the
// compact scan directly. The heap and segmented-heap probes report exact:
// the index builds from the reading snapshot's own state (state-keyed,
// immutable), DocIDs are injective (chunk, slot) addresses, and
// TestMatchSingleAgreesWithIndex proves the Match set is exactly the
// per-row verdict set — so a lone-==> compact scan over an exact mask
// skips the evalMatch recheck outright. Compound shapes still recheck through the
// shared combinators, which AND child exactness down. A missing or
// out-of-range slot (an execution that never bound, such as a join inner
// scan's private workspace) declines to the full scan rather than
// erroring: an index is an optimization, and the rechecked scan remains
// exact.
func (p *compiledPredicate) matchCandidateMasks(
	w *Workspace,
) ([]store.Mask, bool, bool, error) {
	if p.slot < 0 || p.slot >= len(w.matchQueries) {
		return nil, false, false, nil
	}
	// Segmented heap path: gathered matches union exactly, with global
	// document identities the mask folding below already speaks. A shared
	// parse serves only unexpanded queries; expanding patterns re-parse
	// per shard so every shard's expansions contribute.
	if p.slot < len(w.matchShards) && len(w.matchShards[p.slot]) > 0 {
		shards := w.matchShards[p.slot]
		q := w.matchQueries[p.slot]
		var ids []tin.DocID
		if q.Expanded && p.slot < len(w.matchPatterns) {
			// Expansion needs syntax, so a shared Expanded parse
			// always has a pattern to re-parse per shard.
			pattern := byteview.String(w.matchPatterns[p.slot])
			queries := make([]tin.Query, len(shards))
			for i := range shards {
				if shards[i].Ix == nil {
					continue
				}
				qi, err := shards[i].Ix.ParseTINQL(pattern)
				if err != nil {
					return nil, false, false, nil
				}
				queries[i] = qi
			}
			ids = tinSegPool.MatchQueries(shards, queries, w.matchDocIDs[:0])
		} else {
			ids = tinSegPool.Match(shards, q, w.matchDocIDs[:0])
		}
		return w.finishMatchMasks(ids)
	}
	if p.slot < len(w.matchIndexes) && w.matchIndexes[p.slot] != nil {
		ix := w.matchIndexes[p.slot]
		ids := ix.Match(w.matchQueries[p.slot], w.matchDocIDs[:0])
		return w.finishMatchMasks(ids)
	}
	// Durable twin: the generation-pinned build maps the same Match
	// ordinals to stable-slot masks through its live table. Every decline
	// below — no build, no router, skew, dense hits, dropped buckets —
	// falls back to the exact full scan plus the per-row recheck.
	if w.matchTinRouter != nil && p.slot < len(w.matchTinBuilds) && w.matchTinBuilds[p.slot] != nil {
		build := w.matchTinBuilds[p.slot]
		if !build.Ready() {
			return nil, false, false, nil
		}
		ids, err := build.Match(w.matchQueries[p.slot], w.tinScratch(build), w.matchDocIDs[:0])
		if err != nil {
			return nil, false, false, err
		}
		w.matchDocIDs = ids
		if len(ids) == 0 {
			return nil, true, false, nil
		}
		out := w.nextStoreMasks()
		var ok bool
		out, w.matchTinHits, ok = build.AppendCandidateMasks(
			w.matchTinRouter, ids, out, w.matchTinHits[:0],
		)
		if !ok {
			return nil, false, false, nil
		}
		w.keepStoreMasks(out)
		return out, true, false, nil
	}
	return nil, false, false, nil
}

func (w *Workspace) finishMatchMasks(ids []tin.DocID) ([]store.Mask, bool, bool, error) {
	w.matchDocIDs = ids
	if len(ids) == 0 {
		return nil, true, false, nil
	}
	out := w.nextStoreMasks()
	out = appendMatchMasks(out, ids)
	if out == nil {
		// A slot width beyond the 64-bit mask universe cannot be pruned
		// exactly: decline rather than drop a document.
		return nil, false, false, nil
	}
	w.keepStoreMasks(out)
	return out, true, true, nil
}

// appendMatchMasks folds ascending match DocIDs into ascending chunk masks.
// It returns nil if any slot escapes the mask universe; the caller must
// decline rather than emit a partial set.
func appendMatchMasks(out []store.Mask, ids []tin.DocID) []store.Mask {
	var cur uint32
	var bits uint64
	started := false
	for _, id := range ids {
		chunk := uint32(id >> 32)
		slot := uint(id & 0xffffffff)
		if slot >= 64 {
			return nil
		}
		if !started {
			cur, bits, started = chunk, uint64(1)<<slot, true
			continue
		}
		if chunk != cur {
			out = append(out, store.Mask{Chunk: cur, Bits: bits})
			cur, bits = chunk, uint64(1)<<slot
			continue
		}
		bits |= uint64(1) << slot
	}
	if started {
		out = append(out, store.Mask{Chunk: cur, Bits: bits})
	}
	return out
}

// storeCandidateMasks and storeCandidateMasksMode are the heap-Snapshot
// entry points into the shared generic planner above.
// Keep the snapshot parameter concrete (store.Snapshot, not store.IndexSource)
// here rather than accepting an interface: boxing a Snapshot at this call
// boundary would make execute.go's heap-snapshot callers pay an interface
// conversion on every call, on top of what the generic dispatch above
// already costs. The instantiation `candidatePlanner[store.Snapshot]`
// is resolved once at compile time regardless of how this wrapper is spelled.
func (p *plan) storeCandidateMasks(snapshot store.Snapshot, w *Workspace) ([]store.Mask, error) {
	masks, _, err := p.storeCandidateMasksMode(snapshot, w, false)
	return masks, err
}

func (p *plan) storeCandidateMasksMode(snapshot store.Snapshot, w *Workspace, requireExact bool) ([]store.Mask, bool, error) {
	return p.storeCandidateMasksModeWithStats(snapshot, w, requireExact, planner.TableStatistic{})
}

func (p *plan) storeCandidateMasksModeWithStats(snapshot store.Snapshot, w *Workspace, requireExact bool, stats planner.TableStatistic) ([]store.Mask, bool, error) {
	// A heap Snapshot can materialize its live-row universe, so it is its own
	// live-mask source. The capability is stated here, where the type is concrete
	// and the compiler checks it, rather than discovered by assertion inside the
	// generic planner; see sourceCaps. The Snapshot travels by value: it is
	// two words, and copying it into the concrete caps field allocates
	// nothing, unlike boxing it into an interface.
	cp := candidatePlanner[store.Snapshot]{
		snapshot: snapshot, plan: p, work: w,
		caps: sourceCaps{live: snapshot, hasLive: true, stats: stats},
	}
	return cp.masks(requireExact)
}
