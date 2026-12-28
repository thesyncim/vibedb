package query

import (
	"fmt"

	"github.com/thesyncim/vibedb/store"
)

func (p *plan) selectRows(ctx *execCtx, candidates []int, compact bool, w *Workspace) ([]int, error) {
	if err := p.validateSQLJoinOuterDomains(
		ctx.values, w.eval.binds, 0, ctx.rows, w.cancel,
	); err != nil {
		return nil, err
	}
	if err := p.validateSQLPathDomains(
		ctx.values, w.eval.correlations, 0, ctx.rows, w.cancel,
	); err != nil {
		return nil, err
	}
	selected := w.selected[:0]
	cancel := w.cancel
	if cancel != nil {
		switch {
		case p.where == nil:
			selected = resize(selected[:0], ctx.rows)
			for row := 0; row < ctx.rows; row++ {
				if err := cancel.checkpoint(row); err != nil {
					w.selected = selected[:row]
					return nil, err
				}
				selected[row] = row
			}
		case compact || candidates == nil:
			if p.where.canColumnBatchFilter(ctx.denseColsSlice(), 0) {
				const spanRows = cancellationCheckMask + 1
				for lo := 0; lo < ctx.rows; lo += spanRows {
					if err := cancel.err(); err != nil {
						w.selected = selected
						return nil, w.eval.errorOr(err)
					}
					end := min(lo+spanRows, ctx.rows)
					selected, _ = p.where.selectSpanColumnBatch(selected, ctx, lo, end)
				}
				break
			}
			var err error
			selected, err = p.where.selectSpanCancelable(selected, ctx.values, 0, ctx.rows, &w.eval, cancel)
			if err != nil {
				w.selected = selected
				return nil, err
			}
		default:
			if denseCols := ctx.denseColsSlice(); p.where.canColumnBatchFilter(denseCols, 0) {
				for i, row := range candidates {
					if err := cancel.checkpoint(i); err != nil {
						w.selected = selected
						return nil, w.eval.errorOr(err)
					}
					if p.where.evalDense(denseCols, row) {
						selected = append(selected, row)
					}
				}
				break
			}
			for i, row := range candidates {
				if err := cancel.checkpoint(i); err != nil {
					w.selected = selected
					return nil, w.eval.errorOr(err)
				}
				if p.where.eval(ctx.values, row, &w.eval) {
					selected = append(selected, row)
				}
			}
		}
		w.selected = selected
		if err := cancel.err(); err != nil {
			return nil, w.eval.errorOr(err)
		}
		return selected, nil
	}
	switch {
	case p.where == nil:
		selected = resize(selected[:0], ctx.rows)
		for row := range selected {
			selected[row] = row
		}
	case compact || candidates == nil:
		// A dense scan is where the per-row dispatch is worth hoisting, and it
		// is the only shape that can be: a candidate list is already a sparse
		// walk whose cost is the indirection, not the switch.
		if out, ok := p.where.selectSpanColumnBatch(selected, ctx, 0, ctx.rows); ok {
			selected = out
			break
		}
		if out, ok := p.where.selectSpan(selected, ctx.values, 0, ctx.rows); ok {
			selected = out
			break
		}
		for row := 0; row < ctx.rows; row++ {
			if p.where.eval(ctx.values, row, &w.eval) {
				selected = append(selected, row)
			}
		}
	default:
		if denseCols := ctx.denseColsSlice(); p.where.canColumnBatchFilter(denseCols, 0) {
			for _, row := range candidates {
				if p.where.evalDense(denseCols, row) {
					selected = append(selected, row)
				}
			}
			break
		}
		for _, row := range candidates {
			if p.where.eval(ctx.values, row, &w.eval) {
				selected = append(selected, row)
			}
		}
	}
	w.selected = selected
	return selected, nil
}

// selectSpanCancelable keeps the dense predicate evaluator's hoisted dispatch
// while inserting a checkpoint between fixed-size spans. Falling back to eval
// is still span-bounded for predicate shapes selectSpan deliberately declines.
// The nil cancellation path never calls this helper, so its single whole-span
// dispatch remains exactly as before.
func (p *compiledPredicate) selectSpanCancelable(
	dst []int,
	cols [][]scalar,
	lo, hi int,
	eval *evalScratch,
	cancel *CancelFlag,
) ([]int, error) {
	const spanRows = cancellationCheckMask + 1
	for lo < hi {
		if err := cancel.err(); err != nil {
			return dst, eval.errorOr(err)
		}
		end := min(lo+spanRows, hi)
		if out, ok := p.selectSpan(dst, cols, lo, end); ok {
			dst = out
		} else {
			for row := lo; row < end; row++ {
				if p.eval(cols, row, eval) {
					dst = append(dst, row)
				}
			}
		}
		lo = end
	}
	if err := cancel.err(); err != nil {
		return dst, eval.errorOr(err)
	}
	return dst, nil
}

func (p *plan) candidateRows(s *store.Segment, w *Workspace) []int {
	if p.where == nil || !s.Postings || p.requiresSQLDomainScan() {
		return nil
	}
	rows, ok := p.where.candidates(s, w)
	if !ok {
		return nil
	}
	if rows == nil {
		return []int{} // A non-nil empty set distinguishes an index miss from a full scan.
	}
	return rows
}

// --- fan-out expansion ------------------------------------------------------

// Fan-out turns a selection of driving rows into a selection of (driving,
// joined) pairs, and then makes every column in the plan indexed by pair rather
// than by driving row. That second half is the point: once the columns are
// expanded, projection, ordering, grouping, aggregation, and result
// materialization index them by row exactly as they always have, and none of
// them has to know that two of the columns came from a different table.
//
// The order is defined and structural: driving ordinal ascending, and within
// one driving row, joined-row address ascending. The first half is the
// selection the filter phase produced, which is ascending by construction —
// including across parallel workers, whose ranges are concatenated in range
// order. The second is the chain order joinBuild.index deliberately builds.
// Nothing here sorts to obtain either.

// expandPairs walks the selection and produces one pair per matching joined
// row, filling the pair's driving scan ordinal, driving address, and joined
// address.
//
// limit stops the walk once the result cannot grow: for a plan whose output
// order is the pair order, the pairs past the limit cannot reach the result, so
// producing them is work with no consumer. An ordered, grouped, or aggregated
// plan passes no limit, because it has to see every pair before it knows which
// ones survive.
func (ctx *execCtx) expandPairs(p *plan, j *planJoin, b *joinBinding, selected []int, addresses []store.Location, limit int, w *Workspace) error {
	outerScan, outerRows := w.pairOuterScan[:0], w.pairOuterRows[:0]
	inner, innerPair := w.pairInner[:0], w.pairInnerPair[:0]
	joinCol := j.outerPath
	mapInner := j.left && (len(j.innerCols) != 0 || len(j.innerNums) != 0)
	maxPairs := w.joinPairBudget.maxPairs()
	if limit > 0 && (maxPairs < 0 || limit < maxPairs) {
		maxPairs = limit
	}
	for i, row := range selected {
		if err := w.cancel.checkpoint(i); err != nil {
			w.pairOuterScan, w.pairOuterRows = outerScan, outerRows
			w.pairInner, w.pairInnerPair = inner, innerPair
			return err
		}
		remaining := -1
		if maxPairs >= 0 {
			remaining = maxPairs - len(outerScan)
			if remaining <= 0 {
				if limit > 0 && len(outerScan) >= limit {
					break
				}
				w.pairOuterScan, w.pairOuterRows = outerScan, outerRows
				w.pairInner, w.pairInnerPair = inner, innerPair
				w.joinPairBudget.commitPairs(len(outerScan))
				return w.joinPairBudget.pairError(len(outerScan) + 1)
			}
		}
		var (
			found    int
			overflow bool
		)
		innerLimit := -1
		if remaining >= 0 {
			innerLimit = len(inner) + remaining
		}
		cell := ctx.values[joinCol][row]
		if strictSQLJoinOrigin(j.origin) {
			if err := b.sqlComparisonError(
				cell, j.slot, bareJoinOrigin(j.origin),
			); err != nil {
				w.pairOuterScan, w.pairOuterRows = outerScan, outerRows
				w.pairInner, w.pairInnerPair = inner, innerPair
				return err
			}
		}
		inner, found, overflow = b.build.appendMatches(
			inner, cell, innerLimit,
		)
		pairAt := len(outerScan)
		if mapInner {
			for range found {
				outerScan = append(outerScan, row)
				outerRows = append(outerRows, addresses[i])
				innerPair = append(innerPair, pairAt)
				pairAt++
			}
		} else {
			for range found {
				outerScan = append(outerScan, row)
				outerRows = append(outerRows, addresses[i])
			}
		}
		if found == 0 && j.left {
			outerScan = append(outerScan, row)
			outerRows = append(outerRows, addresses[i])
		}
		if overflow {
			if limit > 0 && len(outerScan) >= limit {
				outerScan, outerRows = outerScan[:limit], outerRows[:limit]
				break
			}
			w.pairOuterScan, w.pairOuterRows = outerScan, outerRows
			w.pairInner, w.pairInnerPair = inner, innerPair
			w.joinPairBudget.commitPairs(len(outerScan))
			return w.joinPairBudget.pairError(len(outerScan) + 1)
		}
		if limit > 0 && len(outerScan) >= limit {
			outerScan, outerRows = outerScan[:limit], outerRows[:limit]
			break
		}
	}
	w.pairOuterScan, w.pairOuterRows = outerScan, outerRows
	w.pairInner, w.pairInnerPair = inner, innerPair
	w.joinPairBudget.commitPairs(len(outerScan))
	return w.joinPairBudget.chargeNode()
}

// pairLimit is the number of pairs the expansion may stop at, or zero when it
// must produce all of them. It is truncateEarly's rule restated over pairs: a
// LIMIT decides the result only when nothing downstream can reorder or reduce
// what reaches it.
func (p *plan) pairLimit() int {
	if p.grouped || p.singleRow || len(p.order) != 0 || !p.hasLimit {
		return 0
	}
	return p.limit
}

// locateSelected resolves the selection's scan ordinals to stable addresses in
// the driving table, which is what a gather at pair granularity needs.
func (ctx *execCtx) locateSelected(
	snapshot store.Snapshot,
	selected []int,
	compact bool,
	w *Workspace,
) ([]store.Location, error) {
	rows := w.lateStoreRows[:0]
	if compact {
		if w.cancel == nil {
			for _, row := range selected {
				rows = append(rows, w.storeRows[row])
			}
		} else {
			for i, row := range selected {
				if err := w.cancel.checkpoint(i); err != nil {
					return rows, err
				}
				rows = append(rows, w.storeRows[row])
			}
		}
	} else {
		// An uncompacted scan numbered its rows by position in the snapshot's
		// live chunk/slot order, which is the order the live masks enumerate.
		w.liveMasks = snapshot.AppendLiveMasks(w.liveMasks[:0])
		if err := w.cancel.err(); err != nil {
			return rows, err
		}
		var err error
		rows, err = appendMaskLocations(rows, w.liveMasks, selected, w.cancel)
		if err != nil {
			return rows, err
		}
	}
	w.lateStoreRows = rows
	return rows, w.cancel.err()
}

// materializeFanOut is materializeSnapshot for a plan whose join produces pairs.
//
// Every column ends up indexed by pair. The driving table's output columns
// and its numeric columns are gathered directly at the pairs' driving
// addresses, which repeat — a gather already accepts repeats, so fan-out needs
// nothing new from the storage layer. The joined table's columns are
// gathered at the pairs' joined addresses through the same routine, against its
// own snapshot. The driving table's filter columns already exist at scan
// granularity and are spread onto the pair positions instead of re-read.
func (ctx *execCtx) materializeFanOut(p *plan, snapshot store.Snapshot, catalog heapCatalog, selected []int, compact bool, w *Workspace) ([]int, error) {
	j := &p.joins[p.fanOutJoin]
	b := &w.joins[j.slot]
	w.joinPairBudget.begin(p, j)
	if p.hasLimit && p.limit == 0 {
		w.pairOuterScan = w.pairOuterScan[:0]
		w.pairOuterRows = w.pairOuterRows[:0]
		w.pairInner = w.pairInner[:0]
		w.pairInnerPair = w.pairInnerPair[:0]
		ctx.rows = 0
		w.selected = w.selected[:0]
		return w.selected, nil
	}
	addresses, err := ctx.locateSelected(snapshot, selected, compact, w)
	if err != nil {
		return nil, err
	}
	if err := ctx.expandPairs(p, j, b, selected, addresses, p.pairLimit(), w); err != nil {
		return nil, err
	}

	if err := ctx.extractSnapshotValues(
		p, snapshot, p.lateCols, w.pairOuterRows, true, &w.lateText, w,
	); err != nil {
		return nil, err
	}
	if err := ctx.extractSnapshotNumCols(
		p, snapshot, p.lateNums, w.pairOuterRows, true, w,
	); err != nil {
		return nil, err
	}
	joined, ok := catalog.Table(j.collection)
	if !ok {
		return nil, fmt.Errorf(
			"query: join: table %q is not in the database snapshot", j.collection)
	}
	if err := ctx.extractSnapshotValues(
		p, joined, j.innerCols, w.pairInner, true, &w.lateText, w,
	); err != nil {
		return nil, err
	}
	if err := ctx.extractSnapshotNumCols(
		p, joined, j.innerNums, w.pairInner, true, w,
	); err != nil {
		return nil, err
	}
	if j.left {
		ctx.nullExtendJoined(p, j, w)
	}
	return ctx.spreadOnto(p, w.pairOuterScan, w), nil
}

// nullExtendJoined scatters the matched joined columns onto the full LEFT JOIN
// pair space. Positions without a build-side row remain the zero scalar, which
// is the executor's NULL representation.
func (ctx *execCtx) nullExtendJoined(p *plan, j *planJoin, w *Workspace) {
	pairs := len(w.pairOuterScan)
	w.pairValues = resize(w.pairValues, len(ctx.values))
	for _, col := range j.innerCols {
		src := ctx.values[col]
		dst := resize(w.pairValues[col], pairs)
		clear(dst)
		for match, pair := range w.pairInnerPair {
			dst[pair] = src[match]
		}
		ctx.values[col], w.pairValues[col] = dst, src
	}
	w.pairNums = resize(w.pairNums, len(ctx.nums))
	for _, col := range j.innerNums {
		ctx.nums[col].materializeScalars()
		src := ctx.nums[col].vals
		dst := resize(w.pairNums[col], pairs)
		clear(dst)
		for match, pair := range w.pairInnerPair {
			dst[pair] = src[match]
		}
		ctx.nums[col].vals, w.pairNums[col] = dst, src
	}
}

// spreadOnto rewrites the driving table's filter columns so that they are
// indexed by pair, and renumbers the selection to the identity — the same
// contract compactOnto has, for a permutation that repeats rather than one that
// only ever moves a row down.
//
// It cannot work in place for that reason: a pair list is longer than the
// selection it came from, so writing pair i would overwrite a driving row some
// later pair still has to read. Each column is therefore spread into a second
// buffer and the two are swapped, which keeps both at their high-water marks
// and leaves the next execution's extraction refilling storage it already owns.
func (ctx *execCtx) spreadOnto(p *plan, pairs []int, w *Workspace) []int {
	w.pairValues = resize(w.pairValues, len(ctx.values))
	for _, c := range p.filterCols {
		src := ctx.values[c]
		dst := resize(w.pairValues[c], len(pairs))
		for i, row := range pairs {
			dst[i] = src[row]
		}
		ctx.values[c], w.pairValues[c] = dst, src
	}
	ctx.rows = len(pairs)
	selected := resize(w.selected[:0], len(pairs))
	for i := range selected {
		selected[i] = i
	}
	w.selected = selected
	return selected
}
