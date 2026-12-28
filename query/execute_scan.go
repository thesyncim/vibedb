package query

import (
	"fmt"
	"math/bits"

	"github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/store"
)

// runInto executes p, overwriting dst while retaining its column and cell
// capacity. Callers must not reuse dst or w concurrently.
func (p *plan) runInto(dst *Result, s *store.Segment, w *Workspace, workers int) error {
	return p.runSegmentInto(dst, s, w, workers, false)
}

// runSegmentInto is runInto for a caller that may already have bound the
// plan's ==> slots, as a primary-key point source does against its table's
// durable snapshot.
func (p *plan) runSegmentInto(dst *Result, s *store.Segment, w *Workspace, workers int, matchesBound bool) error {
	if err := w.cancel.err(); err != nil {
		return err
	}
	// A bare segment carries no index catalog, so ==> has nothing to parse
	// against here unless the caller bound it from a snapshot.
	if !matchesBound {
		if err := p.rejectTinMatch("a bare segment"); err != nil {
			return err
		}
	}
	if p.hasLimit && p.limit == 0 && !p.requiresSQLDomainScan() {
		return dst.prepare(p, 0)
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
	if err := w.cancel.err(); err != nil {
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
	if err := w.cancel.err(); err != nil {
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
	if err := e.Workspace.cancel.err(); err != nil {
		return err
	}
	// An empty physical input cannot contribute a projected row. Binding has
	// already validated SQL arguments; keep aggregates, joins, marks and domain
	// scans on their ordinary paths, where empty-input semantics can differ.
	if snapshot.Len() == 0 && !p.grouped && !p.hasAggregate && len(p.joins) == 0 &&
		len(p.marks) == 0 && !p.requiresSQLDomainScan() {
		e.Stats = ExecStats{}
		return e.Result.prepare(p, 0)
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
		return e.Result.prepare(p, 0)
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
	if err := e.Workspace.cancel.err(); err != nil {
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
	if err := w.cancel.err(); err != nil {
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
	topK := p.tinTopK.set && w.applyTinTopK(p.tinTopK)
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
		if err := w.cancel.err(); err != nil {
			return err
		}
		candidateCount := 0
		for i, mask := range masks {
			if err := w.cancel.checkpoint(i); err != nil {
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
				if err := w.cancel.checkpoint(i); err != nil {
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
		if err := w.cancel.checkpoint(ctx.rows); err != nil {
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
