package query

import (
	"fmt"
	"unsafe"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/keyhash"
)

// CanPageAggregate reports whether a query can fold a sequence of segments
// without keeping the input. EnableGroupSpill bounds GROUP BY state.
func (s *Statement) CanPageAggregate() bool {
	if s == nil || s.tree == nil || s.nested != nil || s.extAgg != nil {
		return false
	}
	t := s.tree
	if t.With != nil || t.Set != nil || t.Extensions != nil || t.LockMode != sqlast.RowLockNone ||
		len(t.From) != 1 || t.From[0].Kind != sqlast.RelationTable || t.From[0].Query != nil ||
		len(t.Windows) != 0 || t.Correlation != nil || s.RequiresCatalog() {
		return false
	}
	if s.distinctOn != nil {
		return s.canPageOutputDistinct()
	}
	if !t.DistinctGrouped && (t.Distinct || len(t.OrderBy) != 0 || t.Offset != nil || t.Limit != nil) {
		return false
	}
	for _, term := range t.OrderBy {
		if term.Scalar != nil {
			return false
		}
	}
	hasAggregate := false
	for _, col := range t.Columns {
		if col.Agg == sqlast.AggNone && len(t.GroupBy) != 0 && col.Path != nil && col.Window == nil && col.Scalar == nil {
			continue
		}
		hasAggregate = true
		if col.Agg < sqlast.AggCount || col.Agg > sqlast.AggMax || col.AggDistinct || col.AggFilter != nil || len(col.AggOrder) != 0 || col.Window != nil || col.Scalar != nil {
			return false
		}
	}
	// Plain DISTINCT is lowered to one group per projected tuple.
	return hasAggregate || len(t.GroupBy) != 0
}

// GroupedPages reports whether an eligible aggregate returns a stream of
// groups rather than a single aggregate row. Only use after CanPageAggregate.
func (s *Statement) GroupedPages() bool { return s.tree.Distinct || len(s.tree.GroupBy) != 0 }

// AggregatePages folds one result at a time. Keep the same statement, arguments
// and dedicated Exec for all Add calls and Finish. The page can be overwritten
// immediately after Add. Reset before reuse, including on error.
type AggregatePages struct {
	statement *Statement
	exec      *Exec
	accs      []aggAcc
	spare     []aggAcc
	grouped   *pageGroups
	finish    bool
	stream    bool
	reader    *groupPageStream
}

// Reset invalidates the cursor and detaches the statement, Exec and all
// input views. Only small accumulator arrays and group arenas survive.
func (a *AggregatePages) Reset() { _ = a.Close() }

// Close invalidates the cursor and removes all temporary runs. Retry on
// cleanup failure. Call on early termination as well as after the final page.
func (a *AggregatePages) Close() error {
	if a.statement != nil && a.statement.distinctOn != nil {
		a.statement.distinctOn.resetExecution(a.statement.names)
	}
	if r := a.reader; r != nil {
		if r.heap != nil {
			closeGroupHeap(r.heap)
			r.heap = nil
		}
		if _, err := r.manager.cleanup(); err != nil {
			return err
		}
	}
	spare := a.spare
	if len(a.accs) > 0 {
		spare = a.accs[:0]
		if cap(spare) > 32 {
			spare = nil
		} else {
			resetPageAccs(a.accs)
		}
	}
	g := a.grouped
	if g != nil {
		large := cap(g.groups) > 64 || cap(g.index.slots) > 128 || cap(g.arena.bytes) > 8192 || cap(g.arena.heads) > 64 || cap(g.arena.accs) > 128
		if large && (!a.stream || g.retainedBytes() > 640<<10) {
			g = nil
		} else {
			clear(g.groups)
			g.groups = g.groups[:0]
			clear(g.arena.heads)
			if large {
				clear(g.arena.accs)
			} else {
				resetPageAccs(g.arena.accs)
			}
			g.arena.rewind()
			g.index.reset()
			g.stream = groupPageStream{}
			g.bytes = 0
			if large {
				// All pointer-bearing headers must be detached before sharing.
				clear(g.arena.heads[:cap(g.arena.heads)])
				clear(g.arena.accs[:cap(g.arena.accs)])
				clear(g.groups[:cap(g.groups)])
				putPageGroups(g)
				g = nil
			}
		}
	}
	*a = AggregatePages{spare: spare, grouped: g}
	return nil
}

// A reducer can move to a new Exec whose budget epoch matches the old
// one. Clear leases unconditionally before reusing compact decimal storage.
func resetPageAccs(accs []aggAcc) {
	resetAggs(accs)
	for i := range accs {
		accs[i].lease = aggregateLease{}
		n := accs[i].num
		if n != nil && (i >= 16 || cap(n.owned) > 128 || !smallPageSum(&n.sum) || !smallPageSum(&n.average)) {
			accs[i].num = nil
		}
	}
}

func smallPageSum(s *decimalSum) bool {
	words := cap(s.coeff.Bits()) + cap(s.scale.Bits()) + cap(s.termCoeff.Bits()) +
		cap(s.termScale.Bits()) + cap(s.pow.Bits()) + cap(s.tmp.Bits()) +
		cap(s.rem.Bits()) + cap(s.aux.Bits()) + cap(s.exp.Bits())
	return words <= 64 && cap(s.parse) <= 128
}

// Add consumes one borrowed input segment, without formatting partial results.
func (a *AggregatePages) Add(s *Statement, e *Exec, segment *store.Segment, args []any) error {
	if a.finish || e == nil || segment == nil || (a.accs == nil && !s.CanPageAggregate()) || (a.accs != nil && (a.statement != s || a.exec != e)) {
		return fmt.Errorf("query: invalid aggregate page execution")
	}
	if len(args) != s.params {
		return fmt.Errorf("query: statement has %d placeholder(s) and %d argument(s) were bound", s.params, len(args))
	}
	if s.distinctOn != nil {
		return a.addOutputDistinct(s, e, segment, args)
	}
	if a.accs == nil {
		a.statement, a.exec = s, e
		if _, err := normalizeIntermediateBytes(e.Options); err != nil {
			return err
		}
		if err := s.bind(args); err != nil {
			return err
		}
	}
	first := a.reader == nil
	if err := s.q.runInto(e, FromSegment(segment), nil, a); err != nil {
		return s.translateSQLPathComparisonError(err)
	}
	if first && a.reader != nil && s.tree.DistinctGrouped {
		w, err := s.BindPageWindow(args)
		if err != nil {
			return err
		}
		a.reader.window = w
	}
	return nil
}

// Finish emits the final aggregate once, including SQL's empty-input result.
// The segment is scratch and is cleared before use.
func (a *AggregatePages) Finish(s *Statement, e *Exec, segment *store.Segment, args []any) (Cursor, error) {
	if segment == nil {
		return Cursor{}, fmt.Errorf("query: missing aggregate segment")
	}
	if a.accs == nil {
		segment.Reset()
		if err := a.Add(s, e, segment, args); err != nil {
			return Cursor{}, err
		}
	}
	if a.stream && a.statement != nil && a.statement.GroupedPages() {
		return Cursor{}, fmt.Errorf("query: use Next for streaming groups")
	}
	if a.finish || a.statement != s || a.exec != e {
		return Cursor{}, fmt.Errorf("query: invalid aggregate finish")
	}
	a.finish = true
	p, err := s.q.compiled()
	if err != nil {
		return Cursor{}, err
	}
	if p.grouped {
		e.Result, err = p.fileGroupResultInto(e.Result, a.grouped.groups, &e.Workspace)
	} else if err = prepareResult(&e.Result, p, 1); err == nil {
		err = p.fillAggregateCells(&e.Result, 0, a.accs, nil, &e.Workspace)
	}
	if err != nil {
		e.Result.abortResult()
		return Cursor{}, err
	}
	return s.cursor(&e.Result), nil
}

func (a *AggregatePages) reduce(p *plan, docs *store.Segment, e *Exec) error {
	if !p.grouped && (!p.singleRow || !p.hasAggregate) {
		return fmt.Errorf("query: unsupported aggregate plan")
	}
	if err := rejectTinMatch(p, "a bare segment"); err != nil {
		return err
	}
	w := &e.Workspace
	if p.grouped {
		if a.grouped == nil && a.stream {
			a.grouped = takePageGroups()
		}
		if a.grouped == nil {
			a.grouped = new(pageGroups)
		}
		if a.stream && a.reader == nil {
			opts, err := normalizeFileOptions(e.Options)
			if err != nil {
				return err
			}
			target := min(opts.memoryBytes/4, 1<<20)
			if b := e.Options.IntermediateBytes; b > 0 {
				target = min(target, b)
			}
			a.reader = &a.grouped.stream
			a.reader.target = target
			if len(p.order) != 0 {
				a.reader.order = p
			}
			// Key-only groups have no accumulator payload in memory or on disk.
			cols := p.columns
			if !p.hasAggregate {
				cols = nil
			}
			a.reader.manager = newSpillManager(opts.spillDir, nil, cols, len(p.groupCols), &w.aggregateBudget, opts.spillBytes, e.Options.Cancel)
		}
		if err := w.activeHeapWorkBudget().admit("paged groups", a.grouped.bytes); err != nil {
			return err
		}
	}
	if err := w.activeHeapWorkBudget().admitRows(p, docs.Len(), heapWorkSegment, 1); err != nil {
		return err
	}
	w.text = w.text[:0]
	w.lateText = w.lateText[:0]
	w.interner.Reset()
	ctx := &w.ctx
	ctx.s, ctx.rows = docs, docs.Len()
	if err := ctx.extract(p, nil, w); err != nil {
		return err
	}
	dense := !p.grouped && p.where == nil && !p.requiresSQLDomainScan()
	var selected []int
	if !dense {
		var err error
		selected, err = p.selectRows(ctx, nil, false, w)
		if err != nil {
			return err
		}
	}
	if err := w.eval.firstError(); err != nil {
		return err
	}
	if p.grouped {
		// A non-nil slice marks the shared aggregate budget as initialized.
		a.accs = []aggAcc{}
		return a.grouped.fold(p, w, selected, a.reader)
	}
	if a.accs == nil {
		a.accs = resize(a.spare, len(p.columns))
		a.spare = nil
	}
	if err := p.accumulateColumnBatch(a.accs, ctx, selected, dense, &w.aggregateBudget, w); err != nil {
		return err
	}
	// Non-inline MIN and MAX can borrow the input token. They must survive
	// both segment reuse and a subsequent extraction into the same workspace.
	detachAggregateExtremes(a.accs, p.columns)
	return nil
}

func (g *pageGroups) retainedBytes() uint64 {
	return uint64(cap(g.groups))*uint64(unsafe.Sizeof(fileGroup{})) +
		uint64(cap(g.index.slots))*uint64(unsafe.Sizeof(fileGroupIndexSlot{})) +
		uint64(cap(g.arena.bytes)) +
		uint64(cap(g.arena.heads))*uint64(unsafe.Sizeof(scalar{})) +
		uint64(cap(g.arena.accs))*uint64(unsafe.Sizeof(aggAcc{}))
}

// pageGroups owns the same detached keys and numeric state used by durable
// group reduction. Carry their admission charge into each new page before
// admitting its temporary extraction columns.
type pageGroups struct {
	stream groupPageStream
	index  fileGroupIndex
	groups []fileGroup
	arena  fileArena
	bytes  int64
}

func (g *pageGroups) fold(p *plan, w *Workspace, rows []int, r *groupPageStream) error {
	ctx, budget := &w.ctx, w.activeHeapWorkBudget()
	fixed, copies := heapGroupFixedBytes(p, 1), int64(2)
	if !p.hasAggregate {
		// Unlike the heap executor, the paged reducer packs scalar headers
		// into one growing arena. Charge for retained generations of the
		// arena, group slice growth and the open-addressed index.
		fixed = keyGroupFixedBytes(len(p.groupCols))
		copies = 4
	}
	for at, row := range rows {
		if err := cancellationCheckpoint(w.cancel, at); err != nil {
			return err
		}
		if err := budget.admitGroupKeyScratch(p.groupKeyUpperBound(ctx, row)); err != nil {
			return err
		}
		w.groupKey = p.groupKey(w.groupKey[:0], ctx, row)
		h := keyhash.Bytes(w.groupKey)
		id, pos, ok := g.index.lookupBytesSlot(w.groupKey, h, g.groups)
		if !ok {
			id = len(g.groups)
			size := int64(len(w.groupKey))
			for _, c := range p.groupCols {
				size = saturatedBytes(size, int64(scalarOwnBytes(ctx.values[c][row])))
			}
			charge := saturatedBytes(fixed, saturatedProduct(copies, size))
			if r != nil && len(g.groups) > 0 && (charge > r.target-g.bytes || charge > budget.remaining()) {
				if err := r.flush(g, budget); err != nil {
					return err
				}
				id = 0
				_, pos, _ = g.index.lookupBytesSlot(w.groupKey, h, g.groups)
			}
			if err := budget.admit("paged groups", charge); err != nil {
				return err
			}
			g.bytes = saturatedBytes(g.bytes, charge)
			key, err := g.arena.takeString(w.groupKey)
			if err != nil {
				return err
			}
			values, _, err := ownScalars(&g.arena, ctx, row, nil, nil, p.groupCols)
			if err != nil {
				return err
			}
			var accs []aggAcc
			if p.hasAggregate {
				accs, err = g.arena.takeAccs(len(p.columns))
				if err != nil {
					return err
				}
			}
			first := uint64(id)
			if r != nil {
				first = r.first
				r.first++
			}
			g.groups = append(g.groups, fileGroup{key: key, first: first, scalars: values, accs: accs, bytes: charge})
			g.index.insertAt(pos, h, id)
		}
		if p.hasAggregate {
			accs := g.groups[id].accs
			if err := p.accumulate(accs, ctx, row, &w.aggregateBudget); err != nil {
				return err
			}
			detachAggregateExtremes(accs, p.columns)
		}
		if r != nil && (g.bytes >= r.target || p.hasAggregate && w.aggregateBudget.used.Load() >= w.aggregateBudget.limit/2) {
			if err := r.flush(g, budget); err != nil {
				return err
			}
		}
	}
	return nil
}

func keyGroupFixedBytes(n int) int64 {
	return int64(3*unsafe.Sizeof(fileGroup{})+6*unsafe.Sizeof(fileGroupIndexSlot{})) +
		saturatedProduct(int64(n), int64(4*unsafe.Sizeof(scalar{})))
}
