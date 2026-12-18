package query

import (
	"fmt"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/keyhash"
)

// CanPageAggregate reports whether a query can fold a sequence of segments
// without keeping the input. GROUP BY retains one entry per distinct key.
func (s *Statement) CanPageAggregate() bool {
	if s == nil || s.tree == nil || s.nested != nil || s.extAgg != nil || s.distinctOn != nil {
		return false
	}
	t := s.tree
	if t.With != nil || t.Set != nil || t.Extensions != nil || t.Distinct || t.LockMode != sqlast.RowLockNone ||
		len(t.From) != 1 || t.From[0].Kind != sqlast.RelationTable || t.From[0].Query != nil ||
		len(t.Windows) != 0 || len(t.OrderBy) != 0 || t.Offset != nil || t.Limit != nil || t.Correlation != nil || s.RequiresCatalog() {
		return false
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
	return hasAggregate
}

// AggregatePages is a single-use reduction. Keep the same statement, arguments
// and dedicated Exec for all Add calls and Finish. The page can be overwritten
// immediately after Add. Discard the reduction on error.
type AggregatePages struct {
	statement *Statement
	exec      *Exec
	accs      []aggAcc
	grouped   *pageGroups
	finish    bool
}

// Add consumes one borrowed input segment, without formatting partial results.
func (a *AggregatePages) Add(s *Statement, e *Exec, segment *store.Segment, args []any) error {
	if a.finish || e == nil || segment == nil || (a.accs == nil && !s.CanPageAggregate()) || (a.accs != nil && (a.statement != s || a.exec != e)) {
		return fmt.Errorf("query: invalid aggregate page execution")
	}
	if len(args) != s.params {
		return fmt.Errorf("query: statement has %d placeholder(s) and %d argument(s) were bound", s.params, len(args))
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
	if err := s.q.runInto(e, FromSegment(segment), nil, a); err != nil {
		return s.translateSQLPathComparisonError(err)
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
	if (!p.singleRow && !p.grouped) || !p.hasAggregate {
		return fmt.Errorf("query: unsupported aggregate plan")
	}
	if err := rejectTinMatch(p, "a bare segment"); err != nil {
		return err
	}
	w := &e.Workspace
	if p.grouped {
		if a.grouped == nil {
			a.grouped = new(pageGroups)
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
		return a.grouped.fold(p, w, selected)
	}
	if a.accs == nil {
		a.accs = make([]aggAcc, len(p.columns))
	}
	if err := p.accumulateColumnBatch(a.accs, ctx, selected, dense, &w.aggregateBudget, w); err != nil {
		return err
	}
	// Non-inline MIN and MAX can borrow the input token. They must survive
	// both segment reuse and a subsequent extraction into the same workspace.
	detachAggregateExtremes(a.accs, p.columns)
	return nil
}

// pageGroups owns the same detached keys and numeric state used by durable
// group reduction. Carry their admission charge into each new page before
// admitting its temporary extraction columns.
type pageGroups struct {
	index  fileGroupIndex
	groups []fileGroup
	arena  fileArena
	bytes  int64
}

func (g *pageGroups) fold(p *plan, w *Workspace, rows []int) error {
	ctx, budget := &w.ctx, w.activeHeapWorkBudget()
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
			charge := saturatedBytes(heapGroupFixedBytes(p, 1), saturatedProduct(2, size))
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
			accs, err := g.arena.takeAccs(len(p.columns))
			if err != nil {
				return err
			}
			g.groups = append(g.groups, fileGroup{key: key, first: uint64(id), scalars: values, accs: accs})
			g.index.insertAt(pos, h, id)
		}
		accs := g.groups[id].accs
		if err := p.accumulate(accs, ctx, row, &w.aggregateBudget); err != nil {
			return err
		}
		detachAggregateExtremes(accs, p.columns)
	}
	return nil
}
