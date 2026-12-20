package driver

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

// ErrPagesUnsupported reports that a prepared statement has no resumable
// page form. The caller runs it on the ordinary materialized path instead.
var ErrPagesUnsupported = errors.New("vibedb: statement has no resumable page form")

var errPageInputFull = errors.New("vibedb: page input full")

type pagesMode uint8

const (
	pagesScan pagesMode = iota + 1
	pagesOrder
	pagesGroups
)

// ReplicatedPages is a pull-based, resumable page producer for one prepared
// single-table SELECT over a replicated read session. Each Next reads at
// most one input page from the borrowed snapshot, strictly after the last
// key it read, and evaluates the statement on that page only. Sorts and
// groups fold their input through spilling page operators and then return
// their output a page at a time. Nothing runs between calls, so the caller
// decides the pace; the session, its cut and the prepared statement must
// outlive the producer. The zero value is ready for OpenPages.
type ReplicatedPages struct {
	prepared *Prepared
	state    *txTable
	args     []any
	mode     pagesMode
	segment  store.Segment
	scratch  []byte
	after    []byte
	last     []byte
	window   query.PageWindow
	order    query.OrderedPages
	groups   query.AggregatePages
	// inputDone is set once the snapshot has no key after the last one read.
	inputDone bool
	evaluated bool
	done      bool
	open      bool
}

// pagesEligible is the resumable subset: one stored table with no writes
// staged in the session, no subquery (a page is not the relation it would
// read), and a row-wise projection, a global sort or a paged aggregate whose
// state survives a page boundary.
func (s *stmt) pagesEligible(state *txTable) (pagesMode, bool) {
	if s.tree == nil || s.tree.Kind != ast.KindSelect || s.pointCandidate || s.views != nil || s.query == nil ||
		s.query.RequiresCatalog() || s.explain || state == nil || state.snapshot == nil || state.truncated ||
		state.writes.count() != 0 || state.incarnation == nil || state.incarnation.isColumnar() {
		return 0, false
	}
	t := s.tree.Select
	if t == nil || t.With != nil || t.Set != nil || t.Extensions != nil || (t.Distinct && !s.query.CanPageAggregate()) || t.LockMode != ast.RowLockNone ||
		len(t.From) != 1 || t.From[0].Kind != ast.RelationTable || t.From[0].Query != nil || t.Correlation != nil ||
		len(t.Windows) != 0 || s.query.CanPageWindow() ||
		serializableExprHasSubquery(t.Where) || serializableExprHasSubquery(t.Having) {
		return 0, false
	}
	for i := range t.Columns {
		if t.Columns[i].Window != nil || serializableScalarHasSubquery(t.Columns[i].Scalar) {
			return 0, false
		}
	}
	for i := range t.OrderBy {
		if serializableScalarHasSubquery(t.OrderBy[i].Scalar) {
			return 0, false
		}
	}
	switch {
	case s.query.CanPageAggregate():
		return pagesGroups, true
	case len(t.GroupBy) != 0 || t.Having != nil:
		return 0, false
	}
	for i := range t.Columns {
		if t.Columns[i].Agg != ast.AggNone || scalarHasAggregate(t.Columns[i].Scalar) {
			return 0, false
		}
	}
	if len(t.OrderBy) != 0 {
		if !s.query.CanPageOrder() {
			return 0, false
		}
		return pagesOrder, true
	}
	return pagesScan, true
}

func scalarHasAggregate(e *ast.ScalarExpr) bool {
	if e == nil {
		return false
	}
	if e.Kind == ast.ScalarAggregate || e.Agg != ast.AggNone ||
		scalarHasAggregate(e.Left) || scalarHasAggregate(e.Right) || scalarHasAggregate(e.Else) {
		return true
	}
	for i := range e.Whens {
		if scalarHasAggregate(e.Whens[i].Match) || scalarHasAggregate(e.Whens[i].Result) {
			return true
		}
	}
	return false
}

// OpenPages binds values and prepares dst to produce this statement's rows
// in pages. It returns ErrPagesUnsupported, with dst untouched, when the
// statement has no resumable form.
func (p *Prepared) OpenPages(ctx context.Context, values []any, dst *ReplicatedPages) error {
	if dst == nil || dst.open {
		return errors.New("vibedb: OpenPages requires a closed destination")
	}
	if err := p.usable(); err != nil {
		return err
	}
	if p.backend != nil || !p.ReturnsRows() || p.session == nil || p.session.conn == nil || p.session.conn.tx == nil {
		return ErrPagesUnsupported
	}
	s := p.statement
	if s.tree == nil || s.tree.Kind != ast.KindSelect || s.query == nil {
		return ErrPagesUnsupported
	}
	state, ok := p.session.conn.tx.tables[s.query.Table()]
	if !ok {
		return ErrPagesUnsupported
	}
	mode, ok := s.pagesEligible(state)
	if !ok {
		return ErrPagesUnsupported
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.checkArgumentCount(len(values)); err != nil {
		return err
	}
	args, err := p.session.conn.runtimeValuesOrdered(s.paramKinds, s.paramOrder, s.NumInput(), values)
	if err != nil {
		return err
	}
	dst.prepared, dst.state, dst.args, dst.mode = p, state, args, mode
	dst.after = dst.after[:0]
	dst.inputDone, dst.evaluated, dst.done = false, false, false
	switch mode {
	case pagesScan:
		dst.window, err = s.query.BindPageWindow(args)
	case pagesGroups:
		if len(s.tree.Select.GroupBy) != 0 {
			dst.groups.EnableGroupSpill()
		}
	}
	if err != nil {
		dst.prepared, dst.state, dst.args = nil, nil, nil
		return err
	}
	dst.open = true
	return nil
}

// Columns returns the statement's output column names.
func (r *ReplicatedPages) Columns() []string {
	if r == nil || r.prepared == nil {
		return nil
	}
	return r.prepared.statement.query.Columns()
}

// LastKey is the last primary storage key read, borrowed until the next
// call. Rows of a projection page come from keys up to and including it.
func (r *ReplicatedPages) LastKey() []byte { return r.after }

// Next returns the next batch of output rows, reading at most inputRows
// documents. The batch can be empty while input remains; ok is false only
// at the end. The cursor borrows the producer and expires on the next call.
func (r *ReplicatedPages) Next(ctx context.Context, inputRows int) (query.Cursor, bool, error) {
	if r == nil || !r.open {
		return query.Cursor{}, false, ErrPreparedClosed
	}
	if r.done {
		return query.Cursor{}, false, nil
	}
	if err := ctx.Err(); err != nil {
		return query.Cursor{}, false, err
	}
	if inputRows <= 0 {
		inputRows = cursorPageRows
	}
	q := r.prepared.statement.query
	e := &r.prepared.session.conn.exec
	rows, size := e.Options.ResultRows, e.Options.ResultBytes
	e.Options.ResultRows, e.Options.ResultBytes = -1, -1
	defer func() { e.Options.ResultRows, e.Options.ResultBytes = rows, size }()
	switch r.mode {
	case pagesScan:
		if r.inputDone || r.window.PageSize(inputRows) == 0 {
			if r.evaluated {
				r.done = true
				return query.Cursor{}, false, nil
			}
		}
		if err := r.read(r.window.PageSize(inputRows)); err != nil {
			return query.Cursor{}, false, err
		}
		if r.segment.Len() == 0 && r.evaluated {
			r.done = r.inputDone
			return query.Cursor{}, !r.done, nil
		}
		r.evaluated = true
		c, err := q.RunInto(e, query.FromSegment(&r.segment), r.args)
		if err != nil {
			return query.Cursor{}, false, err
		}
		r.window.Apply(&c)
		return c, true, nil
	case pagesOrder:
		if !r.inputDone {
			if err := r.read(inputRows); err != nil {
				return query.Cursor{}, false, err
			}
			if r.segment.Len() != 0 {
				if err := r.order.Add(q, e, &r.segment, r.args); err != nil {
					return query.Cursor{}, false, err
				}
			}
			return query.Cursor{}, true, nil
		}
		c, ok, err := r.order.Next(e, inputRows)
		if err != nil || !ok {
			r.done = err == nil
			return query.Cursor{}, false, err
		}
		return c, true, nil
	default:
		if !r.inputDone {
			if err := r.read(inputRows); err != nil {
				return query.Cursor{}, false, err
			}
			if r.segment.Len() != 0 {
				if err := r.groups.Add(q, e, &r.segment, r.args); err != nil {
					return query.Cursor{}, false, err
				}
			}
			return query.Cursor{}, true, nil
		}
		r.segment.Reset()
		if len(r.prepared.statement.tree.Select.GroupBy) == 0 {
			if r.evaluated {
				r.done = true
				return query.Cursor{}, false, nil
			}
			r.evaluated = true
			c, err := r.groups.Finish(q, e, &r.segment, r.args)
			return c, err == nil, err
		}
		c, ok, err := r.groups.Next(q, e, &r.segment, r.args, inputRows)
		if err != nil || !ok {
			r.done = err == nil
			return query.Cursor{}, false, err
		}
		return c, true, nil
	}
}

// read replaces the segment with up to limit owned documents after the last
// key. Rows a split left outside this cut's ownership are dropped before
// evaluation, as on every other read of a partial cut.
func (r *ReplicatedPages) read(limit int) error {
	r.segment.Reset()
	if r.inputDone || limit <= 0 {
		return nil
	}
	state := r.state
	partial := state.readCut != nil && !state.readCut.FullOwnership()
	seen := 0
	r.last = r.last[:0]
	var err error
	r.scratch, err = state.snapshot.RangeAfterRawBuffer(r.after, r.scratch, func(key, value []byte) error {
		if seen == limit {
			return errPageInputFull
		}
		seen++
		r.last = append(r.last[:0], key...)
		if partial && !state.Keep(key) {
			return nil
		}
		_, appendErr := r.segment.Append(value)
		return appendErr
	})
	if seen > 0 {
		r.after, r.last = r.last, r.after
	}
	if errors.Is(err, errPageInputFull) {
		return nil
	}
	if err != nil {
		return err
	}
	r.inputDone = true
	return nil
}

// Close releases operator state and spill files. The producer can be
// reopened afterwards.
func (r *ReplicatedPages) Close() error {
	if r == nil || !r.open {
		return nil
	}
	var err error
	switch r.mode {
	case pagesOrder:
		err = r.order.ResetForReuse(64 << 10)
	case pagesGroups:
		err = r.groups.Close()
	}
	if r.prepared != nil && r.prepared.session != nil && r.prepared.session.conn != nil {
		r.prepared.session.conn.exec.ClearBorrowedViews()
	}
	r.segment.Reset()
	clear(r.args)
	r.prepared, r.state, r.args = nil, nil, nil
	r.window = query.PageWindow{}
	r.open = false
	return err
}
