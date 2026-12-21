package driver

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

const cursorPageRows = 64

// OPEN takes the ordinary binding, authorization and transaction paths.
// A paged source finishes the portal inside queryRowsCandidates while the
// transaction cut and bound parameters are still live, returning no rowset.
func (call *procedureCall) openLocal(ctx context.Context, id int, step *stmt, args []any) error {
	call.openID = id
	r, err := step.queryRowsCandidates(ctx, args, nil, nil, call)
	if err != nil || r == nil {
		return err
	}
	return call.OpenCursorSchema(ctx, id, r.Columns(), (*procedureCursor)(r), r.columnSchema())
}

func pageCursorPredicate(e *ast.Expr) bool {
	if e == nil {
		return true
	}
	if e.Subquery != nil || e.ScalarLeft != nil || e.ScalarRight != nil {
		return false
	}
	for _, child := range e.Kids {
		if !pageCursorPredicate(child) {
			return false
		}
	}
	return true
}

func (s *stmt) pageCursorEligible() bool {
	_, ok := s.singleTablePages()
	return ok
}

// One synchronous page producer per prepared procedure. All source and
// parameter references expire before the next instruction runs.
type localCursorPages struct {
	cursorPageRun
	segment   store.Segment
	doc       []byte
	schema    []query.OutputColumn
	order     query.OrderedPages
	join      *localCursorJoin
	reduction query.AggregatePages
	columnar  *durable.ColumnarKeys
}

// Clear borrowed state as a unit. The reusable segment owns a mutex and
// must stay in place across executions.
type cursorPageRun struct {
	query.Cursor
	ctx             context.Context
	step            *stmt
	args            []any
	mem             *memoryRows
	disk            *txTable
	portal          *procedurePortal
	sink            pageRowSink
	sinkRows        int64
	limit, metadata int64
	pageBytes       int
	oversized       bool
	sorted          bool
	window          query.PageWindow
	budget          query.PageBudget
	windows         *query.WindowPages
	reduce          bool
}

func (call *procedureCall) openPaged(ctx context.Context, s *stmt, args []any, m *memoryRows, d *txTable) error {
	if call.pages == nil {
		call.pages = new(localCursorPages)
	}
	q := call.pages
	q.ctx, q.step, q.args, q.mem, q.disk = ctx, s, args, m, d
	q.schema = s.query.AppendSchema(q.schema[:0])
	return call.OpenCursorSchema(ctx, call.openID, s.query.Columns(), q, q.schema)
}
func (q *localCursorPages) Close() error {
	var err error
	if q.reduce {
		err = q.reduction.Close()
	}
	if q.windows != nil {
		err = q.windows.Close()
	}
	if q.sorted {
		err = q.order.ResetForReuse(64 << 10)
	}
	q.step.conn.exec.ClearBorrowedViews()
	q.segment.Reset()
	if q.oversized {
		q.segment = store.Segment{}
	}
	if cap(q.doc) > 64<<10 {
		q.doc = nil
	}
	clear(q.schema)
	q.schema = q.schema[:0]
	q.cursorPageRun = cursorPageRun{}
	return err
}

var errEndCursorPages = errors.New("end of cursor pages")

// pageRowSink consumes each output row of a paged source. The cursor's
// cells are valid only during the call.
type pageRowSink interface {
	consume(*query.Cursor) error
}

func (q *localCursorPages) drain(p *procedurePortal, limit, metadata int64) error {
	q.portal, q.limit, q.metadata = p, limit, metadata
	return q.drainRows()
}

// drainInto pages the source through sink instead of a procedure portal.
func (q *localCursorPages) drainInto(sink pageRowSink) error {
	q.sink = sink
	return q.drainRows()
}

// noRows reports whether nothing has been emitted yet, so an empty input
// still produces its one-page result (an aggregate over no rows).
func (q *localCursorPages) noRows() bool {
	if q.sink != nil {
		return q.sinkRows == 0
	}
	return q.portal.rowCount == 0
}

func (q *localCursorPages) drainRows() error {
	e := &q.step.conn.exec
	// Defaults protect materialized results. A scrollable cursor has its
	// own spill-backed store. Preserve explicitly configured result quotas.
	rows, size := e.Options.ResultRows, e.Options.ResultBytes
	defer func() { e.Options.ResultRows, e.Options.ResultBytes = rows, size }()
	if rows == 0 {
		e.Options.ResultRows = -1
	}
	if size == 0 {
		e.Options.ResultBytes = -1
	}
	t := q.step.tree.Select
	switch {
	case len(t.From) > 1:
		return q.drainJoin()
	case q.step.query.CanPageWindow():
		w, err := q.step.query.OpenWindowPages(e, q.args)
		if err != nil {
			return err
		}
		q.windows = w
		if w.Done() {
			return nil
		}
	case q.step.query.CanPageAggregate():
		q.reduce = true
		q.reduction.EnableGroupSpill()
	case len(t.OrderBy) > 0:
		q.sorted = true
	default:
		w, err := q.step.query.BindPageWindow(q.args)
		if err != nil {
			return err
		}
		q.window = w
	}
	if err := q.scan(); err != nil {
		if err == errEndCursorPages {
			return nil
		}
		return err
	}
	if q.segment.Len() > 0 || q.noRows() {
		if err := q.flush(); err != nil {
			return err
		}
	}
	if q.reduce || q.sorted || q.windows != nil && q.windows.Ordered() {
		for {
			if err := q.ctx.Err(); err != nil {
				return err
			}
			var c query.Cursor
			var ok bool
			var err error
			if q.reduce {
				c, ok, err = q.reduction.Next(q.step.query, e, &q.segment, q.args, cursorPageRows)
			} else if q.sorted {
				c, ok, err = q.order.Next(e, cursorPageRows)
			} else {
				c, ok, err = q.windows.Next(e, cursorPageRows)
			}
			if err != nil || !ok {
				return err
			}
			if err = q.emit(c); err != nil {
				return err
			}
		}
	}
	return nil
}

func (q *localCursorPages) scan() error {
	if m := q.mem; m != nil {
		if m.columns != nil {
			for i := 0; i < m.count; i++ {
				q.doc = m.columns.appendDocument(q.doc[:0], i, m.first)
				if err := q.add(q.doc); err != nil {
					return err
				}
			}
		} else {
			for _, doc := range m.all {
				if err := q.add(doc); err != nil {
					return err
				}
			}
		}
		return nil
	}
	d := q.disk
	if d.incarnation.isColumnar() {
		return q.scanColumnar()
	}
	// A split can leave former rows in the physical snapshot. Filter
	// at the pinned cut before applying pending changes, ordering or LIMIT.
	partial := d.readCut != nil && !d.readCut.FullOwnership()
	if !d.truncated {
		err := d.snapshot.RangeRaw(func(k, v []byte) error {
			if partial && !d.Keep(k) {
				return q.ctx.Err()
			}
			if change, ok := d.writes.get(byteview.String(k)); ok {
				if change.remove {
					return q.ctx.Err()
				}
				v = change.document()
			}
			return q.add(v)
		})
		if err != nil {
			return err
		}
	}
	return q.scanInserts(d, partial)
}

func (q *localCursorPages) scanInserts(d *txTable, partial bool) error {
	for wi := range d.writes.count() {
		key, change := d.writes.at(wi)
		if !change.remove && (!change.existed || d.truncated) {
			if partial && !d.Keep(byteview.Bytes(key)) {
				if err := q.ctx.Err(); err != nil {
					return err
				}
				continue
			}
			if err := q.add(change.document()); err != nil {
				return err
			}
		}
	}
	return nil
}

func (q *localCursorPages) add(doc []byte) error {
	if q.join != nil && q.join.capture != nil {
		return q.join.capture.appendDoc(q, doc)
	}
	if _, err := q.segment.Append(doc); err != nil {
		return err
	}
	q.pageBytes += len(doc)
	if q.pageBytes >= 64<<10 {
		q.oversized = true
	}
	if q.segment.Len() >= cursorPageRows || q.pageBytes >= 64<<10 {
		if err := q.flush(); err != nil {
			return err
		}
		if q.window.PageSize(cursorPageRows) == 0 || q.windows != nil && q.windows.Done() {
			return errEndCursorPages
		}
	}
	return nil
}
func (q *localCursorPages) flush() error {
	if err := q.ctx.Err(); err != nil {
		return err
	}
	defer q.segment.Reset()
	q.pageBytes = 0
	e := &q.step.conn.exec
	if q.reduce {
		return q.reduction.Add(q.step.query, e, &q.segment, q.args)
	}
	if w := q.windows; w != nil {
		if err := w.Add(&q.segment, q.args); err != nil || w.Ordered() {
			return err
		}
		// Unordered windows consume one input page at a time. The
		// page cannot grow because window functions preserve cardinality.
		c, ok, err := w.Next(e, cursorPageRows)
		if err != nil || !ok {
			return err
		}
		return q.emit(c)
	}
	if q.sorted {
		return q.order.Add(q.step.query, e, &q.segment, q.args)
	}
	c, err := q.step.query.RunInto(e, query.FromSegment(&q.segment), q.args)
	if err != nil {
		return err
	}
	if err = q.budget.Admit(&e.Result); err != nil {
		return err
	}
	q.window.Apply(&c)
	return q.emit(c)
}
func (q *localCursorPages) emit(c query.Cursor) error {
	q.Cursor = c
	if q.sink != nil {
		for q.Next() {
			if err := q.sink.consume(&q.Cursor); err != nil {
				return err
			}
			q.sinkRows++
		}
		return nil
	}
	for q.Next() {
		if err := q.portal.appendRow(q, q.limit, q.metadata); err != nil {
			return err
		}
	}
	return nil
}
