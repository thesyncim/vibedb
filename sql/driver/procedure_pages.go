package driver

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	cursorPageRows  = 64
	cursorPageBytes = 64 << 10
)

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

// pagedReader takes a paged source over while the cut it reads and its bound
// parameters are live. The query then returns no rowset.
type pagedReader interface {
	openPaged(ctx context.Context, s *stmt, args []any, m *memoryRows, d *txTable) error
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

// localCursorPages drains one statement over local tables, one execution at
// a time. A single table is pushed through the page driver from one scan. A
// join pulls: memory rows are read again on each pass, and a durable table is
// scanned once into the join's log. All source and parameter references
// expire before the next instruction runs.
type localCursorPages struct {
	cursorPageRun
	driver   query.PageDriver
	doc      []byte
	schema   []query.OutputColumn
	columnar *durable.ColumnarKeys
	inputs   []cursorJoinInput
}

// cursorPageRun is the borrowed state of one execution, cleared as a unit.
type cursorPageRun struct {
	query.Cursor
	ctx             context.Context
	step            *stmt
	args            []any
	mem             *memoryRows
	disk            *txTable
	page            *query.PageSink // receives a join input instead of the driver
	portal          *procedurePortal
	sink            pageRowSink
	limit, metadata int64
}

// cursorJoinInput is one FROM table of a join.
type cursorJoinInput struct {
	mem  *memoryRows
	disk *txTable
	next int // memory row read next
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
	err := q.driver.Close()
	q.step.conn.exec.ClearBorrowedViews()
	if cap(q.doc) > cursorPageBytes {
		q.doc = nil
	}
	clear(q.inputs)
	q.inputs = q.inputs[:0]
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
	if err := q.driver.Open(q.step.query, e, q.args, query.PageLimits{
		Input: cursorPageRows, Output: cursorPageRows, Retain: cursorPageBytes,
	}); err != nil {
		return err
	}
	if len(q.step.tree.Select.From) > 1 {
		if err := q.openInputs(); err != nil {
			return err
		}
	} else if !q.driver.Done() {
		if err := q.scan(); err != nil && err != errEndCursorPages {
			return err
		}
		if err := q.flush(true); err != nil {
			return err
		}
	}
	for {
		if err := q.ctx.Err(); err != nil {
			return err
		}
		c, ok, err := q.driver.Next(q)
		if err != nil || !ok {
			return err
		}
		if err := q.emit(c); err != nil {
			return err
		}
	}
}

func (q *localCursorPages) openInputs() error {
	for i := range q.step.tree.Select.From {
		name := q.step.tree.Select.From[i].Name
		var in cursorJoinInput
		if t, _, _ := q.step.conn.temps.lookup(name); t != nil {
			in.mem = &t.rows
		} else if in.disk = q.step.conn.tx.tables[name]; in.disk == nil {
			return q.step.missingDependency(name, true)
		}
		q.inputs = append(q.inputs, in)
	}
	return nil
}

// Rewind repeats a memory table in place. A durable table is read once.
func (q *localCursorPages) Rewind(input int) bool {
	in := &q.inputs[input]
	in.next = 0
	return in.mem != nil
}

// ReadPage reads one page of a join input. A durable scan cannot pause, so
// it delivers its whole table.
func (q *localCursorPages) ReadPage(input, rows int, page *query.PageSink) (bool, error) {
	if err := q.ctx.Err(); err != nil {
		return false, err
	}
	in := &q.inputs[input]
	if in.disk != nil {
		q.disk, q.page = in.disk, page
		defer func() { q.disk, q.page = nil, nil }()
		return false, q.scan()
	}
	m := in.mem
	count := len(m.order)
	if m.columns != nil {
		count = m.count
	}
	for ; in.next < count && page.Rows() < rows && page.Bytes() < cursorPageBytes; in.next++ {
		if m.columns != nil {
			q.doc = m.columns.appendDocument(q.doc[:0], in.next, m.first)
		} else if m.order[in.next].page == 0 {
			continue
		}
		doc := q.doc
		if m.columns == nil {
			doc = m.value(m.order[in.next])
		}
		if err := page.Append(doc); err != nil {
			return false, err
		}
	}
	return in.next < count, nil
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
		vrt := d.snapshot.TypedTupleSchema()
		var vrtBuf []byte
		err := d.snapshot.RangeRaw(func(k, v []byte) error {
			if partial && !d.Keep(k) {
				return q.ctx.Err()
			}
			if change, ok := d.writes.get(byteview.String(k)); ok {
				if change.remove {
					return q.ctx.Err()
				}
				v = change.document()
			} else if vrt != nil && durable.IsTypedTuple(v) {
				var derr error
				vrtBuf, derr = durable.AppendVRT1AsCanonicalJSON(vrtBuf[:0], vrt, v)
				if derr != nil {
					return derr
				}
				v = vrtBuf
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

// add pushes one row of the scan.
func (q *localCursorPages) add(doc []byte) error {
	if q.page != nil {
		if err := q.ctx.Err(); err != nil {
			return err
		}
		return q.page.Append(doc)
	}
	rows, size, err := q.driver.Append(doc)
	if err != nil || rows < cursorPageRows && size < cursorPageBytes {
		return err
	}
	if err := q.flush(false); err != nil {
		return err
	}
	if q.driver.Done() {
		return errEndCursorPages
	}
	return nil
}

func (q *localCursorPages) flush(last bool) error {
	if err := q.ctx.Err(); err != nil {
		return err
	}
	c, err := q.driver.Fold(last)
	if err != nil {
		return err
	}
	return q.emit(c)
}

func (q *localCursorPages) emit(c query.Cursor) error {
	q.Cursor = c
	for q.Next() {
		if q.sink != nil {
			if err := q.sink.consume(&q.Cursor); err != nil {
				return err
			}
		} else if err := q.portal.appendRow(q, q.limit, q.metadata); err != nil {
			return err
		}
	}
	return nil
}
