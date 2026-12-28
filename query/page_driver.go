package query

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/store"
)

// PageSource reads the stored inputs of one statement. An input is a FROM
// position, or an arm of a UNION ALL.
type PageSource interface {
	// ReadPage appends about rows documents of input to sink and reports
	// whether the input may hold more. A source that cannot pause its scan
	// appends the whole input at once.
	ReadPage(input, rows int, sink *PageSink) (more bool, err error)
	// Rewind moves input back to its first row. It reports false when the
	// input can be read only once; a join then keeps the rows it repeats.
	Rewind(input int) bool
}

// PageSink receives the documents of one page. Append borrows a document
// only for the call.
type PageSink struct {
	segment *store.Segment
	batch   *store.ScanBatch
	log     *pageLog
	hash    *hashJoin
	rows    int
	bytes   int64
}

// Append adds one document to the page.
func (s *PageSink) Append(doc []byte) error {
	s.rows++
	var err error
	var n int64
	switch {
	case s.segment != nil:
		n = int64(len(doc))
		_, err = s.segment.Append(doc)
	case s.log != nil:
		n = int64(len(doc))
		err = s.log.append(doc, s.rows)
	case s.batch != nil:
		// Count the structural tape too, so wide rows end a page early.
		n, err = s.batch.Append(doc)
	default:
		n = int64(len(doc))
		err = s.hash.append(doc, s.rows)
	}
	s.bytes += n
	return err
}

// Rows and Bytes size the page so far.
func (s *PageSink) Rows() int    { return s.rows }
func (s *PageSink) Bytes() int64 { return s.bytes }

// PageLimits sets the page sizes of a PageDriver.
type PageLimits struct {
	Input  int   // rows read per page
	Output int   // rows returned per page by a sort, a grouping or a window
	Retain int64 // largest page, in bytes, whose buffers survive Close
}

type pageMode uint8

const (
	pageScan pageMode = iota
	pageUnion
	pageOrder
	pageGroup
	pageWindow
	pageJoinMode
	pageHashMode
)

// PageDriver runs one statement over input pages and returns its rows a page
// at a time. It holds the only loop that feeds the paged operators. Consumers
// pull with Step or Next, or push a scan that cannot pause with Append and
// Fold. It retains the current page and the operator's bounded state, never
// the input or the result.
//
// The caller decides whether a statement can be paged. The statement, Exec
// and arguments must stay fixed between Open and Close.
type PageDriver struct {
	segment store.Segment
	groups  AggregatePages
	pageRun
}

// pageRun is the state of one execution, cleared as a unit.
type pageRun struct {
	statement *Statement
	exec      *Exec
	args      []any
	limits    PageLimits
	sink      PageSink
	window    PageWindow
	budget    PageBudget
	order     *OrderedPages
	windows   *WindowPages
	join      *pageJoin
	hash      *hashJoin
	arm       int
	mode      pageMode
	ended     bool // the current input has no more rows
	bound     bool // the statement ran on this input, even if it was empty
	done      bool
	oversized bool
}

// Close checks the byte cap and clears borrowed views in ResetForReuse.
// A failed cleanup must reach the caller before a sort can be pooled.
var orderPagePool = memlife.NewPool[OrderedPages](nil, nil)

// Open binds one execution. Close is required on every path, also after Open
// or a later call failed.
func (d *PageDriver) Open(s *Statement, e *Exec, args []any, limits PageLimits) error {
	if s == nil || s.tree == nil || e == nil || d.statement != nil || limits.Input <= 0 || limits.Output <= 0 {
		return errors.New("query: invalid page driver")
	}
	d.statement, d.exec, d.args, d.limits = s, e, args, limits
	t := s.tree
	var err error
	switch {
	case t.Set != nil:
		d.mode = pageUnion
	case s.canHashJoin() && !hashJoinDisabled:
		d.mode = pageHashMode
		d.hash = hashJoinPool.Get()
	case len(t.From) > 1:
		d.mode = pageJoinMode
		d.join = pageJoinPool.Get()
	case s.CanPageWindow():
		d.mode = pageWindow
		if d.windows, err = s.OpenWindowPages(e, args); err == nil {
			d.done = d.windows.Done()
		}
	case s.CanPageAggregate():
		d.mode = pageGroup
		d.groups.EnableGroupSpill()
	case len(t.OrderBy) != 0:
		d.mode = pageOrder
		d.order = orderPagePool.Get()
	default:
		d.window, err = s.BindPageWindow(args)
	}
	return err
}

// Resize changes the rows read and returned per page.
func (d *PageDriver) Resize(rows int) { d.limits.Input, d.limits.Output = rows, rows }

// Next returns the next page of rows, reading as many input pages as that
// takes. The cursor expires at the next call.
func (d *PageDriver) Next(src PageSource) (Cursor, bool, error) {
	for {
		c, ok, err := d.Step(src)
		if err != nil || !ok || c.res != nil {
			return c, ok, err
		}
	}
}

// Step reads at most one page of a single input, or returns one page of
// output. An empty cursor with ok means that the statement has more to do.
func (d *PageDriver) Step(src PageSource) (Cursor, bool, error) {
	if d.statement == nil {
		return Cursor{}, false, errors.New("query: page driver is not open")
	}
	if d.done {
		return Cursor{}, false, nil
	}
	if d.mode == pageJoinMode || d.mode == pageHashMode {
		var c Cursor
		var ok bool
		var err error
		if d.hash != nil {
			c, ok, err = d.hash.next(d, src)
		} else {
			c, ok, err = d.join.next(d, src)
		}
		d.done = err == nil && !ok
		return c, ok, err
	}
	if d.ended {
		return d.drain()
	}
	d.beginPage()
	more := false
	if size := d.window.PageSize(d.limits.Input); size > 0 {
		var err error
		if more, err = src.ReadPage(d.arm, size, &d.sink); err != nil {
			return Cursor{}, false, err
		}
	}
	c, err := d.fold(!more)
	return c, err == nil, err
}

// The previous page stays until the next one starts: its cursor may borrow
// the documents.
func (d *PageDriver) beginPage() {
	if d.sink.segment == nil {
		d.segment.Reset()
		d.sink.segment = &d.segment
	}
}

// Append pushes one document of a single-input statement and returns the
// size of the page so far. Call Fold when the page is large enough.
func (d *PageDriver) Append(doc []byte) (rows int, bytes int64, err error) {
	d.beginPage()
	err = d.sink.Append(doc)
	return d.sink.rows, d.sink.bytes, err
}

// Fold evaluates the pushed page and returns its rows, if it has any. last
// marks the end of the input; the remaining output then comes from Step with
// a nil source. After Done the scan can stop.
func (d *PageDriver) Fold(last bool) (Cursor, error) {
	if d.done {
		return Cursor{}, nil
	}
	d.beginPage()
	return d.fold(last)
}

// Done reports that no further input or call can produce a row.
func (d *PageDriver) Done() bool { return d.done }

// fold evaluates the current page. An empty input still runs once, so that
// its parameters bind and an aggregate answers.
func (d *PageDriver) fold(last bool) (c Cursor, err error) {
	rows := d.sink.rows
	d.ended = last
	d.oversized = d.oversized || d.sink.bytes > d.limits.Retain
	d.sink = PageSink{}
	s, e := d.statement, d.exec
	drains := d.mode == pageOrder || d.mode == pageGroup || d.mode == pageWindow && d.windows.Ordered()
	if rows != 0 || last && !d.bound {
		d.bound = true
		switch d.mode {
		case pageOrder:
			err = d.order.Add(s, e, &d.segment, d.args)
		case pageGroup:
			err = d.groups.Add(s, e, &d.segment, d.args)
		case pageWindow:
			if err = d.windows.Add(&d.segment, d.args); err == nil && !drains {
				// Window functions keep the number of rows, so this
				// takes the whole page.
				c, _, err = d.windows.Next(e, max(rows, 1))
				d.done = d.windows.Done()
			}
		case pageUnion:
			c, err = s.RunUnionPage(d.arm, e, FromSegment(&d.segment), d.args)
		default:
			if c, err = s.RunInto(e, FromSegment(&d.segment), d.args); err == nil {
				err = d.budget.Admit(&e.Result)
				d.window.Apply(&c)
				d.done = d.window.PageSize(1) == 0
			}
		}
		if err != nil {
			return Cursor{}, err
		}
	}
	if !last || drains {
		return c, nil
	}
	if d.mode == pageUnion && d.arm+1 < len(s.setSQL().descriptor.leaves) {
		d.arm++
		d.ended, d.bound = false, false
		return c, nil
	}
	d.done = true
	return c, nil
}

// drain returns the next output page of an operator whose input has ended.
func (d *PageDriver) drain() (c Cursor, ok bool, err error) {
	switch d.mode {
	case pageOrder:
		c, ok, err = d.order.Next(d.exec, d.limits.Output)
	case pageGroup:
		c, ok, err = d.groups.Next(d.statement, d.exec, &d.segment, d.args, d.limits.Output)
	default:
		c, ok, err = d.windows.Next(d.exec, d.limits.Output)
	}
	d.done = err == nil && !ok
	return c, ok, err
}

// Oversized reports that a page exceeded the retained size, so the caller
// should drop its own page buffers too.
func (d *PageDriver) Oversized() bool {
	if d.join != nil {
		for i := range d.join.inputs {
			d.oversized = d.oversized || d.join.inputs[i].large
		}
	}
	return d.oversized || d.hash != nil && d.hash.large
}

// Close releases operator state and scratch files. The driver can be opened
// again; it keeps bounded buffers and no reference to the statement, its
// arguments or its rows.
func (d *PageDriver) Close() error {
	var err error
	if d.windows != nil {
		err = d.windows.Close()
	}
	if d.order != nil {
		if err = d.order.ResetForReuse(64 << 10); err == nil {
			orderPagePool.Put(d.order)
		}
	}
	if d.mode == pageGroup {
		err = d.groups.Close()
	}
	if d.join != nil {
		err = d.join.close(d)
	}
	if d.hash != nil {
		err = d.hash.close(d.statement)
	}
	if d.oversized {
		d.segment = store.Segment{}
	} else {
		d.segment.Reset()
	}
	d.pageRun = pageRun{}
	return err
}
