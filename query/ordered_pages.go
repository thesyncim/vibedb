package query

import (
	"container/heap"
	"errors"
	"io"
	"slices"
	"sync/atomic"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

// CanPageOrder reports whether this projection can be globally ordered
// without retaining its input. Scalar and window stages need their own sort.
func (s *Statement) CanPageOrder() bool {
	if s == nil || s.tree == nil || s.nested != nil || s.extAgg != nil || s.distinctOn != nil || s.RequiresCatalog() {
		return false
	}
	t := s.tree
	if t.With != nil || t.Set != nil || t.Extensions != nil || t.Distinct || t.LockMode != sqlast.RowLockNone ||
		len(t.From) != 1 || t.From[0].Kind != sqlast.RelationTable || t.From[0].Query != nil || t.Correlation != nil ||
		len(t.Windows) != 0 || len(t.OrderBy) == 0 || len(t.GroupBy) != 0 || t.Having != nil {
		return false
	}
	for _, col := range t.Columns {
		if col.Path == nil || col.Agg != sqlast.AggNone || col.Scalar != nil || col.Window != nil {
			return false
		}
	}
	for _, term := range t.OrderBy {
		if term.Scalar != nil || term.Path == nil && term.Output == 0 {
			return false
		}
	}
	return true
}

// OrderedPages sorts independent pages of a path projection in a single
// global order. It retains the best offset+limit candidates when practical,
// spilling sorted runs and merging them lazily for larger windows. Close is
// required even if Add fails or the consumer stops before the last page.
type OrderedPages struct {
	statement     *Statement
	exec          *Exec
	p             *plan
	rows          []fileRow
	buf           []scalar
	arena, spare  fileArena
	ordinal       uint64
	bytes, target int64
	node          ownedNodeAccount
	manager       spillManager
	runs          []spillRun
	levels        []uint8
	merge         *rowHeap
	started       bool
	seekable      bool
	sortedRun     spillRun
	at, skip      int
	budget        PageBudget
	shared        bool
	carrier       *OrderedPages
}

// A single transferable set of arrays across all plans keeps a medium sort
// from growing its arrays on every execution without pinning them per plan.
// Only a sort that previously overflowed its private allowance tries to
// borrow the slot. Neither contention nor an empty slot blocks execution.
const sharedSortBytes = 512 << 10

var sharedSort atomic.Pointer[OrderedPages]

func (o *OrderedPages) borrowScratch() {
	if scratch := sharedSort.Swap(nil); scratch != nil {
		o.rows, o.buf = scratch.rows, scratch.buf
		o.arena, o.spare = scratch.arena, scratch.spare
		*scratch = OrderedPages{}
		o.carrier = scratch
	}
}

// Add consumes a borrowed page. Bind parameters, execution options and the
// statement must remain fixed through the last call to Next.
func (o *OrderedPages) Add(s *Statement, e *Exec, seg *store.Segment, args []any) error {
	if o.started || e == nil || seg == nil || s == nil || len(args) != s.params || o.statement != nil && (o.statement != s || o.exec != e) {
		return errors.New("query: invalid ordered page execution")
	}
	if o.statement == nil {
		if !s.CanPageOrder() {
			return errors.New("query: not a pageable sort")
		}
		if _, err := normalizeIntermediateBytes(e.Options); err != nil {
			return err
		}
		if err := s.bind(args); err != nil {
			return err
		}
		if o.shared {
			o.borrowScratch()
		}
		o.statement, o.exec = s, e
		o.skip = s.offset
		opts, err := normalizeFileOptions(e.Options)
		if err != nil {
			return err
		}
		o.target = min(opts.mergeBytes/2, 1<<20)
		if b := e.Options.IntermediateBytes; b > 0 {
			o.target = min(o.target, b)
		}
		o.manager = newSpillManager(opts.spillDir, nil, nil, 0, nil, opts.spillBytes, e.Options.Cancel)
		o.node.bind(e.Options.Memory)
	}
	e.Workspace.orderedPages = o
	defer func() { e.Workspace.orderedPages = nil }()
	return s.translateSQLPathComparisonError(s.q.RunInto(e, FromSegment(seg)))
}

// Capture keys before projection drops hidden ORDER BY columns. Ordinals
// break ties identically across input pages, in-memory runs and spill files.
func (o *OrderedPages) collect(p *plan, ctx *execCtx, selected []int) error {
	o.p = p
	o.buf = resize(o.buf, len(p.columns)+len(p.order))
	defer clear(o.buf)
	r := fileRow{values: o.buf[:len(p.columns)], order: o.buf[len(p.columns):]}
	for i, row := range selected {
		if err := cancellationCheckpoint(o.manager.cancel, i); err != nil {
			return err
		}
		for j, c := range p.columns {
			if c.value < 0 {
				r.values[j] = scalar{kind: kindNull}
			} else {
				r.values[j] = ctx.values[c.value][row]
			}
		}
		for j, c := range p.order {
			r.order[j] = ctx.values[c.value][row]
		}
		r.ordinal = o.ordinal
		o.ordinal++
		n := rowBytes(r)
		if len(o.rows) > 0 && o.bytes+n > o.target {
			if err := o.flush(); err != nil {
				return err
			}
		}
		if err := o.node.charge(o.bytes + n); err != nil {
			return err
		}
		owned, err := repackRow(&o.arena, r)
		if err != nil {
			return err
		}
		o.rows = append(o.rows, owned)
		o.bytes += n
	}
	if p.hasLimit && len(o.rows)/2 >= p.limit && len(o.rows) > p.limit {
		if err := o.trim(); err != nil {
			return err
		}
		o.bytes = 0
		for i, r := range o.rows {
			x, err := repackRow(&o.spare, r)
			if err != nil {
				return err
			}
			o.rows[i] = x
			o.bytes += rowBytes(x)
		}
		o.arena.rewind()
		o.arena, o.spare = o.spare, o.arena
	}
	return nil
}

func (o *OrderedPages) trim() error {
	if !o.p.hasLimit || len(o.rows) <= o.p.limit {
		return nil
	}
	top, err := topNFuncCancelable(o.rows, o.p.limit, o.manager.cancel, o.p.compareFileRows)
	if err != nil {
		return err
	}
	clear(o.rows[len(top):])
	o.rows = top
	return nil
}

func (o *OrderedPages) flush() error {
	if len(o.rows) == 0 {
		return nil
	}
	if err := o.trim(); err != nil {
		return err
	}
	run, err := o.manager.writeRows(o.p, o.rows)
	if err != nil {
		return err
	}
	// Treat runs like base-F digits. Every full level merges once into
	// the next level. This bounds metadata and directory entries without
	// repeatedly rewriting the oldest run for each incoming page.
	for level := uint8(0); ; level++ {
		o.runs = append(o.runs, run)
		o.levels = append(o.levels, level)
		start := len(o.runs) - maxSpillFanIn
		if start < 0 || o.levels[start] != level {
			break
		}
		run, err = o.manager.mergeRowRuns(o.p, o.runs[start:])
		if err != nil {
			return err
		}
		for _, old := range o.runs[start:] {
			if err := o.manager.remove(old); err != nil {
				return err
			}
		}
		clear(o.runs[start:])
		o.runs = o.runs[:start]
		o.levels = o.levels[:start]
	}
	clear(o.rows)
	o.rows = o.rows[:0]
	o.arena.rewind()
	o.bytes = 0
	return nil
}

// Next returns up to n rows. Its cursor expires at the next call.
func (o *OrderedPages) Next(e *Exec, n int) (Cursor, bool, error) {
	return o.next(e, n, 0)
}

// next exposes up to extra rows beyond the page to the window executor.
// Only the first n rows advance the reader. A merge keeps the overlapping
// tail so no run is ever rewound.
func (o *OrderedPages) next(e *Exec, n, extra int) (Cursor, bool, error) {
	if e == nil || e != o.exec || n <= 0 || n+extra < n {
		return Cursor{}, false, errors.New("query: invalid ordered page reader")
	}
	if err := cancellationError(o.manager.cancel); err != nil {
		return Cursor{}, false, err
	}
	if o.p == nil {
		return Cursor{}, false, nil
	}
	if !o.started {
		o.started = true
		if len(o.runs) == 0 {
			if err := o.trim(); err != nil {
				return Cursor{}, false, err
			}
			slices.SortFunc(o.rows, o.p.compareFileRows)
		} else {
			if err := o.flush(); err != nil {
				return Cursor{}, false, err
			}
			runs, err := o.manager.reduceRowRuns(o.p, o.runs)
			if err != nil {
				return Cursor{}, false, err
			}
			// A distant window offset needs its own sequential position.
			// Share a single sorted file instead of a heap per position.
			if o.seekable {
				if len(runs) > 1 {
					run, err := o.manager.mergeRowRuns(o.p, runs)
					if err != nil {
						return Cursor{}, false, err
					}
					for _, old := range runs {
						if err := o.manager.remove(old); err != nil {
							return Cursor{}, false, err
						}
					}
					runs = append(runs[:0], run)
				}
				o.sortedRun = runs[0]
			}
			o.merge, err = openRowHeap(o.p, runs)
			if err != nil {
				return Cursor{}, false, err
			}
		}
	}
	if o.p.hasLimit {
		n = min(n, o.p.limit-o.at)
	}
	if n <= 0 {
		return Cursor{}, false, nil
	}
	var page []fileRow
	if o.merge == nil {
		page = o.rows[o.at : o.at+min(n+extra, len(o.rows)-o.at)]
	} else {
		for o.merge.Len() > 0 && len(o.rows) < n+extra {
			c := heap.Pop(o.merge).(*rowCursor)
			o.rows = append(o.rows, c.row)
			if err := c.next(); err == nil {
				heap.Push(o.merge, c)
			} else {
				_ = c.file.Close()
				if !errors.Is(err, io.EOF) {
					return Cursor{}, false, err
				}
			}
		}
		page = o.rows
	}
	if len(page) == 0 {
		return Cursor{}, false, nil
	}
	consumed := min(n, len(page))
	o.at += consumed
	e.Result.beginResultBudget(e.Result.resultRowsLimit, e.Result.resultBytesLimit)
	var err error
	e.Result, err = o.p.fileRowResultInto(e.Result, page, e.Options.Cancel)
	if err != nil {
		return Cursor{}, false, err
	}
	if err = o.budget.Admit(&e.Result); err != nil {
		return Cursor{}, false, err
	}
	if o.merge != nil {
		remaining := copy(o.rows, o.rows[consumed:])
		clear(o.rows[remaining:])
		o.rows = o.rows[:remaining]
	}
	skip := min(o.skip, consumed)
	o.skip -= skip
	return Cursor{res: &e.Result, cur: -1, left: -1, skip: skip}, true, nil
}

// Close releases every spill reader and removes its runs.
func (o *OrderedPages) Close() error { return o.ResetForReuse(0) }

// ResetForReuse closes the sort and keeps at most maxBytes of owned arrays
// for the next execution. No references to the plan, source or spill files
// survive a successful reset. On cleanup failure, retry Close.
func (o *OrderedPages) ResetForReuse(maxBytes int64) error {
	if o.merge != nil {
		closeRowHeap(o.merge)
		o.merge = nil
	}
	_, err := o.manager.cleanup()
	if err != nil {
		return err
	}
	var next OrderedPages
	if maxBytes > 0 {
		n := readReuseAdd(readReuseStatementSliceBytes(o.rows), readReuseStatementSliceBytes(o.buf))
		for _, arena := range []*fileArena{&o.arena, &o.spare} {
			n = readReuseAdd(n, int64(cap(arena.bytes)))
			n = readReuseAdd(n, readReuseStatementSliceBytes(arena.heads))
		}
		share := n > maxBytes && n >= 64<<10 && n <= sharedSortBytes
		if n >= 0 && (n <= maxBytes || share) {
			next.rows = scrubReadReuseSlice(o.rows)
			next.buf = scrubReadReuseSlice(o.buf)
			// A rewind alone leaves scalar pointers into superseded byte
			// buffers, which would escape the capacity bound.
			next.arena.heads = scrubReadReuseSlice(o.arena.heads)
			next.arena.bytes = o.arena.bytes[:0]
			next.spare.heads = scrubReadReuseSlice(o.spare.heads)
			next.spare.bytes = o.spare.bytes[:0]
			if share {
				if sharedSort.Load() == nil {
					clear(next.arena.bytes[:cap(next.arena.bytes)])
					clear(next.spare.bytes[:cap(next.spare.bytes)])
					slot := o.carrier
					if slot == nil {
						slot = new(OrderedPages)
					}
					*slot = next
					sharedSort.CompareAndSwap(nil, slot)
				}
				next = OrderedPages{shared: true}
			}
		}
	}
	*o = next
	return nil
}
