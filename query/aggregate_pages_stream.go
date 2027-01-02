package query

import (
	"cmp"
	"container/heap"
	"encoding/binary"
	"errors"
	"io"
	"slices"

	"github.com/thesyncim/vibedb/store"
)

// EnableGroupSpill selects bounded GROUP BY execution. Call before Add,
// read with Next instead of Finish, and always call Close.
func (a *AggregatePages) EnableGroupSpill() { a.stream = true }

type groupPageStream struct {
	window  PageWindow
	order   *plan
	manager spillManager
	first   uint64
	target  int64
	heap    *groupHeap
	at      int
	budget  PageBudget
}

func (b *aggregateBudget) releasePageGroup(g fileGroup) {
	var released int64
	for i := range g.accs {
		l := g.accs[i].lease
		if l.epoch == b.epoch {
			released += l.reserved
		}
	}
	if released != 0 {
		b.used.Add(-released)
	}
}

func (r *groupPageStream) releaseCurrentGroups(g *pageGroups) {
	for _, group := range g.groups {
		r.manager.budget.releasePageGroup(group)
	}
	clear(g.groups)
	g.groups = g.groups[:0]
	clear(g.arena.heads)
	clear(g.arena.accs)
	g.arena.rewind()
}

func (g *pageGroups) encodeOrdinalKey(first uint64) (string, error) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], first)
	return g.arena.takeString(buf[:])
}

// At most fanIn-1 runs live at each level, just as in OrderedPages.
func (r *groupPageStream) flush(g *pageGroups, b *heapWorkBudget) error {
	fromSlab := g.slab.active() && len(g.slab.descs) > 0
	if fromSlab {
		g.materializeAll()
	}
	if len(g.groups) == 0 {
		return nil
	}
	if r.manager.batch[r.manager.phase] == nil {
		r.beginBatch()
	}
	if _, err := r.manager.writeGroups(g.groups); err != nil {
		return err
	}
	r.releaseCurrentGroups(g)
	clear(g.scratchScalars)
	g.scratchScalars = g.scratchScalars[:0]
	clear(g.scratchAccs)
	g.scratchAccs = g.scratchAccs[:0]
	if b != nil {
		b.rollback(b.checkpoint() - g.bytes)
	}
	g.bytes = 0
	g.index.reset()
	if fromSlab {
		g.slab.reset()
	}
	if batch := r.manager.batch[r.manager.phase]; batch.used == maxSpillFanIn {
		return batch.promote(&r.manager)
	}
	return nil
}

// A key-ordered merge resolves duplicates. Re-key the resulting groups by
// their unique first input ordinal before sorting by ORDER BY or input order,
// preserving the order
// used by the in-memory executor even when the cursor spills.
func (r *groupPageStream) start(g *pageGroups) error {
	if r.manager.batch[0] == nil {
		if g.slab.active() {
			n := len(g.slab.descs)
			if r.order != nil && n > 1 {
				if cap(g.slab.order) < n {
					g.slab.order = make([]uint32, n)
				} else {
					g.slab.order = g.slab.order[:n]
				}
				for i := range n {
					g.slab.order[i] = uint32(i)
				}
				sc := g.slab.scalarCount
				if cap(g.sortBufA) < sc {
					g.sortBufA = make([]scalar, sc)
				} else {
					g.sortBufA = g.sortBufA[:sc]
				}
				if cap(g.sortBufB) < sc {
					g.sortBufB = make([]scalar, sc)
				} else {
					g.sortBufB = g.sortBufB[:sc]
				}
				slices.SortFunc(g.slab.order, func(ai, bi uint32) int {
					g.slab.decodeScalarsInto(int(ai), g.sortBufA)
					g.slab.decodeScalarsInto(int(bi), g.sortBufB)
					return r.order.compareFileGroups(
						fileGroup{scalars: g.sortBufA, first: g.slab.descs[ai].first},
						fileGroup{scalars: g.sortBufB, first: g.slab.descs[bi].first},
					)
				})
			} else {
				g.slab.order = g.slab.order[:0]
			}
			return nil
		}
		if r.order != nil {
			slices.SortFunc(g.groups, r.order.compareFileGroups)
		}
		return nil
	}
	if err := r.flush(g, nil); err != nil {
		return err
	}
	runs, err := r.finalRuns()
	if err != nil {
		return err
	}
	r.manager.phase = 1
	spilledPhase1 := false

	if err = r.manager.mergeGroups(runs, func(group fileGroup) error {
		var key string
		if spilledPhase1 {
			if key, err = g.encodeOrdinalKey(group.first); err != nil {
				return err
			}
		}
		if err = g.appendMerged(group, key, r.manager.columns); err != nil {
			return err
		}
		g.bytes = saturatedBytes(g.bytes, group.bytes)
		if g.bytes >= r.target || len(r.manager.columns) != 0 && r.manager.budget.used.Load() >= r.manager.budget.limit/2 {
			if !spilledPhase1 {
				spilledPhase1 = true
				for i := range g.groups {
					if g.groups[i].key, err = g.encodeOrdinalKey(g.groups[i].first); err != nil {
						return err
					}
				}
			}
			return r.flush(g, nil)
		}
		return nil
	}); err != nil {
		return err
	}
	for _, old := range runs {
		if err = r.manager.remove(old); err != nil {
			return err
		}
	}
	if !spilledPhase1 {
		g.slab.reset()
		if r.order != nil {
			slices.SortFunc(g.groups, r.order.compareFileGroups)
		} else {
			slices.SortFunc(g.groups, func(a, b fileGroup) int {
				return cmp.Compare(a.first, b.first)
			})
		}
		return nil
	}
	if err = r.flush(g, nil); err != nil {
		return err
	}
	runs, err = r.finalRuns()
	if err != nil {
		return err
	}
	r.heap, err = openGroupHeap(runs, r.manager.budget, r.manager.columns, r.manager.groupScalars)
	return err
}

func (r *groupPageStream) page(g *pageGroups, n int) ([]fileGroup, error) {
	if r.heap == nil {
		if g.slab.active() {
			end := r.at + min(n, len(g.slab.descs)-r.at)
			g.materializeRange(r.at, end, len(g.slab.order) > 0)
			r.at = end
			return g.groups, nil
		}
		end := r.at + min(n, len(g.groups)-r.at)
		groups := g.groups[r.at:end]
		r.at = end
		return groups, nil
	}
	r.releaseCurrentGroups(g)
	var bytes int64
	for len(g.groups) < n && r.heap.Len() > 0 && bytes < r.target {
		c := heap.Pop(r.heap).(*groupCursor)
		if err := g.appendMerged(c.group, "", r.manager.columns); err != nil {
			c.close()
			return nil, err
		}

		bytes = saturatedBytes(bytes, c.group.bytes)
		if err := c.next(); err == nil {
			heap.Push(r.heap, c)
		} else {
			c.close()
			if !errors.Is(err, io.EOF) {
				return nil, err
			}
		}
	}
	return g.groups, nil
}

// Next returns up to rows groups. HAVING may filter every row in a page.
// The returned cursor expires on the next call. The boolean is false on EOF.
func (a *AggregatePages) Next(s *Statement, e *Exec, seg *store.Segment, args []any, rows int) (Cursor, bool, error) {
	if !a.stream || rows <= 0 || seg == nil || s == nil || e == nil {
		return Cursor{}, false, errors.New("query: invalid group page reader")
	}
	if a.accs == nil {
		seg.Reset()
		if err := a.Add(s, e, seg, args); err != nil {
			return Cursor{}, false, err
		}
	}
	if a.statement != s || a.exec != e {
		return Cursor{}, false, errors.New("query: changed aggregate plan")
	}
	// Computed DISTINCT borrows the current group page. Invalidate those
	// views before advancing the reader, including on cancellation and EOF.
	if s.distinctOn != nil {
		e.Result.abortResult()
	}
	if err := e.Options.Cancel.err(); err != nil {
		return Cursor{}, false, err
	}
	r := a.reader
	if r == nil {
		if a.finish {
			return Cursor{}, false, nil
		}
		c, err := a.Finish(s, e, seg, args)
		return c, err == nil, err
	}
	if !a.finish {
		a.finish = true
		if err := r.start(a.grouped); err != nil {
			return Cursor{}, false, err
		}
		e.Stats.SpillRuns = r.manager.runs
		e.Stats.SpilledBytes = r.manager.size
	}
	if r.window.PageSize(rows) == 0 {
		return Cursor{}, false, nil
	}
	groups, err := r.page(a.grouped, r.window.PageSize(rows))
	if err != nil || len(groups) == 0 {
		return Cursor{}, false, err
	}
	n := min(r.window.skip, len(groups))
	r.window.skip -= n
	groups = groups[n:]
	if r.window.bounded {
		r.window.left -= len(groups)
	}
	if len(groups) == 0 {
		return Cursor{}, true, nil
	}
	if s.distinctOn != nil {
		c, err := s.outputDistinctPage(e, groups)
		if err == nil {
			err = r.budget.Admit(&e.Result)
		}
		if err != nil {
			e.Result.abortResult()
			return Cursor{}, false, err
		}
		return c, true, nil
	}
	p, err := s.q.compiled()
	if err != nil {
		return Cursor{}, false, err
	}
	e.Workspace.aggregateOut = e.Workspace.aggregateOut[:0]
	e.Result.beginResultBudget(e.Result.resultRowsLimit, e.Result.resultBytesLimit)
	e.Result, err = p.fileGroupResultInto(e.Result, groups, &e.Workspace)
	if err == nil {
		err = r.budget.Admit(&e.Result)
	}
	if err != nil {
		e.Result.abortResult()
		return Cursor{}, false, err
	}
	if s.tree.DistinctGrouped {
		c, err := NewResultCursor(&e.Result)
		return c, err == nil, err
	}
	return s.cursor(&e.Result), true, nil
}

// appendMerged detaches one result from a reader whose frame and headers
// are overwritten on advance. Non-inline accumulators, extrema included,
// own their bytes and transfer with the copy.
func (g *pageGroups) appendMerged(src fileGroup, key string, cols []planColumn) error {
	dst := src
	dst.key = key
	var err error
	dst.scalars, err = g.arena.takeHeads(len(src.scalars))
	if err != nil {
		return err
	}
	for i, s := range src.scalars {
		b, err := g.arena.takeBytes(max(1, scalarOwnBytes(s)))
		if err != nil {
			return err
		}
		_, dst.scalars[i] = ownScalarInto(b, s)
	}
	dst.accs, err = g.arena.takeAccs(len(src.accs))
	if err != nil {
		return err
	}
	copy(dst.accs, src.accs)
	g.groups = append(g.groups, dst)
	return nil
}
