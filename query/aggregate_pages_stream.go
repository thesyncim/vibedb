package query

import (
	"container/heap"
	"encoding/binary"
	"errors"
	"io"

	"github.com/thesyncim/vibedb/store"
)

// EnableGroupSpill selects bounded GROUP BY execution. Call before Add,
// read with Next instead of Finish, and always call Close.
func (a *AggregatePages) EnableGroupSpill() { a.stream = true }

type groupPageStream struct {
	manager spillManager
	runs    []spillRun
	levels  []uint8
	first   uint64
	target  int64
	heap    *groupHeap
	at      int
	budget  PageBudget
}

func releasePageGroup(b *aggregateBudget, g fileGroup) {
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

// At most fanIn-1 runs live at each level, just as in OrderedPages.
func (r *groupPageStream) flush(g *pageGroups, b *heapWorkBudget) error {
	if len(g.groups) == 0 {
		return nil
	}
	if r.manager.batch[r.manager.phase] == nil {
		if err := r.beginBatch(); err != nil {
			return err
		}
	}
	run, err := r.manager.writeGroups(g.groups)
	if err != nil {
		return err
	}
	for _, group := range g.groups {
		releasePageGroup(r.manager.budget, group)
	}
	clear(g.groups)
	g.groups = g.groups[:0]
	if b != nil {
		b.rollback(b.checkpoint() - g.bytes)
	}
	g.bytes = 0
	clear(g.arena.heads)
	clear(g.arena.accs)
	g.arena.rewind()
	g.index.reset()
	for level := uint8(0); ; level++ {
		r.runs = append(r.runs, run)
		r.levels = append(r.levels, level)
		i := len(r.runs) - maxSpillFanIn
		if i < 0 || r.levels[i] != level {
			return nil
		}
		run, err = r.manager.mergeGroupRuns(r.runs[i:])
		if err != nil {
			return err
		}
		for _, old := range r.runs[i:] {
			if err = r.manager.remove(old); err != nil {
				return err
			}
		}
		clear(r.runs[i:])
		r.runs = r.runs[:i]
		r.levels = r.levels[:i]
	}
}

// A key-ordered merge resolves duplicates. Re-key the resulting groups by
// their first input ordinal for a second bounded sort, preserving the order
// used by the in-memory executor even when the cursor spills.
func (r *groupPageStream) start(g *pageGroups) error {
	if len(r.runs) == 0 {
		return nil
	}
	if err := r.flush(g, nil); err != nil {
		return err
	}
	runs, err := r.manager.reduceGroupRuns(r.runs)
	if err != nil {
		return err
	}
	// Readers use independent offsets. Return the flushed write window
	// before the ordinal sort starts so both passes can use one block.
	if b := r.manager.batch[0]; b != nil && b.file.window != nil {
		putPortalBlock(b.file.window)
		b.file.window = nil
		b.file.buf = nil
	}
	r.manager.phase = 1
	r.runs = nil
	r.levels = r.levels[:0]
	if err = r.manager.mergeGroups(runs, func(group fileGroup) error {
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], group.first)
		key, err := g.arena.takeString(buf[:])
		if err != nil {
			return err
		}
		if err = g.appendMerged(group, key, r.manager.columns); err != nil {
			return err
		}
		g.bytes = saturatedBytes(g.bytes, group.bytes)
		if g.bytes >= r.target || r.manager.budget.used.Load() >= r.manager.budget.limit/2 {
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
	if err = r.flush(g, nil); err != nil {
		return err
	}
	runs, err = r.manager.reduceGroupRuns(r.runs)
	if err != nil {
		return err
	}
	r.heap, err = openGroupHeap(runs, r.manager.budget, r.manager.columns, r.manager.groupScalars)
	return err
}

func (r *groupPageStream) page(g *pageGroups, n int) ([]fileGroup, error) {
	if r.heap == nil {
		end := r.at + min(n, len(g.groups)-r.at)
		groups := g.groups[r.at:end]
		r.at = end
		return groups, nil
	}
	for _, group := range g.groups {
		releasePageGroup(r.manager.budget, group)
	}
	clear(g.groups)
	g.groups = g.groups[:0]
	clear(g.arena.accs)
	clear(g.arena.heads)
	g.arena.rewind()
	var bytes int64
	for len(g.groups) < n && r.heap.Len() > 0 && bytes < r.target {
		c := heap.Pop(r.heap).(*groupCursor)
		if err := g.appendMerged(c.group, "", r.manager.columns); err != nil {
			c.close()
			return nil, err
		}
		c.borrow = true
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
	if err := e.Workspace.checkCanceled(); err != nil {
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
	groups, err := r.page(a.grouped, rows)
	if err != nil || len(groups) == 0 {
		return Cursor{}, false, err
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
	return s.cursor(&e.Result), true, nil
}

// appendMerged detaches one result from a reader whose frame and headers
// are overwritten on advance. Non-inline numeric accumulators transfer
// ownership, except extrema whose text may still point into the frame.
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
	detachAggregateExtremes(dst.accs, cols)
	g.groups = append(g.groups, dst)
	return nil
}
