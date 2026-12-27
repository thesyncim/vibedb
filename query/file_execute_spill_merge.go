package query

import (
	"container/heap"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/thesyncim/vibejson/x/byteview"
)

type rowCursor struct {
	file *os.File
	fr   spillFrameReader
	row  fileRow
	p    *plan
}

func openRowCursor(p *plan, run spillRun) (*rowCursor, error) {
	f, err := os.Open(run.path)
	if err != nil {
		return nil, err
	}
	fr, err := openSpillFrameReader(f, spillRowsMagic)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	c := &rowCursor{
		file: f,
		fr:   fr,
		p:    p,
	}
	if err := c.next(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return c, nil
}

// A materialized result owns its frames and scalar headers. Carve them
// from bounded chunks so a single wide row cannot resize the next chunk.
type spillResultStorage struct {
	frames []byte
	heads  []scalar
	accs   []aggAcc
}

// Keep only the selected result, independently of the input frame. An
// overflow accumulator owns its number and its extremum.
func (s *spillResultStorage) ownGroup(g fileGroup, columns []planColumn) fileGroup {
	key := takeSpillSpan(&s.frames, len(g.key), 16<<10)
	copy(key, g.key)
	g.key = byteview.String(key)
	heads := takeSpillSpan(&s.heads, len(g.scalars), 256)
	for i, v := range g.scalars {
		buf := takeSpillSpan(&s.frames, scalarOwnBytes(v), 16<<10)
		_, heads[i] = ownScalarInto(buf[:0], v)
	}
	g.scalars = heads
	accs := takeSpillSpan(&s.accs, len(g.accs), 256)
	copy(accs, g.accs)
	g.accs = accs
	return g
}

func takeSpillSpan[T any](tail *[]T, n, size int) []T {
	if len(*tail) < n {
		if n > size {
			return make([]T, n)
		}
		*tail = make([]T, size)
	}
	out := (*tail)[:n:n]
	*tail = (*tail)[n:]
	return out
}

func (c *rowCursor) next() error { return c.advance(false) }

func (c *rowCursor) advance(borrow bool) error {
	frame, err := c.fr.readFrame()
	if err != nil {
		return spillDecodeError(err)
	}
	cols, order := len(c.p.columns), len(c.p.order)
	if borrow {
		// The merge consumed the previous frame before advancing.
		c.row, err = decodeSpillRowInto(frame, c.row.values[:cols+order], cols, order)
	} else {
		c.row, err = decodeSpillRow(frame, cols, order)
	}
	return err
}

func spillDecodeError(err error) error {
	if errors.Is(err, io.EOF) {
		return err
	}
	return fmt.Errorf("%w: %v", ErrSpillCorrupt, err)
}

type rowHeap struct {
	p     *plan
	items []*rowCursor
}

func (h rowHeap) Len() int           { return len(h.items) }
func (h rowHeap) Less(i, j int) bool { return h.p.compareFileRows(h.items[i].row, h.items[j].row) < 0 }
func (h rowHeap) Swap(i, j int)      { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *rowHeap) Push(x any)        { h.items = append(h.items, x.(*rowCursor)) }
func (h *rowHeap) Pop() any {
	n := len(h.items) - 1
	x := h.items[n]
	h.items = h.items[:n]
	return x
}

func openRowHeap(p *plan, runs []spillRun) (*rowHeap, error) {
	h := &rowHeap{p: p}
	for _, run := range runs {
		c, err := openRowCursor(p, run)
		if errors.Is(err, io.EOF) {
			continue
		}
		if err != nil {
			closeRowHeap(h)
			return nil, err
		}
		heap.Push(h, c)
	}
	return h, nil
}

func closeRowHeap(h *rowHeap) {
	for _, c := range h.items {
		_ = c.file.Close()
	}
}

func (s *spillManager) mergeRowRuns(p *plan, runs []spillRun) (spillRun, error) {
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	h, err := openRowHeap(p, runs)
	if err != nil {
		return spillRun{}, err
	}
	defer closeRowHeap(h)
	f, err := s.create("vibejson-query-rowmerge-*")
	if err != nil {
		return spillRun{}, err
	}
	w := s.runWriter(f, 64<<10)
	if _, err := w.Write(spillRowsMagic[:]); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	at := 0
	for h.Len() != 0 {
		if err := cancellationCheckpoint(s.cancel, at); err != nil {
			_ = f.Close()
			return spillRun{}, err
		}
		at++
		c := heap.Pop(h).(*rowCursor)
		// The row was validated on input. Forward its original encoding.
		_, err := w.Write(c.fr.hdr[:])
		if err == nil {
			_, err = w.Write(c.fr.buf)
		}
		if err != nil {
			_ = c.file.Close()
			_ = f.Close()
			return spillRun{}, err
		}
		if err := c.advance(true); err == nil {
			heap.Push(h, c)
		} else if errors.Is(err, io.EOF) {
			_ = c.file.Close()
		} else {
			_ = c.file.Close()
			_ = f.Close()
			return spillRun{}, err
		}
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	return s.finish(f)
}

func (s *spillManager) reduceRowRuns(p *plan, runs []spillRun) ([]spillRun, error) {
	return s.reduceRuns(runs, func(batch []spillRun) (spillRun, error) { return s.mergeRowRuns(p, batch) })
}

// Own each projected cell before advancing the input. The row count
// comes from the source batches, never from untrusted spill bytes.
func (s *spillManager) readMergedRows(p *plan, result *Result, runs []spillRun, count int) error {
	if err := cancellationError(s.cancel); err != nil {
		return err
	}
	n := count
	if p.hasLimit {
		n = min(n, p.limit)
	}
	if err := prepareResult(result, p, n); err != nil {
		return err
	}
	h, err := openRowHeap(p, runs)
	if err != nil {
		return err
	}
	defer closeRowHeap(h)
	for i := 0; i < n; i++ {
		if err := cancellationCheckpoint(s.cancel, i); err != nil {
			return err
		}
		if h.Len() == 0 {
			return ErrSpillCorrupt
		}
		c := h.items[0]
		if err := result.fillFileRow(i, c.row); err != nil {
			return err
		}
		if i+1 == n && n < count {
			return nil
		}
		if err := c.advance(true); err == nil {
			heap.Fix(h, 0)
		} else if errors.Is(err, io.EOF) {
			heap.Pop(h)
			_ = c.file.Close()
		} else {
			return err
		}
	}
	if n == count && h.Len() != 0 {
		return ErrSpillCorrupt
	}
	return nil
}

type groupCursor struct {
	file         *os.File
	fr           spillFrameReader
	group        fileGroup
	budget       *aggregateBudget
	columns      []planColumn
	groupScalars int
}

func (c *groupCursor) close() {
	if c.file != nil {
		_ = c.file.Close()
	}
}

func openGroupCursor(
	run spillRun,
	budget *aggregateBudget,
	columns []planColumn,
	groupScalars int,
) (*groupCursor, error) {
	if run.section != nil {
		return run.section.open(budget, columns, groupScalars)
	}
	f, err := os.Open(run.path)
	if err != nil {
		return nil, err
	}
	fr, err := openSpillFrameReader(f, spillGroupsMagic)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	c := &groupCursor{
		file: f, fr: fr,
		budget: budget, columns: columns, groupScalars: groupScalars,
	}
	if err := c.next(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return c, nil
}

func (c *groupCursor) next() error {
	frame, err := c.fr.readFrame()
	if err != nil {
		return spillDecodeError(err)
	}
	c.group, err = decodeSpillGroupInto(frame, c.budget, c.columns, c.groupScalars, c.group)
	return err
}

type groupHeap struct {
	items []*groupCursor
	order *plan
}

func (h groupHeap) Len() int { return len(h.items) }
func (h groupHeap) Less(i, j int) bool {
	if h.order != nil {
		return h.order.compareFileGroups(h.items[i].group, h.items[j].group) < 0
	}
	return h.items[i].group.key < h.items[j].group.key
}
func (h groupHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *groupHeap) Push(x any)   { h.items = append(h.items, x.(*groupCursor)) }
func (h *groupHeap) Pop() any {
	n := len(h.items) - 1
	x := h.items[n]
	h.items = h.items[:n]
	return x
}

func openGroupHeap(
	runs []spillRun,
	budget *aggregateBudget,
	columns []planColumn,
	groupScalars int,
) (*groupHeap, error) {
	var h *groupHeap
	if len(runs) > 0 && runs[0].section != nil {
		b := runs[0].section.batch
		h = &b.heap
		h.items = b.heads[:0]
	} else {
		h = &groupHeap{}
	}
	for _, run := range runs {
		c, err := openGroupCursor(run, budget, columns, groupScalars)
		if errors.Is(err, io.EOF) {
			continue
		}
		if err != nil {
			closeGroupHeap(h)
			return nil, err
		}
		heap.Push(h, c)
	}
	return h, nil
}

func closeGroupHeap(h *groupHeap) {
	for _, c := range h.items {
		c.close()
	}
}

// mergeGroups lends each group to emit until the callback returns.
// Synchronous writers and page builders consume or copy the group there.
func (s *spillManager) mergeGroups(runs []spillRun, emit func(fileGroup) error) error {
	if err := cancellationError(s.cancel); err != nil {
		return err
	}
	h, err := openGroupHeap(
		runs, s.budget, s.columns, s.groupScalars,
	)
	if err != nil {
		return err
	}
	defer closeGroupHeap(h)
	var current fileGroup
	var carry []byte
	if len(runs) > 0 && runs[0].section != nil {
		b := runs[0].section.batch
		current, carry = b.spare, b.carry
		defer func() { b.spare, b.carry = current, carry }()
	}
	have := false
	at := 0
	for h.Len() != 0 {
		if err := cancellationCheckpoint(s.cancel, at); err != nil {
			return err
		}
		at++
		c := heap.Pop(h).(*groupCursor)
		g := c.group
		if !have || current.key != g.key {
			if have {
				if err := emit(current); err != nil {
					c.close()
					return err
				}
			}
			// Keep the incoming frame alive while advancing its reader.
			// Recycle only storage the previous consumer has released.
			c.group = current
			carry, c.fr.buf = c.fr.buf, carry
			current = g
			have = true
		} else {
			if err := mergeAggs(current.accs, g.accs, s.columns, s.budget); err != nil {
				c.close()
				return err
			}
			if s.budget != nil {
				releasePageGroup(s.budget, g)
			}
			if g.first < current.first {
				current.first = g.first
			}
		}

		if err := c.next(); err == nil {
			heap.Push(h, c)
		} else if errors.Is(err, io.EOF) {
			c.close()
		} else {
			c.close()
			return err
		}
	}
	if have {
		return emit(current)
	}
	return nil
}

func (s *spillManager) mergeGroupRuns(runs []spillRun) (spillRun, error) {
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	f, err := s.create("vibejson-query-groupmerge-*")
	if err != nil {
		return spillRun{}, err
	}
	w := s.runWriter(f, 16<<10)
	if _, err := w.Write(spillGroupsMagic[:]); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	buf := make([]byte, 4, 4096)
	var numScratch []byte
	err = s.mergeGroups(runs, func(g fileGroup) error {
		buf = appendSpillGroup(buf[:4], g, &numScratch)
		if s.budget != nil {
			releasePageGroup(s.budget, g)
		}
		return writeSpillFrame(w, buf)
	})
	if err == nil {
		err = w.Flush()
	}
	if err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	return s.finish(f)
}

func (s *spillManager) reduceGroupRuns(runs []spillRun) ([]spillRun, error) {
	return s.reduceRuns(runs, s.mergeGroupRuns)
}

// reduceRuns consumes runs. Each output replaces an already consumed input
// so later batches remain intact. A singleton needs no rewrite or extra quota.
func (s *spillManager) reduceRuns(runs []spillRun, merge func([]spillRun) (spillRun, error)) ([]spillRun, error) {
	for len(runs) > maxSpillFanIn {
		next := runs[:0]
		for start := 0; start < len(runs); start += maxSpillFanIn {
			if err := cancellationError(s.cancel); err != nil {
				return nil, err
			}
			batch := runs[start:min(start+maxSpillFanIn, len(runs))]
			if len(batch) == 1 {
				next = append(next, batch[0])
				break
			}
			merged, err := merge(batch)
			if err != nil {
				return nil, err
			}
			for _, run := range batch {
				if err := s.remove(run); err != nil {
					return nil, err
				}
			}
			next = append(next, merged)
		}
		clear(runs[len(next):])
		runs = next
	}
	return runs, nil
}

type resultGroupHeap struct {
	p      *plan
	groups []fileGroup
}

func (h resultGroupHeap) Len() int { return len(h.groups) }
func (h resultGroupHeap) Less(i, j int) bool {
	// The worst retained group is the root, so a better candidate can replace
	// it in O(log LIMIT) while the merged key stream is read once.
	return h.p.compareResultGroups(h.groups[i], h.groups[j]) > 0
}
func (h resultGroupHeap) Swap(i, j int) { h.groups[i], h.groups[j] = h.groups[j], h.groups[i] }
func (h *resultGroupHeap) Push(value any) {
	h.groups = append(h.groups, value.(fileGroup))
}
func (h *resultGroupHeap) Pop() any {
	last := len(h.groups) - 1
	value := h.groups[last]
	h.groups[last] = fileGroup{}
	h.groups = h.groups[:last]
	return value
}

func retainedGroupBytes(group fileGroup) int64 {
	return max(group.bytes, 64)
}

func saturatedBytes(a, b int64) int64 {
	if a < 0 || b < 0 || a > int64(^uint64(0)>>1)-b {
		return int64(^uint64(0) >> 1)
	}
	return a + b
}

func (s *spillManager) readMergedGroups(
	p *plan,
	result *Result,
	groups []fileGroup,
	runs []spillRun,
	memoryBytes int64,
) ([]fileGroup, error) {
	if err := cancellationError(s.cancel); err != nil {
		return groups, err
	}
	h := resultGroupHeap{p: p, groups: groups}
	// Merged groups are the immediate representation of the final output, not
	// an independent hash/sort workspace: fileGroupResultInto consumes them
	// directly into Result. Let that frontier use the finite result allowance
	// in addition to work memory. This preserves work_mem-style semantics for
	// results larger than MemoryBytes while keeping hostile executions bounded.
	// When ResultBytes is explicitly disabled, the frontier remains strictly
	// capped by MemoryBytes.
	frontierBytes := memoryBytes
	if result.resultBytesLimit >= 0 {
		frontierBytes = saturatedBytes(frontierBytes, result.resultBytesLimit)
	}

	keep := -1
	if p.hasLimit {
		keep = p.limit
	}
	hardRows := -1
	if result.resultRowsLimit >= 0 &&
		(!p.hasLimit || p.limit > result.resultRowsLimit) {
		hardRows = result.resultRowsLimit
		if keep < 0 || hardRows < keep {
			keep = hardRows
		}
	}
	if keep >= 0 {
		heap.Init(&h)
	}

	total := 0
	var retained int64
	var storage spillResultStorage
	err := s.mergeGroups(runs, func(group fileGroup) error {
		if cancelErr := cancellationCheckpoint(s.cancel, total); cancelErr != nil {
			return cancelErr
		}
		total++
		if hardRows >= 0 && total > hardRows {
			return &ResultBudgetError{
				Rows: total, RowLimit: result.resultRowsLimit,
			}
		}
		if keep == 0 {
			if s.budget != nil {
				releasePageGroup(s.budget, group)
			}
			return nil
		}

		groupBytes := retainedGroupBytes(group)
		switch {
		case keep < 0 || len(h.groups) < keep:
			next := saturatedBytes(retained, groupBytes)
			if next > frontierBytes {
				return &WorkBudgetError{
					Resource: "merged group frontier",
					Bytes:    next,
					Limit:    frontierBytes,
				}
			}
			retained = next
			h.groups = append(h.groups, storage.ownGroup(group, s.columns))
			if keep >= 0 {
				heap.Fix(&h, len(h.groups)-1)
			}
		case p.compareResultGroups(group, h.groups[0]) < 0:
			next := retained - retainedGroupBytes(h.groups[0])
			next = saturatedBytes(next, groupBytes)
			if next > frontierBytes {
				return &WorkBudgetError{
					Resource: "merged group frontier",
					Bytes:    next,
					Limit:    frontierBytes,
				}
			}
			retained = next
			if s.budget != nil {
				releasePageGroup(s.budget, h.groups[0])
			}
			h.groups[0] = storage.ownGroup(group, s.columns)
			heap.Fix(&h, 0)
		default:
			if s.budget != nil {
				releasePageGroup(s.budget, group)
			}
		}
		return nil
	})
	return h.groups, err
}
