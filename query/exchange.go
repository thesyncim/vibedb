package query

import (
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// ExchangeOrderKey names one sort-key column of a distributed exchange stream
// or merge result and its direction. Null placement matches the local executor,
// including explicit NULLS FIRST/LAST overrides.
type ExchangeOrderKey struct {
	Column int
	Desc   bool
	Nulls  sqlast.WindowNullOrder
}

// NullsFirst reports whether NULL sorts before non-NULL values: by default
// first in DESC and last in ASC, matching PostgreSQL.
func (k ExchangeOrderKey) NullsFirst() bool {
	if k.Nulls == sqlast.WindowNullsDefault {
		return k.Desc
	}
	return k.Nulls == sqlast.WindowNullsFirst
}

// CompareOrderedCells returns the sign of a - b under one sort key.
func CompareOrderedCells(a, b *Cell, order ExchangeOrderKey) int {
	aNull, bNull := a.IsNull(), b.IsNull()
	if aNull || bNull {
		if aNull == bNull {
			return 0
		}
		if aNull == order.NullsFirst() {
			return -1
		}
		return 1
	}
	cmp := CompareCells(a, b)
	if order.Desc {
		return -cmp
	}
	return cmp
}

// ExchangeWindow returns the [from, to) slice bounds for OFFSET and LIMIT within
// a total of rows rows. Negative inputs are clamped to 0.
func ExchangeWindow(rows, offset, limit int, hasLimit bool) (from, to int) {
	if rows <= 0 {
		return 0, 0
	}
	if offset < 0 {
		offset = 0
	}
	if limit < 0 {
		limit = 0
	}
	from = min(offset, rows)
	if hasLimit && limit < rows-from {
		return from, from + limit
	}
	return from, rows
}

// ExchangeRun tracks the current cursor position within one ordered columnar run.
type ExchangeRun struct {
	Cols [][]Cell
	Pos  int
	Len  int
	ID   int
}

// ExchangeMerger is a reusable k-way columnar merge heap. It stores flat run
// indices in the heap and pre-indexes sort-key columns per run to avoid
// pointer chasing and per-step allocations.
type ExchangeMerger struct {
	order   []ExchangeOrderKey
	runs    []ExchangeRun
	heap    []int // indices into runs
	keyCols [][]Cell
	keyBase []int // offset into keyCols per run: run*numKeys + keyIdx
	numKeys int
	colsBuf [][]Cell
	picks   []ExchangePick
}

// ExchangePick identifies one merged output row by run index and row offset.
type ExchangePick struct {
	Run int
	Row int
}

// Reset clears the merger for a new k-way merge while keeping backing arrays.
func (m *ExchangeMerger) Reset(order []ExchangeOrderKey, numRuns int) {
	m.order = order
	m.numKeys = len(order)
	m.runs = m.runs[:0]
	m.heap = m.heap[:0]
	m.keyCols = m.keyCols[:0]
	m.keyBase = m.keyBase[:0]
	m.picks = m.picks[:0]
	if numRuns > 0 {
		if cap(m.runs) < numRuns {
			m.runs = make([]ExchangeRun, 0, numRuns)
		}
		if cap(m.heap) < numRuns {
			m.heap = make([]int, 0, numRuns)
		}
		if cap(m.keyBase) < numRuns {
			m.keyBase = make([]int, 0, numRuns)
		}
		needKeys := numRuns * m.numKeys
		if cap(m.keyCols) < needKeys {
			m.keyCols = make([][]Cell, 0, needKeys)
		}
	}
}

// AddRun registers an ordered columnar run. Empty runs are ignored for the heap
// unless needed by MergeWindow callers indexing by run position.
func (m *ExchangeMerger) AddRun(id int, cols [][]Cell, rowCount int) {
	runIdx := len(m.runs)
	m.runs = append(m.runs, ExchangeRun{Cols: cols, Pos: 0, Len: rowCount, ID: id})
	base := len(m.keyCols)
	m.keyBase = append(m.keyBase, base)
	for _, key := range m.order {
		if rowCount > 0 && key.Column >= 0 && key.Column < len(cols) {
			m.keyCols = append(m.keyCols, cols[key.Column])
		} else {
			m.keyCols = append(m.keyCols, nil)
		}
	}
	if rowCount > 0 {
		m.heap = append(m.heap, runIdx)
	}
}

// BuildHeap establishes the min-heap invariant across all non-empty runs.
func (m *ExchangeMerger) BuildHeap() {
	for i := len(m.heap)/2 - 1; i >= 0; i-- {
		m.siftDown(i)
	}
}

// Len reports how many active (non-exhausted) runs remain in the heap.
func (m *ExchangeMerger) Len() int { return len(m.heap) }

// Peek returns the next merged row's (runID, runPos, rowIdx) without advancing.
func (m *ExchangeMerger) Peek() (runID, row int, ok bool) {
	if len(m.heap) == 0 {
		return 0, 0, false
	}
	r := &m.runs[m.heap[0]]
	return r.ID, r.Pos, true
}

// PeekRun returns the current head run pointer (valid until the next mutation).
func (m *ExchangeMerger) PeekRun() *ExchangeRun {
	if len(m.heap) == 0 {
		return nil
	}
	return &m.runs[m.heap[0]]
}

// AdvanceTop advances the head run by one row and restores the heap. It returns
// true if the head run still has rows remaining, or false if it was removed.
func (m *ExchangeMerger) AdvanceTop() bool {
	if len(m.heap) == 0 {
		return false
	}
	r := &m.runs[m.heap[0]]
	r.Pos++
	if r.Pos < r.Len {
		if len(m.heap) > 1 {
			m.siftDown(0)
		}
		return true
	}
	last := len(m.heap) - 1
	m.heap[0] = m.heap[last]
	m.heap = m.heap[:last]
	if len(m.heap) > 1 {
		m.siftDown(0)
	}
	return false
}

// ReplaceTop replaces the current head run's backing page (for streaming cursor
// refill) and restores the heap. When rowCount == 0 the run is popped.
func (m *ExchangeMerger) ReplaceTop(cols [][]Cell, rowCount int) {
	if len(m.heap) == 0 {
		return
	}
	runIdx := m.heap[0]
	r := &m.runs[runIdx]
	r.Cols = cols
	r.Pos = 0
	r.Len = rowCount
	if rowCount == 0 {
		last := len(m.heap) - 1
		m.heap[0] = m.heap[last]
		m.heap = m.heap[:last]
		if len(m.heap) > 1 {
			m.siftDown(0)
		}
		return
	}
	base := m.keyBase[runIdx]
	for k, key := range m.order {
		if key.Column >= 0 && key.Column < len(cols) {
			m.keyCols[base+k] = cols[key.Column]
		} else {
			m.keyCols[base+k] = nil
		}
	}
	if len(m.heap) > 1 {
		m.siftDown(0)
	}
}

// MergePicks merges runs into m.picks for global row window [from, to) and
// returns the slice. Backing storage is reused across calls.
func (m *ExchangeMerger) MergePicks(from, to int) []ExchangePick {
	m.BuildHeap()
	want := to - from
	if want <= 0 || len(m.heap) == 0 {
		m.picks = m.picks[:0]
		return m.picks
	}
	if cap(m.picks) < want {
		m.picks = make([]ExchangePick, 0, want)
	} else {
		m.picks = m.picks[:0]
	}
	for at := 0; at < to && len(m.heap) > 0; at++ {
		if len(m.heap) == 1 {
			topIdx := m.heap[0]
			r := &m.runs[topIdx]
			take := min(to-at, r.Len-r.Pos)
			if at < from {
				skip := min(from-at, take)
				r.Pos += skip
				at += skip
				take -= skip
			}
			pos := r.Pos
			for range take {
				m.picks = append(m.picks, ExchangePick{Run: topIdx, Row: pos})
				pos++
			}
			r.Pos = pos
			if r.Pos == r.Len {
				m.heap = m.heap[:0]
			}
			break
		}
		topIdx := m.heap[0]
		r := &m.runs[topIdx]
		if at >= from {
			m.picks = append(m.picks, ExchangePick{Run: topIdx, Row: r.Pos})
		}
		r.Pos++
		if r.Pos == r.Len {
			last := len(m.heap) - 1
			m.heap[0] = m.heap[last]
			m.heap = m.heap[:last]
		}
		if len(m.heap) > 1 {
			m.siftDown(0)
		}
	}
	return m.picks
}

// MaterializeColumn appends cells for column col across picks into dst[:0],
// reusing backing storage when dst has sufficient capacity.
func (m *ExchangeMerger) MaterializeColumn(dst []Cell, col int, picks []ExchangePick) []Cell {
	if cap(dst) < len(picks) {
		dst = make([]Cell, len(picks))
	} else {
		dst = dst[:len(picks)]
	}
	if len(picks) == 0 {
		return dst
	}
	if cap(m.colsBuf) < len(m.runs) {
		m.colsBuf = make([][]Cell, len(m.runs))
	} else {
		m.colsBuf = m.colsBuf[:len(m.runs)]
	}
	for i := range m.runs {
		if m.runs[i].Len > 0 && col >= 0 && col < len(m.runs[i].Cols) {
			m.colsBuf[i] = m.runs[i].Cols[col]
		} else {
			m.colsBuf[i] = nil
		}
	}
	for i, p := range picks {
		dst[i] = m.colsBuf[p.Run][p.Row]
	}
	return dst
}

func (m *ExchangeMerger) runLess(aIdx, bIdx int) bool {
	ra, rb := &m.runs[aIdx], &m.runs[bIdx]
	if m.numKeys == 1 {
		c := CompareOrderedCells(&m.keyCols[aIdx][ra.Pos], &m.keyCols[bIdx][rb.Pos], m.order[0])
		if c != 0 {
			return c < 0
		}
		return ra.ID < rb.ID
	}
	baseA, baseB := m.keyBase[aIdx], m.keyBase[bIdx]
	pa, pb := ra.Pos, rb.Pos
	for k := range m.order {
		c := CompareOrderedCells(&m.keyCols[baseA+k][pa], &m.keyCols[baseB+k][pb], m.order[k])
		if c != 0 {
			return c < 0
		}
	}
	return ra.ID < rb.ID
}

func (m *ExchangeMerger) siftDown(i int) {
	n := len(m.heap)
	moving := m.heap[i]
	for {
		left := 2*i + 1
		if left >= n {
			break
		}
		best := left
		if right := left + 1; right < n && m.runLess(m.heap[right], m.heap[left]) {
			best = right
		}
		if !m.runLess(m.heap[best], moving) {
			break
		}
		m.heap[i] = m.heap[best]
		i = best
	}
	m.heap[i] = moving
}

// ExchangeSortScratch owns reusable buffers for ExchangeTopKPositions.
type ExchangeSortScratch struct {
	keys      [][]Cell
	positions []int
}

// ExchangeTopKPositions returns the first count row positions out of rowCount
// rows ordered by order, preserving input order on ties. It retains at most
// count positions in a max-heap while scanning and reuses scratch buffers.
func ExchangeTopKPositions(
	cols [][]Cell,
	rowCount, count int,
	order []ExchangeOrderKey,
	scratch *ExchangeSortScratch,
) []int {
	if count <= 0 || rowCount <= 0 {
		return nil
	}
	if count > rowCount {
		count = rowCount
	}
	var keys [][]Cell
	var out []int
	if scratch != nil {
		if cap(scratch.keys) < len(order) {
			scratch.keys = make([][]Cell, len(order))
		}
		keys = scratch.keys[:len(order)]
		if cap(scratch.positions) < count {
			scratch.positions = make([]int, count)
		}
		out = scratch.positions[:count]
	} else {
		keys = make([][]Cell, len(order))
		out = make([]int, count)
	}
	for i, key := range order {
		if key.Column >= 0 && key.Column < len(cols) {
			keys[i] = cols[key.Column]
		} else {
			keys[i] = nil
		}
	}
	for i := range out {
		out[i] = i
	}
	if len(order) == 0 {
		return out
	}
	var cmp func(a, b int) int
	if len(order) == 1 {
		key0 := order[0]
		cells0 := keys[0]
		cmp = func(a, b int) int {
			if c := CompareOrderedCells(&cells0[a], &cells0[b], key0); c != 0 {
				return c
			}
			if a < b {
				return -1
			}
			if a > b {
				return 1
			}
			return 0
		}
	} else {
		cmp = func(a, b int) int {
			for i, cells := range keys {
				if c := CompareOrderedCells(&cells[a], &cells[b], order[i]); c != 0 {
					return c
				}
			}
			if a < b {
				return -1
			}
			if a > b {
				return 1
			}
			return 0
		}
	}
	if count < rowCount {
		for i := count/2 - 1; i >= 0; i-- {
			exchangeMaxSiftDown(out, i, cmp)
		}
		for row := count; row < rowCount; row++ {
			if cmp(row, out[0]) < 0 {
				out[0] = row
				exchangeMaxSiftDown(out, 0, cmp)
			}
		}
	}
	slices.SortFunc(out, cmp)
	return out
}

func exchangeMaxSiftDown(heap []int, i int, cmp func(a, b int) int) {
	moving := heap[i]
	n := len(heap)
	for {
		worst := 2*i + 1
		if worst >= n {
			break
		}
		if right := worst + 1; right < n && cmp(heap[right], heap[worst]) > 0 {
			worst = right
		}
		if cmp(heap[worst], moving) <= 0 {
			break
		}
		heap[i] = heap[worst]
		i = worst
	}
	heap[i] = moving
}
