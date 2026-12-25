package durable

import (
	"sync"
	"sync/atomic"
)

// rowChangeLog holds, in RAM and in publication order, every row a table
// changed since the log began. A columnar copy of the table takes the rows it
// has not seen yet and patches only those, whatever the storage did with them
// in the meantime: folds, splits and checkpoints move rows but change none.
//
// The writer appends a change before it publishes its generation, so a reader
// that sees a generation finds all of its changes here. The log never guesses:
// a publication it was told nothing about breaks it for good, and the reader
// then builds a new copy.
type rowChangeLog struct {
	// last is the generation of the newest change, 0 when there is none.
	last   atomic.Uint64
	broken atomic.Bool

	mu     sync.Mutex
	chunks [][]rowChange
	spare  []rowChange
	arena  []byte
	rows   int
	limit  int
}

// rowChange is one row's new value, or its removal when value is nil. Key and
// value share one arena that nothing overwrites.
type rowChange struct {
	generation uint64
	key        []byte
	value      []byte
}

const (
	rowChangeChunkRows  = 1024
	rowChangeArenaBytes = 64 << 10
	// rowChangeMinLimit rows may wait before the log gives up, however small
	// the table is.
	rowChangeMinLimit = 4096
)

// rowChangeLimit is the most changed rows worth patching into a copy of a
// table. Past a quarter of the table a new copy costs no more per row.
func rowChangeLimit(tableRows int) int {
	return max(rowChangeMinLimit, tableRows/4)
}

func newRowChangeLog(tableRows int) *rowChangeLog {
	return &rowChangeLog{limit: rowChangeLimit(tableRows)}
}

func (l *rowChangeLog) breakOff() {
	l.broken.Store(true)
	l.mu.Lock()
	l.chunks, l.spare, l.arena = nil, nil, nil
	l.mu.Unlock()
}

// appendLocked copies one change. The caller holds l.mu.
func (l *rowChangeLog) appendLocked(generation uint64, key, value []byte) {
	if l.broken.Load() {
		return
	}
	if l.rows >= l.limit {
		l.broken.Store(true)
		l.chunks, l.spare, l.arena = nil, nil, nil
		return
	}
	need := len(key) + len(value)
	if cap(l.arena)-len(l.arena) < need {
		l.arena = make([]byte, 0, max(need, rowChangeArenaBytes))
	}
	at := len(l.arena)
	l.arena = append(append(l.arena, key...), value...)
	change := rowChange{generation: generation, key: l.arena[at : at+len(key) : at+len(key)]}
	if value != nil {
		change.value = l.arena[at+len(key) : at+need : at+need]
	}
	n := len(l.chunks)
	if n == 0 || len(l.chunks[n-1]) == cap(l.chunks[n-1]) {
		chunk := l.spare
		l.spare = nil
		if chunk == nil {
			chunk = make([]rowChange, 0, rowChangeChunkRows)
		}
		l.chunks = append(l.chunks, chunk)
		n++
	}
	l.chunks[n-1] = append(l.chunks[n-1], change)
	l.rows++
}

// take removes and returns every waiting change.
func (l *rowChangeLog) take() [][]rowChange {
	l.mu.Lock()
	chunks := l.chunks
	l.chunks, l.rows = nil, 0
	l.mu.Unlock()
	return chunks
}

// giveBack returns a consumed chunk for the writer's next one.
func (l *rowChangeLog) giveBack(chunk []rowChange) {
	clear(chunk)
	l.mu.Lock()
	if l.spare == nil && !l.broken.Load() {
		l.spare = chunk[:0]
	}
	l.mu.Unlock()
}

// logRowChange records one row the writer is about to publish at generation.
func (c *Table) logRowChange(deleting bool, generation uint64, key, value []byte) {
	log := c.rowChanges.Load()
	if log == nil {
		return
	}
	if deleting {
		value = nil
	}
	log.mu.Lock()
	log.appendLocked(generation, key, value)
	log.mu.Unlock()
	log.last.Store(generation)
	if log.broken.Load() {
		c.dropRowChanges(log)
	}
}

// dropRowChanges ends a log that no longer describes c, and with it the copy
// that follows it.
func (c *Table) dropRowChanges(log *rowChangeLog) {
	c.rowChanges.CompareAndSwap(log, nil)
	log.breakOff()
	if idx := c.attachedVRS1.Load(); idx != nil && idx.builder != nil && idx.builder.log == log {
		c.attachedVRS1.CompareAndSwap(idx, nil)
	}
}

// logBatchRowChanges is logRowChange for the staged batch.
func (c *Table) logBatchRowChanges(generation uint64) {
	log := c.rowChanges.Load()
	if log == nil {
		return
	}
	log.mu.Lock()
	for i := range c.batchPrimaryMutations {
		mutation := &c.batchPrimaryMutations[i]
		value := mutation.value
		if mutation.remove {
			value = nil
		}
		log.appendLocked(generation, mutation.key, value)
	}
	log.mu.Unlock()
	log.last.Store(generation)
	if log.broken.Load() {
		c.dropRowChanges(log)
	}
}

// declareSameRows says that the generation published next holds the same rows
// as the one before it.
func (c *Table) declareSameRows(generation uint64) {
	if c.rowChanges.Load() != nil {
		c.sameRowsGeneration.Store(generation)
	}
}

// checkRowChanges runs at every publication. A generation that neither logged
// a change nor declared its rows unchanged came from a path the log does not
// know, so the log can no longer describe the table.
func (c *Table) checkRowChanges(generation uint64) {
	log := c.rowChanges.Load()
	if log == nil || log.last.Load() == generation || c.sameRowsGeneration.Load() == generation {
		return
	}
	c.dropRowChanges(log)
}

// startRowChangesLocked begins a log at the current rows and retires the
// previous one. The caller holds the writer.
func (c *Table) startRowChangesLocked() *rowChangeLog {
	log := newRowChangeLog(int(c.Len()))
	if old := c.rowChanges.Swap(log); old != nil {
		old.breakOff()
	}
	return log
}
