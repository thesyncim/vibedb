package driver

import (
	"fmt"

	"github.com/thesyncim/vibejson/x/byteview"
)

// maxSavepointFrames bounds nested SAVEPOINT marks in one transaction. The
// constant is part of the supported surface; exceeding it returns
// ErrTooManySavepoints with nothing changed.
const maxSavepointFrames = 64

type savepointTableMark struct {
	orderLen    int
	stagedBytes int
	// undo records the first post-mark overwrite of each key that already
	// existed in the overlay at the mark. Keys appended after the mark are
	// discarded by truncating order; they need no undo entry. ROLLBACK TO does
	// not lower high-water admission accounting.
	undo map[string]txMutation
	// images holds the documents of undo.
	images []byte
}

// reset readies a mark for reuse, keeping small buffers.
func (m *savepointTableMark) reset(orderLen, stagedBytes int) {
	kept := savepointTableMark{orderLen: orderLen, stagedBytes: stagedBytes}
	if len(m.undo) <= 1024 {
		clear(m.undo)
		kept.undo = m.undo
	}
	if cap(m.images) <= maxRetainedAccessBytes {
		kept.images = m.images[:0]
	}
	*m = kept
}

// Cache marks only for a shallow, narrow transaction. Nested savepoints
// own their own marks so releasing a child cannot change parent undo data.
type txMarkScratch struct {
	tables map[string]*savepointTableMark
	marks  [4]savepointTableMark
}

func (f *savepointFrame) markTable(name string, orderLen, stagedBytes int) {
	var mark *savepointTableMark
	if f.scratch != nil && len(f.tables) < len(f.scratch.marks) {
		mark = &f.scratch.marks[len(f.tables)]
	} else {
		mark = new(savepointTableMark)
	}
	mark.reset(orderLen, stagedBytes)
	f.tables[name] = mark
}

type savepointFrame struct {
	portalMark uint64
	scratch    *txMarkScratch
	name       string
	tables     map[string]*savepointTableMark
	rowLockLen int
	ddlBackup  *txSavepointDDLBackup
}

func (t *tx) savepoint(name string) error {
	if t.done {
		return fmt.Errorf("vibedb: transaction is finished")
	}
	if name == "" {
		return fmt.Errorf("vibedb: SAVEPOINT requires a name")
	}
	// A duplicate appends another frame. Reverse lookup makes it shadow the
	// earlier homonym until RELEASE removes the newer frame.
	if len(t.savepoints) >= maxSavepointFrames {
		return fmt.Errorf(
			"%w: at most %d SAVEPOINT marks per transaction",
			ErrTooManySavepoints, maxSavepointFrames,
		)
	}
	if t.ddl != nil {
		if err := t.ddlSavepointBackupAllowed(); err != nil {
			return err
		}
	}
	t.pushMark(name)
	if t.ddl != nil {
		t.savepoints[len(t.savepoints)-1].ddlBackup = t.captureDDLSavepoint()
	}
	if t.conn != nil && t.conn.temps != nil {
		_ = t.conn.temps.savepoint(name)
	}
	return nil
}

// pushMark records the current state of every table's writes. The innermost
// marks reuse one of the transaction's spare frames.
func (t *tx) pushMark(name string) {
	frame := savepointFrame{
		name:       name,
		rowLockLen: len(t.rowLocks),
	}
	if t.conn != nil {
		frame.portalMark = t.conn.portals.Mark()
	}
	if depth := len(t.savepoints); depth < len(t.markSpare) && len(t.tables) <= 4 && t.ddl == nil {
		if t.markSpare[depth] == nil {
			t.markSpare[depth] = &txMarkScratch{tables: make(map[string]*savepointTableMark)}
		}
		frame.scratch = t.markSpare[depth]
		frame.tables = frame.scratch.tables
		clear(frame.tables)
	} else {
		frame.tables = make(map[string]*savepointTableMark, len(t.tables))
	}
	for tableName, state := range t.tables {
		frame.markTable(tableName, state.writes.count(), state.stagedBytes)
	}
	t.savepoints = append(t.savepoints, frame)
}

// attachTableToSavepoints extends every live mark when Read Committed first
// materializes a dependency after the mark was created. The state is empty at
// installation, so zero is the exact pre-statement overlay watermark for every
// frame. A later ROLLBACK TO therefore removes writes to lazily touched tables
// just as it does for tables materialized before SAVEPOINT.
func (t *tx) attachTableToSavepoints(state *txTable) {
	if state == nil || len(t.savepoints) == 0 {
		return
	}
	for i := range t.savepoints {
		frame := &t.savepoints[i]
		if frame.tables == nil {
			frame.tables = make(map[string]*savepointTableMark)
		}
		if frame.tables[state.name] != nil {
			continue
		}
		frame.markTable(state.name, 0, 0)
	}
}

func (t *tx) releaseSavepoint(name string) error {
	if t.done {
		return fmt.Errorf("vibedb: transaction is finished")
	}
	index, found := t.savepointIndex(name)
	if !found {
		return fmt.Errorf("%w: %q", ErrSavepointNotFound, name)
	}
	clear(t.savepoints[index:])
	t.savepoints = t.savepoints[:index]
	if t.conn != nil && t.conn.temps != nil {
		_ = t.conn.temps.releaseSavepoint(name)
	}
	return nil
}

func (t *tx) rollbackToSavepoint(name string) error {
	if t.done {
		return fmt.Errorf("vibedb: transaction is finished")
	}
	index, found := t.savepointIndex(name)
	if !found {
		return fmt.Errorf("%w: %q", ErrSavepointNotFound, name)
	}
	if frame := t.savepoints[index]; frame.ddlBackup != nil {
		t.releaseSince(&frame)
		t.restoreDDLSavepoint(frame.ddlBackup)
		// Keep the named mark; discard every mark established after it.
		clear(t.savepoints[index+1:])
		t.savepoints = t.savepoints[:index+1]
		// Rebuild table marks and refresh the DDL backup so repeated ROLLBACK TO
		// to the same savepoint starts from a fresh copy of the restored state.
		restored := &t.savepoints[index]
		restored.scratch = nil
		restored.tables = make(map[string]*savepointTableMark, len(t.tables))
		for tableName, state := range t.tables {
			restored.tables[tableName] = &savepointTableMark{
				orderLen:    state.writes.count(),
				stagedBytes: state.stagedBytes,
				undo:        make(map[string]txMutation),
			}
		}
		restored.ddlBackup = t.captureDDLSavepoint()
		if t.conn != nil && t.conn.temps != nil {
			_ = t.conn.temps.rollbackToSavepoint(name)
		}
		return nil
	}
	if err := t.restoreMark(index); err != nil {
		return err
	}
	if t.conn != nil && t.conn.temps != nil {
		_ = t.conn.temps.rollbackToSavepoint(name)
	}
	return nil
}

// releaseSince closes the portals and drops the row locks taken since frame.
func (t *tx) releaseSince(frame *savepointFrame) {
	if t.conn == nil {
		return
	}
	t.conn.portals.RollbackTo(frame.portalMark)
	if t.conn.db != nil && frame.rowLockLen < len(t.rowLocks) {
		t.conn.db.rowLocks.releaseFrom(t, frame.rowLockLen)
	}
}

// restoreMark undoes every write made since the mark at index and keeps that
// mark.
func (t *tx) restoreMark(index int) error {
	frame := t.savepoints[index]
	t.releaseSince(&frame)
	for tableName, mark := range frame.tables {
		state := t.tables[tableName]
		if state == nil {
			continue
		}
		if err := restoreSavepointTable(state, mark); err != nil {
			return err
		}
	}
	// Keep the named mark; discard every mark established after it.
	clear(t.savepoints[index+1:])
	t.savepoints = t.savepoints[:index+1]
	// Re-seed empty undo logs so subsequent mutations after ROLLBACK TO are
	// captured against the restored mark.
	for tableName, mark := range frame.tables {
		orderLen, stagedBytes := mark.orderLen, mark.stagedBytes
		if state := t.tables[tableName]; state != nil {
			orderLen, stagedBytes = state.writes.count(), state.stagedBytes
		}
		mark.reset(orderLen, stagedBytes)
	}
	return nil
}

func (t *tx) savepointIndex(name string) (int, bool) {
	for i := len(t.savepoints) - 1; i >= 0; i-- {
		if t.savepoints[i].name == name {
			return i, true
		}
	}
	return -1, false
}

// recordSavepointOverwrite captures the prior pending entry for every live
// mark that has not yet observed this key. Only overwrites of keys already in
// the overlay need undo; keys appended after a mark are removed by truncating
// order on ROLLBACK TO.
func (t *tx) recordSavepointOverwrite(state *txTable, key string, at int, entry *txMutation) {
	if len(t.savepoints) == 0 || state == nil || entry == nil {
		return
	}
	for i := range t.savepoints {
		mark := t.savepoints[i].tables[state.name]
		if mark == nil {
			continue
		}
		if mark.undo == nil {
			mark.undo = make(map[string]txMutation)
		}
		if _, seen := mark.undo[key]; seen {
			continue
		}
		// The caller's key can point into reusable statement scratch.
		var owned string
		if state.writes.spill == nil {
			owned = byteview.String(state.writes.keyBytes(at))
		} else {
			owned = state.ownMutationKey(key)
		}
		previous := *entry
		start := len(mark.images)
		mark.images = append(mark.images, entry.document()...)
		previous.bytes = mark.images[start:len(mark.images):len(mark.images)]
		mark.undo[owned] = previous
	}
}

func restoreSavepointTable(state *txTable, mark *savepointTableMark) error {
	if state == nil || mark == nil {
		return nil
	}
	if err := state.writes.truncate(mark.orderLen); err != nil {
		return err
	}
	for key, previous := range mark.undo {
		if spill := state.writes.spill; spill != nil {
			current, exists := spill.get(key)
			if !exists {
				continue
			}
			state.writes.delta += rowDelta(previous) - rowDelta(current)
			if err := spill.restore(key, previous); err != nil {
				return err
			}
			continue
		}
		entry, exists := state.writes.entry(key)
		if !exists {
			continue
		}
		entry.existed = previous.existed
		entry.conflictRevision = previous.conflictRevision
		state.setMutationDocument(entry, previous.document(), previous.remove)
	}
	state.stagedBytes = mark.stagedBytes
	// High-water admission fields are intentionally left alone: ROLLBACK TO
	// does not lower high-water accounting.
	return nil
}

func cloneTxMutation(src *txMutation) *txMutation {
	if src == nil {
		return nil
	}
	dst := &txMutation{
		remove: src.remove, existed: src.existed,
		conflictRevision: src.conflictRevision,
	}
	if len(src.document()) != 0 {
		dst.bytes = append([]byte(nil), src.document()...)
	}
	return dst
}
