package driver

import (
	"fmt"

	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

// maxSavepointFrames bounds nested SAVEPOINT marks in one transaction. The
// constant is part of the supported surface; exceeding it returns
// ErrTooManySavepoints with nothing changed.
const maxSavepointFrames = 64

// savepointTableIndexThreshold switches savepointFrame table lookup from a
// linear scan over the contiguous value slice to a lazy byte-keyed index.
const savepointTableIndexThreshold = 8

type savepointTableMark struct {
	orderLen    int
	stagedBytes int
	lenDelta    int64
	// undo records the first post-mark overwrite of each key that already
	// existed in the overlay at the mark. Keys appended after the mark are
	// discarded by truncating order; they need no undo entry. ROLLBACK TO does
	// not lower high-water admission accounting.
	undo *bytemap.Table[txMutation]
	// images holds the documents of undo.
	images []byte
}

// reset readies a mark for reuse, keeping small buffers.
func (m *savepointTableMark) reset(orderLen, stagedBytes int) {
	kept := savepointTableMark{orderLen: orderLen, stagedBytes: stagedBytes}
	if m.undo != nil && m.undo.Len() <= 1024 && m.undo.SlotCount() <= 2048 {
		m.undo.Reset()
		kept.undo = m.undo
	}
	if cap(m.images) <= maxRetainedAccessBytes {
		kept.images = m.images[:0]
	}
	*m = kept
}

type savepointTableEntry struct {
	name string
	mark savepointTableMark
}

// Cache marks only for a shallow, narrow transaction. Nested savepoints
// own their own marks so releasing a child cannot change parent undo data.
type txMarkScratch struct {
	entries [4]savepointTableEntry
}

func (f *savepointFrame) tableMark(name string) *savepointTableMark {
	if f == nil || len(f.tables) == 0 {
		return nil
	}
	if f.tableIdx != nil {
		if idx, ok := f.tableIdx.GetString(name); ok && uint64(idx) < uint64(len(f.tables)) {
			return &f.tables[idx].mark
		}
		return nil
	}
	for i := range f.tables {
		if f.tables[i].name == name {
			return &f.tables[i].mark
		}
	}
	return nil
}

func (f *savepointFrame) markTable(name string, orderLen, stagedBytes int) *savepointTableMark {
	if existing := f.tableMark(name); existing != nil {
		existing.reset(orderLen, stagedBytes)
		return existing
	}
	if f.scratch != nil && len(f.tables) < len(f.scratch.entries) {
		idx := len(f.tables)
		f.tables = f.tables[:idx+1]
		entry := &f.tables[idx]
		entry.name = name
		entry.mark.reset(orderLen, stagedBytes)
		if f.tableIdx != nil {
			f.tableIdx.PutString(name, uint32(idx))
		}
		return &entry.mark
	}
	if f.scratch != nil {
		f.scratch = nil
	}
	idx := len(f.tables)
	f.tables = append(f.tables, savepointTableEntry{
		name: name,
		mark: savepointTableMark{orderLen: orderLen, stagedBytes: stagedBytes},
	})
	if f.tableIdx != nil {
		f.tableIdx.PutString(name, uint32(idx))
	} else if len(f.tables) > savepointTableIndexThreshold {
		f.tableIdx = bytemap.NewTable[uint32](len(f.tables) * 2)
		for i := range f.tables {
			f.tableIdx.PutString(f.tables[i].name, uint32(i))
		}
	}
	return &f.tables[idx].mark
}

type savepointFrame struct {
	portalMark        uint64
	scratch           *txMarkScratch
	name              string
	tables            []savepointTableEntry
	tableIdx          *bytemap.Table[uint32]
	rowLockLen        int
	rowLockUpgradeLen int
	ddlBackup         *txSavepointDDLBackup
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
	for _, state := range t.tables.all {
		if state == nil {
			continue
		}
		if state.bulkStream != nil {
			if err := state.materializeBulkStream(t); err != nil {
				return err
			}
		}
		if state.copySlab != nil {
			if err := state.materializeCopyBulkSlab(); err != nil {
				return err
			}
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
		name:              name,
		rowLockLen:        len(t.rowLocks),
		rowLockUpgradeLen: len(t.rowLockUpgrades),
	}
	if t.conn != nil {
		frame.portalMark = t.conn.portals.Mark()
	}
	if depth := len(t.savepoints); depth < len(t.markSpare) && t.tables.len() <= 4 && t.ddl == nil {
		if t.markSpare[depth] == nil {
			t.markSpare[depth] = &txMarkScratch{}
		}
		frame.scratch = t.markSpare[depth]
		frame.tables = frame.scratch.entries[:0]
	} else if t.tables.len() > 0 {
		frame.tables = make([]savepointTableEntry, 0, t.tables.len())
	}
	for tableName, state := range t.tables.all {
		mark := frame.markTable(tableName, state.writes.count(), state.stagedBytes)
		mark.lenDelta = state.writes.lenDelta()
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
		if frame.tableMark(state.name) != nil {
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
	if t.mutCTECutActive && index <= t.mutCTEMarkIdx {
		t.clearMutCTECut()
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
	if t.mutCTECutActive && index <= t.mutCTEMarkIdx {
		t.clearMutCTECut()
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
		restored.tableIdx = nil
		restored.tables = make([]savepointTableEntry, 0, t.tables.len())
		for tableName, state := range t.tables.all {
			mark := restored.markTable(tableName, state.writes.count(), state.stagedBytes)
			mark.lenDelta = state.writes.lenDelta()
		}
		restored.ddlBackup = t.captureDDLSavepoint()
		if t.conn != nil && t.conn.temps != nil {
			_ = t.conn.temps.rollbackToSavepoint(name)
		}
		if t.conn != nil {
			t.conn.syncTriggerFuncRefs()
		}
		return nil
	}
	if err := t.restoreMark(index); err != nil {
		return err
	}
	if t.conn != nil && t.conn.temps != nil {
		_ = t.conn.temps.rollbackToSavepoint(name)
	}
	if t.conn != nil {
		t.conn.syncTriggerFuncRefs()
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
	if t.conn.db != nil && frame.rowLockUpgradeLen < len(t.rowLockUpgrades) {
		t.conn.db.rowLocks.downgradeUpgradesFrom(t, frame.rowLockUpgradeLen)
	}
}

// restoreMark undoes every write made since the mark at index and keeps that
// mark.
func (t *tx) restoreMark(index int) error {
	frame := t.savepoints[index]
	t.releaseSince(&frame)
	for i := range frame.tables {
		entry := &frame.tables[i]
		state := t.tables.get(entry.name)
		if state == nil {
			continue
		}
		if err := state.restoreSavepoint(&entry.mark); err != nil {
			return err
		}
	}
	// Keep the named mark; discard every mark established after it.
	clear(t.savepoints[index+1:])
	t.savepoints = t.savepoints[:index+1]
	// Re-seed empty undo logs so subsequent mutations after ROLLBACK TO are
	// captured against the restored mark.
	for i := range frame.tables {
		entry := &frame.tables[i]
		orderLen, stagedBytes := entry.mark.orderLen, entry.mark.stagedBytes
		var lenDelta int64
		if state := t.tables.get(entry.name); state != nil {
			orderLen, stagedBytes = state.writes.count(), state.stagedBytes
			lenDelta = state.writes.lenDelta()
		}
		entry.mark.reset(orderLen, stagedBytes)
		entry.mark.lenDelta = lenDelta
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
		mark := t.savepoints[i].tableMark(state.name)
		if mark == nil {
			continue
		}
		if mark.undo == nil {
			mark.undo = bytemap.NewTable[txMutation](8)
		}
		if mark.undo.HasString(key) {
			continue
		}
		previous := *entry
		start := len(mark.images)
		mark.images = append(mark.images, entry.Document()...)
		previous.Bytes = mark.images[start:len(mark.images):len(mark.images)]
		// bytemap.Table copies key bytes into its own arena, so caller scratch
		// and spilled keys need no separate string ownership copy.
		mark.undo.PutString(key, previous)
	}
}

func (state *txTable) restoreSavepoint(mark *savepointTableMark) error {
	if state == nil || mark == nil {
		return nil
	}
	if err := state.writes.truncate(mark.orderLen); err != nil {
		return err
	}
	if mark.undo != nil {
		var restoreErr error
		mark.undo.Iterate(func(keyBytes []byte, previous txMutation) bool {
			key := byteview.String(keyBytes)
			if spill := state.writes.Spill(); spill != nil {
				current, exists := spill.Get(key)
				if !exists {
					return true
				}
				if err := spill.Restore(key, previous); err != nil {
					restoreErr = err
					return false
				}
				state.writes.AddDelta(rowDelta(previous) - rowDelta(current))
				return true
			}
			entry, exists := state.writes.entry(key)
			if !exists {
				return true
			}
			entry.Existed = previous.Existed
			entry.ConflictRevision = previous.ConflictRevision
			state.setMutationDocument(entry, previous.Document(), previous.Remove)
			return true
		})
		if restoreErr != nil {
			return restoreErr
		}
	}
	state.stagedBytes = mark.stagedBytes
	// High-water admission fields are intentionally left alone: ROLLBACK TO
	// does not lower high-water accounting.
	return nil
}
