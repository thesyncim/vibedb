package driver

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

type commitDirtyTable struct {
	before uint64
	name   string
	state  *txTable
	table  *table
	// unchanged records that nothing committed to the table since the
	// transaction began, so every key still has the existence it was
	// written against and needs no per-key validation.
	unchanged bool
}

func (t *tx) Commit() (err error) {
	if t.done {
		return errors.New("vibedb: transaction is already finished")
	}
	defer t.finish()
	committed := false
	defer func() {
		if t.conn != nil {
			if committed {
				t.conn.portals.CommitTx()
			} else {
				t.conn.portals.RollbackTo(0)
			}
		}
		if t.conn != nil && t.conn.temps != nil {
			if committed {
				t.conn.temps.commitTx()
			} else {
				t.conn.temps.rollbackTx()
			}
		}
	}()
	if t.primaryMutationGuard != nil {
		return ErrDistributedTransactionConflict
	}
	if err := t.spillFailure(); err != nil {
		return fmt.Errorf("%w: transaction rolled back", err)
	}
	if t.hasPendingDDL() {
		if err := t.commitWithDDL(); err != nil {
			return err
		}
		committed = true
		return nil
	}
	var names [8]string
	dirtyNames := t.dirtyTableNames(names[:0])
	if len(dirtyNames) == 0 && t.distributedTarget == nil {
		committed = true
		return nil
	}
	if err := t.conn.requireDirectWriteAllowed(); err != nil {
		return err
	}
	t.releaseSnapshots()

	if t.isolation == IsolationReadCommitted && t.distributedTarget == nil && len(dirtyNames) == 1 {
		if handled, err := t.tryCommitSinglePointRLock(dirtyNames[0]); handled {
			if err == nil {
				committed = true
			}
			return err
		}
	}

	(*writerLock)(&t.conn.db.mu).Lock()
	var held *table
	defer func() {
		err = t.conn.db.unlockWriter(held, err)
		committed = err == nil
	}()
	if single := len(dirtyNames) == 1 && t.distributedTarget == nil; !single ||
		t.conn.db.tables.get(dirtyNames[0]) == nil {
		t.conn.db.mu.settle(nil)
	} else if table := t.conn.db.tables.get(dirtyNames[0]); t.conn.db.holdWritesLocked(dirtyNames[0], table) {
		held = table
	}
	t.conn.db.drainPendingConflictsLocked()
	if err := t.conn.db.settleCatalogLocked(); err != nil {
		return err
	}
	if err := t.checkDistributedTargetLocked(); err != nil {
		return err
	}
	if err := t.validateSerializableReadsLocked(nil); err != nil {
		return err
	}

	var small [8]commitDirtyTable
	dirty := small[:0]
	for _, name := range dirtyNames {
		state := t.tables.get(name)
		table := t.conn.db.tables.get(name)
		if table == nil || table != state.incarnation {
			return fmt.Errorf(
				"%w: table %q was dropped or replaced after BEGIN",
				ErrTransactionConflict, name,
			)
		}
		if state.copyWide != nil {
			if err := state.copyWide.flushAllLocked(t.conn.db); err != nil {
				return err
			}
			state.copyWide = nil
			if state.writes.count() == 0 && state.copySlab == nil {
				continue
			}
		}
		// Every commit to the table advances its revision, so a table whose
		// revision has not moved since BEGIN cannot conflict: skip the
		// per-key checks, which cost one lookup per written row.
		unchanged := state.conflicts != nil && !state.conflicts.changedSince(state.conflictRevision)
		if !unchanged {
			if state.copySlab != nil {
				if err := state.materializeCopyBulkSlab(); err != nil {
					return err
				}
			}
			if err := t.checkWriteConflict(name, state); err != nil {
				return err
			}
		}
		dirty = append(dirty, commitDirtyTable{name: name, state: state, table: table, unchanged: unchanged})
	}
	if len(dirty) == 0 {
		return nil
	}

	if len(dirty) == 1 && dirty[0].state.bulkStream != nil && dirty[0].state.writes.count() == 0 &&
		dirty[0].unchanged && t.distributedTarget == nil &&
		dirty[0].table.collection != nil && dirty[0].table.collection.IsEmpty() &&
		!dirty[0].table.meta.hasUniqueIndex() && len(dirty[0].table.meta.ForeignKeys) == 0 &&
		(len(dirty[0].table.conflicts.clock.Active) == 0 ||
			(dirty[0].state.conflicts == &dirty[0].table.conflicts &&
				len(dirty[0].table.conflicts.clock.Active) == 1 &&
				dirty[0].table.conflicts.clock.Active[dirty[0].state.conflictRevision] == 1)) {
		bs := dirty[0].state.bulkStream
		dirty[0].state.bulkStream = nil
		_, err := bs.stream.Commit()
		bs.owner.bulkStreamActive.Store(false)
		if err == nil {
			cc := &dirty[0].table.conflicts
			if dirty[0].state.conflicts == cc && len(cc.clock.Active) == 1 && cc.clock.Active[dirty[0].state.conflictRevision] == 1 {
				cc.finish(dirty[0].state.conflictRevision)
				dirty[0].state.conflicts = nil
			}
			cc.recordWriteIfNoActive()
			t.conn.db.runTxTableCommitHooksLocked(dirty[0].name, dirty[0].table, dirty[0].state)
		}
		return err
	}
	for i := range dirty {
		if dirty[i].state.bulkStream != nil {
			if err := dirty[i].state.materializeBulkStream(t); err != nil {
				return err
			}
		}
	}

	singleEmptySortedIngest, err := t.materializeAndValidateDirtyLocked(dirty, true)
	if err != nil {
		return err
	}

	if singleEmptySortedIngest {
		err = t.commitOneTable(dirty[0].name, dirty[0].table, dirty[0].state)
	} else if !t.stagedFits(dirty) && t.stagedCommitAllowed(dirty) {
		err = t.commitStaged(dirty)
	} else if len(dirty) == 1 && t.distributedTarget == nil {
		err = t.commitOneTable(dirty[0].name, dirty[0].table, dirty[0].state)
	} else {
		err = t.commitManyTables(dirty)
	}
	return err
}

func conflictKeyError(label, table, key string, historyOverflow bool) error {
	if historyOverflow {
		return fmt.Errorf(
			"%w: %s %q exceeded its bounded conflict history after BEGIN",
			ErrTransactionConflict, label, table,
		)
	}
	return fmt.Errorf(
		"%w: %s %q key %q changed after BEGIN",
		ErrTransactionConflict, label, table, key,
	)
}

func (t *tx) checkWriteConflict(name string, state *txTable) error {
	key, historyOverflow, conflict := t.writeConflict(state)
	if !conflict {
		return nil
	}
	return conflictKeyError("table", name, key, historyOverflow)
}

func (t *tx) validateSerializableReadsLocked(ddl *txDDLState) error {
	if t.isolation != IsolationSerializable {
		return nil
	}
	var readNamesBuf [8]string
	var readNames []string
	if t.tables.len() <= len(readNamesBuf) {
		readNames = readNamesBuf[:0]
	} else {
		readNames = make([]string, 0, t.tables.len())
	}
	for name, state := range t.tables.all {
		if state == nil || (!state.serialReadCoarse && len(state.serialReadOrder) == 0) {
			continue
		}
		if ddl != nil {
			if info, managed := ddl.tableInfo(name); managed && info.originName == "" {
				continue
			}
		}
		readNames = append(readNames, name)
	}
	slices.Sort(readNames)
	for _, name := range readNames {
		state := t.tables.get(name)
		targetName := name
		if ddl != nil {
			if info, managed := ddl.tableInfo(name); managed && info.originName != "" {
				targetName = info.originName
			}
		}
		tbl := t.conn.db.tables.get(targetName)
		if tbl == nil || (ddl == nil && tbl != state.incarnation) {
			if ddl != nil {
				return fmt.Errorf(
					"%w: serializable read table %q was dropped after BEGIN",
					ErrTransactionConflict, targetName,
				)
			}
			return fmt.Errorf(
				"%w: serializable read table %q was dropped or replaced after BEGIN",
				ErrTransactionConflict, targetName,
			)
		}
		if ddl != nil && state.conflicts == nil {
			continue
		}
		if state.serialReadCoarse {
			if state.conflicts.changedSince(state.conflictRevision) {
				return fmt.Errorf(
					"%w: serializable read table %q changed after BEGIN",
					ErrTransactionConflict, targetName,
				)
			}
			continue
		}
		key, historyOverflow, conflict := state.conflicts.conflict(
			state.conflictRevision, state.serialReadOrder,
		)
		if conflict {
			return conflictKeyError("serializable read table", targetName, key, historyOverflow)
		}
	}
	return nil
}

func (t *tx) materializeAndValidateDirtyLocked(dirty []commitDirtyTable, allowSortedIngest bool) (singleEmptySortedIngest bool, err error) {
	// Materialize every absent dirty table as an EMPTY durable file first. The
	// staged seeds join the transaction as ordinary batch entries. An aborted
	// or crashed transaction can leave that empty table behind — documented
	// catalog residue.
	d := t.conn.db
	for i := range dirty {
		if dirty[i].table.collection != nil {
			continue
		}
		if _, err := d.materializeLocked(dirty[i].name, nil); err != nil {
			return false, transactionBatchError(err)
		}
		dirty[i].table = d.tables.get(dirty[i].name)
		if dirty[i].table == nil || dirty[i].table.collection == nil {
			return false, fmt.Errorf(
				"vibedb: materialize table %q left no durable table",
				dirty[i].name,
			)
		}
	}
	if allowSortedIngest {
		singleEmptySlabIngest := len(dirty) == 1 && t.distributedTarget == nil && dirty[0].state.copySlab != nil && dirty[0].state.copySlab.rows > 0 && dirty[0].state.writes.count() == 0 && dirty[0].table.collection.IsEmpty() && dirty[0].table.collection.CanIngestSorted()
		if !singleEmptySlabIngest {
			for i := range dirty {
				if dirty[i].state.copySlab != nil {
					if err := dirty[i].state.materializeCopyBulkSlab(); err != nil {
						return false, err
					}
				}
			}
		}
		singleEmptySortedIngest = singleEmptySlabIngest || (len(dirty) == 1 && t.distributedTarget == nil && dirty[0].state.copyBulk && dirty[0].state.writes.Spill() == nil && len(dirty[0].state.writes.Entries()) >= 256 && dirty[0].state.copyBytes <= 12<<20 && dirty[0].table.collection.IsEmpty() && dirty[0].table.collection.CanIngestSorted())
	}
	for i := range dirty {
		if dirty[i].unchanged {
			continue
		}
		if singleEmptySortedIngest && dirty[i].state.copyBulk && dirty[i].state.writes.Spill() == nil {
			continue
		}
		if err := t.validateWriteSet(
			dirty[i].table.collection, dirty[i].name, dirty[i].state,
		); err != nil {
			return false, err
		}
	}
	// A transaction may have begun before a unique index was created, and two
	// concurrent transactions can claim the same secondary value through
	// different primary keys without tripping the primary-key conflict clock.
	// Recheck every final overlay against the current durable cut while db.mu
	// fences the subsequent single- or multi-table publication.
	for i := range dirty {
		if err := dirty[i].table.validateTransactionUniqueCommit(dirty[i].state); err != nil {
			return false, err
		}
		if err := d.validateTxExcludeLocked(dirty[i].name, dirty[i].state, nil); err != nil {
			return false, err
		}
	}
	if err := t.validateForeignKeysAtCommitLocked(dirty); err != nil {
		return false, err
	}
	return singleEmptySortedIngest, nil
}

func (d *database) runTxTableCommitHooksLocked(name string, tbl *table, state *txTable) {
	d.hnswOnTxTableCommitLocked(name, tbl, state)
	d.sidecarsOnTxTableCommitLocked(name, tbl, state)
}

func (d *database) onTxTablePublishedLocked(name string, tbl *table, state *txTable) {
	tbl.conflicts.recordTransaction(state)
	d.runTxTableCommitHooksLocked(name, tbl, state)
}

func (t *tx) writeConflict(
	state *txTable,
) (key string, historyOverflow, conflict bool) {
	if t.isolation != IsolationReadCommitted {
		if state.writes.Spill() == nil {
			state.conflicts.flushPendingAtomic()
			k, overflow, conflict := state.conflicts.clock.ConflictBinary(state.conflictRevision, &state.writes)
			if conflict {
				return string(k), overflow, true
			}
			return "", overflow, false
		}
		// Every key shares one begin revision, so checking a spilled set
		// in bounded batches answers exactly what one call over all keys
		// would.
		var batch [64]string
		for start := 0; start < state.writes.count(); start += len(batch) {
			n := min(len(batch), state.writes.count()-start)
			for i := range n {
				batch[i], _ = state.writes.at(start + i)
			}
			key, historyOverflow, conflict = state.conflicts.conflict(state.conflictRevision, batch[:n])
			if conflict {
				return key, historyOverflow, true
			}
		}
		return "", historyOverflow, false
	}
	var keys [1]string
	for wi := range state.writes.count() {
		pendingKey, entry := state.writes.at(wi)
		keys[0] = pendingKey
		key, historyOverflow, conflict = state.conflicts.conflict(
			entry.ConflictRevision, keys[:],
		)
		if conflict {
			return key, historyOverflow, true
		}
	}
	return "", false, false
}

func (t *tx) dirtyTableNames(names []string) []string {
	for name, state := range t.tables.all {
		if state.hasDirtyOverlay() {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

func (state *txTable) hasDirtyOverlay() bool {
	if state == nil {
		return false
	}
	if state.copySlab != nil && state.copySlab.rows > 0 {
		return true
	}
	if state.bulkStream != nil && state.bulkStream.rows > 0 {
		return true
	}
	if state.copyWide != nil && state.copyWide.rowsTotal > 0 {
		return true
	}
	if state.writes.count() == 0 {
		return false
	}
	for wi := range state.writes.count() {
		_, entry := state.writes.at(wi)
		// INSERT+DELETE of a key absent at its first statement observation is a
		// net no-op and must not
		// force a durable participant.
		if !entry.Existed && entry.Remove {
			continue
		}
		return true
	}
	return false
}

func (t *tx) commitOneTable(name string, table *table, state *txTable) error {
	collection := table.collection
	beforeGeneration := collection.LatestGeneration()
	var err error
	if table.isColumnar() {
		err = table.commitColumnarTx(state)
	} else {
		err = state.applyWrites(collection)
	}
	if collectionMutationPublished(collection, beforeGeneration, err) {
		if state.copySlab != nil {
			cc := &table.conflicts
			if state.conflicts == cc && len(cc.clock.Active) == 1 && cc.clock.Active[state.conflictRevision] == 1 {
				cc.finish(state.conflictRevision)
				state.conflicts = nil
			}
			if !cc.recordWriteIfNoActive() {
				cc.recordBinary(&copySlabBinaryKeys{slab: state.copySlab})
			}
			state.releaseCopyState()
		} else {
			table.conflicts.recordTransaction(state)
		}
		t.conn.db.runTxTableCommitHooksLocked(name, table, state)
	}
	return transactionBatchError(err)
}

func (t *tx) commitManyTables(dirty []commitDirtyTable) error {
	// Every dirty table, including columnar participants, must prepare
	// before the shared decision can make any row visible.
	if t.conn.db.txnLog == nil {
		return errors.New("vibedb: database transaction log is not open")
	}
	// Opening or adopting a table registers it for log-wide failure fencing
	// and marker recycling. Only writers need batches and participant locks.
	// Both callers supply dirty tables in name order. The reserved member
	// sorts first, and ApplyTableWrites finishes each member in input order.
	var local [8]durable.NamedTable
	n := len(dirty)
	if t.distributedTarget != nil {
		n++
	}
	members := slices.Grow(local[:0], n)
	distMember := distributedTransactionMemberName()
	if t.distributedTarget != nil {
		distTable := t.conn.db.getDistributedTxnTable()
		if distTable == nil {
			return errors.New("vibedb: distributed transaction state table is not open")
		}
		members = append(members, durable.NamedTable{Name: distMember, Table: distTable, BatchDocumentsHint: 1})
	}
	for i := range dirty {
		d := &dirty[i]
		c := d.table.collection
		d.before = c.LatestGeneration()
		members = append(members, durable.NamedTable{Name: d.name, Table: c, BatchDocumentsHint: min(d.state.writes.count(), c.MaxBatchDocuments())})
	}
	var di, wi int
	err := durable.ApplyTableWrites(
		t.conn.db.txnLog, members, t.conn.db.txnLimits,
		func(name string) ([]byte, []byte, bool, bool) {
			if target := t.distributedTarget; target != nil && name == distMember {
				if wi == 0 {
					wi++
					return target.id[:], target.document, false, true
				}
			} else {
				if key, value, remove, ok := dirty[di].state.writes.nextWrite(&wi); ok {
					return key, value, remove, true
				}
				di++
			}
			wi = 0
			return nil, nil, false, false
		},
	)
	for i := range dirty {
		name := dirty[i].name
		collection := dirty[i].table.collection
		if collectionMutationPublished(collection, dirty[i].before, err) {
			t.conn.db.onTxTablePublishedLocked(name, dirty[i].table, dirty[i].state)
		}
	}
	return transactionBatchError(err)
}

func (state *txTable) applyWrites(table *durable.Table) error {
	if state.copySlab != nil && state.copySlab.rows > 0 && state.writes.count() == 0 && table.IsEmpty() && table.CanIngestSorted() {
		src, err := state.copySlab.buildTypedIngestSource()
		if err != nil {
			return err
		}
		_, err = table.CopyBulkIngestTyped(src)
		return err
	}
	if state.copySlab != nil {
		if err := state.materializeCopyBulkSlab(); err != nil {
			return err
		}
	}
	if state.copyBulk && state.writes.Spill() == nil && len(state.writes.Entries()) >= 256 && table.CanIngestSorted() {
		w := &state.writes
		n := len(w.Entries())
		var perm []uint32
		if !state.copySorted {
			perm = w.appendSortedPerm(nil)
		}
		src := durable.NewCopyBulkIterSource(n, func(i int) ([]byte, []byte) {
			idx := i
			if perm != nil {
				idx = int(perm[i])
			}
			return w.keyBytes(idx), w.Entries()[idx].Document()
		}).SetCanonical(true)
		if state.copyHoleLensOK && state.copyHoleCount > 0 &&
			len(state.copySegLens) == state.copyHoleCount+1 &&
			len(state.copyHoleLens) >= n*state.copyHoleCount {
			holes := state.copyHoleCount
			src.SetFixedSchema(holes, state.copySegLens, func(i int) []uint16 {
				at := i
				if perm != nil {
					at = int(perm[i])
				}
				return state.copyHoleLens[at*holes : (at+1)*holes]
			})
		}
		_, err := table.CopyBulkIngestSorted(src)
		return err
	}
	var pos int
	return table.ApplyWrites(func() ([]byte, []byte, bool, bool) {
		return state.writes.nextWrite(&pos)
	})
}

// An insert followed by a delete of a previously absent key has no
// published effect. Skip it consistently for single and multi-table commits.
func (w *txWriteSet) nextWrite(pos *int) (key, value []byte, remove, ok bool) {
	for *pos < w.count() {
		k, entry := w.at(*pos)
		*pos++
		if entry.Remove {
			if !entry.Existed {
				continue
			}
			return byteview.Bytes(k), nil, true, true
		}
		return byteview.Bytes(k), entry.Document(), false, true
	}
	return nil, nil, false, false
}

// validateWriteSet enforces optimistic concurrency: every key the transaction
// touched must still have the existence it had at its first statement
// observation, otherwise a concurrent commit changed it and this transaction
// must abort. It reads a fresh snapshot of the currently committed state; the
// caller runs under db.mu, so that state is stable for the duration of the
// check and the subsequent apply.
func (t *tx) validateWriteSet(
	collection *durable.Table, tableName string, state *txTable,
) error {
	// db.mu is held throughout conflict validation and the subsequent apply, so
	// non-columnar tables can check committed key existence directly without
	// folding a pending primary overlay just to take a temporary snapshot.
	contains := collection.LatestContainsKey
	if state.incarnation.isColumnar() {
		// Commit already closed the statement cut. Rebind the owned shell
		// to the current generation for conflict validation.
		live := state.snapshot
		if live == nil || t.borrowedSnapshots || !t.shellsKept {
			live = new(durable.Snapshot)
		}
		if err := collection.SnapshotInto(live); err != nil {
			return err
		}
		defer live.Close()
		contains = func(k []byte) (bool, error) { return hasColumnarKeyInSnapshot(live, k) }
	}
	for wi := range state.writes.count() {
		key, entry := state.writes.at(wi)
		found, err := contains(byteview.Bytes(key))
		if err != nil {
			return err
		}
		if found != entry.Existed {
			return conflictKeyError("table", tableName, key, false)
		}
	}
	return nil
}

func transactionBatchError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, store.ErrUniqueIndexViolation) {
		return mapDurableUniqueConstraintError(err)
	}
	if errors.Is(err, durable.ErrBatchTooLarge) ||
		errors.Is(err, durable.ErrTxnTooLarge) ||
		errors.Is(err, durable.ErrTxnLimitsRequired) {
		return fmt.Errorf("%w: %w", ErrTransactionTooLarge, err)
	}
	if errors.Is(err, durable.ErrPrimaryBatchUnsupportedLane) ||
		errors.Is(err, durable.ErrDatabaseTransactionUnsupportedLane) {
		return fmt.Errorf("%w: %w", ErrTransactionUnsupportedLane, err)
	}
	return err
}

type pendingConflictEntry struct {
	db        *database
	tbl       *table
	keyStart  uint32
	keyEnd    uint32
	finishClk *txConflictClock
	finishRev uint64
}

var (
	pendingConflictsMu       sync.Mutex
	pendingConflictsBuf      []pendingConflictEntry
	pendingConflictsArena    []byte
	pendingConflictsNonEmpty atomic.Bool
)

const (
	pendingConflictsDrainLimit     = 256
	maxRetainedPendingConflictBuf  = 1024
	maxRetainedPendingConflictByte = 64 << 10
)

func (d *database) enqueuePendingConflict(tbl *table, key []byte, finishClk *txConflictClock, finishRev uint64) bool {
	pendingConflictsMu.Lock()
	start := uint32(len(pendingConflictsArena))
	pendingConflictsArena = append(pendingConflictsArena, key...)
	end := uint32(len(pendingConflictsArena))
	pendingConflictsBuf = append(pendingConflictsBuf, pendingConflictEntry{
		db:        d,
		tbl:       tbl,
		keyStart:  start,
		keyEnd:    end,
		finishClk: finishClk,
		finishRev: finishRev,
	})
	pendingConflictsNonEmpty.Store(true)
	overflow := len(pendingConflictsBuf) >= pendingConflictsDrainLimit
	pendingConflictsMu.Unlock()
	return overflow
}

func (d *database) hasPendingConflictKey(tbl *table, key string) bool {
	if !pendingConflictsNonEmpty.Load() {
		return false
	}
	target := byteview.Bytes(key)
	pendingConflictsMu.Lock()
	found := false
	for i := range pendingConflictsBuf {
		e := &pendingConflictsBuf[i]
		if e.db == d && e.tbl == tbl && bytes.Equal(pendingConflictsArena[e.keyStart:e.keyEnd], target) {
			found = true
			break
		}
	}
	pendingConflictsMu.Unlock()
	return found
}

// rlockSettledConflicts takes d.mu for reading after every commit that finished
// before the call is in its table's conflict clock. Point commits queue their
// key instead of taking d.mu, so a reader that skips this can miss them.
func (d *database) rlockSettledConflicts() {
	if pendingConflictsNonEmpty.Load() {
		d.mu.Lock()
		d.drainPendingConflictsLocked()
		d.mu.Unlock()
	}
	d.mu.RLock()
}

func (e pendingConflictEntry) finish(key []byte) {
	e.tbl.conflicts.recordKeyBytes(key)
	if e.finishClk != nil {
		e.finishClk.finish(e.finishRev)
	}
}

func (d *database) drainPendingConflictsLocked() {
	if !pendingConflictsNonEmpty.Load() {
		return
	}
	pendingConflictsMu.Lock()
	n := len(pendingConflictsBuf)
	if n == 0 {
		pendingConflictsNonEmpty.Store(false)
		pendingConflictsMu.Unlock()
		return
	}
	if n == 1 && pendingConflictsBuf[0].db == d {
		entry := pendingConflictsBuf[0]
		keyBytes := pendingConflictsArena[entry.keyStart:entry.keyEnd]
		var stackKey [64]byte
		var key []byte
		if len(keyBytes) <= len(stackKey) {
			key = stackKey[:copy(stackKey[:], keyBytes)]
		} else {
			key = append([]byte(nil), keyBytes...)
		}
		pendingConflictsBuf[0] = pendingConflictEntry{}
		pendingConflictsBuf = pendingConflictsBuf[:0]
		pendingConflictsArena = pendingConflictsArena[:0]
		pendingConflictsNonEmpty.Store(false)
		if cap(pendingConflictsArena) > maxRetainedPendingConflictByte {
			pendingConflictsArena = nil
		}
		pendingConflictsMu.Unlock()

		entry.finish(key)
		return
	}
	d.drainPendingConflictsBatchLocked()
}

// drainPendingConflictsBatchLocked must be called with pendingConflictsMu held.
func (d *database) drainPendingConflictsBatchLocked() {
	var local [64]pendingConflictEntry
	var localArena [4096]byte
	first := true
	for {
		if !first {
			pendingConflictsMu.Lock()
		}
		first = false
		if len(pendingConflictsBuf) == 0 {
			pendingConflictsNonEmpty.Store(false)
			pendingConflictsMu.Unlock()
			return
		}
		mine := local[:0]
		mineArena := localArena[:0]
		keep := pendingConflictsBuf[:0]
		arenaWrite := 0
		more := false
		for _, entry := range pendingConflictsBuf {
			keyBytes := pendingConflictsArena[entry.keyStart:entry.keyEnd]
			if entry.db == d && !more {
				if len(mine) < len(local) && len(mineArena)+len(keyBytes) <= len(localArena) {
					start := uint32(len(mineArena))
					mineArena = append(mineArena, keyBytes...)
					end := uint32(len(mineArena))
					mine = append(mine, pendingConflictEntry{
						tbl:       entry.tbl,
						keyStart:  start,
						keyEnd:    end,
						finishClk: entry.finishClk,
						finishRev: entry.finishRev,
					})
					continue
				}
				if len(mine) == 0 {
					mine = append(mine, pendingConflictEntry{
						tbl:       entry.tbl,
						keyStart:  0,
						keyEnd:    uint32(len(keyBytes)),
						finishClk: entry.finishClk,
						finishRev: entry.finishRev,
					})
					mineArena = append(mineArena[:0], keyBytes...)
					more = true
					continue
				}
				more = true
			}
			n := len(keyBytes)
			if int(entry.keyStart) != arenaWrite {
				copy(pendingConflictsArena[arenaWrite:], keyBytes)
			}
			entry.keyStart = uint32(arenaWrite)
			entry.keyEnd = uint32(arenaWrite + n)
			arenaWrite += n
			keep = append(keep, entry)
		}
		clear(pendingConflictsBuf[len(keep):])
		pendingConflictsBuf = keep
		pendingConflictsArena = pendingConflictsArena[:arenaWrite]
		if len(pendingConflictsBuf) == 0 {
			pendingConflictsNonEmpty.Store(false)
			if cap(pendingConflictsBuf) > maxRetainedPendingConflictBuf {
				pendingConflictsBuf = nil
			}
			if cap(pendingConflictsArena) > maxRetainedPendingConflictByte {
				pendingConflictsArena = nil
			}
		}
		pendingConflictsMu.Unlock()

		if len(mine) == 0 {
			return
		}
		for _, entry := range mine {
			entry.finish(mineArena[entry.keyStart:entry.keyEnd])
		}
		if !more {
			return
		}
	}
}

func (d *database) catalogNeedsSettleLocked() bool {
	return d.catalogFencePending ||
		d.tableDirFencePending ||
		d.catalogWritePending ||
		len(d.retired) != 0 ||
		len(d.txnReattach) != 0
}

func (d *database) hasNonPGFTSDerivedIndexesLocked(name string) bool {
	return (d.hnsw != nil && d.hnsw.hasTableIndexes(name)) ||
		(d.rangeIdx != nil && d.rangeIdx.hasTableEntries(name)) ||
		(d.trgmIdx != nil && d.trgmIdx.hasTableIndexes(name)) ||
		(d.sparseIdx != nil && d.sparseIdx.hasTableIndexes(name))
}

// tryCommitSinglePointRLock commits an eligible single-table, single-key
// READ COMMITTED write under db.mu.RLock, so that it excludes only the other
// writers of its table, and shares its sync with them.
func (t *tx) tryCommitSinglePointRLock(name string) (handled bool, err error) {
	state := t.tables.get(name)
	if state == nil || state.copySlab != nil || state.bulkStream != nil || state.copyBulk ||
		state.writes.Spill() != nil || state.writes.count() != 1 || state.truncated {
		return false, nil
	}
	key, mut := state.writes.at(0)
	if mut.Remove && !mut.Existed {
		return false, nil
	}
	d := t.conn.db
	if d == nil {
		return false, nil
	}
	drainNow := false
	ack, handled, err := func() (ack durable.WriteAck, handled bool, err error) {
		d.mu.RLock()
		defer d.mu.RUnlock()
		if d.closed || d.catalogNeedsSettleLocked() {
			return ack, false, nil
		}
		tbl := d.tables.get(name)
		if tbl == nil || tbl != state.incarnation {
			return ack, true, fmt.Errorf(
				"%w: table %q was dropped or replaced after BEGIN",
				ErrTransactionConflict, name,
			)
		}
		if tbl.collection == nil ||
			tbl.isColumnar() ||
			tbl.hasUniqueIndexes() ||
			(tbl.meta != nil && len(tbl.meta.ForeignKeys) > 0) ||
			d.hasReferencingForeignKeysLocked(name) ||
			d.hasNonPGFTSDerivedIndexesLocked(name) {
			return ack, false, nil
		}
		d.claimTable(tbl)
		defer func() { ack = tbl.releaseTable() }()
		if state.conflicts != nil && state.conflicts.pendingAtomic.Load() != 0 {
			return ack, false, nil // the exclusive path flushes pending atomics safely
		}
		if state.conflicts != nil && d.hasPendingConflictKey(tbl, key) {
			return ack, false, nil // the exclusive path settles the queue
		}
		unchanged := state.conflicts != nil && !state.conflicts.changedSince(state.conflictRevision)
		if !unchanged {
			if err := t.checkWriteConflict(name, state); err != nil {
				return ack, true, err
			}
		}
		col := tbl.collection
		if err := t.validateWriteSet(col, name, state); err != nil {
			return ack, true, err
		}
		before := col.LatestGeneration()
		if mut.Remove {
			_, err = col.Delete(byteview.Bytes(key))
		} else {
			_, err = col.Put(byteview.Bytes(key), mut.Document())
		}
		if collectionMutationPublished(col, before, err) {
			d.pgftsOnTxTableCommitLocked(name, tbl, state)
			if state.conflicts != nil || tbl.conflicts.hasActive.Load() || tbl.conflicts.driverArmed {
				drainNow = d.enqueuePendingConflict(tbl, byteview.Bytes(key), state.conflicts, state.conflictRevision)
				state.conflicts = nil
			}
		}
		return ack, true, transactionBatchError(err)
	}()
	if drainNow {
		d.mu.Lock()
		d.drainPendingConflictsLocked()
		d.mu.Unlock()
	}
	if ackErr := ack.Wait(); err == nil {
		err = ackErr
	}
	return handled, err
}
