package driver

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

type rowLockKey struct {
	table string
	pk    string
}

// rowLockMode is a PostgreSQL row-level lock strength, ordered so that a
// stronger mode conflicts with a superset of what a weaker one conflicts
// with. A transaction that locks the same row twice holds the stronger mode.
type rowLockMode uint8

const (
	rowLockKeyShare rowLockMode = iota + 1
	rowLockShare
	rowLockNoKeyUpdate
	rowLockUpdate
)

func rowLockModeOf(mode sqlast.RowLockMode) rowLockMode {
	switch mode {
	case sqlast.RowLockKeyShare:
		return rowLockKeyShare
	case sqlast.RowLockShare:
		return rowLockShare
	case sqlast.RowLockNoKeyUpdate:
		return rowLockNoKeyUpdate
	default:
		return rowLockUpdate
	}
}

// rowLockConflicts is PostgreSQL's "Conflicting Row-Level Locks" table:
// FOR KEY SHARE conflicts only with FOR UPDATE, FOR SHARE also with FOR NO
// KEY UPDATE, FOR NO KEY UPDATE also with FOR SHARE and itself, and FOR
// UPDATE with every mode.
func rowLockConflicts(held, requested rowLockMode) bool {
	return rowLockConflictTable[held]&(1<<requested) != 0
}

// rowLockConflictTable[held] has bit m set when held conflicts with mode m.
var rowLockConflictTable = [...]uint8{
	rowLockKeyShare:    1 << rowLockUpdate,
	rowLockShare:       1<<rowLockNoKeyUpdate | 1<<rowLockUpdate,
	rowLockNoKeyUpdate: 1<<rowLockShare | 1<<rowLockNoKeyUpdate | 1<<rowLockUpdate,
	rowLockUpdate:      1<<rowLockKeyShare | 1<<rowLockShare | 1<<rowLockNoKeyUpdate | 1<<rowLockUpdate,
}

type rowLockHolder struct {
	owner *tx
	mode  rowLockMode
}

type rowLockEntry struct {
	holders []rowLockHolder
	waitCh  chan struct{}
}

func (e *rowLockEntry) holderIndex(owner *tx) int {
	for i := range e.holders {
		if e.holders[i].owner == owner {
			return i
		}
	}
	return -1
}

// removeHolder drops owner's lock and reports whether it held one.
func (e *rowLockEntry) removeHolder(owner *tx) bool {
	idx := e.holderIndex(owner)
	if idx < 0 {
		return false
	}
	last := len(e.holders) - 1
	e.holders[idx] = e.holders[last]
	e.holders[last] = rowLockHolder{}
	e.holders = e.holders[:last]
	return true
}

// rowLockTable coordinates PostgreSQL SELECT ... FOR UPDATE / NO KEY UPDATE /
// SHARE / KEY SHARE row locks across concurrent transactions. Its mutex is
// never held while waiting on a conflicting lock, and every transaction
// releases its held locks in tx.finish() (both COMMIT and ROLLBACK).
type rowLockTable struct {
	mu    sync.Mutex
	index *bytemap.Table[uint32]
	slots []rowLockEntry
	free  []uint32
}

func appendRowLockKey(dst []byte, table, pk string) []byte {
	dst = append(dst[:0], table...)
	dst = append(dst, 0)
	return append(dst, pk...)
}

func (rl *rowLockTable) getOrCreateSlotLocked(keyBytes []byte) (uint32, *rowLockEntry) {
	if rl.index == nil {
		rl.index = bytemap.NewTable[uint32](0)
	}
	if slot, ok := rl.index.Get(keyBytes); ok {
		return slot, &rl.slots[slot]
	}
	var slot uint32
	if n := len(rl.free); n > 0 {
		slot = rl.free[n-1]
		rl.free = rl.free[:n-1]
	} else {
		slot = uint32(len(rl.slots))
		rl.slots = append(rl.slots, rowLockEntry{})
	}
	rl.index.Put(keyBytes, slot)
	return slot, &rl.slots[slot]
}

func (rl *rowLockTable) lenLocked() int {
	if rl.index == nil {
		return 0
	}
	return rl.index.Len()
}

func (rl *rowLockTable) reclaimSlotLocked(keyBytes []byte, slot uint32) {
	rl.index.Delete(keyBytes)
	e := &rl.slots[slot]
	clear(e.holders)
	e.holders = e.holders[:0]
	e.waitCh = nil
	rl.free = append(rl.free, slot)
}

// acquire takes mode on (table, pk) for owner. transitioned reports that the
// call newly granted or strengthened owner's lock.
func (rl *rowLockTable) acquire(
	ctx context.Context,
	owner *tx,
	table string,
	pk string,
	mode rowLockMode,
	noWait bool,
	skipLocked bool,
) (acquired bool, waited bool, transitioned bool, err error) {
	key := rowLockKey{table: table, pk: pk}
	var keyBuf [128]byte
	keyBytes := appendRowLockKey(keyBuf[:0], table, pk)
	for {
		if err := ctx.Err(); err != nil {
			return false, waited, false, err
		}
		rl.mu.Lock()
		slot, entry := rl.getOrCreateSlotLocked(keyBytes)
		own := entry.holderIndex(owner)
		if own >= 0 && entry.holders[own].mode >= mode {
			rl.mu.Unlock()
			return true, waited, false, nil
		}
		conflict := false
		for i := range entry.holders {
			if i != own && rowLockConflicts(entry.holders[i].mode, mode) {
				conflict = true
				break
			}
		}
		if !conflict {
			if own >= 0 {
				entry.holders[own].mode = mode
			} else {
				entry.holders = append(entry.holders, rowLockHolder{owner: owner, mode: mode})
				owner.rowLocks = append(owner.rowLocks, key)
			}
			rl.mu.Unlock()
			return true, waited, true, nil
		}
		if own < 0 && len(entry.holders) == 0 {
			rl.reclaimSlotLocked(keyBytes, slot)
		}

		// Lock conflict with another active transaction.
		if noWait {
			rl.mu.Unlock()
			return false, waited, false, &LockNotAvailableError{Table: table}
		}
		if skipLocked {
			rl.mu.Unlock()
			return false, waited, false, nil
		}
		if entry.waitCh == nil {
			entry.waitCh = make(chan struct{})
		}
		ch := entry.waitCh
		rl.mu.Unlock()

		select {
		case <-ch:
			waited = true
		case <-ctx.Done():
			return false, waited, false, ctx.Err()
		}
	}
}

func (rl *rowLockTable) releaseOwner(owner *tx) {
	if owner == nil {
		return
	}
	rl.releaseFrom(owner, 0)
}

func (rl *rowLockTable) releaseFrom(owner *tx, startIdx int) {
	if owner == nil || startIdx >= len(owner.rowLocks) {
		return
	}
	var keyBuf [128]byte
	rl.mu.Lock()
	if rl.index != nil {
		for i := startIdx; i < len(owner.rowLocks); i++ {
			key := owner.rowLocks[i]
			keyBytes := appendRowLockKey(keyBuf[:0], key.table, key.pk)
			slot, ok := rl.index.Get(keyBytes)
			if !ok {
				continue
			}
			entry := &rl.slots[slot]
			if entry.removeHolder(owner) {
				if entry.waitCh != nil {
					close(entry.waitCh)
					entry.waitCh = nil
				}
				if len(entry.holders) == 0 {
					rl.reclaimSlotLocked(keyBytes, slot)
				}
			}
		}
	}
	clear(owner.rowLocks[startIdx:])
	owner.rowLocks = owner.rowLocks[:startIdx]
	rl.mu.Unlock()
}

// releaseExcept releases every lock in owner.rowLocks[startIdx:] on table whose
// primary key is not present in keep, preserving locks acquired earlier in the
// transaction (before startIdx) and locks still needed by the statement.
func (rl *rowLockTable) releaseExcept(
	owner *tx,
	startIdx int,
	table string,
	keep *bytemap.Set,
) {
	if owner == nil || startIdx >= len(owner.rowLocks) {
		return
	}
	var keyBuf [128]byte
	rl.mu.Lock()
	writeIdx := startIdx
	for i := startIdx; i < len(owner.rowLocks); i++ {
		key := owner.rowLocks[i]
		if key.table == table && keep != nil && keep.HasString(key.pk) {
			owner.rowLocks[writeIdx] = key
			writeIdx++
			continue
		}
		if rl.index != nil {
			keyBytes := appendRowLockKey(keyBuf[:0], key.table, key.pk)
			if slot, ok := rl.index.Get(keyBytes); ok {
				entry := &rl.slots[slot]
				if entry.removeHolder(owner) {
					if entry.waitCh != nil {
						close(entry.waitCh)
						entry.waitCh = nil
					}
					if len(entry.holders) == 0 {
						rl.reclaimSlotLocked(keyBytes, slot)
					}
				}
			}
		}
	}
	clear(owner.rowLocks[writeIdx:])
	owner.rowLocks = owner.rowLocks[:writeIdx]
	rl.mu.Unlock()
}

const maxRowLockReadCommittedRetries = 64

// rowLockBeforeAcquireHook is nil in production; white-box tests set it to
// deterministically interleave concurrent commits between statement snapshot
// capture (beginQueryStatement) and rowLocks.acquire.
var rowLockBeforeAcquireHook func(table string, attempt int, candidatePKs []string)

func (s *stmt) queryLockedRows(ctx context.Context, args []any) (*rows, error) {
	sel := s.tree.Select
	mode := rowLockModeOf(sel.LockMode)
	if s.conn.tx != nil && s.conn.tx.refusesWrites() && mode >= rowLockNoKeyUpdate {
		return nil, ErrReadOnlyTransaction
	}

	drivingTable := s.query.Table()
	tableName := drivingTable
	if len(sel.From) > 0 && sel.From[0].Name != "" {
		tableName = sel.From[0].Name
	}
	if tableName == "" {
		return nil, errors.New("vibedb: SELECT FOR UPDATE/SHARE requires a target table")
	}

	owner := s.conn.tx
	autocommit := owner == nil
	if autocommit {
		owner = &tx{}
		defer s.conn.db.rowLocks.releaseOwner(owner)
	}

	var (
		limitVal  int64
		hasLimit  bool
		offsetVal int64
	)
	if sel.SkipLocked {
		var err error
		if sel.Limit != nil {
			limitVal, hasLimit, err = evalRowLockBound(sel.Limit, args)
			if err != nil {
				return nil, err
			}
		}
		if sel.Offset != nil {
			offsetVal, _, err = evalRowLockBound(sel.Offset, args)
			if err != nil {
				return nil, err
			}
			if offsetVal < 0 {
				offsetVal = 0
			}
		}
		if hasLimit && limitVal <= 0 {
			emptySrc, srcErr := s.emptyRowLockSource()
			if srcErr != nil {
				return nil, srcErr
			}
			cursor, runErr := s.query.RunInto(&s.conn.exec, emptySrc, args)
			if runErr != nil {
				return nil, runErr
			}
			s.conn.open = true
			return s.conn.resetRows(s, cursor, nil), nil
		}
	}

	lockMark := len(owner.rowLocks)

	for attempt := 0; attempt < maxRowLockReadCommittedRetries; attempt++ {
		if err := contextCheckpoint(ctx); err != nil {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			return nil, err
		}

		if !autocommit {
			// Observe the table's conflict revision BEFORE capturing the
			// statement snapshot so any commit between snapshot capture and
			// row-lock acquisition is guaranteed to be detected.
			var snapRev uint64
			if s.conn.tx.isolation == IsolationReadCommitted {
				s.conn.db.mu.RLock()
				if t := s.conn.db.tables[tableName]; t != nil {
					snapRev = t.conflicts.observe()
				}
				s.conn.db.mu.RUnlock()
			}
			if err := s.conn.tx.beginQueryStatement(ctx, s); err != nil {
				s.conn.db.rowLocks.releaseFrom(owner, lockMark)
				return nil, err
			}
			if err := s.validateTransactionViewDependencies(); err != nil {
				s.conn.db.rowLocks.releaseFrom(owner, lockMark)
				return nil, err
			}
			state, ok := s.conn.tx.tables[tableName]
			if !ok {
				s.conn.db.rowLocks.releaseFrom(owner, lockMark)
				return nil, s.missingDependency(tableName, true)
			}
			if state.incarnation != nil && state.incarnation.meta.isUnpopulatedMatView() {
				s.conn.db.rowLocks.releaseFrom(owner, lockMark)
				return nil, fmt.Errorf(
					"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
					ErrMaterializedViewNotPopulated, tableName,
				)
			}

			pkPaths := tablePrimaryKeyPointers(state.incarnation.meta)
			var (
				scanSource    query.Source
				keyScanSource query.Source
				err           error
			)
			if s.transactionRequiresCatalogSource() {
				keyScanSource, err = s.conn.materializeTransactionJoinSource(
					ctx, s.conn.tx, tableName, s.dependencies)
				if err == nil {
					if drivingTable == tableName {
						scanSource = keyScanSource
					} else {
						scanSource, err = s.conn.materializeTransactionJoinSource(
							ctx, s.conn.tx, drivingTable, s.dependencies)
					}
				}
			} else {
				scanSource, err = s.conn.tx.querySource(tableName)
				keyScanSource = scanSource
			}
			if err != nil {
				s.conn.db.rowLocks.releaseFrom(owner, lockMark)
				return nil, err
			}

			candidatePKs, err := s.collectCandidateRowLockPKs(sel, pkPaths, state.limits.MaxKeyBytes, keyScanSource, args)
			if err != nil {
				s.conn.db.rowLocks.releaseFrom(owner, lockMark)
				return nil, err
			}

			if hook := rowLockBeforeAcquireHook; hook != nil {
				hook(tableName, attempt, candidatePKs)
			}

			if sel.SkipLocked {
				lockedPKs := make([]string, 0, len(candidatePKs))
				for _, pk := range candidatePKs {
					acquired, _, _, acqErr := s.conn.db.rowLocks.acquire(
						ctx, owner, tableName, pk, mode, false, true,
					)
					if acqErr != nil {
						s.conn.db.rowLocks.releaseFrom(owner, lockMark)
						return nil, acqErr
					}
					if !acquired {
						continue
					}
					lockedPKs = append(lockedPKs, pk)
					if hasLimit && int64(len(lockedPKs)) >= offsetVal+limitVal {
						break
					}
				}
				if len(lockedPKs) == 0 {
					s.conn.db.rowLocks.releaseFrom(owner, lockMark)
					emptySrc, srcErr := s.emptyRowLockSource()
					if srcErr != nil {
						return nil, srcErr
					}
					cursor, runErr := s.query.RunInto(&s.conn.exec, emptySrc, args)
					if runErr != nil {
						return nil, runErr
					}
					s.conn.open = true
					return s.conn.resetRows(s, cursor, nil), nil
				}
				// EvalPlanQual: if any commit touched this table between snapRev
				// and acquiring our row lock(s), refresh our Read Committed
				// snapshot while STILL holding the lock(s) and re-evaluate the
				// query against the locked row(s). Any locked row that no longer
				// satisfies WHERE is released cleanly.
				refreshed := false
				if s.conn.tx.isolation == IsolationReadCommitted {
					s.conn.db.rlockSettledConflicts()
					changed := state.incarnation.conflicts.changedSince(snapRev)
					s.conn.db.mu.RUnlock()
					if changed {
						if err := s.conn.tx.beginQueryStatement(ctx, s); err != nil {
							s.conn.db.rowLocks.releaseFrom(owner, lockMark)
							return nil, err
						}
						state = s.conn.tx.tables[tableName]
						refreshed = true
					}
				} else if state.conflicts != nil && len(lockedPKs) > 0 {
					// Under REPEATABLE READ / SERIALIZABLE, if a concurrent
					// transaction modified any of the locked rows after our
					// snapshot began, report a serialization conflict instead
					// of returning a stale row version.
					s.conn.db.rlockSettledConflicts()
					_, _, conflict := state.conflicts.conflict(state.conflictRevision, lockedPKs)
					s.conn.db.mu.RUnlock()
					if conflict {
						s.conn.db.rowLocks.releaseFrom(owner, lockMark)
						return nil, fmt.Errorf(
							"%w: could not serialize access due to concurrent update on %q",
							ErrTransactionConflict, tableName,
						)
					}
				}
				var (
					finalSource    query.Source
					srcErr         error
					usedPointBound bool
				)
				if s.transactionRequiresCatalogSource() {
					finalSource, srcErr = s.conn.materializeTransactionLockedJoinSource(
						ctx, s.conn.tx, drivingTable, tableName, lockedPKs, s.dependencies,
					)
				} else {
					finalSource, srcErr = s.conn.pointTransactionSource(
						ctx, state, lockedPKs, s.views == nil && !s.query.RequiresCatalog(),
					)
					usedPointBound = srcErr == nil
					if srcErr == nil && s.query.UsesFullText() {
						finalSource = finalSource.WithFullTextSnapshot(state.snapshot)
					}
				}
				if srcErr != nil {
					s.conn.db.rowLocks.releaseFrom(owner, lockMark)
					return nil, srcErr
				}
				if refreshed {
					evalSource := finalSource
					if s.transactionRequiresCatalogSource() && drivingTable != tableName {
						evalSource, srcErr = s.conn.materializeTransactionLockedJoinSource(
							ctx, s.conn.tx, tableName, tableName, lockedPKs, s.dependencies,
						)
						if srcErr != nil {
							s.conn.db.rowLocks.releaseFrom(owner, lockMark)
							return nil, srcErr
						}
					}
					s.bindTransactionFullTextOverlay(state)
					survivingPKs, evalErr := s.collectCandidateRowLockPKs(sel, pkPaths, state.limits.MaxKeyBytes, evalSource, args)
					s.conn.exec.BindPointFullTextOverlay(nil)
					if evalErr != nil {
						if usedPointBound {
							s.conn.pointSource.Bind(nil)
						}
						s.conn.db.rowLocks.releaseFrom(owner, lockMark)
						return nil, evalErr
					}
					if len(survivingPKs) < len(lockedPKs) {
						if usedPointBound {
							s.conn.pointSource.Bind(nil)
						}
						// One or more locked rows were modified by a concurrent commit
						// and no longer satisfy WHERE; release all locks acquired in
						// this attempt and rescan fresh rows.
						s.conn.db.rowLocks.releaseFrom(owner, lockMark)
						continue
					}
				}
				s.bindTransactionFullTextOverlay(state)
				cursor, runErr := s.query.RunInto(&s.conn.exec, finalSource, args)
				s.conn.exec.BindPointFullTextOverlay(nil)
				if usedPointBound {
					s.conn.pointSource.Bind(nil)
				}
				if runErr != nil {
					s.conn.db.rowLocks.releaseFrom(owner, lockMark)
					return nil, runErr
				}
				if err := contextCheckpoint(ctx); err != nil {
					s.conn.db.rowLocks.releaseFrom(owner, lockMark)
					return nil, err
				}
				s.conn.open = true
				return s.conn.resetRows(s, cursor, nil), nil
			}

			// Reconcile any locks acquired on a prior Read Committed retry
			// iteration: drop locks for rows that no longer match WHERE.
			if len(owner.rowLocks) > lockMark {
				var keep bytemap.Set
				keep.Reserve(len(candidatePKs))
				for _, pk := range candidatePKs {
					keep.AddString(pk)
				}
				s.conn.db.rowLocks.releaseExcept(owner, lockMark, tableName, &keep)
			}

			// Blocking or NOWAIT lock acquisition.
			anyWaited := false
			anyTransitioned := false
			for _, pk := range candidatePKs {
				_, waited, transitioned, acqErr := s.conn.db.rowLocks.acquire(
					ctx, owner, tableName, pk, mode, sel.NoWait, false,
				)
				if acqErr != nil {
					s.conn.db.rowLocks.releaseFrom(owner, lockMark)
					return nil, acqErr
				}
				if waited {
					anyWaited = true
				}
				if transitioned {
					anyTransitioned = true
				}
			}
			if s.conn.tx.isolation == IsolationReadCommitted {
				// Even if lock acquisition did not block (waited == false), a
				// concurrent transaction may have committed and released its
				// row lock between snapRev (before beginQueryStatement) and
				// acquire(). Re-evaluate against a fresh Read Committed
				// snapshot while holding our row locks so we never return a
				// stale row version.
				changed := anyWaited
				if !changed && (attempt == 0 || anyTransitioned) && state.incarnation != nil && len(candidatePKs) > 0 {
					s.conn.db.rlockSettledConflicts()
					changed = state.incarnation.conflicts.changedSince(snapRev)
					s.conn.db.mu.RUnlock()
				}
				if changed {
					continue
				}
			} else if state.conflicts != nil && len(candidatePKs) > 0 {
				// Under REPEATABLE READ / SERIALIZABLE, if a concurrent
				// transaction modified any of the locked rows after our snapshot
				// began (whether or not lock acquisition blocked), report a
				// serialization conflict instead of returning a stale row version.
				s.conn.db.rlockSettledConflicts()
				_, _, conflict := state.conflicts.conflict(state.conflictRevision, candidatePKs)
				s.conn.db.mu.RUnlock()
				if conflict {
					s.conn.db.rowLocks.releaseFrom(owner, lockMark)
					return nil, fmt.Errorf(
						"%w: could not serialize access due to concurrent update on %q",
						ErrTransactionConflict, tableName,
					)
				}
			}

			cursor, runErr := s.query.RunInto(&s.conn.exec, scanSource, args)
			if runErr != nil {
				s.conn.db.rowLocks.releaseFrom(owner, lockMark)
				return nil, runErr
			}
			if err := contextCheckpoint(ctx); err != nil {
				s.conn.db.rowLocks.releaseFrom(owner, lockMark)
				return nil, err
			}
			s.conn.open = true
			return s.conn.resetRows(s, cursor, nil), nil
		}

		// Autocommit path: snapshot the table under db.mu.RLock(), acquire
		// temporary locks for the duration of the statement, and release on return.
		if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
			return nil, err
		}
		if err := s.validateViewDependenciesLocked(); err != nil {
			s.conn.db.mu.RUnlock()
			return nil, err
		}
		t, ok := s.conn.db.tables[tableName]
		if !ok {
			s.conn.db.mu.RUnlock()
			return nil, s.missingDependency(tableName, false)
		}
		if t.meta.isUnpopulatedMatView() {
			s.conn.db.mu.RUnlock()
			return nil, fmt.Errorf(
				"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
				ErrMaterializedViewNotPopulated, tableName,
			)
		}
		pkPaths := tablePrimaryKeyPointers(t.meta)
		maxKeyBytes := t.collection.MaxKeyBytes()
		snap, snapErr := t.collection.Snapshot()
		s.conn.db.mu.RUnlock()
		if snapErr != nil {
			return nil, snapErr
		}

		var (
			scanSource    query.Source
			keyScanSource query.Source
			err           error
		)
		if s.query.RequiresCatalog() {
			keyScanSource, err = s.conn.materializeAutocommitLockedJoinSource(ctx, tableName, tableName, nil, s.dependencies)
			if err == nil {
				if drivingTable == tableName {
					scanSource = keyScanSource
				} else {
					scanSource, err = s.conn.materializeAutocommitLockedJoinSource(ctx, drivingTable, tableName, nil, s.dependencies)
				}
			}
			if err != nil {
				_ = snap.Close()
				return nil, err
			}
		} else {
			scanSource = query.FromFile(snap)
			keyScanSource = scanSource
		}
		candidatePKs, err := s.collectCandidateRowLockPKs(sel, pkPaths, maxKeyBytes, keyScanSource, args)
		if err != nil {
			_ = snap.Close()
			return nil, err
		}

		if sel.SkipLocked {
			lockedPKs := make([]string, 0, len(candidatePKs))
			for _, pk := range candidatePKs {
				acquired, _, _, acqErr := s.conn.db.rowLocks.acquire(
					ctx, owner, tableName, pk, mode, false, true,
				)
				if acqErr != nil {
					_ = snap.Close()
					return nil, acqErr
				}
				if !acquired {
					continue
				}
				lockedPKs = append(lockedPKs, pk)
				if hasLimit && int64(len(lockedPKs)) >= offsetVal+limitVal {
					break
				}
			}
			var finalSource query.Source
			if len(lockedPKs) == 0 {
				finalSource, err = s.emptyRowLockSource()
				if err != nil {
					_ = snap.Close()
					return nil, err
				}
			} else if s.query.RequiresCatalog() {
				finalSource, err = s.conn.materializeAutocommitLockedJoinSource(ctx, drivingTable, tableName, lockedPKs, s.dependencies)
				if err != nil {
					_ = snap.Close()
					return nil, err
				}
			} else {
				finalSource, err = s.conn.pointSnapshotSource(ctx, t, snap, lockedPKs)
				if err != nil {
					_ = snap.Close()
					return nil, err
				}
				if s.query.UsesFullText() {
					// The locked rows carry no tin index; the search
					// parses against the snapshot they were read from.
					finalSource = finalSource.WithFullTextSnapshot(snap)
				}
			}
			cursor, runErr := s.query.RunInto(&s.conn.exec, finalSource, args)
			closeErr := snap.Close()
			if runErr != nil {
				return nil, errors.Join(runErr, closeErr)
			}
			if closeErr != nil {
				return nil, closeErr
			}
			s.conn.open = true
			return s.conn.resetRows(s, cursor, nil), nil
		}

		anyWaited := false
		for _, pk := range candidatePKs {
			_, waited, _, acqErr := s.conn.db.rowLocks.acquire(
				ctx, owner, tableName, pk, mode, sel.NoWait, false,
			)
			if acqErr != nil {
				_ = snap.Close()
				return nil, acqErr
			}
			if waited {
				anyWaited = true
			}
		}
		if anyWaited {
			_ = snap.Close()
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			continue
		}
		cursor, runErr := s.query.RunInto(&s.conn.exec, scanSource, args)
		closeErr := snap.Close()
		if runErr != nil {
			return nil, errors.Join(runErr, closeErr)
		}
		if closeErr != nil {
			return nil, closeErr
		}
		s.conn.open = true
		return s.conn.resetRows(s, cursor, nil), nil
	}

	s.conn.db.rowLocks.releaseFrom(owner, lockMark)
	return nil, errors.New("vibedb: SELECT FOR UPDATE exceeded Read Committed re-evaluation limit")
}

func (s *stmt) emptyRowLockSource() (query.Source, error) {
	if !s.query.RequiresCatalog() {
		return query.FromSnapshot(store.Snapshot{}), nil
	}
	var db store.Database
	var seen bytemap.Set
	seen.Reserve(len(s.dependencies) + 1)
	if col := s.query.Table(); col != "" {
		seen.AddString(col)
		if _, err := db.CreateTable(col, store.Options{}); err != nil {
			return query.Source{}, err
		}
	}
	for _, dep := range s.dependencies {
		if !seen.AddString(dep.name) {
			continue
		}
		if _, err := db.CreateTable(dep.name, store.Options{}); err != nil {
			return query.Source{}, err
		}
	}
	return query.FromDatabase(db.Snapshot(), s.query.Table()), nil
}

func (c *conn) materializeTransactionLockedJoinSource(
	ctx context.Context,
	transaction *tx,
	driving string,
	lockTable string,
	lockedPKs []string,
	dependencies []physicalDependency,
) (query.Source, error) {
	var allowed bytemap.Set
	allowed.Reserve(len(lockedPKs))
	for _, pk := range lockedPKs {
		allowed.AddString(pk)
	}
	rows := func(visit joinRowVisitor) error {
		if transaction.done {
			return fmt.Errorf("vibedb: transaction is finished")
		}
		for _, dependency := range dependencies {
			state, ok := transaction.tables[dependency.name]
			if !ok {
				return missingTableDependency(dependency.name, dependency.pos, true)
			}
			restrict := dependency.name == lockTable
			if state.snapshot != nil {
				if err := rangeTableSnapshotRaw(state.incarnation, state.snapshot, state.limits.MaxKeyBytes, func(key, document []byte) error {
					if err := ctx.Err(); err != nil {
						return err
					}
					if restrict && !allowed.Has(key) {
						return nil
					}
					if shadowed := state.writes.has(string(key)); shadowed {
						return nil
					}
					if !state.Keep(key) {
						return nil
					}
					return visit(dependency.name, key, document)
				}); err != nil {
					return err
				}
			}
			for wi := range state.writes.count() {
				key, mutation := state.writes.at(wi)
				if err := ctx.Err(); err != nil {
					return err
				}
				if restrict && !allowed.HasString(key) {
					continue
				}
				if mutation.remove {
					continue
				}
				if err := visit(dependency.name, []byte(key), mutation.document()); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return c.materializeJoinRows(dependencies, driving, rows)
}

func (c *conn) materializeAutocommitLockedJoinSource(
	ctx context.Context,
	driving string,
	lockTable string,
	lockedPKs []string,
	dependencies []physicalDependency,
) (query.Source, error) {
	var allowed *bytemap.Set
	if lockedPKs != nil {
		allowed = bytemap.NewSet(len(lockedPKs))
		for _, pk := range lockedPKs {
			allowed.AddString(pk)
		}
	}
	rows := func(visit joinRowVisitor) error {
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return err
		}
		snaps := make([]*durable.Snapshot, 0, len(dependencies))
		tables := make([]*table, 0, len(dependencies))
		maxKeys := make([]int, 0, len(dependencies))
		names := make([]string, 0, len(dependencies))
		for _, dep := range dependencies {
			t, ok := c.db.tables[dep.name]
			if !ok {
				for _, s := range snaps {
					_ = s.Close()
				}
				c.db.mu.RUnlock()
				return missingTableDependency(dep.name, dep.pos, false)
			}
			snap, err := t.collection.Snapshot()
			if err != nil {
				for _, s := range snaps {
					_ = s.Close()
				}
				c.db.mu.RUnlock()
				return err
			}
			snaps = append(snaps, snap)
			tables = append(tables, t)
			maxKeys = append(maxKeys, t.collection.MaxKeyBytes())
			names = append(names, dep.name)
		}
		c.db.mu.RUnlock()

		defer func() {
			for _, s := range snaps {
				_ = s.Close()
			}
		}()

		for i, snap := range snaps {
			name := names[i]
			restrict := allowed != nil && name == lockTable
			if err := rangeTableSnapshotRaw(tables[i], snap, maxKeys[i], func(key, document []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				if restrict && !allowed.Has(key) {
					return nil
				}
				return visit(name, key, document)
			}); err != nil {
				return err
			}
		}
		return nil
	}
	return c.materializeJoinRows(dependencies, driving, rows)
}

// bindTransactionFullTextOverlay lets the next execution's search over rows
// re-read by primary key see the transaction's staged text. A transaction
// with nothing staged parses against its snapshot alone.
func (s *stmt) bindTransactionFullTextOverlay(state *txTable) {
	if state.snapshot == nil || !s.query.UsesFullText() {
		return
	}
	if state.truncated || state.writes.count() != 0 ||
		(state.readCut != nil && !state.readCut.FullOwnership()) {
		s.conn.exec.BindPointFullTextOverlay(state)
	}
}

func (c *conn) pointSnapshotSource(
	ctx context.Context,
	t *table,
	snap *durable.Snapshot,
	keys []string,
) (query.Source, error) {
	c.pointDocs.Reset()
	document := c.pointRaw[:0]
	for _, key := range keys {
		if err := contextCheckpoint(ctx); err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			return query.Source{}, err
		}
		var found bool
		var err error
		document, found, err = snapshotAppendRawForTable(t, snap, document[:0], []byte(key))
		if err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			return query.Source{}, err
		}
		if found {
			if _, err := c.pointDocs.Append(document); err != nil {
				c.pointRaw = document
				c.pointDocs.Reset()
				return query.Source{}, err
			}
		}
	}
	c.pointRaw = document
	return query.FromSegment(&c.pointDocs), nil
}

func (s *stmt) collectCandidateRowLockPKs(
	sel *sqlast.SelectStmt,
	pkPaths []string,
	maxKeyBytes int,
	source query.Source,
	args []any,
) ([]string, error) {
	keySel := *sel
	keySel.LockMode = sqlast.RowLockNone
	keySel.SkipLocked = false
	keySel.NoWait = false
	if sel.SkipLocked {
		keySel.Limit = nil
		keySel.Offset = nil
	}
	origColCount := len(sel.Columns)
	cols := make([]sqlast.ResultColumn, origColCount+len(pkPaths))
	copy(cols, sel.Columns)
	for i, ptr := range pkPaths {
		segs := parsePrimaryPointerSegments(ptr)
		cols[origColCount+i] = sqlast.ResultColumn{
			Path: &sqlast.PathExpr{
				Source:   0,
				Segments: segs,
			},
			Alias: fmt.Sprintf("__vibedb_lock_pk_%d", i),
		}
	}
	keySel.Columns = cols

	keyStmt, err := query.PrepareParsedStatement(s.text, &keySel)
	if err != nil {
		return nil, err
	}
	defer keyStmt.Release()

	cursor, err := keyStmt.RunInto(&s.conn.exec, source, args)
	if err != nil {
		return nil, err
	}
	var (
		pks []string
		buf [128]byte
	)
	for cursor.Next() {
		keyBytes := buf[:0]
		ok := true
		for i := range pkPaths {
			cell := cursor.Cell(origColCount + i)
			var matchable bool
			keyBytes, matchable, err = appendCellPrimaryKey(keyBytes, cell, maxKeyBytes-len(keyBytes))
			if err != nil {
				return nil, err
			}
			if !matchable {
				ok = false
				break
			}
		}
		if ok {
			pks = append(pks, string(keyBytes))
		}
	}
	return pks, nil
}

func parsePrimaryPointerSegments(ptr string) []sqlast.Segment {
	trimmed := strings.TrimPrefix(ptr, "/")
	if trimmed == "" {
		return nil
	}
	parts := strings.Split(trimmed, "/")
	segs := make([]sqlast.Segment, len(parts))
	for i, part := range parts {
		unescaped := strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
		segs[i] = sqlast.Segment{Key: unescaped}
	}
	return segs
}

func appendCellPrimaryKey(dst []byte, cell query.Cell, maxKeyBytes int) ([]byte, bool, error) {
	switch cell.Kind() {
	case query.TypeString:
		// TextBytes is the decoded string; Cell.String is the JSON
		// spelling, quotes included, which encodes a different key.
		text, _ := cell.TextBytes()
		return appendBoundedPrimaryScalarKey(dst, text, maxKeyBytes)
	case query.TypeNumber:
		if n, ok := cell.Int64(); ok {
			return appendBoundedPrimaryScalarKey(dst, n, maxKeyBytes)
		}
		if f, ok := cell.Float64(); ok {
			return appendBoundedPrimaryScalarKey(dst, f, maxKeyBytes)
		}
		return dst, false, nil
	case query.TypeBool:
		b, ok := cell.Bool()
		if !ok {
			return dst, false, nil
		}
		return appendBoundedPrimaryScalarKey(dst, b, maxKeyBytes)
	default:
		return dst, false, nil
	}
}

func evalRowLockBound(op *sqlast.Operand, args []any) (int64, bool, error) {
	if op == nil {
		return 0, false, nil
	}
	switch op.Kind {
	case sqlast.OperandNumber:
		v, err := strconv.ParseInt(op.Text, 10, 64)
		if err != nil {
			return 0, false, fmt.Errorf("vibedb: invalid LIMIT/OFFSET %q: %w", op.Text, err)
		}
		return v, true, nil
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return 0, false, fmt.Errorf("vibedb: LIMIT/OFFSET parameter %d out of range", op.Ordinal+1)
		}
		switch v := args[op.Ordinal].(type) {
		case int64:
			return v, true, nil
		case int:
			return int64(v), true, nil
		case int32:
			return int64(v), true, nil
		case float64:
			return int64(v), true, nil
		case nil:
			return 0, false, nil
		default:
			return 0, false, fmt.Errorf("vibedb: invalid LIMIT/OFFSET parameter type %T", v)
		}
	default:
		return 0, false, nil
	}
}
