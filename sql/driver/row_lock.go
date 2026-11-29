package driver

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

type rowLockKey struct {
	table string
	pk    string
}

type rowLockEntry struct {
	exclusive *tx
	shared    []*tx
	waitCh    chan struct{}
}

// rowLockTable coordinates PostgreSQL SELECT ... FOR UPDATE / FOR SHARE row
// locks across concurrent transactions. Its mutex is never held while waiting
// on a conflicting lock, and every transaction releases its held locks in
// tx.finish() (both COMMIT and ROLLBACK).
type rowLockTable struct {
	mu      sync.Mutex
	entries map[rowLockKey]*rowLockEntry
}

func (rl *rowLockTable) acquire(
	ctx context.Context,
	owner *tx,
	table string,
	pk string,
	exclusive bool,
	noWait bool,
	skipLocked bool,
) (acquired bool, waited bool, transitioned bool, err error) {
	key := rowLockKey{table: table, pk: pk}
	for {
		if err := ctx.Err(); err != nil {
			return false, waited, false, err
		}
		rl.mu.Lock()
		if rl.entries == nil {
			rl.entries = make(map[rowLockKey]*rowLockEntry)
		}
		entry := rl.entries[key]
		if entry == nil {
			entry = &rowLockEntry{}
			rl.entries[key] = entry
		}
		if exclusive {
			if entry.exclusive == owner {
				rl.mu.Unlock()
				return true, waited, false, nil
			}
			canAcquire := entry.exclusive == nil &&
				(len(entry.shared) == 0 || (len(entry.shared) == 1 && entry.shared[0] == owner))
			if canAcquire {
				hadShared := len(entry.shared) == 1 && entry.shared[0] == owner
				entry.shared = nil
				entry.exclusive = owner
				if !hadShared {
					owner.rowLocks = append(owner.rowLocks, key)
				}
				rl.mu.Unlock()
				return true, waited, true, nil
			}
		} else {
			if entry.exclusive == owner || containsTx(entry.shared, owner) {
				rl.mu.Unlock()
				return true, waited, false, nil
			}
			if entry.exclusive == nil {
				entry.shared = append(entry.shared, owner)
				owner.rowLocks = append(owner.rowLocks, key)
				rl.mu.Unlock()
				return true, waited, true, nil
			}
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
	rl.mu.Lock()
	for i := startIdx; i < len(owner.rowLocks); i++ {
		key := owner.rowLocks[i]
		entry := rl.entries[key]
		if entry == nil {
			continue
		}
		changed := false
		if entry.exclusive == owner {
			entry.exclusive = nil
			changed = true
		}
		if idx := indexOfTx(entry.shared, owner); idx >= 0 {
			last := len(entry.shared) - 1
			entry.shared[idx] = entry.shared[last]
			entry.shared[last] = nil
			entry.shared = entry.shared[:last]
			changed = true
		}
		if changed {
			if entry.waitCh != nil {
				close(entry.waitCh)
				entry.waitCh = nil
			}
			if entry.exclusive == nil && len(entry.shared) == 0 {
				delete(rl.entries, key)
			}
		}
	}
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
	keep map[string]struct{},
) {
	if owner == nil || startIdx >= len(owner.rowLocks) {
		return
	}
	rl.mu.Lock()
	writeIdx := startIdx
	for i := startIdx; i < len(owner.rowLocks); i++ {
		key := owner.rowLocks[i]
		if key.table == table {
			if _, ok := keep[key.pk]; ok {
				owner.rowLocks[writeIdx] = key
				writeIdx++
				continue
			}
		}
		entry := rl.entries[key]
		if entry != nil {
			changed := false
			if entry.exclusive == owner {
				entry.exclusive = nil
				changed = true
			}
			if idx := indexOfTx(entry.shared, owner); idx >= 0 {
				last := len(entry.shared) - 1
				entry.shared[idx] = entry.shared[last]
				entry.shared[last] = nil
				entry.shared = entry.shared[:last]
				changed = true
			}
			if changed {
				if entry.waitCh != nil {
					close(entry.waitCh)
					entry.waitCh = nil
				}
				if entry.exclusive == nil && len(entry.shared) == 0 {
					delete(rl.entries, key)
				}
			}
		}
	}
	clear(owner.rowLocks[writeIdx:])
	owner.rowLocks = owner.rowLocks[:writeIdx]
	rl.mu.Unlock()
}

func containsTx(list []*tx, target *tx) bool {
	return indexOfTx(list, target) >= 0
}

func indexOfTx(list []*tx, target *tx) int {
	for i, item := range list {
		if item == target {
			return i
		}
	}
	return -1
}

const maxRowLockReadCommittedRetries = 64

// rowLockBeforeAcquireHook is nil in production; white-box tests set it to
// deterministically interleave concurrent commits between statement snapshot
// capture (beginQueryStatement) and rowLocks.acquire.
var rowLockBeforeAcquireHook func(table string, attempt int, candidatePKs []string)

func (s *stmt) queryLockedRows(ctx context.Context, args []any) (*rows, error) {
	sel := s.tree.Select
	exclusive := sel.LockMode == sqlast.RowLockUpdate || sel.LockMode == sqlast.RowLockNoKeyUpdate
	if s.conn.tx != nil && s.conn.tx.readOnly && exclusive {
		return nil, ErrReadOnlyTransaction
	}

	drivingTable := s.query.Collection()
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
						ctx, owner, tableName, pk, exclusive, false, true,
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
					s.conn.db.mu.RLock()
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
					s.conn.db.mu.RLock()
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
					survivingPKs, evalErr := s.collectCandidateRowLockPKs(sel, pkPaths, state.limits.MaxKeyBytes, evalSource, args)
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
				cursor, runErr := s.query.RunInto(&s.conn.exec, finalSource, args)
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
				keep := make(map[string]struct{}, len(candidatePKs))
				for _, pk := range candidatePKs {
					keep[pk] = struct{}{}
				}
				s.conn.db.rowLocks.releaseExcept(owner, lockMark, tableName, keep)
			}

			// Blocking or NOWAIT lock acquisition.
			anyWaited := false
			anyTransitioned := false
			for _, pk := range candidatePKs {
				_, waited, transitioned, acqErr := s.conn.db.rowLocks.acquire(
					ctx, owner, tableName, pk, exclusive, sel.NoWait, false,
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
					s.conn.db.mu.RLock()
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
				s.conn.db.mu.RLock()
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
					ctx, owner, tableName, pk, exclusive, false, true,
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
				ctx, owner, tableName, pk, exclusive, sel.NoWait, false,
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
	seen := make(map[string]struct{}, len(s.dependencies)+1)
	if col := s.query.Collection(); col != "" {
		seen[col] = struct{}{}
		if _, err := db.CreateCollection(col, store.Options{}); err != nil {
			return query.Source{}, err
		}
	}
	for _, dep := range s.dependencies {
		if _, dup := seen[dep.name]; dup {
			continue
		}
		seen[dep.name] = struct{}{}
		if _, err := db.CreateCollection(dep.name, store.Options{}); err != nil {
			return query.Source{}, err
		}
	}
	return query.FromDatabase(db.Snapshot(), s.query.Collection()), nil
}

func (c *conn) materializeTransactionLockedJoinSource(
	ctx context.Context,
	transaction *tx,
	driving string,
	lockTable string,
	lockedPKs []string,
	dependencies []physicalDependency,
) (query.Source, error) {
	allowed := make(map[string]struct{}, len(lockedPKs))
	for _, pk := range lockedPKs {
		allowed[pk] = struct{}{}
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
					if restrict {
						if _, ok := allowed[string(key)]; !ok {
							return nil
						}
					}
					if _, shadowed := state.pending[string(key)]; shadowed {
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
			for _, key := range state.order {
				if err := ctx.Err(); err != nil {
					return err
				}
				if restrict {
					if _, ok := allowed[key]; !ok {
						continue
					}
				}
				mutation := state.pending[key]
				if mutation.remove {
					continue
				}
				if err := visit(dependency.name, []byte(key), mutation.document); err != nil {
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
	var allowed map[string]struct{}
	if lockedPKs != nil {
		allowed = make(map[string]struct{}, len(lockedPKs))
		for _, pk := range lockedPKs {
			allowed[pk] = struct{}{}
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
				if restrict {
					if _, ok := allowed[string(key)]; !ok {
						return nil
					}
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
		return appendBoundedPrimaryScalarKey(dst, cell.String(), maxKeyBytes)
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
