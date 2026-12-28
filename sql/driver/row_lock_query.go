package driver

import (
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
)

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
				if t := s.conn.db.tables.get(tableName); t != nil {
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
			state, ok := s.conn.tx.tables.find(tableName)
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

			pkPaths := state.incarnation.meta.primaryKeyPointers()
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
						state = s.conn.tx.tables.get(tableName)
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
		t, ok := s.conn.db.tables.find(tableName)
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
		pkPaths := t.meta.primaryKeyPointers()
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
