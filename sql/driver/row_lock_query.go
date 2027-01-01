package driver

import (
	"context"
	"errors"
	"fmt"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibekit/bytemap"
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
			return s.runEmptyRowLockQuery(args)
		}
	}

	lockMark := len(owner.rowLocks)

	if len(sel.From) > 1 {
		targets, terr := resolveRowLockTargets(sel)
		if terr != nil {
			return nil, terr
		}
		if len(targets) > 0 {
			return s.queryLockedJoinRows(ctx, args, sel, mode, drivingTable, targets, owner, autocommit, lockMark, hasLimit, limitVal, offsetVal)
		}
	} else if pm, isPart := s.isPartitionedParentTable(tableName); isPart {
		return s.queryLockedPartitionedRows(ctx, args, sel, mode, tableName, pm, owner, autocommit, lockMark, hasLimit, limitVal, offsetVal)
	}

	for attempt := 0; attempt < maxRowLockReadCommittedRetries; attempt++ {
		if err := contextCheckpoint(ctx); err != nil {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			return nil, err
		}
		var (
			res   *rows
			retry bool
			err   error
		)
		if !autocommit {
			res, retry, err = s.queryLockedRowsTxAttempt(ctx, args, sel, mode, drivingTable, tableName, owner, lockMark, attempt, hasLimit, limitVal, offsetVal)
		} else {
			res, retry, err = s.queryLockedRowsAutocommitAttempt(ctx, args, sel, mode, drivingTable, tableName, owner, lockMark, hasLimit, limitVal, offsetVal)
		}
		if err != nil {
			return nil, err
		}
		if !retry {
			return res, nil
		}
	}

	s.conn.db.rowLocks.releaseFrom(owner, lockMark)
	return nil, errors.New("vibedb: SELECT FOR UPDATE exceeded Read Committed re-evaluation limit")
}

func (s *stmt) acquireSkipLockedPKs(
	ctx context.Context, owner *tx, tableName string, candidatePKs []string,
	mode rowLockMode, hasLimit bool, limitCap int64,
) ([]string, error) {
	lockedPKs := make([]string, 0, len(candidatePKs))
	for _, pk := range candidatePKs {
		acquired, _, _, acqErr := s.conn.db.rowLocks.acquire(
			ctx, owner, tableName, pk, mode, false, true,
		)
		if acqErr != nil {
			return nil, acqErr
		}
		if !acquired {
			continue
		}
		lockedPKs = append(lockedPKs, pk)
		if hasLimit && int64(len(lockedPKs)) >= limitCap {
			break
		}
	}
	return lockedPKs, nil
}

func (s *stmt) queryLockedRowsTxAttempt(
	ctx context.Context, args []any, sel *sqlast.SelectStmt, mode rowLockMode,
	drivingTable, tableName string, owner *tx, lockMark, attempt int,
	hasLimit bool, limitVal, offsetVal int64,
) (*rows, bool, error) {
	// Observe the table's conflict revision BEFORE capturing the statement
	// snapshot so any commit between snapshot capture and row-lock acquisition
	// is guaranteed to be detected.
	var snapRev uint64
	if s.conn.tx.isolation == IsolationReadCommitted {
		snapRev = s.conn.db.observeTableConflict(tableName)
	}
	if err := s.conn.tx.beginQueryStatement(ctx, s); err != nil {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, err
	}
	if err := s.validateTransactionViewDependencies(); err != nil {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, err
	}
	state, ok := s.conn.tx.tables.find(tableName)
	if !ok {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, s.missingDependency(tableName, true)
	}
	if state.incarnation != nil && state.incarnation.meta.isUnpopulatedMatView() {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, fmt.Errorf(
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
		return nil, false, err
	}

	candidatePKs, err := s.collectCandidateRowLockPKs(sel, pkPaths, state.limits.MaxKeyBytes, keyScanSource, args)
	if err != nil {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, err
	}

	if hook := rowLockBeforeAcquireHook; hook != nil {
		hook(tableName, attempt, candidatePKs)
	}

	if sel.SkipLocked {
		return s.querySkipLockedTx(ctx, args, sel, mode, drivingTable, tableName, owner, lockMark, state, pkPaths, candidatePKs, snapRev, hasLimit, offsetVal+limitVal)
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
			return nil, false, acqErr
		}
		if waited {
			anyWaited = true
		}
		if transitioned {
			anyTransitioned = true
		}
	}
	if s.conn.tx.isolation == IsolationReadCommitted {
		changed := anyWaited
		if !changed && (attempt == 0 || anyTransitioned) && state.incarnation != nil && len(candidatePKs) > 0 {
			s.conn.db.rlockSettledConflicts()
			changed = state.incarnation.conflicts.changedSince(snapRev)
			s.conn.db.mu.RUnlock()
		}
		if changed {
			return nil, true, nil
		}
	} else if err := s.checkRowLockSerializableConflict(state, tableName, candidatePKs); err != nil {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, err
	}

	cursor, runErr := s.query.RunInto(&s.conn.exec, scanSource, args)
	if runErr != nil {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, runErr
	}
	if err := contextCheckpoint(ctx); err != nil {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, err
	}
	s.conn.open = true
	return s.conn.resetRows(s, cursor, nil), false, nil
}

func (s *stmt) querySkipLockedTx(
	ctx context.Context, args []any, sel *sqlast.SelectStmt, mode rowLockMode,
	drivingTable, tableName string, owner *tx, lockMark int, state *txTable,
	pkPaths []string, candidatePKs []string, snapRev uint64,
	hasLimit bool, limitCap int64,
) (*rows, bool, error) {
	lockedPKs, acqErr := s.acquireSkipLockedPKs(ctx, owner, tableName, candidatePKs, mode, hasLimit, limitCap)
	if acqErr != nil {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, acqErr
	}
	if len(lockedPKs) == 0 {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		res, err := s.runEmptyRowLockQuery(args)
		return res, false, err
	}
	refreshed := false
	if s.conn.tx.isolation == IsolationReadCommitted {
		s.conn.db.rlockSettledConflicts()
		changed := state.incarnation.conflicts.changedSince(snapRev)
		s.conn.db.mu.RUnlock()
		if changed {
			if err := s.conn.tx.beginQueryStatement(ctx, s); err != nil {
				s.conn.db.rowLocks.releaseFrom(owner, lockMark)
				return nil, false, err
			}
			state = s.conn.tx.tables.get(tableName)
			refreshed = true
		}
	} else if err := s.checkRowLockSerializableConflict(state, tableName, lockedPKs); err != nil {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, err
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
		return nil, false, srcErr
	}
	if refreshed {
		evalSource := finalSource
		if s.transactionRequiresCatalogSource() && drivingTable != tableName {
			evalSource, srcErr = s.conn.materializeTransactionLockedJoinSource(
				ctx, s.conn.tx, tableName, tableName, lockedPKs, s.dependencies,
			)
			if srcErr != nil {
				s.conn.db.rowLocks.releaseFrom(owner, lockMark)
				return nil, false, srcErr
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
			return nil, false, evalErr
		}
		if len(survivingPKs) < len(lockedPKs) {
			if usedPointBound {
				s.conn.pointSource.Bind(nil)
			}
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			return nil, true, nil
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
		return nil, false, runErr
	}
	if err := contextCheckpoint(ctx); err != nil {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, err
	}
	s.conn.open = true
	return s.conn.resetRows(s, cursor, nil), false, nil
}

func (s *stmt) queryLockedRowsAutocommitAttempt(
	ctx context.Context, args []any, sel *sqlast.SelectStmt, mode rowLockMode,
	drivingTable, tableName string, owner *tx, lockMark int,
	hasLimit bool, limitVal, offsetVal int64,
) (*rows, bool, error) {
	if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
		return nil, false, err
	}
	if err := s.validateViewDependenciesLocked(); err != nil {
		s.conn.db.mu.RUnlock()
		return nil, false, err
	}
	t, ok := s.conn.db.tables.find(tableName)
	if !ok {
		s.conn.db.mu.RUnlock()
		return nil, false, s.missingDependency(tableName, false)
	}
	if t.meta.isUnpopulatedMatView() {
		s.conn.db.mu.RUnlock()
		return nil, false, fmt.Errorf(
			"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
			ErrMaterializedViewNotPopulated, tableName,
		)
	}
	pkPaths := t.meta.primaryKeyPointers()
	maxKeyBytes := t.collection.MaxKeyBytes()
	snap, snapErr := t.collection.Snapshot()
	s.conn.db.mu.RUnlock()
	if snapErr != nil {
		return nil, false, snapErr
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
			return nil, false, err
		}
	} else {
		scanSource = query.FromFile(snap)
		keyScanSource = scanSource
	}
	candidatePKs, err := s.collectCandidateRowLockPKs(sel, pkPaths, maxKeyBytes, keyScanSource, args)
	if err != nil {
		_ = snap.Close()
		return nil, false, err
	}

	if sel.SkipLocked {
		lockedPKs, acqErr := s.acquireSkipLockedPKs(ctx, owner, tableName, candidatePKs, mode, hasLimit, offsetVal+limitVal)
		if acqErr != nil {
			_ = snap.Close()
			return nil, false, acqErr
		}
		var finalSource query.Source
		if len(lockedPKs) == 0 {
			finalSource, err = s.emptyRowLockSource()
		} else if s.query.RequiresCatalog() {
			finalSource, err = s.conn.materializeAutocommitLockedJoinSource(ctx, drivingTable, tableName, lockedPKs, s.dependencies)
		} else {
			finalSource, err = s.conn.pointSnapshotSource(ctx, t, snap, lockedPKs)
			if err == nil && s.query.UsesFullText() {
				finalSource = finalSource.WithFullTextSnapshot(snap)
			}
		}
		if err != nil {
			_ = snap.Close()
			return nil, false, err
		}
		cursor, runErr := s.query.RunInto(&s.conn.exec, finalSource, args)
		closeErr := snap.Close()
		if runErr != nil {
			return nil, false, errors.Join(runErr, closeErr)
		}
		if closeErr != nil {
			return nil, false, closeErr
		}
		s.conn.open = true
		return s.conn.resetRows(s, cursor, nil), false, nil
	}

	anyWaited := false
	for _, pk := range candidatePKs {
		_, waited, _, acqErr := s.conn.db.rowLocks.acquire(
			ctx, owner, tableName, pk, mode, sel.NoWait, false,
		)
		if acqErr != nil {
			_ = snap.Close()
			return nil, false, acqErr
		}
		if waited {
			anyWaited = true
		}
	}
	if anyWaited {
		_ = snap.Close()
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, true, nil
	}
	cursor, runErr := s.query.RunInto(&s.conn.exec, scanSource, args)
	closeErr := snap.Close()
	if runErr != nil {
		return nil, false, errors.Join(runErr, closeErr)
	}
	if closeErr != nil {
		return nil, false, closeErr
	}
	s.conn.open = true
	return s.conn.resetRows(s, cursor, nil), false, nil
}

func (s *stmt) runEmptyRowLockQuery(args []any) (*rows, error) {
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

func (s *stmt) checkRowLockSerializableConflict(state *txTable, tableName string, pks []string) error {
	if state.conflicts == nil || len(pks) == 0 {
		return nil
	}
	s.conn.db.rlockSettledConflicts()
	_, _, conflict := state.conflicts.conflict(state.conflictRevision, pks)
	s.conn.db.mu.RUnlock()
	if conflict {
		return fmt.Errorf(
			"%w: could not serialize access due to concurrent update on %q",
			ErrTransactionConflict, tableName,
		)
	}
	return nil
}
