package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/store/durable"
)

func runtimeIsolationLevel(level sqldriver.IsolationLevel) (IsolationLevel, error) {
	switch level {
	case 0, 2: // database/sql LevelDefault and LevelReadCommitted.
		return IsolationReadCommitted, nil
	case 4, 5: // LevelRepeatableRead and LevelSnapshot.
		return IsolationRepeatableRead, nil
	case 6: // LevelSerializable.
		return IsolationSerializable, nil
	default:
		return IsolationDefault, fmt.Errorf(
			"%w %d", ErrUnsupportedIsolation, level)
	}
}

func driverIsolationLevel(level IsolationLevel) (sqldriver.IsolationLevel, error) {
	switch level {
	case IsolationDefault, IsolationReadCommitted:
		return sqldriver.IsolationLevel(2), nil
	case IsolationRepeatableRead:
		return sqldriver.IsolationLevel(4), nil
	case IsolationSerializable:
		return sqldriver.IsolationLevel(6), nil
	default:
		return 0, fmt.Errorf("%w %d", ErrUnsupportedIsolation, level)
	}
}

// refreshStatementCut replaces only the committed bases in one statement's
// executable physical dependency closure. Pending mutations and savepoint
// marks remain attached to txTable, so Read Committed sees a fresh coherent cut
// without losing its overlay. Every selected lease is staged under db.mu and
// swapped only after the complete capture and final cancellation check; a
// failure closes staging and leaves every active cut untouched.
func (t *tx) refreshStatementCut(
	ctx context.Context,
	root string,
	dependencies []physicalDependency,
	viewDependencies []viewDependency,
) error {
	return t.refreshStatementCutMode(ctx, root, dependencies, viewDependencies, false, false)
}

// refreshStatementCutMode reads root without a snapshot when the statement is
// pointOnly, and through a live snapshot, which leaves the rows of the last
// writes in memory, when rowReads says that it reads root by row, range or
// index but not by leaf.

func physicalDependencyPos(dependencies []physicalDependency, name string) int {
	for i := range dependencies {
		if dependencies[i].name == name {
			return dependencies[i].pos
		}
	}
	return 0
}

func (t *tx) checkRefreshViewDepsLocked(db *database, viewDependencies []viewDependency) error {
	if db.layoutEpoch.Load() == t.layoutEpoch {
		return nil
	}
	for i := range viewDependencies {
		dependency := &viewDependencies[i]
		changed := t.ddl != nil && t.ddl.viewChanged(dependency.name)
		if t.views.get(dependency.name) != dependency.meta ||
			(!changed && db.catalog.Views.get(dependency.name) != dependency.meta) {
			return &viewDependencyError{
				name: dependency.name, pos: dependency.pos,
				transaction: true,
			}
		}
	}
	return nil
}

func (t *tx) captureShadowRefreshTableLocked(db *database, name string, pos int) error {
	state := t.tables.get(name)
	if state == nil {
		return missingTableDependency(name, pos, true)
	}
	info, _ := t.ddl.tableInfo(name)
	if info.originName == "" {
		return nil
	}
	var base txDDLBaseTable
	if rec, ok := t.ddl.tables.get(info.originName); ok {
		base = rec.base
	}
	current := db.tables.get(info.originName)
	if current == nil || current != base.incarnation || current.schemaRev != base.schemaRev {
		return fmt.Errorf(
			"%w: table %q was dropped or replaced during a READ COMMITTED transaction",
			ErrTransactionConflict, info.originName,
		)
	}
	return nil
}

func (t *tx) captureRefreshTableLocked(
	ctx context.Context,
	db *database,
	root, name string,
	pos int,
	pointOnly, rowReads bool,
) error {
	if name == "" {
		return nil
	}
	if t.isDroppedTable(name) {
		return missingTableDependency(name, pos, true)
	}
	if t.isShadowManagedTable(name) {
		return t.captureShadowRefreshTableLocked(db, name, pos)
	}
	state := t.tables.get(name)
	if state == nil {
		state = t.refreshStaged.get(name)
	}
	if state == nil {
		layout, exists := t.tableLayoutAtBegin(name)
		if !exists {
			return missingTableDependency(name, pos, true)
		}
		if layout.limitsErr != nil {
			return layout.limitsErr
		}
		// The statement parser can recycle its identifier arena on the
		// next Exec. Retain the immutable catalog key for this transaction.
		name = layout.name
		state = t.acquireTableShell(name, layout, !t.readOnly)
		// Closed snapshot shells carry no logical read cut. Install only
		// the lease obtained for this statement.
		if state.refreshSnapshot == nil {
			state.refreshSnapshot, state.snapshot = state.snapshot, nil
		}
		if layout.incarnation.collection == nil {
			state.snapshot = nil
			state.refreshSnapshot = nil
			state.idleSnapshot = nil
		}
		t.refreshStaged.put(name, state)
	}
	if state.refreshCaptured {
		return nil
	}
	if t.mutCTECutActive && t.tables.get(name) != nil && !state.livePointCut {
		return nil
	}
	current := db.tables.get(name)
	if current == nil || current != state.incarnation {
		return fmt.Errorf(
			"%w: table %q was dropped or replaced during a READ COMMITTED transaction",
			ErrTransactionConflict, name,
		)
	}
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	collection := current.collection
	if collection == nil {
		if state.snapshot != nil {
			return fmt.Errorf(
				"%w: table %q lost its storage incarnation during a READ COMMITTED transaction",
				ErrTransactionConflict, name,
			)
		}
	} else if t.eligibleForLivePointCutLocked(db, name, state, collection, pointOnly) {
		state.refreshLivePoint = true
	} else {
		if state.refreshSnapshot == nil {
			state.refreshSnapshot = state.takeIdleSnapshot()
		}
		snapshot := collection.SnapshotInto
		if rowReads && name == root {
			snapshot = collection.SnapshotLatestInto
		}
		if err := snapshot(state.refreshSnapshot); err != nil {
			return err
		}
		state.refreshLivePoint = false
	}
	state.refreshCaptured = true
	t.refreshStates = append(t.refreshStates, state)
	return nil
}

func (t *tx) eligibleForLivePointCutLocked(
	db *database,
	name string,
	state *txTable,
	collection *durable.Table,
	pointOnly bool,
) bool {
	return pointOnly &&
		(t.tables.get(name) == nil || state.snapshot == nil) &&
		!state.truncated &&
		state.writes.count() == 0 &&
		state.copySlab == nil &&
		state.bulkStream == nil &&
		state.readCut == nil &&
		state.incarnation.meta != nil &&
		!state.incarnation.isColumnar() &&
		len(state.uniqueIndexes) == 0 &&
		len(state.incarnation.meta.ForeignKeys) == 0 &&
		!state.incarnation.meta.hasTriggerActions() &&
		!db.hasReferencingForeignKeysLocked(name) &&
		(db.rangeIdx == nil || !db.rangeIdx.hasExcludes(name)) &&
		!collection.SnapshotLagExceeded()
}

func (t *tx) installRefreshCutLocked() {
	for _, state := range t.refreshStates {
		if state.refreshLivePoint {
			if state.refreshSnapshot == nil {
				state.refreshSnapshot = state.snapshot
			} else if state.snapshot != nil {
				state.idleSnapshot = state.snapshot
			}
			state.snapshot = nil
			state.livePointCut = true
			state.refreshLivePoint = false
		} else {
			state.livePointCut = false
			state.snapshot, state.refreshSnapshot =
				state.refreshSnapshot, state.snapshot
		}
		state.refreshCaptured = false
	}
	// Sample only after the complete cut has installed, while db.mu still
	// excludes publications. New pending keys inherit this exact statement
	// observation; existing pending keys retain their earlier revision.
	for _, state := range t.refreshStates {
		if t.tables.get(state.name) == nil {
			t.ensureTables()
			if state.conflicts != nil {
				state.conflictRevision = state.conflicts.begin()
				state.statementRevision = state.conflictRevision
			}
			t.tables.set(state.name, state)
			t.attachTableToSavepoints(state)
		} else if state.conflicts != nil {
			state.statementRevision = state.conflicts.observe()
		}
		if collection := state.incarnation.collection; collection != nil {
			state.readAck = collection.TakeAck()
		}
	}
	t.refreshStaged.reset()
}

func (t *tx) refreshStatementCutMode(
	ctx context.Context,
	root string,
	dependencies []physicalDependency,
	viewDependencies []viewDependency,
	pointOnly, rowReads bool,
) error {
	if t.isolation != IsolationReadCommitted {
		return nil
	}
	if t.mutCTECutActive {
		pointOnly = false
	}
	if t.done || t.conn == nil || t.conn.db == nil {
		return errors.New("vibedb: transaction is finished")
	}
	// The statement may read rows that wait for their sync, since it waits for
	// them too once it has given up the lock.
	if err := lockWriterContext(ctx, &t.conn.db.mu); err != nil {
		return err
	}
	db := t.conn.db
	db.drainPendingConflictsLocked()
	if db.closed {
		db.mu.Unlock()
		return sqldriver.ErrBadConn
	}
	if err := db.settleCatalogLocked(); err != nil {
		db.mu.Unlock()
		return err
	}
	fail := func(primary error) error {
		cleanupErr := t.closeRefreshSnapshots()
		db.mu.Unlock()
		return joinRefreshError(primary, cleanupErr)
	}
	if err := t.checkRefreshViewDepsLocked(db, viewDependencies); err != nil {
		return fail(err)
	}
	if err := t.captureRefreshTableLocked(ctx, db, root, root, physicalDependencyPos(dependencies, root), pointOnly, rowReads); err != nil {
		return fail(err)
	}
	for i := range dependencies {
		dependency := &dependencies[i]
		if err := t.captureRefreshTableLocked(ctx, db, root, dependency.name, dependency.pos, pointOnly, rowReads); err != nil {
			return fail(err)
		}
	}
	if err := contextCheckpoint(ctx); err != nil {
		return fail(err)
	}
	t.installRefreshCutLocked()
	db.mu.Unlock()
	var closeErr error
	for i, state := range t.refreshStates {
		if err := state.readAck.Wait(); err != nil {
			closeErr = errors.Join(closeErr, err)
		}
		state.readAck = durable.WriteAck{}
		closeErr = closeRefreshSnapshot(state, closeErr)
		t.refreshStates[i] = nil
	}
	t.refreshStates = t.refreshStates[:0]
	return closeErr
}

func (t *tx) closeRefreshSnapshots() error {
	var closeErr error
	for i, state := range t.refreshStates {
		if !state.refreshCaptured {
			t.refreshStates[i] = nil
			continue
		}
		state.refreshCaptured = false
		state.refreshLivePoint = false
		closeErr = closeRefreshSnapshot(state, closeErr)
		t.refreshStates[i] = nil
	}
	t.refreshStates = t.refreshStates[:0]
	t.refreshStaged.reset()
	return closeErr
}

func closeRefreshSnapshot(state *txTable, closeErr error) error {
	if state.refreshSnapshot == nil {
		return closeErr
	}
	if err := state.refreshSnapshot.Close(); err != nil {
		if closeErr == nil {
			return err
		}
		return errors.Join(closeErr, err)
	}
	return closeErr
}

func joinRefreshError(primary, cleanup error) error {
	if cleanup == nil {
		return primary
	}
	return errors.Join(primary, cleanup)
}
