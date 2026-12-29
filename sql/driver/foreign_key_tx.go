package driver

import (
	"bytes"
	"context"
	"slices"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/bytemap"
)

// fkTableQueue keeps each table once, in discovery order. The names
// already in the queue double as the visited set for small closures.
type fkTableQueue struct {
	names []string
	seen  *bytemap.Set
}

func (q *fkTableQueue) add(name string) bool {
	if q.seen != nil {
		if !q.seen.AddString(name) {
			return false
		}
	} else {
		if slices.Contains(q.names, name) {
			return false
		}
		if len(q.names) == 8 {
			q.seen = bytemap.NewSet(16)
			for _, prev := range q.names {
				q.seen.AddString(prev)
			}
			q.seen.AddString(name)
		}
	}
	q.names = append(q.names, name)
	return true
}

// commitTxStagedWithFK validates outgoing FKs and propagates incoming FK actions
// for a transaction statement's staged mutations on tableName. When FKs apply,
// it stages all primary + cascaded mutations atomically into t.tables and
// returns handled=true. A MERGE passes the rows it wrote: its staged mutations
// are final states by key, where a moved row looks like a delete and an insert.
func (t *tx) commitTxStagedWithFK(
	ctx context.Context,
	tableName string,
	state *txTable,
	staged []stagedTxMutation, merged []mergeFired, owner *stmt,
) (bool, error) {
	if len(staged) == 0 {
		return false, nil
	}
	hasOutgoing := state.incarnation != nil && state.incarnation.meta != nil && len(state.incarnation.meta.ForeignKeys) > 0
	var hasIncoming bool
	t.conn.db.mu.RLock()
	for {
		if t.ddl != nil {
			hasIncoming = t.hasReferencingShadowForeignKeysLocked(tableName)
		} else {
			hasIncoming = t.conn.db.hasReferencingForeignKeysLocked(tableName)
		}
		if !hasOutgoing && !hasIncoming {
			t.conn.db.mu.RUnlock()
			return false, nil
		}
		if needsLoad, _ := t.walkFKClosureLocked(ctx, tableName, false); !needsLoad {
			break
		}
		t.conn.db.mu.RUnlock()
		t.conn.db.mu.Lock()
		t.conn.db.drainPendingConflictsLocked()
		_, err := t.walkFKClosureLocked(ctx, tableName, true)
		t.conn.db.mu.Unlock()
		if err != nil {
			return true, err
		}
		t.conn.db.mu.RLock()
	}
	defer t.conn.db.mu.RUnlock()

	plan := t.conn.exprEnv().newFKMutationPlan(t.conn.db, t)
	plan.triggerOwner = owner
	defer plan.close()

	var deletedDocs [][]byte
	var updatedRows []fkRowUpdate
	for i := range staged {
		st := &staged[i]
		oldDoc, existed, err := plan.effectiveDoc(tableName, st.key)
		if err != nil {
			return true, err
		}
		if existed {
			oldDoc = bytes.Clone(oldDoc)
		}
		plan.recordEdit(tableName, st.key, oldDoc, st.document, st.remove, existed)
		if oldDoc != nil && merged == nil {
			if st.remove {
				deletedDocs = append(deletedDocs, oldDoc)
			} else {
				updatedRows = append(updatedRows, fkRowUpdate{oldDoc: oldDoc, newDoc: st.document})
			}
		}
	}
	for i := range merged {
		switch row := &merged[i]; row.event {
		case sqlast.TriggerDelete:
			deletedDocs = append(deletedDocs, row.old)
		case sqlast.TriggerUpdate:
			updatedRows = append(updatedRows, fkRowUpdate{oldDoc: row.old, newDoc: row.doc})
		}
	}
	if hasIncoming {
		for _, oldDoc := range deletedDocs {
			if err := plan.propagateDelete(ctx, tableName, oldDoc, 0); err != nil {
				return true, err
			}
		}
		if len(updatedRows) > 0 {
			if err := plan.propagateUpdateBatch(ctx, tableName, updatedRows, 0); err != nil {
				return true, err
			}
		}
	}
	if plan.actions != nil {
		return true, plan.applyTriggeredTx(ctx)
	}
	return true, plan.applyToTx(ctx)
}

// walkFKClosureLocked follows both incoming and outgoing references. Under
// RLock it only reports whether a table needs loading. Under Lock it can
// materialize missing tables and register them with the conflict clocks.
func (t *tx) walkFKClosureLocked(ctx context.Context, rootTable string, materialize bool) (needsLoad bool, err error) {
	var inline [8]string
	queue := fkTableQueue{names: inline[:0]}
	queue.add(rootTable)
	for i := 0; i < len(queue.names); i++ {
		name := queue.names[i]
		if t.isDroppedTable(name) {
			continue
		}
		var tbl *table
		if st := t.tables.get(name); st != nil {
			tbl = st.incarnation
		} else {
			layout, ok := t.tableLayoutAtBegin(name)
			if !ok {
				continue
			}
			if !materialize {
				return true, nil
			}
			if err := t.materializeTable(ctx, name, layout, true); err != nil {
				return false, err
			}
			if st := t.tables.get(name); st != nil {
				if st.conflicts != nil {
					st.conflictRevision = st.conflicts.begin()
					st.statementRevision = st.conflictRevision
				}
				t.attachTableToSavepoints(st)
				tbl = st.incarnation
			}
		}
		if tbl != nil && tbl.meta != nil {
			for i := range tbl.meta.ForeignKeys {
				queue.add(tbl.meta.ForeignKeys[i].RefTable)
			}
		}
		var refs []referencingFK
		if t.ddl != nil {
			refs = t.referencingShadowForeignKeysLocked(name)
		} else {
			refs = t.conn.db.referencingForeignKeysLocked(name)
		}
		for _, ref := range refs {
			queue.add(ref.childTable)
		}
	}
	return false, nil
}

// validateForeignKeysAtCommitLocked re-validates all outgoing and incoming FK
// invariants for dirty tables against the live committed database state while
// t.conn.db.mu is exclusively held for commit. This prevents concurrent
// transactions (e.g. concurrent parent DELETE vs child INSERT) from committing
// broken foreign key references under any isolation level.
func (t *tx) validateForeignKeysAtCommitLocked(dirty []commitDirtyTable) error {
	db := t.conn.db
	needsCheck := false
	for i := range dirty {
		tbl := dirty[i].table
		if (tbl.meta != nil && len(tbl.meta.ForeignKeys) > 0) || db.hasReferencingForeignKeysLocked(dirty[i].name) {
			needsCheck = true
			break
		}
	}
	if !needsCheck {
		return nil
	}

	// Build a commit-time plan (tx == nil) observing live committed snapshots
	// overlaid with this transaction's final pending writes across all dirty tables.
	// The write sets overlay the live store directly; no per-row plan edit
	// is built, so a write set of any size is checked in bounded memory.
	plan := t.conn.exprEnv().newFKMutationPlan(db, nil)
	defer plan.close()
	plan.bindCommitTables(dirty)

	ctx := context.Background()
	// 1. Validate all outgoing FKs on every dirty table's non-removed rows.
	for i := range dirty {
		if err := validateForeignKeyRun(
			ctx, plan, dirty[i].name, dirty[i].table.meta, &dirty[i].state.writes, nil,
			&t.conn.ingestSort, t.conn.exec.Options.SpillBytes,
		); err != nil {
			return err
		}
	}

	// 2. Validate all incoming FKs for every dirty table whose committed rows
	// were deleted or had their referenced key columns modified.
	var oldBuf [store.MaxIndexColumns][]byte
	var newBuf [store.MaxIndexColumns][]byte
	var oldTupleBuf [128]byte
	var newTupleBuf [128]byte

	for i := range dirty {
		parentName := dirty[i].name
		refs := db.referencingForeignKeysLocked(parentName)
		if len(refs) == 0 {
			continue
		}
		snap, err := plan.getSnapshot(parentName)
		if err != nil {
			return err
		}
		if snap == nil {
			continue
		}
		st := dirty[i].state
		for wi := range st.writes.count() {
			key, m := st.writes.at(wi)
			oldDoc, found, err := dirty[i].table.snapshotAppendRaw(snap, nil, []byte(key))
			if err != nil {
				return err
			}
			if !found {
				continue
			}
			for _, ref := range refs {
				refPtrs, err := compileFKPointers(ref.fk.RefColumns)
				if err != nil {
					return err
				}
				oldVals, oldNull, err := extractFKRawValues(oldDoc, refPtrs, oldBuf[:0])
				if err != nil {
					return err
				}
				if oldNull {
					continue
				}
				if !m.remove {
					newVals, newNull, err := extractFKRawValues(m.document(), refPtrs, newBuf[:0])
					if err != nil {
						return err
					}
					if !newNull {
						oldTuple, okOld := appendOrderedTupleFromRaw(oldTupleBuf[:0], oldVals, nil)
						newTuple, okNew := appendOrderedTupleFromRaw(newTupleBuf[:0], newVals, nil)
						if okOld && okNew && bytes.Equal(oldTuple, newTuple) {
							continue
						}
					}
				}
				// If another row on parentName now holds oldVals in the post-commit
				// state (e.g. key swap), existing children remain valid.
				stillExists, err := plan.parentTupleExists(parentName, ref.fk.RefColumns, oldVals)
				if err != nil {
					return err
				}
				if stillExists {
					continue
				}
				_, found, err := plan.childrenForAction(ctx, ref, oldVals, fkActionRestrict)
				if err != nil {
					return err
				}
				if found {
					return fkReferencingError(parentName, ref.fk.Name, ref.childTable)
				}
			}
		}
	}
	return nil
}

func (t *tx) parentShadowMetaLocked(name string) (*tableMeta, bool) {
	parentTbl, ok := t.effectiveTableLocked(name)
	if !ok {
		return nil, false
	}
	return parentTbl.meta, true
}

func (t *tx) buildShadowForeignKeysMetaLocked(tableName string, selfMeta *tableMeta, fkDefs []sqlast.ForeignKeyDef) ([]foreignKeyMeta, error) {
	return buildForeignKeysMeta(tableName, selfMeta, fkDefs, t.parentShadowMetaLocked, false)
}

func (t *tx) buildShadowForeignKeyMetaLocked(tableName string, selfMeta *tableMeta, fkDef sqlast.ForeignKeyDef, existing []foreignKeyMeta) (foreignKeyMeta, error) {
	return buildForeignKeyMeta(tableName, selfMeta, fkDef, existing, t.parentShadowMetaLocked, false)
}

// validateVisibleRowsForForeignKeyLocked checks every row the transaction
// sees in childName against fk's parent, as ALTER TABLE ... ADD FOREIGN KEY
// does outside a transaction. Parent lookups include the transaction's own
// writes. The caller holds db.mu.
func (t *tx) validateVisibleRowsForForeignKeyLocked(ctx context.Context, childName string, state *txTable, fk foreignKeyMeta) error {
	check, done, err := t.foreignKeyRowCheck(childName, fk)
	if err != nil {
		return err
	}
	defer done()
	rows := 0
	return state.visitVisibleRows(func(_ string, doc []byte) error {
		if rows&1023 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		rows++
		return check(doc)
	})
}

// foreignKeyRowCheck returns the check that one row of childName has its
// parent under fk, and the release of what the check holds.
func (t *tx) foreignKeyRowCheck(childName string, fk foreignKeyMeta) (check func([]byte) error, done func(), err error) {
	paths, err := compileFKPointers(fk.Columns)
	if err != nil {
		return nil, nil, err
	}
	plan := t.conn.exprEnv().newFKMutationPlan(t.conn.db, t)
	raw := make([][]byte, 0, store.MaxIndexColumns)
	return func(doc []byte) error {
		values, null, err := extractFKRawValues(doc, paths, raw[:0])
		if err != nil || null {
			return err
		}
		exists, err := plan.parentTupleExists(fk.RefTable, fk.RefColumns, values)
		if err != nil {
			return err
		}
		if !exists {
			return fkViolationError(childName, fk.Name, fk.RefTable)
		}
		return nil
	}, plan.close, nil
}
