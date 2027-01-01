package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	dml "github.com/thesyncim/vibedb/pkg/stmt"
	"github.com/thesyncim/vibedb/pkg/tableaccess"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

// changeWork is one UPDATE or DELETE: the rows it changes, the table's rules
// for them and the steps that follow. A table keeps it between statements.
type changeWork struct {
	write     dml.Write
	update    dml.Update
	remove    dml.Delete
	rows      updateRows
	joined    joinTargets
	removals  rowRemovals
	after     []dml.After
	keys      changedForeignKeys
	triggers  changedTriggers
	cascade   changedCascade
	returning changedReturning
	log       dml.Log
}

// end drops what the statement lent and keeps the buffers.
func (w *changeWork) end() {
	w.update.End()
	w.remove.End()
	w.rows.end()
	w.joined.end()
	w.removals = rowRemovals{}
	if w.keys.pending != nil {
		w.keys.pending.close()
	}
	w.keys, w.triggers, w.cascade, w.returning = changedForeignKeys{}, changedTriggers{}, changedCascade{}, changedReturning{}
	clear(w.after)
	w.after = w.after[:0]
}

// changeRows runs a transaction's UPDATE or DELETE. joined is the join that
// selects the rows, when it reads more than the transaction view.
func (t *tx) changeRows(ctx context.Context, m *txStatement, args []any, returning *query.Statement, returned *query.Cursor, joined joinedRows) (_ sqldriver.Result, resultErr error) {
	if returning != nil && returned == nil {
		return nil, errors.New("vibedb: internal RETURNING cursor is nil")
	}
	c, state, statement, limits := t.conn, m.state, m.statement, m.limits
	meta, w := state.incarnation.meta, &m.work.change
	defer w.end()
	w.after = w.after[:0]

	var source dml.Source = &w.remove
	var rules dml.Rules
	if statement.Kind() == query.DMLUpdate {
		if err := c.beginUpdateRows(&w.rows, statement, args, state.incarnation, state.schema, &state.validationTape, limits); err != nil {
			return nil, err
		}
		if m.triggers.beforeDynamic {
			w.rows.triggerPlan, _ = m.triggers.Engine.(*localTriggerPlan)
		}
		w.update.Table = &w.rows
		source, rules = &w.update, &w.update
	} else {
		if err := c.routeDelete(statement, args); err != nil {
			return nil, err
		}
		if m.actionMeta != nil {
			w.removals = rowRemovals{meta: m.actionMeta, maxBytes: limits.MaxDocumentBytes}
			if m.triggers.beforeDynamic {
				w.removals.triggerPlan, _ = m.triggers.Engine.(*localTriggerPlan)
			}
			rules = &w.removals
		}
	}
	var keys []string
	var err error
	lockRows := t.distributedTarget == nil && c.db != nil
	lockMark := len(t.rowLocks)
	lockMode := rowLockNoKeyUpdate
	if lockRows && (statement.Kind() == query.DMLDelete || c.updateAssignsPrimaryKey(statement)) {
		lockMode = rowLockUpdate
	}
	snapRev := m.snapRev
	origIncarnation := state.incarnation
	if !lockRows {
		if join := statement.JoinFilter(); join != nil {
			if err = t.readJoinTargets(ctx, m, join, args, joined); err == nil {
				keys = w.joined.keys
			}
		} else {
			keys, err = c.matchingKeysTransaction(ctx, t, statement, args, state, len(w.rows.document))
		}
		if err != nil {
			return nil, err
		}
		keys = state.filterUnmodifiedSinceMark(keys)
	} else {
		epqDone := false
		for attempt := 0; attempt < maxRowLockReadCommittedRetries; attempt++ {
			if attempt > 0 {
				w.joined.end()
				snapRev = c.db.observeTableConflict(m.tableName)
				if err = t.beginMutationStatement(ctx, statement, m.prepared); err != nil {
					c.db.rowLocks.releaseFrom(t, lockMark)
					return nil, err
				}
				var ok bool
				state, ok = t.tables.find(m.tableName)
				if !ok || state.incarnation != origIncarnation {
					c.db.rowLocks.releaseFrom(t, lockMark)
					return nil, fmt.Errorf(
						"%w: table %q was dropped or replaced during update",
						ErrTransactionConflict, m.tableName,
					)
				}
				m.state = state
			}
			if join := statement.JoinFilter(); join != nil {
				if err = t.readJoinTargets(ctx, m, join, args, joined); err == nil {
					keys = w.joined.keys
				}
			} else {
				keys, err = c.matchingKeysTransaction(ctx, t, statement, args, state, len(w.rows.document))
			}
			if err != nil {
				c.db.rowLocks.releaseFrom(t, lockMark)
				return nil, err
			}
			keys = state.filterUnmodifiedSinceMark(keys)
			if len(t.rowLocks) > lockMark {
				var keep bytemap.Set
				keep.Reserve(len(keys))
				for _, pk := range keys {
					keep.AddString(pk)
				}
				c.db.rowLocks.releaseExcept(t, lockMark, m.tableName, &keep)
			}
			lockOrder := keys
			if statement.JoinFilter() != nil && len(keys) > 1 {
				lockOrder = slices.Clone(keys)
				slices.Sort(lockOrder)
			}
			anyWaited := false
			anyTransitioned := false
			for _, pk := range lockOrder {
				_, waited, transitioned, acqErr := c.db.rowLocks.acquire(
					ctx, t, m.tableName, pk, lockMode, false, false,
				)
				if acqErr != nil {
					c.db.rowLocks.releaseFrom(t, lockMark)
					return nil, acqErr
				}
				if waited {
					anyWaited = true
				}
				if transitioned {
					anyTransitioned = true
				}
			}
			if t.isolation == IsolationReadCommitted {
				changed := anyWaited
				if !changed && (attempt == 0 || anyTransitioned) && state.incarnation != nil && len(keys) > 0 {
					c.db.mu.Lock()
					c.db.drainPendingConflictsLocked()
					changed = state.incarnation.conflicts.changedSince(snapRev)
					c.db.mu.Unlock()
				}
				if changed {
					continue
				}
			} else if state.conflicts != nil && len(keys) > 0 {
				c.db.mu.Lock()
				c.db.drainPendingConflictsLocked()
				_, _, conflict := state.conflicts.conflict(state.conflictRevision, keys)
				c.db.mu.Unlock()
				if conflict {
					c.db.rowLocks.releaseFrom(t, lockMark)
					return nil, fmt.Errorf(
						"%w: could not serialize access due to concurrent update on %q",
						ErrTransactionConflict, m.tableName,
					)
				}
			}
			epqDone = true
			break
		}
		if !epqDone {
			c.db.rowLocks.releaseFrom(t, lockMark)
			return nil, errors.New("vibedb: UPDATE/DELETE exceeded Read Committed re-evaluation limit")
		}
	}
	if err := t.consumePrimaryMutationGuard(m.tableName, keys); err != nil {
		if lockRows {
			c.db.rowLocks.releaseFrom(t, lockMark)
		}
		return nil, err
	}

	hasTriggers := m.triggers.afterRows || m.triggers.afterStatement
	outgoing, incoming := t.foreignKeysOf(m.tableName, meta)
	if incoming || outgoing && statement.Kind() == query.DMLUpdate {
		w.keys = changedForeignKeys{conn: c, t: t, table: m.tableName, owner: m.prepared, incoming: incoming, deferCascade: hasTriggers && incoming}
		w.after = append(w.after, &w.keys)
	}
	if statement.Kind() == query.DMLUpdate && meta.Partitioning != nil && meta.Partitioning.isChild() {
		w.after = append(w.after, &partitionChildUpdateGuard{db: c.db, table: state.incarnation})
	}
	last := &w.after
	if hasTriggers {
		// Trigger statements reuse the connection's scratch, so they and
		// RETURNING read the rows back from a log.
		if !m.triggers.beforeStatement && c.triggerDepth == 0 {
			if err := t.savepoint(triggerMark); err != nil {
				return nil, err
			}
			defer func() { resultErr = finishTriggerMark(t, resultErr) }()
		}
		defer w.log.Close()
		w.log.Readers = w.log.Readers[:0]
		last = &w.log.Readers
		w.after = append(w.after, &w.log)
		w.triggers = changedTriggers{m.triggers}
		*last = append(*last, &w.triggers)
		if w.keys.deferCascade {
			w.cascade = changedCascade{keys: &w.keys}
			*last = append(*last, &w.cascade)
		}
	}
	if returning != nil {
		w.returning = changedReturning{returningRows: returningRows{conn: c, statement: returning}}
		if len(w.joined.source.ends) != 0 {
			w.returning.joined = &w.joined
		}
		*last = append(*last, &w.returning)
	}

	access := state.accessFor(t)
	defer access.trim()
	rows := dml.Rows{Reader: access, Keys: keys, Gone: ErrTransactionConflict}
	if statement.Kind() == query.DMLUpdate {
		w.update.Select(rows)
	} else {
		w.remove.Select(rows)
		w.remove.KeysOnly = len(w.after) == 0 && rules == nil
	}
	n, err := w.write.Run(ctx, source, dml.Target{Txn: (*txAccess)(t), Writer: access, Rules: rules, After: w.after})
	if err != nil {
		if lockRows {
			c.db.rowLocks.releaseFrom(t, lockMark)
		}
		return nil, err
	}
	if returning != nil {
		*returned = w.returning.cursor
	}
	return result{affected: n}, nil
}

// readJoinTargets runs the join of m and keeps the rows it selects.
func (t *tx) readJoinTargets(ctx context.Context, m *txStatement, join *query.Statement, args []any, joined joinedRows) error {
	c, state, w := t.conn, m.state, &m.work.change
	var cursor query.Cursor
	var err error
	tree := m.statement.Tree()
	if joined != nil {
		cursor, err = joined()
	} else {
		var filter *sqlast.SelectStmt
		if tree.Update != nil {
			filter = tree.Update.Filter
		} else {
			filter = tree.Delete.Filter
		}
		var source query.Source
		if m.statement.JoinKey() != 0 && !join.RequiresCatalog() {
			source, err = c.mutationTargetSource(t, m, filter.Where, args)
		} else {
			dependencies := selectExecutablePhysicalDependencies(filter)
			source, err = c.materializeTransactionJoinSource(ctx, t, join.Table(), dependencies)
		}
		if err != nil {
			return err
		}
		cursor, err = runMutationJoin(join, &c.exec, source, args, state.incarnation)
	}
	if err != nil {
		return err
	}
	var retSources []sqlast.PathExpr
	if tree.Update != nil {
		w.rows.joined = &w.joined
		retSources = tree.Update.ReturningSources
	} else if tree.Delete != nil {
		retSources = tree.Delete.ReturningSources
	}
	return w.joined.read(ctx, &cursor, state.incarnation, m.statement.JoinKey(), !join.RequiresCatalog(), tree.Update, retSources, m.limits.MaxKeyBytes, m.limits.MaxDocumentBytes)
}

// mutationTargetSource reads the rows of m's table that where can match, when
// the statement reads no other table: a span of its keys if where bounds them.
func (c *conn) mutationTargetSource(t *tx, m *txStatement, where *sqlast.Expr, args []any) (query.Source, error) {
	state := m.state
	source, err := t.querySource(m.tableName)
	if err != nil || state.snapshot == nil || state.truncated {
		return source, err
	}
	bounds, bounded, empty, err := c.bindPrimaryRangeProgram(
		state.incarnation.keyRangeProgram(where), args, state.limits.MaxKeyBytes)
	switch {
	case err != nil:
		return query.Source{}, err
	case empty:
		return query.FromSnapshot(store.Snapshot{}), nil
	case !bounded:
		return source, nil
	case state.readWriteCount() != 0:
		err := materializeFilteredOverlayInto(&state.emptyDocs, state, bounds)
		return query.FromSegment(&state.emptyDocs), err
	}
	c.fileRange.Bind(bounds.lower, bounds.upper, bounds.lowerExclusive)
	if state.readCut != nil && !state.readCut.FullOwnership() {
		// A replica that owns part of the table drops the keys of others.
		c.fileRange.BindKeyFilter(state)
	}
	return query.FromFileRange(state.snapshot, &c.fileRange), nil
}

// keyRangeProgram returns the key range where allows, or nil for all keys.
func (t *table) keyRangeProgram(where *sqlast.Expr) *primaryRangeProgram {
	if len(t.primaries) > 1 {
		return compileCompositePrimaryRangeProgram(where, t.meta.PrimaryKeys)
	}
	if key := t.rowKeyPath(); key != "" {
		return compilePrimaryRangeProgram(where, key)
	}
	return nil
}

// beginUpdateRows checks what an UPDATE says before it reads any row, and
// sets u up to compute the rows.
func (c *conn) beginUpdateRows(u *updateRows, statement *query.DMLStatement, args []any, table *table, schema *store.Schema, tape *[]vibejson.IndexEntry, limits durable.Options) error {
	u.conn, u.statement, u.args = c, statement, args
	u.meta, u.schema, u.limits, u.tape = table.meta, schema, limits, tape
	u.primary, u.primaries = table.primary, table.primaries
	u.env = c.exprEnv()
	if c.db != nil {
		u.extensions, u.functions = c.db.extensions, c.db.wasmFuncs
	}
	u.triggers = table.meta.hasTriggerActions()
	u.synthetic = isSyntheticRowID(table.meta.PrimaryKey)

	update := statement.Tree().Update
	if len(update.Assignments) == 0 {
		document, err := operandDocument(statement, update.Doc, args)
		if err != nil {
			return err
		}
		if len(document) > limits.MaxDocumentBytes {
			return durable.ErrDocumentTooLarge
		}
		u.document = document
		return c.routeUpdate(statement, args, document)
	}
	if err := validateDeclaredColumnAssignments(statement.Table(), table.meta, update.Assignments); err != nil {
		return err
	}
	if err := validateColumnAssignmentBindings(update.Assignments, args); err != nil {
		return err
	}
	if err := statement.ValidateUpdateExpressionBindings(args); err != nil {
		return err
	}
	return c.routeDelete(statement, args)
}

// foreignKeysOf reports whether the table references others, and whether
// others reference it.
func (t *tx) foreignKeysOf(name string, meta *tableMeta) (outgoing, incoming bool) {
	t.conn.db.mu.RLock()
	defer t.conn.db.mu.RUnlock()
	if t.ddl != nil {
		incoming = t.hasReferencingShadowForeignKeysLocked(name)
	} else {
		incoming = t.conn.db.hasReferencingForeignKeysLocked(name)
	}
	return len(meta.ForeignKeys) != 0, incoming
}

// changedForeignKeys runs once every row is changed. It checks that parents
// exist and carries out the actions of the tables that reference this one.
//
// Outside a transaction t is nil and commit writes the statement's own changes
// with those of the actions, foreign or not.
type changedForeignKeys struct {
	conn     *conn
	t        *tx
	foreign  bool
	table    string
	owner    *stmt
	incoming bool
	// deferCascade leaves child AFTER triggers to run behind the parent's
	// AFTER triggers, matching PostgreSQL 16.
	deferCascade bool
	pending      *fkMutationPlan
	changes      []keptChange
	arena        []byte
}

// keptChange is one change with its bytes in an arena of the statement.
type keptChange struct{ oldKey, old, key, doc []byte }

func appendKeptChanges(changes []keptChange, arena *[]byte, c *tableaccess.Changes) []keptChange {
	keep := func(b []byte) []byte {
		start := len(*arena)
		*arena = append(*arena, b...)
		return (*arena)[start:len(*arena):len(*arena)]
	}
	changes = slices.Grow(changes, c.Len())
	for i := range c.Len() {
		var kept keptChange
		kept.oldKey, kept.old = c.Old(i)
		kept.oldKey, kept.old = keep(kept.oldKey), keep(kept.old)
		if c.Kind(i) == tableaccess.Update {
			kept.key, kept.doc = c.New(i)
			kept.doc = keep(kept.doc)
			if c.Moves(i) {
				kept.key = keep(kept.key)
			} else {
				kept.key = kept.oldKey
			}
		}
		changes = append(changes, kept)
	}
	return changes
}

func (k *changedForeignKeys) Changed(_ context.Context, c *tableaccess.Changes) error {
	k.changes = appendKeptChanges(k.changes, &k.arena, c)
	return nil
}

// record tells plan about a change, which a transaction already holds.
func (k *changedForeignKeys) record(plan *fkMutationPlan, key string, old, doc []byte) {
	if k.t != nil {
		plan.recordStoredEdit(k.table, key, old, doc, doc == nil, old != nil)
	} else {
		plan.recordEdit(k.table, key, old, doc, doc == nil, old != nil)
	}
}

func (k *changedForeignKeys) Done(ctx context.Context) error {
	if len(k.changes) == 0 || k.t == nil {
		return nil
	}
	db := k.conn.db
	db.mu.RLock()
	defer db.mu.RUnlock()
	plan := k.conn.exprEnv().newFKMutationPlan(db, k.t)
	keepPlan := false
	defer func() {
		if !keepPlan {
			plan.close()
		}
	}()
	if err := k.propagate(ctx, plan); err != nil {
		return err
	}
	if plan.actions != nil {
		if k.deferCascade {
			s := plan.triggerOwner
			if s == nil {
				return errTriggerShape
			}
			if err := plan.stageTriggeredTx(ctx, s); err != nil {
				return err
			}
			k.pending = plan
			keepPlan = true
			return nil
		}
		return plan.applyTriggeredTx(ctx)
	}
	return plan.applyToTx(ctx)
}

// changedCascade runs child AFTER triggers once the parent's AFTER triggers
// have finished.
type changedCascade struct{ keys *changedForeignKeys }

func (c *changedCascade) Changed(context.Context, *tableaccess.Changes) error { return nil }

func (c *changedCascade) Done(ctx context.Context) error {
	k := c.keys
	if k == nil || k.pending == nil {
		return nil
	}
	plan := k.pending
	k.pending = nil
	defer plan.close()
	db := k.conn.db
	db.mu.RLock()
	defer db.mu.RUnlock()
	return plan.finishCascadeTx(ctx, plan.triggerOwner)
}

// commit writes the changes of a statement outside a transaction. The caller
// holds the database lock.
func (k *changedForeignKeys) commit(ctx context.Context) error {
	if len(k.changes) == 0 {
		return nil
	}
	plan := k.conn.exprEnv().newFKMutationPlan(k.conn.db, nil)
	defer plan.close()
	if err := k.propagate(ctx, plan); err != nil {
		return err
	}
	return plan.commitAutocommitLocked(ctx)
}

// propagate records the changes in plan and adds what the referencing tables
// do about them.
func (k *changedForeignKeys) propagate(ctx context.Context, plan *fkMutationPlan) error {
	plan.triggerOwner = k.owner
	updated := make([]fkRowUpdate, 0, len(k.changes))
	for i := range k.changes {
		change := &k.changes[i]
		oldKey, key := byteview.String(change.oldKey), byteview.String(change.key)
		switch {
		case change.doc == nil:
			k.record(plan, oldKey, change.old, nil)
			continue
		case oldKey != key:
			// Referencing rows see an UPDATE, not a DELETE.
			k.record(plan, oldKey, change.old, nil)
			k.record(plan, key, nil, change.doc)
		default:
			k.record(plan, key, change.old, change.doc)
		}
		updated = append(updated, fkRowUpdate{oldDoc: change.old, newDoc: change.doc})
	}
	if !k.incoming {
		return nil
	}
	for i := range k.changes {
		if change := &k.changes[i]; change.doc == nil {
			if err := plan.propagateDelete(ctx, k.table, change.old, 0); err != nil {
				return err
			}
		}
	}
	return plan.propagateUpdateBatch(ctx, k.table, updated, 0)
}

// changedTriggers fires the AFTER triggers of an UPDATE or DELETE.
type changedTriggers struct{ dmlTriggers }

func (d *changedTriggers) Changed(ctx context.Context, c *tableaccess.Changes) error {
	if !d.afterRows {
		return nil
	}
	for i := range c.Len() {
		_, old := c.Old(i)
		event, document := sqlast.TriggerDelete, []byte(nil)
		if c.Kind(i) == tableaccess.Update {
			event = sqlast.TriggerUpdate
			_, document = c.New(i)
		}
		if err := d.fireRow(ctx, document, old, event); err != nil {
			return err
		}
	}
	return nil
}

func (d *changedTriggers) Done(ctx context.Context) error { return d.fireAfter(ctx) }

// changedReturning runs RETURNING over the new rows of an UPDATE and the old
// rows of a DELETE.
type changedReturning struct {
	returningRows
	joined *joinTargets // set when RETURNING reads the join's other tables
	row    int
}

func (r *changedReturning) Changed(ctx context.Context, c *tableaccess.Changes) error {
	if c.Kind(0) != tableaccess.Delete && r.joined == nil {
		return r.returningRows.Changed(ctx, c)
	}
	r.start()
	for i := range c.Len() {
		_, document := c.Old(i)
		if r.joined != nil {
			if c.Kind(0) != tableaccess.Delete {
				_, document = c.New(i)
			}
			document = r.joined.returned(r.row, document)
			r.row++
		}
		if _, err := r.conn.pointDocs.Append(document); err != nil {
			return err
		}
	}
	return nil
}
