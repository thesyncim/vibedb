package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"

	dml "github.com/thesyncim/vibedb/internal/stmt"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// columnUpdateScratch belongs to a single connection or memory catalog.
type columnUpdateScratch struct {
	doc     []byte
	tape    []vibejson.IndexEntry
	scalar  [256]byte
	matched bool
	visit   func([]byte, []byte) error
}

// A single assignment can use the entire inline area. Limit capacity
// for multiple assignments so append cannot overwrite a sibling value.
func (w *columnUpdateScratch) scalarBuf(i, n int) []byte {
	if w == nil || i >= 4 {
		return nil
	}
	width := len(w.scalar) / min(4, n)
	return w.scalar[i*width : i*width : (i+1)*width]
}

func (w *columnUpdateScratch) match(_, _ []byte) error { w.matched = true; return nil }

// A point update stages only the proposed row. All potentially failing work,
// including RETURNING, precedes the single publication to the memory table.
func (c *conn) updateMemoryPoint(
	ctx context.Context, s *stmt, tbl *tempTable, point *sqlast.Expr, args []any,
	returning *query.Statement, returned *query.Cursor,
) (sqldriver.Result, error) {
	limits := tempMutationLimits()
	tree := s.tree.Update
	keys, row, old, err := c.matchMemoryPoint(s, tbl, point, args)
	if err != nil {
		return nil, err
	}
	w := c.temps.updateScratch
	// Do not retain a large row’s index after the call.
	defer func() {
		if cap(w.tape) > 16<<10 {
			w.tape = nil
		}
	}()
	var doc []byte
	var nextKey string
	if w.matched {
		maxBytes := limits.MaxDocumentBytes
		var evaluated *query.Cursor
		if s.mutation.HasUpdateExpressions() {
			cur, err := s.mutation.EvaluateUpdateExpressions(&c.exec, old, args, maxBytes)
			if err != nil {
				return nil, err
			}
			evaluated = &cur
		}
		seq := c.exprEnv()
		doc, err = applyColumnAssignmentsInto(w, old, nil, tree.Assignments, args, evaluated, maxBytes, tbl.meta, seq)
		if err != nil {
			return nil, err
		}
		doc, err = applyUpdateAssignmentDefaults(doc, tree.Assignments, tbl.meta, maxBytes, seq)
		if err != nil {
			return nil, err
		}
		doc, err = applyGeneratedColumns(doc, tbl.meta, maxBytes, false)
		if err != nil {
			return nil, err
		}
		if err = validateDocument(tbl.schema, doc, maxBytes, &w.tape); err != nil {
			return nil, err
		}
		if err = validateCheckConstraints(tbl.meta, doc, c.sqlClock()); err != nil {
			return nil, err
		}
		defer c.resetInsertKeyRaw()
		c.insertKeyRaw, nextKey, err = appendDocumentKey(c.insertKeyRaw[:0], doc, tbl.meta.PrimaryKey, tbl.primary, limits.MaxKeyBytes)
		if err != nil {
			return nil, err
		}
		if len(tbl.fks) != 0 {
			if err := c.temps.checkDirectFKs(tbl, doc); err != nil {
				return nil, err
			}
		}
		if nextKey != keys[0] && tbl.rows.get(nextKey) != nil {
			return nil, fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, nextKey)
		}
		if tbl.incoming == 0 && hasUniqueIndex(tbl.meta.Indexes) {
			directory, err := tbl.rows.openUnique(ctx, tbl.meta.Indexes)
			if err != nil {
				return nil, err
			}
			if err := directory.check(&tbl.rows, nextKey, doc, row); err != nil {
				return nil, err
			}
		}
	}
	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		c.pointDocs.Reset()
		if w.matched {
			if _, err = c.pointDocs.Append(doc); err != nil {
				return nil, err
			}
		}
		cur, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
		if err != nil {
			return nil, err
		}
		*returned = cur
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	var affected int64
	if w.matched {
		// The row owns its key. A variable-width edit that still fits needs
		// no index update, and the borrowed predicate never escapes.
		if tbl.incoming != 0 {
			// Hand the one row directly to the FK planner. Its final view also
			// checks unique indexes. Avoid a second copy of the table and
			// borrow the stored key rather than the connection predicate buffer.
			plan := c.memoryFKPlan()
			defer plan.close()
			plan.triggerOwner = s
			plan.privatePoint = !c.inActiveTx() && c.triggerDepth == 0
			key := tbl.rows.key(tbl.rows.order[row])
			if nextKey != key {
				plan.recordEdit(tbl.name, key, old, nil, true, true)
				plan.recordEdit(tbl.name, strings.Clone(nextKey), nil, doc, false, false)
			} else {
				plan.recordEdit(tbl.name, key, old, doc, false, true)
			}
			if err := plan.stageMemoryRows(ctx, tbl, []fkRowUpdate{{oldDoc: old, newDoc: doc}}); err != nil {
				return nil, err
			}
		} else if nextKey == keys[0] {
			kept := tbl.rows.columns != nil && len(tbl.fks) == 0 && len(tree.Assignments) == 1 &&
				tbl.rows.replaceInteger(row, tree.Assignments[0].Column, old, doc)
			if !kept {
				if tbl.rows.columns != nil {
					tbl.rows.unpack()
				}
				tbl.rows.replace(row, doc, !c.inActiveTx())
			}
			if len(tbl.fks) != 0 {
				tbl.publishFKs(tbl.rows.key(tbl.rows.order[row]))
			}
		} else {
			for i := range tbl.fks {
				tbl.fks[i].unlink(keys[0])
			}
			tbl.rows.remove(keys[0])
			owned, _ := tbl.rows.insert(nextKey, doc)
			tbl.publishFKs(owned)
		}
		affected = 1
	}
	if !c.inActiveTx() {
		c.temps.applyOnCommit()
	}
	return result{affected: affected}, nil
}

func (s *stmt) memoryMutationPoint(tbl *tempTable, where *sqlast.Expr) *sqlast.Expr {
	if s.pointCandidate && tbl.meta.PrimaryKey == s.pointPath && where.Kind == sqlast.ExprCompare {
		return where
	}
	return guardedPrimaryPoint(where, tbl.meta.PrimaryKey)
}

// A required primary equality bounds guarded updates and deletes to one
// candidate. Keep scalar expressions, subqueries and runtime path-domain
// comparisons on the ordinary path. The full filter still runs on a hit.
func guardedPrimaryPoint(where *sqlast.Expr, primary string) *sqlast.Expr {
	if where == nil || where.Kind != sqlast.ExprAnd || where.Negated {
		return nil
	}
	var point *sqlast.Expr
	for _, term := range where.Kids {
		if term == nil || term.Kind != sqlast.ExprCompare || term.Path == nil || term.RightPath != nil || term.Subquery != nil || term.Negated {
			return nil
		}
		if point == nil && isPrimaryPredicate(term, primary) {
			point = term
		}
	}
	return point
}

// matchMemoryPoint uses the primary index to bound the candidate set, then
// evaluates the full SQL predicate. The keys borrow connection storage.
func (c *conn) matchMemoryPoint(s *stmt, tbl *tempTable, where *sqlast.Expr, args []any) ([]string, int, []byte, error) {
	limits := tempMutationLimits()
	win, err := newMutationWindow(s.mutation, args, tbl.meta.PrimaryKey, limits.MaxBatchDocuments)
	if err != nil {
		return nil, 0, nil, err
	}
	keys, err := c.bindPointPredicateKeys(where, args, limits.MaxKeyBytes)
	if err != nil {
		return nil, 0, nil, err
	}
	w := c.temps.updateScratch
	if w == nil {
		w = new(columnUpdateScratch)
		w.visit = w.match
		c.temps.updateScratch = w
	}
	w.matched = false
	filter, err := s.mutation.Filter(&c.exec, args, w.visit)
	if err != nil {
		return nil, 0, nil, err
	}
	var old []byte
	var row int
	if len(keys) == 1 && (!win.limited || win.limit > 0) {
		if row, old = tbl.rows.readKey(keys[0], &c.pointRaw); row >= 0 {
			if err := filter.Add(nil, old); err != nil {
				return nil, 0, nil, err
			}
		}
	}
	if err := filter.Done(); err != nil {
		return nil, 0, nil, err
	}

	if !w.matched {
		return nil, 0, nil, nil
	}
	return keys, row, old, nil
}

// memoryChange is what a connection keeps for UPDATE and DELETE of memory and
// temporary tables.
type memoryChange struct {
	work    changeWork
	access  memoryChangeAccess
	keys    memoryChangedForeignKeys
	cascade memoryChangedCascade
	keyBuf  []byte
}

// memoryChangeAccess adapts a memory or temporary table to tableaccess for
// UPDATE and DELETE, supporting in-place mutations, key moves, and deletes
// with undo rollback and row-by-row uniqueDirectory checks.
type memoryChangeAccess struct {
	c             *conn
	table         *tempTable
	undo          []memoryUndo
	before        *memoryRows
	raw           []byte
	marked        bool
	privateDelete bool
}

func (a *memoryChangeAccess) Reader(string) (tableaccess.Reader, error) { return a, nil }
func (a *memoryChangeAccess) Writer(string) (tableaccess.Writer, error) { return a, nil }
func (a *memoryChangeAccess) Ordered() bool                             { return false }
func (a *memoryChangeAccess) Commit(context.Context) error              { return nil }
func (a *memoryChangeAccess) Rollback() error                           { return a.RollbackTo(nil, tableaccess.Mark{}) }

func (a *memoryChangeAccess) Scan(context.Context, tableaccess.Span, *tableaccess.Pushdown, int, tableaccess.Sink) error {
	return tableaccess.ErrUnsupported
}

func (a *memoryChangeAccess) Touched(context.Context, tableaccess.Mark, [][]byte, []bool) error {
	return tableaccess.ErrUnsupported
}

func (a *memoryChangeAccess) Mark(context.Context) (tableaccess.Mark, error) {
	if a.marked {
		return tableaccess.Mark{}, tableaccess.ErrUnsupported
	}
	a.marked = true
	if a.table.rows.columns != nil {
		before := a.table.rows
		before.unique = nil
		a.before = &before
	}
	return tableaccess.Mark{At: 1}, nil
}

func (a *memoryChangeAccess) Release(context.Context, tableaccess.Mark) error {
	a.marked, a.before = false, nil
	return nil
}

func (a *memoryChangeAccess) RollbackTo(context.Context, tableaccess.Mark) error {
	t := a.table
	// A failed child cascade trigger rolls back tempCatalog's snapshot,
	// replacing c.temps.tables[t.name] with a clone of the post-Apply state.
	// Undo this statement's writes on that live table so parent rows revert too.
	if a.c != nil && a.c.temps != nil {
		if live := a.c.temps.tables[t.name]; live != nil && live != t {
			t = live
			a.table = live
		}
	}
	if a.before != nil {
		t.rows = *a.before
		a.forget()
		return nil
	}
	for i := len(a.undo) - 1; i >= 0; i-- {
		u := &a.undo[i]
		if u.old == nil {
			t.rows.remove(u.key)
		} else {
			t.rows.put(u.key, u.old)
		}
	}
	a.forget()
	return nil
}

func (a *memoryChangeAccess) forget() {
	clear(a.undo)
	if a.undo = a.undo[:0]; 40*cap(a.undo) > maxRetainedAccessBytes {
		a.undo = nil
	}
	if cap(a.raw) > maxRetainedAccessBytes {
		a.raw = nil
	}
}

func (a *memoryChangeAccess) Get(ctx context.Context, keys [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	for i, key := range keys {
		if i&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		_, document := a.table.rows.readKey(byteview.String(key), &a.raw)
		if found[i] = document != nil; found[i] {
			dst.Append(key, document)
		}
	}
	return nil
}

func (a *memoryChangeAccess) Apply(ctx context.Context, c *tableaccess.Changes) (int, error) {
	t := a.table
	unique := hasUniqueIndex(t.meta.Indexes)
	for i := range c.Len() {
		if i&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return i, err
			}
		}
		kind := c.Kind(i)
		switch kind {
		case tableaccess.Delete:
			rawOld, _ := c.Old(i)
			oldKey := byteview.String(rawOld)
			oldRow, old := t.rows.readKey(oldKey, nil)
			if old == nil {
				continue
			}
			var ownedOldKey string
			if a.before == nil && !a.privateDelete {
				ownedOldKey = t.rows.key(t.rows.order[oldRow])
			}
			t.rows.removeRow(oldKey, a.privateDelete)
			if a.before == nil && !a.privateDelete {
				a.undo = append(a.undo, memoryUndo{key: ownedOldKey, old: old})
			}
		case tableaccess.Update:
			rawOld, _ := c.Old(i)
			rawNew, document := c.New(i)
			oldKey := byteview.String(rawOld)
			newKey := byteview.String(rawNew)
			moves := c.Moves(i)
			oldRow, old := t.rows.readKey(oldKey, nil)
			if old == nil {
				return i, ErrTransactionConflict
			}
			if moves && t.rows.contains(newKey) {
				return i, fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, newKey)
			}
			var directory *uniqueDirectory
			if unique {
				var err error
				if directory, err = t.rows.openUnique(ctx, t.meta.Indexes); err != nil {
					return i, err
				}
				if err := directory.check(&t.rows, newKey, document, oldRow); err != nil {
					return i, err
				}
				if !moves {
					directory.keep = true
				}
			}
			if moves {
				var ownedOldKey string
				if a.before == nil {
					ownedOldKey = t.rows.key(t.rows.order[oldRow])
				}
				t.rows.remove(oldKey)
				ownedNewKey, _ := t.rows.insert(newKey, document)
				if a.before == nil {
					a.undo = append(a.undo,
						memoryUndo{key: ownedOldKey, old: old},
						memoryUndo{key: ownedNewKey, old: nil},
					)
				}
			} else {
				ownedKey, _ := t.rows.put(oldKey, document)
				if directory != nil {
					directory.keep = false
				}
				if a.before == nil {
					a.undo = append(a.undo, memoryUndo{key: ownedKey, old: old})
				}
			}
		default:
			return i, tableaccess.ErrUnsupported
		}
	}
	return c.Len(), nil
}

// memoryChangedForeignKeys checks outgoing foreign keys, propagates incoming
// actions (CASCADE, SET NULL, SET DEFAULT, RESTRICT, NO ACTION), and updates
// t.fks reverse links once all rows of the statement have been applied.
type memoryChangedForeignKeys struct {
	conn         *conn
	table        *tempTable
	owner        *stmt
	incoming     bool
	deferCascade bool
	pending      *fkMutationPlan
	changes      []keptChange
	arena        []byte
}

func (k *memoryChangedForeignKeys) keep(b []byte) []byte {
	start := len(k.arena)
	k.arena = append(k.arena, b...)
	return k.arena[start:len(k.arena):len(k.arena)]
}

func (k *memoryChangedForeignKeys) Changed(_ context.Context, c *tableaccess.Changes) error {
	k.changes = slices.Grow(k.changes, c.Len())
	for i := range c.Len() {
		var kept keptChange
		kept.oldKey, kept.old = c.Old(i)
		kept.oldKey, kept.old = k.keep(kept.oldKey), k.keep(kept.old)
		if c.Kind(i) == tableaccess.Update {
			kept.key, kept.doc = c.New(i)
			kept.doc = k.keep(kept.doc)
			if c.Moves(i) {
				kept.key = k.keep(kept.key)
			} else {
				kept.key = kept.oldKey
			}
		}
		k.changes = append(k.changes, kept)
	}
	return nil
}

func (k *memoryChangedForeignKeys) Done(ctx context.Context) error {
	if len(k.changes) == 0 {
		return nil
	}
	c, t := k.conn, k.table
	// Fast path: no incoming references and all outgoing FKs point to another
	// table's primary key. Validate every new row before mutating t.fks so a
	// violation leaves reverse links untouched while RollbackTo restores rows.
	if !k.incoming && t.directFKs() {
		for i := range k.changes {
			ch := &k.changes[i]
			if ch.doc == nil {
				continue
			}
			if err := c.temps.checkDirectFKs(t, ch.doc); err != nil {
				return err
			}
		}
		for i := range k.changes {
			ch := &k.changes[i]
			oldKey := byteview.String(ch.oldKey)
			if ch.doc == nil {
				for j := range t.fks {
					t.fks[j].unlink(oldKey)
				}
				continue
			}
			newKey := byteview.String(ch.key)
			if oldKey != newKey {
				for j := range t.fks {
					t.fks[j].unlink(oldKey)
				}
			}
			row, _ := t.rows.readKey(newKey, nil)
			if row < 0 {
				continue
			}
			ownedKey := newKey
			if t.rows.columns == nil {
				ownedKey = t.rows.key(t.rows.order[row])
			} else {
				ownedKey = strings.Clone(newKey)
			}
			for j := range t.fks {
				_ = t.fks[j].encode(ch.doc)
			}
			t.publishFKs(ownedKey)
		}
		return nil
	}
	plan := c.memoryFKPlan()
	keepPlan := false
	defer func() {
		if !keepPlan {
			plan.close()
		}
	}()
	plan.triggerOwner = k.owner
	var updated []fkRowUpdate
	for i := range k.changes {
		ch := &k.changes[i]
		oldKey := byteview.String(ch.oldKey)
		switch {
		case ch.doc == nil:
			plan.recordEdit(t.name, oldKey, ch.old, nil, true, true)
		case oldKey != byteview.String(ch.key):
			newKey := byteview.String(ch.key)
			plan.recordEdit(t.name, oldKey, ch.old, nil, true, true)
			plan.recordEdit(t.name, newKey, nil, ch.doc, false, false)
			updated = append(updated, fkRowUpdate{oldDoc: ch.old, newDoc: ch.doc})
		default:
			plan.recordEdit(t.name, oldKey, ch.old, ch.doc, false, true)
			updated = append(updated, fkRowUpdate{oldDoc: ch.old, newDoc: ch.doc})
		}
	}
	if k.incoming {
		for i := range k.changes {
			if ch := &k.changes[i]; ch.doc == nil {
				if err := plan.propagateDelete(ctx, t.name, ch.old, 0); err != nil {
					return err
				}
			}
		}
		if len(updated) > 0 {
			if err := plan.propagateUpdateBatch(ctx, t.name, updated, 0); err != nil {
				return err
			}
		}
	}
	if plan.actions != nil && k.deferCascade {
		s := plan.triggerOwner
		if s == nil {
			return errTriggerShape
		}
		if err := plan.stageTriggeredMemory(ctx, s); err != nil {
			return err
		}
		k.pending = plan
		keepPlan = true
		return nil
	}
	return plan.commitMemory(ctx)
}

// memoryChangedCascade runs child AFTER triggers once the parent's AFTER
// triggers have finished, matching PostgreSQL 16 order.
type memoryChangedCascade struct{ keys *memoryChangedForeignKeys }

func (memoryChangedCascade) Changed(context.Context, *tableaccess.Changes) error { return nil }

func (mc *memoryChangedCascade) Done(ctx context.Context) error {
	k := mc.keys
	if k == nil || k.pending == nil {
		return nil
	}
	plan := k.pending
	k.pending = nil
	defer plan.close()
	s := plan.triggerOwner
	if s == nil {
		return errTriggerShape
	}
	return plan.actions.fire(ctx, s, true)
}

// changeRowsMemory runs UPDATE or DELETE of a memory or temporary table on the
// shared internal/stmt write loop.
func (c *conn) changeRowsMemory(
	ctx context.Context,
	s *stmt,
	tbl *tempTable,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (res sqldriver.Result, resultErr error) {
	if returning != nil && returned == nil {
		return nil, errors.New("vibedb: internal RETURNING cursor is nil")
	}
	isUpdate := s.mutation.Kind() == query.DMLUpdate
	event := sqlast.TriggerDelete
	actions := hasDeleteTriggers(tbl.meta)
	if isUpdate {
		event = sqlast.TriggerUpdate
		actions = hasTriggerActions(tbl.meta)
	}
	var triggers dmlTriggers
	if actions {
		c.temps.beforeWrite()
		triggers = newDMLTriggers(s, tbl.meta, event, false)
		if (triggers.afterRows || triggers.afterStatement || triggers.beforeStatement) && c.triggerDepth == 0 {
			mark, err := s.beginMemoryTrigger(ctx, tbl)
			if err != nil {
				return nil, err
			}
			defer func() { resultErr = c.finishMemoryTrigger(mark, resultErr) }()
		}
		if err := triggers.fireBefore(ctx); err != nil {
			return nil, err
		}
	}

	// Pop connection-owned scratch so nested trigger mutations stay re-entrant.
	m := c.memoryChange
	if c.memoryChange = nil; m == nil {
		m = new(memoryChange)
	}
	w, access := &m.work, &m.access
	limits := tempMutationLimits()
	wrap := tbl.asTableWrapper()
	defer func() {
		access.forget()
		access.c, access.table, access.before, access.marked, access.privateDelete = nil, nil, nil, false, false
		if m.keys.pending != nil {
			m.keys.pending.close()
		}
		clear(m.keys.changes)
		changes, arena := m.keys.changes[:0], m.keys.arena[:0]
		if 64*cap(changes) > maxRetainedAccessBytes {
			changes = nil
		}
		if cap(arena) > maxRetainedAccessBytes {
			arena = nil
		}
		m.keys = memoryChangedForeignKeys{changes: changes, arena: arena}
		m.cascade = memoryChangedCascade{}
		if cap(m.keyBuf) > maxRetainedAccessBytes {
			m.keyBuf = nil
		} else {
			m.keyBuf = m.keyBuf[:0]
		}
		w.end()
		w.log.Close()
		c.memoryChange = m
	}()

	var source dml.Source = &w.remove
	var rules dml.Rules
	var filter *sqlast.SelectStmt
	if isUpdate {
		if err := c.beginUpdateRows(&w.rows, s.mutation, args, wrap, tbl.schema, &c.insertTape, limits); err != nil {
			return nil, err
		}
		w.rows.synthetic = tbl.syntheticPK
		if c.temps != nil && c.temps.extensions != nil {
			w.rows.extensions = c.temps.extensions
		}
		w.update.Table = &w.rows
		source, rules = &w.update, &w.update
		filter = s.tree.Update.Filter
	} else {
		if actions {
			w.removals = rowRemovals{meta: tbl.meta, maxBytes: limits.MaxDocumentBytes}
			rules = &w.removals
		}
		filter = s.tree.Delete.Filter
	}

	var keys []string
	var err error
	if join := s.mutation.JoinFilter(); join != nil {
		deps := selectExecutablePhysicalDependencies(filter)
		tables, sErr := c.snapshotTables(ctx, deps, tbl.name)
		if sErr != nil {
			return nil, sErr
		}
		driving := join.Table()
		if driving == "" && len(deps) > 0 {
			driving = deps[0].name
		}
		cur, rErr := join.RunInto(&c.exec, query.FromNamedSnapshots(tables, driving), args)
		if rErr != nil {
			return nil, rErr
		}
		var updTree *sqlast.UpdateStmt
		if isUpdate {
			updTree = s.tree.Update
			w.rows.joined = &w.joined
		}
		if err = w.joined.readTemp(ctx, &cur, tbl, updTree, limits.MaxKeyBytes, limits.MaxDocumentBytes); err != nil {
			return nil, err
		}
		keys = w.joined.keys
	} else if !isUpdate {
		var point *sqlast.Expr
		if !actions && returning == nil && tbl.incoming == 0 && c.memory != nil && !tbl.syntheticPK && len(tbl.primaries) <= 1 && filter != nil && filter.Where != nil {
			point = s.memoryMutationPoint(tbl, filter.Where)
		}
		if point != nil {
			keys, _, _, err = c.matchMemoryPoint(s, tbl, point, args)
		} else if tbl.rows.count == 0 {
			keys = nil
		} else {
			keys, err = c.matchTempFilterKeys(ctx, s.mutation, args, tbl, m)
		}
		if err != nil {
			return nil, err
		}
	} else {
		var point *sqlast.Expr
		if c.memory != nil && !tbl.syntheticPK && len(tbl.primaries) <= 1 && filter != nil && filter.Where != nil {
			point = s.memoryMutationPoint(tbl, filter.Where)
		}
		if point != nil {
			keys, _, _, err = c.matchMemoryPoint(s, tbl, point, args)
		} else if tbl.rows.count == 0 {
			keys = nil
		} else {
			keys, err = c.matchTempFilterKeys(ctx, s.mutation, args, tbl, m)
		}
		if err != nil {
			return nil, err
		}
	}

	if len(keys) > 0 && !actions {
		c.temps.beforeWrite()
	}

	hasTriggers := triggers.afterRows || triggers.afterStatement
	incoming := tbl.incoming > 0
	outgoing := len(tbl.fks) > 0
	if incoming || outgoing {
		m.keys.conn = c
		m.keys.table = tbl
		m.keys.owner = s
		m.keys.incoming = incoming
		m.keys.deferCascade = hasTriggers && incoming
		m.keys.pending = nil
		m.keys.changes = m.keys.changes[:0]
		m.keys.arena = m.keys.arena[:0]
		w.after = append(w.after, &m.keys)
	}
	last := &w.after
	if hasTriggers {
		w.log.Readers = w.log.Readers[:0]
		last = &w.log.Readers
		w.after = append(w.after, &w.log)
		w.triggers = changedTriggers{triggers}
		*last = append(*last, &w.triggers)
		if m.keys.deferCascade {
			m.cascade = memoryChangedCascade{keys: &m.keys}
			*last = append(*last, &m.cascade)
		}
	}
	if returning != nil {
		w.returning = changedReturning{returningRows: returningRows{conn: c, statement: returning}}
		if len(w.joined.source.ends) != 0 {
			w.returning.joined = &w.joined
		}
		*last = append(*last, &w.returning)
	}

	privateDelete := !isUpdate && len(keys) == 1 && !actions && returning == nil &&
		c.memory != nil && c.triggerDepth == 0 && !c.inActiveTx() && len(tbl.fks) == 0 && tbl.incoming == 0
	access.c, access.table, access.privateDelete = c, tbl, privateDelete
	rows := dml.Rows{Reader: access, Keys: keys}
	if isUpdate {
		w.update.Select(rows)
	} else {
		w.remove.Select(rows)
		w.remove.KeysOnly = len(w.after) == 0 && rules == nil
	}
	n, err := w.write.Run(ctx, source, dml.Target{Whole: privateDelete, Txn: access, Writer: access, Rules: rules, After: w.after})
	if err != nil {
		return nil, err
	}
	if returning != nil {
		*returned = w.returning.cursor
	}
	if !c.inActiveTx() {
		c.temps.applyOnCommit()
	}
	return result{affected: n}, nil
}
