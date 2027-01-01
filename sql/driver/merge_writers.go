package driver

import (
	"bytes"
	"context"

	"github.com/thesyncim/vibejson/x/byteview"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/pkg/tableaccess"
	"github.com/thesyncim/vibedb/query"
)

// memoryMergeWriter applies MERGE changes row by row to a staged copy of a
// memory or temporary table, checking primary key and unique rules after each
// row so error ordering matches PostgreSQL 16 and cluster MERGE.
type memoryMergeWriter struct {
	c       *conn
	owner   *stmt
	tbl     *tempTable
	staged  *tempTable
	unique  bool
	plan    *fkMutationPlan
	deleted [][]byte
	updates []fkRowUpdate
}

func (w *memoryMergeWriter) Apply(ctx context.Context, c *tableaccess.Changes) (int, error) {
	staged := w.staged
	for i := range c.Len() {
		if i&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return i, err
			}
		}
		oldKey, old := c.Old(i)
		newKey, doc := c.New(i)
		switch c.Kind(i) {
		case tableaccess.Delete:
			okStr := byteview.String(oldKey)
			staged.rows.remove(okStr)
			if w.plan != nil {
				oldCopy := bytes.Clone(old)
				w.plan.recordEdit(w.tbl.name, string(oldKey), oldCopy, nil, true, true)
				w.deleted = append(w.deleted, oldCopy)
			}
		case tableaccess.Insert:
			nkStr := byteview.String(newKey)
			if staged.rows.get(nkStr) != nil {
				return i, w.c.duplicateKey(string(newKey))
			}
			var dir *uniqueDirectory
			if w.unique {
				var err error
				if dir, err = staged.rows.openUnique(ctx, staged.meta.Indexes); err != nil {
					return i, err
				}
				if err := dir.check(&staged.rows, nkStr, doc, -1); err != nil {
					return i, err
				}
				dir.keep = true
			}
			key, owned := staged.rows.insert(string(newKey), doc)
			if dir != nil {
				dir.keep = false
			}
			if w.plan != nil {
				live := w.tbl.rows.get(key)
				w.plan.recordEdit(w.tbl.name, key, live, owned, false, live != nil)
			}
		case tableaccess.Update:
			okStr := byteview.String(oldKey)
			nkStr := byteview.String(newKey)
			moves := c.Moves(i)
			row := -1
			if moves {
				staged.rows.remove(okStr)
				if w.plan != nil {
					w.plan.recordEdit(w.tbl.name, string(oldKey), bytes.Clone(old), nil, true, true)
				}
				if staged.rows.get(nkStr) != nil {
					return i, w.c.duplicateKey(string(newKey))
				}
			} else {
				row, _ = staged.rows.readKey(nkStr, nil)
			}
			var dir *uniqueDirectory
			if w.unique {
				var err error
				if dir, err = staged.rows.openUnique(ctx, staged.meta.Indexes); err != nil {
					return i, err
				}
				if err := dir.check(&staged.rows, nkStr, doc, row); err != nil {
					return i, err
				}
				dir.keep = true
			}
			var key string
			var owned []byte
			if moves {
				key, owned = staged.rows.insert(string(newKey), doc)
			} else {
				key, owned = staged.rows.put(nkStr, doc)
			}
			if dir != nil {
				dir.keep = false
			}
			if w.plan != nil {
				live := w.tbl.rows.get(key)
				w.plan.recordEdit(w.tbl.name, key, live, owned, false, live != nil)
				w.updates = append(w.updates, fkRowUpdate{oldDoc: bytes.Clone(old), newDoc: owned})
			}
		}
	}
	return c.Len(), nil
}

func (w *memoryMergeWriter) Touched(context.Context, tableaccess.Mark, [][]byte, []bool) error {
	return nil
}

// txMergeWriter applies MERGE changes row by row to a durable transaction
// overlay, checking primary key, unique index, and exclusion rules after each
// row so error ordering matches PostgreSQL 16 and cluster MERGE.
type txMergeWriter struct {
	t      *tx
	state  *txTable
	table  string
	staged [2]stagedTxMutation
	guard  [1]string
}

func (w *txMergeWriter) Apply(ctx context.Context, c *tableaccess.Changes) (int, error) {
	if err := w.t.conn.applyTxMergeChanges(ctx, w.t, w.state, w.table, c); err != nil {
		return 0, err
	}
	return c.Len(), nil
}

func (c *conn) applyTxMergeChanges(ctx context.Context, t *tx, state *txTable, tableName string, ch *tableaccess.Changes) error {
	if err := t.spillFailure(); err != nil {
		return err
	}
	var staged [2]stagedTxMutation
	var guard [1]string
	for i := range ch.Len() {
		if i&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		oldKey, _ := ch.Old(i)
		newKey, doc := ch.New(i)
		var batch []stagedTxMutation
		switch ch.Kind(i) {
		case tableaccess.Delete:
			okStr := string(oldKey)
			guard[0] = okStr
			if err := t.consumePrimaryMutationGuard(tableName, guard[:]); err != nil {
				return err
			}
			staged[0] = stagedTxMutation{key: okStr, remove: true, existed: true}
			batch = staged[:1]
		case tableaccess.Insert:
			nkStr := string(newKey)
			present, err := state.contains(nkStr)
			if err != nil {
				return err
			}
			if present {
				return t.conn.duplicateKey(nkStr)
			}
			staged[0] = stagedTxMutation{key: nkStr, document: bytes.Clone(doc), existed: false}
			batch = staged[:1]
		case tableaccess.Update:
			okStr := string(oldKey)
			guard[0] = okStr
			if err := t.consumePrimaryMutationGuard(tableName, guard[:]); err != nil {
				return err
			}
			if ch.Moves(i) {
				nkStr := string(newKey)
				present, err := state.contains(nkStr)
				if err != nil {
					return err
				}
				if present {
					return t.conn.duplicateKey(nkStr)
				}
				staged[0] = stagedTxMutation{key: okStr, remove: true, existed: true}
				staged[1] = stagedTxMutation{key: nkStr, document: bytes.Clone(doc), existed: false}
				batch = staged[:2]
			} else {
				staged[0] = stagedTxMutation{key: okStr, document: bytes.Clone(doc), existed: true}
				batch = staged[:1]
			}
		}
		if err := t.admitStagedMutations(tableName, state, batch); err != nil {
			return err
		}
		if err := t.resolveStagedMutationsContext(ctx, state, batch); err != nil {
			return err
		}
		if err := state.checkUnique(ctx, batch); err != nil {
			return err
		}
		if err := t.conn.db.validateTxExcludeLocked(state.name, state, batch); err != nil {
			return err
		}
		if err := t.applyResolvedMutations(state, batch); err != nil {
			return err
		}
	}
	return nil
}

func (w *txMergeWriter) Touched(context.Context, tableaccess.Mark, [][]byte, []bool) error {
	return nil
}

type mergeTriggerReader struct{ dmlTriggers }

func (d *mergeTriggerReader) Changed(ctx context.Context, c *tableaccess.Changes) error {
	if !d.afterRows {
		return nil
	}
	for i := range c.Len() {
		var doc, old []byte
		event := sqlast.TriggerInsert
		switch c.Kind(i) {
		case tableaccess.Insert:
			_, doc = c.New(i)
		case tableaccess.Update:
			event = sqlast.TriggerUpdate
			_, doc = c.New(i)
			_, old = c.Old(i)
		case tableaccess.Delete:
			event = sqlast.TriggerDelete
			_, old = c.Old(i)
		}
		if err := d.fireRow(ctx, doc, old, event); err != nil {
			return err
		}
	}
	return nil
}

func (d *mergeTriggerReader) Done(ctx context.Context) error { return d.fireAfter(ctx) }

type mergeImageCollector struct{ images [][]byte }

func (r *mergeImageCollector) Changed(_ context.Context, c *tableaccess.Changes) error {
	for i := range c.Len() {
		_, doc := c.New(i)
		if c.Kind(i) == tableaccess.Delete {
			_, doc = c.Old(i)
		}
		r.images = append(r.images, bytes.Clone(doc))
	}
	return nil
}

func (r *mergeImageCollector) Done(context.Context) error { return nil }

type mergeTXForeignKeys struct {
	t            *tx
	owner        *stmt
	table        string
	incoming     bool
	deferCascade bool
	pending      *fkMutationPlan
	changes      []keptChange
	arena        []byte
}

func (k *mergeTXForeignKeys) keep(b []byte) []byte {
	start := len(k.arena)
	k.arena = append(k.arena, b...)
	return k.arena[start:len(k.arena):len(k.arena)]
}

func (k *mergeTXForeignKeys) Changed(_ context.Context, c *tableaccess.Changes) error {
	for i := range c.Len() {
		var kept keptChange
		switch c.Kind(i) {
		case tableaccess.Delete:
			oldKey, old := c.Old(i)
			kept.oldKey, kept.old = k.keep(oldKey), k.keep(old)
		case tableaccess.Update:
			oldKey, old := c.Old(i)
			key, doc := c.New(i)
			kept.oldKey, kept.old = k.keep(oldKey), k.keep(old)
			kept.key, kept.doc = k.keep(key), k.keep(doc)
		case tableaccess.Insert:
			key, doc := c.New(i)
			kept.key, kept.doc = k.keep(key), k.keep(doc)
		}
		k.changes = append(k.changes, kept)
	}
	return nil
}

func (k *mergeTXForeignKeys) Done(ctx context.Context) error {
	if len(k.changes) == 0 {
		return nil
	}
	db := k.t.conn.db
	db.mu.RLock()
	defer db.mu.RUnlock()
	plan := k.t.conn.exprEnv().newFKMutationPlan(db, k.t)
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
		oldKey, key := byteview.String(ch.oldKey), byteview.String(ch.key)
		switch {
		case ch.doc == nil:
			plan.recordStoredEdit(k.table, oldKey, ch.old, nil, true, true)
		case ch.old == nil:
			plan.recordStoredEdit(k.table, key, nil, ch.doc, false, false)
		case oldKey != key:
			plan.recordStoredEdit(k.table, oldKey, ch.old, nil, true, true)
			plan.recordStoredEdit(k.table, key, nil, ch.doc, false, false)
			updated = append(updated, fkRowUpdate{oldDoc: ch.old, newDoc: ch.doc})
		default:
			plan.recordStoredEdit(k.table, key, ch.old, ch.doc, false, true)
			updated = append(updated, fkRowUpdate{oldDoc: ch.old, newDoc: ch.doc})
		}
	}
	if k.incoming {
		for i := range k.changes {
			if ch := &k.changes[i]; ch.doc == nil {
				if err := plan.propagateDelete(ctx, k.table, ch.old, 0); err != nil {
					return err
				}
			}
		}
		if len(updated) > 0 {
			if err := plan.propagateUpdateBatch(ctx, k.table, updated, 0); err != nil {
				return err
			}
		}
	}
	if plan.actions != nil {
		if k.deferCascade {
			if err := plan.stageTriggeredTx(ctx, k.owner); err != nil {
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

type mergeTXCascade struct{ fk *mergeTXForeignKeys }

func (c *mergeTXCascade) Changed(context.Context, *tableaccess.Changes) error { return nil }

func (c *mergeTXCascade) Done(ctx context.Context) error {
	if c.fk == nil || c.fk.pending == nil {
		return nil
	}
	plan := c.fk.pending
	c.fk.pending = nil
	defer plan.close()
	db := c.fk.t.conn.db
	db.mu.RLock()
	defer db.mu.RUnlock()
	return plan.finishCascadeTx(ctx, c.fk.owner)
}

// mergeReturning projects RETURNING over each written row's image, in action
// order.
func (c *conn) mergeReturning(plan *MergePlan, images [][]byte, args []any) ([]string, [][]query.Cell, error) {
	cols := append([]string(nil), plan.returning.Columns()...)
	if len(images) == 0 {
		return cols, nil, nil
	}
	c.pointDocs.Reset()
	for _, doc := range images {
		if _, err := c.pointDocs.Append(doc); err != nil {
			return nil, nil, err
		}
	}
	var exec query.Exec
	exec.Options = c.exec.Options
	defer exec.Release()
	cur, err := plan.returning.RunInto(&exec, query.FromSegment(&c.pointDocs), args)
	if err != nil {
		return nil, nil, err
	}
	var out [][]query.Cell
	for cur.Next() {
		row := make([]query.Cell, len(cols))
		for ci := range cols {
			cell, err := cloneMergeCell(cur.Cell(ci))
			if err != nil {
				return nil, nil, err
			}
			row[ci] = cell
		}
		out = append(out, row)
	}
	return cols, out, nil
}
