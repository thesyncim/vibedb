package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	dml "github.com/thesyncim/vibedb/internal/stmt"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// fileChanges is a file table to an INSERT ... ON CONFLICT outside a
// transaction. The caller holds the database lock, so nobody else writes. The
// statement's changes wait in a write set over a snapshot, where its later
// rows find them, and Commit stores them as one atomic batch.
type fileChanges struct {
	c          *conn
	table      *table
	name       string
	limits     durable.Options
	referenced bool // a foreign key refers to the table

	base   uniqueBase // the snapshot and writes
	writes txWriteSet
	spare  mutationPool
	arena  []byte // keys and documents of writes and updated
	size   int    // bytes in writes
	claims tableaccess.Claims
	staged []stagedTxMutation
	raw    []byte
	probe  uniqueProbe

	updated []fkRowUpdate // changed rows, when referenced
	moved   bool          // a row changed its key
	seeds   []seedDocument
	removed []string
}

func (a *fileChanges) open(c *conn, name string, t *table, limits durable.Options) error {
	a.c, a.table, a.name, a.limits = c, t, name, limits
	a.referenced = c.db.hasReferencingForeignKeysLocked(name)
	a.base = uniqueBase{table: t, writes: &a.writes, maxKeyBytes: limits.MaxKeyBytes}
	if err := a.probe.open(t.meta.Indexes); err != nil {
		return err
	}
	if t.collection == nil {
		return nil
	}
	if err := t.collection.SnapshotInto(&c.insertSnapshot); err != nil {
		return err
	}
	a.base.snapshot = &c.insertSnapshot
	return nil
}

// closeSnapshot ends the reads, which must happen before the table is
// written.
func (a *fileChanges) closeSnapshot() error {
	a.probe.close()
	if a.base.snapshot == nil {
		return nil
	}
	a.base.snapshot = nil
	return a.c.insertSnapshot.Close()
}

func (a *fileChanges) close() {
	_ = a.closeSnapshot()
	a.forget()
	a.claims.Release(maxRetainedAccessBytes)
	clear(a.seeds)
	clear(a.removed)
	a.seeds, a.removed = a.seeds[:0], a.removed[:0]
	if 40*cap(a.seeds)+16*cap(a.removed)+48*(cap(a.staged)+cap(a.updated)) > maxRetainedAccessBytes {
		a.seeds, a.removed, a.staged, a.updated = nil, nil, nil, nil
	}
	if cap(a.arena) > maxRetainedFlatInsertBuf {
		a.arena = nil
	}
	if cap(a.raw) > maxRetainedAccessBytes {
		a.raw = nil
	}
	a.c, a.table, a.base = nil, nil, uniqueBase{}
}

// forget drops the changes.
func (a *fileChanges) forget() {
	for _, entry := range a.writes.pending {
		entry.bytes = nil // it is the arena's
	}
	a.spare = a.writes.recycle(a.spare)
	if a.writes.clear(); len(a.writes.order) == 0 && cap(a.writes.order) > maxReusableMutations {
		a.writes = txWriteSet{}
	}
	clear(a.staged)
	clear(a.updated)
	a.staged, a.updated = a.staged[:0], a.updated[:0]
	a.arena, a.size, a.moved = a.arena[:0], 0, false
}

func (a *fileChanges) Reader(string) (tableaccess.Reader, error) { return a, nil }
func (a *fileChanges) Writer(string) (tableaccess.Writer, error) { return a, nil }

// Mark is the start of the statement, which is all there is to go back to.
func (a *fileChanges) Mark(context.Context) (tableaccess.Mark, error)  { return tableaccess.Mark{}, nil }
func (a *fileChanges) Release(context.Context, tableaccess.Mark) error { return nil }
func (a *fileChanges) RollbackTo(context.Context, tableaccess.Mark) error {
	a.forget()
	return nil
}
func (a *fileChanges) Rollback() error { return a.RollbackTo(nil, tableaccess.Mark{}) }

func (a *fileChanges) Ordered() bool { return true }

// Scan is not needed: the statement's rows come from VALUES or a query.
func (a *fileChanges) Scan(context.Context, tableaccess.Span, *tableaccess.Pushdown, int, tableaccess.Sink) error {
	return tableaccess.ErrUnsupported
}

func (a *fileChanges) Get(ctx context.Context, keys [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	for i, key := range keys {
		if i&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		if m, written := a.writes.get(byteview.String(key)); written {
			if found[i] = !m.remove; found[i] {
				dst.Append(key, m.document())
			}
			continue
		}
		if found[i] = false; a.base.snapshot == nil {
			continue
		}
		var err error
		if a.raw, found[i], err = snapshotAppendRawForTable(a.table, a.base.snapshot, a.raw[:0], key); err != nil {
			return err
		}
		if found[i] {
			dst.Append(key, a.raw)
		}
	}
	return nil
}

func (a *fileChanges) Exists(ctx context.Context, keys [][]byte, found []bool) error {
	for i, key := range keys {
		if i&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		if m, written := a.writes.get(byteview.String(key)); written {
			found[i] = !m.remove
			continue
		}
		if found[i] = false; a.base.snapshot == nil {
			continue
		}
		var err error
		if found[i], err = snapshotContainsKeyForTable(a.table, a.base.snapshot, key); err != nil {
			return err
		}
	}
	return nil
}

func (a *fileChanges) Holders(ctx context.Context, index string, keys, docs [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	return a.probe.holders(ctx, &a.base, a, index, keys, docs, dst, found)
}

func (a *fileChanges) Tuples(dst []uint64, index string, key, doc []byte) ([]uint64, error) {
	return a.probe.hashes(dst, index, key, doc)
}

func (a *fileChanges) Touched(_ context.Context, _ tableaccess.Mark, keys [][]byte, touched []bool) error {
	for i, key := range keys {
		touched[i] = a.writes.has(byteview.String(key))
	}
	return nil
}

// Apply adds the changes to the write set. It checks the whole batch first.
func (a *fileChanges) Apply(ctx context.Context, c *tableaccess.Changes) (int, error) {
	if err := a.claims.ReadKeys(ctx, a, c); err != nil {
		return 0, err
	}
	clear(a.staged)
	a.staged = a.staged[:0]
	rows, taken := c.Len(), error(nil)
	for i := range c.Len() {
		oldKey, old := c.Old(i)
		key, document := c.New(i)
		if !a.claims.Take(c, i) {
			rows, taken = i, a.c.duplicateKey(byteview.String(key))
			break
		}
		kind := c.Kind(i)
		switch {
		case kind == tableaccess.Insert:
			a.stage(key, document, false, false)
		case kind == tableaccess.Delete:
			a.stage(oldKey, nil, true, true)
		case c.Moves(i):
			a.moved = true
			a.stage(oldKey, nil, true, true)
			a.stage(key, document, false, false)
		default:
			a.stage(key, document, false, true)
		}
		if kind == tableaccess.Update && a.referenced {
			a.updated = append(a.updated, fkRowUpdate{oldDoc: a.keep(old), newDoc: a.keep(document)})
		}
	}
	// A unique value an earlier row lacks decides the error before a primary
	// key a later row lacks.
	if _, err := checkUniqueChanges(ctx, a.probe.indexes, a.base, a.staged); err != nil {
		return 0, err
	}
	if taken != nil {
		return rows, taken
	}
	for i := range a.staged {
		if err := a.write(&a.staged[i]); err != nil {
			return 0, err
		}
	}
	return rows, nil
}

// stage adds one row to the batch. stored says the table has a row with this
// key, unless the statement has written the key and so knows better.
func (a *fileChanges) stage(key, document []byte, remove, stored bool) {
	name := byteview.String(key)
	if entry, written := a.writes.get(name); written {
		stored = entry.existed
	}
	a.staged = append(a.staged, stagedTxMutation{key: name, document: document, remove: remove, existed: stored})
}

func (a *fileChanges) write(m *stagedTxMutation) error {
	entry, written := a.writes.entry(m.key)
	if written {
		a.size -= len(entry.bytes)
	} else {
		if a.writes.count() >= a.limits.MaxBatchDocuments {
			return fmt.Errorf("vibedb: INSERT changes more than %d rows of table %q: %w",
				a.limits.MaxBatchDocuments, a.name, durable.ErrBatchTooLarge)
		}
		a.size += len(m.key)
	}
	if a.size += len(m.document); a.size > a.limits.MaxBatchBytes {
		return fmt.Errorf("vibedb: INSERT exceeds the %d-byte durable batch limit: %w",
			a.limits.MaxBatchBytes, durable.ErrBatchTooLarge)
	}
	if !written {
		entry = a.spare.take()
		entry.existed = m.existed
		a.writes.insert(byteview.String(a.keep(byteview.Bytes(m.key))), entry)
	}
	entry.bytes, entry.remove = a.keep(m.document), m.remove
	return nil
}

// keep copies b for the rest of the statement. A growing arena leaves earlier
// copies where they are.
func (a *fileChanges) keep(b []byte) []byte {
	start := len(a.arena)
	a.arena = append(a.arena, b...)
	return a.arena[start:len(a.arena):len(a.arena)]
}

// Commit checks what needs the whole statement and stores the changes.
func (a *fileChanges) Commit(ctx context.Context) error {
	for i := range a.writes.count() {
		key, m := a.writes.at(i)
		if m.remove {
			a.removed = append(a.removed, key)
		} else {
			a.seeds = append(a.seeds, seedDocument{key: key, document: m.document()})
		}
	}
	if len(a.seeds) == 0 && len(a.removed) == 0 {
		return nil
	}
	d := a.c.db
	if err := d.validateExcludeConstraintsLocked(a.name, a.seeds, a.removed, true); err != nil {
		return err
	}
	if err := a.closeSnapshot(); err != nil {
		return err
	}
	if a.moved || len(a.updated) != 0 {
		return a.commitUpdates(ctx)
	}
	if err := d.validateInsertForeignKeysAutocommitLocked(ctx, a.name, a.table, a.seeds); err != nil {
		return err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	return d.storeRowsLocked(a.name, a.table, a.seeds)
}

// commitUpdates stores the changes with what the ON UPDATE rules of foreign
// keys do to other rows, as one batch over all their tables.
func (a *fileChanges) commitUpdates(ctx context.Context) error {
	plan := newFKMutationPlan(a.c.db, nil, a.c.exprEnv())
	defer plan.close()
	snapshot, err := plan.getSnapshot(a.name)
	if err != nil {
		return err
	}
	for i := range a.writes.count() {
		key, m := a.writes.at(i)
		var old []byte
		if m.existed && snapshot != nil {
			if old, _, err = snapshotAppendRawForTable(a.table, snapshot, nil, byteview.Bytes(key)); err != nil {
				return err
			}
		}
		plan.recordEdit(a.name, key, old, m.document(), m.remove, m.existed)
	}
	if err := plan.propagateUpdateBatch(ctx, a.name, a.updated, 0); err != nil {
		return err
	}
	return plan.commitAutocommitLocked(ctx)
}

// fileUpsert is what a connection keeps for INSERT ... ON CONFLICT into file
// tables outside a transaction.
type fileUpsert struct {
	work    insertWork
	changes fileChanges
}

// upsertLocked runs INSERT ... ON CONFLICT into a file table outside a
// transaction. selected holds the rows of its query, if it has one.
func (c *conn) upsertLocked(ctx context.Context, statement *query.DMLStatement, args []any, t *table, limits durable.Options, selected [][]byte, returning *query.Statement, returned *query.Cursor) (sqldriver.Result, error) {
	rows, err := c.runUpsertLocked(ctx, statement, args, t, limits, selected, returning, returned, nil)
	if err != nil {
		return nil, err
	}
	return affectedResult(rows), nil
}

// runUpsertLocked is upsertLocked, which with images visits the changes
// instead of storing them.
func (c *conn) runUpsertLocked(ctx context.Context, statement *query.DMLStatement, args []any, t *table, limits durable.Options, selected [][]byte, returning *query.Statement, returned *query.Cursor, images *mutationImages) (int64, error) {
	if returning != nil && returned == nil {
		return 0, errors.New("vibedb: internal RETURNING cursor is nil")
	}
	tree := statement.Tree().Insert
	if err := validateConflictAction(statement, tree.Table, t.meta, args); err != nil {
		return 0, err
	}
	if c.fileUpsert == nil {
		c.fileUpsert = new(fileUpsert)
	}
	w, changes := &c.fileUpsert.work, &c.fileUpsert.changes
	c.flatInsertBuf, c.insertKeyRaw = c.flatInsertBuf[:0], c.insertKeyRaw[:0]
	w.begin(ctx, valuesInsert{
		rows:      newInsertRows(len(tree.Rows)+len(selected), t.meta, t.schema, tree.Overriding, c.exprEnv(), limits.MaxDocumentBytes, &c.insertTape),
		statement: statement, insert: tree, args: args,
		primary: t.primary, primaries: t.primaries, maxKeyBytes: limits.MaxKeyBytes,
		rawValidated: c.argsRawValidated,
		documents:    &c.flatInsertBuf, keys: &c.insertKeyRaw,
	}, c.clusterBinding(tree.Table), insertBatchRows)
	w.selected = selected
	defer func() {
		changes.close()
		w.end()
		c.resetInsertScratch()
	}()
	if w.values.rows.triggers {
		// Trigger tables insert through a transaction, which runs the rows'
		// AFTER actions.
		return 0, errTriggerShape
	}
	if err := changes.open(c, tree.Table, t, limits); err != nil {
		return 0, err
	}
	var table tableaccess.Prober = changes
	if images != nil {
		images.fileChanges, table = changes, images
	}
	source, rules, err := w.source(c, table, changes, limits, false)
	if err != nil {
		return 0, err
	}
	if returning != nil {
		w.returning = returningRows{conn: c, statement: returning}
		w.after = append(w.after, &w.returning)
	}
	rows, err := w.write.Run(ctx, source, dml.Target{Whole: true, Txn: changes, Writer: changes, Rules: rules, After: w.after})
	switch {
	case err != nil:
	case images != nil:
		err = images.finish()
	default:
		err = changes.Commit(ctx)
	}
	if err != nil {
		return 0, conflictError(err)
	}
	if returning != nil {
		*returned = w.returning.cursor
	}
	return rows, nil
}
