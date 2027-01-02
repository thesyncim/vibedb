package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	dml "github.com/thesyncim/vibedb/pkg/stmt"
	"github.com/thesyncim/vibedb/pkg/tableaccess"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
	"github.com/thesyncim/vibemem/scratchlease"
)

// File UPDATE and DELETE run under the exclusive database lock. Keep one
// idle workspace per database, including small buffers for a point write.
// A nested change cannot take an active workspace.
type fileChange struct {
	work   changeWork
	access fileAccess
	seed   [1]seedDocument
	tape   [24]vibejson.IndexEntry
	raw    [256]byte // typed input followed by its decoded JSON image
	doc    [128]byte
	key    [32]byte
}

var fileChangeLeases scratchlease.WithFirst[fileChange]

func (d *database) takeFileChangeLocked() *fileChange {
	f := d.fileChange
	d.fileChange = nil
	if f == nil {
		f = fileChangeLeases.Acquire()
	}
	if f.access.rows == nil {
		f.access.rows = f.seed[:0]
	}
	if f.access.raw == nil {
		f.access.raw = f.raw[:0]
	}
	u := &f.work.rows
	if u.set.doc == nil {
		u.set.doc = f.doc[:0]
	}
	if u.set.tape == nil {
		u.set.tape = f.tape[:0]
	}
	if u.keys == nil {
		u.keys = f.key[:0]
	}
	return f
}

// Called after the last synchronous Commit or on any earlier exit.
// RETURNING has already copied its images into the connection's pointDocs.
func (d *database) putFileChangeLocked(f *fileChange) {
	f.work.end()
	// A panic can skip the statement runner's normal release of borrows.
	// Discard the whole lease before writeTurn forwards the panic.
	if cause := recover(); cause != nil {
		f.release()
		panic(cause)
	}
	a := &f.access
	clear(f.seed[:])
	*a = fileAccess{
		claims:  a.claims,
		rows:    memlife.ResetSlice(a.rows, maxRetainedInsertSeeds),
		removed: memlife.ResetSlice(a.removed, maxRetainedAccessBytes/16),
		raw:     memlife.ReuseBytes(a.raw, maxRetainedAccessBytes),
	}
	if d.fileChange != nil || d.closed {
		f.release()
		return
	}
	d.fileChange = f
}

func (f *fileChange) release() {
	if seen := f.work.joined.seen; seen != nil {
		_ = seen.Close()
	}
	fileChangeLeases.Release(f)
}

func (d *database) releaseFileChangeLocked() {
	if f := d.fileChange; f != nil {
		d.fileChange = nil
		f.release()
	}
}

var errRetryWithRowLocks = errors.New("vibedb: retry autocommit mutation with row locks")

// changeRowsLocked runs an UPDATE or DELETE of a file table outside a
// transaction. The caller holds the database lock.
func (c *conn) changeRowsLocked(ctx context.Context, statement *query.DMLStatement, args []any, t *table, returning *query.Statement, returned *query.Cursor) (sqldriver.Result, error) {
	if c.db.rowLocks.hasActive() {
		return nil, errRetryWithRowLocks
	}
	if returning != nil && returned == nil {
		return nil, errors.New("vibedb: internal RETURNING cursor is nil")
	}
	limits, err := t.mutationLimits()
	if err != nil {
		return nil, err
	}
	if statement.Kind() == query.DMLUpdate {
		if res, handled, derr := c.tryExecCompositePKUpdateLocked(statement, args, t, limits, returning); handled {
			return res, derr
		}
		if returning == nil && t.isColumnar() {
			if res, handled, cerr := c.tryExecColumnarUpdateLocked(ctx, statement, args, t, limits); handled {
				return res, cerr
			}
		}
	} else {
		if res, handled, derr := c.tryExecCompositePKDeleteLocked(statement, args, t, limits, returning); handled {
			return res, derr
		}
	}
	f := c.db.takeFileChangeLocked()
	defer c.db.putFileChangeLocked(f)
	name, w, access := statement.Table(), &f.work, &f.access
	access.c, access.table, access.name, access.limits = c, t, name, limits

	update := statement.Kind() == query.DMLUpdate
	var source dml.Source = &w.remove
	var rules dml.Rules
	if update {
		// SET finishes reading the source index before the replacement is
		// validated, so those two phases can share one tape.
		if err := c.beginUpdateRows(&w.rows, statement, args, t, t.schema, &w.rows.set.tape, limits); err != nil {
			return nil, err
		}
		w.update.Table = &w.rows
		source, rules = &w.update, &w.update
	} else if err := c.routeDelete(statement, args); err != nil {
		return nil, err
	}
	keys, err := c.changedKeysLocked(ctx, statement, args, t, limits, w)
	if err != nil {
		return nil, err
	}

	incoming := c.db.hasReferencingForeignKeysLocked(name)
	foreign := incoming || update && len(t.meta.ForeignKeys) != 0
	if foreign || update && assignsKey(statement.Tree().Update, t.meta) {
		w.keys = changedForeignKeys{conn: c, table: name, foreign: foreign, incoming: incoming}
		w.after = append(w.after, &w.keys)
		access.keys = &w.keys
	}
	if update && t.meta.Partitioning != nil && t.meta.Partitioning.isChild() {
		w.after = append(w.after, &partitionChildUpdateGuard{db: c.db, table: t, locked: true})
	}
	if returning != nil {
		w.returning = changedReturning{returningRows: returningRows{conn: c, statement: returning}}
		if len(w.joined.source.ends) != 0 {
			w.returning.joined = &w.joined
		}
		w.after = append(w.after, &w.returning)
	}
	rows := dml.Rows{Reader: access, Keys: keys, Whole: true}
	access.oneRow = len(keys) == 1
	if update {
		w.rows.oneRow = access.oneRow
		w.update.Select(rows)
	} else {
		w.remove.Select(rows)
		w.remove.KeysOnly = len(w.after) == 0
	}
	n, err := w.write.Run(ctx, source, dml.Target{Whole: true, Txn: access, Writer: access, Rules: rules, After: w.after})
	if err == nil {
		err = access.Commit(ctx)
	}
	if err != nil {
		return nil, err
	}
	if returning != nil {
		*returned = w.returning.cursor
	}
	return affectedResult(n), nil
}

// assignsKey reports whether an UPDATE can store rows under other keys.
func assignsKey(update *sqlast.UpdateStmt, meta *tableMeta) bool {
	if len(meta.PrimaryKeys) == 0 {
		return assignsKeyPointer(update, meta, meta.PrimaryKey)
	}
	for _, key := range meta.PrimaryKeys {
		if assignsKeyPointer(update, meta, key) {
			return true
		}
	}
	return false
}

func assignsKeyPointer(update *sqlast.UpdateStmt, meta *tableMeta, pointer string) bool {
	if len(pointer) > 1 {
		if i := strings.IndexByte(pointer[1:], '/'); i >= 0 {
			pointer = pointer[:i+1]
		}
	}
	column := columnNameFromPointer(pointer)
	for i := range update.Assignments {
		if update.Assignments[i].Column == column {
			return true
		}
	}
	if meta.Schema == nil {
		return false
	}
	for i := range meta.Schema.Fields {
		if field := &meta.Schema.Fields[i]; field.Path == pointer && field.GeneratedExpr != "" {
			return true
		}
	}
	return false
}

// partitionChildUpdateGuard enforces child partition bounds on direct child UPDATEs.
type partitionChildUpdateGuard struct {
	db     *database
	table  *table
	locked bool
}

func (g *partitionChildUpdateGuard) Changed(ctx context.Context, changes *tableaccess.Changes) error {
	pm := g.table.meta.Partitioning
	isDefault := len(pm.Children) == 0
	var parent *table
	if isDefault {
		if g.locked {
			parent = g.db.tables.get(pm.Parent)
		} else {
			g.db.mu.RLock()
			parent = g.db.tables.get(pm.Parent)
			if parent != nil && parent.meta != nil && parent.meta.Partitioning != nil {
				cloned := parent.meta.clone()
				cloned.Partitioning = parent.meta.Partitioning.clone()
				parent = &table{meta: cloned}
			}
			g.db.mu.RUnlock()
		}
	}
	var keyScratch []byte
	for i := range changes.Len() {
		if changes.Kind(i) == tableaccess.Delete {
			continue
		}
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		_, doc := changes.New(i)
		kNum, kStr, kIsNum, err := extractDocPartitionKey(doc, pm, &keyScratch)
		if err != nil {
			return newPartitionError("23514", ErrCheckViolation, "vibedb: %s", err.Error())
		}
		if err := checkChildPartitionBound(pm, parent, isDefault, kNum, kStr, kIsNum); err != nil {
			return newPartitionError("23514", ErrCheckViolation, "%s", err.Error())
		}
	}
	return nil
}

func (g *partitionChildUpdateGuard) Done(context.Context) error { return nil }

func resolveCompositePKPointKey(
	where *sqlast.Expr,
	meta *tableMeta,
	args []any,
	maxKeyBytes int,
	dst []string,
) ([]string, bool, error) {
	if where == nil || len(meta.PrimaryKeys) <= 1 || len(meta.PrimaryKeys) > compositePKMaxCols {
		return dst, false, nil
	}
	ops, arity, ok := matchCompositePKPointPredicate(where, meta.PrimaryKeys)
	if !ok {
		return dst, false, nil
	}
	var keyBuf [256]byte
	key, matchable, err := bindCompositePKKeyStack(keyBuf[:], &ops, arity, args, maxKeyBytes)
	if err != nil {
		return dst, true, err
	}
	clear(dst)
	if !matchable {
		return dst[:0], true, nil
	}
	return append(dst[:0], string(key)), true, nil
}

func (c *conn) finishMatchedMutationKeys(keys []string, window mutationWindow, selector mutationKeySelector, budget *mutationMatchBudget) ([]string, error) {
	if window.limited {
		if err := budget.admitSelection(selector.keys); err != nil {
			return nil, err
		}
		c.matchKeys = selector.keys
		return c.matchKeys, nil
	}
	sortMutationKeys(keys)
	c.matchKeys = keys
	return keys, nil
}

// changedKeysLocked returns the keys of the rows an UPDATE or DELETE selects.
// The key an UPDATE names may have no row.
func (c *conn) changedKeysLocked(ctx context.Context, statement *query.DMLStatement, args []any, t *table, limits durable.Options, w *changeWork) ([]string, error) {
	tree := statement.Tree()
	var filter *sqlast.SelectStmt
	if tree.Update != nil {
		filter = tree.Update.Filter
	} else {
		filter = tree.Delete.Filter
	}
	if join := statement.JoinFilter(); join != nil {
		cursor, err := c.runJoinFilterLocked(ctx, filter, join, statement.JoinKey(), args, t)
		if err != nil {
			return nil, err
		}
		var retSources []sqlast.PathExpr
		if tree.Update != nil {
			w.rows.joined = &w.joined
			retSources = tree.Update.ReturningSources
		} else if tree.Delete != nil {
			retSources = tree.Delete.ReturningSources
		}
		err = w.joined.read(ctx, &cursor, t, statement.JoinKey(), !join.RequiresCatalog(), tree.Update, retSources, limits.MaxKeyBytes, limits.MaxDocumentBytes)
		return w.joined.keys, err
	}
	if u := tree.Update; u != nil && filter != nil && u.Limit == nil && len(u.OrderBy) == 0 &&
		filter.Where != nil && filter.Where.Kind == sqlast.ExprCompare && !filter.Where.Negated &&
		isPrimaryPredicate(filter.Where, t.rowKeyPath()) {
		return c.bindPointPredicateKeys(filter.Where, args, limits.MaxKeyBytes)
	}
	if u := tree.Update; u != nil && filter != nil && u.Limit == nil && len(u.OrderBy) == 0 {
		if keys, matched, err := resolveCompositePKPointKey(filter.Where, t.meta, args, limits.MaxKeyBytes, c.pointKeys); matched {
			c.pointKeys = keys
			return keys, err
		}
	}
	return c.matchingKeysLocked(ctx, statement, args, t, limits, len(w.rows.document))
}

func (c *conn) matchingKeysLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
	limits durable.Options,
	valueBytes int,
) ([]string, error) {
	window, err := newMutationWindow(
		statement, args, t.meta.PrimaryKey, limits.MaxBatchDocuments)
	if err != nil {
		return nil, err
	}
	if window.limited && window.limit == 0 {
		c.matchKeys = c.matchKeys[:0]
		return c.matchKeys, nil
	}
	budget := mutationMatchBudget{
		table:        statement.Table(),
		maxDocuments: limits.MaxBatchDocuments,
		maxBytes:     limits.MaxBatchBytes,
		valueBytes:   valueBytes,
	}
	where := mutationWhereExpr(statement.Tree())
	keys, point, err := primaryPredicateKeys(
		where, t.rowKeyPath(), args, c.pointKeys,
		limits.MaxKeyBytes)
	c.pointKeys = keys
	if !point && err == nil {
		var matched bool
		keys, matched, err = resolveCompositePKPointKey(where, t.meta, args, limits.MaxKeyBytes, c.pointKeys)
		c.pointKeys = keys
		point = matched
	}
	if point || err != nil {
		if err != nil {
			return nil, err
		}
		if t.collection == nil {
			clear(keys)
			c.pointKeys = keys[:0]
			return c.pointKeys, nil
		}
		present := keys[:0]
		selector := newMutationKeySelector(window, limits.MaxBatchDocuments)
		selector.keys = c.matchKeys[:0]
		cancellable := ctx.Done() != nil
		for _, key := range keys {
			if cancellable {
				if err := contextCheckpoint(ctx); err != nil {
					return nil, err
				}
			}
			var found bool
			if t.isColumnar() {
				found, err = hasColumnarKeyInTable(t.collection, byteview.Bytes(key))
			} else {
				found, err = t.collection.LatestContainsKey(byteview.Bytes(key))
			}
			if err != nil {
				return nil, err
			}
			if found {
				if window.limited {
					selector.add(key)
				} else {
					if err := budget.admit(len(key)); err != nil {
						return nil, err
					}
					present = append(present, key)
				}
			}
		}
		clear(keys[len(present):])
		c.pointKeys = present
		if !window.limited {
			sortMutationKeys(present)
			return present, nil
		}
		return c.finishMatchedMutationKeys(present, window, selector, &budget)
	}

	clear(c.matchKeys)
	keys = c.matchKeys[:0]
	selector := newMutationKeySelector(window, limits.MaxBatchDocuments)
	selector.keys = keys
	filter, err := statement.Filter(&c.exec, args, func(key, _ []byte) error {
		if window.limited {
			selector.add(string(key))
			return nil
		}
		if err := budget.admit(len(key)); err != nil {
			return err
		}
		keys = append(keys, string(key))
		return nil
	})
	if err != nil {
		return nil, err
	}
	if t.collection == nil {
		if err := filter.Done(); err != nil {
			return nil, err
		}
		return c.finishMatchedMutationKeys(keys, window, selector, &budget)
	}
	snapshot := t.collection.SnapshotLatestInto
	if statement.UsesFullText() {
		snapshot = t.collection.SnapshotInto // the text index covers folded leaves
	}
	if err := snapshot(&c.insertSnapshot); err != nil {
		return nil, err
	}
	defer c.insertSnapshot.Close()
	if err := c.rangeMutationRows(t, &c.insertSnapshot, where, args, limits.MaxKeyBytes, filter, filter.Add); err != nil {
		return nil, err
	}
	_ = c.insertSnapshot.Close()
	if err := filter.Done(); err != nil {
		return nil, err
	}
	return c.finishMatchedMutationKeys(keys, window, selector, &budget)
}

// sortMutationKeys puts the rows of an UPDATE or DELETE in primary-key order,
// in which every engine changes them.
func sortMutationKeys(keys []string) {
	if !slices.IsSorted(keys) {
		slices.Sort(keys)
	}
}

func (budget *mutationMatchBudget) admitSelection(keys []string) error {
	for _, key := range keys {
		if err := budget.admit(len(key)); err != nil {
			return err
		}
	}
	return nil
}

// mutationMatchBudget bounds the result of a filtered UPDATE or DELETE while
// the table is still being scanned. The durable batch has the same limits, but
// discovering them only after retaining every matching key would let a
// statement that must fail grow memory with table cardinality.
type mutationMatchBudget struct {
	table        string
	documents    int
	maxDocuments int
	bytes        int
	maxBytes     int
	valueBytes   int
}

func (b *mutationMatchBudget) admit(keyBytes int) error {
	if b.documents >= b.maxDocuments {
		return fmt.Errorf(
			"vibedb: statement matches more than %d documents in table %q: %w",
			b.maxDocuments, b.table, durable.ErrBatchTooLarge,
		)
	}
	if keyBytes > b.maxBytes-b.bytes ||
		b.valueBytes > b.maxBytes-b.bytes-keyBytes {
		return fmt.Errorf(
			"vibedb: statement exceeds the %d-byte mutation batch limit for table %q: %w",
			b.maxBytes, b.table, durable.ErrBatchTooLarge,
		)
	}
	b.documents++
	b.bytes += keyBytes + b.valueBytes
	return nil
}
