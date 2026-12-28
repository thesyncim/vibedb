package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"

	dml "github.com/thesyncim/vibedb/internal/stmt"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// fileChange is what a connection keeps for UPDATE and DELETE of file tables
// outside a transaction.
type fileChange struct {
	work   changeWork
	access fileAccess
}

// changeRowsLocked runs an UPDATE or DELETE of a file table outside a
// transaction. The caller holds the database lock.
func (c *conn) changeRowsLocked(ctx context.Context, statement *query.DMLStatement, args []any, t *table, returning *query.Statement, returned *query.Cursor) (sqldriver.Result, error) {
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
	} else {
		if res, handled, derr := c.tryExecCompositePKDeleteLocked(statement, args, t, limits, returning); handled {
			return res, derr
		}
	}
	if c.fileChange == nil {
		c.fileChange = new(fileChange)
	}
	name, w, access := statement.Table(), &c.fileChange.work, &c.fileChange.access
	*access = fileAccess{c: c, table: t, name: name, limits: limits, claims: access.claims, rows: c.insertSeeds[:0], removed: access.removed[:0], raw: access.raw}
	defer func() {
		c.insertSeeds, access.rows = access.rows, nil
		c.resetInsertSeeds()
		clear(access.removed)
		if 16*cap(access.removed) > maxRetainedAccessBytes {
			access.removed = nil
		}
		if cap(access.raw) > maxRetainedAccessBytes {
			access.raw = nil
		}
		access.c, access.table, access.keys = nil, nil, nil
		w.end()
	}()

	update := statement.Kind() == query.DMLUpdate
	var source dml.Source = &w.remove
	var rules dml.Rules
	if update {
		if err := c.beginUpdateRows(&w.rows, statement, args, t, t.schema, &c.insertTape, limits); err != nil {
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
	if returning != nil {
		w.returning = changedReturning{returningRows: returningRows{conn: c, statement: returning}}
		if len(w.joined.source.ends) != 0 {
			w.returning.joined = &w.joined
		}
		w.after = append(w.after, &w.returning)
	}
	rows := dml.Rows{Reader: access, Keys: keys, Whole: true}
	if update {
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
	for i := range update.Assignments {
		column := update.Assignments[i].Column
		if len(meta.PrimaryKeys) == 0 && column == strings.TrimPrefix(meta.PrimaryKey, "/") {
			return true
		}
		for _, key := range meta.PrimaryKeys {
			if column == strings.TrimPrefix(key, "/") {
				return true
			}
		}
	}
	return false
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
		if tree.Update != nil {
			w.rows.joined = &w.joined
		}
		err = w.joined.read(ctx, &cursor, t, statement.JoinKey(), !join.RequiresCatalog(), tree.Update, limits.MaxKeyBytes, limits.MaxDocumentBytes)
		return w.joined.keys, err
	}
	if u := tree.Update; u != nil && filter != nil && u.Limit == nil && len(u.OrderBy) == 0 &&
		filter.Where != nil && filter.Where.Kind == sqlast.ExprCompare && !filter.Where.Negated &&
		isPrimaryPredicate(filter.Where, t.rowKeyPath()) {
		return c.bindPointPredicateKeys(filter.Where, args, limits.MaxKeyBytes)
	}
	if u := tree.Update; u != nil && filter != nil && u.Limit == nil && len(u.OrderBy) == 0 &&
		filter.Where != nil && len(t.meta.PrimaryKeys) > 1 && len(t.meta.PrimaryKeys) <= compositePKMaxCols {
		if ops, arity, ok := matchCompositePKPointPredicate(filter.Where, t.meta.PrimaryKeys); ok {
			var keyBuf [256]byte
			key, matchable, err := bindCompositePKKeyStack(keyBuf[:], &ops, arity, args, limits.MaxKeyBytes)
			if err != nil {
				return nil, err
			}
			clear(c.pointKeys)
			if !matchable {
				c.pointKeys = c.pointKeys[:0]
				return c.pointKeys, nil
			}
			c.pointKeys = append(c.pointKeys[:0], string(key))
			return c.pointKeys, nil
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
	var where *sqlast.Expr
	switch statement.Tree().Kind {
	case sqlast.KindUpdate:
		if statement.Tree().Update.Filter != nil {
			where = statement.Tree().Update.Filter.Where
		}
	case sqlast.KindDelete:
		if statement.Tree().Delete.Filter != nil {
			where = statement.Tree().Delete.Filter.Where
		}
	}
	keys, point, err := primaryPredicateKeys(
		where, t.rowKeyPath(), args, c.pointKeys,
		limits.MaxKeyBytes)
	c.pointKeys = keys
	if !point && err == nil && where != nil && len(t.meta.PrimaryKeys) > 1 && len(t.meta.PrimaryKeys) <= compositePKMaxCols {
		if ops, arity, ok := matchCompositePKPointPredicate(where, t.meta.PrimaryKeys); ok {
			var keyBuf [256]byte
			var key []byte
			var matchable bool
			key, matchable, err = bindCompositePKKeyStack(keyBuf[:], &ops, arity, args, limits.MaxKeyBytes)
			if err == nil {
				clear(c.pointKeys)
				if !matchable {
					c.pointKeys = c.pointKeys[:0]
				} else {
					c.pointKeys = append(c.pointKeys[:0], string(key))
				}
				keys = c.pointKeys
				point = true
			}
		}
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
		if err := budget.admitSelection(selector.keys); err != nil {
			return nil, err
		}
		c.matchKeys = selector.keys
		return c.matchKeys, nil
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
		if window.limited {
			if err := budget.admitSelection(selector.keys); err != nil {
				return nil, err
			}
			c.matchKeys = selector.keys
			return c.matchKeys, nil
		}
		c.matchKeys = keys
		return keys, nil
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
