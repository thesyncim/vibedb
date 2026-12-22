package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (c *conn) updateLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
) (sqldriver.Result, error) {
	return c.updateLockedReturning(ctx, statement, args, t, nil, nil)
}

func (c *conn) updateLockedReturning(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	if assignments := statement.Tree().Update.Assignments; len(assignments) != 0 {
		return c.updateColumnsLockedReturning(
			ctx, statement, args, t, assignments, returning, returned,
		)
	}
	limits, err := tableMutationLimits(t)
	if err != nil {
		return nil, err
	}
	document, err := operandDocument(
		statement, statement.Tree().Update.Doc, args,
	)
	if err != nil {
		return nil, err
	}
	document, err = applyGeneratedColumnsWithRuntime(document, t.meta, limits.MaxDocumentBytes, false, c.db.extensions, c.db.wasmFuncs)
	if err != nil {
		return nil, err
	}
	if len(document) > limits.MaxDocumentBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	if err := c.routeUpdate(statement, args, document); err != nil {
		return nil, err
	}
	keys, err := c.matchingKeysLocked(
		ctx, statement, args, t, limits, len(document))
	if err != nil {
		return nil, err
	}
	if len(keys) > 0 {
		if err := validateCheckConstraints(t.meta, document, c.sqlClock()); err != nil {
			return nil, err
		}
	}
	if !isSyntheticRowID(t.meta.PrimaryKey) {
		var newKey string
		if len(t.primaries) <= 1 {
			c.insertKeyRaw = c.insertKeyRaw[:0]
			defer c.resetInsertKeyRaw()
			c.insertKeyRaw, newKey, err = appendDocumentKey(
				c.insertKeyRaw, document, t.meta.PrimaryKey, t.primary, limits.MaxKeyBytes,
			)
		} else {
			newKey, err = tableDocumentKey(t, document, limits.MaxKeyBytes)
		}
		if err != nil {
			return nil, err
		}
		for _, key := range keys {
			if key != newKey {
				return nil, fmt.Errorf(
					"%w: replacement key %q does not match selected key %q",
					ErrUpdatePrimaryKey, newKey, key,
				)
			}
		}
	}
	seedsBuilt := false
	if tableHasUniqueIndexes(t) || c.db.rangeIdx.hasExcludes(statement.Table()) {
		clear(c.insertSeeds)
		c.insertSeeds = c.insertSeeds[:0]
		defer c.resetInsertSeeds()
		for _, key := range keys {
			c.insertSeeds = append(c.insertSeeds, seedDocument{key: key, document: document})
		}
		seedsBuilt = true
		if tableHasUniqueIndexes(t) {
			if err := checkTableUnique(ctx, t, c.insertSeeds); err != nil {
				return nil, err
			}
		}
		if err := c.db.validateExcludeConstraintsLocked(statement.Table(), c.insertSeeds, keys, true); err != nil {
			return nil, err
		}
	}
	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		c.pointDocs.Reset()
		for range keys {
			if _, err := c.pointDocs.Append(document); err != nil {
				return nil, err
			}
		}
		cursor, err := returning.RunInto(
			&c.exec, query.FromSegment(&c.pointDocs), nil,
		)
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if t.collection == nil {
		return affectedResult(0), nil
	}
	if len(keys) != 0 && c.tableHasUpdateForeignKeysLocked(statement.Table(), t) {
		if !seedsBuilt {
			clear(c.insertSeeds)
			c.insertSeeds = c.insertSeeds[:0]
			defer c.resetInsertSeeds()
			for _, k := range keys {
				c.insertSeeds = append(c.insertSeeds, seedDocument{key: k, document: document})
			}
		}
		if handled, fkErr := c.commitUpdateWithFKAutocommitLocked(ctx, statement.Table(), t, c.insertSeeds); handled {
			if fkErr != nil {
				return nil, fkErr
			}
			return affectedResult(int64(len(keys))), nil
		}
	}
	beforeGeneration := t.collection.Generation()
	var mutationErr error
	if t.isColumnar() {
		c.colKeys = c.colKeys[:0]
		c.colDocs = c.colDocs[:0]
		defer c.resetColScratch()
		for _, key := range keys {
			c.colKeys = append(c.colKeys, byteview.Bytes(key))
			c.colDocs = append(c.colDocs, document)
		}
		mutationErr = putColumnarDocs(t, c.colKeys, c.colDocs)
	} else {
		switch len(keys) {
		case 0:
		case 1:
			_, mutationErr = t.collection.Put(byteview.Bytes(keys[0]), document)
		default:
			mutationErr = t.collection.Update(func(batch *durable.WriteBatch) error {
				for _, key := range keys {
					if err := batch.Put(byteview.Bytes(key), document); err != nil {
						return err
					}
				}
				return nil
			})
		}
	}
	if collectionMutationPublished(
		t.collection, beforeGeneration, mutationErr,
	) {
		t.conflicts.recordKeys(keys)
		c.db.hnswOnPutSingleDocLocked(statement.Table(), t, keys, document)
		c.db.sidecarsOnPutSingleDocLocked(statement.Table(), t, keys, document)
	}
	if mutationErr != nil {
		return nil, mapDurableUniqueConstraintError(mutationErr)
	}
	return affectedResult(int64(len(keys))), nil
}

// readUpdatePoint resolves one equality under the SQL writer lock. Each layout
// reads the current generation, including journaled replacements. Taking a
// scan snapshot here would force the previous write to rebuild its parents.
// The connection owns both the encoded key and preimage through publication.
// Routes that can retain a seed beyond this operation use the ordinary path.
func (c *conn) readUpdatePoint(ctx context.Context, stmt *query.DMLStatement, t *table, args []any, limits durable.Options) ([]string, bool, error) {
	u := stmt.Tree().Update
	if u.Filter == nil || u.Filter.Where == nil || u.Filter.Where.Kind != sqlast.ExprCompare ||
		u.Filter.Where.Negated || u.Limit != nil || len(u.OrderBy) != 0 || stmt.HasUpdateExpressions() ||
		t.collection == nil || len(t.primaries) > 1 || !isPrimaryPredicate(u.Filter.Where, t.meta.PrimaryKey) ||
		len(t.meta.ForeignKeys) != 0 || c.db.hasReferencingForeignKeysLocked(stmt.Table()) ||
		c.db.hnsw != nil && c.db.hnsw.hasTableIndexes(stmt.Table()) ||
		c.db.rangeIdx != nil && c.db.rangeIdx.hasTableEntries(stmt.Table()) ||
		c.db.trgmIdx != nil && c.db.trgmIdx.hasTableIndexes(stmt.Table()) ||
		c.db.sparseIdx != nil && c.db.sparseIdx.hasTableIndexes(stmt.Table()) ||
		c.db.pgftsIdx != nil && c.db.pgftsIdx.hasTableIndexes(stmt.Table()) ||
		t.collection.SnapshotLagExceeded() {
		return nil, false, nil
	}
	keys, err := c.bindPointPredicateKeys(u.Filter.Where, args, limits.MaxKeyBytes)
	if err != nil || len(keys) == 0 {
		return nil, true, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, true, err
	}
	var found bool
	key := byteview.Bytes(keys[0])
	if t.isColumnar() {
		c.pointRaw, found, err = getColumnarRowJSONFromTable(c.pointRaw[:0], t.collection, key)
	} else {
		c.pointRaw, found, err = t.collection.AppendRaw(c.pointRaw[:0], key)
	}
	if err != nil || !found {
		return nil, true, err
	}
	budget := mutationMatchBudget{table: stmt.Table(), maxDocuments: limits.MaxBatchDocuments, maxBytes: limits.MaxBatchBytes}
	return keys, true, budget.admit(len(keys[0]))
}

func (c *conn) updateColumnsLockedReturning(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
	assignments []sqlast.UpdateAssignment,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	limits, err := tableMutationLimits(t)
	if err != nil {
		return nil, err
	}
	if err := validateDeclaredColumnAssignments(
		statement.Table(), t.meta, assignments,
	); err != nil {
		return nil, err
	}
	if err := validateColumnAssignmentBindings(assignments, args); err != nil {
		return nil, err
	}
	if err := statement.ValidateUpdateExpressionBindings(args); err != nil {
		return nil, err
	}
	// A declared-column replacement is still subject to UPDATE's single-shard
	// predicate rule even when no row matches. Each materialized document below
	// additionally proves that the assignment did not move its shard key.
	if err := c.routeDelete(statement, args); err != nil {
		return nil, err
	}
	if jf := statement.JoinFilter(); jf != nil {
		return c.updateFromJoinLockedReturning(ctx, statement, jf, args, t, assignments, limits, returning, returned)
	}
	keys, point, err := c.readUpdatePoint(ctx, statement, t, args, limits)
	if !point && err == nil {
		keys, err = c.matchingKeysLocked(ctx, statement, args, t, limits, 0)
	}
	if err != nil {
		return nil, err
	}

	clear(c.insertSeeds)
	c.insertSeeds = c.insertSeeds[:0]
	defer c.resetInsertSeeds()
	defer c.resetInsertKeyRaw()
	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		c.pointDocs.Reset()
	}
	if len(keys) != 0 {
		if t.collection == nil {
			return nil, errors.New(
				"vibedb: selected UPDATE keys have no materialized table",
			)
		}
		if !point {
			if snapshotErr := t.collection.SnapshotInto(&c.insertSnapshot); snapshotErr != nil {
				return nil, snapshotErr
			}
			defer c.insertSnapshot.Close()
			c.pointRaw = c.pointRaw[:0]
		}
		defer c.resetPointRaw()
		stagedBytes := 0
		cancellable := contextCanCancel(ctx)
		for _, key := range keys {
			if cancellable {
				if err := contextCheckpoint(ctx); err != nil {
					return nil, err
				}
			}
			var document []byte
			if point {
				if c.pointUpdate == nil {
					c.pointUpdate = new(columnUpdateScratch)
				}
				document, err = applyColumnAssignmentsInto(c.pointUpdate, c.pointRaw, nil, assignments, args, nil, limits.MaxDocumentBytes, t.meta, c.exprEnv(&c.seqSession))
				if cap(c.pointUpdate.tape) > 16<<10 {
					c.pointUpdate.tape = nil
				}
			} else {
				var found bool
				c.pointRaw, found, err = snapshotAppendRawForTable(
					t, &c.insertSnapshot, c.pointRaw[:0], byteview.Bytes(key),
				)
				if err != nil {
					return nil, err
				}
				if !found {
					return nil, ErrTransactionConflict
				}
				document, err = materializeColumnAssignmentsWithMeta(
					statement, &c.exec, c.pointRaw, assignments, args,
					limits.MaxDocumentBytes, t.meta, c.exprEnv(&c.seqSession),
				)
			}
			if err != nil {
				return nil, err
			}
			document, err = applyGeneratedColumnsWithRuntime(document, t.meta, limits.MaxDocumentBytes, false, c.db.extensions, c.db.wasmFuncs)
			if err != nil {
				return nil, err
			}
			if err := validateDocument(
				t.schema, document, limits.MaxDocumentBytes, &c.insertTape,
			); err != nil {
				return nil, err
			}
			if err := validateCheckConstraints(t.meta, document, c.sqlClock()); err != nil {
				return nil, err
			}
			if err := c.routeUpdate(statement, args, document); err != nil {
				return nil, err
			}
			if !isSyntheticRowID(t.meta.PrimaryKey) {
				var newKey string
				if len(t.primaries) <= 1 {
					c.insertKeyRaw, newKey, err = appendDocumentKey(
						c.insertKeyRaw[:0], document, t.meta.PrimaryKey, t.primary, limits.MaxKeyBytes,
					)
				} else {
					newKey, err = tableDocumentKey(t, document, limits.MaxKeyBytes)
				}
				if err != nil {
					return nil, err
				}
				if key != newKey {
					return nil, fmt.Errorf(
						"%w: replacement key %q does not match selected key %q",
						ErrUpdatePrimaryKey, newKey, key,
					)
				}
			}
			if len(key) > limits.MaxBatchBytes-stagedBytes ||
				len(document) > limits.MaxBatchBytes-stagedBytes-len(key) {
				return nil, fmt.Errorf(
					"vibedb: UPDATE exceeds the %d-byte mutation batch limit for table %q: %w",
					limits.MaxBatchBytes, statement.Table(), durable.ErrBatchTooLarge,
				)
			}
			c.insertSeeds = append(c.insertSeeds, seedDocument{key: key, document: document})
			stagedBytes += len(key) + len(document)
			if returning != nil {
				if _, err := c.pointDocs.Append(document); err != nil {
					return nil, err
				}
			}
		}
		if !point {
			_ = c.insertSnapshot.Close()
		}
	}
	if err := checkTableUnique(ctx, t, c.insertSeeds); err != nil {
		return nil, err
	}
	if err := c.db.validateExcludeConstraintsLocked(statement.Table(), c.insertSeeds, keys, true); err != nil {
		return nil, err
	}
	if returning != nil {
		cursor, err := returning.RunInto(
			&c.exec, query.FromSegment(&c.pointDocs), nil,
		)
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if len(c.insertSeeds) == 0 {
		return affectedResult(0), nil
	}
	if handled, fkErr := c.commitUpdateWithFKAutocommitLocked(ctx, statement.Table(), t, c.insertSeeds); handled {
		if fkErr != nil {
			return nil, fkErr
		}
		return affectedResult(int64(len(c.insertSeeds))), nil
	}
	beforeGeneration := t.collection.Generation()
	mutationErr := putSeedsAtomicForTable(t, c.insertSeeds)
	if collectionMutationPublished(
		t.collection, beforeGeneration, mutationErr,
	) {
		t.conflicts.recordKeys(keys)
		c.db.hnswOnPutSeedsLocked(statement.Table(), t, c.insertSeeds)
		c.db.sidecarsOnPutSeedsLocked(statement.Table(), t, c.insertSeeds)
	}
	if mutationErr != nil {
		return nil, mutationErr
	}
	return affectedResult(int64(len(c.insertSeeds))), nil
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
	var keys []string
	var point bool
	if len(t.primaries) <= 1 {
		keys, point, err = primaryPredicateKeys(
			where, t.meta.PrimaryKey, args, c.pointKeys,
			limits.MaxKeyBytes)
		c.pointKeys = keys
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
				found, err = t.collection.ContainsKey(byteview.Bytes(key))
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
		if err := admitMutationSelection(&budget, selector.keys); err != nil {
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
			if err := admitMutationSelection(&budget, selector.keys); err != nil {
				return nil, err
			}
			c.matchKeys = selector.keys
			return c.matchKeys, nil
		}
		c.matchKeys = keys
		return keys, nil
	}
	if err := t.collection.SnapshotInto(&c.insertSnapshot); err != nil {
		return nil, err
	}
	defer c.insertSnapshot.Close()
	if err := rangeTableSnapshotRaw(t, &c.insertSnapshot, limits.MaxKeyBytes, func(key, document []byte) error {
		return filter.Add(key, document)
	}); err != nil {
		return nil, err
	}
	_ = c.insertSnapshot.Close()
	if err := filter.Done(); err != nil {
		return nil, err
	}
	if window.limited {
		if err := admitMutationSelection(&budget, selector.keys); err != nil {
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

func admitMutationSelection(
	budget *mutationMatchBudget,
	keys []string,
) error {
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
