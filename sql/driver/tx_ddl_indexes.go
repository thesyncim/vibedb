package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibekit/bytemap"
)

// validateVisibleRowsUnique checks that no two visible rows share a non-null tuple of idx.
func (state *txTable) validateVisibleRowsUnique(idx indexMeta) error {
	compiled, err := compileUniqueIndexes([]indexMeta{idx})
	if err != nil {
		return err
	}
	var seenTuples bytemap.Set
	var tupleBuf []byte
	return state.visitVisibleRows(func(_ string, doc []byte) error {
		var found bool
		var kErr error
		tupleBuf, found, kErr = appendUniqueTupleKey(tupleBuf[:0], doc, compiled[0])
		if kErr != nil || !found {
			return kErr
		}
		if !seenTuples.Add(tupleBuf) {
			return fmt.Errorf("%w: index %q found duplicate existing values", ErrUniqueConstraint, idx.Name)
		}
		return nil
	})
}

func (t *tx) stageCreateIndex(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	definition, err := statement.LowerIndex()
	if err != nil {
		return nil, err
	}
	if err := validateIndexDefinition(definition); err != nil {
		return nil, err
	}
	d, err := t.lockDBForWriteDDL(ctx)
	if err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	if err := t.checkNotViewOrGraphTargetLocked(statement.Tree(), definition.Table); err != nil {
		return nil, err
	}
	tbl, exists := t.effectiveTableLocked(definition.Table)
	if !exists {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, definition.Table)
	}
	if definition.Unique {
		if err := d.clusterRoutingState().ValidateUniqueIndexLocality(
			definition.Table, definition.Definition.Name, definition.Definition.Paths,
		); err != nil {
			return nil, err
		}
	}
	if hasIndexNamed(tbl.meta.Indexes, definition.Definition.Name) {
		if definition.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrIndexExists, definition.Definition.Name)
	}

	state, nextTable, err := t.prepareDDLTableChangeLocked(ctx, definition.Table)
	if err != nil {
		return nil, err
	}
	newIdx := indexMeta{
		Name:   definition.Definition.Name,
		Paths:  append([]string(nil), definition.Definition.Paths...),
		Unique: definition.Unique,
		Method: indexDefinitionMethod(definition),
	}
	nextTable.meta.Indexes = append(nextTable.meta.Indexes, newIdx)
	// If UNIQUE, validate uniqueness across all currently visible rows in tx.
	if definition.Unique {
		if err := state.validateVisibleRowsUnique(newIdx); err != nil {
			return nil, err
		}
	}
	nextLimits, err := nextTable.validateDurableAndLimits("CREATE INDEX", definition.Definition.Name, false)
	if err != nil {
		return nil, err
	}

	t.applyDDLTableChange(definition.Table, state, nextTable, nextLimits)
	return result{}, nil
}

func hasIndexNamed(indexes []indexMeta, name string) bool {
	for i := range indexes {
		if indexes[i].Name == name {
			return true
		}
	}
	return false
}

func (t *tx) resolveShadowDropIndexLocked(drop *sqlast.DropIndexStmt) (string, bool, error) {
	if drop == nil {
		return "", false, errors.New("vibedb: DROP INDEX has no parsed definition")
	}
	if drop.HasTable {
		tbl, exists := t.effectiveTableLocked(drop.Table)
		if !exists {
			if drop.IfExists {
				return "", false, nil
			}
			return "", false, fmt.Errorf("%w: %q", ErrTableNotFound, drop.Table)
		}
		if hasIndexNamed(tbl.meta.Indexes, drop.Name) {
			return drop.Table, true, nil
		}
		if drop.IfExists {
			return "", false, nil
		}
		return "", false, fmt.Errorf("%w: %q on table %q", ErrIndexNotFound, drop.Name, drop.Table)
	}
	var first, second string
	t.forEachEffectiveTableLocked(func(name string, tbl *table) bool {
		if tbl.meta == nil || !hasIndexNamed(tbl.meta.Indexes, drop.Name) {
			return true
		}
		if first == "" || name < first {
			second, first = first, name
		} else if second == "" || name < second {
			second = name
		}
		return true
	})
	if second != "" {
		return "", false, fmt.Errorf("%w: %q exists on tables %q and %q; add ON table", ErrIndexAmbiguous, drop.Name, first, second)
	}
	if first != "" || drop.IfExists {
		return first, first != "", nil
	}
	return "", false, fmt.Errorf("%w: %q", ErrIndexNotFound, drop.Name)
}

func (t *tx) stageDropIndex(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	drop := statement.Tree().DropIndex
	d, err := t.lockDBForWriteDDL(ctx)
	if err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	if drop.HasTable {
		if err := t.checkNotViewOrGraphTargetLocked(statement.Tree(), drop.Table); err != nil {
			return nil, err
		}
	}
	tableName, found, err := t.resolveShadowDropIndexLocked(drop)
	if err != nil {
		return nil, err
	}
	if !found {
		return result{}, nil
	}
	tbl, _ := t.effectiveTableLocked(tableName)
	var remaining []indexMeta
	var dropped indexMeta
	for _, idx := range tbl.meta.Indexes {
		if idx.Name == drop.Name {
			dropped = idx
			continue
		}
		remaining = append(remaining, idx)
	}
	if dropped.Unique && dropped.Method == "" {
		prospective := tbl.meta.clone()
		prospective.Indexes = remaining
		var depErr error
		t.forEachReferencingFKLocked(tableName, false, func(otherName string, fk foreignKeyMeta) bool {
			if _, _, _, stillBacked := prospective.matchUniqueBacking(fk.RefColumns); !stillBacked {
				depErr = fmt.Errorf(
					"%w: cannot drop index %q on table %q because foreign key constraint %q on table %q depends on it",
					ErrDependentObjects, drop.Name, tableName, fk.Name, otherName,
				)
				return false
			}
			return true
		})
		if depErr != nil {
			return nil, depErr
		}
	}

	for gName, gMeta := range t.effectivePropertyGraphsLocked().all {
		if gMeta != nil && gMeta.Edges == tableName {
			hasOther := false
			for _, idx := range remaining {
				if idx.Method == "" && len(idx.Paths) == 1 && idx.Paths[0] == gMeta.Source {
					hasOther = true
					break
				}
			}
			if !hasOther {
				return nil, fmt.Errorf("%w: cannot drop index %q on table %q because property graph %q requires an exact index on %s", ErrDependentObjects, drop.Name, tableName, gName, gMeta.Source)
			}
		}
	}
	state, nextTable, err := t.prepareDDLTableChangeLocked(ctx, tableName)
	if err != nil {
		return nil, err
	}
	nextTable.meta.Indexes = remaining
	nextLimits, err := nextTable.mutationLimits()
	if err != nil {
		return nil, err
	}

	t.applyDDLTableChange(tableName, state, nextTable, nextLimits)
	return result{}, nil
}

// clusterKeyspaceWidth matches distribution.KeyspaceWidth without importing
// distribution.
const clusterKeyspaceWidth = 8

// ClusterCoveringIndex reports whether index is a global covering index on
// the cluster endpoint.
func ClusterCoveringIndex(index *sqlast.CreateIndexStmt) bool {
	return index != nil && !index.Unique && len(index.Include) != 0
}

// CoveringIndexLocator returns the primary key followed by each INCLUDE
// pointer it does not already hold. It reports false when the locator would
// exceed the keyspace width.
func CoveringIndexLocator(primaryKeys, include []string) ([]string, bool) {
	out := slices.Clone(primaryKeys)
	for _, path := range include {
		if !slices.Contains(out, path) {
			out = append(out, path)
		}
	}
	return out, len(out) >= 1 && len(out) <= clusterKeyspaceWidth
}

func aggregates(statement *sqlast.SelectStmt) bool {
	return statement == nil || len(statement.GroupBy) != 0 || statement.Having != nil ||
		slices.ContainsFunc(statement.Columns, func(column sqlast.ResultColumn) bool {
			return column.Agg != sqlast.AggNone || scalarHasAggregate(column.Scalar)
		})
}

// readsIndexKey reports whether where requires the first column of an index to
// equal a value.
func readsIndexKey(where *sqlast.Expr, meta *tableMeta) bool {
	if where == nil || meta == nil {
		return false
	}
	return slices.ContainsFunc(meta.Indexes, func(index indexMeta) bool {
		return index.Method == "" && len(index.Paths) != 0 && requiresEqual(where, index.Paths[0])
	})
}

func requiresEqual(where *sqlast.Expr, path string) bool {
	switch where.Kind {
	case sqlast.ExprAnd:
		return slices.ContainsFunc(where.Kids, func(kid *sqlast.Expr) bool { return requiresEqual(kid, path) })
	case sqlast.ExprCompare:
		var scratch [128]byte
		return where.Op == sqlast.OpEq && where.Path != nil && where.Agg == sqlast.AggNone &&
			where.Subquery == nil && where.RightPath == nil &&
			string(where.Path.AppendPointer(scratch[:0])) == path
	}
	return false
}
