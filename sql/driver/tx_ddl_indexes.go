package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

// validateVisibleRowsUnique checks that no two visible rows share a non-null tuple of idx.
func validateVisibleRowsUnique(state *txTable, idx indexMeta) error {
	compiled, err := compileUniqueIndexes([]indexMeta{idx})
	if err != nil {
		return err
	}
	var seenTuples bytemap.Set
	var tupleBuf []byte
	return visitVisibleTxRows(state, func(_ string, doc []byte) error {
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
	d := t.conn.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	d.drainPendingConflictsLocked()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	if _, isView := t.views[definition.Table]; isView {
		return nil, wrongViewTableTarget(statement.Tree(), t.views)
	}
	if err := wrongPropertyGraphTableTarget(statement.Tree(), t.effectivePropertyGraphsLocked()); err != nil {
		return nil, err
	}
	tbl, exists := t.effectiveTableLocked(definition.Table)
	if !exists {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, definition.Table)
	}
	if definition.Unique {
		if err := d.cluster.validateUniqueIndexLocality(
			definition.Table, definition.Definition.Name, definition.Definition.Paths,
		); err != nil {
			return nil, err
		}
	}
	for _, index := range tbl.meta.Indexes {
		if index.Name == definition.Definition.Name {
			if definition.IfNotExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrIndexExists, index.Name)
		}
	}

	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	state, err := t.ensureShadowTableMaterializedLocked(ctx, definition.Table)
	if err != nil {
		return nil, err
	}
	t.recordBaseTableLocked(definition.Table)

	nextTable := cloneShadowTable(state.incarnation)
	newIdx := indexMeta{
		Name:   definition.Definition.Name,
		Paths:  append([]string(nil), definition.Definition.Paths...),
		Unique: definition.Unique,
		Method: indexDefinitionMethod(definition),
	}
	nextTable.meta.Indexes = append(nextTable.meta.Indexes, newIdx)
	if err := durable.ValidateOptions(durableOptions(nextTable)); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE INDEX %q cannot be represented durably: %w", definition.Definition.Name, err)
	}

	// If UNIQUE, validate uniqueness across all currently visible rows in tx.
	if definition.Unique {
		if err := validateVisibleRowsUnique(state, newIdx); err != nil {
			return nil, err
		}
	}

	nextLimits, err := tableMutationLimits(nextTable)
	if err != nil {
		return nil, err
	}

	ddl := t.ensureDDLState()
	state.incarnation = nextTable
	state.uniqueIndexes = cloneUniqueIndexMeta(nextTable.meta.Indexes)
	state.limits = nextLimits
	info, hasInfo := ddl.tableInfo(definition.Table)
	if !hasInfo {
		info = txShadowTableMeta{originName: definition.Table}
	}
	info.altered = true
	ddl.setTableInfo(definition.Table, info)
	ddl.opCount++
	return result{}, nil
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
		for i := range tbl.meta.Indexes {
			if tbl.meta.Indexes[i].Name == drop.Name {
				return drop.Table, true, nil
			}
		}
		if drop.IfExists {
			return "", false, nil
		}
		return "", false, fmt.Errorf("%w: %q on table %q", ErrIndexNotFound, drop.Name, drop.Table)
	}
	var first, second string
	t.forEachEffectiveTableLocked(func(name string, tbl *table) bool {
		if tbl.meta == nil {
			return true
		}
		hasIdx := false
		for i := range tbl.meta.Indexes {
			if tbl.meta.Indexes[i].Name == drop.Name {
				hasIdx = true
				break
			}
		}
		if !hasIdx {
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
	d := t.conn.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	d.drainPendingConflictsLocked()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	if drop.HasTable {
		if _, isView := t.views[drop.Table]; isView {
			return nil, wrongViewTableTarget(statement.Tree(), t.views)
		}
		if err := wrongPropertyGraphTableTarget(statement.Tree(), t.effectivePropertyGraphsLocked()); err != nil {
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
		prospective := cloneTableMeta(tbl.meta)
		prospective.Indexes = remaining
		var depErr error
		t.forEachEffectiveTableLocked(func(otherName string, otherTbl *table) bool {
			if otherTbl.meta == nil {
				return true
			}
			for _, fk := range otherTbl.meta.ForeignKeys {
				if fk.RefTable == tableName {
					if _, _, _, stillBacked := matchUniqueBacking(prospective, fk.RefColumns); !stillBacked {
						depErr = fmt.Errorf(
							"%w: cannot drop index %q on table %q because foreign key constraint %q on table %q depends on it",
							ErrDependentObjects, drop.Name, tableName, fk.Name, otherName,
						)
						return false
					}
				}
			}
			return true
		})
		if depErr != nil {
			return nil, depErr
		}
	}

	for gName, gMeta := range t.effectivePropertyGraphsLocked() {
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
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	state, err := t.ensureShadowTableMaterializedLocked(ctx, tableName)
	if err != nil {
		return nil, err
	}
	t.recordBaseTableLocked(tableName)

	nextTable := cloneShadowTable(state.incarnation)
	nextTable.meta.Indexes = remaining
	nextLimits, err := tableMutationLimits(nextTable)
	if err != nil {
		return nil, err
	}

	ddl := t.ensureDDLState()
	state.incarnation = nextTable
	state.uniqueIndexes = cloneUniqueIndexMeta(remaining)
	state.limits = nextLimits
	info, hasInfo := ddl.tableInfo(tableName)
	if !hasInfo {
		info = txShadowTableMeta{originName: tableName}
	}
	info.altered = true
	ddl.setTableInfo(tableName, info)
	ddl.opCount++
	return result{}, nil
}
