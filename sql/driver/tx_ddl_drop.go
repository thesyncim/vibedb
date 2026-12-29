package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
)

func (t *tx) firstReferencingShadowFK(name string, excludeSelf bool) (string, string) {
	var bestTable, bestFK string
	t.forEachEffectiveTableLocked(func(tblName string, tbl *table) bool {
		if (excludeSelf && tblName == name) || tbl.meta == nil {
			return true
		}
		if bestTable != "" && tblName >= bestTable {
			return true
		}
		for _, fk := range tbl.meta.ForeignKeys {
			if fk.RefTable == name {
				bestTable, bestFK = tblName, fk.Name
				break
			}
		}
		return true
	})
	return bestTable, bestFK
}

func (t *tx) rewriteReferencingShadowFKsLocked(
	ctx context.Context,
	ddl *txDDLState,
	targetTable string,
	rewrite func([]foreignKeyMeta) []foreignKeyMeta,
) error {
	var fkChildTables []string
	t.forEachEffectiveTableLocked(func(otherName string, otherTbl *table) bool {
		if otherName == targetTable || otherTbl.meta == nil || len(otherTbl.meta.ForeignKeys) == 0 {
			return true
		}
		for _, fk := range otherTbl.meta.ForeignKeys {
			if fk.RefTable == targetTable {
				fkChildTables = append(fkChildTables, otherName)
				return true
			}
		}
		return true
	})
	slices.Sort(fkChildTables)
	for _, otherName := range fkChildTables {
		otherState, err := t.ensureShadowTableMaterializedLocked(ctx, otherName)
		if err != nil {
			return err
		}
		t.recordBaseTableLocked(otherName)
		cloned := otherState.incarnation.cloneShadow()
		cloned.meta.ForeignKeys = rewrite(cloned.meta.ForeignKeys)
		otherState.incarnation = cloned
		info, ok := ddl.tableInfo(otherName)
		if !ok {
			info = txShadowTableMeta{originName: otherName}
		}
		info.altered = true
		ddl.setTableInfo(otherName, info)
	}
	return nil
}

func (t *tx) stageDropTable(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	drop := statement.Tree().DropTable
	name := drop.Table
	d := t.conn.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	d.drainPendingConflictsLocked()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	if _, isView := t.views.find(name); isView {
		return nil, wrongViewTableTarget(statement.Tree(), t.views)
	}
	if err := wrongPropertyGraphTableTarget(statement.Tree(), t.effectivePropertyGraphsLocked()); err != nil {
		return nil, err
	}
	tbl, exists := t.effectiveTableLocked(name)
	if !exists {
		if drop.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	if tbl.meta.isMaterializedView() {
		return nil, wrongMaterializedViewTableTarget(statement.Tree(), t.effectiveTablesLocked())
	}
	if !drop.Cascade {
		if dep := firstDependentView(t.views, name, false); dep != "" {
			return nil, fmt.Errorf(
				"%w: table %q is required by view %q; DROP dependent views first",
				ErrDependentObjects, name, dep,
			)
		}
		if dep := firstDependentPropertyGraph(t.effectivePropertyGraphsLocked(), name); dep != "" {
			return nil, fmt.Errorf(
				"%w: table %q is required by property graph %q; drop the property graph or use DROP TABLE ... CASCADE",
				ErrDependentObjects, name, dep,
			)
		}
		if childTable, fkName := t.firstReferencingShadowFK(name, true); childTable != "" {
			return nil, fmt.Errorf(
				"%w: table %q is referenced by foreign key constraint %q on table %q; drop the constraint or use DROP TABLE ... CASCADE",
				ErrDependentObjects, name, fkName, childTable,
			)
		}
	}

	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	ddl := t.ensureDDLState()
	t.recordBaseTableLocked(name)

	// If CASCADE, remove referencing foreign keys from shadow copies of child tables.
	if drop.Cascade {
		if depViews := dependentViews(t.views, name, false); len(depViews) != 0 {
			t.ensureViewsClonedLocked()
			for _, dep := range depViews {
				t.recordBaseViewLocked(dep)
				t.views.remove(dep)
				ddl.markViewDropped(dep)
			}
		}
		var names [8]string
		dropGraphs := appendSortedGraphNames(names[:0], t.effectivePropertyGraphsLocked(), func(meta *propertyGraphMeta) bool {
			return meta.Vertices == name || meta.Edges == name
		})
		for _, gName := range dropGraphs {
			t.recordBasePropertyGraphLocked(gName)
			t.ensurePropertyGraphsClonedLocked().remove(gName)
			ddl.markGraphDropped(gName)
		}
		if err := t.rewriteReferencingShadowFKsLocked(ctx, ddl, name, func(fks []foreignKeyMeta) []foreignKeyMeta {
			return withoutReferencingFKs(fks, name)
		}); err != nil {
			return nil, err
		}
	}

	// Track whether an original committed table needs to be dropped on commit.
	origName := name
	if info, ok := ddl.tableInfo(name); ok {
		origName = info.originName
	}
	if origName != "" {
		rec := ddl.tables.getOrAdd(origName)
		rec.flags |= ddlTableDroppedOrig
		if drop.Cascade {
			rec.flags |= ddlTableDroppedCascade
		}
	}

	// Retain any snapshot from t.tables[name] so ROLLBACK TO SAVEPOINT can restore it.
	if st := t.tables.get(name); st != nil {
		if st.snapshot != nil {
			ddl.retainedSnapshots = appendUniqueSnapshot(ddl.retainedSnapshots, st.snapshot)
		}
		t.tables.remove(name)
	}
	ddl.markTableDropped(name)

	for _, seqName := range t.ownedSequencesLocked(name, "") {
		t.dropSequenceLocked(seqName)
	}

	ddl.opCount++
	return result{}, nil
}

func (t *tx) stageTruncate(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	trunc := statement.Tree().Truncate
	if trunc == nil {
		return nil, errors.New("vibedb: TRUNCATE has no parsed definition")
	}
	rawTargets := trunc.Tables
	if len(rawTargets) == 0 && trunc.Table != "" {
		rawTargets = []string{trunc.Table}
	}
	if len(rawTargets) == 0 {
		return nil, errors.New("vibedb: TRUNCATE requires at least one table")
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
	targets := make([]string, 0, len(rawTargets))
	var targetSet bytemap.Set
	if len(rawTargets) > 0 {
		targetSet.Reserve(len(rawTargets))
	}
	for i, name := range rawTargets {
		if targetSet.HasString(name) {
			continue
		}
		pos := trunc.Pos
		if i < len(trunc.Positions) {
			pos = trunc.Positions[i]
		}
		if _, isView := t.views.find(name); isView {
			return nil, &wrongObjectTypeError{
				operation: "TRUNCATE", name: name, actual: "view", expected: "table",
				hint: "truncate a base table instead; views are read-only", pos: pos,
			}
		}
		tbl, ok := t.effectiveTableLocked(name)
		if !ok {
			return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
		}
		if tbl.meta.isMaterializedView() {
			return nil, &wrongObjectTypeError{
				operation: "TRUNCATE", name: name, actual: "materialized view", expected: "table",
				hint: "materialized views are read-only; use REFRESH MATERIALIZED VIEW to update their contents", pos: pos,
			}
		}
		targetSet.AddString(name)
		targets = append(targets, name)
	}

	// Check FK RESTRICT / CASCADE against effective tables.
	if trunc.Cascade {
		for i := 0; i < len(targets); i++ {
			parent := targets[i]
			t.forEachEffectiveTableLocked(func(childName string, childTbl *table) bool {
				if childTbl.meta == nil {
					return true
				}
				for _, fk := range childTbl.meta.ForeignKeys {
					if fk.RefTable == parent {
						if targetSet.AddString(childName) {
							targets = append(targets, childName)
						}
					}
				}
				return true
			})
		}
	} else {
		for _, name := range targets {
			var depErr error
			t.forEachEffectiveTableLocked(func(childName string, childTbl *table) bool {
				if childName == name || childTbl.meta == nil {
					return true
				}
				for _, fk := range childTbl.meta.ForeignKeys {
					if fk.RefTable == name {
						if !targetSet.HasString(childName) {
							depErr = fmt.Errorf(
								"%w: cannot truncate table %q referenced by foreign key constraint %q on table %q",
								ErrDependentObjects, name, fk.Name, childName,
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
	}

	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	ddl := t.ensureDDLState()
	for _, name := range targets {
		state, err := t.ensureShadowTableMaterializedLocked(ctx, name)
		if err != nil {
			return nil, err
		}
		t.recordBaseTableLocked(name)
		if state.snapshot != nil {
			ddl.retainedSnapshots = appendUniqueSnapshot(ddl.retainedSnapshots, state.snapshot)
		}
		state.truncated = true
		state.writes.clear()
		state.stagedBytes = 0
		info, hasInfo := ddl.tableInfo(name)
		if !hasInfo {
			info = txShadowTableMeta{originName: name}
		}
		info.truncated = true
		ddl.setTableInfo(name, info)
	}

	if trunc.RestartIdentity {
		for _, name := range targets {
			for _, seqName := range t.ownedSequencesLocked(name, "") {
				if err := t.alterSequenceLocked(seqName, true, restartSequence); err != nil {
					return nil, err
				}
			}
		}
	}

	ddl.opCount++
	return result{}, nil
}
