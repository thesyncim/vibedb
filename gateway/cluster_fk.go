package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
)

type parentUpdateDocs struct {
	oldDoc []byte
	newDoc []byte
}

func unescapePointerColumn(pointer string) string {
	col := strings.TrimPrefix(pointer, "/")
	if strings.Contains(col, "~") {
		col = strings.ReplaceAll(strings.ReplaceAll(col, "~1", "/"), "~0", "~")
	}
	return col
}

func columnToJSONPointer(col string) string {
	if strings.HasPrefix(col, "/") {
		return col
	}
	if strings.ContainsAny(col, "~/") {
		col = strings.ReplaceAll(strings.ReplaceAll(col, "~", "~0"), "/", "~1")
	}
	return "/" + col
}

func resolveParentRefColumn(snap *Snapshot, refTable, refCol string) (parentPKCol, resolvedRefCol string) {
	parentPKCol = "id"
	if info, ok := snap.declaredTableInfo(refTable); ok && info.PrimaryKey != "" {
		parentPKCol = unescapePointerColumn(info.PrimaryKey)
	} else {
		for _, prof := range snap.replicatedTableProfiles() {
			if prof.Table == refTable && prof.PrimaryKey != "" {
				parentPKCol = unescapePointerColumn(prof.PrimaryKey)
				break
			}
		}
	}
	if refCol == "" {
		refCol = parentPKCol
	}
	return parentPKCol, refCol
}

func childColumnRequired(snap *Snapshot, table, column string) bool {
	info, ok := snap.declaredTableInfo(table)
	if !ok {
		return false
	}
	ptr := columnToJSONPointer(column)
	for _, col := range info.Columns {
		if col.Path == ptr {
			return col.Required
		}
	}
	return false
}

// validateClusterForeignKeysAutocommit verifies that every non-NULL foreign
// key value referenced by docs exists in its declared parent table before an
// autocommit replicated INSERT or UPDATE commits. Uses batched IN-list lookups
// so multi-row writes never issue N+1 RPCs.
func (e *Executor) validateClusterForeignKeysAutocommit(
	ctx context.Context,
	snapshot *Snapshot,
	data *ReplicatedExecutor,
	table string,
	docs [][]byte,
	profile Profile,
) error {
	constraints := snapshot.declaredTableConstraints(table)
	fks := constraints.ForeignKeys()
	if len(fks) == 0 || len(docs) == 0 {
		return nil
	}
	for _, fk := range fks {
		ptr, err := vibejson.CompilePointer(fk.Pointer)
		if err != nil {
			return fmt.Errorf("%w: invalid foreign key pointer %q", sqldriver.ErrForeignKeyViolation, fk.Pointer)
		}
		_, refCol := resolveParentRefColumn(snapshot, fk.RefTable, fk.RefColumn)
		distinct, params, err := extractDistinctFKValues(docs, ptr)
		if err != nil {
			return fmt.Errorf("%w: constraint %q on table %q: %v", sqldriver.ErrForeignKeyViolation, fk.Name, table, err)
		}
		if len(distinct) == 0 {
			continue
		}
		var sb strings.Builder
		sb.WriteString("SELECT ")
		sb.WriteString(quoteSQLIdentifier(refCol))
		sb.WriteString(" FROM ")
		sb.WriteString(quoteSQLIdentifier(fk.RefTable))
		sb.WriteString(" WHERE ")
		sb.WriteString(quoteSQLIdentifier(refCol))
		sb.WriteString(" IN (")
		for i := range params {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
		}
		sb.WriteByte(')')
		res, err := e.executeReplicatedDMLRead(
			ctx, snapshot, data,
			Query{SQL: sb.String(), Params: params, Class: ClassBatch},
			profile, uint64(len(params)+1), profile.MaxAggregateBytes, false, false,
		)
		if err != nil {
			if isCatalogTableNotFound(err) {
				return fmt.Errorf("%w: referenced table %q does not exist", sqldriver.ErrForeignKeyViolation, fk.RefTable)
			}
			return err
		}
		found := make(map[string]struct{}, len(res.Rows))
		for _, row := range res.Rows {
			if len(row) > 0 && !row[0].Null {
				found[canonicalCellKey(row[0].Bytes)] = struct{}{}
			}
		}
		for _, key := range distinct {
			if _, ok := found[key]; !ok {
				return fmt.Errorf("%w: insert or update on table %q violates foreign key constraint %q referencing %q",
					sqldriver.ErrForeignKeyViolation, table, fk.Name, fk.RefTable)
			}
		}
	}
	return nil
}

// validateClusterForeignKeysOnDeleteAutocommit enforces ON DELETE referential
// integrity for autocommit DELETE statements on parent tables referenced by
// declared cluster child tables, batching all deleted rows per FK.
func (e *Executor) validateClusterForeignKeysOnDeleteAutocommit(
	ctx context.Context,
	snapshot *Snapshot,
	data *ReplicatedExecutor,
	parentTable string,
	deletedScalars []distribution.Scalar,
	deletedDocs [][]byte,
	profile Profile,
) error {
	refs := snapshot.referencingForeignKeys(parentTable)
	if len(refs) == 0 || len(deletedScalars) == 0 {
		return nil
	}
	pkParams := distinctScalarParams(deletedScalars)
	if len(pkParams) == 0 {
		return nil
	}
	for _, ref := range refs {
		parentPKCol, refCol := resolveParentRefColumn(snapshot, parentTable, ref.fk.RefColumn)
		var params []shardservice.Param
		if refCol == parentPKCol {
			params = pkParams
		} else if len(deletedDocs) == len(deletedScalars) && len(deletedDocs) > 0 {
			refPtr, err := vibejson.CompilePointer(columnToJSONPointer(refCol))
			if err != nil {
				return err
			}
			_, extracted, err := extractDistinctFKValues(deletedDocs, refPtr)
			if err != nil {
				return err
			}
			params = extracted
		} else {
			var lookup strings.Builder
			lookup.WriteString("SELECT ")
			lookup.WriteString(quoteSQLIdentifier(refCol))
			lookup.WriteString(" FROM ")
			lookup.WriteString(quoteSQLIdentifier(parentTable))
			lookup.WriteString(" WHERE ")
			lookup.WriteString(quoteSQLIdentifier(parentPKCol))
			lookup.WriteString(" IN (")
			for i := range pkParams {
				if i > 0 {
					lookup.WriteByte(',')
				}
				lookup.WriteByte('?')
			}
			lookup.WriteByte(')')
			parentRes, err := e.executeReplicatedDMLRead(
				ctx, snapshot, data,
				Query{SQL: lookup.String(), Params: pkParams, Class: ClassBatch},
				profile, uint64(len(pkParams)+1), profile.MaxAggregateBytes, false, false,
			)
			if err != nil {
				return err
			}
			seen := make(map[string]struct{}, len(parentRes.Rows))
			for _, row := range parentRes.Rows {
				if len(row) == 0 || row[0].Null {
					continue
				}
				k := canonicalCellKey(row[0].Bytes)
				if _, dup := seen[k]; dup {
					continue
				}
				if p, ok := cellToShardParam(row[0]); ok {
					seen[k] = struct{}{}
					params = append(params, p)
				}
			}
		}
		if len(params) == 0 {
			continue
		}
		var sb strings.Builder
		sb.WriteString("SELECT ")
		sb.WriteString(quoteSQLIdentifier(unescapePointerColumn(ref.childPK)))
		sb.WriteString(" FROM ")
		sb.WriteString(quoteSQLIdentifier(ref.childTable))
		sb.WriteString(" WHERE ")
		sb.WriteString(quoteSQLIdentifier(ref.fk.Column))
		sb.WriteString(" IN (")
		for i := range params {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
		}
		sb.WriteString(") LIMIT 1")
		res, err := e.executeReplicatedDMLRead(
			ctx, snapshot, data,
			Query{SQL: sb.String(), Params: params, Class: ClassBatch},
			profile, 1, profile.MaxAggregateBytes, true, false,
		)
		if err != nil {
			return err
		}
		if len(res.Rows) > 0 {
			switch ref.fk.OnDelete {
			case sqlast.ReferentialCascade, sqlast.ReferentialSetNull:
				// Autocommit cross-table CASCADE/SET NULL runs transparently
				// through an ephemeral DistributedTxSession when configured;
				// fail closed here if invoked without an interactive coordinator.
				return fmt.Errorf("%w: update or delete on table %q violates foreign key constraint %q on table %q (cross-table %s requires distributed transactions)",
					sqldriver.ErrForeignKeyViolation, parentTable, ref.fk.Name, ref.childTable, ref.fk.OnDelete.String())
			default:
				return fmt.Errorf("%w: update or delete on table %q violates foreign key constraint %q on table %q",
					sqldriver.ErrForeignKeyViolation, parentTable, ref.fk.Name, ref.childTable)
			}
		}
	}
	return nil
}

// validateClusterForeignKeysOnUpdateAutocommit enforces referential integrity
// when an autocommit UPDATE modifies a parent column referenced by child tables.
func (e *Executor) validateClusterForeignKeysOnUpdateAutocommit(
	ctx context.Context,
	snapshot *Snapshot,
	data *ReplicatedExecutor,
	parentTable string,
	updates []parentUpdateDocs,
	profile Profile,
) error {
	refs := snapshot.referencingForeignKeys(parentTable)
	if len(refs) == 0 || len(updates) == 0 {
		return nil
	}
	for _, ref := range refs {
		_, refCol := resolveParentRefColumn(snapshot, parentTable, ref.fk.RefColumn)
		refPtr, err := vibejson.CompilePointer(columnToJSONPointer(refCol))
		if err != nil {
			return err
		}
		var newKeys map[string]struct{}
		if ref.fk.OnUpdate == sqlast.ReferentialNoAction {
			newKeys = make(map[string]struct{}, len(updates))
			for _, u := range updates {
				if newVal, ok, extErr := extractScalarAtPointer(u.newDoc, refPtr); extErr == nil && ok {
					newKeys[canonicalScalarKey(newVal)] = struct{}{}
				}
			}
		}
		seenOld := make(map[string]struct{}, len(updates))
		params := make([]shardservice.Param, 0, len(updates))
		for _, u := range updates {
			oldVal, oldFound, extErr := extractScalarAtPointer(u.oldDoc, refPtr)
			if extErr != nil {
				return extErr
			}
			if !oldFound {
				continue
			}
			oldKey := canonicalScalarKey(oldVal)
			newVal, newFound, extErr := extractScalarAtPointer(u.newDoc, refPtr)
			if extErr != nil {
				return extErr
			}
			if newFound && canonicalScalarKey(newVal) == oldKey {
				continue
			}
			if newKeys != nil {
				if _, stillPresent := newKeys[oldKey]; stillPresent {
					continue
				}
			}
			if _, dup := seenOld[oldKey]; dup {
				continue
			}
			p, ok := scalarToShardParam(oldVal)
			if !ok {
				continue
			}
			seenOld[oldKey] = struct{}{}
			params = append(params, p)
		}
		if len(params) == 0 {
			continue
		}
		var sb strings.Builder
		sb.WriteString("SELECT ")
		sb.WriteString(quoteSQLIdentifier(unescapePointerColumn(ref.childPK)))
		sb.WriteString(" FROM ")
		sb.WriteString(quoteSQLIdentifier(ref.childTable))
		sb.WriteString(" WHERE ")
		sb.WriteString(quoteSQLIdentifier(ref.fk.Column))
		sb.WriteString(" IN (")
		for i := range params {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
		}
		sb.WriteString(") LIMIT 1")
		res, err := e.executeReplicatedDMLRead(
			ctx, snapshot, data,
			Query{SQL: sb.String(), Params: params, Class: ClassBatch},
			profile, 1, profile.MaxAggregateBytes, true, false,
		)
		if err != nil {
			return err
		}
		if len(res.Rows) > 0 {
			switch ref.fk.OnUpdate {
			case sqlast.ReferentialCascade, sqlast.ReferentialSetNull:
				return fmt.Errorf("%w: update or delete on table %q violates foreign key constraint %q on table %q (cross-table ON UPDATE %s requires distributed transactions)",
					sqldriver.ErrForeignKeyViolation, parentTable, ref.fk.Name, ref.childTable, ref.fk.OnUpdate.String())
			default:
				return fmt.Errorf("%w: update or delete on table %q violates foreign key constraint %q on table %q",
					sqldriver.ErrForeignKeyViolation, parentTable, ref.fk.Name, ref.childTable)
			}
		}
	}
	return nil
}

// validateClusterForeignKeysInteractive verifies every non-NULL FK value on
// docs inside an active DistributedTxSession (seeing uncommitted parent rows
// written earlier in the same BEGIN...COMMIT transaction!).
func (s *DistributedTxSession) validateClusterForeignKeysInteractive(
	ctx context.Context,
	snap *Snapshot,
	table string,
	docs [][]byte,
) error {
	constraints := snap.declaredTableConstraints(table)
	fks := constraints.ForeignKeys()
	if len(fks) == 0 || len(docs) == 0 {
		return nil
	}
	for _, fk := range fks {
		ptr, err := vibejson.CompilePointer(fk.Pointer)
		if err != nil {
			return fmt.Errorf("%w: invalid foreign key pointer %q", sqldriver.ErrForeignKeyViolation, fk.Pointer)
		}
		distinct, scalars, err := extractDistinctFKScalars(docs, ptr)
		if err != nil {
			return fmt.Errorf("%w: constraint %q on table %q: %v", sqldriver.ErrForeignKeyViolation, fk.Name, table, err)
		}
		if len(distinct) == 0 {
			continue
		}
		parentPKCol, refCol := resolveParentRefColumn(snap, fk.RefTable, fk.RefColumn)
		parentPKPtr := columnToJSONPointer(parentPKCol)
		if refCol == parentPKCol && s.tableShardedByPrimaryKey(snap, fk.RefTable, parentPKPtr) {
			for i, scalar := range scalars {
				pkStr, ok := scalarToDistributedPKString(scalar)
				if !ok {
					return fmt.Errorf("%w: constraint %q on table %q: invalid key value", sqldriver.ErrForeignKeyViolation, fk.Name, table)
				}
				groupID, _, routeErr := s.routeTableScalar(snap, fk.RefTable, scalar)
				if routeErr != nil {
					return fmt.Errorf("%w: referenced table %q: %v", sqldriver.ErrForeignKeyViolation, fk.RefTable, routeErr)
				}
				_, found, readErr := s.txn.Read(ctx, groupID, EncodeDistributedKey(fk.RefTable, pkStr))
				if readErr != nil {
					return wrapDistributedTxError(readErr)
				}
				if !found {
					return fmt.Errorf("%w: insert or update on table %q violates foreign key constraint %q referencing %q (%s)",
						sqldriver.ErrForeignKeyViolation, table, fk.Name, fk.RefTable, distinct[i])
				}
			}
			continue
		}
		// Non-PK referenced column (e.g. a parent UNIQUE column) or non-PK-sharded
		// parent: scan the parent table through s.txn so uncommitted rows staged
		// earlier in this transaction are visible.
		refPtr, err := vibejson.CompilePointer(columnToJSONPointer(refCol))
		if err != nil {
			return fmt.Errorf("%w: invalid referenced column %q on table %q", sqldriver.ErrForeignKeyViolation, refCol, fk.RefTable)
		}
		parentRows, scanErr := s.scanTable(ctx, snap, fk.RefTable)
		if scanErr != nil {
			var catErr *CatalogError
			if errors.As(scanErr, &catErr) || isCatalogTableNotFound(scanErr) {
				return fmt.Errorf("%w: referenced table %q: %v", sqldriver.ErrForeignKeyViolation, fk.RefTable, scanErr)
			}
			return scanErr
		}
		found := make(map[string]struct{}, len(parentRows))
		for _, row := range parentRows {
			val, ok, extErr := extractScalarAtPointer(row.doc, refPtr)
			if extErr != nil || !ok {
				continue
			}
			found[canonicalScalarKey(val)] = struct{}{}
		}
		for _, key := range distinct {
			if _, ok := found[key]; !ok {
				return fmt.Errorf("%w: insert or update on table %q violates foreign key constraint %q referencing %q (%s)",
					sqldriver.ErrForeignKeyViolation, table, fk.Name, fk.RefTable, key)
			}
		}
	}
	return nil
}

// enforceClusterForeignKeysOnDeleteInteractive enforces RESTRICT, NO ACTION,
// CASCADE, and SET NULL atomically inside the active multi-shard interactive
// transaction!
func (s *DistributedTxSession) enforceClusterForeignKeysOnDeleteInteractive(
	ctx context.Context,
	snap *Snapshot,
	parentTable string,
	deletedDocs [][]byte,
	depth int,
) error {
	const maxCascadeDepth = 16
	if depth > maxCascadeDepth {
		return fmt.Errorf("%w: foreign key cascade depth exceeded maximum (%d)", sqldriver.ErrForeignKeyViolation, maxCascadeDepth)
	}
	refs := snap.referencingForeignKeys(parentTable)
	if len(refs) == 0 || len(deletedDocs) == 0 {
		return nil
	}
	for _, ref := range refs {
		_, refCol := resolveParentRefColumn(snap, parentTable, ref.fk.RefColumn)
		refPtr, err := vibejson.CompilePointer(columnToJSONPointer(refCol))
		if err != nil {
			return err
		}
		deletedKeys, _, err := extractDistinctFKScalars(deletedDocs, refPtr)
		if err != nil {
			return err
		}
		if len(deletedKeys) == 0 {
			continue
		}
		deletedSet := make(map[string]struct{}, len(deletedKeys))
		for _, k := range deletedKeys {
			deletedSet[k] = struct{}{}
		}
		ptr, err := vibejson.CompilePointer(ref.fk.Pointer)
		if err != nil {
			return err
		}
		childPKPtr, childPKCol, childMaxDoc := s.tableMeta(snap, ref.childTable)
		candidates, err := s.selectDMLCandidates(ctx, snap, ref.childTable, childPKPtr, childPKCol, nil, nil)
		if err != nil {
			return err
		}
		var matched []distributedCandidateRow
		for _, row := range candidates {
			val, found, extErr := extractScalarAtPointer(row.doc, ptr)
			if extErr != nil || !found {
				continue
			}
			if _, hit := deletedSet[canonicalScalarKey(val)]; hit {
				matched = append(matched, row)
			}
		}
		if len(matched) == 0 {
			continue
		}
		switch ref.fk.OnDelete {
		case sqlast.ReferentialCascade:
			childDeletedDocs := make([][]byte, 0, len(matched))
			for _, row := range matched {
				if err := s.txn.Delete(ctx, row.groupID, row.key); err != nil {
					return wrapDistributedTxError(err)
				}
				childDeletedDocs = append(childDeletedDocs, row.doc)
			}
			if err := s.enforceClusterForeignKeysOnDeleteInteractive(ctx, snap, ref.childTable, childDeletedDocs, depth+1); err != nil {
				return err
			}
		case sqlast.ReferentialSetNull:
			if childColumnRequired(snap, ref.childTable, ref.fk.Column) {
				return fmt.Errorf("%w: null value in column %q of relation %q violates not-null constraint",
					store.ErrSchemaViolation, ref.fk.Column, ref.childTable)
			}
			nullAssign := []sqlast.UpdateAssignment{{
				Column: ref.fk.Column,
				Value:  sqlast.Operand{Kind: sqlast.OperandNull},
			}}
			childConstraints := snap.declaredTableConstraints(ref.childTable)
			childUpdates := make([]parentUpdateDocs, 0, len(matched))
			for _, row := range matched {
				patched, err := sqldriver.ApplyColumnAssignments(row.doc, nullAssign, nil, childMaxDoc)
				if err != nil {
					return err
				}
				if childConstraints.HasGenerated() {
					patched, err = childConstraints.ApplyGenerated(patched, childMaxDoc)
					if err != nil {
						return err
					}
				}
				patched, err = vibejson.AppendCanonicalize(nil, patched)
				if err != nil {
					return err
				}
				if childConstraints.HasChecks() {
					if err := childConstraints.ValidateCheck(patched); err != nil {
						return err
					}
				}
				if err := s.txn.Put(ctx, row.groupID, row.key, patched); err != nil {
					return wrapDistributedTxError(err)
				}
				childUpdates = append(childUpdates, parentUpdateDocs{oldDoc: row.doc, newDoc: patched})
			}
			if err := s.enforceClusterForeignKeysOnUpdateInteractive(ctx, snap, ref.childTable, childUpdates, depth+1); err != nil {
				return err
			}
		default:
			return fmt.Errorf("%w: update or delete on table %q violates foreign key constraint %q on table %q",
				sqldriver.ErrForeignKeyViolation, parentTable, ref.fk.Name, ref.childTable)
		}
	}
	return nil
}

type parentRefChange struct {
	newScalar distribution.Scalar
	newFound  bool
}

// enforceClusterForeignKeysOnUpdateInteractive enforces RESTRICT, NO ACTION,
// CASCADE, and SET NULL when a parent table's referenced column changes inside
// an active interactive distributed transaction.
func (s *DistributedTxSession) enforceClusterForeignKeysOnUpdateInteractive(
	ctx context.Context,
	snap *Snapshot,
	parentTable string,
	updates []parentUpdateDocs,
	depth int,
) error {
	const maxCascadeDepth = 16
	if depth > maxCascadeDepth {
		return fmt.Errorf("%w: foreign key cascade depth exceeded maximum (%d)", sqldriver.ErrForeignKeyViolation, maxCascadeDepth)
	}
	refs := snap.referencingForeignKeys(parentTable)
	if len(refs) == 0 || len(updates) == 0 {
		return nil
	}
	for _, ref := range refs {
		_, refCol := resolveParentRefColumn(snap, parentTable, ref.fk.RefColumn)
		refPtr, err := vibejson.CompilePointer(columnToJSONPointer(refCol))
		if err != nil {
			return err
		}
		var newKeySet map[string]struct{}
		if ref.fk.OnUpdate == sqlast.ReferentialNoAction {
			newKeySet = make(map[string]struct{}, len(updates))
			for _, u := range updates {
				if nv, ok, extErr := extractScalarAtPointer(u.newDoc, refPtr); extErr == nil && ok {
					newKeySet[canonicalScalarKey(nv)] = struct{}{}
				}
			}
		}
		changes := make(map[string]parentRefChange, len(updates))
		for _, u := range updates {
			oldVal, oldFound, extErr := extractScalarAtPointer(u.oldDoc, refPtr)
			if extErr != nil {
				return extErr
			}
			if !oldFound {
				continue
			}
			oldKey := canonicalScalarKey(oldVal)
			newVal, newFound, extErr := extractScalarAtPointer(u.newDoc, refPtr)
			if extErr != nil {
				return extErr
			}
			if newFound && canonicalScalarKey(newVal) == oldKey {
				continue
			}
			if newKeySet != nil {
				if _, stillPresent := newKeySet[oldKey]; stillPresent {
					continue
				}
			}
			changes[oldKey] = parentRefChange{newScalar: newVal, newFound: newFound}
		}
		if len(changes) == 0 {
			continue
		}
		ptr, err := vibejson.CompilePointer(ref.fk.Pointer)
		if err != nil {
			return err
		}
		childPKPtr, childPKCol, childMaxDoc := s.tableMeta(snap, ref.childTable)
		candidates, err := s.selectDMLCandidates(ctx, snap, ref.childTable, childPKPtr, childPKCol, nil, nil)
		if err != nil {
			return err
		}
		type matchedChildUpdate struct {
			row    distributedCandidateRow
			change parentRefChange
		}
		var matched []matchedChildUpdate
		for _, row := range candidates {
			val, found, extErr := extractScalarAtPointer(row.doc, ptr)
			if extErr != nil || !found {
				continue
			}
			if change, hit := changes[canonicalScalarKey(val)]; hit {
				matched = append(matched, matchedChildUpdate{row: row, change: change})
			}
		}
		if len(matched) == 0 {
			continue
		}
		switch ref.fk.OnUpdate {
		case sqlast.ReferentialCascade:
			childConstraints := snap.declaredTableConstraints(ref.childTable)
			childUpdates := make([]parentUpdateDocs, 0, len(matched))
			for _, m := range matched {
				var op sqlast.Operand
				if !m.change.newFound {
					if childColumnRequired(snap, ref.childTable, ref.fk.Column) {
						return fmt.Errorf("%w: null value in column %q of relation %q violates not-null constraint",
							store.ErrSchemaViolation, ref.fk.Column, ref.childTable)
					}
					op = sqlast.Operand{Kind: sqlast.OperandNull}
				} else {
					var ok bool
					op, ok = scalarToUpdateOperand(m.change.newScalar)
					if !ok {
						return fmt.Errorf("%w: unsupported cascaded foreign key value on %q.%q",
							sqldriver.ErrForeignKeyViolation, ref.childTable, ref.fk.Column)
					}
				}
				assign := []sqlast.UpdateAssignment{{
					Column: ref.fk.Column,
					Value:  op,
				}}
				patched, err := sqldriver.ApplyColumnAssignments(m.row.doc, assign, nil, childMaxDoc)
				if err != nil {
					return err
				}
				if childConstraints.HasGenerated() {
					patched, err = childConstraints.ApplyGenerated(patched, childMaxDoc)
					if err != nil {
						return err
					}
				}
				patched, err = vibejson.AppendCanonicalize(nil, patched)
				if err != nil {
					return err
				}
				_, newPK, pkErr := extractDistributedPrimaryKey(patched, childPKPtr)
				if pkErr != nil {
					return pkErr
				}
				if newPK != m.row.pk {
					return sqldriver.ErrUpdatePrimaryKey
				}
				if childConstraints.HasChecks() {
					if err := childConstraints.ValidateCheck(patched); err != nil {
						return err
					}
				}
				if err := s.txn.Put(ctx, m.row.groupID, m.row.key, patched); err != nil {
					return wrapDistributedTxError(err)
				}
				childUpdates = append(childUpdates, parentUpdateDocs{oldDoc: m.row.doc, newDoc: patched})
			}
			if err := s.enforceClusterForeignKeysOnUpdateInteractive(ctx, snap, ref.childTable, childUpdates, depth+1); err != nil {
				return err
			}
		case sqlast.ReferentialSetNull:
			if childColumnRequired(snap, ref.childTable, ref.fk.Column) {
				return fmt.Errorf("%w: null value in column %q of relation %q violates not-null constraint",
					store.ErrSchemaViolation, ref.fk.Column, ref.childTable)
			}
			nullAssign := []sqlast.UpdateAssignment{{
				Column: ref.fk.Column,
				Value:  sqlast.Operand{Kind: sqlast.OperandNull},
			}}
			childConstraints := snap.declaredTableConstraints(ref.childTable)
			childUpdates := make([]parentUpdateDocs, 0, len(matched))
			for _, m := range matched {
				patched, err := sqldriver.ApplyColumnAssignments(m.row.doc, nullAssign, nil, childMaxDoc)
				if err != nil {
					return err
				}
				if childConstraints.HasGenerated() {
					patched, err = childConstraints.ApplyGenerated(patched, childMaxDoc)
					if err != nil {
						return err
					}
				}
				patched, err = vibejson.AppendCanonicalize(nil, patched)
				if err != nil {
					return err
				}
				if childConstraints.HasChecks() {
					if err := childConstraints.ValidateCheck(patched); err != nil {
						return err
					}
				}
				if err := s.txn.Put(ctx, m.row.groupID, m.row.key, patched); err != nil {
					return wrapDistributedTxError(err)
				}
				childUpdates = append(childUpdates, parentUpdateDocs{oldDoc: m.row.doc, newDoc: patched})
			}
			if err := s.enforceClusterForeignKeysOnUpdateInteractive(ctx, snap, ref.childTable, childUpdates, depth+1); err != nil {
				return err
			}
		default:
			return fmt.Errorf("%w: update or delete on table %q violates foreign key constraint %q on table %q",
				sqldriver.ErrForeignKeyViolation, parentTable, ref.fk.Name, ref.childTable)
		}
	}
	return nil
}

func distinctScalarParams(scalars []distribution.Scalar) []shardservice.Param {
	seen := make(map[string]struct{}, len(scalars))
	params := make([]shardservice.Param, 0, len(scalars))
	for _, s := range scalars {
		k := canonicalScalarKey(s)
		if _, dup := seen[k]; dup {
			continue
		}
		if p, ok := scalarToShardParam(s); ok {
			seen[k] = struct{}{}
			params = append(params, p)
		}
	}
	return params
}

func cellToShardParam(cell shardservice.Cell) (shardservice.Param, bool) {
	if cell.Null || len(cell.Bytes) == 0 {
		return shardservice.Param{}, false
	}
	val := vibejson.RawValue{Src: cell.Bytes}
	switch val.Kind() {
	case jsondoc.String:
		if text, ok := val.StringBytes(); ok {
			return shardservice.StringParam(string(text)), true
		}
		decoded, ok, err := val.AppendText(nil)
		if err != nil || !ok {
			return shardservice.Param{}, false
		}
		return shardservice.StringParam(string(decoded)), true
	case jsondoc.Number:
		raw, ok := val.NumberText()
		if !ok {
			return shardservice.Param{}, false
		}
		return shardservice.NumberParam(raw), true
	default:
		return shardservice.Param{}, false
	}
}

func scalarToUpdateOperand(s distribution.Scalar) (sqlast.Operand, bool) {
	switch s.Kind() {
	case distribution.KindString:
		v, ok := s.StringValue()
		return sqlast.Operand{Kind: sqlast.OperandString, Text: v}, ok
	case distribution.KindNumber:
		v, ok := s.NumberSpelling()
		return sqlast.Operand{Kind: sqlast.OperandNumber, Text: v}, ok
	default:
		return sqlast.Operand{}, false
	}
}

func extractDistinctFKValues(docs [][]byte, ptr vibejson.CompiledPointer) ([]string, []shardservice.Param, error) {
	seen := make(map[string]struct{}, len(docs))
	distinct := make([]string, 0, len(docs))
	params := make([]shardservice.Param, 0, len(docs))
	for _, doc := range docs {
		scalar, found, err := extractScalarAtPointer(doc, ptr)
		if err != nil {
			return nil, nil, err
		}
		if !found {
			continue
		}
		p, ok := scalarToShardParam(scalar)
		if !ok {
			return nil, nil, fmt.Errorf("unsupported FK scalar kind")
		}
		k := canonicalScalarKey(scalar)
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		distinct = append(distinct, k)
		params = append(params, p)
	}
	return distinct, params, nil
}

func extractDistinctFKScalars(docs [][]byte, ptr vibejson.CompiledPointer) ([]string, []distribution.Scalar, error) {
	seen := make(map[string]struct{}, len(docs))
	distinct := make([]string, 0, len(docs))
	scalars := make([]distribution.Scalar, 0, len(docs))
	for _, doc := range docs {
		scalar, found, err := extractScalarAtPointer(doc, ptr)
		if err != nil {
			return nil, nil, err
		}
		if !found {
			continue
		}
		k := canonicalScalarKey(scalar)
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		distinct = append(distinct, k)
		scalars = append(scalars, scalar)
	}
	return distinct, scalars, nil
}

func extractScalarAtPointer(doc []byte, ptr vibejson.CompiledPointer) (distribution.Scalar, bool, error) {
	var stackEntries [64]vibejson.IndexEntry
	entries := stackEntries[:]
	idx, err := vibejson.BuildIndex(doc, entries)
	if errors.Is(err, jsondoc.ErrIndexFull) {
		needed, reqErr := vibejson.RequiredIndexEntries(doc)
		if reqErr != nil {
			return distribution.Scalar{}, false, reqErr
		}
		entries = make([]vibejson.IndexEntry, needed)
		idx, err = vibejson.BuildIndex(doc, entries)
	}
	if err != nil {
		return distribution.Scalar{}, false, err
	}
	node, found, err := idx.Root().PointerCompiled(ptr)
	if err != nil || !found || node.Raw().IsNull() {
		return distribution.Scalar{}, false, nil
	}
	val := node.Raw()
	switch val.Kind() {
	case jsondoc.String:
		if text, ok := val.StringBytes(); ok {
			return distribution.NewString(string(text)), true, nil
		}
		decoded, ok, decErr := val.AppendText(nil)
		if decErr != nil || !ok {
			return distribution.Scalar{}, false, fmt.Errorf("invalid string foreign key value")
		}
		return distribution.NewString(string(decoded)), true, nil
	case jsondoc.Number:
		raw, ok := val.NumberText()
		if !ok {
			return distribution.Scalar{}, false, fmt.Errorf("invalid numeric foreign key value")
		}
		scalar, numErr := distribution.NewNumber(raw)
		if numErr != nil {
			return distribution.Scalar{}, false, numErr
		}
		return scalar, true, nil
	default:
		return distribution.Scalar{}, false, fmt.Errorf("foreign key column must hold a string or number scalar")
	}
}

func scalarToShardParam(s distribution.Scalar) (shardservice.Param, bool) {
	switch s.Kind() {
	case distribution.KindString:
		v, ok := s.StringValue()
		return shardservice.StringParam(v), ok
	case distribution.KindNumber:
		v, ok := s.NumberSpelling()
		return shardservice.NumberParam(v), ok
	default:
		return shardservice.Param{}, false
	}
}

func scalarToDistributedPKString(s distribution.Scalar) (string, bool) {
	switch s.Kind() {
	case distribution.KindString:
		return s.StringValue()
	case distribution.KindNumber:
		return s.NumberSpelling()
	default:
		return "", false
	}
}

func canonicalScalarKey(s distribution.Scalar) string {
	switch s.Kind() {
	case distribution.KindString:
		v, _ := s.StringValue()
		b, _ := vibejson.Marshal(&v)
		return string(b)
	case distribution.KindNumber:
		v, _ := s.NumberSpelling()
		return v
	default:
		return ""
	}
}

func canonicalCellKey(raw []byte) string {
	return string(raw)
}

func isCatalogTableNotFound(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "no placement") || strings.Contains(err.Error(), "table not found")
}
