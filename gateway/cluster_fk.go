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
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
)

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
		refCol := fk.RefColumn
		if refCol == "" {
			if parentInfo, ok := snapshot.declaredTableInfo(fk.RefTable); ok && parentInfo.PrimaryKey != "" {
				refCol = strings.TrimPrefix(parentInfo.PrimaryKey, "/")
			} else {
				refCol = "id"
			}
		}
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

// validateClusterForeignKeysOnDeleteAutocommit enforces ON DELETE RESTRICT /
// NO ACTION for autocommit DELETE statements on parent tables referenced by
// declared cluster child tables.
func (e *Executor) validateClusterForeignKeysOnDeleteAutocommit(
	ctx context.Context,
	snapshot *Snapshot,
	data *ReplicatedExecutor,
	parentTable string,
	deletedScalars []distribution.Scalar,
	profile Profile,
) error {
	refs := snapshot.referencingForeignKeys(parentTable)
	if len(refs) == 0 || len(deletedScalars) == 0 {
		return nil
	}
	params := make([]shardservice.Param, 0, len(deletedScalars))
	for _, s := range deletedScalars {
		p, ok := scalarToShardParam(s)
		if ok {
			params = append(params, p)
		}
	}
	if len(params) == 0 {
		return nil
	}
	for _, ref := range refs {
		var sb strings.Builder
		sb.WriteString("SELECT ")
		sb.WriteString(quoteSQLIdentifier(strings.TrimPrefix(ref.childPK, "/")))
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
				// Autocommit cross-table CASCADE/SET NULL runs cleanly inside
				// an interactive distributed transaction; reject cross-table
				// cascade on single-table autocommit only if caller didn't use BEGIN.
				return fmt.Errorf("%w: update or delete on table %q violates foreign key constraint %q on table %q (run inside BEGIN...COMMIT for cross-table %s)",
					sqldriver.ErrForeignKeyViolation, parentTable, ref.fk.Name, ref.childTable, ref.fk.OnDelete.String())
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
	deletedPKs []string,
	depth int,
) error {
	const maxCascadeDepth = 16
	if depth > maxCascadeDepth {
		return fmt.Errorf("%w: foreign key cascade depth exceeded maximum (%d)", sqldriver.ErrForeignKeyViolation, maxCascadeDepth)
	}
	refs := snap.referencingForeignKeys(parentTable)
	if len(refs) == 0 || len(deletedPKs) == 0 {
		return nil
	}
	deletedSet := make(map[string]struct{}, len(deletedPKs))
	for _, pk := range deletedPKs {
		deletedSet[pk] = struct{}{}
	}
	for _, ref := range refs {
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
			pkStr, ok := scalarToDistributedPKString(val)
			if !ok {
				continue
			}
			if _, hit := deletedSet[pkStr]; hit {
				matched = append(matched, row)
			}
		}
		if len(matched) == 0 {
			continue
		}
		switch ref.fk.OnDelete {
		case sqlast.ReferentialCascade:
			childDeletedPKs := make([]string, 0, len(matched))
			for _, row := range matched {
				if err := s.txn.Delete(ctx, row.groupID, row.key); err != nil {
					return wrapDistributedTxError(err)
				}
				childDeletedPKs = append(childDeletedPKs, row.pk)
			}
			if err := s.enforceClusterForeignKeysOnDeleteInteractive(ctx, snap, ref.childTable, childDeletedPKs, depth+1); err != nil {
				return err
			}
		case sqlast.ReferentialSetNull:
			nullAssign := []sqlast.UpdateAssignment{{
				Column: ref.fk.Column,
				Value:  sqlast.Operand{Kind: sqlast.OperandNull},
			}}
			childConstraints := snap.declaredTableConstraints(ref.childTable)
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
			}
		default:
			return fmt.Errorf("%w: update or delete on table %q violates foreign key constraint %q on table %q",
				sqldriver.ErrForeignKeyViolation, parentTable, ref.fk.Name, ref.childTable)
		}
	}
	return nil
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
