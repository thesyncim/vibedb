package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/query"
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

func resolveParentPrimaryKeyColumns(snap *Snapshot, refTable string) []string {
	if info, ok := snap.declaredTableInfo(refTable); ok {
		if len(info.PrimaryKeys) > 0 {
			cols := make([]string, len(info.PrimaryKeys))
			for i, pk := range info.PrimaryKeys {
				cols[i] = unescapePointerColumn(pk)
			}
			return cols
		}
		if info.PrimaryKey != "" {
			return []string{unescapePointerColumn(info.PrimaryKey)}
		}
	}
	for _, prof := range snap.replicatedTableProfiles() {
		if prof.Table == refTable && len(prof.PrimaryKeys) > 0 {
			cols := make([]string, len(prof.PrimaryKeys))
			for i, pk := range prof.PrimaryKeys {
				cols[i] = unescapePointerColumn(pk)
			}
			return cols
		}
	}
	return []string{"id"}
}

func resolveParentRefColumns(snap *Snapshot, refTable string, refCols []string) (parentPKCols []string, resolvedRefCols []string) {
	parentPKCols = resolveParentPrimaryKeyColumns(snap, refTable)
	if len(refCols) == 0 {
		return parentPKCols, parentPKCols
	}
	return parentPKCols, refCols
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

// ValidateClusterCreateTableForeignKeys verifies that every FOREIGN KEY on a
// cluster CREATE TABLE references declared child columns, has matching column
// arity (1..4), and—when the referenced parent table is self or already exists
// in snap—targets a matching PRIMARY KEY or UNIQUE column tuple (order-independent,
// matching PostgreSQL semantics).
func ValidateClusterCreateTableForeignKeys(snap *Snapshot, create *sqlast.CreateTableStmt) error {
	if create == nil {
		return nil
	}
	colSet := make(map[string]struct{}, len(create.Columns))
	for i := range create.Columns {
		if create.Columns[i].Path != nil {
			colSet[string(create.Columns[i].Path.AppendPointer(nil))] = struct{}{}
		}
	}
	selfUniqueSets := make([][]string, 0, 1+len(create.UniqueConstraints))
	var selfPKPtrs []string
	if len(create.PrimaryKey) > 0 {
		selfPKPtrs = make([]string, 0, len(create.PrimaryKey))
		for _, p := range create.PrimaryKey {
			if p != nil {
				selfPKPtrs = append(selfPKPtrs, string(p.AppendPointer(nil)))
			}
		}
		if len(selfPKPtrs) == len(create.PrimaryKey) {
			selfUniqueSets = append(selfUniqueSets, selfPKPtrs)
		} else {
			selfPKPtrs = nil
		}
	}
	for i := range create.Columns {
		if create.Columns[i].Unique && create.Columns[i].Path != nil {
			selfUniqueSets = append(selfUniqueSets, []string{string(create.Columns[i].Path.AppendPointer(nil))})
		}
	}
	for _, uq := range create.UniqueConstraints {
		if len(uq) == 0 {
			continue
		}
		ptrs := make([]string, 0, len(uq))
		for _, p := range uq {
			if p != nil {
				ptrs = append(ptrs, string(p.AppendPointer(nil)))
			}
		}
		if len(ptrs) == len(uq) {
			selfUniqueSets = append(selfUniqueSets, ptrs)
		}
	}

	validateOne := func(childPtrs []string, refTable string, refPtrs []string) error {
		if len(childPtrs) < 1 || len(childPtrs) > 4 {
			return fmt.Errorf("%w: foreign key must specify between 1 and 4 columns", sqldriver.ErrInvalidForeignKey)
		}
		if len(colSet) > 0 {
			for _, cp := range childPtrs {
				if _, exists := colSet[cp]; !exists {
					return fmt.Errorf("%w: column %q referenced in foreign key constraint does not exist",
						query.ErrUndefinedColumn, unescapePointerColumn(cp))
				}
			}
		}
		if len(refPtrs) > 0 && len(refPtrs) != len(childPtrs) {
			return fmt.Errorf("%w: number of referencing (%d) and referenced (%d) columns do not match",
				sqldriver.ErrInvalidForeignKey, len(childPtrs), len(refPtrs))
		}
		if strings.EqualFold(refTable, create.Table) {
			targetPtrs := refPtrs
			if len(targetPtrs) == 0 {
				if len(selfPKPtrs) == 0 || len(childPtrs) != len(selfPKPtrs) {
					return fmt.Errorf("%w: referenced table %q has no matching primary key", sqldriver.ErrInvalidForeignKey, refTable)
				}
				targetPtrs = selfPKPtrs
			}
			for _, uq := range selfUniqueSets {
				if matchPointerSets(uq, targetPtrs) {
					return nil
				}
			}
			return fmt.Errorf("%w: there is no unique constraint matching given keys for referenced table %q",
				sqldriver.ErrInvalidForeignKey, refTable)
		}
		if snap == nil {
			return nil
		}
		if _, hasParent := snap.Placement(refTable); !hasParent {
			return nil
		}
		targetPtrs := refPtrs
		if len(targetPtrs) == 0 {
			parentPKCols := resolveParentPrimaryKeyColumns(snap, refTable)
			if len(childPtrs) != len(parentPKCols) {
				return fmt.Errorf("%w: number of referencing (%d) and referenced (%d) columns do not match for table %q",
					sqldriver.ErrInvalidForeignKey, len(childPtrs), len(parentPKCols), refTable)
			}
			targetPtrs = make([]string, len(parentPKCols))
			for i, col := range parentPKCols {
				targetPtrs[i] = columnToJSONPointer(col)
			}
		}
		if !snapshotTableHasUniqueBacking(snap, refTable, targetPtrs) {
			return fmt.Errorf("%w: there is no unique constraint matching given keys for referenced table %q",
				sqldriver.ErrInvalidForeignKey, refTable)
		}
		return nil
	}

	for i := range create.ForeignKeys {
		fk := &create.ForeignKeys[i]
		childPtrs := make([]string, 0, len(fk.Columns))
		for _, p := range fk.Columns {
			if p == nil {
				return fmt.Errorf("%w: invalid foreign key column", sqldriver.ErrInvalidForeignKey)
			}
			childPtrs = append(childPtrs, string(p.AppendPointer(nil)))
		}
		refPtrs := make([]string, 0, len(fk.RefColumns))
		for _, p := range fk.RefColumns {
			if p == nil {
				return fmt.Errorf("%w: invalid referenced column", sqldriver.ErrInvalidForeignKey)
			}
			refPtrs = append(refPtrs, string(p.AppendPointer(nil)))
		}
		if err := validateOne(childPtrs, fk.RefTable, refPtrs); err != nil {
			return err
		}
	}
	for i := range create.Columns {
		col := &create.Columns[i]
		if col.Path == nil {
			continue
		}
		colPtr := string(col.Path.AppendPointer(nil))
		if col.ForeignKey != nil {
			refPtrs := make([]string, 0, len(col.ForeignKey.RefColumns))
			for _, p := range col.ForeignKey.RefColumns {
				if p == nil {
					return fmt.Errorf("%w: invalid referenced column", sqldriver.ErrInvalidForeignKey)
				}
				refPtrs = append(refPtrs, string(p.AppendPointer(nil)))
			}
			if err := validateOne([]string{colPtr}, col.ForeignKey.RefTable, refPtrs); err != nil {
				return err
			}
		} else if col.References != "" {
			if err := validateOne([]string{colPtr}, col.References, nil); err != nil {
				return err
			}
		}
	}
	return nil
}

func snapshotTableHasUniqueBacking(snap *Snapshot, table string, targetPtrs []string) bool {
	if snap == nil || len(targetPtrs) == 0 {
		return false
	}
	parentPKCols := resolveParentPrimaryKeyColumns(snap, table)
	pkPtrs := make([]string, len(parentPKCols))
	for i, col := range parentPKCols {
		pkPtrs[i] = columnToJSONPointer(col)
	}
	if matchPointerSets(pkPtrs, targetPtrs) {
		return true
	}
	indexes := snap.Indexes(table)
	for ordinal := 0; ordinal < indexes.Len(); ordinal++ {
		idx, ok := indexes.At(ordinal)
		if !ok || !idx.Ready() || idx.Flags&IndexUnique == 0 {
			continue
		}
		if matchPointerSets(idx.Paths[:idx.PathCount], targetPtrs) {
			return true
		}
	}
	for _, uq := range snap.declaredTableUniqueConstraints(table) {
		if matchPointerSets(uq, targetPtrs) {
			return true
		}
	}
	return false
}

// checkReferencedTable refuses a TRUNCATE, or a DROP TABLE with drop set, of a
// table that another table references. A self-reference does not count.
func checkReferencedTable(snap *Snapshot, table string, drop bool) error {
	for _, ref := range snap.referencingForeignKeys(table) {
		if !strings.EqualFold(ref.childTable, table) {
			return &sqldriver.ReferencedTableError{Table: table, Child: ref.childTable, Constraint: ref.fk.Name, Drop: drop}
		}
	}
	return nil
}

// checkReferencedTablesExist refuses a catalog where table's foreign keys name
// a table that is gone, which a CREATE TABLE racing a DROP TABLE would publish.
func checkReferencedTablesExist(snap *Snapshot, table string) error {
	for _, fk := range snap.declaredTableConstraints(table).ForeignKeys() {
		if _, found := snap.Placement(fk.RefTable); !found {
			return fmt.Errorf("%w: %q", sqldriver.ErrTableNotFound, fk.RefTable)
		}
	}
	return nil
}

// checkSingleTruncateTarget refuses a TRUNCATE of several tables: the rollout
// replaces one table at a time and could stop with only some of them emptied.
func checkSingleTruncateTarget(sql string, truncate *sqlast.TruncateStmt) error {
	if len(truncate.Tables) > 1 {
		return sqlast.NewFeatureNotSupportedError(sql, truncate.Positions[1],
			"TRUNCATE of several tables is not supported on the cluster endpoint: truncate them one at a time")
	}
	return nil
}

func checkUniqueIndexDropForeignKeyDependency(
	current *Snapshot,
	table string,
	dropped IndexDescriptor,
	remaining []IndexDescriptor,
) error {
	if current == nil || dropped.Flags&IndexUnique == 0 {
		return nil
	}
	refs := current.referencingForeignKeys(table)
	if len(refs) == 0 {
		return nil
	}
	parentPKCols := resolveParentPrimaryKeyColumns(current, table)
	pkPtrs := make([]string, len(parentPKCols))
	for i, col := range parentPKCols {
		pkPtrs[i] = columnToJSONPointer(col)
	}
	for _, ref := range refs {
		_, refCols := resolveParentRefColumns(current, table, ref.fk.RefColumns)
		refPtrs := make([]string, len(refCols))
		for i, col := range refCols {
			refPtrs[i] = columnToJSONPointer(col)
		}
		if !matchPointerSets(dropped.Paths, refPtrs) {
			continue
		}
		if matchPointerSets(pkPtrs, refPtrs) {
			continue
		}
		stillBacked := false
		for _, idx := range remaining {
			if idx.Table == table && idx.Flags&IndexUnique != 0 && idx.Lifecycle == IndexReady &&
				matchPointerSets(idx.Paths, refPtrs) {
				stillBacked = true
				break
			}
		}
		if !stillBacked {
			return fmt.Errorf("%w: cannot drop unique index %q on table %q because foreign key constraint %q on table %q depends on it",
				sqldriver.ErrDependentObjects, dropped.Name, table, ref.fk.Name, ref.childTable)
		}
	}
	return nil
}

func findReadyUniqueGlobalIndexForColumns(
	snap *Snapshot,
	table string,
	refPtrs []string,
) (GlobalIndexProgram, [4]int, bool) {
	var perm [4]int
	if snap == nil || len(refPtrs) == 0 || len(refPtrs) > 4 {
		return GlobalIndexProgram{}, perm, false
	}
	indexes := snap.Indexes(table)
	for ordinal := 0; ordinal < indexes.Len(); ordinal++ {
		idx, ok := indexes.At(ordinal)
		if !ok || !idx.Global() || !idx.Ready() || idx.Flags&IndexUnique == 0 || int(idx.PathCount) != len(refPtrs) {
			continue
		}
		matched := true
		for i := 0; i < int(idx.PathCount); i++ {
			pos := slices.Index(refPtrs, idx.Paths[i])
			if pos < 0 {
				matched = false
				break
			}
			perm[i] = pos
		}
		if !matched {
			continue
		}
		prog, err := snap.CompileGlobalIndex(table, idx.Name)
		if err != nil {
			continue
		}
		return prog, perm, true
	}
	return GlobalIndexProgram{}, perm, false
}

// fkCompositeBatchLimit returns the maximum number of composite tuples to pack
// into a single disjunction query so worst-case Cartesian expansion across
// k columns remains within distribution.DefaultMaxCandidateMappings (256),
// enabling global-index lookups without hitting ErrRouteExpansionLimit.
func fkCompositeBatchLimit(arity int) int {
	switch arity {
	case 2:
		return 16
	case 3:
		return 6
	case 4:
		return 4
	default:
		return 0
	}
}

func appendFKTuplePredicate(
	sb *strings.Builder,
	cols []string,
	tuples [][]distribution.Scalar,
) ([]shardservice.Param, error) {
	if len(cols) == 1 {
		params := make([]shardservice.Param, 0, len(tuples))
		sb.WriteString(quoteSQLIdentifier(cols[0]))
		sb.WriteString(" IN (")
		for i, tup := range tuples {
			if i > 0 {
				sb.WriteByte(',')
			}
			p, ok := scalarToShardParam(tup[0])
			if !ok {
				return nil, fmt.Errorf("unsupported FK scalar kind")
			}
			params = append(params, p)
			sb.WriteByte('?')
		}
		sb.WriteByte(')')
		return params, nil
	}
	params := make([]shardservice.Param, 0, len(tuples)*len(cols))
	for i, tup := range tuples {
		if i > 0 {
			sb.WriteString(" OR ")
		}
		sb.WriteByte('(')
		for j, col := range cols {
			if j > 0 {
				sb.WriteString(" AND ")
			}
			p, ok := scalarToShardParam(tup[j])
			if !ok {
				return nil, fmt.Errorf("unsupported FK scalar kind")
			}
			params = append(params, p)
			sb.WriteString(quoteSQLIdentifier(col))
			sb.WriteString(" = ?")
		}
		sb.WriteByte(')')
	}
	return params, nil
}

// validateClusterForeignKeysAutocommit verifies that every complete non-NULL
// foreign key tuple (SQL MATCH SIMPLE) referenced by docs exists in its
// declared parent table before an autocommit replicated INSERT or UPDATE
// commits. Uses batched lookups so multi-row writes never issue N+1 RPCs.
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
		_, refCols := resolveParentRefColumns(snapshot, fk.RefTable, fk.RefColumns)
		if len(fk.Pointers) == 0 || len(fk.Pointers) != len(refCols) {
			return fmt.Errorf("%w: invalid foreign key column mapping on constraint %q of table %q",
				sqldriver.ErrForeignKeyViolation, fk.Name, table)
		}
		ptrs, err := compileFKPointers(fk.Pointers)
		if err != nil {
			return fmt.Errorf("%w: invalid foreign key pointer on constraint %q: %v",
				sqldriver.ErrForeignKeyViolation, fk.Name, err)
		}
		distinct, tuples, err := extractDistinctFKTuples(docs, ptrs)
		if err != nil {
			return fmt.Errorf("%w: constraint %q on table %q: %v", sqldriver.ErrForeignKeyViolation, fk.Name, table, err)
		}
		if len(distinct) == 0 {
			continue
		}
		found := make(map[string]struct{}, len(distinct))
		batchSize := fkCompositeBatchLimit(len(refCols))
		if batchSize == 0 || batchSize > len(tuples) {
			batchSize = len(tuples)
		}
		for start := 0; start < len(tuples); start += batchSize {
			end := min(start+batchSize, len(tuples))
			chunk := tuples[start:end]
			var sb strings.Builder
			sb.WriteString("SELECT ")
			for i, col := range refCols {
				if i > 0 {
					sb.WriteString(", ")
				}
				sb.WriteString(quoteSQLIdentifier(col))
			}
			sb.WriteString(" FROM ")
			sb.WriteString(quoteSQLIdentifier(fk.RefTable))
			sb.WriteString(" WHERE ")
			params, predErr := appendFKTuplePredicate(&sb, refCols, chunk)
			if predErr != nil {
				return fmt.Errorf("%w: constraint %q on table %q: %v", sqldriver.ErrForeignKeyViolation, fk.Name, table, predErr)
			}
			res, queryErr := e.executeReplicatedDMLRead(
				ctx, snapshot, data,
				Query{SQL: sb.String(), Params: params, Class: ClassBatch},
				profile, uint64(len(chunk)+1), profile.MaxAggregateBytes, false, false,
			)
			if queryErr != nil {
				if isCatalogTableNotFound(queryErr) {
					return fmt.Errorf("%w: referenced table %q does not exist", sqldriver.ErrForeignKeyViolation, fk.RefTable)
				}
				return queryErr
			}
			for _, row := range res.JSONRows() {
				if key, ok := rowToCanonicalTupleKey(row, len(refCols)); ok {
					found[key] = struct{}{}
				}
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

func distinctScalarTuples(tuples [][]distribution.Scalar) [][]distribution.Scalar {
	seen := make(map[string]struct{}, len(tuples))
	out := make([][]distribution.Scalar, 0, len(tuples))
	for _, tup := range tuples {
		if len(tup) == 0 {
			continue
		}
		key, err := canonicalScalarTupleKey(tup)
		if err != nil {
			continue
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, tup)
	}
	return out
}

// validateClusterForeignKeysOnDeleteAutocommit enforces ON DELETE referential
// integrity for autocommit DELETE statements on parent tables referenced by
// declared cluster child tables, batching all deleted rows per FK.
func (e *Executor) validateClusterForeignKeysOnDeleteAutocommit(
	ctx context.Context,
	snapshot *Snapshot,
	data *ReplicatedExecutor,
	parentTable string,
	deletedTuples [][]distribution.Scalar,
	deletedDocs [][]byte,
	profile Profile,
) error {
	refs := snapshot.referencingForeignKeys(parentTable)
	if len(refs) == 0 || len(deletedTuples) == 0 {
		return nil
	}
	pkTuples := distinctScalarTuples(deletedTuples)
	if len(pkTuples) == 0 {
		return nil
	}
	for _, ref := range refs {
		parentPKCols, refCols := resolveParentRefColumns(snapshot, parentTable, ref.fk.RefColumns)
		if len(ref.fk.Columns) == 0 || len(ref.fk.Columns) != len(refCols) {
			return fmt.Errorf("%w: invalid foreign key column mapping on constraint %q of table %q",
				sqldriver.ErrForeignKeyViolation, ref.fk.Name, ref.childTable)
		}
		var tuples [][]distribution.Scalar
		if slices.Equal(refCols, parentPKCols) {
			tuples = pkTuples
		} else if matchPointerSets(refCols, parentPKCols) {
			perm := make([]int, len(refCols))
			for i, col := range refCols {
				perm[i] = slices.Index(parentPKCols, col)
			}
			tuples = make([][]distribution.Scalar, len(pkTuples))
			for i, tup := range pkTuples {
				reordered := make([]distribution.Scalar, len(refCols))
				for j, pos := range perm {
					reordered[j] = tup[pos]
				}
				tuples[i] = reordered
			}
		} else if len(deletedDocs) == len(deletedTuples) && len(deletedDocs) > 0 {
			refPtrs, err := compileFKColumnPointers(refCols)
			if err != nil {
				return err
			}
			_, extracted, err := extractDistinctFKTuples(deletedDocs, refPtrs)
			if err != nil {
				return err
			}
			tuples = extracted
		} else {
			seen := make(map[string]struct{}, len(pkTuples))
			batchSize := fkCompositeBatchLimit(len(parentPKCols))
			if batchSize == 0 || batchSize > len(pkTuples) {
				batchSize = len(pkTuples)
			}
			for start := 0; start < len(pkTuples); start += batchSize {
				end := min(start+batchSize, len(pkTuples))
				chunk := pkTuples[start:end]
				var lookup strings.Builder
				lookup.WriteString("SELECT ")
				for i, col := range refCols {
					if i > 0 {
						lookup.WriteString(", ")
					}
					lookup.WriteString(quoteSQLIdentifier(col))
				}
				lookup.WriteString(" FROM ")
				lookup.WriteString(quoteSQLIdentifier(parentTable))
				lookup.WriteString(" WHERE ")
				pkParams, predErr := appendFKTuplePredicate(&lookup, parentPKCols, chunk)
				if predErr != nil {
					return predErr
				}
				parentRes, err := e.executeReplicatedDMLRead(
					ctx, snapshot, data,
					Query{SQL: lookup.String(), Params: pkParams, Class: ClassBatch},
					profile, uint64(len(chunk)+1), profile.MaxAggregateBytes, false, false,
				)
				if err != nil {
					return err
				}
				for _, row := range parentRes.JSONRows() {
					tup, key, ok := rowToScalarTuple(row, len(refCols))
					if !ok {
						continue
					}
					if _, dup := seen[key]; dup {
						continue
					}
					seen[key] = struct{}{}
					tuples = append(tuples, tup)
				}
			}
		}
		if len(tuples) == 0 {
			continue
		}
		hasMatch, err := e.checkAutocommitReferencingChildren(ctx, snapshot, data, ref, tuples, profile)
		if err != nil {
			return err
		}
		if hasMatch {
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
// when an autocommit UPDATE modifies parent columns referenced by child tables.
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
		_, refCols := resolveParentRefColumns(snapshot, parentTable, ref.fk.RefColumns)
		if len(ref.fk.Columns) == 0 || len(ref.fk.Columns) != len(refCols) {
			return fmt.Errorf("%w: invalid foreign key column mapping on constraint %q of table %q",
				sqldriver.ErrForeignKeyViolation, ref.fk.Name, ref.childTable)
		}
		refPtrs, err := compileFKColumnPointers(refCols)
		if err != nil {
			return err
		}
		var newKeys map[string]struct{}
		if ref.fk.OnUpdate == sqlast.ReferentialNoAction {
			newKeys = make(map[string]struct{}, len(updates))
			for _, u := range updates {
				if newTuple, ok, extErr := extractScalarTuple(u.newDoc, refPtrs); extErr == nil && ok {
					if key, kErr := canonicalScalarTupleKey(newTuple); kErr == nil {
						newKeys[key] = struct{}{}
					}
				}
			}
		}
		seenOld := make(map[string]struct{}, len(updates))
		tuples := make([][]distribution.Scalar, 0, len(updates))
		for _, u := range updates {
			oldTuple, oldFound, extErr := extractScalarTuple(u.oldDoc, refPtrs)
			if extErr != nil {
				return extErr
			}
			if !oldFound {
				continue
			}
			oldKey, kErr := canonicalScalarTupleKey(oldTuple)
			if kErr != nil {
				return kErr
			}
			newTuple, newFound, extErr := extractScalarTuple(u.newDoc, refPtrs)
			if extErr != nil {
				return extErr
			}
			if newFound {
				newKey, nkErr := canonicalScalarTupleKey(newTuple)
				if nkErr != nil {
					return nkErr
				}
				if newKey == oldKey {
					continue
				}
			}
			if newKeys != nil {
				if _, stillPresent := newKeys[oldKey]; stillPresent {
					continue
				}
			}
			if _, dup := seenOld[oldKey]; dup {
				continue
			}
			seenOld[oldKey] = struct{}{}
			tuples = append(tuples, oldTuple)
		}
		if len(tuples) == 0 {
			continue
		}
		hasMatch, err := e.checkAutocommitReferencingChildren(ctx, snapshot, data, ref, tuples, profile)
		if err != nil {
			return err
		}
		if hasMatch {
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

func (e *Executor) checkAutocommitReferencingChildren(
	ctx context.Context,
	snapshot *Snapshot,
	data *ReplicatedExecutor,
	ref referencingClusterFK,
	tuples [][]distribution.Scalar,
	profile Profile,
) (bool, error) {
	batchSize := fkCompositeBatchLimit(len(ref.fk.Columns))
	if batchSize == 0 || batchSize > len(tuples) {
		batchSize = len(tuples)
	}
	for start := 0; start < len(tuples); start += batchSize {
		end := min(start+batchSize, len(tuples))
		chunk := tuples[start:end]
		childCol := "id"
		if len(ref.childPKs) > 0 {
			childCol = unescapePointerColumn(ref.childPKs[0])
		}
		var sb strings.Builder
		sb.WriteString("SELECT ")
		sb.WriteString(quoteSQLIdentifier(childCol))
		sb.WriteString(" FROM ")
		sb.WriteString(quoteSQLIdentifier(ref.childTable))
		sb.WriteString(" WHERE ")
		params, predErr := appendFKTuplePredicate(&sb, ref.fk.Columns, chunk)
		if predErr != nil {
			return false, predErr
		}
		sb.WriteString(" LIMIT 1")
		res, err := e.executeReplicatedDMLRead(
			ctx, snapshot, data,
			Query{SQL: sb.String(), Params: params, Class: ClassBatch},
			profile, 1, profile.MaxAggregateBytes, true, false,
		)
		if err != nil {
			return false, err
		}
		if res.Rows.Len() > 0 {
			return true, nil
		}
	}
	return false, nil
}

// validateClusterForeignKeysInteractive verifies every complete non-NULL FK
// tuple (SQL MATCH SIMPLE) on docs inside an active DistributedTxSession
// (seeing uncommitted parent rows written earlier in the same BEGIN...COMMIT
// transaction!).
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
		parentPKCols, refCols := resolveParentRefColumns(snap, fk.RefTable, fk.RefColumns)
		if len(fk.Pointers) == 0 || len(fk.Pointers) != len(refCols) {
			return fmt.Errorf("%w: invalid foreign key column mapping on constraint %q of table %q",
				sqldriver.ErrForeignKeyViolation, fk.Name, table)
		}
		ptrs, err := compileFKPointers(fk.Pointers)
		if err != nil {
			return fmt.Errorf("%w: invalid foreign key pointer on constraint %q: %v",
				sqldriver.ErrForeignKeyViolation, fk.Name, err)
		}
		distinct, tuples, err := extractDistinctFKTuples(docs, ptrs)
		if err != nil {
			return fmt.Errorf("%w: constraint %q on table %q: %v", sqldriver.ErrForeignKeyViolation, fk.Name, table, err)
		}
		if len(distinct) == 0 {
			continue
		}
		parentPKPtrs := make([]string, len(parentPKCols))
		for i, col := range parentPKCols {
			parentPKPtrs[i] = columnToJSONPointer(col)
		}
		if matchPointerSets(refCols, parentPKCols) && s.tableShardedByPrimaryKey(snap, fk.RefTable, parentPKPtrs) {
			perm := make([]int, len(parentPKCols))
			for i, col := range parentPKCols {
				perm[i] = slices.Index(refCols, col)
			}
			pkScalars := make([]distribution.Scalar, len(parentPKCols))
			for _, tup := range tuples {
				for i, pos := range perm {
					pkScalars[i] = tup[pos]
				}
				orderedKey, ok := appendReplicatedSQLTupleKey(nil, pkScalars)
				if !ok {
					return fmt.Errorf("%w: constraint %q on table %q: invalid key value", sqldriver.ErrForeignKeyViolation, fk.Name, table)
				}
				groupID, _, routeErr := s.routeTableKey(snap, fk.RefTable, orderedKey)
				if routeErr != nil {
					return fmt.Errorf("%w: referenced table %q: %v", sqldriver.ErrForeignKeyViolation, fk.RefTable, routeErr)
				}
				key, _, keyErr := encodeTableDistributedKey(fk.RefTable, orderedKey)
				if keyErr != nil {
					return fmt.Errorf("%w: constraint %q on table %q: invalid key value", sqldriver.ErrForeignKeyViolation, fk.Name, table)
				}
				_, found, readErr := s.txn.Read(ctx, groupID, key)
				if readErr != nil {
					return wrapDistributedTxError(readErr)
				}
				if !found {
					return fmt.Errorf("%w: insert or update on table %q violates foreign key constraint %q referencing %q (%s)",
						sqldriver.ErrForeignKeyViolation, table, fk.Name, fk.RefTable, formatScalarTuple(tup))
				}
			}
			continue
		}
		refPtrStrings := make([]string, len(refCols))
		for i, col := range refCols {
			refPtrStrings[i] = columnToJSONPointer(col)
		}
		// Fast path: when the parent table has a READY unique global index
		// matching refCols (1..4 columns, any column order), perform O(1)
		// point lookups through s.txn so both committed RF3 shards and
		// uncommitted RYOW writes are observed with SSI read protection.
		if prog, perm, hasIdx := findReadyUniqueGlobalIndexForColumns(snap, fk.RefTable, refPtrStrings); hasIdx {
			var (
				ws       GlobalIndexWorkspace
				indexKey [4]distribution.Scalar
			)
			arity := len(refCols)
			for _, tup := range tuples {
				for i := 0; i < arity; i++ {
					indexKey[i] = tup[perm[i]]
				}
				route, routeErr := prog.RouteKey(indexKey[:arity], &ws)
				if routeErr != nil {
					return fmt.Errorf("%w: referenced table %q: %v", sqldriver.ErrForeignKeyViolation, fk.RefTable, routeErr)
				}
				idxGroupID := DistributedShardGroupID(prog.indexSpec.Name, route.IndexTarget.Shard)
				gidxKey := EncodeDistributedGlobalIndexKey(fk.RefTable, prog.metadata.Name, route.KeyTuple)
				_, found, readErr := s.txn.Read(ctx, idxGroupID, gidxKey)
				if readErr != nil {
					return wrapDistributedTxError(readErr)
				}
				if !found {
					return fmt.Errorf("%w: insert or update on table %q violates foreign key constraint %q referencing %q (%s)",
						sqldriver.ErrForeignKeyViolation, table, fk.Name, fk.RefTable, formatScalarTuple(tup))
				}
			}
			continue
		}
		// Fallback for parent tables without a ready unique global index: scan
		// the parent table through s.txn so uncommitted rows staged earlier in
		// this transaction are visible.
		refPtrs, err := compileFKPointers(refPtrStrings)
		if err != nil {
			return fmt.Errorf("%w: invalid referenced columns on table %q: %v", sqldriver.ErrForeignKeyViolation, fk.RefTable, err)
		}
		// Stream the parent table, crossing off each referenced tuple as it
		// is found, and stop once none is missing.
		missing := make(map[string]struct{}, len(distinct))
		for _, key := range distinct {
			missing[key] = struct{}{}
		}
		scanErr := s.forEachTableRow(ctx, snap, fk.RefTable, func(row distributedCandidateRow) error {
			tup, ok, extErr := extractScalarTuple(row.doc, refPtrs)
			if extErr != nil || !ok {
				return nil
			}
			if key, kErr := canonicalScalarTupleKey(tup); kErr == nil {
				delete(missing, key)
				if len(missing) == 0 {
					return errStopTableScan
				}
			}
			return nil
		})
		if scanErr != nil && !errors.Is(scanErr, errStopTableScan) {
			var catErr *CatalogError
			if errors.As(scanErr, &catErr) || isCatalogTableNotFound(scanErr) {
				return fmt.Errorf("%w: referenced table %q: %v", sqldriver.ErrForeignKeyViolation, fk.RefTable, scanErr)
			}
			return scanErr
		}
		for i, key := range distinct {
			if _, ok := missing[key]; ok {
				return fmt.Errorf("%w: insert or update on table %q violates foreign key constraint %q referencing %q (%s)",
					sqldriver.ErrForeignKeyViolation, table, fk.Name, fk.RefTable, formatScalarTuple(tuples[i]))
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
		_, refCols := resolveParentRefColumns(snap, parentTable, ref.fk.RefColumns)
		if len(ref.fk.Pointers) == 0 || len(ref.fk.Pointers) != len(refCols) {
			return fmt.Errorf("%w: invalid foreign key column mapping on constraint %q of table %q",
				sqldriver.ErrForeignKeyViolation, ref.fk.Name, ref.childTable)
		}
		refPtrs, err := compileFKColumnPointers(refCols)
		if err != nil {
			return err
		}
		deletedKeys, _, err := extractDistinctFKTuples(deletedDocs, refPtrs)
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
		childPtrs, err := compileFKPointers(ref.fk.Pointers)
		if err != nil {
			return err
		}
		childPKPtrs, _, childMaxDoc := s.tableMeta(snap, ref.childTable)
		// One streamed pass over the child table per statement; only the
		// referencing rows are kept.
		var matched []distributedCandidateRow
		if err := s.forEachTableRow(ctx, snap, ref.childTable, func(row distributedCandidateRow) error {
			tup, found, extErr := extractScalarTuple(row.doc, childPtrs)
			if extErr != nil || !found {
				return nil
			}
			key, kErr := canonicalScalarTupleKey(tup)
			if kErr != nil {
				return nil
			}
			if _, hit := deletedSet[key]; hit {
				matched = append(matched, row.clone())
			}
			return nil
		}); err != nil {
			return err
		}
		if len(matched) == 0 {
			continue
		}
		childGlobalIndexes, gIdxErr := compileTableGlobalIndexes(snap, ref.childTable)
		if gIdxErr != nil {
			return gIdxErr
		}
		switch ref.fk.OnDelete {
		case sqlast.ReferentialCascade:
			childConstraints := snap.declaredTableConstraints(ref.childTable)
			if err := s.fireStatementTriggers(ctx, snap, childConstraints, sqlast.TriggerDelete, false); err != nil {
				return err
			}
			actions := childConstraints.HasDeleteTriggers()
			var gidxWS GlobalIndexWorkspace
			childDeletedDocs := make([][]byte, 0, len(matched))
			for _, row := range matched {
				if actions {
					if _, err := childConstraints.BeforeImages(nil, row.doc, sqlast.TriggerDelete, childMaxDoc); err != nil {
						return err
					}
				}
				if len(childGlobalIndexes) > 0 {
					if err := s.stageGlobalIndexDelete(ctx, ref.childTable, childGlobalIndexes, row.doc, &gidxWS); err != nil {
						return err
					}
				}
				if err := s.txn.Delete(ctx, row.groupID, row.key); err != nil {
					return wrapDistributedTxError(err)
				}
				childDeletedDocs = append(childDeletedDocs, row.doc)
			}
			if err := s.enforceClusterForeignKeysOnDeleteInteractive(ctx, snap, ref.childTable, childDeletedDocs, depth+1); err != nil {
				return err
			}
			if actions {
				if err := s.afterCascadeDelete(ctx, snap, childConstraints, childDeletedDocs); err != nil {
					return err
				}
			} else if err := s.fireStatementTriggers(ctx, snap, childConstraints, sqlast.TriggerDelete, true); err != nil {
				return err
			}
		case sqlast.ReferentialSetNull:
			nullAssign := make([]sqlast.UpdateAssignment, len(ref.fk.Columns))
			for i, col := range ref.fk.Columns {
				if childColumnRequired(snap, ref.childTable, col) {
					return fmt.Errorf("%w: null value in column %q of relation %q violates not-null constraint",
						store.ErrSchemaViolation, col, ref.childTable)
				}
				nullAssign[i] = sqlast.UpdateAssignment{
					Column: col,
					Value:  sqlast.Operand{Kind: sqlast.OperandNull},
				}
			}
			childConstraints := snap.declaredTableConstraints(ref.childTable)
			if err := s.fireStatementTriggers(ctx, snap, childConstraints, sqlast.TriggerUpdate, false); err != nil {
				return err
			}
			stagedUpdates := make([]stagedRowUpdate, 0, len(matched))
			for _, row := range matched {
				patched, err := sqldriver.ApplyColumnAssignments(row.doc, nullAssign, nil, childMaxDoc)
				if err != nil {
					return err
				}
				stagedUpdates = append(stagedUpdates, stagedRowUpdate{row: row, newDoc: patched})
			}
			if err := s.finishCascadedUpdates(ctx, snap, ref.childTable, childConstraints, childPKPtrs, childMaxDoc, childGlobalIndexes, stagedUpdates, depth); err != nil {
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
	newScalars []distribution.Scalar
	newPresent []bool
}

// enforceClusterForeignKeysOnUpdateInteractive enforces RESTRICT, NO ACTION,
// CASCADE, and SET NULL when a parent table's referenced columns change inside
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
		_, refCols := resolveParentRefColumns(snap, parentTable, ref.fk.RefColumns)
		if len(ref.fk.Pointers) == 0 || len(ref.fk.Pointers) != len(refCols) {
			return fmt.Errorf("%w: invalid foreign key column mapping on constraint %q of table %q",
				sqldriver.ErrForeignKeyViolation, ref.fk.Name, ref.childTable)
		}
		refPtrs, err := compileFKColumnPointers(refCols)
		if err != nil {
			return err
		}
		var newKeySet map[string]struct{}
		if ref.fk.OnUpdate == sqlast.ReferentialNoAction {
			newKeySet = make(map[string]struct{}, len(updates))
			for _, u := range updates {
				if nv, ok, extErr := extractScalarTuple(u.newDoc, refPtrs); extErr == nil && ok {
					if key, kErr := canonicalScalarTupleKey(nv); kErr == nil {
						newKeySet[key] = struct{}{}
					}
				}
			}
		}
		changes := make(map[string]parentRefChange, len(updates))
		for _, u := range updates {
			oldTuple, oldFound, extErr := extractScalarTuple(u.oldDoc, refPtrs)
			if extErr != nil {
				return extErr
			}
			if !oldFound {
				continue
			}
			oldKey, kErr := canonicalScalarTupleKey(oldTuple)
			if kErr != nil {
				return kErr
			}
			newScalars, newPresent, allNewPresent, extErr := extractScalarTupleParts(u.newDoc, refPtrs)
			if extErr != nil {
				return extErr
			}
			if allNewPresent {
				newKey, nkErr := canonicalScalarTupleKey(newScalars)
				if nkErr != nil {
					return nkErr
				}
				if newKey == oldKey {
					continue
				}
			}
			if newKeySet != nil {
				if _, stillPresent := newKeySet[oldKey]; stillPresent {
					continue
				}
			}
			changes[oldKey] = parentRefChange{newScalars: newScalars, newPresent: newPresent}
		}
		if len(changes) == 0 {
			continue
		}
		childPtrs, err := compileFKPointers(ref.fk.Pointers)
		if err != nil {
			return err
		}
		childPKPtrs, _, childMaxDoc := s.tableMeta(snap, ref.childTable)
		type matchedChildUpdate struct {
			row    distributedCandidateRow
			change parentRefChange
		}
		var matched []matchedChildUpdate
		if err := s.forEachTableRow(ctx, snap, ref.childTable, func(row distributedCandidateRow) error {
			tup, found, extErr := extractScalarTuple(row.doc, childPtrs)
			if extErr != nil || !found {
				return nil
			}
			key, kErr := canonicalScalarTupleKey(tup)
			if kErr != nil {
				return nil
			}
			if change, hit := changes[key]; hit {
				matched = append(matched, matchedChildUpdate{row: row.clone(), change: change})
			}
			return nil
		}); err != nil {
			return err
		}
		if len(matched) == 0 {
			continue
		}
		childGlobalIndexes, gIdxErr := compileTableGlobalIndexes(snap, ref.childTable)
		if gIdxErr != nil {
			return gIdxErr
		}
		switch ref.fk.OnUpdate {
		case sqlast.ReferentialCascade:
			childConstraints := snap.declaredTableConstraints(ref.childTable)
			if err := s.fireStatementTriggers(ctx, snap, childConstraints, sqlast.TriggerUpdate, false); err != nil {
				return err
			}
			stagedUpdates := make([]stagedRowUpdate, 0, len(matched))
			for _, m := range matched {
				assign := make([]sqlast.UpdateAssignment, len(ref.fk.Columns))
				for j, col := range ref.fk.Columns {
					var op sqlast.Operand
					if !m.change.newPresent[j] {
						if childColumnRequired(snap, ref.childTable, col) {
							return fmt.Errorf("%w: null value in column %q of relation %q violates not-null constraint",
								store.ErrSchemaViolation, col, ref.childTable)
						}
						op = sqlast.Operand{Kind: sqlast.OperandNull}
					} else {
						var ok bool
						op, ok = scalarToUpdateOperand(m.change.newScalars[j])
						if !ok {
							return fmt.Errorf("%w: unsupported cascaded foreign key value on %q.%q",
								sqldriver.ErrForeignKeyViolation, ref.childTable, col)
						}
					}
					assign[j] = sqlast.UpdateAssignment{Column: col, Value: op}
				}
				patched, err := sqldriver.ApplyColumnAssignments(m.row.doc, assign, nil, childMaxDoc)
				if err != nil {
					return err
				}
				stagedUpdates = append(stagedUpdates, stagedRowUpdate{row: m.row, newDoc: patched})
			}
			if err := s.finishCascadedUpdates(ctx, snap, ref.childTable, childConstraints, childPKPtrs, childMaxDoc, childGlobalIndexes, stagedUpdates, depth); err != nil {
				return err
			}
		case sqlast.ReferentialSetNull:
			nullAssign := make([]sqlast.UpdateAssignment, len(ref.fk.Columns))
			for i, col := range ref.fk.Columns {
				if childColumnRequired(snap, ref.childTable, col) {
					return fmt.Errorf("%w: null value in column %q of relation %q violates not-null constraint",
						store.ErrSchemaViolation, col, ref.childTable)
				}
				nullAssign[i] = sqlast.UpdateAssignment{
					Column: col,
					Value:  sqlast.Operand{Kind: sqlast.OperandNull},
				}
			}
			childConstraints := snap.declaredTableConstraints(ref.childTable)
			if err := s.fireStatementTriggers(ctx, snap, childConstraints, sqlast.TriggerUpdate, false); err != nil {
				return err
			}
			stagedUpdates := make([]stagedRowUpdate, 0, len(matched))
			for _, m := range matched {
				patched, err := sqldriver.ApplyColumnAssignments(m.row.doc, nullAssign, nil, childMaxDoc)
				if err != nil {
					return err
				}
				stagedUpdates = append(stagedUpdates, stagedRowUpdate{row: m.row, newDoc: patched})
			}
			if err := s.finishCascadedUpdates(ctx, snap, ref.childTable, childConstraints, childPKPtrs, childMaxDoc, childGlobalIndexes, stagedUpdates, depth); err != nil {
				return err
			}
		default:
			return fmt.Errorf("%w: update or delete on table %q violates foreign key constraint %q on table %q",
				sqldriver.ErrForeignKeyViolation, parentTable, ref.fk.Name, ref.childTable)
		}
	}
	return nil
}

func compileFKPointers(ptrs []string) ([]vibejson.CompiledPointer, error) {
	compiled := make([]vibejson.CompiledPointer, len(ptrs))
	for i, p := range ptrs {
		cp, err := vibejson.CompilePointer(p)
		if err != nil {
			return nil, fmt.Errorf("invalid pointer %q: %w", p, err)
		}
		compiled[i] = cp
	}
	return compiled, nil
}

func compileFKColumnPointers(cols []string) ([]vibejson.CompiledPointer, error) {
	ptrs := make([]string, len(cols))
	for i, col := range cols {
		ptrs[i] = columnToJSONPointer(col)
	}
	return compileFKPointers(ptrs)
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

func distinctSingleScalarTuples(scalars []distribution.Scalar) [][]distribution.Scalar {
	seen := make(map[string]struct{}, len(scalars))
	tuples := make([][]distribution.Scalar, 0, len(scalars))
	for _, s := range scalars {
		tup := []distribution.Scalar{s}
		k, err := canonicalScalarTupleKey(tup)
		if err != nil {
			continue
		}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		tuples = append(tuples, tup)
	}
	return tuples
}

func cellToDistributionScalar(cell shardservice.Cell) (distribution.Scalar, bool) {
	if cell.Null || len(cell.Bytes) == 0 {
		return distribution.Scalar{}, false
	}
	val := vibejson.RawValue{Src: cell.Bytes}
	switch val.Kind() {
	case jsondoc.String:
		if text, ok := val.StringBytes(); ok {
			return distribution.NewString(string(text)), true
		}
		decoded, ok, err := val.AppendText(nil)
		if err != nil || !ok {
			return distribution.Scalar{}, false
		}
		return distribution.NewString(string(decoded)), true
	case jsondoc.Number:
		raw, ok := val.NumberText()
		if !ok {
			return distribution.Scalar{}, false
		}
		scalar, err := distribution.NewNumber(raw)
		if err != nil {
			return distribution.Scalar{}, false
		}
		return scalar, true
	default:
		return distribution.Scalar{}, false
	}
}

func rowToScalarTuple(row []shardservice.Cell, arity int) ([]distribution.Scalar, string, bool) {
	if len(row) < arity || arity == 0 {
		return nil, "", false
	}
	tup := make([]distribution.Scalar, arity)
	for i := 0; i < arity; i++ {
		s, ok := cellToDistributionScalar(row[i])
		if !ok {
			return nil, "", false
		}
		tup[i] = s
	}
	key, err := canonicalScalarTupleKey(tup)
	if err != nil {
		return nil, "", false
	}
	return tup, key, true
}

func rowToCanonicalTupleKey(row []shardservice.Cell, arity int) (string, bool) {
	_, key, ok := rowToScalarTuple(row, arity)
	return key, ok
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

func extractDistinctFKTuples(docs [][]byte, ptrs []vibejson.CompiledPointer) ([]string, [][]distribution.Scalar, error) {
	seen := make(map[string]struct{}, len(docs))
	distinct := make([]string, 0, len(docs))
	tuples := make([][]distribution.Scalar, 0, len(docs))
	for _, doc := range docs {
		tup, complete, err := extractScalarTuple(doc, ptrs)
		if err != nil {
			return nil, nil, err
		}
		if !complete {
			continue
		}
		k, err := canonicalScalarTupleKey(tup)
		if err != nil {
			return nil, nil, err
		}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		distinct = append(distinct, k)
		tuples = append(tuples, tup)
	}
	return distinct, tuples, nil
}

func extractScalarTuple(doc []byte, ptrs []vibejson.CompiledPointer) ([]distribution.Scalar, bool, error) {
	var stackEntries [64]vibejson.IndexEntry
	entries := stackEntries[:]
	idx, err := vibejson.BuildIndex(doc, entries)
	if errors.Is(err, jsondoc.ErrIndexFull) {
		needed, reqErr := vibejson.RequiredIndexEntries(doc)
		if reqErr != nil {
			return nil, false, reqErr
		}
		entries = make([]vibejson.IndexEntry, needed)
		idx, err = vibejson.BuildIndex(doc, entries)
	}
	if err != nil {
		return nil, false, err
	}
	root := idx.Root()
	var stackVals [4]distribution.Scalar
	var vals []distribution.Scalar
	if len(ptrs) <= len(stackVals) {
		vals = stackVals[:len(ptrs)]
	} else {
		vals = make([]distribution.Scalar, len(ptrs))
	}
	for i, ptr := range ptrs {
		node, found, pErr := root.PointerCompiled(ptr)
		if pErr != nil || !found || node.Raw().IsNull() {
			return nil, false, nil
		}
		scalar, sErr := rawValueToFKScalar(node.Raw())
		if sErr != nil {
			return nil, false, sErr
		}
		vals[i] = scalar
	}
	return slices.Clone(vals), true, nil
}

func extractScalarTupleParts(doc []byte, ptrs []vibejson.CompiledPointer) ([]distribution.Scalar, []bool, bool, error) {
	var stackEntries [64]vibejson.IndexEntry
	entries := stackEntries[:]
	idx, err := vibejson.BuildIndex(doc, entries)
	if errors.Is(err, jsondoc.ErrIndexFull) {
		needed, reqErr := vibejson.RequiredIndexEntries(doc)
		if reqErr != nil {
			return nil, nil, false, reqErr
		}
		entries = make([]vibejson.IndexEntry, needed)
		idx, err = vibejson.BuildIndex(doc, entries)
	}
	if err != nil {
		return nil, nil, false, err
	}
	root := idx.Root()
	scalars := make([]distribution.Scalar, len(ptrs))
	present := make([]bool, len(ptrs))
	allPresent := true
	for i, ptr := range ptrs {
		node, found, pErr := root.PointerCompiled(ptr)
		if pErr != nil || !found || node.Raw().IsNull() {
			allPresent = false
			continue
		}
		scalar, sErr := rawValueToFKScalar(node.Raw())
		if sErr != nil {
			return nil, nil, false, sErr
		}
		scalars[i] = scalar
		present[i] = true
	}
	return scalars, present, allPresent, nil
}

func rawValueToFKScalar(val vibejson.RawValue) (distribution.Scalar, error) {
	switch val.Kind() {
	case jsondoc.String:
		if text, ok := val.StringBytes(); ok {
			return distribution.NewString(string(text)), nil
		}
		decoded, ok, decErr := val.AppendText(nil)
		if decErr != nil || !ok {
			return distribution.Scalar{}, fmt.Errorf("invalid string foreign key value")
		}
		return distribution.NewString(string(decoded)), nil
	case jsondoc.Number:
		raw, ok := val.NumberText()
		if !ok {
			return distribution.Scalar{}, fmt.Errorf("invalid numeric foreign key value")
		}
		scalar, numErr := distribution.NewNumber(raw)
		if numErr != nil {
			return distribution.Scalar{}, numErr
		}
		return scalar, nil
	default:
		return distribution.Scalar{}, fmt.Errorf("foreign key column must hold a string or number scalar")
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

func canonicalScalarTupleKey(scalars []distribution.Scalar) (string, error) {
	encoded, err := distribution.CurrentTupleCodec.AppendTuple(nil, scalars)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func formatScalarTuple(scalars []distribution.Scalar) string {
	if len(scalars) == 1 {
		return canonicalScalarKey(scalars[0])
	}
	parts := make([]string, len(scalars))
	for i, s := range scalars {
		parts[i] = canonicalScalarKey(s)
	}
	return strings.Join(parts, ", ")
}

func isCatalogTableNotFound(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "no placement") || strings.Contains(err.Error(), "table not found")
}

// Cascade and SET NULL are updates of the child table. Recheck all foreign
// keys after a trigger rewrite, even when the sole key is the cascaded one.
func (s *DistributedTxSession) finishCascadedUpdates(ctx context.Context, snap *Snapshot, table string, c *sqldriver.ClusterTableConstraints, pk []string, maxBytes int, indexes []GlobalIndexProgram, rows []stagedRowUpdate, depth int) error {
	actions := c.HasRowActions()
	checkFK := actions || len(c.ForeignKeys()) > 1
	var docs [][]byte
	if checkFK {
		docs = make([][]byte, len(rows))
	}
	var updates []parentUpdateDocs
	if len(snap.referencingForeignKeys(table)) > 0 {
		updates = make([]parentUpdateDocs, len(rows))
	}
	for i, u := range rows {
		doc := u.newDoc
		var err error
		if c.HasGenerated() {
			doc, err = c.ApplyGenerated(doc, maxBytes)
			if err != nil {
				return err
			}
		}
		doc, err = vibejson.AppendCanonicalize(nil, doc)
		if err != nil {
			return err
		}
		if actions {
			doc, err = c.BeforeImages(doc, u.row.doc, sqlast.TriggerUpdate, maxBytes)
			if err != nil {
				return err
			}
		}
		_, newPK, err := extractDistributedPrimaryKey(doc, pk)
		if err != nil {
			return err
		}
		if newPK != u.row.pk {
			return sqldriver.ErrUpdatePrimaryKey
		}
		if c.HasSchema() {
			if err := c.ValidateSchema(doc, maxBytes); err != nil {
				return err
			}
		}
		if c.HasChecks() {
			if err := c.ValidateCheck(doc, sqlClockFrom(ctx)); err != nil {
				return err
			}
		}
		rows[i].newDoc = doc
		if checkFK {
			docs[i] = doc
		}
		if updates != nil {
			updates[i] = parentUpdateDocs{oldDoc: u.row.doc, newDoc: doc}
		}
	}
	if len(indexes) > 0 {
		if err := s.stageGlobalIndexUpdates(ctx, table, indexes, rows); err != nil {
			return err
		}
	}
	for _, u := range rows {
		if err := s.putRow(ctx, c, u.row.groupID, u.row.key, u.newDoc); err != nil {
			return wrapDistributedTxError(err)
		}
	}
	if checkFK {
		if err := s.validateClusterForeignKeysInteractive(ctx, snap, table, docs); err != nil {
			return err
		}
	}
	if updates != nil {
		if err := s.enforceClusterForeignKeysOnUpdateInteractive(ctx, snap, table, updates, depth+1); err != nil {
			return err
		}
	}
	var aggregate *sqldriver.TransitionAggregates
	if c.HasTransitionAggregates(sqlast.TriggerUpdate) {
		aggregate = borrowTransitionAggregates()
		defer releaseTransitionAggregates(aggregate)
	}
	if actions {
		for _, u := range rows {
			if err := s.observeAfterTriggerImages(ctx, snap, c, u.newDoc, u.row.doc, sqlast.TriggerUpdate, aggregate); err != nil {
				return err
			}
		}
	}
	if !c.HasStatementTriggers(sqlast.TriggerUpdate) {
		return nil
	}
	return s.runStatementTriggers(ctx, snap, c, sqlast.TriggerUpdate, true, aggregate)
}
