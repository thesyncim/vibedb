package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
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
func eqFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range len(a) {
		ca, cb := a[i], b[i]
		if ca == cb {
			continue
		}
		if ca|cb >= 0x80 {
			return strings.EqualFold(a, b)
		}
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

func ValidateClusterCreateTableForeignKeys(snap *Snapshot, create *sqlast.CreateTableStmt) error {
	if create == nil {
		return nil
	}
	colSet := bytemap.NewSet(len(create.Columns))
	var ptrBuf [128]byte
	for i := range create.Columns {
		if create.Columns[i].Path != nil {
			colSet.Add(create.Columns[i].Path.AppendPointer(ptrBuf[:0]))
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
		if colSet.Len() > 0 {
			for _, cp := range childPtrs {
				if !colSet.Has(appendStringKey(ptrBuf[:0], cp)) {
					return fmt.Errorf("%w: column %q referenced in foreign key constraint does not exist",
						query.ErrUndefinedColumn, unescapePointerColumn(cp))
				}
			}
		}
		if len(refPtrs) > 0 && len(refPtrs) != len(childPtrs) {
			return fmt.Errorf("%w: number of referencing (%d) and referenced (%d) columns do not match",
				sqldriver.ErrInvalidForeignKey, len(childPtrs), len(refPtrs))
		}
		if eqFoldASCII(refTable, create.Table) {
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
		if !eqFoldASCII(ref.childTable, table) {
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
		var foundBits uint16
		var found *bytemap.Set
		if len(distinct) > 16 {
			found = bytemap.NewSet(len(distinct))
		}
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
			var keyBuf [128]byte
			for row := range res.Rows.Len() {
				if _, key, ok := rowToScalarTuple(&res.Rows, row, len(refCols)); ok {
					if found != nil {
						found.Add(appendStringKey(keyBuf[:0], key))
					} else if idx := slices.Index(distinct, key); idx >= 0 {
						foundBits |= 1 << uint(idx)
					}
				}
			}
		}
		var keyBuf [128]byte
		for i, key := range distinct {
			var hit bool
			if found != nil {
				hit = found.Has(appendStringKey(keyBuf[:0], key))
			} else {
				hit = foundBits&(1<<uint(i)) != 0
			}
			if !hit {
				return fmt.Errorf("%w: insert or update on table %q violates foreign key constraint %q referencing %q",
					sqldriver.ErrForeignKeyViolation, table, fk.Name, fk.RefTable)
			}
		}
	}
	return nil
}

func slabContainsBytes(slab *bytemap.OrderedSlab, key []byte) bool {
	n := slab.Len()
	for i := range n {
		if bytes.Equal(slab.Get(i), key) {
			return true
		}
	}
	return false
}

func distinctScalarTuples(tuples [][]distribution.Scalar) [][]distribution.Scalar {
	var stackKey [128]byte
	keyBuf := stackKey[:0]
	var slab bytemap.OrderedSlab
	var seen *bytemap.Set
	out := make([][]distribution.Scalar, 0, len(tuples))
	for _, tup := range tuples {
		if len(tup) == 0 {
			continue
		}
		var err error
		keyBuf, err = distribution.CurrentTupleCodec.AppendTuple(keyBuf[:0], tup)
		if err != nil {
			continue
		}
		if seen != nil {
			if !seen.Add(keyBuf) {
				continue
			}
		} else if slabContainsBytes(&slab, keyBuf) {
			continue
		} else if slab.Len() < 16 {
			slab.Append(keyBuf)
		} else {
			seen = bytemap.NewSet(len(tuples))
			for i := range slab.Len() {
				seen.Add(slab.Get(i))
			}
			seen.Add(keyBuf)
		}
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
			var seenBuf [16]string
			seenKeys := seenBuf[:0]
			var seen map[string]struct{}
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
				for row := range parentRes.Rows.Len() {
					tup, key, ok := rowToScalarTuple(&parentRes.Rows, row, len(refCols))
					if !ok {
						continue
					}
					if seen != nil {
						if _, dup := seen[key]; dup {
							continue
						}
						seen[key] = struct{}{}
					} else if slices.Contains(seenKeys, key) {
						continue
					} else if len(seenKeys) < len(seenBuf) {
						seenKeys = append(seenKeys, key)
					} else {
						seen = make(map[string]struct{}, max(len(pkTuples), len(seenKeys)*2))
						for _, k := range seenKeys {
							seen[k] = struct{}{}
						}
						seen[key] = struct{}{}
					}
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
			case sqlast.ReferentialCascade, sqlast.ReferentialSetNull, sqlast.ReferentialSetDefault:
				// Autocommit cross-table CASCADE, SET NULL and SET DEFAULT run transparently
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
		var newKeys *bytemap.Set
		var stackOld [128]byte
		var stackNew [128]byte
		oldKeyBuf := stackOld[:0]
		newKeyBuf := stackNew[:0]
		if ref.fk.OnUpdate == sqlast.ReferentialNoAction {
			newKeys = bytemap.NewSet(len(updates))
			for _, u := range updates {
				if newTuple, ok, extErr := extractScalarTuple(u.newDoc, refPtrs); extErr == nil && ok {
					var kErr error
					if newKeyBuf, kErr = distribution.CurrentTupleCodec.AppendTuple(newKeyBuf[:0], newTuple); kErr == nil {
						newKeys.Add(newKeyBuf)
					}
				}
			}
		}
		seenOld := bytemap.NewSet(len(updates))
		tuples := make([][]distribution.Scalar, 0, len(updates))
		for _, u := range updates {
			oldTuple, oldFound, extErr := extractScalarTuple(u.oldDoc, refPtrs)
			if extErr != nil {
				return extErr
			}
			if !oldFound {
				continue
			}
			var kErr error
			oldKeyBuf, kErr = distribution.CurrentTupleCodec.AppendTuple(oldKeyBuf[:0], oldTuple)
			if kErr != nil {
				return kErr
			}
			newTuple, newFound, extErr := extractScalarTuple(u.newDoc, refPtrs)
			if extErr != nil {
				return extErr
			}
			if newFound {
				var nkErr error
				newKeyBuf, nkErr = distribution.CurrentTupleCodec.AppendTuple(newKeyBuf[:0], newTuple)
				if nkErr != nil {
					return nkErr
				}
				if bytes.Equal(newKeyBuf, oldKeyBuf) {
					continue
				}
			}
			if newKeys != nil {
				if newKeys.Has(oldKeyBuf) {
					continue
				}
			}
			if !seenOld.Add(oldKeyBuf) {
				continue
			}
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
			case sqlast.ReferentialCascade, sqlast.ReferentialSetNull, sqlast.ReferentialSetDefault:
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
	if len(docs) == 0 || len(ptrs) == 0 {
		return nil, nil, nil
	}
	if len(docs) == 1 {
		tup, complete, err := extractScalarTuple(docs[0], ptrs)
		if err != nil || !complete {
			return nil, nil, err
		}
		k, err := canonicalScalarTupleKey(tup)
		if err != nil {
			return nil, nil, err
		}
		return []string{k}, [][]distribution.Scalar{tup}, nil
	}
	var stackEntries [64]vibejson.IndexEntry
	entries := stackEntries[:]
	var stackVals [4]distribution.Scalar
	var stackKey [128]byte
	keyBuf := stackKey[:0]
	var seen *bytemap.Set
	var distinct []string
	var tuples [][]distribution.Scalar
	var scalarSlab []distribution.Scalar
	for _, doc := range docs {
		var vals []distribution.Scalar
		if len(ptrs) <= len(stackVals) {
			vals = stackVals[:len(ptrs)]
		} else {
			vals = make([]distribution.Scalar, len(ptrs))
		}
		var complete bool
		var err error
		entries, complete, err = extractScalarTupleInto(doc, ptrs, entries, vals)
		if err != nil {
			return nil, nil, err
		}
		if !complete {
			continue
		}
		keyBuf, err = distribution.CurrentTupleCodec.AppendTuple(keyBuf[:0], vals)
		if err != nil {
			return nil, nil, err
		}
		if seen != nil {
			if !seen.Add(keyBuf) {
				continue
			}
		} else if containsStringBytes(distinct, keyBuf) {
			continue
		} else if len(distinct) >= 16 {
			seen = bytemap.NewSet(max(len(docs), len(distinct)*2))
			var tmpBuf [128]byte
			for _, existing := range distinct {
				seen.Add(appendStringKey(tmpBuf[:0], existing))
			}
			seen.Add(keyBuf)
		}
		if distinct == nil {
			distinct = make([]string, 0, len(docs))
			tuples = make([][]distribution.Scalar, 0, len(docs))
			scalarSlab = make([]distribution.Scalar, 0, len(docs)*len(ptrs))
		}
		start := len(scalarSlab)
		scalarSlab = append(scalarSlab, vals...)
		distinct = append(distinct, string(keyBuf))
		tuples = append(tuples, scalarSlab[start:start+len(vals):start+len(vals)])
	}
	return distinct, tuples, nil
}

func containsStringBytes(xs []string, b []byte) bool {
	for _, s := range xs {
		if len(s) != len(b) {
			continue
		}
		match := true
		for i := range len(b) {
			if s[i] != b[i] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func extractScalarTupleInto(
	doc []byte,
	ptrs []vibejson.CompiledPointer,
	entries []vibejson.IndexEntry,
	dst []distribution.Scalar,
) ([]vibejson.IndexEntry, bool, error) {
	idx, err := vibejson.BuildIndex(doc, entries)
	if errors.Is(err, jsondoc.ErrIndexFull) {
		needed, reqErr := vibejson.RequiredIndexEntries(doc)
		if reqErr != nil {
			return entries, false, reqErr
		}
		if cap(entries) < needed {
			entries = make([]vibejson.IndexEntry, needed)
		} else {
			entries = entries[:needed]
		}
		idx, err = vibejson.BuildIndex(doc, entries)
	}
	if err != nil {
		return entries, false, err
	}
	root := idx.Root()
	for i, ptr := range ptrs {
		node, found, pErr := root.PointerCompiled(ptr)
		if pErr != nil || !found || node.Raw().IsNull() {
			return entries, false, nil
		}
		scalar, sErr := rawValueToFKScalar(node.Raw())
		if sErr != nil {
			return entries, false, sErr
		}
		dst[i] = scalar
	}
	return entries, true, nil
}

func extractScalarTuple(doc []byte, ptrs []vibejson.CompiledPointer) ([]distribution.Scalar, bool, error) {
	var stackEntries [64]vibejson.IndexEntry
	var stackVals [4]distribution.Scalar
	var vals []distribution.Scalar
	if len(ptrs) <= len(stackVals) {
		vals = stackVals[:len(ptrs)]
	} else {
		vals = make([]distribution.Scalar, len(ptrs))
	}
	_, ok, err := extractScalarTupleInto(doc, ptrs, stackEntries[:], vals)
	if err != nil || !ok {
		return nil, false, err
	}
	return slices.Clone(vals), true, nil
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
