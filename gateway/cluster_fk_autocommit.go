package gateway

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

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
		_, refCols := snapshot.resolveParentRefColumns(fk.RefTable, fk.RefColumns)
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
			for row := range res.Rows.Len() {
				if _, key, ok := rowToScalarTuple(&res.Rows, row, len(refCols)); ok {
					if found != nil {
						found.AddString(key)
					} else if idx := slices.Index(distinct, key); idx >= 0 {
						foundBits |= 1 << uint(idx)
					}
				}
			}
		}
		for i, key := range distinct {
			var hit bool
			if found != nil {
				hit = found.HasString(key)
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
		parentPKCols, refCols := snapshot.resolveParentRefColumns(parentTable, ref.fk.RefColumns)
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
			var seen bytemap.Set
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
					if seen.Len() > 0 {
						if !seen.AddString(key) {
							continue
						}
					} else if slices.Contains(seenKeys, key) {
						continue
					} else if len(seenKeys) < len(seenBuf) {
						seenKeys = append(seenKeys, key)
					} else {
						seen.Reserve(max(len(pkTuples), len(seenKeys)*2))
						for _, k := range seenKeys {
							seen.AddString(k)
						}
						seen.AddString(key)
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
		_, refCols := snapshot.resolveParentRefColumns(parentTable, ref.fk.RefColumns)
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
