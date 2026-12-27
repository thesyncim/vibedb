package gateway

import (
	"bytes"
	"context"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

func replicatedSQLConflictActionPosition(insert *sqlast.InsertStmt) int {
	if insert != nil && insert.OnConflictUpdate != nil {
		return insert.OnConflictUpdate.Pos
	}
	if insert != nil {
		return insert.OnConflictPos
	}
	return 0
}

func replicatedSQLMutationInputCount(
	statement *replicatedSQLBoundStatement,
	allowReturning bool,
) (int, error) {
	if statement == nil || statement.prepared == nil || statement.bound == nil ||
		statement.profile.Relation == 0 {
		return 0, ErrReplicatedSQLTransactionUnsupported
	}
	arity := len(statement.profile.PrimaryKeys)
	if arity < 1 || arity > distribution.KeyspaceWidth {
		return 0, ErrReplicatedSQLTransactionUnsupported
	}
	prepared, bound := statement.prepared, statement.bound
	switch prepared.statement.Kind {
	case sqlast.KindInsert:
		insert := prepared.statement.Insert
		if insert == nil ||
			(insert.Returning != nil && !allowReturning) ||
			(insert.OnConflictUpdate != nil && !replicatedConflictActionSupported(insert.OnConflictUpdate)) ||
			(insert.HasConflictAction() && (insert.Returning != nil || len(prepared.writeGlobalIndexes) != 0)) {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		if insert.Source != nil || len(insert.Rows) == 0 ||
			len(bound.rowKeys) != len(insert.Rows) ||
			len(bound.globalIndexes) > len(insert.Rows)*len(prepared.writeGlobalIndexes) {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		if len(insert.Rows) == 1 {
			if len(bound.rowKeys[0]) != arity || len(bound.insertDoc) == 0 {
				return 0, ErrReplicatedSQLTransactionUnsupported
			}
		} else {
			if len(bound.insertDocs) != len(insert.Rows) {
				return 0, ErrReplicatedSQLTransactionUnsupported
			}
			for ordinal := range bound.rowKeys {
				if len(bound.rowKeys[ordinal]) != arity || len(bound.insertDocs[ordinal]) == 0 {
					return 0, ErrReplicatedSQLTransactionUnsupported
				}
			}
		}
		return len(insert.Rows), nil
	case sqlast.KindUpdate:
		update := prepared.statement.Update
		if update == nil || (update.Returning != nil && !allowReturning) ||
			(len(bound.updateDoc) == 0 && len(bound.updateAssignments) == 0) {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		if len(update.OrderBy) != 0 || update.Limit != nil || !replicatedSQLExactPrimaryFilter(
			update.Filter, statement.profile.PrimaryKeys,
		) {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		if _, ok := replicatedSQLExactConstraint(bound.constraints, arity); !ok {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		return 1, nil
	case sqlast.KindDelete:
		deleteStatement := prepared.statement.Delete
		if deleteStatement == nil || (deleteStatement.Returning != nil && !allowReturning) {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		if len(deleteStatement.OrderBy) != 0 || deleteStatement.Limit != nil ||
			deleteStatement.All || !replicatedSQLFinitePrimaryFilter(
			deleteStatement.Filter, statement.profile.PrimaryKeys,
		) {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		if arity == 1 {
			if len(bound.constraints) != 1 ||
				bound.constraints[0].Kind != distribution.DomainFinite ||
				len(bound.constraints[0].Values) == 0 {
				return 0, ErrReplicatedSQLTransactionUnsupported
			}
			return len(bound.constraints[0].Values), nil
		}
		if _, ok := replicatedSQLExactConstraint(bound.constraints, arity); !ok {
			return 0, ErrReplicatedSQLTransactionUnsupported
		}
		return 1, nil
	default:
		return 0, ErrReplicatedSQLTransactionUnsupported
	}
}

func replicatedSQLMutationInput(
	statement *replicatedSQLBoundStatement,
	ordinal int,
) (replicatedSQLKeyTuple, []byte, replication.MutationKind, error) {
	arity := len(statement.profile.PrimaryKeys)
	if ordinal < 0 || arity < 1 || arity > distribution.KeyspaceWidth {
		return replicatedSQLKeyTuple{}, nil, 0, ErrReplicatedSQLTransactionUnsupported
	}
	prepared, bound := statement.prepared, statement.bound
	switch prepared.statement.Kind {
	case sqlast.KindInsert:
		if ordinal >= len(bound.rowKeys) || len(bound.rowKeys[ordinal]) != arity {
			return replicatedSQLKeyTuple{}, nil, 0, ErrReplicatedSQLTransactionUnsupported
		}
		document := bound.insertDoc
		if len(bound.rowKeys) > 1 {
			if ordinal >= len(bound.insertDocs) {
				return replicatedSQLKeyTuple{}, nil, 0, ErrReplicatedSQLTransactionUnsupported
			}
			document = bound.insertDocs[ordinal]
		}
		kind := replication.MutationPutAbsent
		if prepared.statement.Insert.OnConflictDoNothing {
			kind = replication.MutationPutIfAbsent
		} else if action := prepared.statement.Insert.OnConflictUpdate; action.WholeDocument() && action.Where == nil {
			// Both branches publish exactly the canonical candidate. The native
			// put validates its schema and physical key at the replicated apply
			// point and retains one affected row for inserts and replacements.
			kind = replication.MutationPut
		} else if sqldriver.ReplicatedConflictProgram(prepared.statement.Insert.OnConflictUpdate) {
			kind = replication.MutationPutConflict
		}
		var tuple replicatedSQLKeyTuple
		tuple.arity = uint8(arity)
		copy(tuple.values[:arity], bound.rowKeys[ordinal])
		return tuple, document, kind, nil
	case sqlast.KindUpdate:
		tuple, ok := replicatedSQLExactConstraint(bound.constraints, arity)
		if !ok || ordinal != 0 {
			return replicatedSQLKeyTuple{}, nil, 0, ErrReplicatedSQLTransactionUnsupported
		}
		if len(statement.int64Delta) != 0 {
			return tuple, statement.int64Delta, replication.MutationJSONInt64Delta, nil
		}
		return tuple, bound.updateDoc, replication.MutationPutPresent, nil
	case sqlast.KindDelete:
		if arity == 1 {
			if len(bound.constraints) != 1 ||
				bound.constraints[0].Kind != distribution.DomainFinite ||
				ordinal >= len(bound.constraints[0].Values) {
				return replicatedSQLKeyTuple{}, nil, 0, ErrReplicatedSQLTransactionUnsupported
			}
			var tuple replicatedSQLKeyTuple
			tuple.arity = 1
			tuple.values[0] = bound.constraints[0].Values[ordinal]
			return tuple, nil, replication.MutationDelete, nil
		}
		tuple, ok := replicatedSQLExactConstraint(bound.constraints, arity)
		if !ok || ordinal != 0 {
			return replicatedSQLKeyTuple{}, nil, 0, ErrReplicatedSQLTransactionUnsupported
		}
		return tuple, nil, replication.MutationDelete, nil
	default:
		return replicatedSQLKeyTuple{}, nil, 0, ErrReplicatedSQLTransactionUnsupported
	}
}

// replicatedSQLGlobalIndexRange selects only the index mutations derived from
// one VALUES row. bindGlobalIndexInserts / bindGlobalIndexInsertDocuments emit
// mutations in non-decreasing rowOrdinal order (omitting rows whose key is
// NULL), so binary search finds the contiguous subrange without allocating.
// UPDATE/DELETE capture appends a single statement-wide vector and therefore
// keeps the full range.
func replicatedSQLGlobalIndexRange(
	statement *replicatedSQLBoundStatement,
	ordinal int,
) (int, int) {
	if statement == nil || statement.bound == nil {
		return 0, 0
	}
	if statement.prepared == nil || statement.bound.kind != sqlast.KindInsert {
		return 0, len(statement.bound.globalIndexes)
	}
	items := statement.bound.globalIndexes
	lo, hi := 0, len(items)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if items[mid].rowOrdinal < ordinal {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	start := lo
	end := start
	for end < len(items) && items[end].rowOrdinal == ordinal {
		end++
	}
	return start, end
}

func sameReplicatedSQLGlobalIndexTarget(
	left, right *boundGlobalIndexMutation,
) bool {
	return left != nil && right != nil &&
		left.metadata.IndexID == right.metadata.IndexID &&
		left.metadata.Incarnation == right.metadata.Incarnation &&
		left.metadata.Relation == right.metadata.Relation &&
		left.distribution == right.distribution &&
		sameWriteTarget(left.target, right.target) &&
		left.routingVersion == right.routingVersion && left.bucketBits == right.bucketBits &&
		left.scope == right.scope
}

func readReplicatedSQLIndexedDocument(
	data *ReplicatedExecutor,
	ctx context.Context,
	route ReplicatedRoute,
	profile ReplicatedTableProfile,
	key []byte,
) ([]byte, error) {
	value, found, err := readReplicatedSQLDocument(data, ctx, route, profile, key)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrReplicatedTransactionConflict
	}
	return value, nil
}

func readReplicatedSQLDocument(
	data *ReplicatedExecutor,
	ctx context.Context,
	route ReplicatedRoute,
	profile ReplicatedTableProfile,
	key []byte,
) ([]byte, bool, error) {
	if data == nil || profile.Relation == 0 ||
		profile.MaxDocumentBytes == 0 {
		return nil, false, ErrReplicatedSQLTransactionUnsupported
	}
	result, err := data.ReadPoint(
		ctx, route, ReplicatedPointRead{
			Relation: profile.Relation, Key: key, MinimumApplied: 1,
			MaxValueBytes: profile.MaxDocumentBytes, Linearizable: true,
		},
	)
	if err != nil {
		return nil, false, err
	}
	if !result.Found {
		return nil, false, nil
	}
	if len(result.Value) == 0 {
		return nil, false, ErrReplicatedRoute
	}
	return result.Value, true, nil
}

func readReplicatedSQLDocumentCommitted(
	data *ReplicatedExecutor,
	ctx context.Context,
	route ReplicatedRoute,
	profile ReplicatedTableProfile,
	key []byte,
) ([]byte, bool, error) {
	if data == nil || profile.Relation == 0 ||
		profile.MaxDocumentBytes == 0 {
		return nil, false, ErrReplicatedSQLTransactionUnsupported
	}
	result, err := data.readCommittedPoint(
		ctx, route, ReplicatedPointRead{
			Relation: profile.Relation, Key: key, MinimumApplied: 1,
			MaxValueBytes: profile.MaxDocumentBytes,
		}, serviceauthz.CapabilityDataRead,
	)
	if err != nil {
		return nil, false, err
	}
	if !result.Found {
		return nil, false, nil
	}
	if len(result.Value) == 0 {
		return nil, false, ErrReplicatedRoute
	}
	return result.Value, true, nil
}

func (snapshot *Snapshot) resolveReplicatedSQLGlobalIndex(
	index *boundGlobalIndexMutation,
) (ReplicatedRoute, ReplicatedTableProfile, error) {
	if snapshot == nil || index == nil || index.metadata.Relation == "" ||
		index.target.Shard == "" || index.bucketBits == 0 {
		return ReplicatedRoute{}, ReplicatedTableProfile{}, ErrReplicatedSQLTransactionUnsupported
	}
	entry, ok := snapshot.replicatedTableAtBytes(byteview.Bytes(index.metadata.Relation))
	if !ok {
		return ReplicatedRoute{}, ReplicatedTableProfile{}, ErrReplicatedSQLWriteUnavailable
	}
	profile, ok := snapshot.replicatedTableProfileAt(entry)
	if !ok || profile.Relation == 0 {
		return ReplicatedRoute{}, ReplicatedTableProfile{}, ErrReplicatedSQLWriteUnavailable
	}
	manifest, ok := snapshot.Manifest(index.distribution)
	if !ok || manifest.Version() != index.routingVersion {
		return ReplicatedRoute{}, ReplicatedTableProfile{}, ErrReplicatedSQLWriteUnavailable
	}
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	route, ok := snapshot.ResolveReplicatedRoute(
		index.distribution, index.target.Shard, replicas[:0],
	)
	if !ok || route.AllocationGeneration != uint64(index.target.AllocationGeneration) ||
		route.Command.OwnershipEpoch != uint64(index.target.OwnershipEpoch) ||
		route.Command.RoutingVersion > uint64(index.routingVersion) ||
		route.Command.SchemaGeneration != profile.SchemaGeneration ||
		route.LogicalSchemaDigest != profile.LogicalSchemaDigest {
		return ReplicatedRoute{}, ReplicatedTableProfile{}, ErrReplicatedSQLWriteUnavailable
	}
	return route, profile, nil
}

type replicatedSQLKeyTuple struct {
	values [distribution.KeyspaceWidth]distribution.Scalar
	arity  uint8
}

func (t *replicatedSQLKeyTuple) slice() []distribution.Scalar {
	return t.values[:t.arity]
}

func replicatedSQLExactPrimaryFilter(filter *sqlast.SelectStmt, primaries []string) bool {
	if filter == nil || filter.Where == nil || filter.With != nil || filter.Set != nil ||
		len(filter.From) != 1 ||
		filter.Having != nil || len(filter.GroupBy) != 0 || len(filter.OrderBy) != 0 ||
		filter.Limit != nil || filter.Offset != nil ||
		len(primaries) < 1 || len(primaries) > distribution.KeyspaceWidth {
		return false
	}
	if len(primaries) == 1 {
		where := filter.Where
		if path, value, ok := sqlast.NullSafeEqualityPathOperand(where); ok {
			where = &sqlast.Expr{Kind: sqlast.ExprCompare, Op: sqlast.OpEq, Path: path, Value: value, Column: -1}
		}
		if where.Kind != sqlast.ExprCompare || where.Op != sqlast.OpEq || where.Negated ||
			where.Agg != sqlast.AggNone || where.Column != -1 || where.Path == nil ||
			where.Path.Source != 0 || where.Path.MergedUsing != 0 || where.RightPath != nil ||
			where.Subquery != nil || len(where.Kids) != 0 {
			return false
		}
		var pointer [replication.MaxIdentityBytes]byte
		encoded := where.Path.AppendPointer(pointer[:0])
		return string(encoded) == primaries[0]
	}
	var seenMask uint8
	leafCount := 0
	var walk func(*sqlast.Expr) bool
	walk = func(expr *sqlast.Expr) bool {
		if expr == nil {
			return false
		}
		if expr.Kind == sqlast.ExprAnd {
			if expr.Negated || len(expr.Kids) == 0 {
				return false
			}
			for _, kid := range expr.Kids {
				if !walk(kid) {
					return false
				}
			}
			return true
		}
		if path, value, ok := sqlast.NullSafeEqualityPathOperand(expr); ok {
			expr = &sqlast.Expr{Kind: sqlast.ExprCompare, Op: sqlast.OpEq, Path: path, Value: value, Column: -1}
		}
		if expr.Kind != sqlast.ExprCompare || expr.Op != sqlast.OpEq || expr.Negated ||
			expr.Agg != sqlast.AggNone || expr.Column != -1 || expr.Path == nil ||
			expr.Path.Source != 0 || expr.Path.MergedUsing != 0 || expr.RightPath != nil ||
			expr.Subquery != nil || len(expr.Kids) != 0 {
			return false
		}
		var pointer [replication.MaxIdentityBytes]byte
		encoded := string(expr.Path.AppendPointer(pointer[:0]))
		idx := slices.Index(primaries, encoded)
		if idx < 0 || seenMask&(uint8(1)<<idx) != 0 {
			return false
		}
		seenMask |= uint8(1) << idx
		leafCount++
		return true
	}
	if !walk(filter.Where) {
		return false
	}
	return leafCount == len(primaries) && seenMask == uint8((1<<len(primaries))-1)
}

// replicatedSQLFinitePrimaryFilter accepts a positive primary-key equality or
// (for single-column PK) IN-membership predicate and no residual SQL operator.
func replicatedSQLFinitePrimaryFilter(filter *sqlast.SelectStmt, primaries []string) bool {
	if len(primaries) > 1 {
		return replicatedSQLExactPrimaryFilter(filter, primaries)
	}
	if len(primaries) != 1 || filter == nil || filter.Where == nil || filter.With != nil || filter.Set != nil ||
		len(filter.From) != 1 || filter.Having != nil || len(filter.GroupBy) != 0 ||
		len(filter.OrderBy) != 0 || filter.Limit != nil || filter.Offset != nil {
		return false
	}
	where := filter.Where
	if path, value, ok := sqlast.NullSafeEqualityPathOperand(where); ok {
		where = &sqlast.Expr{Kind: sqlast.ExprCompare, Op: sqlast.OpEq, Path: path, Value: value, Column: -1}
	}
	if where.Negated || where.Agg != sqlast.AggNone || where.Column != -1 ||
		where.Path == nil || where.Path.Source != 0 || where.Path.MergedUsing != 0 ||
		where.RightPath != nil || where.Subquery != nil || len(where.Kids) != 0 {
		return false
	}
	switch where.Kind {
	case sqlast.ExprCompare:
		if where.Op != sqlast.OpEq {
			return false
		}
	case sqlast.ExprIn:
		if len(where.List) == 0 {
			return false
		}
	default:
		return false
	}
	var pointer [replication.MaxIdentityBytes]byte
	encoded := where.Path.AppendPointer(pointer[:0])
	return string(encoded) == primaries[0]
}

func replicatedSQLExactConstraint(
	constraints distribution.BoundConstraints,
	arity int,
) (replicatedSQLKeyTuple, bool) {
	if arity < 1 || arity > distribution.KeyspaceWidth || len(constraints) != arity {
		return replicatedSQLKeyTuple{}, false
	}
	var tuple replicatedSQLKeyTuple
	tuple.arity = uint8(arity)
	for i := 0; i < arity; i++ {
		if constraints[i].Kind != distribution.DomainFinite || len(constraints[i].Values) != 1 {
			return replicatedSQLKeyTuple{}, false
		}
		tuple.values[i] = constraints[i].Values[0]
	}
	return tuple, true
}

func appendReplicatedSQLTupleKey(
	destination []byte,
	scalars []distribution.Scalar,
) ([]byte, bool) {
	if len(scalars) == 0 {
		return destination, false
	}
	out := destination
	for i := range scalars {
		var ok bool
		out, ok = appendReplicatedSQLScalarKey(out, scalars[i])
		if !ok {
			return destination, false
		}
	}
	return out, true
}

func appendReplicatedSQLScalarKey(
	destination []byte,
	scalar distribution.Scalar,
) ([]byte, bool) {
	switch scalar.Kind() {
	case distribution.KindString:
		value, ok := scalar.StringValue()
		if !ok {
			return destination, false
		}
		return orderedkey.AppendString(destination, byteview.Bytes(value), orderedkey.Ascending)
	case distribution.KindNumber:
		value, ok := scalar.NumberSpelling()
		if !ok {
			return destination, false
		}
		return orderedkey.AppendNumber(destination, byteview.Bytes(value), orderedkey.Ascending)
	default:
		return destination, false
	}
}

var replicatedSQLDocumentWorkspacePool = sync.Pool{
	New: func() any {
		return &GlobalIndexWorkspace{
			entries: make([]vibejson.IndexEntry, 0, 64),
		}
	},
}

func acquireReplicatedSQLDocumentWorkspace() *GlobalIndexWorkspace {
	return replicatedSQLDocumentWorkspacePool.Get().(*GlobalIndexWorkspace)
}

func releaseReplicatedSQLDocumentWorkspace(workspace *GlobalIndexWorkspace) {
	if workspace == nil {
		return
	}
	if cap(workspace.entries) > 1024 {
		workspace.entries = nil
	} else {
		workspace.entries = workspace.entries[:0]
	}
	if cap(workspace.decoded) > 4096 {
		workspace.decoded = nil
	} else {
		workspace.decoded = workspace.decoded[:0]
	}
	replicatedSQLDocumentWorkspacePool.Put(workspace)
}

// replicatedSQLDocumentPrimaryTuple returns the placement scalars of doc's
// primary key, decoded from the one key every engine derives from a document.
func replicatedSQLDocumentPrimaryTuple(document []byte, primaryKeys []string) (replicatedSQLKeyTuple, error) {
	var buf [128]byte
	key, err := appendDistributedPrimaryKey(buf[:0], document, primaryKeys)
	if err != nil {
		return replicatedSQLKeyTuple{}, ErrReplicatedSQLTransactionUnsupported
	}
	var tuple replicatedSQLKeyTuple
	scalars, err := appendPrimaryKeyScalars(tuple.values[:0], key)
	if err != nil {
		return replicatedSQLKeyTuple{}, ErrReplicatedSQLTransactionUnsupported
	}
	tuple.arity = uint8(len(scalars))
	return tuple, nil
}

// checkReplicatedSQLDocumentKey refuses a document whose primary key is not
// key: a write may replace a row, never move it.
func checkReplicatedSQLDocumentKey(document []byte, primaryKeys []string, key []byte) error {
	var buf [128]byte
	derived, err := appendDistributedPrimaryKey(buf[:0], document, primaryKeys)
	if err != nil {
		return ErrReplicatedSQLTransactionUnsupported
	}
	if !bytes.Equal(key, derived) {
		return ErrWriteShardKeyMove
	}
	return nil
}
