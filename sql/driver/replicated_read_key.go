//go:build !norepl

package driver

import (
	"strconv"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (a *ReplicatedApply) readReuseKey(
	relation replication.RelationID,
	primaryPaths [][]byte,
	text string,
	parameterTypes []ParamType,
	manifest [32]byte,
) (replicatedReadReuseKey, error) {
	if a == nil || a.database == nil {
		return replicatedReadReuseKey{}, ErrReplicatedApplyClosed
	}
	if len(text) == 0 || len(text) > replicatedReadReuseMaxSQL {
		return replicatedReadReuseKey{}, ErrReplicatedReadReuseUnsupported
	}
	if len(parameterTypes) > replicatedReadReuseMaxParams {
		return replicatedReadReuseKey{}, ErrReplicatedReadReuseUnsupported
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return replicatedReadReuseKey{}, err
	}
	base := a.database.catalog.ReplicatedShardStore
	if base == nil {
		return replicatedReadReuseKey{}, ErrReplicatedReadReuseUnsupported
	}
	if relation == 0 || a.database.layoutEpoch.Load().identityToken() == nil {
		return replicatedReadReuseKey{}, ErrReplicatedReadReuseUnsupported
	}
	var table *table
	if relation != 0 {
		if int(relation) > len(base.Relations) {
			return replicatedReadReuseKey{}, ErrReplicatedReadReuseUnsupported
		}
		if base.Relations[int(relation)-1].Table != base.UserTable {
			return replicatedReadReuseKey{}, ErrReplicatedReadReuseUnsupported
		}
		table = a.database.tables.get(base.Relations[int(relation)-1].Table)
		if table == nil || table.meta == nil || !primaryPathsMatchTable(primaryPaths, table.meta.PrimaryKey, table.meta.PrimaryKeys) {
			return replicatedReadReuseKey{}, ErrReplicatedReadReuseUnsupported
		}
	}
	if manifest == ([32]byte{}) {
		var err error
		manifest, err = a.machine.RelationManifestDigest()
		if err != nil {
			return replicatedReadReuseKey{}, err
		}
	}
	key := replicatedReadReuseKey{
		sql: text, paramTypes: parameterTypes,
		relation: relation, primaryPathCount: uint8(len(primaryPaths)),
		schemaGeneration: uint64(base.Binding.Authority.SchemaGeneration),
		allocationGen:    uint64(base.Binding.AllocationGeneration),
		layoutToken:      a.database.layoutEpoch.Load().identityToken(),
		manifestDigest:   manifest,
	}
	for i := range primaryPaths {
		key.primaryPaths[i] = byteview.String(primaryPaths[i])
	}
	return key, nil
}

func (a *ReplicatedApply) readReuseDataKey(
	text string, parameterTypes []ParamType, manifest [32]byte,
) (replicatedReadReuseKey, error) {
	if a == nil || a.database == nil {
		return replicatedReadReuseKey{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return replicatedReadReuseKey{}, err
	}
	base := a.database.catalog.ReplicatedShardStore
	if base == nil || a.database.layoutEpoch.Load().identityToken() == nil {
		return replicatedReadReuseKey{}, ErrReplicatedReadReuseUnsupported
	}
	var relation replication.RelationID
	var keyPaths [distribution.KeyspaceWidth]string
	var keyPathCount uint8
	for ordinal := range base.Relations {
		if base.Relations[ordinal].Table == base.UserTable {
			relation = replication.RelationID(ordinal + 1)
			if table := a.database.tables.get(base.UserTable); table != nil && table.meta != nil {
				pks := table.meta.primaryKeyPaths()
				keyPathCount = uint8(len(pks))
				copy(keyPaths[:], pks)
			}
			break
		}
	}
	if relation == 0 || keyPathCount == 0 {
		return replicatedReadReuseKey{}, ErrReplicatedReadReuseUnsupported
	}
	if manifest == ([32]byte{}) {
		var err error
		manifest, err = a.machine.RelationManifestDigest()
		if err != nil {
			return replicatedReadReuseKey{}, err
		}
	}
	return replicatedReadReuseKey{
		sql: text, paramTypes: parameterTypes,
		relation: relation, primaryPaths: keyPaths, primaryPathCount: keyPathCount,
		schemaGeneration: uint64(base.Binding.Authority.SchemaGeneration),
		allocationGen:    uint64(base.Binding.AllocationGeneration),
		layoutToken:      a.database.layoutEpoch.Load().identityToken(),
		manifestDigest:   manifest,
	}, nil
}

// validateReadReuseKey checks the physical relation proved by the
// prepared statement. The first lane admits only the apply claim's primary
// user relation, so a data read can carry an exact relation identity in its
// cache key before preparation.
func (a *ReplicatedApply) validateReadReuseKey(
	key replicatedReadReuseKey, prepared *Prepared,
) error {
	if prepared == nil || prepared.statement == nil || prepared.statement.query == nil ||
		prepared.session == nil || prepared.session.conn == nil {
		return ErrReplicatedReadReuseUnsupported
	}
	connection := prepared.session.conn
	if connection.db != a.database || key.layoutToken == nil {
		return ErrReplicatedReadReuseUnsupported
	}
	if connection.pointRead != nil {
		if connection.pointRead.layout != key.layoutToken {
			return ErrReplicatedReadReuseUnsupported
		}
	} else if connection.tx == nil || connection.tx.layoutEpoch.identityToken() != key.layoutToken {
		return ErrReplicatedReadReuseUnsupported
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return err
	}
	base := a.database.catalog.ReplicatedShardStore
	if base == nil || a.database.layoutEpoch.Load().identityToken() != key.layoutToken ||
		uint64(base.Binding.Authority.SchemaGeneration) != key.schemaGeneration ||
		uint64(base.Binding.AllocationGeneration) != key.allocationGen ||
		key.relation == 0 || int(key.relation) > len(base.Relations) ||
		base.Relations[int(key.relation)-1].Table != base.UserTable ||
		prepared.statement.query.Table() != base.UserTable ||
		!prepared.statement.preparedReadPrimaryKeyMatches(key) {
		return ErrReplicatedReadReuseUnsupported
	}
	// Never relabel an old preparation with a newly published epoch. Both the
	// attached transaction and the currently published layout must match the
	// identity captured before preparation/lookup.
	return nil
}

func (statement *stmt) preparedReadPrimaryKeyMatches(key replicatedReadReuseKey) bool {
	if statement == nil || key.primaryPathCount == 0 {
		return false
	}
	if key.primaryPathCount == 1 {
		return statement.preparedReadPrimaryPath() == key.primaryPaths[0]
	}
	if statement.primaryRange != nil && statement.primaryRange.exactPoint &&
		int(key.primaryPathCount) == len(statement.primaryRange.paths) {
		for i := uint8(0); i < key.primaryPathCount; i++ {
			if statement.primaryRange.paths[i] != key.primaryPaths[i] {
				return false
			}
		}
		return true
	}
	return false
}

func (statement *stmt) preparedReadPrimaryPath() string {
	if statement == nil {
		return ""
	}
	if statement.primaryPoint {
		return statement.pointPath
	}
	if statement.primaryRange != nil {
		return statement.primaryRange.path
	}
	return ""
}

func cutFenceDigest(cut *replicatedstate.DataReadCut) [32]byte {
	if cut == nil {
		return [32]byte{}
	}
	return cut.Fence().RelationManifestDigest
}

func replicatedReadReuseTextBound(text string) bool {
	return len(text) != 0 && len(text) <= replicatedReadReuseMaxSQL
}

func replicatedReadReuseParamTypesBound(types []ParamType) bool {
	if len(types) > replicatedReadReuseMaxParams {
		return false
	}
	for _, typ := range types {
		if typ >= ParamTypeInvalid {
			return false
		}
	}
	return true
}

func replicatedReadPathBound(path *sqlast.PathExpr) bool {
	var scratch [replicatedReadReuseMaxPath]byte
	return len(path.AppendPointer(scratch[:0])) <= len(scratch)
}

func (s *stmt) replicatedReadReuseEligible() bool {
	if s == nil || s.closed || s.parser == nil || s.tree == nil ||
		s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil ||
		s.tree.Explain || s.tree.Analyze || s.query == nil ||
		s.query.RequiresCatalog() || s.query.NumJoins() != 0 ||
		s.views != nil || s.catalogJoin || s.insertSource != nil || s.dependencies != nil ||
		s.mutation != nil || !serializableDirectRelationSelect(
		s.tree.Select, s.query.Table(),
	) {
		return false
	}
	selectTree := s.tree.Select
	if selectTree.Distinct || len(selectTree.GroupBy) != 0 ||
		selectTree.Having != nil || len(selectTree.Windows) != 0 ||
		selectTree.Offset != nil || len(selectTree.From) != 1 {
		return false
	}
	for i := range selectTree.Columns {
		column := &selectTree.Columns[i]
		if column.Path == nil || column.Scalar != nil || column.Window != nil ||
			column.Agg != sqlast.AggNone || len(column.Path.Segments) == 0 ||
			!replicatedReadPathBound(column.Path) {
			return false
		}
	}
	for i := range selectTree.OrderBy {
		term := &selectTree.OrderBy[i]
		if term.Scalar != nil || term.Path == nil || term.Output != 0 ||
			!replicatedReadPathBound(term.Path) {
			return false
		}
	}
	if s.primaryPoint || (s.primaryRange != nil && s.primaryRange.exactPoint) {
		// A point source has at most one row and therefore does not need a
		// literal LIMIT. Parameterized limits remain unsupported below.
	} else if s.primaryRange == nil || !s.primaryRange.coversPredicate {
		return false
	}
	if selectTree.Limit != nil {
		if selectTree.FetchWithTies() || selectTree.Limit.Kind != sqlast.OperandNumber {
			return false
		}
		limit, err := strconv.ParseInt(selectTree.Limit.Text, 10, 64)
		if err != nil || limit < 0 || limit > replicatedReadReuseMaxLimit {
			return false
		}
	} else if !s.primaryPoint && (s.primaryRange == nil || !s.primaryRange.exactPoint) {
		return false
	}
	return true
}
