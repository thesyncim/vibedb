//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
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
	base := a.database.cachedReplicatedShardStore()
	if base == nil {
		if a.database.catalog.hasReplicatedShardStore() {
			return replicatedReadReuseKey{}, ErrReplicatedApplyMismatch
		}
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
	base := a.database.cachedReplicatedShardStore()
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
	if connection.pointExecution() != nil {
		if connection.pointExecution().layout != key.layoutToken {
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
	base := a.database.cachedReplicatedShardStore()
	if base == nil || a.database.layoutEpoch.Load().identityToken() != key.layoutToken ||
		uint64(base.Binding.Authority.SchemaGeneration) != key.schemaGeneration ||
		uint64(base.Binding.AllocationGeneration) != key.allocationGen ||
		key.relation == 0 || int(key.relation) > len(base.Relations) ||
		base.Relations[int(key.relation)-1].Table != base.UserTable ||
		prepared.statement.query.Table() != base.UserTable ||
		!prepared.statement.preparedReadPrimaryKeyPathsMatch(key.primaryPaths[:key.primaryPathCount]) {
		return ErrReplicatedReadReuseUnsupported
	}
	// Never relabel an old preparation with a newly published epoch. Both the
	// attached transaction and the currently published layout must match the
	// identity captured before preparation/lookup.
	return nil
}

func cutFenceDigest(cut *replicatedstate.DataReadCut) [32]byte {
	if cut == nil {
		return [32]byte{}
	}
	return cut.Fence().RelationManifestDigest
}
