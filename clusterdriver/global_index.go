package clusterdriver

import (
	"context"
	stdsqldriver "database/sql/driver"
	"fmt"

	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

var (
	// ErrGlobalIndexUniqueConflict reports two base locators claiming the same
	// key in one globally unique index incarnation.
	ErrGlobalIndexUniqueConflict = replread.ErrGlobalIndexUniqueConflict
	// ErrGlobalIndexFence reports a command whose index ID/incarnation does not
	// match the shard-local relation marker or the replicated relation manifest.
	ErrGlobalIndexFence = replread.ErrGlobalIndexFence
	// ErrGlobalIndexRelation reports a physical relation that is not suitable
	// for raw canonical index keys and compact locator-array documents.
	ErrGlobalIndexRelation = replread.ErrGlobalIndexRelation
	// ErrGlobalIndexLookupTooLarge reports a raw index lookup that crossed its
	// caller-supplied row or locator-byte cap.
	ErrGlobalIndexLookupTooLarge = replread.ErrGlobalIndexLookupTooLarge
)

const globalIndexMarkerKey = replread.GlobalIndexMarkerKey

// ApplyGlobalIndexMutation stages one byte-native global-index entry in the
// active SQL transaction.
func ApplyGlobalIndexMutation(
	s *sqldriver.Session,
	ctx context.Context,
	relation string,
	indexID, incarnation uint64,
	entryKey, value []byte,
	locatorCount uint8,
	unique, remove bool,
) (changed bool, err error) {
	gh, err := sqldriver.BeginGlobalIndexMutation(s, ctx, relation, ErrGlobalIndexRelation)
	if err != nil {
		return false, err
	}
	host := globalIndexWriteHost{gh: gh, relation: relation}
	changed, err = replread.ApplyGlobalIndexMutation(ctx, &host, replread.GlobalIndexMutation{
		Relation:     relation,
		IndexID:      indexID,
		Incarnation:  incarnation,
		EntryKey:     entryKey,
		Value:        value,
		LocatorCount: locatorCount,
		Unique:       unique,
		Remove:       remove,
	})
	if err != nil {
		return false, gh.Fail(err)
	}
	return changed, nil
}

// LookupGlobalIndex reads one complete key from a gateway-maintained global
// index relation at a single durable snapshot.
func LookupGlobalIndex(
	s *sqldriver.Session,
	ctx context.Context,
	relation string,
	indexID, incarnation uint64,
	keyTuple []byte,
	locatorCount uint8,
	unique bool,
	maxRows int,
	maxBytes int64,
	visit func(locator []byte) error,
) error {
	keys := [...][]byte{keyTuple}
	return LookupGlobalIndexKeys(
		s, ctx, relation, indexID, incarnation, keys[:], locatorCount,
		unique, maxRows, maxBytes, visit,
	)
}

func validateGlobalIndexRelationLocked(
	core sqldriver.DriverStoreOps,
	relation string,
	indexID, incarnation uint64,
	keyTuples [][]byte,
	locatorCount uint8,
	unique bool,
	requireReplicated bool,
) (sqldriver.TableHost, bool, error) {
	if core.Closed() {
		return nil, false, stdsqldriver.ErrBadConn
	}
	table, ok := core.LookupTableHost(relation)
	if !ok || table == nil {
		return nil, false, fmt.Errorf("%w: %q", sqldriver.ErrTableNotFound, relation)
	}
	if table.Schema() != nil || (table.MetaOps() != nil && len(table.MetaOps().Indexes()) != 0) {
		return nil, false, fmt.Errorf(
			"%w: relation %q must be schemaless and locally unindexed",
			ErrGlobalIndexRelation, relation,
		)
	}
	var replicatedRelation ReplicatedShardRelationIdentity
	replicated := false
	if identity := sqldriver.DriverCachedReplicatedStore(core); identity != nil && identity.RelationCount >= 2 && relation != "" {
		for ordinal := 1; ordinal < int(identity.RelationCount); ordinal++ {
			candidate := identity.Relations[ordinal]
			if candidate.Table == relation {
				replicatedRelation = relationIdentityFromDriver(candidate)
				replicated = true
				break
			}
		}
	}
	checkLimits := requireReplicated || table.Durable() != nil
	maxKeyBytes := 0
	if checkLimits {
		limits, limitsErr := table.MutationLimits()
		if limitsErr != nil {
			return nil, false, limitsErr
		}
		maxKeyBytes = limits.MaxKeyBytes
	}
	if err := replread.ValidateGlobalIndexRelation(
		relation, indexID, incarnation, keyTuples, locatorCount, unique,
		requireReplicated, relationDescriptorToReplRead(replicatedRelation), replicated,
		maxKeyBytes, checkLimits,
	); err != nil {
		return nil, false, err
	}
	return table, replicated, nil
}

// LookupGlobalIndexKeys reads a strictly ordered, deduplicated finite key set
// from one gateway-maintained global index relation at one durable snapshot.
func LookupGlobalIndexKeys(
	s *sqldriver.Session,
	ctx context.Context,
	relation string,
	indexID, incarnation uint64,
	keyTuples [][]byte,
	locatorCount uint8,
	unique bool,
	maxRows int,
	maxBytes int64,
	visit func(locator []byte) error,
) error {
	if err := replread.ValidateGlobalIndexLookupArgs(relation, indexID, incarnation, keyTuples, locatorCount, maxRows, maxBytes, visit); err != nil {
		return err
	}
	return sqldriver.RunIdleSessionOp(s, ctx, func(db sqldriver.DriverHost, pointRaw *[]byte) error {
		core, ok := sqldriver.AsDriverStoreOps(db)
		if !ok {
			return stdsqldriver.ErrBadConn
		}
		if err := sqldriver.DriverRLockContext(ctx, core); err != nil {
			return err
		}
		table, replicated, vErr := validateGlobalIndexRelationLocked(core, relation, indexID, incarnation, keyTuples, locatorCount, unique, false)
		if vErr != nil {
			core.RUnlock()
			return vErr
		}
		collection := table.Durable()
		if collection == nil {
			core.RUnlock()
			return nil
		}
		snapshot, snapshotErr := collection.Snapshot()
		core.RUnlock()
		if snapshotErr != nil {
			return snapshotErr
		}
		defer snapshot.Close()

		if !replicated {
			if err := replread.VerifyGlobalIndexMarker(snapshot, pointRaw, relation, indexID, incarnation); err != nil {
				return err
			}
		}
		return replread.LookupGlobalIndexSnapshotKeys(
			ctx, sqldriver.ContextCheckpoint, snapshot, pointRaw, keyTuples, locatorCount, unique, maxRows, maxBytes, visit,
		)
	})
}

// LookupGlobalIndexKeys serves the raw byte-native global-index lookup lane
// directly from the borrowed, quorum-fenced RF3 data read cut pinned by this
// session.
func (reader *ReplicatedReadSession) LookupGlobalIndexKeys(
	ctx context.Context,
	relation string,
	indexID, incarnation uint64,
	keyTuples [][]byte,
	locatorCount uint8,
	unique bool,
	maxRows int,
	maxBytes int64,
	visit func(locator []byte) error,
) error {
	if reader == nil || reader.handle == nil || !reader.handle.HasActiveTx() {
		return sqldriver.ErrSessionClosed
	}
	if err := sqldriver.ContextCheckpoint(ctx); err != nil {
		return err
	}
	if err := replread.ValidateGlobalIndexLookupArgs(relation, indexID, incarnation, keyTuples, locatorCount, maxRows, maxBytes, visit); err != nil {
		return err
	}
	core, ok := sqldriver.AsDriverStoreOps(reader.handle.DB())
	if !ok {
		return sqldriver.ErrSessionClosed
	}
	if err := sqldriver.DriverRLockContext(ctx, core); err != nil {
		return err
	}
	_, _, vErr := validateGlobalIndexRelationLocked(core, relation, indexID, incarnation, keyTuples, locatorCount, unique, true)
	core.RUnlock()
	if vErr != nil {
		return vErr
	}
	snapshot := reader.handle.TableSnapshot(relation)
	if snapshot == nil {
		return nil
	}
	pointRaw := reader.handle.Conn().PointRaw()
	err := replread.LookupGlobalIndexSnapshotKeys(
		ctx, sqldriver.ContextCheckpoint, snapshot, &pointRaw, keyTuples, locatorCount, unique, maxRows, maxBytes, visit,
	)
	reader.handle.Conn().SetPointRaw(pointRaw)
	return err
}

func (identity *ReplicatedShardStoreIdentity) globalIndexRelation(table string) (ReplicatedShardRelationIdentity, bool) {
	if identity == nil || identity.RelationCount < 2 || table == "" {
		return ReplicatedShardRelationIdentity{}, false
	}
	for ordinal := 1; ordinal < int(identity.RelationCount); ordinal++ {
		relation := identity.Relations[ordinal]
		if relation.Table == table {
			return relation, true
		}
	}
	return ReplicatedShardRelationIdentity{}, false
}
