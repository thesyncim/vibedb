//go:build !norepl

package driver

import (
	"crypto/sha256"

	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store"
)

func rejectReplicatedLocalUniqueIndexes(indexes []store.IndexDefinition) error {
	return replapply.RejectLocalUniqueIndexes(indexes, ErrReplicatedShardStoreProfile)
}

// ReplicatedSchemaManifest computes the exact serving-machine schema for a
// retained SQL identity and explicit local indexes without opening storage.
func ReplicatedSchemaManifest(identity ReplicatedShardStoreIdentity, placement ReplicatedPlacementProfile,
	indexes []store.IndexDefinition,
) ([32]byte, error) {
	if err := validateReplicatedShardStoreIdentity(identity); err != nil {
		return [32]byte{}, err
	}
	if err := validateReplicatedPlacementProfile(placement, identity); err != nil {
		return [32]byte{}, err
	}
	apply := ReplicatedApplyIdentity{
		ValidationProfile: uint8(replicatedstate.ValidationDeterministicMutation),
		ValidationDigest:  replicatedApplyProfileDigest(identity, placement),
		Placement:         placement,
	}
	return replicatedSchemaManifestValidated(identity, apply, indexes)
}

func replicatedSchemaManifestValidated(identity ReplicatedShardStoreIdentity,
	apply ReplicatedApplyIdentity, indexes []store.IndexDefinition,
) ([32]byte, error) {
	return replapply.SchemaManifestValidated(
		toReplStoreIdentity(identity),
		toReplApplyIdentity(apply),
		indexes,
		func(defs []store.IndexDefinition) ([sha256.Size]byte, error) {
			meta := make([]indexMeta, len(defs))
			for i, index := range defs {
				compiled, err := compileReplicatedLocalIndex(index)
				if err != nil {
					return [sha256.Size]byte{}, err
				}
				meta[i] = compiled
			}
			return replicatedLocalIndexDigest(meta), nil
		},
		replApplyErrors(),
	)
}

func replicatedRelationSchemas(base ReplicatedShardStoreIdentity, apply ReplicatedApplyIdentity,
	indexes []store.IndexDefinition,
) ([]replicatedstate.RelationTable, error) {
	return replapply.RelationSchemas(toReplStoreIdentity(base), toReplApplyIdentity(apply), indexes, ErrReplicatedApplyMismatch)
}

func (r ReplicatedShardRelationIdentity) globalIndexProfile() replicatedstate.GlobalIndexProfile {
	return toReplRelation(r).GlobalIndexProfile()
}

// ReplicatedSplitRelationProfiles returns the dense relation slots a split
// recipe binds for a multi-relation shard store, in relation order.
func ReplicatedSplitRelationProfiles(
	identity ReplicatedShardStoreIdentity,
) ([]rangesplit.RelationProfile, error) {
	if err := validateReplicatedShardStoreIdentity(identity); err != nil {
		return nil, err
	}
	return replapply.SplitRelationProfiles(toReplStoreIdentity(identity), ErrReplicatedShardStoreProfile)
}

func validateReplicatedSplitRelations(
	identity ReplicatedShardStoreIdentity,
	partitioner *rangesplit.Partitioner,
	class error,
) error {
	return replapply.ValidateSplitRelations(toReplStoreIdentity(identity), partitioner, class)
}
