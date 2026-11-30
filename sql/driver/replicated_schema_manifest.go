package driver

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store"
)

func rejectReplicatedLocalUniqueIndexes(indexes []store.IndexDefinition) error {
	for i := range indexes {
		if indexes[i].Unique {
			return fmt.Errorf(
				"%w: replicated local unique index %q is not supported",
				ErrReplicatedShardStoreProfile, indexes[i].Name,
			)
		}
	}
	return nil
}

// ReplicatedSchemaManifest computes the exact serving-machine schema for a
// retained SQL identity and explicit local indexes without opening storage.
// Local index definitions must match the authenticated SQL manifest. The result
// is distinct from the replica-local SQL digest and changes with placement.
func ReplicatedSchemaManifest(identity ReplicatedShardStoreIdentity, placement ReplicatedPlacementProfile,
	indexes []store.IndexDefinition,
) ([32]byte, error) {
	if err := validateReplicatedShardStoreIdentity(identity); err != nil {
		return [32]byte{}, err
	}
	if err := validateReplicatedPlacementProfile(placement, identity); err != nil {
		return [32]byte{}, err
	}
	apply := ReplicatedApplyIdentity{ValidationProfile: uint8(replicatedstate.ValidationDeterministicMutation),
		ValidationDigest: replicatedApplyProfileDigest(identity, placement), Placement: placement}
	return replicatedSchemaManifestValidated(identity, apply, indexes)
}

// replicatedSchemaManifestValidated builds the serving manifest after the
// caller has authenticated the shard-store identity and apply profile. It is
// intentionally private: callers must prove that identity and apply refer to
// the same live catalog state before using this bounded construction path.
func replicatedSchemaManifestValidated(identity ReplicatedShardStoreIdentity,
	apply ReplicatedApplyIdentity, indexes []store.IndexDefinition,
) ([32]byte, error) {
	if err := rejectReplicatedLocalUniqueIndexes(indexes); err != nil {
		return [32]byte{}, err
	}
	if len(indexes) > 4096 {
		return [32]byte{}, ErrReplicatedShardStoreProfile
	}
	meta := make([]indexMeta, len(indexes))
	for i, index := range indexes {
		compiled, err := compileReplicatedLocalIndex(index)
		if err != nil {
			return [32]byte{}, err
		}
		meta[i] = compiled
	}
	if replicatedLocalIndexDigest(meta) != identity.Relations[0].LocalIndexDigest {
		return [32]byte{}, ErrReplicatedShardStoreIdentityMismatch
	}
	relations, err := replicatedRelationSchemas(identity, apply, indexes)
	if err != nil {
		return [32]byte{}, err
	}
	return replicatedstate.InitialRelationManifest(identity.RelationSchemaGeneration, relations)
}

// Both cold manifest verification and live apply use these exact descriptors.
// Live collection handles and validators are attached only by replicatedApplyRelations.
func replicatedRelationSchemas(base ReplicatedShardStoreIdentity, apply ReplicatedApplyIdentity,
	indexes []store.IndexDefinition,
) ([]replicatedstate.RelationCollection, error) {
	logicalManifest := replicatedRelationApplyManifestDigest(base)
	result := make([]replicatedstate.RelationCollection, int(base.RelationCount))
	for ordinal := range result {
		relation := base.Relations[ordinal]
		spec := replicatedstate.RelationCollection{
			Relation: replication.RelationID(relation.Relation), Name: relation.Table,
			Target: replicatedstate.CollectionTarget{Validation: replicatedstate.ValidationDeterministicMutation,
				Limits: replicatedStateCollectionLimits(relation.Limits)},
		}
		switch relation.Kind {
		case ReplicatedShardRelationJSON:
			spec.Kind, spec.LocalIndexes = replicatedstate.RelationJSON, indexes
			spec.Target.Validation = replicatedstate.ValidationProfile(apply.ValidationProfile)
			spec.Target.ValidationDigest = apply.ValidationDigest
		case ReplicatedShardRelationGlobalIndex:
			spec.Kind = replicatedstate.RelationGlobalIndex
			spec.Target.ValidationDigest = replicatedGlobalIndexValidationDigest(base, relation, logicalManifest)
			spec.GlobalIndex = relation.globalIndexProfile()
		default:
			return nil, ErrReplicatedApplyMismatch
		}
		result[ordinal] = spec
	}
	return result, nil
}

// globalIndexProfile is the exact stored-key contract of one global-index
// relation. Apply validation, split routing, and child activation all compare
// this one value, so it has a single construction.
func (r ReplicatedShardRelationIdentity) globalIndexProfile() replicatedstate.GlobalIndexProfile {
	return replicatedstate.GlobalIndexProfile{
		IndexID: r.IndexID, Incarnation: r.Incarnation, LocatorCount: r.LocatorCount,
		Unique: r.Unique, KeyEncoding: replicatedstate.GlobalIndexKeyEncoding(r.KeyEncoding),
		KeyArity: r.KeyArity, TupleVersion: r.TupleVersion, MapperVersion: r.MapperVersion,
		BucketBits: r.BucketBits,
	}
}

// ReplicatedSplitRelationProfiles returns the dense relation slots a split
// recipe binds for a multi-relation shard store, in relation order. Relation 1
// is the base JSON table; every later slot is one global-index relation routed
// by its own stored key. A singleton store has no bundle recipe and is refused.
func ReplicatedSplitRelationProfiles(
	identity ReplicatedShardStoreIdentity,
) ([]rangesplit.RelationProfile, error) {
	if err := validateReplicatedShardStoreIdentity(identity); err != nil {
		return nil, err
	}
	if identity.RelationCount < 2 || len(identity.Relations) != int(identity.RelationCount) {
		return nil, ErrReplicatedShardStoreProfile
	}
	result := make([]rangesplit.RelationProfile, len(identity.Relations))
	for ordinal := range identity.Relations {
		relation := identity.Relations[ordinal]
		profile := rangesplit.RelationProfile{
			Relation: replication.RelationID(relation.Relation), Collection: relation.Table,
		}
		switch relation.Kind {
		case ReplicatedShardRelationJSON:
			profile.Kind = replicatedstate.RelationJSON
		case ReplicatedShardRelationGlobalIndex:
			profile.Kind = replicatedstate.RelationGlobalIndex
			profile.GlobalIndex = relation.globalIndexProfile()
		default:
			return nil, ErrReplicatedShardStoreProfile
		}
		result[ordinal] = profile
	}
	return result, nil
}

// validateReplicatedSplitRelations requires a split recipe to route exactly
// the dense relations of identity. Capture, artifacts, tail translation, and
// pruning all follow the recipe's relation set, so a recipe that covers fewer
// relations than the store owns would move base rows without their index rows.
// The refusal is classified by the caller's error.
func validateReplicatedSplitRelations(
	identity ReplicatedShardStoreIdentity,
	partitioner *rangesplit.Partitioner,
	class error,
) error {
	if partitioner == nil || partitioner.RelationCount() != int(identity.RelationCount) {
		return fmt.Errorf(
			"%w: split recipe routes %d of %d relations",
			class, partitioner.RelationCount(), identity.RelationCount,
		)
	}
	if identity.RelationCount == 1 {
		return nil
	}
	profiles, err := ReplicatedSplitRelationProfiles(identity)
	if err != nil {
		return errors.Join(class, err)
	}
	for ordinal := range profiles {
		bound, ok := partitioner.Relation(profiles[ordinal].Relation)
		if !ok || bound != profiles[ordinal] {
			return fmt.Errorf("%w: split recipe relation %d", class, ordinal+1)
		}
	}
	return nil
}
