package replapply

import (
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store"
)

// RejectLocalUniqueIndexes rejects unique local indexes on replicated stores.
func RejectLocalUniqueIndexes(indexes []store.IndexDefinition, errProfile error) error {
	for i := range indexes {
		if indexes[i].Unique {
			return fmt.Errorf(
				"%w: replicated local unique index %q is not supported",
				errProfile, indexes[i].Name,
			)
		}
	}
	return nil
}

// RelationSchemas constructs the replicatedstate relation descriptors used by
// both cold manifest verification and live apply binding.
func RelationSchemas(
	base StoreIdentity,
	apply ApplyIdentity,
	indexes []store.IndexDefinition,
	errMismatch error,
) ([]replicatedstate.RelationTable, error) {
	logicalManifest := RelationApplyManifestDigest(base)
	result := make([]replicatedstate.RelationTable, int(base.RelationCount))
	for ordinal := range result {
		relation := base.Relations[ordinal]
		spec := replicatedstate.RelationTable{
			Relation: replication.RelationID(relation.Relation),
			Name:     relation.Table,
			Target: replicatedstate.TableTarget{
				Validation: replicatedstate.ValidationDeterministicMutation,
				Limits:     StateTableLimits(relation.Limits),
			},
		}
		switch relation.Kind {
		case RelationJSON:
			spec.Kind, spec.LocalIndexes = replicatedstate.RelationJSON, indexes
			spec.Target.Validation = replicatedstate.ValidationProfile(apply.ValidationProfile)
			spec.Target.ValidationDigest = apply.ValidationDigest
		case RelationGlobalIndex:
			spec.Kind = replicatedstate.RelationGlobalIndex
			spec.Target.ValidationDigest = GlobalIndexValidationDigest(base, relation, logicalManifest)
			spec.GlobalIndex = relation.GlobalIndexProfile()
		default:
			return nil, errMismatch
		}
		result[ordinal] = spec
	}
	return result, nil
}

// SchemaManifestValidated builds the serving manifest after the caller has
// authenticated identity and apply.
func SchemaManifestValidated(
	identity StoreIdentity,
	apply ApplyIdentity,
	indexes []store.IndexDefinition,
	compileLocalIndexDigest func([]store.IndexDefinition) ([sha256.Size]byte, error),
	errs Errors,
) ([32]byte, error) {
	if err := RejectLocalUniqueIndexes(indexes, errs.Profile); err != nil {
		return [32]byte{}, err
	}
	if len(indexes) > 4096 {
		return [32]byte{}, errs.Profile
	}
	digest, err := compileLocalIndexDigest(indexes)
	if err != nil {
		return [32]byte{}, err
	}
	if digest != identity.Relations[0].LocalIndexDigest {
		return [32]byte{}, errs.IdentityMismatch
	}
	relations, err := RelationSchemas(identity, apply, indexes, errs.Mismatch)
	if err != nil {
		return [32]byte{}, err
	}
	return replicatedstate.InitialRelationManifest(identity.RelationSchemaGeneration, relations)
}

// SplitRelationProfiles returns the dense relation slots bound by a split recipe
// for a multi-relation shard store.
func SplitRelationProfiles(identity StoreIdentity, errProfile error) ([]rangesplit.RelationProfile, error) {
	if identity.RelationCount < 2 || len(identity.Relations) != int(identity.RelationCount) {
		return nil, errProfile
	}
	result := make([]rangesplit.RelationProfile, len(identity.Relations))
	for ordinal := range identity.Relations {
		relation := identity.Relations[ordinal]
		profile := rangesplit.RelationProfile{
			Relation: replication.RelationID(relation.Relation),
			Table:    relation.Table,
		}
		switch relation.Kind {
		case RelationJSON:
			profile.Kind = replicatedstate.RelationJSON
		case RelationGlobalIndex:
			profile.Kind = replicatedstate.RelationGlobalIndex
			profile.GlobalIndex = relation.GlobalIndexProfile()
		default:
			return nil, errProfile
		}
		result[ordinal] = profile
	}
	return result, nil
}

// ValidateSplitRelations requires a split recipe to route exactly the dense
// relations of identity.
func ValidateSplitRelations(
	identity StoreIdentity,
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
	profiles, err := SplitRelationProfiles(identity, class)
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

// InitialRelationManifest computes the exact machine-schema digest for an
// unmaterialized singleton JSON relation.
func InitialRelationManifest(
	identity StoreIdentity,
	placement PlacementProfile,
	table string,
	localIndexes []store.IndexDefinition,
) ([sha256.Size]byte, Limits, error) {
	digest, err := replicatedstate.InitialJSONRelationManifest(
		identity.Binding.Authority.SchemaGeneration,
		table,
		StateTableLimits(identity.UserLimits),
		ApplyProfileDigest(identity, placement),
		localIndexes,
	)
	if err != nil {
		return [sha256.Size]byte{}, Limits{}, fmt.Errorf("initial replicated schema: %w", err)
	}
	return digest, identity.UserLimits, nil
}
