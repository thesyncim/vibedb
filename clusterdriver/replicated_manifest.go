package clusterdriver

import (
	"crypto/sha256"

	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
)

// ReplicatedRelationManifestDigest returns the portable SQL relation descriptor
// digest. It excludes member-local storage identities, but is not the machine
// schema digest exposed by CapacityQualificationProfile.
func ReplicatedRelationManifestDigest(
	identity ReplicatedShardStoreIdentity,
) ([sha256.Size]byte, error) {
	if err := validateReplicatedShardStoreIdentity(identity); err != nil {
		return [sha256.Size]byte{}, err
	}
	return replicatedRelationApplyManifestDigest(identity), nil
}

// InitialReplicatedRelationSchema describes an unmaterialized singleton JSON
// relation. Zero Limits selects the engine's initial replicated limits.
type InitialReplicatedRelationSchema struct {
	Table        string
	PrimaryKeys  []string
	Columnar     bool
	Limits       ReplicatedShardStoreLimits
	LocalIndexes []store.IndexDefinition
	Schema       *store.Schema
	Triggers     []sqldriver.TriggerInfo
}

// InitialReplicatedRelationManifest computes the exact machine-schema digest
// exposed by a replica created with this binding, placement, and schema.
func InitialReplicatedRelationManifest(
	binding ReplicatedShardStoreBinding,
	placement ReplicatedPlacementProfile,
	schema InitialReplicatedRelationSchema,
) ([sha256.Size]byte, ReplicatedShardStoreLimits, error) {
	identity, err := initialReplicatedSchemaIdentity(binding, placement, schema)
	if err != nil {
		return [sha256.Size]byte{}, ReplicatedShardStoreLimits{}, err
	}
	digest, limits, err := replapply.InitialRelationManifest(toReplStoreIdentity(identity), placement, schema.Table, schema.LocalIndexes)
	if err != nil {
		return [sha256.Size]byte{}, ReplicatedShardStoreLimits{}, err
	}
	return digest, fromReplLimits(limits), nil
}

// InitialReplicatedLogicalSchemaDigest computes the portable SQL schema
// commitment before storage exists.
func InitialReplicatedLogicalSchemaDigest(binding ReplicatedShardStoreBinding,
	placement ReplicatedPlacementProfile, schema InitialReplicatedRelationSchema,
) ([sha256.Size]byte, error) {
	identity, err := initialReplicatedSchemaIdentity(binding, placement, schema)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return replicatedRelationApplyManifestDigest(identity), nil
}

func initialReplicatedSchemaIdentity(binding ReplicatedShardStoreBinding,
	placement ReplicatedPlacementProfile, schema InitialReplicatedRelationSchema,
) (ReplicatedShardStoreIdentity, error) {
	if err := validateReplicatedShardStoreBinding(binding); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	if err := validateReplicatedBundleRelationName(schema.Table); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	limits := schema.Limits
	if limits == (ReplicatedShardStoreLimits{}) {
		limits = ReplicatedShardStoreLimits{
			MaxKeyBytes: replicatedMaxKeyBytes, MaxDocumentBytes: replicatedMaxDocumentBytes,
			MaxBatchDocuments: replicatedMaxDistinctMutations, MaxBatchBytes: replicatedMaxBatchBytes,
		}
	}
	if err := validateReplicatedShardStoreLimits(limits); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	if err := rejectReplicatedLocalUniqueIndexes(schema.LocalIndexes); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	indexes := make([]indexMeta, len(schema.LocalIndexes))
	for i, index := range schema.LocalIndexes {
		meta, err := sqldriver.CompileReplicatedLocalIndex(index)
		if err != nil {
			return ReplicatedShardStoreIdentity{}, err
		}
		indexes[i] = meta
	}
	description := &tableMeta{Schema: sqldriver.SchemaMetaFrom(schema.Schema), Triggers: schema.Triggers, Columnar: schema.Columnar}
	if err := description.validateReplicatedTriggers(); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	identity := ReplicatedShardStoreIdentity{
		Binding: binding, UserTable: schema.Table, UserPrimaryKeys: sqldriver.CloneStringSlice(schema.PrimaryKeys),
		UserLimits: limits, RelationCount: 1, RelationSchemaGeneration: binding.Authority.SchemaGeneration,
		Relations: []ReplicatedShardRelationIdentity{{
			Relation: 1, Kind: ReplicatedShardRelationJSON, Table: schema.Table, Limits: limits,
			LocalIndexDigest: replicatedLocalIndexDigest(indexes),
			SchemaDigest:     description.replicatedDigest(),
			Columnar:         schema.Columnar,
		}},
	}
	if err := validateReplicatedPlacementProfile(placement, identity); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	return identity, nil
}
