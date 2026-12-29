package replstore

import (
	"fmt"
	"strings"
)

// IdentityForTable derives the canonical StoreIdentity for a single base table.
func IdentityForTable(
	h ValidationHost,
	binding StoreBinding,
	logID [16]byte,
	name string,
	t TableValidationView,
	sidecars SidecarProfile,
	requireEmpty bool,
) (StoreIdentity, error) {
	if !t.Exists || !t.CollectionPresent ||
		!t.SchemaMatches || t.CollectionHasSchema != t.HasSchema ||
		!CollectionIndexFamiliesMatch(t.Indexes, t.CollectionHasIndexes, t.CollectionHasTinIndexes, h.IndexMethodTin) ||
		!t.CollectionSyncDurability || !t.CollectionSupportsUpdate ||
		t.CollectionSealedJournal != sidecars.UserRecoveryJournalBytes ||
		!t.Materialized || t.Storage == "" {
		return StoreIdentity{}, fmt.Errorf(
			"%w: table %q must be materialized, schema-matched, synchronously indexed, and exactly sealed",
			h.Errors.StoreProfile, name,
		)
	}
	if requireEmpty && t.CollectionLen != 0 {
		return StoreIdentity{}, fmt.Errorf(
			"%w: table %q must be empty at bind", h.Errors.StoreProfile, name,
		)
	}
	limits := StoreLimits{
		MaxKeyBytes:       t.CollectionMaxKeyBytes,
		MaxDocumentBytes:  t.CollectionMaxDocBytes,
		MaxBatchDocuments: t.CollectionMaxBatchDocs,
		MaxBatchBytes:     t.CollectionMaxBatchBytes,
	}
	identity := StoreIdentity{
		Format:                   ReplicatedShardStoreFormat,
		Binding:                  binding,
		LogID:                    logID,
		UserTable:                strings.Clone(name),
		UserStorage:              strings.Clone(t.Storage),
		UserPrimaryKeys:          cloneStrings(t.PrimaryKeyPaths),
		UserLimits:               limits,
		Sidecars:                 sidecars,
		RelationCount:            1,
		RelationSchemaGeneration: binding.Authority.SchemaGeneration,
		Relations:                make([]RelationIdentity, 1),
	}
	identity.Relations[0] = RelationIdentity{
		Relation: 1, Kind: RelationJSON,
		Table: identity.UserTable, Storage: identity.UserStorage, Limits: identity.UserLimits,
		LocalIndexDigest: LocalIndexDigest(t.Indexes),
		SchemaDigest:     SchemaDigest(t.Schema),
		Columnar:         t.Columnar,
	}
	// Note: callers with triggers override SchemaDigest before calling ValidateStoreIdentity
	// via IdentityForTableWithSchemaDigest when needed.
	identity.RelationManifestDigest = RelationManifestDigest(identity)
	if err := ValidateStoreIdentity(h, identity); err != nil {
		return StoreIdentity{}, fmt.Errorf("%w: %v", h.Errors.StoreProfile, err)
	}
	return identity, nil
}

// IdentityForTableWithDigest matches IdentityForTable while accepting a
// precomputed relation schema digest (including any table triggers).
func IdentityForTableWithDigest(
	h ValidationHost,
	binding StoreBinding,
	logID [16]byte,
	name string,
	t TableValidationView,
	schemaDigest [32]byte,
	sidecars SidecarProfile,
	requireEmpty bool,
) (StoreIdentity, error) {
	if !t.Exists || !t.CollectionPresent ||
		!t.SchemaMatches || t.CollectionHasSchema != t.HasSchema ||
		!CollectionIndexFamiliesMatch(t.Indexes, t.CollectionHasIndexes, t.CollectionHasTinIndexes, h.IndexMethodTin) ||
		!t.CollectionSyncDurability || !t.CollectionSupportsUpdate ||
		t.CollectionSealedJournal != sidecars.UserRecoveryJournalBytes ||
		!t.Materialized || t.Storage == "" {
		return StoreIdentity{}, fmt.Errorf(
			"%w: table %q must be materialized, schema-matched, synchronously indexed, and exactly sealed",
			h.Errors.StoreProfile, name,
		)
	}
	if requireEmpty && t.CollectionLen != 0 {
		return StoreIdentity{}, fmt.Errorf(
			"%w: table %q must be empty at bind", h.Errors.StoreProfile, name,
		)
	}
	limits := StoreLimits{
		MaxKeyBytes:       t.CollectionMaxKeyBytes,
		MaxDocumentBytes:  t.CollectionMaxDocBytes,
		MaxBatchDocuments: t.CollectionMaxBatchDocs,
		MaxBatchBytes:     t.CollectionMaxBatchBytes,
	}
	identity := StoreIdentity{
		Format:                   ReplicatedShardStoreFormat,
		Binding:                  binding,
		LogID:                    logID,
		UserTable:                strings.Clone(name),
		UserStorage:              strings.Clone(t.Storage),
		UserPrimaryKeys:          cloneStrings(t.PrimaryKeyPaths),
		UserLimits:               limits,
		Sidecars:                 sidecars,
		RelationCount:            1,
		RelationSchemaGeneration: binding.Authority.SchemaGeneration,
		Relations:                make([]RelationIdentity, 1),
	}
	identity.Relations[0] = RelationIdentity{
		Relation: 1, Kind: RelationJSON,
		Table: identity.UserTable, Storage: identity.UserStorage, Limits: identity.UserLimits,
		LocalIndexDigest: LocalIndexDigest(t.Indexes),
		SchemaDigest:     schemaDigest,
		Columnar:         t.Columnar,
	}
	identity.RelationManifestDigest = RelationManifestDigest(identity)
	if err := ValidateStoreIdentity(h, identity); err != nil {
		return StoreIdentity{}, fmt.Errorf("%w: %v", h.Errors.StoreProfile, err)
	}
	return identity, nil
}
