package replstore

import (
	"fmt"
	"slices"
	"strings"
)

// NewChildStoreIdentity constructs the exact identity for a schema-free singleton
// JSON table before its destination root exists.
func NewChildStoreIdentity(
	h ValidationHost,
	local ShardStoreIdentity,
	binding StoreBinding,
	userTable, userStorage string,
	primaryKeys []string,
	limits StoreLimits,
) (StoreIdentity, error) {
	if err := h.ValidateShardStoreIdentity(local); err != nil {
		return StoreIdentity{}, err
	}
	if err := ValidateBinding(binding); err != nil {
		return StoreIdentity{}, err
	}
	if string(local.Distribution) != binding.Distribution || string(local.Shard) != binding.Shard ||
		uint64(local.AllocationGeneration) != binding.AllocationGeneration ||
		ValidateUserTableName(h, userTable) != nil || h.ValidateStorageIdentity(userStorage) != nil ||
		ValidateStoreLimits(h, limits) != nil {
		return StoreIdentity{}, h.Errors.StoreProfile
	}
	sidecars := h.CanonicalSidecars()
	identity := StoreIdentity{
		Format: ReplicatedShardStoreFormat, Binding: OwnedBinding(binding),
		LogID: local.LogID, UserTable: strings.Clone(userTable),
		UserStorage: strings.Clone(userStorage), UserPrimaryKeys: cloneStrings(primaryKeys),
		UserLimits: limits, Sidecars: sidecars, RelationCount: 1,
		RelationSchemaGeneration: binding.Authority.SchemaGeneration,
		Relations:                make([]RelationIdentity, 1),
	}
	identity.Relations[0] = RelationIdentity{
		Relation: 1, Kind: RelationJSON,
		Table: identity.UserTable, Storage: identity.UserStorage, Limits: identity.UserLimits,
		LocalIndexDigest: LocalIndexDigest(nil),
	}
	identity.RelationManifestDigest = RelationManifestDigest(identity)
	if err := ValidateStoreIdentity(h, identity); err != nil {
		return StoreIdentity{}, fmt.Errorf("%w: %v", h.Errors.StoreProfile, err)
	}
	return identity, nil
}

// NewChildStoreBundleIdentity copies only authenticated schema from a retained
// source, replacing every physical storage name with allocator-issued values.
func NewChildStoreBundleIdentity(
	h ValidationHost,
	local ShardStoreIdentity,
	binding StoreBinding,
	source StoreIdentity,
	storages []string,
) (StoreIdentity, error) {
	if err := ValidateStoreIdentity(h, source); err != nil {
		return StoreIdentity{}, err
	}
	if len(storages) != int(source.RelationCount) || binding.Authority.SchemaGeneration != source.RelationSchemaGeneration ||
		binding.ClusterID != source.Binding.ClusterID || binding.ClusterIncarnation != source.Binding.ClusterIncarnation ||
		binding.TopologyRecoveryEpoch != source.Binding.TopologyRecoveryEpoch || binding.Distribution != source.Binding.Distribution {
		return StoreIdentity{}, h.Errors.StoreProfile
	}
	identity, err := NewChildStoreIdentity(h, local, binding, source.UserTable, storages[0], source.UserPrimaryKeys, source.UserLimits)
	if err != nil {
		return StoreIdentity{}, err
	}
	identity.Relations = slices.Clone(source.Relations)
	identity.RelationCount = source.RelationCount
	for i := range identity.Relations {
		if h.ValidateStorageIdentity(storages[i]) != nil {
			return StoreIdentity{}, h.Errors.StoreProfile
		}
		for j := 0; j < i; j++ {
			if storages[i] == storages[j] {
				return StoreIdentity{}, h.Errors.StoreProfile
			}
		}
		identity.Relations[i].Storage = strings.Clone(storages[i])
		identity.Relations[i].Table = strings.Clone(identity.Relations[i].Table)
	}
	identity.RelationManifestDigest = RelationManifestDigest(identity)
	if err := ValidateStoreIdentity(h, identity); err != nil {
		return StoreIdentity{}, err
	}
	return identity, nil
}
