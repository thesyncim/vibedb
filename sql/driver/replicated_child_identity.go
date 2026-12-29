//go:build !norepl

package driver

import (
	"strings"

	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
)

// NewReplicatedChildShardStoreIdentity constructs the complete exact identity
// for a schema-free singleton JSON table before its destination root exists.
func NewReplicatedChildShardStoreIdentity(
	local ShardStoreIdentity,
	binding ReplicatedShardStoreBinding,
	userTable, userStorage string,
	primaryKeys []string,
	limits ReplicatedShardStoreLimits,
) (ReplicatedShardStoreIdentity, error) {
	id, err := replstore.NewChildStoreIdentity(
		replstoreValidationHost(),
		toRSShardStoreIdentity(local),
		toRSBinding(binding),
		userTable, userStorage, primaryKeys, toRSLimits(limits),
	)
	if err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	return fromRSIdentity(id), nil
}

// NewReplicatedChildShardStoreBundleIdentity copies only authenticated schema
// from a retained source.
func NewReplicatedChildShardStoreBundleIdentity(
	local ShardStoreIdentity,
	binding ReplicatedShardStoreBinding,
	source ReplicatedShardStoreIdentity,
	storages []string,
) (ReplicatedShardStoreIdentity, error) {
	id, err := replstore.NewChildStoreBundleIdentity(
		replstoreValidationHost(),
		toRSShardStoreIdentity(local),
		toRSBinding(binding),
		toRSIdentity(source),
		storages,
	)
	if err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	return fromRSIdentity(id), nil
}

// NewReplicatedChildApplyIdentity derives the exact hidden apply identity
// without creating files.
func NewReplicatedChildApplyIdentity(
	base ReplicatedShardStoreIdentity,
	storage, captureStorage string,
	options ReplicatedApplyOptions,
) (ReplicatedApplyIdentity, error) {
	if err := validateReplicatedShardStoreIdentity(base); err != nil {
		return ReplicatedApplyIdentity{}, err
	}
	if err := validateReplicatedApplyOptions(base, options); err != nil {
		return ReplicatedApplyIdentity{}, err
	}
	meta := newReplicatedApplyMeta(base, strings.Clone(storage), strings.Clone(captureStorage), options)
	if err := meta.validate(&base); err != nil {
		return ReplicatedApplyIdentity{}, err
	}
	return meta.identity(), nil
}
