package clusterdriver

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

// BindReplicatedShardStore permanently converts one opened, prepared local
// shard root into replicated mode.
func (d *Database) BindReplicatedShardStore(
	binding ReplicatedShardStoreBinding,
	userTable string,
) (ReplicatedShardStoreIdentity, error) {
	return d.bindReplicatedShardStore(binding, userTable, nil)
}

// BindReplicatedShardStoreStorageIdentity is the topology-preparation form of
// BindReplicatedShardStore.
func (d *Database) BindReplicatedShardStoreStorageIdentity(
	binding ReplicatedShardStoreBinding,
	userTable string,
	userStorage string,
) (ReplicatedShardStoreIdentity, error) {
	if err := sqldriver.ValidateStorageIdentity(userStorage); err != nil {
		return ReplicatedShardStoreIdentity{}, fmt.Errorf(
			"%w: user storage identity: %v", ErrReplicatedShardStoreProfile, err,
		)
	}
	return d.bindReplicatedShardStoreCore(binding, userTable, nil, nil, strings.Clone(userStorage), false, nil)
}

// BindReplicatedShardStoreBundle permanently binds one base JSON table and a
// dense list of independently stored global-index relations to one replicated
// shard group.
func (d *Database) BindReplicatedShardStoreBundle(
	binding ReplicatedShardStoreBinding,
	userTable string,
	globalIndexes []ReplicatedGlobalIndexRelation,
) (ReplicatedShardStoreIdentity, error) {
	return d.bindReplicatedShardStoreBundle(binding, userTable, globalIndexes, nil)
}

// BindReplicatedShardStoreBundleIdentity provisions a complete bundle using the
// retained identity of every relation.
func (d *Database) BindReplicatedShardStoreBundleIdentity(
	expected ReplicatedShardStoreIdentity,
	globalIndexes []ReplicatedGlobalIndexRelation,
) (ReplicatedShardStoreIdentity, error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return ReplicatedShardStoreIdentity{}, err
	}
	if !replicatedBundleProvisioningMatches(expected, globalIndexes) {
		return ReplicatedShardStoreIdentity{}, ErrReplicatedShardStoreIdentityMismatch
	}
	expected = ownedReplicatedShardStoreIdentity(expected)
	return d.bindReplicatedShardStoreBundleExact(
		expected.Binding, expected.UserTable, globalIndexes, &expected, nil,
	)
}

func (d *Database) bindReplicatedShardStoreBundle(
	binding ReplicatedShardStoreBinding,
	userTable string,
	globalIndexes []ReplicatedGlobalIndexRelation,
	persist func(*database) (bool, error),
) (ReplicatedShardStoreIdentity, error) {
	return d.bindReplicatedShardStoreCore(binding, userTable, globalIndexes, nil, "", true, persist)
}

func (d *Database) bindReplicatedShardStoreBundleExact(
	binding ReplicatedShardStoreBinding,
	userTable string,
	globalIndexes []ReplicatedGlobalIndexRelation,
	expected *ReplicatedShardStoreIdentity,
	persist func(*database) (bool, error),
) (ReplicatedShardStoreIdentity, error) {
	return d.bindReplicatedShardStoreCore(binding, userTable, globalIndexes, expected, "", true, persist)
}

func (d *Database) bindReplicatedShardStoreCore(
	binding ReplicatedShardStoreBinding,
	userTable string,
	globalIndexes []ReplicatedGlobalIndexRelation,
	expected *ReplicatedShardStoreIdentity,
	reservedUserStorage string,
	isBundle bool,
	persist func(*database) (bool, error),
) (ReplicatedShardStoreIdentity, error) {
	if d.ConnectorHost() == nil {
		return ReplicatedShardStoreIdentity{}, sqldriver.ErrDatabaseClosed
	}
	adapter := &bindHostAdapter{
		d:       d,
		persist: persist,
		origs:   make(map[string]sqldriver.TableHost, len(globalIndexes)+1),
	}
	var exp *replstore.StoreIdentity
	if expected != nil {
		v := toRSIdentity(*expected)
		exp = &v
	}
	id, err := replstore.BindCore(
		adapter, toRSBinding(binding), userTable, toRSGlobals(globalIndexes),
		exp, reservedUserStorage, isBundle, persist != nil,
	)
	if err != nil {
		if errors.Is(err, ErrShardStoreUnbound) || errors.Is(err, ErrReplicatedShardStoreIdentityMismatch) {
			if adapter.core != nil && catalogGetShardStore(adapter.core.Catalog()) == nil && errors.Is(err, ErrShardStoreUnbound) {
				bindLabel := "replicated"
				if isBundle {
					bindLabel = "replicated bundle"
				}
				return ReplicatedShardStoreIdentity{}, &ShardStoreError{
					Op: "bind " + bindLabel, Path: adapter.core.Path(), Err: ErrShardStoreUnbound,
				}
			}
			if adapter.core != nil && errors.Is(err, ErrReplicatedShardStoreIdentityMismatch) {
				if local := catalogGetShardStore(adapter.core.Catalog()); local != nil &&
					(string(local.Distribution) != binding.Distribution ||
						string(local.Shard) != binding.Shard ||
						uint64(local.AllocationGeneration) != binding.AllocationGeneration) {
					bindLabel := "replicated"
					if isBundle {
						bindLabel = "replicated bundle"
					}
					return ReplicatedShardStoreIdentity{}, &ShardStoreError{
						Op: "bind " + bindLabel, Path: adapter.core.Path(),
						Expected: ShardStoreBinding{
							Distribution:         replstore.DistributionName(binding.Distribution),
							Shard:                replstore.ShardID(binding.Shard),
							AllocationGeneration: replstore.ShardAllocationGeneration(binding.AllocationGeneration),
						},
						Actual: *local, Err: ErrReplicatedShardStoreIdentityMismatch,
					}
				}
			}
		}
		if id.IsZero() {
			return ReplicatedShardStoreIdentity{}, err
		}
		return fromRSIdentity(id), err
	}
	return fromRSIdentity(id), nil
}

func validateReservedReplicatedBundleLocked(
	d sqldriver.DriverStoreOps,
	expected ReplicatedShardStoreIdentity,
	sidecars ReplicatedShardStoreSidecarProfile,
	logID [16]byte,
) error {
	userTable, _ := d.LookupTableHost(expected.UserTable)
	if expected.LogID != logID || expected.Sidecars != sidecars ||
		userTable == nil || userTable.MetaOps() == nil ||
		!slices.Equal(expected.UserPrimaryKeys, userTable.MetaOps().PrimaryKeyPaths()) {
		return ErrReplicatedShardStoreIdentityMismatch
	}
	for i, relation := range expected.Relations {
		t, _ := d.LookupTableHost(relation.Table)
		sealedOptions := t.DurableOptions()
		sealedOptions.SealedRecoveryJournalBytes = sidecars.UserRecoveryJournalBytes
		sealedOptions.PortableSealedCapacity = true
		sealedOptions.MaxBatchDocuments = replicatedMaxDistinctMutations
		sealedOptions.MaxBatchBytes = replicatedMaxBatchBytes
		normalized, err := durable.NormalizeOptions(sealedOptions)
		if err != nil {
			return fmt.Errorf("%w: relation options: %v", ErrReplicatedShardStoreProfile, err)
		}
		limits := ReplicatedShardStoreLimits{
			MaxKeyBytes: normalized.MaxKeyBytes, MaxDocumentBytes: normalized.MaxDocumentBytes,
			MaxBatchDocuments: normalized.MaxBatchDocuments, MaxBatchBytes: normalized.MaxBatchBytes,
		}
		profile := t.Meta()
		profileOps := t.MetaOps()
		for _, n := range profile.CheckNames {
			if strings.HasPrefix(n, sqldriver.ReplicatedTriggerPrefix) {
				profile = profileOps.Clone()
				profileOps = sqldriver.AsTableMetaOps(profile)
				if err := profileOps.BindReplicatedTriggers(); err != nil {
					return err
				}
				break
			}
		}
		if relation.Limits != limits || relation.SchemaDigest != profileOps.ReplicatedDigest() ||
			relation.Columnar != t.Meta().Columnar ||
			i == 0 && relation.LocalIndexDigest != replicatedLocalIndexDigest(t.Meta().Indexes) {
			return ErrReplicatedShardStoreIdentityMismatch
		}
		for prior := 0; prior < i; prior++ {
			if expected.Relations[prior].Storage == relation.Storage {
				return fmt.Errorf("%w: duplicate reserved relation storage", ErrReplicatedShardStoreIdentityMismatch)
			}
		}
		path := filepath.Join(d.DataDir(), relation.Storage+".vjc")
		if d.StoragePathInUseLocked(path) {
			return fmt.Errorf("%w: reserved relation storage is in use", ErrReplicatedShardStoreIdentityMismatch)
		}
		for _, candidate := range [...]string{path, durable.RecoveryJournalPath(path)} {
			if _, err := os.Lstat(candidate); err == nil || !os.IsNotExist(err) {
				return errors.Join(ErrReplicatedShardStoreIdentityMismatch, err)
			}
		}
	}
	return nil
}

func replicatedBundleProvisioningMatches(
	identity ReplicatedShardStoreIdentity,
	globalIndexes []ReplicatedGlobalIndexRelation,
) bool {
	return replstore.BundleProvisioningMatches(toRSIdentity(identity), toRSGlobals(globalIndexes))
}

func (d *Database) bindReplicatedShardStore(
	binding ReplicatedShardStoreBinding,
	userTable string,
	persist func(*database) (bool, error),
) (ReplicatedShardStoreIdentity, error) {
	return d.bindReplicatedShardStoreCore(binding, userTable, nil, nil, "", false, persist)
}

func validateReplicatedTableCatalogProfile(name string, t sqldriver.TableHost) error {
	if t == nil || t.Meta() == nil || !replicatedSchemaMatches(t) ||
		t.Meta().Storage == "" {
		return fmt.Errorf(
			"%w: table %q catalog metadata must match its schema and have an explicit storage identity",
			ErrReplicatedShardStoreProfile, name,
		)
	}
	if err := t.MetaOps().ValidateReplicatedTriggers(); err != nil {
		return err
	}
	if err := validateReplicatedPrimaryKeyPointers(t.MetaOps().PrimaryKeyPaths()); err != nil {
		return fmt.Errorf(
			"%w: table %q has an invalid primary key", ErrReplicatedShardStoreProfile, name,
		)
	}
	normalized, err := durable.NormalizeOptions(t.DurableOptions())
	if err != nil {
		return fmt.Errorf("%w: table %q options: %v", ErrReplicatedShardStoreProfile, name, err)
	}
	limits := ReplicatedShardStoreLimits{
		MaxKeyBytes: normalized.MaxKeyBytes, MaxDocumentBytes: normalized.MaxDocumentBytes,
		MaxBatchDocuments: normalized.MaxBatchDocuments, MaxBatchBytes: normalized.MaxBatchBytes,
	}
	if err := validateReplicatedShardStoreLimits(limits); err != nil {
		return fmt.Errorf("%w: table %q limits: %v", ErrReplicatedShardStoreProfile, name, err)
	}
	return nil
}
