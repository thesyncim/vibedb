package clusterdriver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func validateReplicatedCatalog(catalog catalogFile) error {
	return replstore.ValidateCatalog(replstoreValidationHost(), replstoreCatalogFileView(catalog), func(name string) [32]byte {
		if meta := catalog.Tables.get(name); meta != nil {
			return meta.replicatedDigest()
		}
		return [32]byte{}
	})
}

func (d *database) validateReplicatedCatalog() error {
	return replstore.ValidateOpenedCatalog(replstoreValidationHost(), replstoreOpenedDBView(d), func(name string) [32]byte {
		if tbl := d.tables.get(name); tbl != nil && tbl.meta != nil {
			return tbl.meta.replicatedDigest()
		}
		return [32]byte{}
	})
}

func (t *table) openedReplicatedRelationMatches(
	relation ReplicatedShardRelationIdentity,
	sidecars ReplicatedShardStoreSidecarProfile,
) bool {
	var schemaDigest [32]byte
	if t != nil && t.meta != nil {
		schemaDigest = t.meta.replicatedDigest()
	}
	return replstore.OpenedRelationMatches(
		toRSTableValidationView(t), schemaDigest, toRSRelation(relation), toRSSidecars(sidecars), sqldriver.IndexMethodTin,
	)
}

func validateReplicatedShardStoreBinding(b ReplicatedShardStoreBinding) error {
	return replstore.ValidateBinding(toRSBinding(b))
}

func validateReplicatedUserTableName(name string) error {
	return replstore.ValidateUserTableName(replstoreValidationHost(), name)
}

func validateReplicatedBundleRelationName(name string) error {
	return replstore.ValidateBundleRelationName(replstoreValidationHost(), name)
}

func validateReplicatedShardStoreIdentity(i ReplicatedShardStoreIdentity) error {
	return replstore.ValidateStoreIdentity(replstoreValidationHost(), toRSIdentity(i))
}

func validateReplicatedShardStoreLimits(l ReplicatedShardStoreLimits) error {
	return replstore.ValidateStoreLimits(replstoreValidationHost(), toRSLimits(l))
}

func ownedReplicatedShardStoreBinding(b ReplicatedShardStoreBinding) ReplicatedShardStoreBinding {
	return fromRSBinding(replstore.OwnedBinding(toRSBinding(b)))
}

func ownedReplicatedShardStoreIdentity(i ReplicatedShardStoreIdentity) ReplicatedShardStoreIdentity {
	return fromRSIdentity(replstore.OwnedIdentity(toRSIdentity(i)))
}

func validateReplicatedPrimaryKeyPointers(keys []string) error {
	return replstore.ValidatePrimaryKeyPointers(replstoreValidationHost(), keys)
}
