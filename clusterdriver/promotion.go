package clusterdriver

import (
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	"github.com/thesyncim/vibedb/pkg/dbimage"
	driver "github.com/thesyncim/vibedb/sql/driver"
	pb "go.etcd.io/raft/v3/raftpb"
)

// Matches rejects any change in the physical interpretation of existing pages.
func (t ImageTable) Matches(id ReplicatedShardStoreIdentity) bool {
	m := t.meta
	if m == nil || len(id.Relations) != 1 {
		return false
	}
	ops := driver.AsTableMetaOps(m)
	// TODO(seam): tableMeta.Indexes ([]indexMeta) is unexported; expose TableMetaHost.LocalIndexDigest() or RawIndexes() in sql/driver/cluster_seam.go
	return slices.Equal(ops.PrimaryKeyPaths(), id.UserPrimaryKeys) &&
		ops.ReplicatedDigest() == id.Relations[0].SchemaDigest &&
		replicatedLocalIndexDigest(m.Indexes) == id.Relations[0].LocalIndexDigest &&
		ops.IsColumnar() == id.Relations[0].Columnar
}

// BootstrapImage opens a fresh, private RF3 member with the imported pages
// before the first snapshot computes its data-chain commitment.
func BootstrapImage(path string, id ReplicatedShardStoreIdentity, bootstrap *pb.Snapshot, options ReplicatedApplyOptions, image dbimage.File) (*Database, *ReplicatedApply, ReplicatedApplyIdentity, error) {
	var zero ReplicatedApplyIdentity
	if err := replread.InstallBootstrapImage(
		path, id.RelationCount, options.WALBacked, id.UserStorage, driver.StorageIdentityValid(id.UserStorage),
		id.Sidecars.UserRecoveryJournalBytes, replicatedMaxDistinctMutations, replicatedMaxBatchBytes,
		image, ErrReplicatedApplyMismatch,
	); err != nil {
		return nil, nil, zero, err
	}
	db, err := OpenReplicatedShardStore(path, id)
	if err != nil {
		return nil, nil, zero, err
	}
	// TODO(seam): use driver.ImageTable once clusterdriver promotion helpers accept it or expose ImageTable alias/wrapper in clusterdriver
	apply, identity, err := db.openReplicatedApplyWithSchemaAudit(id, bootstrap, options, nil, nil, image.Rows)
	if err != nil {
		return nil, nil, zero, errors.Join(err, db.Close())
	}
	return db, apply, identity, nil
}

// InspectFreshBootstrap verifies a WAL-backed, never-served member just
// returned by the preparer. Recovery of existing members must use Open.
func InspectFreshBootstrap(dir string, raw []byte) (ReplicatedSchemaCatalogImage, ReplicatedShardStoreIdentity, ReplicatedApplyIdentity, error) {
	c, image, err := openReplicatedSchemaCatalogImage(raw)
	var store ReplicatedShardStoreIdentity
	var apply ReplicatedApplyIdentity
	if err != nil {
		return image, store, apply, err
	}
	if err = validateReplicatedCatalog(c); err != nil {
		return image, store, apply, err
	}
	// TODO(seam): export CatalogFile.GetReplicatedShardStore() / GetReplicatedApply() (or replicated metadata decode helpers) in sql/driver/cluster_seam_schema.go
	store = *c.getReplicatedShardStore()
	applyMeta := c.getReplicatedApply()
	apply = applyMeta.identity()
	if err = validateReplicatedApplyIdentity(apply, store); err != nil {
		return image, store, apply, err
	}
	rels := make([]replread.RelationDescriptor, len(store.Relations))
	for i, r := range store.Relations {
		rels[i] = relationDescriptorToReplRead(r)
	}
	err = replread.VerifyFreshBootstrapVector(
		dir, applyMeta.Storage, rels, applyMeta.CaptureStorage, driver.StorageIdentityValid, ErrReplicatedApplyMismatch,
	)
	return image, store, apply, err
}
