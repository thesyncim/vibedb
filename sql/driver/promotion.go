//go:build !norepl

package driver

import (
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

// Matches rejects any change in the physical interpretation of existing pages.
func (t ImageTable) Matches(id ReplicatedShardStoreIdentity) bool {
	m := t.meta
	return m != nil && len(id.Relations) == 1 && slices.Equal(m.primaryKeyPaths(), id.UserPrimaryKeys) &&
		m.replicatedDigest() == id.Relations[0].SchemaDigest &&
		replicatedLocalIndexDigest(m.Indexes) == id.Relations[0].LocalIndexDigest &&
		m.Columnar == id.Relations[0].Columnar
}

// BootstrapImage opens a fresh, private RF3 member with the imported pages
// before the first snapshot computes its data-chain commitment.
func BootstrapImage(path string, id ReplicatedShardStoreIdentity, bootstrap *pb.Snapshot, options ReplicatedApplyOptions, image dbimage.File) (*Database, *ReplicatedApply, ReplicatedApplyIdentity, error) {
	var zero ReplicatedApplyIdentity
	if id.RelationCount != 1 || !options.WALBacked || !storageIdentityValid(id.UserStorage) {
		return nil, nil, zero, ErrReplicatedApplyMismatch
	}
	dst := filepath.Join(path+".tables", id.UserStorage+".vjc")
	opts := durable.Options{
		Durability:                 durable.DurabilitySync,
		SealedRecoveryJournalBytes: id.Sidecars.UserRecoveryJournalBytes,
		PortableSealedCapacity:     true,
		MaxBatchDocuments:          replicatedMaxDistinctMutations,
		MaxBatchBytes:              replicatedMaxBatchBytes,
	}
	block := imageblock.Borrow()
	defer block.Release()
	if err := durable.InstallImage(dst, image, block[:], opts); err != nil {
		return nil, nil, zero, err
	}
	db, err := OpenReplicatedShardStore(path, id)
	if err != nil {
		return nil, nil, zero, err
	}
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
	store = *c.getReplicatedShardStore()
	applyMeta := c.getReplicatedApply()
	apply = applyMeta.identity()
	if err = validateReplicatedApplyIdentity(apply, store); err != nil {
		return image, store, apply, err
	}
	vector, err := durable.ReadExactRootVector(filepath.Join(dir, durable.ExactRootVectorFilename))
	if err != nil || vector.Cut.Applied != 1 {
		return image, store, apply, errors.Join(err, ErrReplicatedApplyMismatch)
	}
	block := imageblock.Borrow()
	defer block.Release()
	scratch := block[:]
	check := func(name, storage string) error {
		if !storageIdentityValid(storage) {
			return ErrReplicatedApplyMismatch
		}
		hash := sha256.Sum256([]byte(name))
		for _, m := range vector.Members {
			if m.NameDigest != hash {
				continue
			}
			if m.Root.State.MaxPageSize > storeio.MaxPhysicalPageSize {
				return ErrReplicatedApplyMismatch
			}
			scratch = slices.Grow(scratch[:0], int(m.Root.State.MaxPageSize))
			f, e := os.Open(filepath.Join(dir, storage+".vjc"))
			if e != nil {
				return e
			}
			return errors.Join(storeio.ValidateInlineSuperblockForRecovery(f, m.Root, scratch[:cap(scratch)]), f.Close())
		}
		return ErrReplicatedApplyMismatch
	}
	if err = check(replicatedstate.SystemTableName, applyMeta.Storage); err == nil {
		for _, r := range store.Relations {
			if err = check(r.Table, r.Storage); err != nil {
				break
			}
		}
	}
	count := 1 + len(store.Relations)
	if err == nil && len(vector.Members) > count {
		count++
		err = check(replicatedstate.TransitionCaptureTableName, applyMeta.CaptureStorage)
	}
	if count != len(vector.Members) {
		err = ErrReplicatedApplyMismatch
	}
	return image, store, apply, err
}
