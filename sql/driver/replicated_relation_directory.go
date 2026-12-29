//go:build !norepl

package driver

import (
	"crypto/sha256"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store/durable"
)

const replicatedRelationDirectoryName = replapply.RelationDirectoryName

// replicatedAddedRelation is one directory entry. Every descriptor field is
// copied verbatim from the manifest record that added the relation and is
// never recomputed: the machine compares them exactly with the overlay.
type replicatedAddedRelation struct {
	Name             string                     `json:"name"`
	Storage          string                     `json:"storage"`
	IndexID          uint64                     `json:"index_id"`
	Incarnation      uint64                     `json:"incarnation"`
	LocatorCount     uint8                      `json:"locator_count"`
	Unique           bool                       `json:"unique,omitempty"`
	KeyEncoding      uint8                      `json:"key_encoding"`
	KeyArity         uint8                      `json:"key_arity"`
	TupleVersion     distribution.TupleVersion  `json:"tuple_version"`
	MapperVersion    distribution.MapperVersion `json:"mapper_version"`
	BucketBits       uint8                      `json:"bucket_bits"`
	ValidationDigest [sha256.Size]byte          `json:"validation_digest"`
	Limits           ReplicatedShardStoreLimits `json:"limits"`
}

// replicatedOpenRelation is an added relation whose storage is open.
type replicatedOpenRelation struct {
	entry replicatedAddedRelation
	file  *os.File
	table *durable.Table
}

func (e replicatedAddedRelation) identity() ReplicatedShardRelationIdentity {
	return ReplicatedShardRelationIdentity{
		Kind: ReplicatedShardRelationGlobalIndex, Table: e.Name, Storage: e.Storage, Limits: e.Limits,
		IndexID: e.IndexID, Incarnation: e.Incarnation, LocatorCount: e.LocatorCount, Unique: e.Unique,
		KeyEncoding: ReplicatedRelationKeyEncoding(e.KeyEncoding), KeyArity: e.KeyArity,
		TupleVersion: e.TupleVersion, MapperVersion: e.MapperVersion, BucketBits: e.BucketBits,
	}
}

func (e replicatedAddedRelation) durableOptions() durable.Options {
	return toReplAddedRelation(e).DurableOptions()
}

func (r *replicatedOpenRelation) relationTable(slot uint16, placement distribution.KeyRange) replicatedstate.RelationTable {
	return toReplOpenRelation(*r).RelationTable(slot, placement)
}

func (d *database) replicatedRelationPath(storage string) string {
	return filepath.Join(d.dataDir, storage+".vjc")
}

func readReplicatedRelationDirectory(dataDir string) ([]replicatedAddedRelation, error) {
	entries, err := replapply.ReadRelationDirectory(dataDir, ErrReplicatedApplyMismatch)
	if err != nil {
		return nil, err
	}
	return fromReplAddedRelations(entries), nil
}

// CreateRelation implements replicatedstate.RelationStorage.
func (a *ReplicatedApply) CreateRelation(
	applied uint64, relation replicatedstate.ManifestRelation,
) (replicatedstate.TableTarget, error) {
	return replapply.CreateRelation(a.replRelationDirHost(), applied, relation)
}

func (d *database) replicatedBundleIdentityLocked(base ReplicatedShardStoreIdentity) ReplicatedShardStoreIdentity {
	relations := d.getReplicatedRelations()
	if len(relations) == 0 {
		return base
	}
	base = base.Clone()
	for i := range relations {
		relation := relations[i].entry.identity()
		relation.Relation = uint16(len(base.Relations) + 1)
		base.Relations = append(base.Relations, relation)
	}
	base.RelationCount = uint16(len(base.Relations))
	return base
}

func (a *ReplicatedApply) baseRelations() []ReplicatedShardRelationIdentity {
	if store := a.database.catalog.getReplicatedShardStore(); store != nil {
		return store.Relations
	}
	return nil
}

var _ replicatedstate.RelationStorage = (*ReplicatedApply)(nil)
