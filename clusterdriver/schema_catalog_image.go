package clusterdriver

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/repldriver/schemacat"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// ErrReplicatedSchemaCatalogImage identifies a schema-rollout bundle that is
// not the one canonical, fully validated SQL catalog image for a replicated
// shard. Callers must not repair or normalize such an image: its exact bytes
// are authenticated by the rollout receipt.
var ErrReplicatedSchemaCatalogImage = errors.New("vibedb: invalid replicated schema catalog image")

// ReplicatedSchemaCatalogImage is the bounded public witness returned for an
// opaque rollout bundle. It deliberately exposes no mutable catalog metadata.
// RelationManifestDigest is the exact serving-machine schema used by Raft,
// including placement and authenticated index validation; the
// LocalRelationManifestDigest additionally authenticates this replica's exact
// storage identities.
type ReplicatedSchemaCatalogImage = schemacat.CatalogImage

// ValidateReplicatedSchemaCatalogImage admits only a byte-unique canonical
// vibejson catalog. Decode performs the existing allocation, depth, key,
// table-count, descriptor, and replicated-sidecar bounds; re-encoding
// proves that whitespace, alternate escapes, reordered members, and other
// equivalent-but-noncanonical byte strings cannot acquire a receipt.
func ValidateReplicatedSchemaCatalogImage(raw []byte) (ReplicatedSchemaCatalogImage, error) {
	_, image, err := openReplicatedSchemaCatalogImage(raw)
	return image, err
}

// ReplicatedSchemaCatalogDescription is detached cold metadata from the exact
// canonical bundle. It lets a coordinator derive routing and discovery from
// certified SQL bytes rather than inventing another schema hash grammar.
type ReplicatedSchemaCatalogDescription struct {
	Store               ReplicatedShardStoreIdentity
	Placement           ReplicatedPlacementProfile
	LogicalSchemaDigest [sha256.Size]byte
	Table               driver.TableInfo
}

func DescribeReplicatedSchemaCatalogImage(raw []byte) (ReplicatedSchemaCatalogDescription, error) {
	catalog, _, err := openReplicatedSchemaCatalogImage(raw)
	if err != nil {
		return ReplicatedSchemaCatalogDescription{}, err
	}
	identity := catalog.getReplicatedShardStore().Clone()
	logical, err := ReplicatedRelationManifestDigest(identity)
	if err != nil {
		return ReplicatedSchemaCatalogDescription{}, err
	}
	return ReplicatedSchemaCatalogDescription{Store: identity, Placement: catalog.getReplicatedApply().Placement,
		LogicalSchemaDigest: logical, Table: driver.TableInfoFromMeta(identity.UserTable, catalog.Tables.get(identity.UserTable))}, nil
}

// DescribeReplicatedSchemaCatalog reads one retained, bounded canonical catalog
// for cold control-plane reconstruction such as split-child provisioning after
// an online schema generation change.
func DescribeReplicatedSchemaCatalog(path string) (ReplicatedSchemaCatalogDescription, error) {
	absolute, err := driver.CanonicalCatalogPath(path)
	if err != nil {
		return ReplicatedSchemaCatalogDescription{}, err
	}
	raw, found, err := driver.ReadCatalogFile(absolute)
	if err != nil || !found {
		return ReplicatedSchemaCatalogDescription{}, errors.Join(err, ErrReplicatedSchemaCatalogImage)
	}
	return DescribeReplicatedSchemaCatalogImage(raw)
}

func openReplicatedSchemaCatalogImage(
	raw []byte,
) (catalogFile, ReplicatedSchemaCatalogImage, error) {
	if len(raw) == 0 || len(raw) > driver.MaxCatalogBytes {
		return catalogFile{}, ReplicatedSchemaCatalogImage{}, ErrReplicatedSchemaCatalogImage
	}
	envelopeMagic := driver.CatalogEnvelopeMagic()
	commitMagic := driver.CatalogCommitMagic()
	if bytes.HasPrefix(raw, envelopeMagic[:]) || bytes.HasPrefix(raw, commitMagic[:]) {
		// TODO(seam): export UnwrapCatalogEnvelope in sql/driver/cluster_seam_schema.go
		unwrapped, err := unwrapCatalogEnvelope(raw)
		if err != nil {
			return catalogFile{}, ReplicatedSchemaCatalogImage{}, errors.Join(ErrReplicatedSchemaCatalogImage, err)
		}
		raw = unwrapped
	}
	if len(raw) == 0 || !utf8.Valid(raw) {
		return catalogFile{}, ReplicatedSchemaCatalogImage{}, ErrReplicatedSchemaCatalogImage
	}
	// TODO(seam): export CatalogFile / CatalogFileVibe (or opaque catalog handle) in sql/driver/cluster_seam_schema.go
	var decoded catalogFileVibe
	if err := driver.DecodeCatalogJSON(raw, &decoded); err != nil {
		return catalogFile{}, ReplicatedSchemaCatalogImage{}, errors.Join(ErrReplicatedSchemaCatalogImage, err)
	}
	catalog := catalogFile(decoded)
	catalogRS := catalog.getReplicatedShardStore()
	catalogApply := catalog.getReplicatedApply()
	if catalog.Version != driver.CatalogVersion || catalog.Tables == nil ||
		catalogRS == nil || catalogApply == nil {
		return catalogFile{}, ReplicatedSchemaCatalogImage{}, ErrReplicatedSchemaCatalogImage
	}
	bound, err := driver.CatalogSizeUpperBound(catalog)
	if err != nil {
		return catalogFile{}, ReplicatedSchemaCatalogImage{}, errors.Join(ErrReplicatedSchemaCatalogImage, err)
	}
	canonical, err := driver.AppendCatalogJSON(make([]byte, 0, bound), catalog)
	if err != nil {
		return catalogFile{}, ReplicatedSchemaCatalogImage{}, errors.Join(ErrReplicatedSchemaCatalogImage, err)
	}
	if !bytes.Equal(raw, canonical) {
		return catalogFile{}, ReplicatedSchemaCatalogImage{}, fmt.Errorf(
			"%w: catalog bytes are not canonical", ErrReplicatedSchemaCatalogImage,
		)
	}
	identity := *catalogRS
	// TODO(seam): export (*table).replicatedApplyLocalIndexes or TableMetaHost.LocalIndexes in sql/driver/cluster_seam_schema.go
	manifest, err := ReplicatedSchemaManifest(identity, catalogApply.Placement,
		(&table{meta: catalog.Tables.get(identity.UserTable)}).replicatedApplyLocalIndexes())
	if err != nil {
		return catalogFile{}, ReplicatedSchemaCatalogImage{}, errors.Join(ErrReplicatedSchemaCatalogImage, err)
	}
	return catalog, ReplicatedSchemaCatalogImage{
		Bytes: uint64(len(raw)), Digest: sha256.Sum256(raw),
		SchemaGeneration:            identity.RelationSchemaGeneration,
		RelationManifestDigest:      manifest,
		LocalRelationManifestDigest: identity.RelationManifestDigest,
		ApplyProfileDigest:          catalogApply.ValidationDigest,
	}, nil
}

// ValidateReplicatedSchemaCatalogTarget additionally proves that raw is the
// immediate schema successor of this live shard, without allowing a schema
// rollout to smuggle a topology, ownership, WAL, member, store, or shard-root
// replacement through the data-plane catalog bundle.
func (d *Database) ValidateReplicatedSchemaCatalogTarget(
	raw []byte,
) (ReplicatedSchemaCatalogImage, error) {
	target, image, err := openReplicatedSchemaCatalogImage(raw)
	if err != nil {
		return ReplicatedSchemaCatalogImage{}, err
	}
	if d == nil || d.connector == nil {
		return ReplicatedSchemaCatalogImage{}, driver.ErrDatabaseClosed
	}
	d.connector.Lock()
	if d.connector.Closed() || d.connector.Driver() == nil {
		d.connector.Unlock()
		return ReplicatedSchemaCatalogImage{}, driver.ErrDatabaseClosed
	}
	core := d.connector.Driver()
	core.RLock()
	d.connector.Unlock()
	defer core.RUnlock()
	if core.Closed() {
		return ReplicatedSchemaCatalogImage{}, driver.ErrDatabaseClosed
	}
	current := core.Catalog().getReplicatedShardStore()
	if current == nil || !core.Catalog().HasReplicatedApply() ||
		current.RelationSchemaGeneration == ^uint64(0) {
		return ReplicatedSchemaCatalogImage{}, ErrReplicatedSchemaCatalogImage
	}
	wantBinding := current.Binding
	wantBinding.Authority.SchemaGeneration++
	next := target.getReplicatedShardStore()
	targetSS := target.getShardStore()
	coreSS := core.Catalog().getShardStore()
	if next.Binding != wantBinding || next.LogID != current.LogID ||
		next.RelationSchemaGeneration != current.RelationSchemaGeneration+1 ||
		ValidateReplicatedUserTableName(next.UserTable) != nil ||
		!slices.Equal(next.UserPrimaryKeys, current.UserPrimaryKeys) ||
		targetSS == nil || coreSS == nil ||
		*targetSS != *coreSS {
		return ReplicatedSchemaCatalogImage{}, ErrReplicatedSchemaCatalogImage
	}
	return image, nil
}
