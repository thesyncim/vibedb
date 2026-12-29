//go:build !norepl

package driver

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"unicode/utf8"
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
type ReplicatedSchemaCatalogImage struct {
	Bytes                       uint64
	Digest                      [sha256.Size]byte
	SchemaGeneration            uint64
	RelationManifestDigest      [sha256.Size]byte
	LocalRelationManifestDigest [sha256.Size]byte
	ApplyProfileDigest          [sha256.Size]byte
}

// MatchesRolloutTarget compares the fields a shard installer receives outside
// the opaque catalog bytes. Apply-contract matching is intentionally separate:
// it must use SchemaApplyContractDigest from the materialized target machine,
// never the catalog's validation-profile digest.
func (image ReplicatedSchemaCatalogImage) MatchesRolloutTarget(
	bytes uint64,
	digest [sha256.Size]byte,
	schemaGeneration uint64,
	relationManifest [sha256.Size]byte,
) bool {
	return image.Bytes != 0 && image.Bytes == bytes &&
		image.Digest != ([sha256.Size]byte{}) && image.Digest == digest &&
		image.SchemaGeneration != 0 && image.SchemaGeneration == schemaGeneration &&
		image.RelationManifestDigest != ([sha256.Size]byte{}) &&
		image.RelationManifestDigest == relationManifest
}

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
	Table               TableInfo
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
		LogicalSchemaDigest: logical, Table: tableInfoFromMeta(identity.UserTable, catalog.Tables.get(identity.UserTable))}, nil
}

// DescribeReplicatedSchemaCatalog reads one retained, bounded canonical catalog
// for cold control-plane reconstruction such as split-child provisioning after
// an online schema generation change.
func DescribeReplicatedSchemaCatalog(path string) (ReplicatedSchemaCatalogDescription, error) {
	absolute, err := canonicalCatalogPath(path)
	if err != nil {
		return ReplicatedSchemaCatalogDescription{}, err
	}
	raw, found, err := readCatalogFile(absolute)
	if err != nil || !found {
		return ReplicatedSchemaCatalogDescription{}, errors.Join(err, ErrReplicatedSchemaCatalogImage)
	}
	return DescribeReplicatedSchemaCatalogImage(raw)
}

func openReplicatedSchemaCatalogImage(
	raw []byte,
) (catalogFile, ReplicatedSchemaCatalogImage, error) {
	if len(raw) == 0 || len(raw) > maxCatalogBytes {
		return catalogFile{}, ReplicatedSchemaCatalogImage{}, ErrReplicatedSchemaCatalogImage
	}
	if bytes.HasPrefix(raw, catalogEnvelopeMagic[:]) || bytes.HasPrefix(raw, catalogCommitMagic[:]) {
		unwrapped, err := unwrapCatalogEnvelope(raw)
		if err != nil {
			return catalogFile{}, ReplicatedSchemaCatalogImage{}, errors.Join(ErrReplicatedSchemaCatalogImage, err)
		}
		raw = unwrapped
	}
	if len(raw) == 0 || !utf8.Valid(raw) {
		return catalogFile{}, ReplicatedSchemaCatalogImage{}, ErrReplicatedSchemaCatalogImage
	}
	var decoded catalogFileVibe
	if err := decodeCatalogJSON(raw, &decoded); err != nil {
		return catalogFile{}, ReplicatedSchemaCatalogImage{}, errors.Join(ErrReplicatedSchemaCatalogImage, err)
	}
	catalog := catalogFile(decoded)
	catalogRS := catalog.getReplicatedShardStore()
	catalogApply := catalog.getReplicatedApply()
	if catalog.Version != catalogVersion || catalog.Tables == nil ||
		catalogRS == nil || catalogApply == nil {
		return catalogFile{}, ReplicatedSchemaCatalogImage{}, ErrReplicatedSchemaCatalogImage
	}
	bound, err := catalogSizeUpperBound(catalog)
	if err != nil {
		return catalogFile{}, ReplicatedSchemaCatalogImage{}, errors.Join(ErrReplicatedSchemaCatalogImage, err)
	}
	canonical, err := appendCatalogJSON(make([]byte, 0, bound), catalog)
	if err != nil {
		return catalogFile{}, ReplicatedSchemaCatalogImage{}, errors.Join(ErrReplicatedSchemaCatalogImage, err)
	}
	if !bytes.Equal(raw, canonical) {
		return catalogFile{}, ReplicatedSchemaCatalogImage{}, fmt.Errorf(
			"%w: catalog bytes are not canonical", ErrReplicatedSchemaCatalogImage,
		)
	}
	identity := *catalogRS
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
		return ReplicatedSchemaCatalogImage{}, ErrDatabaseClosed
	}
	d.connector.mu.Lock()
	if d.connector.closed || d.connector.db == nil {
		d.connector.mu.Unlock()
		return ReplicatedSchemaCatalogImage{}, ErrDatabaseClosed
	}
	core := d.connector.db
	core.mu.RLock()
	d.connector.mu.Unlock()
	defer core.mu.RUnlock()
	if core.closed {
		return ReplicatedSchemaCatalogImage{}, ErrDatabaseClosed
	}
	current := core.catalog.getReplicatedShardStore()
	if current == nil || !core.catalog.hasReplicatedApply() ||
		current.RelationSchemaGeneration == ^uint64(0) {
		return ReplicatedSchemaCatalogImage{}, ErrReplicatedSchemaCatalogImage
	}
	wantBinding := current.Binding
	wantBinding.Authority.SchemaGeneration++
	next := target.getReplicatedShardStore()
	targetSS := target.getShardStore()
	coreSS := core.catalog.getShardStore()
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
