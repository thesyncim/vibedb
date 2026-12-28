//go:build !norepl

package driver

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/replication"
)

var replicatedRelationManifestDomain = []byte(
	"vibedb/sql/replicated-relation-manifest\x00",
)

var replicatedLocalIndexManifestDomain = []byte(
	"vibedb/sql/replicated-local-index-manifest\x00",
)

var replicatedLocalIndexUniquenessDomain = []byte(
	"vibedb/sql/replicated-local-index-uniqueness/v1\x00",
)

var replicatedLocalIndexMethodDomain = []byte(
	"vibedb/sql/replicated-local-index-method/v1\x00",
)

func validateReplicatedRelationManifest(identity ReplicatedShardStoreIdentity) error {
	count := int(identity.RelationCount)
	if count < 1 || count > replication.MaxRelationsPerBundle ||
		len(identity.Relations) != count ||
		identity.RelationSchemaGeneration != identity.Binding.Authority.SchemaGeneration ||
		identity.RelationManifestDigest == ([sha256.Size]byte{}) {
		return fmt.Errorf("%w: invalid relation manifest header", ErrReplicatedShardStoreProfile)
	}
	for ordinal := 0; ordinal < count; ordinal++ {
		relation := identity.Relations[ordinal]
		if relation.Relation != uint16(ordinal+1) ||
			validateReplicatedBundleRelationName(relation.Table) != nil ||
			relation.Storage == "" || validateStorageIdentity(relation.Storage) != nil ||
			validateReplicatedShardStoreLimits(relation.Limits) != nil {
			return fmt.Errorf("%w: invalid relation slot %d", ErrReplicatedShardStoreProfile, ordinal+1)
		}
		for prior := 0; prior < ordinal; prior++ {
			if relation.Table == identity.Relations[prior].Table {
				return fmt.Errorf("%w: duplicate relation table", ErrReplicatedShardStoreProfile)
			}
		}
		switch relation.Kind {
		case ReplicatedShardRelationJSON:
			if ordinal != 0 || relation.Table != identity.UserTable ||
				relation.Storage != identity.UserStorage || relation.Limits != identity.UserLimits ||
				relation.IndexID != 0 || relation.Incarnation != 0 ||
				relation.LocatorCount != 0 || relation.Unique || relation.KeyEncoding != 0 ||
				relation.KeyArity != 0 || relation.TupleVersion != 0 ||
				relation.MapperVersion != 0 || relation.BucketBits != 0 {
				return fmt.Errorf("%w: invalid base relation", ErrReplicatedShardStoreProfile)
			}
		case ReplicatedShardRelationGlobalIndex:
			if ordinal == 0 || relation.LocalIndexDigest != ([sha256.Size]byte{}) ||
				relation.SchemaDigest != ([sha256.Size]byte{}) ||
				relation.IndexID == 0 || relation.Incarnation == 0 ||
				relation.LocatorCount == 0 || relation.LocatorCount > 8 ||
				!validReplicatedGlobalIndexPlacement(
					relation.KeyEncoding, relation.KeyArity, relation.TupleVersion,
					relation.MapperVersion, relation.BucketBits,
				) {
				return fmt.Errorf("%w: invalid global-index relation", ErrReplicatedShardStoreProfile)
			}
		default:
			return fmt.Errorf("%w: unknown relation kind", ErrReplicatedShardStoreProfile)
		}
	}
	if replicatedRelationManifestDigest(identity) != identity.RelationManifestDigest {
		return fmt.Errorf("%w: relation manifest digest", ErrReplicatedShardStoreProfile)
	}
	return nil
}

func replicatedRelationManifestDigest(identity ReplicatedShardStoreIdentity) [sha256.Size]byte {
	return relationDescriptorDigest(replicatedRelationManifestDomain, identity, true)
}

// A descriptor digest is computed repeatedly for every bootstrap replica.
// Keep hashing streaming and bounded even with large multi-index catalogs.
// No identity or variable-length field survives the call.
type relationDigestScratch struct {
	hash.Hash
	fields [56]byte
}

var relationDigestPool = memlife.NewPool[relationDigestScratch](func() *relationDigestScratch {
	return &relationDigestScratch{Hash: sha256.New()}
}, func(h *relationDigestScratch) bool {
	h.Reset()
	clear(h.fields[:])
	return true
})

// writeName hashes the length-prefixed name in bounded pieces.
func (h *relationDigestScratch) writeName(name string) {
	fixed := &h.fields
	binary.LittleEndian.PutUint64(fixed[:8], uint64(len(name)))
	_, _ = h.Write(fixed[:8])
	h.writeText(name)
}

func (h *relationDigestScratch) writeText(name string) {
	fixed := &h.fields
	for len(name) > 0 {
		n := copy(fixed[:], name)
		_, _ = h.Write(fixed[:n])
		name = name[n:]
	}
}

func (h *relationDigestScratch) finish() [sha256.Size]byte {
	var result [sha256.Size]byte
	copy(result[:], h.Sum(h.fields[:0]))
	relationDigestPool.Put(h)
	return result
}

// relationDescriptorDigest preserves the frozen field order shared by the
// local exact manifest and the portable replicated apply manifest. Physical
// image names are present only for the local identity.
func relationDescriptorDigest(domain []byte, identity ReplicatedShardStoreIdentity, includeStorage bool) [sha256.Size]byte {
	h := relationDigestPool.Get()
	_, _ = h.Write(domain)
	fixed := &h.fields
	binary.LittleEndian.PutUint64(fixed[0:8], identity.RelationSchemaGeneration)
	binary.LittleEndian.PutUint64(fixed[8:16], uint64(identity.RelationCount))
	_, _ = h.Write(fixed[:16])
	for ordinal := 0; ordinal < int(identity.RelationCount); ordinal++ {
		relation := &identity.Relations[ordinal]
		binary.LittleEndian.PutUint16(fixed[0:2], relation.Relation)
		fixed[2] = byte(relation.Kind)
		fixed[3] = relation.LocatorCount
		if relation.Unique {
			fixed[4] = 1
		} else {
			fixed[4] = 0
		}
		fixed[5] = byte(relation.KeyEncoding)
		fixed[6] = relation.KeyArity
		fixed[7] = relation.BucketBits
		binary.LittleEndian.PutUint64(fixed[8:16], relation.IndexID)
		binary.LittleEndian.PutUint64(fixed[16:24], relation.Incarnation)
		binary.LittleEndian.PutUint64(fixed[24:32], uint64(relation.Limits.MaxKeyBytes))
		binary.LittleEndian.PutUint64(fixed[32:40], uint64(relation.Limits.MaxDocumentBytes))
		binary.LittleEndian.PutUint32(fixed[40:44], uint32(relation.Limits.MaxBatchDocuments))
		binary.LittleEndian.PutUint32(fixed[44:48], uint32(relation.Limits.MaxBatchBytes))
		binary.LittleEndian.PutUint32(fixed[48:52], uint32(relation.TupleVersion))
		binary.LittleEndian.PutUint32(fixed[52:56], uint32(relation.MapperVersion))
		_, _ = h.Write(fixed[:])
		h.writeName(relation.Table)
		if includeStorage {
			h.writeName(relation.Storage)
		}
		_, _ = h.Write(relation.LocalIndexDigest[:])
	}
	// Append an explicitly tagged extension only for typed relations. Existing
	// schema-free identities retain their exact historical digest bytes.
	for ordinal := range identity.Relations {
		relation := &identity.Relations[ordinal]
		if relation.SchemaDigest != ([sha256.Size]byte{}) {
			n := copy(fixed[:], "vibedb/sql/declared-schema/v1\x00")
			_, _ = h.Write(fixed[:n])
			binary.LittleEndian.PutUint16(fixed[:2], relation.Relation)
			_, _ = h.Write(fixed[:2])
			_, _ = h.Write(relation.SchemaDigest[:])
		}
		if relation.Columnar {
			n := copy(fixed[:], "vibedb/sql/columnar-storage/v1\x00")
			_, _ = h.Write(fixed[:n])
			binary.LittleEndian.PutUint16(fixed[:2], relation.Relation)
			_, _ = h.Write(fixed[:2])
		}
	}
	return h.finish()
}

// Cold identity validation only: never called from a query or mutation loop.
// replicatedCollectionIndexFamiliesMatch reports whether the durable table
// declares an exact index exactly when the SQL catalog declares one, and a
// full-text (tin) index exactly when the SQL catalog declares one. The two
// families live in separate durable catalogs; comparing only the exact
// family made a tin-only table look like an index-less one.
func (t *table) replicatedCollectionIndexFamiliesMatch() bool {
	exact, tin := false, false
	for i := range t.meta.Indexes {
		if t.meta.Indexes[i].Method == indexMethodTin {
			tin = true
		} else {
			exact = true
		}
	}
	return t.collection.HasIndexes() == exact && t.collection.HasTinIndexes() == tin
}

func (t *table) replicatedSchemaMatches() bool {
	return (t.schema == nil) == (t.meta.Schema == nil) &&
		schemaMetaFrom(t.schema).replicatedDigest() == t.meta.Schema.replicatedDigest()
}

func (meta *schemaMeta) replicatedDigest() [sha256.Size]byte {
	if meta == nil {
		return [sha256.Size]byte{}
	}
	fields := meta.Fields
	byPath := func(a, b schemaFieldMeta) int { return strings.Compare(a.Path, b.Path) }
	if !slices.IsSortedFunc(fields, byPath) {
		fields = slices.Clone(fields)
		slices.SortFunc(fields, byPath)
	}
	h := relationDigestPool.Get()
	fixed := h.fields[:8]
	n := copy(h.fields[:], "vibedb/sql/declared-schema-definition/v1\x00")
	_, _ = h.Write(h.fields[:n])
	binary.LittleEndian.PutUint16(fixed[:2], meta.Root)
	_, _ = h.Write(fixed[:2])
	binary.LittleEndian.PutUint64(fixed[:], uint64(len(fields)))
	_, _ = h.Write(fixed[:])
	for _, field := range fields {
		h.writeName(field.Path)
		binary.LittleEndian.PutUint16(fixed[:2], field.Types)
		fixed[2] = 0
		if field.Required {
			fixed[2] = 1
		}
		_, _ = h.Write(fixed[:3])
	}
	return h.finish()
}

func replicatedLocalIndexDigest(indexes []indexMeta) [sha256.Size]byte {
	if len(indexes) == 0 {
		return [sha256.Size]byte{}
	}
	canonical := indexes
	byName := func(left, right indexMeta) int { return strings.Compare(left.Name, right.Name) }
	if !slices.IsSortedFunc(indexes, byName) {
		canonical = slices.Clone(indexes)
		slices.SortFunc(canonical, byName)
	}
	h := relationDigestPool.Get()
	_, _ = h.Write(replicatedLocalIndexManifestDomain)
	count := h.fields[:8]
	binary.LittleEndian.PutUint64(count[:], uint64(len(canonical)))
	_, _ = h.Write(count[:])
	hasUnique := false
	hasMethod := false
	for i := range canonical {
		h.writeName(canonical[i].Name)
		hasUnique = hasUnique || canonical[i].Unique
		hasMethod = hasMethod || canonical[i].Method != ""
		binary.LittleEndian.PutUint64(count[:], uint64(len(canonical[i].Paths)))
		_, _ = h.Write(count[:])
		for _, path := range canonical[i].Paths {
			h.writeName(path)
		}
	}
	if hasMethod {
		// Keep every method-less manifest byte-stable. The domain-separated
		// suffix extends only manifests that declare an access method; the
		// base stream already binds the canonical index count and order. A
		// tin-vs-exact difference over the same name and paths must digest
		// differently, or replication would treat them as the same image.
		_, _ = h.Write(replicatedLocalIndexMethodDomain)
		for i := range canonical {
			h.writeName(canonical[i].Method)
		}
	}
	if hasUnique {
		// Keep every pre-unique, all-non-unique manifest byte-stable. The
		// domain-separated suffix extends only manifests that use the new bit;
		// the base stream already binds the canonical index count and order.
		_, _ = h.Write(replicatedLocalIndexUniquenessDomain)
		for i := range canonical {
			unique := h.fields[:1]
			unique[0] = 0
			if canonical[i].Unique {
				unique[0] = 1
			}
			_, _ = h.Write(unique[:])
		}
	}
	return h.finish()
}
