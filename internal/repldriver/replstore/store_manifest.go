package replstore

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibemem/memlife"
)

var (
	replicatedRelationManifestDomain = []byte("vibedb/sql/replicated-relation-manifest\x00")
	// LocalIndexManifestDomain is the domain prefix for local index manifest digests.
	LocalIndexManifestDomain             = []byte("vibedb/sql/replicated-local-index-manifest\x00")
	replicatedLocalIndexUniquenessDomain = []byte("vibedb/sql/replicated-local-index-uniqueness/v1\x00")
	replicatedLocalIndexMethodDomain     = []byte("vibedb/sql/replicated-local-index-method/v1\x00")
)

// ValidateRelationManifest verifies dense slot numbering, table uniqueness,
// kind-specific invariants, and the canonical relation manifest digest.
func ValidateRelationManifest(h ValidationHost, identity StoreIdentity) error {
	count := int(identity.RelationCount)
	if count < 1 || count > replication.MaxRelationsPerBundle ||
		len(identity.Relations) != count ||
		identity.RelationSchemaGeneration != identity.Binding.Authority.SchemaGeneration ||
		identity.RelationManifestDigest == ([sha256.Size]byte{}) {
		return fmt.Errorf("%w: invalid relation manifest header", h.Errors.StoreProfile)
	}
	for ordinal := 0; ordinal < count; ordinal++ {
		relation := identity.Relations[ordinal]
		if relation.Relation != uint16(ordinal+1) ||
			ValidateBundleRelationName(h, relation.Table) != nil ||
			relation.Storage == "" || h.ValidateStorageIdentity(relation.Storage) != nil ||
			ValidateStoreLimits(h, relation.Limits) != nil {
			return fmt.Errorf("%w: invalid relation slot %d", h.Errors.StoreProfile, ordinal+1)
		}
		for prior := 0; prior < ordinal; prior++ {
			if relation.Table == identity.Relations[prior].Table {
				return fmt.Errorf("%w: duplicate relation table", h.Errors.StoreProfile)
			}
		}
		switch relation.Kind {
		case RelationJSON:
			if ordinal != 0 || relation.Table != identity.UserTable ||
				relation.Storage != identity.UserStorage || relation.Limits != identity.UserLimits ||
				relation.IndexID != 0 || relation.Incarnation != 0 ||
				relation.LocatorCount != 0 || relation.Unique || relation.KeyEncoding != 0 ||
				relation.KeyArity != 0 || relation.TupleVersion != 0 ||
				relation.MapperVersion != 0 || relation.BucketBits != 0 {
				return fmt.Errorf("%w: invalid base relation", h.Errors.StoreProfile)
			}
		case RelationGlobalIndex:
			if ordinal == 0 || relation.LocalIndexDigest != ([sha256.Size]byte{}) ||
				relation.SchemaDigest != ([sha256.Size]byte{}) ||
				relation.IndexID == 0 || relation.Incarnation == 0 ||
				relation.LocatorCount == 0 || relation.LocatorCount > 8 ||
				!ValidGlobalIndexPlacement(
					relation.KeyEncoding, relation.KeyArity, relation.TupleVersion,
					relation.MapperVersion, relation.BucketBits,
				) {
				return fmt.Errorf("%w: invalid global-index relation", h.Errors.StoreProfile)
			}
		default:
			return fmt.Errorf("%w: unknown relation kind", h.Errors.StoreProfile)
		}
	}
	if RelationManifestDigest(identity) != identity.RelationManifestDigest {
		return fmt.Errorf("%w: relation manifest digest", h.Errors.StoreProfile)
	}
	return nil
}

// RelationManifestDigest computes the canonical SHA-256 manifest digest including
// local physical storage names.
func RelationManifestDigest(identity StoreIdentity) [sha256.Size]byte {
	return RelationDescriptorDigest(replicatedRelationManifestDomain, identity, true)
}

// RelationDigestScratch is a pooled streaming SHA-256 hasher with a fixed scratch buffer.
type RelationDigestScratch struct {
	hash.Hash
	fields [56]byte
}

var relationDigestPool = memlife.NewPool[RelationDigestScratch](func() *RelationDigestScratch {
	return &RelationDigestScratch{Hash: sha256.New()}
}, func(h *RelationDigestScratch) bool {
	h.Reset()
	clear(h.fields[:])
	return true
})

// WriteName hashes a uint64 length-prefixed name in bounded pieces.
func (h *RelationDigestScratch) WriteName(name string) {
	fixed := &h.fields
	binary.LittleEndian.PutUint64(fixed[:8], uint64(len(name)))
	_, _ = h.Write(fixed[:8])
	h.writeText(name)
}

func (h *RelationDigestScratch) writeText(name string) {
	fixed := &h.fields
	for len(name) > 0 {
		n := copy(fixed[:], name)
		_, _ = h.Write(fixed[:n])
		name = name[n:]
	}
}

func (h *RelationDigestScratch) finish() [sha256.Size]byte {
	var result [sha256.Size]byte
	copy(result[:], h.Sum(h.fields[:0]))
	relationDigestPool.Put(h)
	return result
}

// RelationDescriptorDigest preserves the frozen field order shared by the local
// exact manifest and the portable replicated apply manifest.
func RelationDescriptorDigest(domain []byte, identity StoreIdentity, includeStorage bool) [sha256.Size]byte {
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
		h.WriteName(relation.Table)
		if includeStorage {
			h.WriteName(relation.Storage)
		}
		_, _ = h.Write(relation.LocalIndexDigest[:])
	}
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

// CollectionIndexFamiliesMatch reports whether exact and full-text index families
// match between SQL catalog metadata and the opened durable collection.
func CollectionIndexFamiliesMatch(indexes []IndexMetaView, hasExact, hasTin bool, tinMethod string) bool {
	exact, tin := false, false
	for i := range indexes {
		if indexes[i].Method == tinMethod {
			tin = true
		} else {
			exact = true
		}
	}
	return hasExact == exact && hasTin == tin
}

// SchemaDigest computes the canonical SHA-256 digest of a declared schema.
func SchemaDigest(meta *SchemaMetaView) [sha256.Size]byte {
	if meta == nil {
		return [sha256.Size]byte{}
	}
	fields := meta.Fields
	byPath := func(a, b SchemaFieldMetaView) int { return strings.Compare(a.Path, b.Path) }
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
		h.WriteName(field.Path)
		binary.LittleEndian.PutUint16(fixed[:2], field.Types)
		fixed[2] = 0
		if field.Required {
			fixed[2] = 1
		}
		_, _ = h.Write(fixed[:3])
	}
	return h.finish()
}

// LocalIndexDigest computes the canonical SHA-256 digest of a table's local indexes.
func LocalIndexDigest(indexes []IndexMetaView) [sha256.Size]byte {
	if len(indexes) == 0 {
		return [sha256.Size]byte{}
	}
	canonical := indexes
	byName := func(left, right IndexMetaView) int { return strings.Compare(left.Name, right.Name) }
	if !slices.IsSortedFunc(indexes, byName) {
		canonical = slices.Clone(indexes)
		slices.SortFunc(canonical, byName)
	}
	h := relationDigestPool.Get()
	_, _ = h.Write(LocalIndexManifestDomain)
	count := h.fields[:8]
	binary.LittleEndian.PutUint64(count[:], uint64(len(canonical)))
	_, _ = h.Write(count[:])
	hasUnique := false
	hasMethod := false
	for i := range canonical {
		h.WriteName(canonical[i].Name)
		hasUnique = hasUnique || canonical[i].Unique
		hasMethod = hasMethod || canonical[i].Method != ""
		binary.LittleEndian.PutUint64(count[:], uint64(len(canonical[i].Paths)))
		_, _ = h.Write(count[:])
		for _, path := range canonical[i].Paths {
			h.WriteName(path)
		}
	}
	if hasMethod {
		_, _ = h.Write(replicatedLocalIndexMethodDomain)
		for i := range canonical {
			h.WriteName(canonical[i].Method)
		}
	}
	if hasUnique {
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
