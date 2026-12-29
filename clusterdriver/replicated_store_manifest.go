package clusterdriver

import (
	"crypto/sha256"
	"encoding/binary"
	"hash"

	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibemem/memlife"
)

var replicatedLocalIndexManifestDomain = replstore.LocalIndexManifestDomain

func validateReplicatedRelationManifest(identity ReplicatedShardStoreIdentity) error {
	return replstore.ValidateRelationManifest(replstoreValidationHost(), toRSIdentity(identity))
}

func replicatedRelationManifestDigest(identity ReplicatedShardStoreIdentity) [sha256.Size]byte {
	return replstore.RelationManifestDigest(toRSIdentity(identity))
}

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

func relationDescriptorDigest(domain []byte, identity ReplicatedShardStoreIdentity, includeStorage bool) [sha256.Size]byte {
	return replstore.RelationDescriptorDigest(domain, toRSIdentity(identity), includeStorage)
}

func replicatedCollectionIndexFamiliesMatch(t sqldriver.TableHost) bool {
	if t == nil || t.MetaOps() == nil || t.Durable() == nil {
		return false
	}
	return replstore.CollectionIndexFamiliesMatch(
		toRSIndexMetaViews(t.MetaOps().Indexes()),
		t.Durable().HasIndexes(),
		t.Durable().HasTinIndexes(),
		sqldriver.IndexMethodTin,
	)
}

func replicatedSchemaMatches(t sqldriver.TableHost) bool {
	if t == nil || t.Meta() == nil {
		return false
	}
	return (t.Schema() == nil) == (t.Meta().Schema == nil) &&
		sqldriver.SchemaReplicatedDigest(t.Schema()) == schemaMetaReplicatedDigest(t.Meta().Schema)
}

func schemaMetaReplicatedDigest(meta *schemaMeta) [sha256.Size]byte {
	return replstore.SchemaDigest(toRSSchemaView(meta))
}

func replicatedLocalIndexDigest(indexes []indexMeta) [sha256.Size]byte {
	return replstore.LocalIndexDigest(toRSIndexViews(indexes))
}
