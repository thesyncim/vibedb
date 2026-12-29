package clusterdriver

import (
	"crypto/sha256"
	"encoding/binary"
	"slices"
	"strings"
	"testing"
)

func TestReplicatedLocalIndexDigestIncludesUniqueness(t *testing.T) {
	plain := []indexMeta{
		{Name: "by_kind", Paths: []string{"/kind"}},
		{Name: "by_email", Paths: []string{"/email"}},
	}
	reordered := []indexMeta{plain[1], plain[0]}
	if replicatedLocalIndexDigest(plain) != replicatedLocalIndexDigest(reordered) {
		t.Fatal("local-index digest depends on catalog creation order")
	}
	if replicatedLocalIndexDigest(plain) != legacyLocalIndexDigestForTest(plain) {
		t.Fatal("non-unique local-index digest broke legacy replicated identity")
	}
	unique := cloneIndexMeta(plain)
	unique[1].Unique = true
	if replicatedLocalIndexDigest(plain) == replicatedLocalIndexDigest(unique) {
		t.Fatal("local-index digest ignores uniqueness")
	}
	if replicatedLocalIndexDigest(nil) != ([32]byte{}) {
		t.Fatal("empty local-index digest changed from the zero sentinel")
	}
}

func legacyLocalIndexDigestForTest(indexes []indexMeta) [sha256.Size]byte {
	canonical := cloneIndexMeta(indexes)
	slices.SortFunc(canonical, func(left, right indexMeta) int {
		return strings.Compare(left.Name, right.Name)
	})
	h := sha256.New()
	_, _ = h.Write(replicatedLocalIndexManifestDomain)
	var count [8]byte
	binary.LittleEndian.PutUint64(count[:], uint64(len(canonical)))
	_, _ = h.Write(count[:])
	for i := range canonical {
		writeReplicatedRelationFrame(h, []byte(canonical[i].Name))
		binary.LittleEndian.PutUint64(count[:], uint64(len(canonical[i].Paths)))
		_, _ = h.Write(count[:])
		for _, path := range canonical[i].Paths {
			writeReplicatedRelationFrame(h, []byte(path))
		}
	}
	var result [sha256.Size]byte
	_ = h.Sum(result[:0])
	return result
}
