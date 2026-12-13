package durable

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

// TestDefaultCacheHoldsFirstBatchFold checks that the default geometry admits
// a first batch by placement rather than by the fallback for a window with
// nothing to fold: a full batch of inline-valued documents in distinct leaves,
// each charged its own parents, placed and then folded with every fixed page
// of the fold, fits the zones of an empty cache. Out-of-line values add their
// pages on top; smaller caches and larger batches still work, admitted on the
// allocator's word.
func TestDefaultCacheHoldsFirstBatchFold(t *testing.T) {
	for _, indexed := range []bool{false, true} {
		options := Options{}
		if indexed {
			options.Indexes = []store.IndexDefinition{{Name: "by_b", Paths: []string{"/b"}}}
		}
		file, err := os.OpenFile(filepath.Join(t.TempDir(), "geometry.vibe"),
			os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		coll, err := Create(file, options)
		if err != nil {
			t.Fatal(err)
		}
		batch := coll.options.MaxBatchDocuments
		coll.writer.Lock()
		need, free := coll.primaryFoldPlacementLocked(primaryFoldWrite{
			place: batch, unroutedLeaves: batch,
		})
		coll.writer.Unlock()
		if need > free {
			t.Errorf("indexed=%v: a first batch of %d leaves needs %d zones; the default cache has %d",
				indexed, batch, need, free)
		}
		if err := coll.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
