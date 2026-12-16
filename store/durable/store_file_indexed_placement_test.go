package durable

import (
	"os"
	"path/filepath"
	"testing"
)

// The overlay and page cache share ResidentBytes. Leaving the cache smaller
// than the fixed checkpoint plus a single write forces a fold on every row.
func TestIndexedWindowHasPlacementHeadroom(t *testing.T) {
	options := testFileCatalogOptions(t)
	options.Durability = DurabilityBufferedVisible
	options.InlineValueBytes = 256
	options.MaxDocumentBytes = 16 << 10
	f, err := os.Create(filepath.Join(t.TempDir(), "indexed.vibe"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	c, err := Create(f, options)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.writer.Lock()
	need, free := c.primaryFoldPlacementLocked(primaryFoldWrite{place: 2, unroutedLeaves: 1})
	c.writer.Unlock()
	if need > free || c.options.primaryUnifiedOverlayBytes == 0 {
		t.Fatalf("indexed write needs %d zones, have %d with %d overlay bytes", need, free, c.options.primaryUnifiedOverlayBytes)
	}
}
