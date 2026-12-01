package storeio

import "testing"

func TestGenerationMigrationSourceCatalogExtentCoversTheCatalogRun(t *testing.T) {
	m := GenerationMigrationManifest{
		SourceGeneration:   7,
		SourceCatalogHead:  PageRef{Offset: 64 << 10, LogicalID: 4, Generation: 7, Length: 4096, Kind: PageCatalogSegment},
		SourceCatalogBytes: PageCatalogCanonicalHeaderSize,
	}
	extent, ok, err := GenerationMigrationSourceCatalogExtent(m, 4096)
	if err != nil || !ok {
		t.Fatalf("extent: %+v ok=%v err=%v", extent, ok, err)
	}
	if extent.Offset != m.SourceCatalogHead.Offset || extent.Length != 4096 {
		t.Fatalf("extent = %+v", extent)
	}
	m.SourceCatalogHead, m.SourceCatalogBytes = PageRef{}, 0
	if _, ok, err := GenerationMigrationSourceCatalogExtent(m, 4096); err != nil || ok {
		t.Fatalf("absent catalog: ok=%v err=%v", ok, err)
	}
}
