package storeio

import "fmt"

// GenerationMigrationSourceCatalogExtent reconstructs the old schema/index
// catalog's contiguous physical run from the immutable source lineage. It goes
// on the retirement list only when the target replaces the catalog.
func GenerationMigrationSourceCatalogExtent(
	manifest GenerationMigrationManifest,
	pageSize uint32,
) (FreeExtent, bool, error) {
	if pageSize == 0 {
		return FreeExtent{}, false, fmt.Errorf("%w: catalog retirement page size", ErrInvalidWrite)
	}
	if manifest.SourceCatalogHead == (PageRef{}) {
		if manifest.SourceCatalogBytes != 0 {
			return FreeExtent{}, false, fmt.Errorf("%w: catalog retirement shape", ErrInvalidWrite)
		}
		return FreeExtent{}, false, nil
	}
	segments := pageCatalogSegmentCountFor(manifest.SourceCatalogBytes, pageSize)
	if segments == 0 || manifest.SourceCatalogHead.Length != pageSize {
		return FreeExtent{}, false, fmt.Errorf("%w: catalog retirement shape", ErrInvalidWrite)
	}
	length := uint64(segments) * uint64(pageSize)
	if manifest.SourceCatalogHead.Offset > ^uint64(0)-length {
		return FreeExtent{}, false, fmt.Errorf("%w: catalog retirement overflow", ErrInvalidWrite)
	}
	return FreeExtent{Offset: manifest.SourceCatalogHead.Offset, Length: length}, true, nil
}
