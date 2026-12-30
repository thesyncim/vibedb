package storeio

import "github.com/thesyncim/vibemem/genmigrate"

// GenerationMigrationSourceCatalogExtent reconstructs the old schema/index
// catalog's contiguous physical run from the immutable source lineage. It goes
// on the retirement list only when the target replaces the catalog.
func GenerationMigrationSourceCatalogExtent(
	manifest GenerationMigrationManifest,
	pageSize uint32,
) (FreeExtent, bool, error) {
	extent, ok, err := genmigrate.SourceCatalogExtent(
		toGMManifest(manifest), pageSize, pageCatalogSegmentCountFor,
	)
	return extent, ok, mapGenMigrateErr(err)
}
