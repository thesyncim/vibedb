package storeio

import (
	"os"

	"github.com/thesyncim/vibemem/genmigrate"
)

func AppendGenerationMigrationStagingRetirements(
	dst []FreeExtent, file *os.File, manifest GenerationMigrationManifest,
	scratch []byte, retiredGeneration uint64,
) ([]FreeExtent, error) {
	out, err := genmigrate.AppendStagingRetirements(
		dst, file, toGMManifest(manifest), scratch, retiredGeneration, generationMigrationConfig,
	)
	return out, mapGenMigrateErr(err)
}
