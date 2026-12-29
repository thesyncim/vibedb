package storeio

import (
	"fmt"
	"os"
)

func AppendGenerationMigrationStagingRetirements(
	dst []FreeExtent, file *os.File, manifest GenerationMigrationManifest,
	scratch []byte, retiredGeneration uint64,
) ([]FreeExtent, error) {
	if retiredGeneration == 0 {
		return dst, fmt.Errorf("%w: abandoned migration retirement", ErrInvalidWrite)
	}
	return appendStagingChainExtents(dst, file, manifest, scratch, "abandoned migration retirement", 0, retiredGeneration)
}
