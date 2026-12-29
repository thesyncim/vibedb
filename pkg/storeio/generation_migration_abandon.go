package storeio

import (
	"fmt"
	"os"
)

// AppendGenerationMigrationStagingRetirements collects complete abandoned
// reservations. It is valid only before target-root publication, when every
// byte in each extent (including its chain link) remains unreachable.
func AppendGenerationMigrationStagingRetirements(
	dst []FreeExtent, file *os.File, manifest GenerationMigrationManifest,
	scratch []byte, retiredGeneration uint64,
) ([]FreeExtent, error) {
	if retiredGeneration == 0 {
		return dst, fmt.Errorf("%w: abandoned migration retirement", ErrInvalidWrite)
	}
	err := walkGenerationMigrationStagingChain(
		file, manifest, scratch, "abandoned migration retirement", 0,
		func(_ PageRef, view GenerationMigrationStagingChainPageView) error {
			it := view.Iterator()
			for {
				extent, ok := it.Next()
				if !ok {
					return nil
				}
				dst = append(dst, FreeExtent{
					Offset: extent.Offset, Length: extent.Length,
					RetiredGeneration: retiredGeneration,
				})
			}
		},
	)
	return dst, err
}
