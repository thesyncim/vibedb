//go:build !linux && !darwin

package durable

import (
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func verifyRootVectorEntry(file *os.File, path string, opened os.FileInfo) (int64, error) {
	descriptor, err := file.Stat()
	if err != nil {
		return 0, err
	}
	entry, err := os.Lstat(path)
	if err != nil {
		return 0, err
	}
	if !descriptor.Mode().IsRegular() || !entry.Mode().IsRegular() ||
		!os.SameFile(descriptor, entry) || opened != nil && !os.SameFile(descriptor, opened) {
		return 0, fmt.Errorf("%w: sidecar entry changed", storeio.ErrRootVectorCorrupt)
	}
	return descriptor.Size(), nil
}
