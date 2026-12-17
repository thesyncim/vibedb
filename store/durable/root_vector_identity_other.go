//go:build !linux && !darwin

package durable

import (
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func (c *ExactRootVectorCheckpoint) verifySidecar() (int64, error) {
	descriptor, err := c.file.Stat()
	if err != nil {
		return 0, err
	}
	entry, err := os.Lstat(c.path)
	if err != nil {
		return 0, err
	}
	if !descriptor.Mode().IsRegular() || !entry.Mode().IsRegular() ||
		!os.SameFile(descriptor, entry) || !os.SameFile(descriptor, c.fileInfo) {
		return 0, fmt.Errorf("%w: sidecar entry changed", storeio.ErrRootVectorCorrupt)
	}
	return descriptor.Size(), nil
}
