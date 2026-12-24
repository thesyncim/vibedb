//go:build !darwin && !linux

package storeio

import (
	"os"

	"github.com/thesyncim/vibedb/internal/pageio"
)

// PreallocateFile is a no-op on platforms without F_PREALLOCATE or fallocate.
// Delegates to internal/pageio.
func PreallocateFile(f *os.File, minBytes int64) error {
	return pageio.PreallocateFile(f, minBytes)
}
