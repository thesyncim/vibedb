//go:build !darwin && !linux

package storeio

import (
	"os"

	"github.com/thesyncim/vibekit/pageio"
)

// PreallocateFile is a no-op on platforms without F_PREALLOCATE or fallocate.
// Delegates to internal/pageio.
func PreallocateFile(f *os.File, minBytes int64) error {
	return pageio.PreallocateFile(f, minBytes)
}

func preallocatePortableFile(file *os.File, target int64) error {
	return growPortableFile(file, target)
}
