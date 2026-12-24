//go:build !darwin && !linux

package storeio

import "os"

// PreallocateFile is a no-op on platforms without F_PREALLOCATE or fallocate.
func PreallocateFile(f *os.File, minBytes int64) error {
	return nil
}
