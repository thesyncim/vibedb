//go:build !darwin && !linux

// Package pageio provides OS-level file preallocation and durability sync
// primitives with zero internal repository dependencies.
package pageio

import "os"

// PreallocateFile is a no-op on platforms without F_PREALLOCATE or fallocate.
func PreallocateFile(f *os.File, minBytes int64) error {
	return nil
}

// PreallocateFileFromSize is a no-op on platforms without F_PREALLOCATE or fallocate.
func PreallocateFileFromSize(f *os.File, currentSize, minBytes int64) error {
	return nil
}
