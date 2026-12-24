//go:build !linux

package pageio

import "os"

// PreallocateExact sets the file size up front via Truncate so subsequent
// positional appends do not extend the file.
func PreallocateExact(file *os.File, size int64) error {
	return file.Truncate(size)
}
