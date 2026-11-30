//go:build !windows

package durable

import "os"

// openTinBaseFile opens a sidecar for reading. POSIX lets the saver rename a
// new sidecar over the name while this handle stays open.
func openTinBaseFile(name string) (*os.File, error) {
	return os.Open(name)
}

// createTinScratchFile creates a compaction scratch base. POSIX lets the
// compactor unlink it while the handle stays open.
func createTinScratchFile(dir, pattern string) (*os.File, error) {
	return os.CreateTemp(dir, pattern)
}
