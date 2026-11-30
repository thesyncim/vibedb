//go:build !windows

package durable

import "os"

// openTinBaseFile opens a sidecar for reading. POSIX lets the saver rename a
// new sidecar over the name while this handle stays open.
func openTinBaseFile(name string) (*os.File, error) {
	return os.Open(name)
}

// replaceTinSidecar atomically renames a written sidecar over path, which
// open handles may still read.
func replaceTinSidecar(tmp, path string) error {
	return os.Rename(tmp, path)
}

// createTinScratchFile creates a compaction scratch base. POSIX lets the
// compactor unlink it while the handle stays open.
func createTinScratchFile(dir, pattern string) (*os.File, error) {
	return os.CreateTemp(dir, pattern)
}
