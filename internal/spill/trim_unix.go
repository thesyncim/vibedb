//go:build unix && !darwin

package spill

import "golang.org/x/sys/unix"

// trimRegion releases region's resident pages without invalidating it. For
// a shared file mapping MADV_DONTNEED only drops the page-table entries; the
// next read faults the bytes back in from the page cache.
func trimRegion(_ *fileHandle, _ uint64, region []byte) error {
	if len(region) != 0 {
		_ = unix.Madvise(region, unix.MADV_DONTNEED)
	}
	return nil
}
