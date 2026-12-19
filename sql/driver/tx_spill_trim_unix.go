//go:build unix && !darwin

package driver

import "golang.org/x/sys/unix"

// trimSpillRegion releases region's resident pages without invalidating it.
// For a shared file mapping MADV_DONTNEED only drops the page-table entries;
// the next read faults the bytes back in from the page cache.
func trimSpillRegion(region []byte) {
	if len(region) != 0 {
		_ = unix.Madvise(region, unix.MADV_DONTNEED)
	}
}
