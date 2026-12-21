//go:build unix && !darwin

package driver

import (
	"os"

	"golang.org/x/sys/unix"
)

// trimSpillRegion releases region's resident pages without invalidating it.
// For a shared file mapping MADV_DONTNEED only drops the page-table entries
// (dirty state moves to the page cache); the next read faults the bytes back
// in from the page cache.
func trimSpillRegion(_ *os.File, region txSpillMapping) error {
	if len(region.mem) != 0 {
		// Advice only: a refusal leaves the mapping intact.
		_ = unix.Madvise(region.mem, unix.MADV_DONTNEED)
	}
	return nil
}

// discardSpillPages drops a scratch region's pages. Punching the range, which
// follows, removes them from the page cache without writing them back.
func discardSpillPages([]byte) {}
