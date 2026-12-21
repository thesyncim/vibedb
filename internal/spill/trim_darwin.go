package spill

import (
	"errors"
	"unsafe"

	"golang.org/x/sys/unix"
)

// trimRegion releases region's resident pages without invalidating it or
// evicting its bytes from the page cache. Darwin ignores MADV_DONTNEED for
// shared file mappings, and MS_INVALIDATE writes dirty pages back and evicts
// them, so every later read went to disk. Mapping the same file range over
// itself drops only the page table entries: views keep their address and
// bytes, and the next read is a page cache hit.
//
// The caller passes only a live region of an open file. A replacement that
// lands anywhere but the region's own address would leave the region
// unmapped, so that is reported and the file is poisoned.
func trimRegion(file *fileHandle, off uint64, region []byte) error {
	if len(region) == 0 {
		return nil
	}
	if file.fd < 0 {
		return errors.New("trim of a closed file")
	}
	addr := unsafe.Pointer(unsafe.SliceData(region))
	ptr, err := unix.MmapPtr(file.fd, int64(off), addr, uintptr(len(region)),
		unix.PROT_READ, unix.MAP_SHARED|unix.MAP_FIXED)
	if err != nil {
		return err
	}
	if ptr != addr {
		return errors.New("trim remapped a region at another address")
	}
	return nil
}
