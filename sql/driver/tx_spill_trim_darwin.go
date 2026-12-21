package driver

import (
	"errors"
	"os"
	"unsafe"

	"golang.org/x/sys/unix"
)

// trimSpillRegion releases region's resident pages without invalidating it or
// evicting its bytes from the page cache. Darwin ignores MADV_DONTNEED for
// shared file mappings, and MS_INVALIDATE writes dirty pages back and evicts
// them, so every later read is a disk read. Mapping the same file range over
// itself drops the process's page table entries and nothing else: a view
// keeps its address and its bytes, and the next read is a page cache hit.
//
// A replacement that fails or lands anywhere but the region's own address
// may leave the region unmapped, so it is reported and the caller poisons
// the spill.
func trimSpillRegion(file *os.File, region txSpillMapping) error {
	if len(region.mem) == 0 {
		return nil
	}
	prot := unix.PROT_READ
	if region.writable {
		prot |= unix.PROT_WRITE
	}
	addr := unsafe.Pointer(unsafe.SliceData(region.mem))
	ptr, err := unix.MmapPtr(int(file.Fd()), int64(region.off), addr,
		uintptr(len(region.mem)), prot, unix.MAP_SHARED|unix.MAP_FIXED)
	if err != nil {
		return err
	}
	if ptr != addr {
		return errors.New("trim remapped a region at another address")
	}
	return nil
}

// discardSpillPages drops a scratch region's pages, dirty ones included,
// without writing them back.
func discardSpillPages(mem []byte) {
	if len(mem) != 0 {
		_ = unix.Msync(mem, unix.MS_KILLPAGES)
	}
}
