package driver

import (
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
func trimSpillRegion(file *os.File, region txSpillMapping) {
	if len(region.mem) == 0 {
		return
	}
	prot := unix.PROT_READ
	if region.writable {
		prot |= unix.PROT_WRITE
	}
	_, _ = unix.MmapPtr(int(file.Fd()), int64(region.off), unsafe.Pointer(unsafe.SliceData(region.mem)),
		uintptr(len(region.mem)), prot, unix.MAP_SHARED|unix.MAP_FIXED)
}

// discardSpillPages drops a scratch region's pages, dirty ones included,
// without writing them back.
func discardSpillPages(mem []byte) {
	if len(mem) != 0 {
		_ = unix.Msync(mem, unix.MS_KILLPAGES)
	}
}
