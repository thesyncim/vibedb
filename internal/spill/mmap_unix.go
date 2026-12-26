//go:build unix

package spill

import (
	"sync"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/unix"
)

const supported = true

// addressPool holds address ranges of retired mappings, keyed by length. A
// retired range is never unmapped: its file pages are replaced by read-only
// anonymous zero pages, so a slice that wrongly outlives its File reads
// zeros instead of faulting, and the range is reused by the next mapping of
// the same length. Retained address space is the process's peak concurrent
// mapping, not its lifetime total.
var addressPool struct {
	sync.Mutex
	free     map[int][]uintptr
	retained atomic.Uint64
}

// RetainedAddressBytes returns the total virtual address bytes currently
// parked in the retired-mapping address pool (read-only anonymous zero pages).
func RetainedAddressBytes() uint64 {
	return addressPool.retained.Load()
}

// mapRegion maps length bytes of file at offset read-only and shared. Pages
// written with pwrite are visible through the mapping immediately; the
// mapping itself is never written, so a full disk surfaces as a pwrite
// error rather than a fault.
func mapRegion(file *fileHandle, offset uint64, length int) ([]byte, error) {
	var addr unsafe.Pointer
	flags := unix.MAP_SHARED
	addressPool.Lock()
	if list := addressPool.free[length]; len(list) > 0 {
		addr = unsafe.Pointer(list[len(list)-1])
		addressPool.free[length] = list[:len(list)-1]
		addressPool.retained.Add(uint64(-length))
		flags |= unix.MAP_FIXED
	}
	addressPool.Unlock()
	ptr, err := unix.MmapPtr(int(file.Fd()), int64(offset), addr, uintptr(length), unix.PROT_READ, flags)
	if err != nil {
		if addr != nil {
			releaseAddress(addr, length)
		}
		return nil, err
	}
	if addr != nil && ptr != addr {
		_ = unix.Munmap(unsafe.Slice((*byte)(ptr), length))
		releaseAddress(addr, length)
		return nil, unix.EINVAL
	}
	return unsafe.Slice((*byte)(ptr), length), nil
}

// retireRegion drops region's file pages and parks its address range.
// Returns true if the file mapping was successfully replaced.
func retireRegion(region []byte) bool {
	if len(region) == 0 {
		return true
	}
	addr := unsafe.Pointer(unsafe.SliceData(region))
	if _, err := unix.MmapPtr(-1, 0, addr, uintptr(len(region)), unix.PROT_READ,
		unix.MAP_PRIVATE|unix.MAP_ANON|unix.MAP_FIXED); err != nil {
		return false
	}
	releaseAddress(addr, len(region))
	return true
}

func releaseAddress(addr unsafe.Pointer, length int) {
	addressPool.Lock()
	if addressPool.free == nil {
		addressPool.free = make(map[int][]uintptr)
	}
	addressPool.free[length] = append(addressPool.free[length], uintptr(addr))
	addressPool.retained.Add(uint64(length))
	addressPool.Unlock()
}
