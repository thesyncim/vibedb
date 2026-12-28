//go:build unix

package driver

import (
	"errors"
	"os"
	"sync"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/memlife"
	"golang.org/x/sys/unix"
)

// txSpillSupported reports whether this platform can back a transaction write
// set with a file. Elsewhere the write set stays on the heap.
const txSpillSupported = true

// spillAddressPool holds address ranges of retired spill mappings, keyed by
// length. A retired range is never unmapped: its file pages are replaced by
// read-only anonymous zero pages, so a slice that wrongly outlives its
// transaction reads zeros instead of faulting, and the range is reused by the
// next mapping of the same length. Retained address space is therefore the
// process's peak concurrent spill mapping, not its lifetime total.
type spillAddrBucket struct {
	length int
	addrs  []unsafe.Pointer
}

var spillAddressPool struct {
	sync.Mutex
	free []spillAddrBucket
}

func appendSpillAddr(buckets *[]spillAddrBucket, length int, addr unsafe.Pointer) {
	s := *buckets
	for i := range s {
		if s[i].length == length {
			s[i].addrs = append(s[i].addrs, addr)
			return
		}
	}
	*buckets = append(s, spillAddrBucket{length: length, addrs: []unsafe.Pointer{addr}})
}

// mapSpillRegion maps length bytes of file at offset shared, read-only unless
// writable. Pages written with pwrite are visible through the mapping
// immediately. A writable mapping is made only over allocated blocks, so a
// full disk surfaces as an allocation or pwrite error rather than a fault.
func mapSpillRegion(file *os.File, offset uint64, length int, writable bool) ([]byte, error) {
	var addr unsafe.Pointer
	flags := unix.MAP_SHARED
	prot := unix.PROT_READ
	if writable {
		prot |= unix.PROT_WRITE
	}
	spillAddressPool.Lock()
	for i := range spillAddressPool.free {
		if spillAddressPool.free[i].length == length && len(spillAddressPool.free[i].addrs) > 0 {
			last := len(spillAddressPool.free[i].addrs) - 1
			addr = spillAddressPool.free[i].addrs[last]
			spillAddressPool.free[i].addrs = spillAddressPool.free[i].addrs[:last]
			flags |= unix.MAP_FIXED
			break
		}
	}
	spillAddressPool.Unlock()
	ptr, err := unix.MmapPtr(int(file.Fd()), int64(offset), addr, uintptr(length), prot, flags)
	if err != nil {
		if addr != nil {
			releaseSpillAddress(addr, length)
		}
		return nil, err
	}
	if addr == nil && length > 0 {
		memlife.AddLive(memlife.TagSpill, uint64(length))
	}
	return unsafe.Slice((*byte)(ptr), length), nil
}

// retireSpillRegion drops region's file pages and parks its address range for
// reuse. A failure to replace the pages leaves the file mapping in place,
// which is still memory-safe; the range is then simply not reused.
func retireSpillRegion(region []byte) {
	if len(region) == 0 {
		return
	}
	addr := unsafe.Pointer(unsafe.SliceData(region))
	prot := unix.PROT_READ
	if txSpillPoisonRetired {
		prot = unix.PROT_NONE
	}
	_, err := unix.MmapPtr(-1, 0, addr, uintptr(len(region)), prot,
		unix.MAP_PRIVATE|unix.MAP_ANON|unix.MAP_FIXED)
	if err != nil || txSpillPoisonRetired {
		return
	}
	releaseSpillAddress(addr, len(region))
}

// txSpillPoisonRetired, set by tests, makes retired ranges unreadable and
// never reused, so a view that outlives its mapping faults at once instead of
// reading zeros or a later mapping's bytes.
var txSpillPoisonRetired bool

func releaseSpillAddress(addr unsafe.Pointer, length int) {
	spillAddressPool.Lock()
	appendSpillAddr(&spillAddressPool.free, length, addr)
	spillAddressPool.Unlock()
}

// DrainSpillAddressPool unmaps all retired virtual address ranges cached in
// spillAddressPool and decrements memlife.TagSpill only for ranges whose OS
// munmap succeeds.
func DrainSpillAddressPool() error {
	spillAddressPool.Lock()
	pending := spillAddressPool.free
	spillAddressPool.free = nil
	spillAddressPool.Unlock()

	if len(pending) == 0 {
		return nil
	}
	var result error
	var failed []spillAddrBucket
	for _, b := range pending {
		for _, addr := range b.addrs {
			if err := unix.MunmapPtr(addr, uintptr(b.length)); err != nil {
				result = errors.Join(result, err)
				appendSpillAddr(&failed, b.length, addr)
				continue
			}
			if b.length > 0 {
				memlife.SubLive(memlife.TagSpill, uint64(b.length))
			}
		}
	}
	if len(failed) > 0 {
		spillAddressPool.Lock()
		if len(spillAddressPool.free) == 0 {
			spillAddressPool.free = failed
		} else {
			for _, b := range failed {
				for _, addr := range b.addrs {
					appendSpillAddr(&spillAddressPool.free, b.length, addr)
				}
			}
		}
		spillAddressPool.Unlock()
	}
	return result
}
