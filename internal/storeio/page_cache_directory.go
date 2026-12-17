package storeio

import (
	"sync/atomic"
	"unsafe"
)

// Every directory region has the same lifetime. Keep them together on the
// pointer-free Go heap. A lock-free validator may still be reading a stale
// frame hint after Close, so the directory must outlive the mmap payload.
type pageCacheDirectory struct {
	words  []atomic.Uint64
	offset int
}

// Use whole 8-byte words for alignment, including on 32-bit systems. The
// dry run and binding pass share the exact same layout. normalized bounds
// the number of slots by MaxInt/PageSize. Even the smallest physical page
// exceeds the sum of all per-slot metadata and alignment padding.
func cacheRegion[T pageCacheFrame | atomic.Uint32 | uint32 | uint64 | uint16 | pageCacheBlockLink | pageCacheBlockClass](d *pageCacheDirectory, count int) []T {
	var element T
	start := d.offset
	d.offset += (int(unsafe.Sizeof(element))*count + 7) / 8
	if d.words == nil {
		return nil
	}
	region := d.words[start:d.offset:d.offset]
	return unsafe.Slice((*T)(unsafe.Pointer(unsafe.SliceData(region))), count)
}

func (c *PageCache) initDirectory(slots, span int) {
	zones := (slots + span - 1) / span
	tableSize := 2
	for tableSize < slots*2 {
		tableSize <<= 1
	}
	layout := func(d *pageCacheDirectory) {
		c.frames = cacheRegion[pageCacheFrame](d, slots)
		c.table = cacheRegion[atomic.Uint32](d, tableSize)
		c.dirtyFrames = cacheRegion[uint32](d, slots)[:0]
		c.dirtyZoneSlots = cacheRegion[uint16](d, zones)
		c.dirtyOpenZones = cacheRegion[uint64](d, (zones+63)/64)
		c.evictionScratch = cacheRegion[uint32](d, span)
		c.blocks.heads = cacheRegion[uint32](d, int(pageCacheBlockClassCount)*span)
		c.blocks.links = cacheRegion[pageCacheBlockLink](d, slots)
		c.blocks.zoneClasses = cacheRegion[pageCacheBlockClass](d, zones)
	}
	var size pageCacheDirectory
	layout(&size)
	layout(&pageCacheDirectory{words: make([]atomic.Uint64, size.offset)})
	c.blocks.init(span)
}
