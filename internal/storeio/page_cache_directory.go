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
func cacheRegion[T pageCacheFrame | atomic.Uint32 | uint32 | uint64 | uint16 | uint8 | pageCacheBlockLink[uint16] | pageCacheBlockLink[uint32] | pageCacheBlockClass](d *pageCacheDirectory, count int) []T {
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
	c.frameCount = slots
	if slots > frameBlockSize {
		c.frameBlocks = make([]atomic.Pointer[pageCacheFrameBlock], (slots-1)/frameBlockSize)
	}
	zones := (slots + span - 1) / span
	tableSize := 2
	for tableSize < slots*2 {
		tableSize <<= 1
	}
	layout := func(d *pageCacheDirectory) {
		c.firstFrames = cacheRegion[pageCacheFrame](d, min(slots, frameBlockSize))
		c.table = cacheRegion[atomic.Uint32](d, tableSize)
		c.dirtyFrames = cacheRegion[uint32](d, slots)[:0]
		c.dirtyZoneSlots = cacheRegion[uint16](d, zones)
		c.dirtyOpenZones = cacheRegion[uint64](d, (zones+63)/64)
		c.evictionScratch = cacheRegion[uint32](d, span)
		c.blocks.heads = cacheRegion[uint32](d, int(pageCacheBlockClassCount)*span)
		c.blocks.spans = cacheRegion[uint8](d, slots)
		if slots <= 1<<16-1 {
			c.blocks.narrow = cacheRegion[pageCacheBlockLink[uint16]](d, slots)
		} else {
			c.blocks.wide = cacheRegion[pageCacheBlockLink[uint32]](d, slots)
		}
		c.blocks.zoneClasses = cacheRegion[pageCacheBlockClass](d, zones)
	}
	var size pageCacheDirectory
	layout(&size)
	layout(&pageCacheDirectory{words: make([]atomic.Uint64, size.offset)})
	c.blocks.init(span)
}

// A small table can have a large residency budget. Reserve only the first
// block at open, then publish stable, pointer-free blocks on demand. A
// stale pin hint may still be in flight after Close, so never recycle a
// block or derive its lifetime from that of the mapped payload.
const frameBlockSize = 256

type pageCacheFrameBlock [frameBlockSize]pageCacheFrame

// residentFrame is also used for untrusted hints. A hint cannot force
// an unused block into RAM.
func (c *PageCache) residentFrame(i int) *pageCacheFrame {
	if i < len(c.firstFrames) {
		return &c.firstFrames[i]
	}
	block := c.frameBlocks[i/frameBlockSize-1].Load()
	if block == nil {
		return nil
	}
	return &block[i%frameBlockSize]
}

func (c *PageCache) frameAt(i int) *pageCacheFrame {
	if frame := c.residentFrame(i); frame != nil {
		return frame
	}
	block := installFrameBlock(&c.frameBlocks[i/frameBlockSize-1])
	return &block[i%frameBlockSize]
}

// Publish once even when a reservation races a committer lookup.
func installFrameBlock(slot *atomic.Pointer[pageCacheFrameBlock]) *pageCacheFrameBlock {
	b := new(pageCacheFrameBlock)
	if !slot.CompareAndSwap(nil, b) {
		return slot.Load()
	}
	return b
}
