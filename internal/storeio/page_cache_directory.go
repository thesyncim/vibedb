package storeio

import (
	"sync/atomic"
)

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
	// Every directory slice lives on the pointer-free Go heap so lock-free
	// validators reading a stale frame hint after Close never touch unmapped
	// memory.
	c.firstFrames = make([]pageCacheFrame, min(slots, frameBlockSize))
	c.table = make([]atomic.Uint32, tableSize)
	c.dirtyFrames = make([]uint32, 0, min(slots, frameBlockSize))
	c.dirtyZoneSlots = make([]uint16, zones)
	c.dirtyOpenZones = make([]uint64, (zones+63)/64)
	c.evictionScratch = make([]uint32, span)
	c.blocks.heads = make([]uint32, int(pageCacheBlockClassCount)*span)
	c.blocks.spans = make([]uint8, slots)
	if slots <= 1<<16-1 {
		c.blocks.narrow = make([]pageCacheBlockLink[uint16], slots)
	} else {
		c.blocks.wide = make([]pageCacheBlockLink[uint32], slots)
	}
	c.blocks.zoneClasses = make([]pageCacheBlockClass, zones)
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
