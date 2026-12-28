package store

// Online builds need exact per-chunk coverage until they become Ready. A flat
// []uint64 is ideal for dense ids but makes a sparse historical high-water mark
// retain memory after deletes. Coverage is therefore paged by 4,096 chunk ids:
// dense pages still cost one bit per id, absent address ranges cost nothing,
// and an empty page is removed immediately. Ready builds discard the structure
// entirely and use storeIndexBuild.all.

const (
	storeCoveragePageShift   = 12
	storeCoverageLinearLimit = 8
	storeCoverageMinSlots    = 32
)

type storeCoveragePage struct {
	words [1 << (storeCoveragePageShift - 6)]uint64
	bits  uint16
}

// storeCoverage tracks online-index chunk coverage using parallel pointer-free
// slices (pageIDs, pages) plus an open-addressed slot index (1-based into
// pages; 0 = empty) allocated only once more than storeCoverageLinearLimit
// pages are live.
type storeCoverage struct {
	pageIDs []uint32
	pages   []storeCoveragePage
	slots   []uint32
}

func (c storeCoverage) findPage(pageID uint32) int {
	if len(c.slots) == 0 {
		for i, id := range c.pageIDs {
			if id == pageID {
				return i
			}
		}
		return -1
	}
	mask := uint64(len(c.slots) - 1)
	for slot := storeIDHash(pageID) & mask; ; slot = (slot + 1) & mask {
		ref := c.slots[slot]
		if ref == 0 {
			return -1
		}
		idx := int(ref - 1)
		if c.pageIDs[idx] == pageID {
			return idx
		}
	}
}

func (c *storeCoverage) growSlots(capacity int) {
	slots := make([]uint32, capacity)
	mask := uint64(capacity - 1)
	for i, id := range c.pageIDs {
		slot := storeIDHash(id) & mask
		for slots[slot] != 0 {
			slot = (slot + 1) & mask
		}
		slots[slot] = uint32(i + 1)
	}
	c.slots = slots
}

func (c *storeCoverage) setSlotRef(pageID uint32, idx int) {
	mask := uint64(len(c.slots) - 1)
	for slot := storeIDHash(pageID) & mask; ; slot = (slot + 1) & mask {
		ref := c.slots[slot]
		if c.pageIDs[ref-1] == pageID {
			c.slots[slot] = uint32(idx + 1)
			return
		}
	}
}

func (c storeCoverage) has(id uint32) bool {
	idx := c.findPage(id >> storeCoveragePageShift)
	if idx < 0 {
		return false
	}
	page := &c.pages[idx]
	return page.words[(id>>6)&(uint32(len(page.words))-1)]&(uint64(1)<<(id&63)) != 0
}

func (c *storeCoverage) mark(id uint32) bool {
	pageID := id >> storeCoveragePageShift
	idx := c.findPage(pageID)
	if idx < 0 {
		if len(c.slots) == 0 && len(c.pageIDs) >= storeCoverageLinearLimit {
			c.growSlots(storeCoverageMinSlots)
		} else if len(c.slots) != 0 && (len(c.pageIDs)+1)*4 > len(c.slots)*3 {
			c.growSlots(len(c.slots) * 2)
		}
		idx = len(c.pages)
		c.pageIDs = append(c.pageIDs, pageID)
		c.pages = append(c.pages, storeCoveragePage{})
		if len(c.slots) != 0 {
			mask := uint64(len(c.slots) - 1)
			slot := storeIDHash(pageID) & mask
			for c.slots[slot] != 0 {
				slot = (slot + 1) & mask
			}
			c.slots[slot] = uint32(idx + 1)
		}
	}
	page := &c.pages[idx]
	word := &page.words[(id>>6)&(uint32(len(page.words))-1)]
	mask := uint64(1) << (id & 63)
	if *word&mask != 0 {
		return false
	}
	*word |= mask
	page.bits++
	return true
}

func (c *storeCoverage) unmark(id uint32) bool {
	pageID := id >> storeCoveragePageShift
	idx := c.findPage(pageID)
	if idx < 0 {
		return false
	}
	page := &c.pages[idx]
	word := &page.words[(id>>6)&(uint32(len(page.words))-1)]
	mask := uint64(1) << (id & 63)
	if *word&mask == 0 {
		return false
	}
	*word &^= mask
	page.bits--
	if page.bits == 0 {
		if len(c.slots) != 0 {
			slotMask := uint64(len(c.slots) - 1)
			delSlot := uint64(0)
			for slot := storeIDHash(pageID) & slotMask; ; slot = (slot + 1) & slotMask {
				if int(c.slots[slot]-1) == idx {
					delSlot = slot
					break
				}
			}
			// Backward-shift deletion keeps probe chains contiguous with zero tombstones.
			hole := delSlot
			scan := delSlot
			for {
				scan = (scan + 1) & slotMask
				ref := c.slots[scan]
				if ref == 0 {
					c.slots[hole] = 0
					break
				}
				home := storeIDHash(c.pageIDs[ref-1]) & slotMask
				if (hole-home)&slotMask < (scan-home)&slotMask {
					c.slots[hole] = ref
					hole = scan
				}
			}
		}
		last := len(c.pageIDs) - 1
		movedID := c.pageIDs[last]
		if idx != last {
			c.pageIDs[idx] = movedID
			c.pages[idx] = c.pages[last]
			if len(c.slots) != 0 {
				c.setSlotRef(movedID, idx)
			}
		}
		c.pages[last] = storeCoveragePage{}
		c.pageIDs = c.pageIDs[:last]
		c.pages = c.pages[:last]
		if len(c.pageIDs) == 0 {
			c.pageIDs = nil
			c.pages = nil
			c.slots = nil
		}
	}
	return true
}
