package store

// Online builds need exact per-chunk coverage until they become Ready. A flat
// []uint64 is ideal for dense ids but makes a sparse historical high-water mark
// retain memory after deletes. Coverage is therefore paged by 4,096 chunk ids:
// dense pages still cost one bit per id, absent address ranges cost nothing,
// and an empty page is removed immediately. Ready builds discard the structure
// entirely and use storeIndexBuild.all.

const storeCoveragePageShift = 12

type storeCoveragePage struct {
	words [1 << (storeCoveragePageShift - 6)]uint64
	bits  uint16
}

// storeCoverage tracks online-index chunk coverage using a storeIDSet for live
// page IDs paired with a parallel slice of bitmap pages.
type storeCoverage struct {
	ids   storeIDSet
	pages []storeCoveragePage
}

func (c storeCoverage) has(id uint32) bool {
	idx := c.ids.find(id >> storeCoveragePageShift)
	if idx < 0 {
		return false
	}
	page := &c.pages[idx]
	return page.words[(id>>6)&(uint32(len(page.words))-1)]&(uint64(1)<<(id&63)) != 0
}

func (c *storeCoverage) mark(id uint32) bool {
	pageID := id >> storeCoveragePageShift
	idx := c.ids.find(pageID)
	if idx < 0 {
		idx = len(c.pages)
		c.ids.add(pageID)
		c.pages = append(c.pages, storeCoveragePage{})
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
	idx := c.ids.find(pageID)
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
		c.ids.remove(pageID)
		last := len(c.pages) - 1
		if idx != last {
			c.pages[idx] = c.pages[last]
		}
		c.pages[last] = storeCoveragePage{}
		c.pages = c.pages[:last]
		if len(c.pages) == 0 {
			c.ids = storeIDSet{}
			c.pages = nil
		}
	}
	return true
}
