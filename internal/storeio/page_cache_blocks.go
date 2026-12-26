package storeio

import "math/bits"

const pageCacheNoBlock = ^uint32(0)

const smallLargeBoundary = 4

type pageCacheBlockClass uint8

const (
	pageCacheBlockUnassigned pageCacheBlockClass = iota
	pageCacheBlockSmall
	pageCacheBlockLarge
	pageCacheBlockClassCount
)

// Links are one-based so zero means absent at either width. A cache
// with 65,535 slots can represent its last slot as 65,535.
type pageCacheBlockLink[T uint16 | uint32] struct {
	next, prev T
}

const (
	pageCacheBlockDirShift = 8
	pageCacheBlockDirSize  = 1 << pageCacheBlockDirShift
	pageCacheBlockDirMask  = pageCacheBlockDirSize - 1
)

type pageCacheBlockNarrow struct {
	spans [pageCacheBlockDirSize]uint8
	links [pageCacheBlockDirSize]pageCacheBlockLink[uint16]
}

type pageCacheBlockWide struct {
	spans [pageCacheBlockDirSize]uint8
	links [pageCacheBlockDirSize]pageCacheBlockLink[uint32]
}

// pageCacheBlocks is a bounded exact-span run allocator for the cache arena.
// Free runs never cross max-page-sized zone boundaries. Each zone's runs live
// in exact-length lists belonging to the zone's current size class.
//
// Backing span and link arrays are partitioned into lazy 256-slot blocks and
// zones are seeded on demand so a small table sharing a large ResidentBytes
// budget allocates only the directory blocks it actually touches.
type pageCacheBlocks struct {
	// heads is class-major: each class owns one intrusive free-list head for
	// every exact run length from one through zoneSlots.
	heads []uint32
	// Exactly one block slice is non-nil based on isWide. Blocks start nil and
	// are allocated when a zone inside that 256-slot range is first seeded.
	narrowBlocks     []*pageCacheBlockNarrow
	wideBlocks       []*pageCacheBlockWide
	zoneClasses      []pageCacheBlockClass
	zoneSeeded       []uint64
	zoneSeededInline uint64
	totalSlots       uint32
	zoneSlots        uint32
	fullZones        uint32
	nextFreeZone     uint32
	zoneShift        uint8
	tailSize         uint8
	isWide           bool
	crossClassTakes  uint64
}

func (b *pageCacheBlocks) init(slots, maxSpan int) {
	b.totalSlots = uint32(slots)
	b.zoneSlots = uint32(maxSpan)
	b.zoneShift = uint8(bits.TrailingZeros32(uint32(maxSpan)))
	b.fullZones = uint32(slots) >> b.zoneShift
	b.tailSize = uint8(slots & (maxSpan - 1))
	b.nextFreeZone = 0
	b.isWide = slots > 1<<16-1
	b.crossClassTakes = 0

	zones := (slots + maxSpan - 1) / maxSpan
	blockCount := (slots + pageCacheBlockDirSize - 1) / pageCacheBlockDirSize

	b.heads = make([]uint32, int(pageCacheBlockClassCount)*maxSpan)
	for index := range b.heads {
		b.heads[index] = pageCacheNoBlock
	}
	if !b.isWide {
		b.narrowBlocks = make([]*pageCacheBlockNarrow, blockCount)
		b.wideBlocks = nil
	} else {
		b.narrowBlocks = nil
		b.wideBlocks = make([]*pageCacheBlockWide, blockCount)
	}
	b.zoneClasses = make([]pageCacheBlockClass, zones)
	if zones <= 64 {
		b.zoneSeeded = nil
		b.zoneSeededInline = 0
	} else {
		b.zoneSeeded = make([]uint64, (zones+63)/64)
		b.zoneSeededInline = 0
	}
}

func (b *pageCacheBlocks) isZoneSeeded(zone uint32) bool {
	if b.zoneSeeded == nil {
		return b.zoneSeededInline&(uint64(1)<<zone) != 0
	}
	return b.zoneSeeded[zone>>6]&(uint64(1)<<(zone&63)) != 0
}

func (b *pageCacheBlocks) seedZone(zone uint32) {
	start := zone * b.zoneSlots
	end := min(start+b.zoneSlots, b.totalSlots)
	if b.zoneSeeded == nil {
		b.zoneSeededInline |= uint64(1) << zone
	} else {
		b.zoneSeeded[zone>>6] |= uint64(1) << (zone & 63)
	}
	b.ensureBlock(start)
	if end > start+1 {
		b.ensureBlock(end - 1)
	}
	b.add(start, uint8(end-start))
}

func (b *pageCacheBlocks) ensureBlock(index uint32) {
	bi := index >> pageCacheBlockDirShift
	if !b.isWide {
		if b.narrowBlocks[bi] == nil {
			b.narrowBlocks[bi] = new(pageCacheBlockNarrow)
		}
		return
	}
	if b.wideBlocks[bi] == nil {
		b.wideBlocks[bi] = new(pageCacheBlockWide)
	}
}

func (b *pageCacheBlocks) spanAt(index uint32) uint8 {
	if !b.isWide {
		if block := b.narrowBlocks[index>>pageCacheBlockDirShift]; block != nil {
			return block.spans[index&pageCacheBlockDirMask]
		}
		return 0
	}
	if block := b.wideBlocks[index>>pageCacheBlockDirShift]; block != nil {
		return block.spans[index&pageCacheBlockDirMask]
	}
	return 0
}

func (b *pageCacheBlocks) setSpan(index uint32, span uint8) {
	if !b.isWide {
		b.narrowBlocks[index>>pageCacheBlockDirShift].spans[index&pageCacheBlockDirMask] = span
		return
	}
	b.wideBlocks[index>>pageCacheBlockDirShift].spans[index&pageCacheBlockDirMask] = span
}

func (b *pageCacheBlocks) allocatedBlocks() int {
	n := 0
	if !b.isWide {
		for _, blk := range b.narrowBlocks {
			if blk != nil {
				n++
			}
		}
		return n
	}
	for _, blk := range b.wideBlocks {
		if blk != nil {
			n++
		}
	}
	return n
}

// take removes the lowest-address part of the first available exact-size run.
// Class order remains matching, unassigned, then the other assigned class.
func (b *pageCacheBlocks) take(span int) (int, bool) {
	if b == nil || span <= 0 || span > int(b.zoneSlots) {
		return 0, false
	}
	class := pageCacheBlockClassForSpan(span)
	want := uint8(span)
	index, runSpan, ok := b.takeClass(class, want)
	if !ok {
		index, runSpan, ok = b.takeClass(pageCacheBlockUnassigned, want)
		if !ok && b.tailSize != 0 && want <= b.tailSize && !b.isZoneSeeded(b.fullZones) {
			// Match eager seeding: prefer the trailing partial zone for small
			// requests so full zones stay intact for MaxPageSize extents.
			b.seedZone(b.fullZones)
			index, runSpan, ok = b.takeClass(pageCacheBlockUnassigned, want)
		}
		if !ok {
			for b.nextFreeZone < b.fullZones {
				z := b.nextFreeZone
				b.nextFreeZone++
				if !b.isZoneSeeded(z) {
					b.seedZone(z)
					index, runSpan, ok = b.takeClass(pageCacheBlockUnassigned, want)
					break
				}
			}
		}
		if ok {
			b.setZoneClass(index>>b.zoneShift, class)
		}
	}
	if !ok {
		fallback := pageCacheBlockSmall
		if class == pageCacheBlockSmall {
			fallback = pageCacheBlockLarge
		}
		index, runSpan, ok = b.takeClass(fallback, want)
		if !ok {
			return 0, false
		}
		b.crossClassTakes++
	}
	if remainder := runSpan - want; remainder != 0 {
		b.add(index+uint32(span), remainder)
	}
	return int(index), true
}

// takeAt removes the one free quantum at index from the run that holds it and
// returns the run's remainders to their lists. A wholly free zone becomes a
// small-class zone, as take assigns it.
func (b *pageCacheBlocks) takeAt(index int) {
	at := uint32(index)
	zone := at >> b.zoneShift
	if !b.isZoneSeeded(zone) {
		b.seedZone(zone)
	}
	head, span := pageCacheNoBlock, uint8(0)
	for candidate := zone << b.zoneShift; candidate <= at; candidate++ {
		if runSpan := b.spanAt(candidate); runSpan != 0 &&
			candidate+uint32(runSpan) > at {
			head, span = candidate, runSpan
			break
		}
	}
	if head == pageCacheNoBlock {
		panic("storeio: page-cache free-run invariant")
	}
	b.remove(head, span)
	switch b.zoneClasses[zone] {
	case pageCacheBlockUnassigned:
		b.setZoneClass(zone, pageCacheBlockSmall)
	case pageCacheBlockLarge:
		b.crossClassTakes++
	}
	if left := at - head; left != 0 {
		b.add(head, uint8(left))
	}
	if right := head + uint32(span) - at - 1; right != 0 {
		b.add(at+1, uint8(right))
	}
}

// put returns one allocated span and coalesces adjacent free runs within its
// max-page-sized zone. The bounded preceding-run scan is at most zoneSlots
// iterations and avoids a second per-frame metadata array.
func (b *pageCacheBlocks) put(index, span int) {
	current := uint32(index)
	mergedSpan := uint8(span)
	zone := current >> b.zoneShift
	zoneStart := zone << b.zoneShift
	zoneEnd := min(zoneStart+b.zoneSlots, b.totalSlots)

	var previous uint32
	hasPrevious := false
	for candidate := zoneStart; candidate < current; candidate++ {
		candidateSpan := b.spanAt(candidate)
		if candidateSpan != 0 && candidate+uint32(candidateSpan) == current {
			previous = candidate
			hasPrevious = true
			break
		}
	}
	if hasPrevious {
		previousSpan := b.spanAt(previous)
		b.remove(previous, previousSpan)
		current = previous
		mergedSpan += previousSpan
	}

	next := current + uint32(mergedSpan)
	if next < zoneEnd {
		if nextSpan := b.spanAt(next); nextSpan != 0 {
			b.remove(next, nextSpan)
			mergedSpan += nextSpan
		}
	}

	if current == zoneStart && current+uint32(mergedSpan) == zoneEnd {
		b.setZoneClass(zone, pageCacheBlockUnassigned)
	}
	b.add(current, mergedSpan)
}

func pageCacheBlockClassForSpan(span int) pageCacheBlockClass {
	if span < smallLargeBoundary {
		return pageCacheBlockSmall
	}
	return pageCacheBlockLarge
}

func (b *pageCacheBlocks) takeClass(
	class pageCacheBlockClass, want uint8,
) (uint32, uint8, bool) {
	span := want
	for span <= uint8(b.zoneSlots) && b.head(class, span) == pageCacheNoBlock {
		span++
	}
	if span > uint8(b.zoneSlots) {
		return 0, 0, false
	}
	index := b.head(class, span)
	b.removeClass(index, span, class)
	return index, span, true
}

func (b *pageCacheBlocks) zoneClass(index uint32) pageCacheBlockClass {
	return b.zoneClasses[index>>b.zoneShift]
}

// setZoneClass relinks every free run in one bounded zone before publishing
// its new class. The removed allocation that triggered an assignment is no
// longer on a list, and a fully coalesced reset likewise has no linked
// remainder, but scanning all zone slots keeps both transitions uniform.
func (b *pageCacheBlocks) setZoneClass(zone uint32, class pageCacheBlockClass) {
	old := b.zoneClasses[zone]
	if old == class {
		return
	}
	start := zone * b.zoneSlots
	end := min(start+b.zoneSlots, b.totalSlots)
	for index := start; index < end; index++ {
		span := b.spanAt(index)
		if span == 0 {
			continue
		}
		b.removeClass(index, span, old)
		b.addClass(index, span, class)
	}
	b.zoneClasses[zone] = class
}

func (b *pageCacheBlocks) listIndex(class pageCacheBlockClass, span uint8) int {
	return int(class)*int(b.zoneSlots) + int(span) - 1
}

func (b *pageCacheBlocks) head(class pageCacheBlockClass, span uint8) uint32 {
	return b.heads[b.listIndex(class, span)]
}

func (b *pageCacheBlocks) setHead(
	class pageCacheBlockClass, span uint8, index uint32,
) {
	b.heads[b.listIndex(class, span)] = index
}

func (b *pageCacheBlocks) add(index uint32, span uint8) {
	b.addClass(index, span, b.zoneClass(index))
}

func (b *pageCacheBlocks) addClass(
	index uint32, span uint8, class pageCacheBlockClass,
) {
	head := b.head(class, span)
	b.ensureBlock(index)
	b.setSpan(index, span)
	if !b.isWide {
		bi, off := index>>pageCacheBlockDirShift, index&pageCacheBlockDirMask
		b.narrowBlocks[bi].links[off] = pageCacheBlockLink[uint16]{next: uint16(head + 1)}
		if head != pageCacheNoBlock {
			b.narrowBlocks[head>>pageCacheBlockDirShift].links[head&pageCacheBlockDirMask].prev = uint16(index + 1)
		}
	} else {
		bi, off := index>>pageCacheBlockDirShift, index&pageCacheBlockDirMask
		b.wideBlocks[bi].links[off] = pageCacheBlockLink[uint32]{next: head + 1}
		if head != pageCacheNoBlock {
			b.wideBlocks[head>>pageCacheBlockDirShift].links[head&pageCacheBlockDirMask].prev = index + 1
		}
	}
	b.setHead(class, span, index)
}

func (b *pageCacheBlocks) remove(index uint32, span uint8) {
	b.removeClass(index, span, b.zoneClass(index))
}

func (b *pageCacheBlocks) removeClass(
	index uint32, span uint8, class pageCacheBlockClass,
) {
	if b.spanAt(index) != span {
		panic("storeio: page-cache free-run invariant")
	}
	b.setSpan(index, 0)
	head := &b.heads[b.listIndex(class, span)]
	if !b.isWide {
		link := b.narrowBlocks[index>>pageCacheBlockDirShift].links[index&pageCacheBlockDirMask]
		if link.prev == 0 {
			*head = uint32(link.next) - 1
		} else {
			prev := uint32(link.prev) - 1
			b.narrowBlocks[prev>>pageCacheBlockDirShift].links[prev&pageCacheBlockDirMask].next = link.next
		}
		if link.next != 0 {
			next := uint32(link.next) - 1
			b.narrowBlocks[next>>pageCacheBlockDirShift].links[next&pageCacheBlockDirMask].prev = link.prev
		}
		return
	}
	link := b.wideBlocks[index>>pageCacheBlockDirShift].links[index&pageCacheBlockDirMask]
	if link.prev == 0 {
		*head = link.next - 1
	} else {
		prev := link.prev - 1
		b.wideBlocks[prev>>pageCacheBlockDirShift].links[prev&pageCacheBlockDirMask].next = link.next
	}
	if link.next != 0 {
		next := link.next - 1
		b.wideBlocks[next>>pageCacheBlockDirShift].links[next&pageCacheBlockDirMask].prev = link.prev
	}
}
