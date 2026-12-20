package storeio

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

// pageCacheBlocks is a bounded exact-span run allocator for the cache arena.
// Free runs never cross max-page-sized zone boundaries. Each zone's runs live
// in exact-length lists belonging to the zone's current size class.
type pageCacheBlocks struct {
	// heads is class-major: each class owns one intrusive free-list head for
	// every exact run length from one through zoneSlots.
	heads []uint32
	// Only free-run heads have a nonzero span. Exactly one link array
	// is present. Scanning a zone needs only the contiguous span bytes.
	spans           []uint8
	narrow          []pageCacheBlockLink[uint16]
	wide            []pageCacheBlockLink[uint32]
	zoneClasses     []pageCacheBlockClass
	zoneSlots       uint32
	crossClassTakes uint64
}

func (blocks *pageCacheBlocks) init(maxSpan int) {
	slots := len(blocks.spans)
	blocks.zoneSlots = uint32(maxSpan)
	for index := range blocks.heads {
		blocks.heads[index] = pageCacheNoBlock
	}
	// Only free-run heads use next/prev. A zero span already marks
	// non-head slots, so avoid touching the full links array on open.
	// add prepends. Seed in reverse so a cold cache touches a compact
	// prefix of both the frame directory and the backing arena.
	for start := (slots - 1) / maxSpan * maxSpan; slots > 0 && start >= 0; start -= maxSpan {
		blocks.add(uint32(start), uint8(min(maxSpan, slots-start)))
	}
}

// take removes the lowest-address part of the first available exact-size run.
// Class order remains matching, unassigned, then the other assigned class.
func (b *pageCacheBlocks) take(span int) (int, bool) {
	if b == nil || span <= 0 || span > int(b.zoneSlots) {
		return 0, false
	}
	class := pageCacheBlockClassForSpan(span)
	index, runSpan, ok := b.takeClass(class, uint8(span))
	if !ok {
		index, runSpan, ok = b.takeClass(pageCacheBlockUnassigned, uint8(span))
		if ok {
			b.setZoneClass(index/b.zoneSlots, class)
		}
	}
	if !ok {
		fallback := pageCacheBlockSmall
		if class == pageCacheBlockSmall {
			fallback = pageCacheBlockLarge
		}
		index, runSpan, ok = b.takeClass(fallback, uint8(span))
		if !ok {
			return 0, false
		}
		b.crossClassTakes++
	}
	if remainder := runSpan - uint8(span); remainder != 0 {
		b.add(index+uint32(span), remainder)
	}
	return int(index), true
}

// takeAt removes the one free quantum at index from the run that holds it and
// returns the run's remainders to their lists. A wholly free zone becomes a
// small-class zone, as take assigns it.
func (b *pageCacheBlocks) takeAt(index int) {
	at := uint32(index)
	zone := at / b.zoneSlots
	head, span := pageCacheNoBlock, uint8(0)
	for candidate := zone * b.zoneSlots; candidate <= at; candidate++ {
		if runSpan := b.spans[candidate]; runSpan != 0 &&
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
	zone := current / b.zoneSlots
	zoneStart := zone * b.zoneSlots
	zoneEnd := min(zoneStart+b.zoneSlots, uint32(len(b.spans)))

	var previous uint32
	hasPrevious := false
	for candidate := zoneStart; candidate < current; candidate++ {
		candidateSpan := b.spans[candidate]
		if candidateSpan != 0 && candidate+uint32(candidateSpan) == current {
			previous = candidate
			hasPrevious = true
			break
		}
	}
	if hasPrevious {
		previousSpan := b.spans[previous]
		b.remove(previous, previousSpan)
		current = previous
		mergedSpan += previousSpan
	}

	next := current + uint32(mergedSpan)
	if next < zoneEnd {
		if nextSpan := b.spans[next]; nextSpan != 0 {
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
	return b.zoneClasses[index/b.zoneSlots]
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
	end := min(start+b.zoneSlots, uint32(len(b.spans)))
	for index := start; index < end; index++ {
		span := b.spans[index]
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
	b.spans[index] = span
	if b.narrow != nil {
		prependRun(b.narrow, index, head)
	} else {
		prependRun(b.wide, index, head)
	}
	b.setHead(class, span, index)
}

func prependRun[T uint16 | uint32](links []pageCacheBlockLink[T], index, head uint32) {
	links[index] = pageCacheBlockLink[T]{next: T(head + 1)}
	if head != pageCacheNoBlock {
		links[head].prev = T(index + 1)
	}
}

func (b *pageCacheBlocks) remove(index uint32, span uint8) {
	b.removeClass(index, span, b.zoneClass(index))
}

func (b *pageCacheBlocks) removeClass(
	index uint32, span uint8, class pageCacheBlockClass,
) {
	if b.spans[index] != span {
		panic("storeio: page-cache free-run invariant")
	}
	b.spans[index] = 0
	if b.narrow != nil {
		unlinkRun(b.narrow, index, &b.heads[b.listIndex(class, span)])
	} else {
		unlinkRun(b.wide, index, &b.heads[b.listIndex(class, span)])
	}
}

// The span byte invalidates this link. prependRun overwrites both
// fields before another run at this index can become reachable.
func unlinkRun[T uint16 | uint32](links []pageCacheBlockLink[T], index uint32, head *uint32) {
	link := links[index]
	if link.prev == 0 {
		*head = uint32(link.next) - 1
	} else {
		links[link.prev-1].next = link.next
	}
	if link.next != 0 {
		links[link.next-1].prev = link.prev
	}
}
