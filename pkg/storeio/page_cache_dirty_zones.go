package storeio

import "math/bits"

// Dirty-zone accounting and single-quantum placement.
//
// An extent occupies one contiguous run inside a single MaxPageSize zone, so
// dirty bytes alone cannot say whether another extent fits: free quanta
// stranded beside dirty extents in many zones add up to bytes, not to a run.
// The cache therefore counts, per zone, the quanta dirty extents hold, and the
// whole zones that hold none. A zone without dirty frames takes any extent up
// to MaxPageSize once its clean frames are evicted.
//
// A single-quantum dirty extent fits any non-dirty slot, so it never needs a
// zone of its own while a zone that already holds dirty frames has a slot it
// can take. reserveOpenSlotLocked places it there first; only when no such
// zone has an eligible slot does it fall back to the ordinary allocator, which
// may take a zone free of dirty frames and then leaves that zone's other slots
// for the single-quantum extents after it. That rule is what makes
// DirtyPlacement's bound hold for mixed lengths.

// PageCacheDirtyPlacement is one consistent view of the dirty set's placement.
type PageCacheDirtyPlacement struct {
	// FreeZones counts the whole MaxPageSize zones that hold no dirty frame.
	FreeZones int
	// UnfencedExtents counts dirty extents at UnfencedDirtyGeneration.
	UnfencedExtents int
	// UnfencedValuePages counts the single-quantum PageOverflow extents among
	// them.
	UnfencedValuePages int
}

// DirtyPlacement reports how many whole zones are free of dirty frames and how
// many extents are held at UnfencedDirtyGeneration.
//
// The zone count is an order-independent placement guarantee. Placing an
// extent longer than one quantum makes at most one counted zone dirty. Single-
// quantum dirty extents take a counted zone only when every zone already
// holding dirty frames is full, and the zone they take then holds the next
// zoneSlots-1 of them. Taking slots in such a zone also uses at most one
// counted zone's worth of room per longer extent placed there. So a writer
// that needs m longer reservations and s single-quantum ones, in any lengths
// and order, has them while m + ceil(s/zoneSlots) zones are counted, where
// zoneSlots is MaxPageSize/PageSize. Clean frames a reader holds pinned are
// the one holder this does not see: they are transient, and a reservation
// that meets them is refused with the leases named.
func (c *PageCache) DirtyPlacement() PageCacheDirtyPlacement {
	if c == nil {
		return PageCacheDirtyPlacement{}
	}
	c.mu.Lock()
	placement := PageCacheDirtyPlacement{
		FreeZones:          c.dirtyFreeZones,
		UnfencedExtents:    c.unfencedExtents,
		UnfencedValuePages: c.unfencedValuePages,
	}
	c.mu.Unlock()
	return placement
}

// UnfencedDirtyGeneration is the dirty generation of a page no durability mark
// releases: MarkDurable never reaches it, so the page stays dirty until its
// owner retires it with MarkUnreachable. The deferred-canonical lanes admit
// their buffered pages at it and copy them durable at a checkpoint.
const UnfencedDirtyGeneration = ^uint64(0)

// chargeDirtyLocked moves one extent into the dirty set's arena accounting;
// dischargeDirtyLocked moves it out. index is the extent's head quantum, which
// must carry the extent's key, span its reservation span, and generation its
// dirty generation. The caller holds c.mu.
func (c *PageCache) adjustDirtyLocked(index int, span uint8, generation uint64, delta int) {
	if generation == UnfencedDirtyGeneration {
		c.countUnfencedLocked(index, span, delta)
	}
	bytes := uint64(span) * uint64(c.options.PageSize)
	zone := index >> c.zoneShift
	if delta > 0 {
		c.dirtyReservedBytes += bytes
		if c.dirtyZoneSlots[zone] == 0 && zone < c.fullZones {
			c.dirtyFreeZones--
		}
		c.dirtyZoneSlots[zone] += uint16(span)
	} else {
		c.dirtyReservedBytes -= bytes
		c.dirtyZoneSlots[zone] -= uint16(span)
		if c.dirtyZoneSlots[zone] == 0 && zone < c.fullZones {
			c.dirtyFreeZones++
		}
	}
	c.refreshOpenZoneLocked(zone)
}

func (c *PageCache) chargeDirtyLocked(index int, span uint8, generation uint64) {
	c.adjustDirtyLocked(index, span, generation, 1)
}

func (c *PageCache) dischargeDirtyLocked(index int, span uint8, generation uint64) {
	c.adjustDirtyLocked(index, span, generation, -1)
}

// moveDirtyGenerationLocked re-dates the extent at index, which stays dirty.
func (c *PageCache) moveDirtyGenerationLocked(index int, previous, next uint64) {
	span := c.frameAt(index).reservationSpan
	if previous == UnfencedDirtyGeneration {
		c.countUnfencedLocked(index, span, -1)
	}
	if next == UnfencedDirtyGeneration {
		c.countUnfencedLocked(index, span, 1)
	}
}

func (c *PageCache) countUnfencedLocked(index int, span uint8, delta int) {
	c.unfencedExtents += delta
	if span == 1 && c.frameAt(index).kind() == PageOverflow {
		c.unfencedValuePages += delta
	}
}

// refreshOpenZoneLocked recomputes zone's bit in dirtyOpenZones. A zone is
// open when it has a non-dirty slot and taking that slot cannot reduce
// dirtyFreeZones: it already holds a dirty frame, or it is the trailing
// partial zone, which is never counted.
func (c *PageCache) refreshOpenZoneLocked(zone int) {
	zoneSlots := int(c.blocks.zoneSlots)
	capacity := min(zoneSlots, c.frameCount-(zone<<c.zoneShift))
	dirty := int(c.dirtyZoneSlots[zone])
	word, bit := zone>>6, uint64(1)<<(zone&63)
	if dirty < capacity && (dirty != 0 || zone >= c.fullZones) {
		c.dirtyOpenZones[word] |= bit
	} else {
		c.dirtyOpenZones[word] &^= bit
	}
}

func (c *PageCache) resetOpenZonesLocked() {
	clear(c.dirtyOpenZones)
	for zone := c.fullZones; zone < len(c.dirtyZoneSlots); zone++ {
		c.refreshOpenZoneLocked(zone)
	}
}

// reserveOpenSlotLocked reserves one quantum for a single-quantum dirty extent
// in an open zone, preferring a free slot, then an unreferenced clean extent
// to evict, then any clean unpinned one. It reports false when no open zone
// has an eligible slot; the caller then uses the ordinary allocator. The
// caller holds c.mu.
func (c *PageCache) reserveOpenSlotLocked() (int, bool) {
	zoneSlots := int(c.blocks.zoneSlots)
	zoneShift := c.zoneShift
	frameCount := c.frameCount
	for word, open := range c.dirtyOpenZones {
		for open != 0 {
			zone := (word << 6) + bits.TrailingZeros64(open)
			open &= open - 1
			start := zone << zoneShift
			if index, ok := c.claimOpenSlotLocked(start, min(start+zoneSlots, frameCount)); ok {
				return index, true
			}
		}
	}
	return 0, false
}

func (c *PageCache) claimOpenSlotLocked(start, end int) (int, bool) {
	empty, victim, victimSpan := -1, -1, 0
	coldVictim := false
	for index := start; index < end; {
		frame := c.frameAt(index)
		switch frame.state.Load() {
		case pageCacheEmpty:
			if empty < 0 {
				empty = index
			}
			index++
		case pageCacheReady:
			span := max(int(frame.reservationSpan), 1)
			cold := !frame.referenced.Load()
			if frame.dirty == 0 && !c.framePinned(index, frame) &&
				frame.flags.Load()&pageCacheFrameWritePinned == 0 &&
				(victim < 0 || cold && !coldVictim) {
				victim, victimSpan, coldVictim = index, span, cold
			}
			index += span
		default:
			// Loading heads and the tails of extents reached here are not
			// eligible; extents never cross a zone, so stepping is safe.
			index++
		}
	}
	if empty >= 0 && c.reservedSlots+1 <= c.maxActiveSlots {
		c.blocks.takeAt(empty)
		return empty, true
	}
	if victim < 0 || !c.evictWindowLocked(victim, victimSpan) {
		return 0, false
	}
	c.blocks.takeAt(victim)
	if c.maxActiveSlots < c.frameCount {
		c.reclaimSlotRangeLocked(victim+1, victim+victimSpan, c.options.PageSize)
	}
	return victim, true
}
