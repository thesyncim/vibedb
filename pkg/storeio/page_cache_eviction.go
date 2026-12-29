package storeio

func (c *PageCache) reserveLocked(span int) (int, bool) {
	if c.reservedSlots+span <= c.maxActiveSlots {
		if start, ok := c.blocks.take(span); ok {
			return start, true
		}
		if span > 1 {
			if start, ok := c.reserveWindowLocked(span); ok {
				return start, true
			}
		}
	} else if span > 1 && c.maxActiveSlots == c.frameCount {
		if start, ok := c.reserveWindowLocked(span); ok {
			return start, true
		}
	}
	return c.reserveClockLocked(span)
}

func (c *PageCache) tryGrowActiveBudgetLocked(span int, force bool) bool {
	if c.budgetGrower == nil || c.maxActiveSlots >= c.frameCount ||
		c.reservedSlots+span <= c.maxActiveSlots {
		return false
	}
	needSlots := c.reservedSlots + span - c.maxActiveSlots
	maxGrowSlots := c.frameCount - c.maxActiveSlots
	if needSlots > maxGrowSlots {
		needSlots = maxGrowSlots
	}
	pageSize := int64(c.options.PageSize)
	needBytes := int64(needSlots) * pageSize
	maxGrowBytes := int64(maxGrowSlots) * pageSize
	grower := c.budgetGrower
	c.mu.Unlock()
	grower(needBytes, maxGrowBytes, force)
	c.mu.Lock()
	return true
}

type pageCacheWindowScore struct {
	empty      int
	referenced int
	hits       uint64
}

func (c *PageCache) reserveWindowLocked(span int) (int, bool) {
	class := pageCacheBlockClassForSpan(span)
	bestStart, found := c.findWindowLocked(span, class, true)
	if !found {
		bestStart, found = c.findWindowLocked(span, class, false)
	}
	if !found || !c.evictWindowLocked(bestStart, span) {
		return 0, false
	}
	start, ok := c.blocks.take(span)
	if !ok {
		panic("storeio: page-cache eviction did not free its reservation")
	}
	c.hand = start + span
	if c.hand == c.frameCount {
		c.hand = 0
	}
	return start, true
}

func (c *PageCache) findWindowLocked(
	span int, class pageCacheBlockClass, matchingClassOnly bool,
) (int, bool) {
	zoneSlots := int(c.blocks.zoneSlots)
	zoneCount := len(c.blocks.zoneClasses)
	if span <= 0 || span > zoneSlots || zoneCount == 0 ||
		len(c.evictionScratch) < span {
		return 0, false
	}
	scanZones := min(zoneCount, pageCacheEvictionScanZones)
	startZone := c.hand / zoneSlots
	if startZone >= zoneCount {
		startZone = 0
	}

	bestStart := 0
	best := pageCacheWindowScore{}
	found := false
	for scannedZone := range scanZones {
		zone := startZone + scannedZone
		if zone >= zoneCount {
			zone -= zoneCount
		}
		if matchingClassOnly {
			zoneClass := c.blocks.zoneClasses[zone]
			if zoneClass != class && zoneClass != pageCacheBlockUnassigned {
				continue
			}
		}
		zoneStart := zone * zoneSlots
		zoneEnd := min(zoneStart+zoneSlots, c.frameCount)
		lastStart := zoneEnd - span
		if lastStart < zoneStart {
			continue
		}
		firstOffset := 0
		if scannedZone == 0 && c.hand >= zoneStart && c.hand <= lastStart {
			firstOffset = c.hand - zoneStart
		}
		startCount := lastStart - zoneStart + 1
		for scannedStart := range startCount {
			offset := firstOffset + scannedStart
			if offset >= startCount {
				offset -= startCount
			}
			start := zoneStart + offset
			score, ok := c.scoreWindowLocked(start, span)
			if !ok {
				continue
			}
			if !found || score.empty > best.empty ||
				score.empty == best.empty && score.referenced < best.referenced ||
				score.empty == best.empty && score.referenced == best.referenced &&
					score.hits < best.hits {
				bestStart = start
				best = score
				found = true
			}
		}
	}
	return bestStart, found
}

func (c *PageCache) scoreWindowLocked(start, span int) (pageCacheWindowScore, bool) {
	end := start + span
	score := pageCacheWindowScore{}
	for index := start; index < end; {
		frame := c.residentFrame(index)
		if frame == nil {
			score.empty++
			index++
			continue
		}
		switch frame.state.Load() {
		case pageCacheEmpty:
			score.empty++
			index++
		case pageCacheReady:
			// Under c.mu, dirty and write-pinned frames cannot transition from
			// clean to dirty; skip them before acquiring frame.lock so window
			// eviction never collides with the committer's lock order.
			if frame.dirty != 0 ||
				frame.flags.Load()&pageCacheFrameWritePinned != 0 {
				return pageCacheWindowScore{}, false
			}
			frame.lock.Lock()
			if frame.state.Load() != uint32(pageCacheReady) || frame.dirty != 0 ||
				c.framePinned(index, frame) ||
				frame.flags.Load()&pageCacheFrameWritePinned != 0 {
				frame.lock.Unlock()
				return pageCacheWindowScore{}, false
			}
			extentSpan := int(frame.reservationSpan)
			if extentSpan > end-index {
				frame.lock.Unlock()
				return pageCacheWindowScore{}, false
			}
			if frame.referenced.Load() {
				score.referenced++
			}
			if ^uint64(0)-score.hits < uint64(frame.hits.Load()) {
				score.hits = ^uint64(0)
			} else {
				score.hits += uint64(frame.hits.Load())
			}
			frame.lock.Unlock()
			index += extentSpan
		default:
			// A tail reached without its ready head belongs to an extent that
			// crosses the window. Loading extents are likewise ineligible.
			return pageCacheWindowScore{}, false
		}
	}
	if score.referenced > 0 {
		// Decay referenced bits only after confirming the entire window is
		// eligible (clean and unpinned), so failed probes never strip
		// second-chance protection from hot frames adjacent to pinned pages.
		for index := start; index < end; {
			frame := c.residentFrame(index)
			if frame != nil && frame.state.Load() == pageCacheReady {
				frame.referenced.Store(false)
				step := int(frame.reservationSpan)
				if step <= 0 {
					step = 1
				}
				index += step
			} else {
				index++
			}
		}
	}
	return score, true
}

func (c *PageCache) evictWindowLocked(start, span int) bool {
	count, ok := c.prepareEvictWindowLocked(start, span)
	if !ok {
		return false
	}
	return c.finishEvictWindowLocked(count)
}

// prepareEvictWindowLocked selects and locks the heads of one exact-span
// victim window. The caller holds c.mu. On success every head listed in
// evictionScratch[:count] remains locked for finishEvictWindowLocked; on
// failure this method releases every lock it acquired.
func (c *PageCache) prepareEvictWindowLocked(start, span int) (count int, ok bool) {
	end := start + span
	for index := start; index < end; {
		frame := c.residentFrame(index)
		if frame == nil {
			index++
			continue
		}
		switch frame.state.Load() {
		case pageCacheEmpty:
			index++
		case pageCacheReady:
			// Skip dirty/write-pinned frames before locking so ascending-index
			// window locking cannot invert with the committer's frame locks.
			if frame.dirty != 0 ||
				frame.flags.Load()&pageCacheFrameWritePinned != 0 {
				return 0, false
			}
			extentSpan := int(frame.reservationSpan)
			if extentSpan > end-index || count == len(c.evictionScratch) {
				return 0, false
			}
			c.evictionScratch[count] = uint32(index)
			count++
			index += extentSpan
		default:
			return 0, false
		}
	}

	for locked := 0; locked < count; locked++ {
		c.frameAt(int(c.evictionScratch[locked])).lock.Lock()
	}
	for checked := 0; checked < count; checked++ {
		index := int(c.evictionScratch[checked])
		frame := c.frameAt(index)
		extentSpan := int(frame.reservationSpan)
		if frame.state.Load() != uint32(pageCacheReady) || frame.dirty != 0 ||
			c.framePinned(index, frame) ||
			frame.flags.Load()&pageCacheFrameWritePinned != 0 ||
			index < start || extentSpan > end-index {
			for locked := count - 1; locked >= 0; locked-- {
				c.frameAt(int(c.evictionScratch[locked])).lock.Unlock()
			}
			return 0, false
		}
	}
	return count, true
}

// finishEvictWindowLocked removes the prepared victim heads. The caller holds
// c.mu and every head-frame lock listed in evictionScratch[:count]. A
// lock-free reader may announce a pin after prepareEvictWindowLocked's
// eligibility check; resetExtentLocked then defers that extent, and the
// reverse unlock below leaves its pin holder a retryable doomed frame.
func (c *PageCache) finishEvictWindowLocked(count int) bool {
	complete := true
	for evicted := 0; evicted < count; evicted++ {
		if c.resetExtentLocked(int(c.evictionScratch[evicted])) {
			c.evictions++
			continue
		}
		// A fast reader can announce a pin after the preflight and before
		// resetExtentLocked bumps the epoch. Keep the extent doomed for that
		// reader's eventual release, but report that this window was only
		// partially evicted so reserveLocked takes its bounded fallback.
		complete = false
		doomed := c.frameAt(int(c.evictionScratch[evicted]))
		doomed.flags.Or(pageCacheFrameDoomed)
		doomed.referenced.Store(false)
	}
	for locked := count - 1; locked >= 0; locked-- {
		c.frameAt(int(c.evictionScratch[locked])).lock.Unlock()
	}
	return complete
}

func (c *PageCache) reserveClockLocked(span int) (int, bool) {
	if start, ok := c.reserveS3FIFOLocked(span); ok {
		return start, true
	}
	pageSize := c.options.PageSize
	shrunk := c.maxActiveSlots < c.frameCount
	for scanned := 0; scanned < c.frameCount*2; scanned++ {
		index := c.hand
		c.hand++
		if c.hand == c.frameCount {
			c.hand = 0
		}
		if index >= c.frameHigh {
			continue
		}
		frame := c.residentFrame(index)
		if frame == nil || frame.state.Load() != uint32(pageCacheReady) {
			continue
		}
		frame.lock.Lock()
		if frame.state.Load() != uint32(pageCacheReady) || frame.dirty != 0 ||
			c.framePinned(index, frame) ||
			frame.flags.Load()&pageCacheFrameWritePinned != 0 {
			frame.lock.Unlock()
			continue
		}
		if frame.referenced.Load() {
			frame.referenced.Store(false)
			frame.lock.Unlock()
			continue
		}
		evictedSpan := int(frame.reservationSpan)
		// A racing reader validated just before this lock arrived; its
		// abort is in flight, so skip like the historical busy path and let
		// the next pass (or the release slow path) reclaim the frame.
		if !c.resetExtentLocked(index) {
			frame.lock.Unlock()
			continue
		}
		frame.lock.Unlock()
		c.evictions++
		if start, ok := c.finishEvictedReserveLocked(index, evictedSpan, span, pageSize, shrunk); ok {
			return start, true
		}
	}
	return 0, false
}

func (c *PageCache) finishEvictedReserveLocked(index, evictedSpan, span, pageSize int, shrunk bool) (int, bool) {
	if c.reservedSlots+span <= c.maxActiveSlots {
		if start, ok := c.blocks.take(span); ok {
			if shrunk {
				c.reclaimUncoveredSlotsLocked(index, evictedSpan, start, span, pageSize)
			}
			return start, true
		}
	}
	if shrunk && evictedSpan > 0 {
		startByte := index * pageSize
		endByte := startByte + evictedSpan*pageSize
		if endByte <= len(c.arena) {
			reclaimArena(c.arena[startByte:endByte])
		}
	}
	return 0, false
}

// reclaimUncoveredSlotsLocked returns OS backing pages for any portion of an
// evicted extent that the replacement allocation did not immediately reuse,
// keeping physical mmap RSS bounded by maxActiveSlots when shrunk.
func (c *PageCache) reclaimUncoveredSlotsLocked(
	evictedStart, evictedSpan, usedStart, usedSpan, pageSize int,
) {
	if evictedSpan <= 0 {
		return
	}
	evictedEnd := evictedStart + evictedSpan
	usedEnd := usedStart + usedSpan
	if usedEnd <= evictedStart || usedStart >= evictedEnd {
		startByte := evictedStart * pageSize
		endByte := evictedEnd * pageSize
		if endByte <= len(c.arena) {
			reclaimArena(c.arena[startByte:endByte])
		}
		return
	}
	if evictedStart < usedStart {
		startByte := evictedStart * pageSize
		endByte := usedStart * pageSize
		if endByte <= len(c.arena) {
			reclaimArena(c.arena[startByte:endByte])
		}
	}
	if usedEnd < evictedEnd {
		startByte := usedEnd * pageSize
		endByte := evictedEnd * pageSize
		if endByte <= len(c.arena) {
			reclaimArena(c.arena[startByte:endByte])
		}
	}
}

func pageCacheReservedSpan(logicalSpan int) int {
	return logicalSpan
}

func (c *PageCache) beginExtentLocked(index, reservedSpan int, key pageCacheKey, hash uint64) {
	c.frameHigh = max(c.frameHigh, index+reservedSpan)
	frame := c.frameAt(index)
	// A reserved frame is either free or was evicted, and eviction refuses
	// dirty frames, so this cannot be dropping unfenced bytes. Discount it
	// anyway: the counter must never survive a frame it no longer describes.
	if frame.dirty != 0 {
		c.dirtyBytes -= uint64(frame.length())
		c.dischargeDirtyLocked(index, frame.reservationSpan, frame.dirty)
		c.removeDirtyFrameLocked(index)
	}
	// Drain transient fast pins from stale hints. Only validations that
	// already aborted can be here: slow pins refuse non-ready frames without
	// counting, writers require ready, and the frame is unpublished, so the
	// spin absorbs nanoseconds and always terminates (aborts take no locks).
	for !c.drainFramePins(index, frame) {
	}
	frame.storeKey(key)
	frame.dirty = 0
	frame.hits.Store(0)
	frame.payloadLength = 0
	frame.reservationSpan = uint8(reservedSpan)
	c.reservedSlots += reservedSpan
	// No pins.Store(0): the drain proved zero, and racing announcements are
	// balanced Add/undo pairs that return the count to zero by themselves;
	// storing would clobber one side of a pair and corrupt the count.
	// Insert into the lookup table while state is still pageCacheEmpty so a
	// table grow/rebuild triggered by insertLocked never double-inserts index.
	// Lock-free readers check state == pageCacheReady and ignore empty slots.
	c.insertLocked(hash, index)
	frame.state.Store(pageCacheLoading)
	frame.referenced.Store(false)
	if c.s3GhostPopLocked(pageCacheGhostKey(key)) {
		frame.flags.Store(pageCacheFrameInMain)
		c.s3.ghostHits++
		c.s3PushLocked(&c.s3.main, true, uint32(frame.epoch.Load()), uint32(index))
	} else {
		frame.flags.Store(0)
		c.s3PushLocked(&c.s3.small, false, uint32(frame.epoch.Load()), uint32(index))
	}
	for slot := 1; slot < reservedSpan; slot++ {
		tail := c.frameAt(index + slot)
		tail.dirty = 0
		tail.hits.Store(0)
		tail.payloadLength = 0
		tail.reservationSpan = 0
		tail.state.Store(pageCacheTail)
		tail.referenced.Store(false)
		tail.flags.Store(0)
	}
}

// resetExtentLocked removes one complete extent. The caller holds c.mu and
// the head frame lock; tail slots are never published in the lookup table.
//
// Exclude new lock-free validators before draining pins. A failed reset
// restores the original ready/loading state without changing the identity.
// As with in-place writes, the exclusive state is only visible to validators
// because the caller holds both c.mu and the frame lock.
func (c *PageCache) resetExtentLocked(index int) bool {
	frame := c.frameAt(index)
	previous := frame.state.Load()
	frame.state.Store(pageCacheExclusive)
	frame.epoch.Add(1)
	if !c.drainFramePins(index, frame) || c.framePinned(index, frame) {
		frame.state.Store(previous)
		return false
	}
	key := frame.loadKey()
	c.removeLocked(cacheKeyHash(key), key)
	reservedSpan := int(frame.reservationSpan)
	if frame.dirty != 0 {
		c.dirtyBytes -= uint64(frame.length())
		c.dischargeDirtyLocked(index, frame.reservationSpan, frame.dirty)
		c.removeDirtyFrameLocked(index)
	}
	frame.storeKey(pageCacheKey{})
	frame.dirty = 0
	c.cacheHitsBase.Add(uint64(frame.hits.Load()))
	frame.hits.Store(0)
	frame.payloadLength = 0
	frame.reservationSpan = 0
	// No pins.Store(0): the drain proved zero and racing announcements are
	// balanced pairs (see beginExtentLocked).
	frame.state.Store(pageCacheEmpty)
	frame.referenced.Store(false)
	frame.flags.Store(0)
	c.dropStripe(index)
	for slot := 1; slot < reservedSpan; slot++ {
		tail := c.frameAt(index + slot)
		tail.dirty = 0
		tail.hits.Store(0)
		tail.payloadLength = 0
		tail.reservationSpan = 0
		tail.state.Store(pageCacheEmpty)
		tail.referenced.Store(false)
		tail.flags.Store(0)
	}
	c.blocks.put(index, reservedSpan)
	c.reservedSlots -= reservedSpan
	if c.hand > index && c.hand < index+reservedSpan {
		c.hand = index
	}
	return true
}

// ReclaimClean evicts up to targetBytes of clean, unpinned cached extents and
// advises the kernel to release their physical backing pages (MADV_DONTNEED),
// returning the number of bytes reclaimed. Dirty, pinned, write-pinned, or
// loading frames are never touched, so ongoing transactions, checkpoint
// writes, and readers are unaffected. Cold (unreferenced) extents are evicted
// before hot (referenced) extents.
func (c *PageCache) ReclaimClean(targetBytes int64) int64 {
	if c == nil || targetBytes <= 0 {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return 0
	}
	reclaimed := c.reclaimCleanLocked(targetBytes)
	if reclaimed > 0 {
		c.cond.Broadcast()
	}
	return reclaimed
}

func (c *PageCache) reclaimCleanLocked(targetBytes int64) int64 {
	if targetBytes <= 0 || c.frameCount == 0 {
		return 0
	}
	pageSize := c.options.PageSize
	var reclaimed int64
	// Pass 0 evicts cold (unreferenced) frames without stripping referenced
	// bits from hot root/catalog/index frames. Pass 1 runs only if cold
	// eviction did not satisfy targetBytes, evicting remaining clean frames.
	for pass := 0; pass < 2 && reclaimed < targetBytes; pass++ {
		evictReferenced := pass == 1
		for scanned := 0; scanned < c.frameCount && reclaimed < targetBytes; {
			index := c.hand
			if index >= c.frameHigh {
				scanned += c.frameCount - index
				c.hand = 0
				continue
			}
			frame := c.residentFrame(index)
			step := 1
			if frame != nil && frame.state.Load() == uint32(pageCacheReady) {
				frame.lock.Lock()
				span := max(int(frame.reservationSpan), 1)
				if frame.state.Load() == uint32(pageCacheReady) &&
					frame.dirty == 0 &&
					!c.framePinned(index, frame) &&
					frame.flags.Load()&pageCacheFrameWritePinned == 0 &&
					(evictReferenced || !frame.referenced.Load()) {
					if c.resetExtentLocked(index) {
						extentBytes := span * pageSize
						start := index * pageSize
						end := start + extentBytes
						if end <= len(c.arena) {
							reclaimArena(c.arena[start:end])
						}
						c.evictions++
						reclaimed += int64(extentBytes)
					}
				}
				frame.lock.Unlock()
				step = span
			}
			scanned += step
			c.hand = index + step
			if c.hand >= c.frameCount {
				c.hand = 0
			}
		}
	}
	return reclaimed
}

// ActiveBudgetBytes returns the cache's current active reservation ceiling in
// bytes. For an unshrunk cache this equals the full arena capacity.
func (c *PageCache) ActiveBudgetBytes() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	budget := int64(c.maxActiveSlots) * int64(c.options.PageSize)
	c.mu.Unlock()
	return budget
}

// SetActiveBudgetGrower registers a callback invoked without holding c.mu
// whenever admitting a page would exceed a shrunk active ceiling. The callback
// may re-acquire quota from a shared page-cache budget and call
// GrowActiveBudget before returning.
func (c *PageCache) SetActiveBudgetGrower(
	grow func(minBytes, maxBytes int64, force bool) int64,
) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.budgetGrower = grow
	c.mu.Unlock()
}

// ShrinkActiveBudget lowers the active reservation ceiling to at most
// targetBytes (rounded up to whole pages and clamped to [max(MaxPageSize,
// DirtyReservedBytes), arenaCapacity]). Any clean unpinned extents still above
// the lowered ceiling are evicted and MADV_DONTNEED-reclaimed immediately.
// Returns (0, false) once Close has started.
func (c *PageCache) ShrinkActiveBudget(targetBytes int64) (int64, bool) {
	if c == nil {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return 0, false
	}
	pageSize := int64(c.options.PageSize)
	if targetBytes < 0 {
		targetBytes = 0
	} else if rem := targetBytes % pageSize; rem != 0 {
		targetBytes += pageSize - rem
	}
	minBytes := max(int64(c.options.MaxPageSize), int64(c.dirtyReservedBytes))
	arenaBytes := int64(c.frameCount) * pageSize
	effective := min(max(targetBytes, minBytes), arenaBytes)
	targetSlots := int(effective / pageSize)
	if targetSlots < c.maxActiveSlots {
		c.maxActiveSlots = targetSlots
	}
	if c.reservedSlots > c.maxActiveSlots {
		excessBytes := int64(c.reservedSlots-c.maxActiveSlots) * pageSize
		if c.reclaimCleanLocked(excessBytes) > 0 {
			c.cond.Broadcast()
		}
	}
	return int64(c.maxActiveSlots) * pageSize, true
}

// GrowActiveBudget raises the active reservation ceiling up to targetBytes
// (rounded down to whole pages and clamped to arenaCapacity). Returns
// (0, false) once Close has started.
func (c *PageCache) GrowActiveBudget(targetBytes int64) (int64, bool) {
	if c == nil {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return 0, false
	}
	pageSize := int64(c.options.PageSize)
	arenaBytes := int64(c.frameCount) * pageSize
	effective := min(max(targetBytes, 0), arenaBytes)
	targetSlots := int(effective / pageSize)
	if targetSlots > c.maxActiveSlots {
		c.maxActiveSlots = targetSlots
		c.cond.Broadcast()
	}
	return int64(c.maxActiveSlots) * pageSize, true
}
