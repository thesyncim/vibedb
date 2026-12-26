package storeio

import (
	"bytes"
	"fmt"
)

// reserveDirtyFrame reserves the cache extent before encoding and returns its
// exact capacity-clipped bytes. The frame is published in loading state, so it
// cannot be evicted or observed by a reader before sealDirtyFrame validates
// the encoder's seal and switches it to ready.
func (c *PageCache) reserveDirtyFrame(
	ref PageRef, dirtyGeneration uint64,
) (int, []byte, error) {
	key, err := c.validateRef(ref)
	if err != nil || dirtyGeneration == 0 ||
		dirtyGeneration < ref.Generation {
		return 0, nil, fmt.Errorf(
			"%w: dirty page reference or generation",
			ErrPageCacheReference,
		)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return 0, nil, ErrPageCacheClosed
	}
	hash := cacheKeyHash(key)
	logicalSpan := int(ref.Length) / c.options.PageSize
	reservedSpan := pageCacheReservedSpan(logicalSpan)
	triedGrow := false
	triedForceGrow := false
	var index int
	for {
		if c.closing.Load() || c.closed {
			return 0, nil, ErrPageCacheClosed
		}
		if _, ok := c.lookupLocked(hash, key); ok {
			return 0, nil, fmt.Errorf(
				"%w: duplicate dirty page reservation",
				ErrPageCacheReference,
			)
		}
		if !triedGrow && c.tryGrowActiveBudgetLocked(reservedSpan, false) {
			triedGrow = true
			continue
		}
		var ok bool
		if reservedSpan == 1 {
			index, ok = c.reserveOpenSlotLocked()
		}
		if !ok {
			index, ok = c.reserveLocked(reservedSpan)
		}
		if ok {
			break
		}
		if !triedForceGrow && c.tryGrowActiveBudgetLocked(reservedSpan, true) {
			triedForceGrow = true
			continue
		}
		if c.activeLoads == 0 {
			return 0, nil, ErrPageCachePinned
		}
		c.cond.Wait()
	}
	frame := c.frameAt(index)
	frame.lock.Lock()
	c.beginExtentLocked(index, reservedSpan, key, hash)
	frame.dirty = dirtyGeneration
	frame.flags.Or(pageCacheFrameWritePinned)
	c.dirtyBytes += uint64(frame.length())
	c.chargeDirtyLocked(index, frame.reservationSpan, dirtyGeneration)
	c.recordDirtyFrameLocked(index)
	page := c.extentBytes(index, ref.Length)
	frame.lock.Unlock()
	return index, page, nil
}

// dirtyReservationRefusal names what occupies the arena when a writer's
// reservation finds no span after its durability fence settled. Every dirty
// frame of an older published generation has been released by then, so the
// remaining holders are the ones no commit can move: the transaction's own
// staged pages, frames that stay dirty until a checkpoint, and leases. Free
// bytes are reported beside them because an extent is placed inside a single
// MaxPageSize zone: scattered free quanta do not add up to a span.
func (c *PageCache) dirtyReservationRefusal(length uint32, generation uint64) error {
	quantum := uint64(c.options.PageSize)
	var own, awaiting, buffered, leased, free uint64
	c.mu.Lock()
	free = uint64(c.frameCount-c.frameHigh) * quantum
	for index := range c.frameHigh {
		frame := c.residentFrame(index)
		if frame == nil {
			free += quantum
			continue
		}
		switch frame.state.Load() {
		case pageCacheEmpty:
			free += quantum
		case pageCacheLoading, pageCacheReady, pageCacheExclusive:
			reserved := uint64(frame.reservationSpan) * quantum
			switch {
			case frame.dirty == generation:
				own += reserved
			case frame.dirty != 0:
				awaiting += reserved
				if frame.dirty == UnfencedDirtyGeneration {
					buffered += reserved
				}
			case c.framePinned(index, frame) ||
				frame.flags.Load()&pageCacheFrameWritePinned != 0:
				leased += reserved
			}
		}
	}
	capacity := uint64(c.frameCount) * quantum
	freeZones, zones := c.dirtyFreeZones, c.fullZones
	c.mu.Unlock()
	return fmt.Errorf(
		"%w: a %d-byte extent needs one contiguous run inside a %d-byte zone, "+
			"and %d of %d zones are free of dirty frames; of %d cache bytes, "+
			"generation %d's own transaction holds %d dirty, frames awaiting a "+
			"checkpoint hold %d (%d of them buffered writes no checkpoint has "+
			"copied yet), leases hold %d, and %d are free",
		ErrPageCachePinned, length, c.options.MaxPageSize, freeZones, zones,
		capacity, generation, own, awaiting, buffered, leased, free,
	)
}

// sealDirtyFrame completes a writer-owned reservation without copying. The
// caller has already authenticated the exact frame slice and checked the seal
// marker; identity remains enforced here before readers can observe the page.
func (c *PageCache) sealDirtyFrame(
	index int,
	ref PageRef,
	dirtyGeneration uint64,
	header PageHeader,
	page []byte,
) error {
	key, err := c.validateRef(ref)
	if err != nil || index < 0 || index >= c.frameCount ||
		len(page) != int(ref.Length) || cap(page) != int(ref.Length) ||
		header.StoreID != c.options.StoreID ||
		header.PageSize != ref.Length ||
		header.LogicalID != ref.LogicalID ||
		header.Generation != ref.Generation || header.Kind != ref.Kind {
		return fmt.Errorf(
			"%w: dirty page identity does not match reservation",
			ErrPageCacheReference,
		)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return ErrPageCacheClosed
	}
	frame := c.frameAt(index)
	frame.lock.Lock()
	defer frame.lock.Unlock()
	exact := c.extentBytes(index, ref.Length)
	if frame.state.Load() != uint32(pageCacheLoading) ||
		frame.loadKey() != key || frame.dirty != dirtyGeneration ||
		&page[0] != &exact[0] {
		return fmt.Errorf(
			"%w: dirty page reservation changed",
			ErrPageCacheReference,
		)
	}
	frame.payloadLength = header.PayloadLength
	frame.state.Store(pageCacheReady)
	frame.referenced.Store(true)
	c.cond.Broadcast()
	return nil
}

// releaseFrameWrite drops one committer descriptor's physical-write ownership.
// Reader visibility remains governed by MarkUnreachable/MarkDurable, which run
// at their snapshot-gated lifecycle points.
func (c *PageCache) releaseFrameWrite(write Write, generation uint64) {
	if c == nil || !write.frameNative() ||
		int(write.frameIndex) >= c.frameCount {
		return
	}
	c.mu.Lock()
	index := int(write.frameIndex)
	frame := c.frameAt(index)
	frame.lock.Lock()
	available := false
	if frame.state.Load() == uint32(pageCacheReady) &&
		frame.flags.Load()&pageCacheFrameWritePinned != 0 &&
		frame.offset.Load() == uint64(write.Offset) &&
		frame.length() == write.Length && frame.kind() == write.kind &&
		frame.generation.Load() == generation {
		frame.flags.And(^uint32(pageCacheFrameWritePinned))
		available = true
		// Drain transients first: skipping the reset on an aborting
		// announcement strands the doomed frame with no retry source.
		c.drainFramePins(index, frame)
		if !c.framePinned(index, frame) && frame.flags.Load()&pageCacheFrameDoomed != 0 {
			c.resetExtentLocked(index)
		}
	}
	frame.lock.Unlock()
	if available {
		c.cond.Broadcast()
	}
	c.mu.Unlock()
}

// AdmitDirty copies one newly encoded immutable page into the bounded cache
// before its asynchronous commit becomes durable. dirtyGeneration is the
// publication whose final root will make ref reachable. Dirty frames are not
// eviction candidates until MarkDurable advances past that generation, so a
// following mutation never has to read an as-yet-unwritten page from disk.
func (c *PageCache) AdmitDirty(ref PageRef, src []byte, dirtyGeneration uint64) error {
	key, err := c.validateRef(ref)
	if err != nil || dirtyGeneration == 0 || dirtyGeneration < ref.Generation || len(src) < int(ref.Length) {
		return fmt.Errorf("%w: dirty page reference, generation, or bytes", ErrPageCacheReference)
	}
	src = src[:int(ref.Length)]
	header, _, err := OpenPage(src)
	if err != nil {
		return err
	}
	return c.admitDirtyValidated(
		key, ref, src, dirtyGeneration, header, false,
	)
}

// AdmitBufferedDirty admits one memory-only buffered-visible frame. It has no
// committer descriptor, but remains writer-owned for the canonical in-place
// lane until the table rebases or discards its router handle.
func (c *PageCache) AdmitBufferedDirty(
	ref PageRef, src []byte, dirtyGeneration uint64,
) error {
	key, err := c.validateRef(ref)
	if err != nil || dirtyGeneration == 0 ||
		dirtyGeneration < ref.Generation ||
		len(src) < int(ref.Length) {
		return fmt.Errorf(
			"%w: buffered dirty page reference, generation, or bytes",
			ErrPageCacheReference,
		)
	}
	src = src[:int(ref.Length)]
	header, _, err := OpenPage(src)
	if err != nil {
		return err
	}
	return c.admitDirtyValidated(
		key, ref, src, dirtyGeneration, header, true,
	)
}

// admitDirtyTrusted is the narrow writer-owned admission lane. The transaction
// authenticates src as its exact reserved, sealed buffer before calling; device
// reads and generic callers continue through AdmitDirty and full CRC
// verification. Reference and decoded-header consistency remain checked here.
func (c *PageCache) admitDirtyTrusted(
	ref PageRef, src []byte, dirtyGeneration uint64, header PageHeader,
) error {
	key, err := c.validateRef(ref)
	if err != nil || dirtyGeneration == 0 || dirtyGeneration < ref.Generation ||
		len(src) < int(ref.Length) {
		return fmt.Errorf(
			"%w: dirty page reference, generation, or bytes",
			ErrPageCacheReference,
		)
	}
	src = src[:int(ref.Length)]
	return c.admitDirtyValidated(
		key, ref, src, dirtyGeneration, header, false,
	)
}

func (c *PageCache) admitDirtyValidated(
	key pageCacheKey,
	ref PageRef,
	src []byte,
	dirtyGeneration uint64,
	header PageHeader,
	bufferedOwned bool,
) error {
	if header.StoreID != c.options.StoreID || header.PageSize != ref.Length ||
		header.LogicalID != ref.LogicalID || header.Generation != ref.Generation ||
		header.Kind != ref.Kind {
		return fmt.Errorf("%w: dirty page identity does not match reference", ErrPageCacheReference)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing.Load() || c.closed {
		return ErrPageCacheClosed
	}
	hash := cacheKeyHash(key)
	logicalSpan := int(ref.Length) / c.options.PageSize
	reservedSpan := pageCacheReservedSpan(logicalSpan)
	triedGrow := false
	triedForceGrow := false
	var index int
	for {
		if c.closing.Load() || c.closed {
			return ErrPageCacheClosed
		}
		if existing, ok := c.lookupLocked(hash, key); ok {
			frame := c.frameAt(existing)
			frame.lock.Lock()
			defer frame.lock.Unlock()
			if frame.state.Load() != uint32(pageCacheReady) || frame.dirty != dirtyGeneration ||
				!bytes.Equal(c.extentBytes(existing, ref.Length), src) {
				return fmt.Errorf("%w: conflicting dirty page", ErrPageCacheReference)
			}
			if bufferedOwned {
				frame.flags.Or(pageCacheFrameBufferedOwned)
			}
			return nil
		}
		if !triedGrow && c.tryGrowActiveBudgetLocked(reservedSpan, false) {
			triedGrow = true
			continue
		}
		var ok bool
		if reservedSpan == 1 {
			index, ok = c.reserveOpenSlotLocked()
		}
		if !ok {
			index, ok = c.reserveLocked(reservedSpan)
		}
		if ok {
			break
		}
		if !triedForceGrow && c.tryGrowActiveBudgetLocked(reservedSpan, true) {
			triedForceGrow = true
			continue
		}
		if c.activeLoads == 0 {
			return ErrPageCachePinned
		}
		c.cond.Wait()
	}
	frame := c.frameAt(index)
	frame.lock.Lock()
	defer frame.lock.Unlock()
	c.beginExtentLocked(index, reservedSpan, key, hash)
	page := c.extentBytes(index, ref.Length)
	copy(page, src)
	frame.payloadLength = header.PayloadLength
	c.dirtyBytes += uint64(frame.length())
	c.chargeDirtyLocked(index, frame.reservationSpan, dirtyGeneration)
	frame.dirty = dirtyGeneration
	if bufferedOwned {
		frame.flags.Or(pageCacheFrameBufferedOwned)
	}
	c.recordDirtyFrameLocked(index)
	frame.state.Store(pageCacheReady)
	frame.referenced.Store(true)
	return nil
}

// MarkDurable makes admitted pages through generation ordinary eviction
// candidates. It performs no file I/O.
func (c *PageCache) MarkDurable(generation uint64) {
	if c == nil {
		return
	}
	c.mu.Lock()
	// Removing a slot moves the last entry into its place. Walk backwards
	// so the moved entry has already been checked against this fence.
	for i := len(c.dirtyFrames) - 1; i >= 0; i-- {
		index := int(c.dirtyFrames[i])
		frame := c.frameAt(index)
		if frame.dirty == UnfencedDirtyGeneration || frame.dirty > generation {
			continue
		}
		frame.lock.Lock()
		c.dirtyBytes -= uint64(frame.length())
		c.dischargeDirtyLocked(index, frame.reservationSpan, frame.dirty)
		c.removeDirtyFrameLocked(index)
		frame.dirty = 0
		frame.lock.Unlock()
	}
	c.mu.Unlock()
}

// MarkUnreachable releases exact page versions that a successfully published
// copy-on-write root made unreachable while snapshot acquisition was excluded.
// It is deliberately reference-based rather than generation-based: unchanged
// pages from older generations may remain reachable from the new root.
//
// A pinned frame keeps its bytes until the current internal user releases it,
// but stops consuming dirty capacity immediately and is doomed for removal on
// its last unpin. An unpinned ready frame is removed at once. The caller must
// prove that no current or future snapshot can acquire any ref.
func (c *PageCache) MarkUnreachable(refs []PageRef) {
	if c == nil || len(refs) == 0 {
		return
	}
	c.mu.Lock()
	released := false
	for _, ref := range refs {
		key, err := c.validateRef(ref)
		if err != nil {
			continue
		}
		index, ok := c.lookupLocked(cacheKeyHash(key), key)
		if !ok {
			continue
		}
		frame := c.frameAt(index)
		frame.lock.Lock()
		if frame.state.Load() != uint32(pageCacheReady) {
			frame.lock.Unlock()
			continue
		}
		if frame.flags.Load()&pageCacheFrameWritePinned != 0 {
			frame.flags.Or(pageCacheFrameDoomed)
			frame.flags.And(^(uint32(pageCacheFrameInMain) | pageCacheFrameS3FreqMask))
			frame.referenced.Store(false)
			frame.lock.Unlock()
			continue
		}
		// Same transient discipline as releaseDoomed: dooming on an
		// un-drained count strands the frame when the transient aborts.
		c.drainFramePinsToLimit(index, frame, 0, markUnreachableDrainSpins)
		if !c.framePinned(index, frame) && c.resetExtentLocked(index) {
			released = true
		} else {
			if frame.dirty != 0 {
				c.dirtyBytes -= uint64(frame.length())
				c.dischargeDirtyLocked(index, frame.reservationSpan, frame.dirty)
				c.removeDirtyFrameLocked(index)
				frame.dirty = 0
			}
			frame.flags.Or(pageCacheFrameDoomed)
			frame.flags.And(^(uint32(pageCacheFrameInMain) | pageCacheFrameS3FreqMask))
			frame.referenced.Store(false)
			// Takeover: a lock-free last unpin can slip between the check
			// above and this doom-set, leaving no outstanding pins and no
			// retry source. If pins settled to zero, reset here instead of
			// stranding the frame for a release that already returned.
			// A racing repin just fails the recheck inside and retries on
			// its own release, exactly like the historical busy path.
			if !c.framePinned(index, frame) && c.resetExtentLocked(index) {
				released = true
			}
		}
		frame.lock.Unlock()
	}
	if released {
		c.cond.Broadcast()
	}
	c.mu.Unlock()
}

// DiscardDirty removes unreachable pages from an aborted publication. Callers
// must release any internal planning lease first.
func (c *PageCache) DiscardDirty(generation uint64) error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	released := false
	for i := len(c.dirtyFrames) - 1; i >= 0; i-- {
		index := int(c.dirtyFrames[i])
		if c.frameAt(index).dirty != generation {
			continue
		}
		frame := c.frameAt(index)
		frame.lock.Lock()
		// Absorb transient lock-free validations before reporting pinned:
		// they always abort and balance within nanoseconds.
		c.drainFramePins(index, frame)
		pinned := c.framePinned(index, frame)
		frame.lock.Unlock()
		if pinned {
			return ErrPageCachePinned
		}
	}
	for i := len(c.dirtyFrames) - 1; i >= 0; i-- {
		index := int(c.dirtyFrames[i])
		if c.frameAt(index).dirty != generation {
			continue
		}
		frame := c.frameAt(index)
		frame.lock.Lock()
		// If a reader raced the preflight, leave this entry in the dirty
		// set so a subsequent discard can retry it.
		if c.resetExtentLocked(index) {
			released = true
		}
		frame.lock.Unlock()
	}
	if released {
		c.cond.Broadcast()
	}
	return nil
}

// The dirty set holds each current head slot exactly once. Generation is
// authoritative on the frame. All dirty transitions hold c.mu, including
// retirement before a slot can be reused by an unrelated extent.
func (c *PageCache) recordDirtyFrameLocked(index int) {
	c.dirtyFrames = append(c.dirtyFrames, uint32(index))
	c.frameAt(index).dirtyPosition = uint32(len(c.dirtyFrames))
}

func (c *PageCache) removeDirtyFrameLocked(index int) {
	pos := c.frameAt(index).dirtyPosition
	last := len(c.dirtyFrames) - 1
	moved := c.dirtyFrames[last]
	c.dirtyFrames[pos-1] = moved
	c.frameAt(int(moved)).dirtyPosition = pos
	c.dirtyFrames = c.dirtyFrames[:last]
	c.frameAt(index).dirtyPosition = 0
}
