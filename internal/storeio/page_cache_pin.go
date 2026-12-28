package storeio

import (
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	// pageCachePinSlotUnpooledBit marks a pinSlot acquired without drawing from
	// pageCacheShardPool so releaseWithSlot skips the pool Put.
	pageCachePinSlotUnpooledBit = 0x80
	pageCachePinSlotMask        = 0x7f
	pageCacheUnpooledProbeSlots = 4
	pageCacheUnpooledMissLimit  = 8
)

// pageCacheShards isolates hot-path pin announcements and hit accounting onto
// separate 128-byte cache lines so concurrent readers hitting the same page
// (e.g., a B-tree root) perform zero atomic RMWs and zero dirty writes on the
// shared pageCacheFrame.
const pageCacheShards = 64

type pageCachePinSlot struct {
	frame atomic.Uint32 // 0 = empty, frameIndex+1 = pinned
	hits  atomic.Uint64 // sole-writer per-token hit total (summed exactly in Stats)
	_     [112]byte
}

// pageCacheShardIDs holds immutable shard indices (0..pageCacheShards-1) so
// pageCacheShardPool recycles static pointers with zero heap allocations even
// immediately after runtime.GC(), and retains no reference to any PageCache.
// pageCacheNextShard is global to match pageCacheShardPool so newly opened
// caches never hand out shard indices already cached on active Ps.
var (
	pageCacheShardIDs  [pageCacheShards]uint8
	pageCacheShardPool = memlife.NewPool(func() *uint8 {
		idx := pageCacheNextShard.Add(1) & (pageCacheShards - 1)
		return &pageCacheShardIDs[idx]
	}, nil)
	pageCacheNextShard atomic.Uint32
)

func init() {
	for i := range pageCacheShardIDs {
		pageCacheShardIDs[i] = uint8(i)
	}
}

func (c *PageCache) acquirePinSlot(index int) uint8 {
	target := uint32(index + 1)
	if !c.pinContended.Load() {
		if c.pinSlots[0].frame.CompareAndSwap(0, target) {
			return 1 | pageCachePinSlotUnpooledBit
		}
		return c.acquirePinSlotSlow(target)
	}
	return c.acquirePinSlotPooled(target)
}

func (c *PageCache) acquirePinSlotSlow(target uint32) uint8 {
	for slotIdx := uint8(1); slotIdx < pageCacheUnpooledProbeSlots; slotIdx++ {
		if c.pinSlots[slotIdx].frame.Load() == 0 &&
			c.pinSlots[slotIdx].frame.CompareAndSwap(0, target) {
			if c.unpooledMisses.Add(1) >= pageCacheUnpooledMissLimit {
				c.pinContended.Store(true)
			}
			return (slotIdx + 1) | pageCachePinSlotUnpooledBit
		}
	}
	c.pinContended.Store(true)
	return c.acquirePinSlotPooled(target)
}

func (c *PageCache) acquirePinSlotPooled(target uint32) uint8 {
	slotIdx := *pageCacheShardPool.Get()
	if c.pinSlots[slotIdx].frame.CompareAndSwap(0, target) {
		return slotIdx + 1
	}
	// Probe a few alternate slots before falling back to frame.pins so a
	// transient shard collision never bounces the shared frame cache line.
	for step := uint8(1); step <= 4; step++ {
		alt := (slotIdx + step*17) & (pageCacheShards - 1)
		if c.pinSlots[alt].frame.Load() == 0 &&
			c.pinSlots[alt].frame.CompareAndSwap(0, target) {
			return alt + 1
		}
	}
	pageCacheShardPool.Put(&pageCacheShardIDs[slotIdx])
	return 0
}

func (c *PageCache) slotPinCount(index int) uint32 {
	target := uint32(index + 1)
	var n uint32
	for i := range c.pinSlots {
		if c.pinSlots[i].frame.Load() == target {
			n++
		}
	}
	return n
}

func (c *PageCache) hasSlotPin(index int) bool {
	target := uint32(index + 1)
	for i := range c.pinSlots {
		if c.pinSlots[i].frame.Load() == target {
			return true
		}
	}
	return false
}

func (c *PageCache) framePinCount(index int, frame *pageCacheFrame) uint32 {
	return frame.pins.Load() + c.slotPinCount(index)
}

func (c *PageCache) framePinned(index int, frame *pageCacheFrame) bool {
	return frame.pins.Load() != 0 || c.hasSlotPin(index)
}

func (c *PageCache) extentBytes(index int, length uint32) []byte {
	start := index << c.pageSizeShift
	end := start + int(length)
	return c.arena[start:end:end]
}

// tryPinReady is the allocation-free resident path. The table can briefly
// name a frame being replaced. The pin protocol checks the full immutable
// key and ready state before admitting the lease. A successfully pinned
// extent remains stable until Release.
func (c *PageCache) tryPinReady(hash uint64, key pageCacheKey, lease *PageLease) bool {
	if c.closing.Load() {
		return false
	}
	tbl := c.tableView.Load()
	if tbl == nil {
		return false
	}
	slots := tbl.slots
	if len(slots) == 0 {
		return false
	}
	mask := tbl.mask
	frameCount := uint(c.frameCount)
	for probe := uint64(0); probe <= mask; probe++ {
		entry := slots[(hash+probe)&mask].Load()
		if entry == cacheTableEmpty {
			return false
		}
		if entry == cacheTableTombstone {
			continue
		}
		index := int(entry - 1)
		if uint(index) >= frameCount {
			continue
		}
		frame := c.residentFrame(index)
		if frame == nil || frame.offset.Load() != key.offset || frame.generation.Load() != key.generation {
			continue
		}
		if c.tryPinFrameReadyActive(index, frame, key, lease) {
			return true
		}
	}
	return false
}

// tryPinFrameReady mirrors tryPinReady's frame discipline without consulting
// the lookup table. The full immutable identity check is what makes stale,
// collided, and frame-reuse hints fail closed.
// pinDrainSpins bounds the reset-path wait for transient fast pins: a fast
// pin that is still validating always completes without taking locks, so the
// spin only ever absorbs nanoseconds. Long-held pins (readers actually
// reading, writers holding exclusive windows) are never waited out here;
// the bounded wait gives up and the caller defers exactly as it does today
// when it finds pins != 0.
const (
	pinDrainSpins             = 1 << 12
	markUnreachableDrainSpins = 32
)

// drainFramePins spins until no counted pins remain, without taking any
// lock. Aborting fast validations always balance their announcement without
// locks, and the lock-free release path decrements before taking locks, so
// the spin absorbs both within nanoseconds. A holder that needs the frame
// lock to release (the slow path) cannot drain while a destroyer holds that
// lock; the bounded spin then times out and the caller defers. Returns false
// on timeout.
func (c *PageCache) drainFramePins(index int, frame *pageCacheFrame) bool {
	return c.drainFramePinsToLimit(index, frame, 0, pinDrainSpins)
}

func (c *PageCache) drainFramePinsTo(index int, frame *pageCacheFrame, target uint32) bool {
	return c.drainFramePinsToLimit(index, frame, target, pinDrainSpins)
}

func (c *PageCache) drainFramePinsToLimit(index int, frame *pageCacheFrame, target uint32, maxSpins int) bool {
	if c.framePinCount(index, frame) <= target {
		return true
	}
	targetFrame := uint32(index + 1)
	stuckSlot := -1
	for spin := 0; spin < maxSpins; spin++ {
		if frame.pins.Load() > target {
			continue
		}
		if stuckSlot >= 0 && c.pinSlots[stuckSlot].frame.Load() == targetFrame {
			continue
		}
		stuckSlot = -1
		total := frame.pins.Load()
		if total > target {
			continue
		}
		for i := range c.pinSlots {
			if c.pinSlots[i].frame.Load() == targetFrame {
				total++
				if total > target {
					stuckSlot = i
					break
				}
			}
		}
		if total <= target {
			return true
		}
	}
	return c.framePinCount(index, frame) <= target
}

// loadKey requires the cache or frame lock while the identity is stable.
// Lock-free readers must use matchKey inside the pin protocol.
func (f *pageCacheFrame) loadKey() pageCacheKey {
	packed := f.lengthKind.Load()
	return pageCacheKey{
		offset: f.offset.Load(), logicalID: f.logicalID.Load(),
		generation: f.generation.Load(), length: uint32(packed >> 8), kind: PageKind(packed),
	}
}

func (f *pageCacheFrame) length() uint32 { return uint32(f.lengthKind.Load() >> 8) }
func (f *pageCacheFrame) kind() PageKind { return PageKind(f.lengthKind.Load()) }

// Mutators install or clear a key only while not ready and drained.
func (frame *pageCacheFrame) storeKey(key pageCacheKey) {
	frame.offset.Store(key.offset)
	frame.logicalID.Store(key.logicalID)
	frame.generation.Store(key.generation)
	frame.lengthKind.Store(uint64(key.length)<<8 | uint64(key.kind))
}

// matchKey reports whether the frame names key. All loads are
// atomic; callers validate the epoch around the compare so a torn read can
// only fail closed (mismatch) or be discarded by the epoch check.
func (frame *pageCacheFrame) matchKey(key *pageCacheKey) bool {
	return frame.offset.Load() == key.offset &&
		frame.logicalID.Load() == key.logicalID &&
		frame.generation.Load() == key.generation &&
		frame.lengthKind.Load() == uint64(key.length)<<8|uint64(key.kind)
}

func (c *PageCache) tryPinFrameReady(
	index int,
	key pageCacheKey,
	lease *PageLease,
) bool {
	if c.closing.Load() || index < 0 || index >= c.frameCount {
		return false
	}
	frame := c.residentFrame(index)
	if frame == nil {
		return false
	}
	return c.tryPinFrameReadyActive(index, frame, key, lease)
}

func (c *PageCache) tryPinFrameReadyActive(
	index int,
	frame *pageCacheFrame,
	key pageCacheKey,
	lease *PageLease,
) bool {
	// Fast path: announce first (Add/CAS), then validate. Every identity
	// destroyer bumps epoch before checking pins, and every check-then-act
	// on pins observes either our announcement (and defers) or our
	// validation observes their bump (and we abort): the pair cannot both
	// miss (Dekker exclusion on multi-copy-atomic hardware, which is also
	// what the race detector models). A validated pin therefore guarantees
	// no mutation overlaps the byte window below, and aborting only ever
	// undoes our own announcement, keeping the count exact.
	epoch := frame.epoch.Load()
	pinSlot := c.acquirePinSlot(index)
	usedSlot := pinSlot != 0
	var slot *pageCachePinSlot
	var slotIdx uint8
	if usedSlot {
		slotIdx = (pinSlot & pageCachePinSlotMask) - 1
		slot = &c.pinSlots[slotIdx]
	} else {
		if frame.pins.Add(1) == 0 {
			// Wrapped past saturation: undo and let the slow path report it.
			frame.pins.Add(^uint32(0))
			return false
		}
	}
	if c.closing.Load() || frame.epoch.Load() != epoch ||
		frame.state.Load() != uint32(pageCacheReady) || !frame.matchKey(&key) {
		if usedSlot {
			slot.frame.Store(0)
			if pinSlot&pageCachePinSlotUnpooledBit == 0 {
				pageCacheShardPool.Put(&pageCacheShardIDs[slotIdx])
			}
			if !c.framePinned(index, frame) && frame.flags.Load()&pageCacheFrameDoomed != 0 {
				c.releaseDoomedAny(index)
			}
		} else if frame.pins.Add(^uint32(0)) == 0 &&
			frame.flags.Load()&pageCacheFrameDoomed != 0 {
			c.releaseDoomedAny(index)
		}
		return false
	}
	// Pinned and stable. On the sharded slot path, zero atomic RMWs and zero
	// dirty writes touch pageCacheFrame once its clock bit is set and S3-FIFO
	// frequency is saturated: all cores read the shared frame from L1 while
	// updating only their own P-local, 128-byte-isolated pinSlot.
	if !frame.referenced.Load() {
		frame.referenced.Store(true)
	}
	if flags := frame.flags.Load(); flags&(pageCacheFrameS3FreqMask|pageCacheFramePrefetched) != pageCacheFrameS3FreqMask {
		if flags&pageCacheFrameS3FreqMask != pageCacheFrameS3FreqMask {
			frame.recordS3Hit()
			flags = frame.flags.Load()
		}
		if flags&pageCacheFramePrefetched != 0 {
			if frame.flags.CompareAndSwap(flags, flags&^pageCacheFramePrefetched) {
				c.prefetchHits.Add(1)
			}
		}
	}
	if usedSlot {
		// pinSlot exclusively owns slot, so a plain atomic Store avoids a costly
		// LOCK XADD / LDADDAL RMW while remaining exact and -race clean.
		slot.hits.Store(slot.hits.Load() + 1)
	} else if hits := frame.hits.Add(1); hits == 0 {
		c.cacheHitsBase.Add(1 << 32)
	}
	*lease = PageLease{cache: c, frame: index, key: key,
		payloadLength: frame.payloadLength, page: c.extentBytes(index, key.length),
		epoch: epoch, pinSlot: pinSlot}
	return true
}

// recordFrameHit keeps the resident path's accounting on the frame lock that
// it already owns. The practically unreachable overflow path folds into an
// atomic lifetime total without making every hit contend on one cache line.
func (c *PageCache) recordFrameHit(frame *pageCacheFrame) {
	if frame.hits.Load() != ^uint32(0) {
		frame.hits.Add(1)
		return
	}
	c.cacheHitsBase.Add(uint64(frame.hits.Load()))
	frame.hits.Store(1)
}

func (c *PageCache) lookupLocked(hash uint64, key pageCacheKey) (int, bool) {
	mask := uint64(len(c.table) - 1)
	for probe := uint64(0); probe < uint64(len(c.table)); probe++ {
		entry := c.table[(hash+probe)&mask].Load()
		if entry == cacheTableEmpty {
			return 0, false
		}
		if entry != cacheTableTombstone {
			index := int(entry - 1)
			if c.frameAt(index).loadKey() == key {
				return index, true
			}
		}
	}
	return 0, false
}

func (c *PageCache) insertLocked(hash uint64, index int) {
	if c.tableLive*2 >= len(c.table) && len(c.table) < c.fullTableSize {
		c.growTableLocked()
	} else if c.tombs > len(c.table)/4 {
		c.rebuildTableLocked()
	}
	c.insertTableSlotLocked(hash, index)
	c.tableLive++
}

func (c *PageCache) insertTableSlotLocked(hash uint64, index int) {
	mask := uint64(len(c.table) - 1)
	firstTomb := -1
	for probe := uint64(0); probe < uint64(len(c.table)); probe++ {
		slot := int((hash + probe) & mask)
		switch c.table[slot].Load() {
		case cacheTableEmpty:
			if firstTomb >= 0 {
				slot = firstTomb
				c.tombs--
			}
			c.table[slot].Store(uint32(index) + 1)
			return
		case cacheTableTombstone:
			if firstTomb < 0 {
				firstTomb = slot
			}
		}
	}
	if firstTomb >= 0 {
		c.table[firstTomb].Store(uint32(index) + 1)
		c.tombs--
		return
	}
	panic("storeio: page-cache table capacity invariant")
}

func (c *PageCache) removeLocked(hash uint64, key pageCacheKey) {
	mask := uint64(len(c.table) - 1)
	for probe := uint64(0); probe < uint64(len(c.table)); probe++ {
		slot := (hash + probe) & mask
		entry := c.table[slot].Load()
		if entry == cacheTableEmpty {
			return
		}
		if entry != cacheTableTombstone && c.frameAt(int(entry-1)).loadKey() == key {
			c.table[slot].Store(cacheTableTombstone)
			c.tombs++
			if c.tableLive > 0 {
				c.tableLive--
			}
			return
		}
	}
}

func (c *PageCache) rebuildTableLocked() {
	if c.tableLive*2 >= len(c.table) && len(c.table) < c.fullTableSize {
		c.growTableLocked()
		return
	}
	for index := range c.table {
		c.table[index].Store(cacheTableEmpty)
	}
	c.tombs = 0
	c.tableLive = 0
	for index := range c.frameHigh {
		frame := c.residentFrame(index)
		if frame == nil {
			continue
		}
		state := frame.state.Load()
		if state == pageCacheLoading || state == pageCacheReady {
			c.insertTableSlotLocked(cacheKeyHash(frame.loadKey()), index)
			c.tableLive++
		}
	}
}

func cacheKeyHash(key pageCacheKey) uint64 {
	// Physical extents are at least 4 KiB aligned. Generation must participate:
	// a large cache can retain a clean old page after its offset is safely reused,
	// and offset-only hashing would turn that history into one long probe chain.
	x := key.offset>>12 ^ key.generation*0x9e3779b97f4a7c15 ^
		uint64(key.kind)<<48
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	return x ^ x>>27
}

func pageCacheKeyStamp(key pageCacheKey) uint32 {
	x := key.offset ^ key.logicalID ^ key.generation
	x ^= uint64(key.length)<<32 | uint64(key.kind)<<24
	return uint32(x ^ x>>32)
}

func (c *PageCache) releaseWithSlot(index int, key pageCacheKey, epoch uint64, pinSlot uint8) {
	if index < 0 || index >= c.frameCount {
		return
	}
	frame := c.residentFrame(index)
	if frame == nil {
		return
	}
	if pinSlot != 0 {
		slotIdx := (pinSlot & pageCachePinSlotMask) - 1
		c.pinSlots[slotIdx].frame.Store(0)
		if pinSlot&pageCachePinSlotUnpooledBit == 0 {
			pageCacheShardPool.Put(&pageCacheShardIDs[slotIdx])
		}
		if frame.flags.Load()&pageCacheFrameDoomed == 0 {
			return
		}
		if !c.framePinned(index, frame) {
			c.releaseDoomed(index, key)
		}
		return
	}
	c.release(index, key, epoch)
}

func (c *PageCache) release(index int, key pageCacheKey, epoch uint64) {
	if index < 0 || index >= c.frameCount {
		return
	}
	frame := c.residentFrame(index)
	if frame == nil {
		return
	}
	// Fast path: the lease's pin was counted by our own Add, so undoing it
	// needs no lock. The epoch guard keeps a stale lease (one that
	// outlived its incarnation, which the pin protocol otherwise excludes)
	// from corrupting a recycled frame's count; on mismatch the slow path
	// rechecks under the lock and skips, exactly like the stale-key case.
	if frame.epoch.Load() == epoch {
		if pins := frame.pins.Add(^uint32(0)); pins != 0 {
			return
		}
		// Last unpin stays lock-free: a plain doom-flag read suffices
		// because MarkUnreachable takes over the reset below whenever pins
		// settle to zero after it dooms. No transition ever strands.
		if frame.flags.Load()&pageCacheFrameDoomed == 0 {
			return
		}
		// The counted pin is already undone above, so hand directly to
		// the resetting slow path without decrementing again. Its
		// recheck tolerates a racing repin.
		c.releaseDoomed(index, key)
		return
	}
	releaseDoomed := false
	frame.lock.Lock()
	// Offset plus generation uniquely names a physical immutable extent. The
	// stale-copy check remains cheap and cannot decrement a reused frame.
	if frame.offset.Load() == key.offset && frame.generation.Load() == key.generation && frame.pins.Load() != 0 {
		frame.pins.Add(^uint32(0))
		// Drain racing transients before the doom decision: deciding on an
		// un-drained count strands a doomed frame when the transient aborts
		// instead of releasing.
		c.drainFramePins(index, frame)
		releaseDoomed = !c.framePinned(index, frame) && frame.flags.Load()&pageCacheFrameDoomed != 0
	}
	frame.lock.Unlock()
	if releaseDoomed {
		c.releaseDoomed(index, key)
	}
}

// releaseDoomed is the last-unpin slow path. Ordinary releases retain their
// frame-lock-only path. A reset mutates the lookup table and block allocator,
// so the slow path drops the frame lock before taking c.mu and then reacquires
// the locks in the cache-wide c.mu -> frame.lock order. The recheck tolerates a
// stale lookup briefly repinning the doomed bytes or replacement recycling the
// frame while the locks were dropped.
func (c *PageCache) releaseDoomed(index int, key pageCacheKey) {
	c.mu.Lock()
	frame := c.frameAt(index)
	frame.lock.Lock()
	// Absorb transient lock-free announcements before deciding: a deferred
	// reset is only sound when pins imply a genuine holder, because only a
	// genuine holder's release retries. Transients abort without retrying,
	// so deciding on an un-drained count strands doomed frames.
	c.drainFramePins(index, frame)
	if frame.state.Load() == uint32(pageCacheReady) && frame.loadKey() == key &&
		!c.framePinned(index, frame) &&
		frame.flags.Load()&pageCacheFrameWritePinned == 0 &&
		frame.flags.Load()&pageCacheFrameDoomed != 0 {
		// A racing reader can validate between the recheck and the reset;
		// its abort is already guaranteed. On a transient report, keep the
		// doomed frame: the next release retries on the same path.
		if c.resetExtentLocked(index) {
			c.cond.Broadcast()
		}
	}
	frame.lock.Unlock()
	c.mu.Unlock()
}

// releaseDoomedAny is the transient-abort counterpart to releaseDoomed: a
// racing tryPinFrameReady that probed with a mismatched key can be the final
// pins decrement (1 -> 0) after both the real holder's release and
// MarkUnreachable observed pins != 0. Resetting any unpinned doomed frame at
// index closes that stranding window.
func (c *PageCache) releaseDoomedAny(index int) {
	c.mu.Lock()
	frame := c.frameAt(index)
	frame.lock.Lock()
	c.drainFramePins(index, frame)
	if frame.state.Load() == uint32(pageCacheReady) &&
		!c.framePinned(index, frame) &&
		frame.flags.Load()&pageCacheFrameWritePinned == 0 &&
		frame.flags.Load()&pageCacheFrameDoomed != 0 {
		if c.resetExtentLocked(index) {
			c.cond.Broadcast()
		}
	}
	frame.lock.Unlock()
	c.mu.Unlock()
}
