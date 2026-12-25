package storeio

import (
	"sync/atomic"
)

const (
	// Start the open-addressed lookup table small so low-residency tables on a
	// large ResidentBytes budget avoid reserving 128 KiB-1 MiB of empty slots.
	// It doubles on demand up to fullTableSize under c.mu.
	pageCacheInitialTableSize = 512

	// Lazy initial capacities for the S3-FIFO queues and ghost ring. Both grow
	// on demand up to the cache's slot budget while keeping zero-eviction
	// tables near 0 B of eviction metadata.
	pageCacheInitialS3RingCap  = 64
	pageCacheInitialS3GhostCap = 128
)

type pageCacheTable struct {
	slots []atomic.Uint32
	mask  uint64
}

func (c *PageCache) initDirectory(slots, span int) {
	c.frameCount = slots
	if slots > frameBlockSize {
		c.frameBlocks = make([]atomic.Pointer[pageCacheFrameBlock], (slots-1)/frameBlockSize)
	}
	c.stripeBlocks = make([]atomic.Pointer[pageCacheStripeBlock], (slots+frameBlockSize-1)/frameBlockSize)
	zones := (slots + span - 1) / span
	fullTableSize := 2
	for fullTableSize < slots*2 {
		fullTableSize <<= 1
	}
	c.fullTableSize = fullTableSize
	initTableSize := min(fullTableSize, pageCacheInitialTableSize)
	tbl := &pageCacheTable{
		slots: make([]atomic.Uint32, initTableSize),
		mask:  uint64(initTableSize - 1),
	}
	// Every directory slice lives on the pointer-free Go heap so lock-free
	// validators reading a stale frame hint after Close never touch unmapped
	// memory.
	c.firstFrames = make([]pageCacheFrame, min(slots, frameBlockSize))
	c.table = tbl.slots
	c.tableView.Store(tbl)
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

func (c *PageCache) growTableLocked() {
	nextSize := min(len(c.table)*2, c.fullTableSize)
	if nextSize <= len(c.table) {
		return
	}
	next := &pageCacheTable{
		slots: make([]atomic.Uint32, nextSize),
		mask:  uint64(nextSize - 1),
	}
	c.table = next.slots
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
	// Publish atomically after populating; any lock-free reader holding the
	// previous table simply falls back to c.mu on a miss and still validates
	// full frame identity + epoch on a hit.
	c.tableView.Store(next)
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

type pageCacheStripeBlock [frameBlockSize]atomic.Pointer[compactStripeHeaderCacheEntry]

// stripeAt returns the parsed leaf header kept for frame i, or nil. The entry
// names the epoch it was parsed in, so a reader checks it before use.
func (c *PageCache) stripeAt(i int) *compactStripeHeaderCacheEntry {
	if block := c.stripeBlocks[i/frameBlockSize].Load(); block != nil {
		return block[i%frameBlockSize].Load()
	}
	return nil
}

// takeStripe returns an entry that no reader can see, reusing one that
// dropStripe took off a frame.
func (c *PageCache) takeStripe() *compactStripeHeaderCacheEntry {
	if c.spareStripeLock.TryLock() {
		defer c.spareStripeLock.Unlock()
		if n := len(c.spareStripes); n != 0 {
			e := c.spareStripes[n-1]
			c.spareStripes = c.spareStripes[:n-1]
			return e
		}
	}
	return new(compactStripeHeaderCacheEntry)
}

func (c *PageCache) returnStripe(e *compactStripeHeaderCacheEntry) {
	c.spareStripeLock.Lock()
	c.spareStripes = append(c.spareStripes, e)
	c.spareStripeLock.Unlock()
}

// keepStripe publishes e for frame i, which the caller has pinned. The first
// reader to publish wins. An entry of an earlier epoch, left by a reset that
// failed, may still have readers, so it is replaced and not reused.
func (c *PageCache) keepStripe(i int, e *compactStripeHeaderCacheEntry) {
	slot := &c.stripeBlocks[i/frameBlockSize]
	block := slot.Load()
	if block == nil {
		block = new(pageCacheStripeBlock)
		if !slot.CompareAndSwap(nil, block) {
			block = slot.Load()
		}
	}
	entry := &block[i%frameBlockSize]
	old := entry.Load()
	if old != nil && old.epoch == e.epoch || !entry.CompareAndSwap(old, e) {
		c.returnStripe(e)
	}
}

// dropStripe takes the entry off frame i. Only a pinned reader looks at an
// entry, and the caller has drained the pins, so the next leaf can reuse it.
func (c *PageCache) dropStripe(i int) {
	if c.stripeAt(i) == nil {
		return
	}
	block := c.stripeBlocks[i/frameBlockSize].Load()
	if e := block[i%frameBlockSize].Swap(nil); e != nil {
		c.returnStripe(e)
	}
}

// --- S3-FIFO scan-resistant eviction wired onto PageCache frames ---

func pageCacheGhostKey(key pageCacheKey) uint64 {
	h := s3MixHash(key.offset ^ (key.logicalID * 0x9e3779b97f4a7c15))
	h ^= s3MixHash(key.generation ^ (uint64(key.length) << 8) ^ uint64(key.kind))
	return s3MixHash(h)
}

func s3FrameFreq(frame *pageCacheFrame) uint32 {
	return (frame.flags.Load() & pageCacheFrameS3FreqMask) >> pageCacheFrameS3FreqShift
}

// recordS3FrameHit increments the frame's 2-bit saturating S3-FIFO counter.
// Once saturated at 3, repeated hits perform zero atomic RMWs and zero
// cache-line writes on the shared pageCacheFrame.
func recordS3FrameHit(frame *pageCacheFrame) {
	flags := frame.flags.Load()
	cur := (flags & pageCacheFrameS3FreqMask) >> pageCacheFrameS3FreqShift
	if cur == 3 {
		return
	}
	for cur < 3 {
		next := (flags &^ pageCacheFrameS3FreqMask) | ((cur + 1) << pageCacheFrameS3FreqShift)
		if frame.flags.CompareAndSwap(flags, next) {
			return
		}
		flags = frame.flags.Load()
		cur = (flags & pageCacheFrameS3FreqMask) >> pageCacheFrameS3FreqShift
	}
}

func decS3FrameFreq(frame *pageCacheFrame) bool {
	flags := frame.flags.Load()
	for {
		cur := (flags & pageCacheFrameS3FreqMask) >> pageCacheFrameS3FreqShift
		if cur == 0 {
			return false
		}
		next := (flags &^ pageCacheFrameS3FreqMask) | ((cur - 1) << pageCacheFrameS3FreqShift)
		if frame.flags.CompareAndSwap(flags, next) {
			return true
		}
		flags = frame.flags.Load()
	}
}

func (r *pageCacheS3Ring) pushRaw(gen, idx uint32) {
	if int(r.count) == len(r.buf) {
		return
	}
	r.buf[r.tail] = (uint64(gen) << 32) | uint64(idx)
	r.tail++
	if int(r.tail) == len(r.buf) {
		r.tail = 0
	}
	r.count++
}

func (r *pageCacheS3Ring) popRaw() (gen, idx uint32, ok bool) {
	if r.count == 0 {
		return 0, 0, false
	}
	v := r.buf[r.head]
	r.head++
	if int(r.head) == len(r.buf) {
		r.head = 0
	}
	r.count--
	return uint32(v >> 32), uint32(v), true
}

func (c *PageCache) s3PushLocked(r *pageCacheS3Ring, isMain bool, gen, idx uint32) {
	if len(r.buf) == 0 {
		initCap := min(max(c.frameCount, 1), pageCacheInitialS3RingCap)
		r.buf = make([]uint64, initCap)
	} else if int(r.count) == len(r.buf) {
		c.s3CompactRingLocked(r, isMain)
		if int(r.count) == len(r.buf) {
			if len(r.buf) >= c.frameCount {
				return
			}
			newCap := min(len(r.buf)*2, c.frameCount)
			grown := make([]uint64, newCap)
			n := int(r.count)
			for i := range n {
				g, id, _ := r.popRaw()
				grown[i] = (uint64(g) << 32) | uint64(id)
			}
			r.buf = grown
			r.head = 0
			r.tail = uint32(n)
			r.count = uint32(n)
		}
	}
	r.pushRaw(gen, idx)
}

func (c *PageCache) s3CompactRingLocked(r *pageCacheS3Ring, isMain bool) {
	n := int(r.count)
	write := 0
	for range n {
		gen, idx, ok := r.popRaw()
		if !ok {
			break
		}
		frame := c.residentFrame(int(idx))
		if frame == nil {
			continue
		}
		state := frame.state.Load()
		if (state == pageCacheLoading || state == pageCacheReady) &&
			uint32(frame.epoch.Load()) == gen &&
			(frame.flags.Load()&pageCacheFrameInMain != 0) == isMain {
			r.buf[write] = (uint64(gen) << 32) | uint64(idx)
			write++
		}
	}
	r.head = 0
	r.tail = uint32(write)
	if write == len(r.buf) {
		r.tail = 0
	}
	r.count = uint32(write)
}

func (c *PageCache) reserveS3FIFOLocked(span int) (int, bool) {
	if c.s3.small.count == 0 && c.s3.main.count == 0 {
		return 0, false
	}
	pageSize := c.options.PageSize
	activeCap := max(1, c.maxActiveSlots)
	shrunk := c.maxActiveSlots < c.frameCount
	smallTarget := max(1, activeCap/10)
	maxSteps := (int(c.s3.small.count) + int(c.s3.main.count) + activeCap) * 2
	skipped := 0
	mainBlocked := false

	for range maxSteps {
		if skipped >= activeCap {
			return 0, false
		}
		var (
			fromMain bool
			ok       bool
		)
		switch {
		case int(c.s3.small.count) > smallTarget || (c.s3.small.count > 0 && (c.s3.main.count == 0 || mainBlocked)):
			fromMain = false
			ok = true
		case c.s3.main.count > 0:
			fromMain = true
			ok = true
		case c.s3.small.count > 0:
			fromMain = false
			ok = true
		default:
			return 0, false
		}
		if !ok {
			return 0, false
		}

		ring := &c.s3.small
		if fromMain {
			ring = &c.s3.main
		}
		gen, uIdx, popped := ring.popRaw()
		if !popped {
			continue
		}
		index := int(uIdx)
		frame := c.residentFrame(index)
		if frame == nil || frame.state.Load() != uint32(pageCacheReady) ||
			uint32(frame.epoch.Load()) != gen ||
			(frame.flags.Load()&pageCacheFrameInMain != 0) != fromMain {
			continue
		}
		frame.lock.Lock()
		if frame.state.Load() != uint32(pageCacheReady) ||
			uint32(frame.epoch.Load()) != gen ||
			(frame.flags.Load()&pageCacheFrameInMain != 0) != fromMain {
			frame.lock.Unlock()
			continue
		}
		if frame.dirty != 0 || c.framePinned(index, frame) ||
			frame.flags.Load()&pageCacheFrameWritePinned != 0 {
			frame.lock.Unlock()
			c.s3PushLocked(ring, fromMain, gen, uIdx)
			skipped++
			if fromMain && skipped >= int(c.s3.main.count) {
				mainBlocked = true
			}
			continue
		}
		if !fromMain {
			if s3FrameFreq(frame) > 0 {
				// Promote hot page from Small to Main, clearing freq.
				flags := frame.flags.Load()
				for !frame.flags.CompareAndSwap(flags, (flags&^pageCacheFrameS3FreqMask)|pageCacheFrameInMain) {
					flags = frame.flags.Load()
				}
				frame.lock.Unlock()
				c.s3PushLocked(&c.s3.main, true, gen, uIdx)
				c.s3.promotions++
				mainBlocked = false
				continue
			}
			key := frame.loadKey()
			evictedSpan := int(frame.reservationSpan)
			if !c.resetExtentLocked(index) {
				frame.lock.Unlock()
				continue
			}
			frame.lock.Unlock()
			c.s3GhostPushLocked(pageCacheGhostKey(key), activeCap)
			c.evictions++
			c.s3.smallEvicts++
			if c.reservedSlots+span <= c.maxActiveSlots {
				if start, got := c.blocks.take(span); got {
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
			continue
		}

		// Main queue: decrement freq for multi-chance protection; evict at 0.
		if decS3FrameFreq(frame) {
			frame.lock.Unlock()
			c.s3PushLocked(&c.s3.main, true, gen, uIdx)
			continue
		}
		evictedSpan := int(frame.reservationSpan)
		if !c.resetExtentLocked(index) {
			frame.lock.Unlock()
			continue
		}
		frame.lock.Unlock()
		c.evictions++
		c.s3.mainEvicts++
		if c.reservedSlots+span <= c.maxActiveSlots {
			if start, got := c.blocks.take(span); got {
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
	}
	return 0, false
}

func (c *PageCache) s3GhostPushLocked(fp uint64, activeCap int) {
	s := &c.s3
	targetCap := max(1, activeCap-max(1, activeCap/10))
	if s.ghostCap < targetCap {
		s.ghostCap = targetCap
	}
	if len(s.ghostKeys) == 0 {
		initCap := min(s.ghostCap, pageCacheInitialS3GhostCap)
		gSize := s3TableSize(initCap)
		s.ghostKeys = make([]uint64, initCap)
		s.ghostLive = make([]uint8, initCap)
		s.ghostTable = make([]uint32, gSize)
		s.ghostMask = uint64(gSize - 1)
	}
	h := s3MixHash(fp)
	if s.ghostContainsLocked(fp, h) {
		return
	}
	if s.ghostHead == 0 && len(s.ghostKeys) < s.ghostCap {
		c.s3GhostGrowLocked()
	}
	if s.ghostTombs > len(s.ghostTable)/4 {
		s.ghostRehashLocked()
	}
	slot := s.ghostHead
	if s.ghostLive[slot] != 0 {
		old := s.ghostKeys[slot]
		s.ghostTableRemoveLocked(s3MixHash(old), uint32(slot))
		s.ghostLive[slot] = 0
		s.ghostCount--
	}
	s.ghostKeys[slot] = fp
	s.ghostLive[slot] = 1
	s.ghostCount++
	s.ghostTableInsertLocked(h, uint32(slot))
	s.ghostHead++
	if s.ghostHead == len(s.ghostKeys) {
		s.ghostHead = 0
	}
}

func (c *PageCache) s3GhostGrowLocked() {
	s := &c.s3
	newCap := min(len(s.ghostKeys)*2, s.ghostCap)
	keys := make([]uint64, newCap)
	live := make([]uint8, newCap)
	copy(keys, s.ghostKeys)
	copy(live, s.ghostLive)
	gSize := s3TableSize(newCap)
	s.ghostHead = len(s.ghostKeys)
	s.ghostKeys = keys
	s.ghostLive = live
	s.ghostTable = make([]uint32, gSize)
	s.ghostMask = uint64(gSize - 1)
	s.ghostRehashLocked()
}

func (c *PageCache) s3GhostPopLocked(fp uint64) bool {
	s := &c.s3
	if len(s.ghostTable) == 0 || s.ghostCount == 0 {
		return false
	}
	h := s3MixHash(fp)
	pos := h & s.ghostMask
	for range len(s.ghostTable) {
		e := s.ghostTable[pos]
		if e == s3TableEmpty {
			return false
		}
		if e != s3TableTomb {
			slot := e - 1
			if s.ghostLive[slot] != 0 && s.ghostKeys[slot] == fp {
				s.ghostTable[pos] = s3TableTomb
				s.ghostTombs++
				s.ghostLive[slot] = 0
				s.ghostCount--
				return true
			}
		}
		pos = (pos + 1) & s.ghostMask
	}
	return false
}

func (s *pageCacheS3State) ghostContainsLocked(fp, h uint64) bool {
	pos := h & s.ghostMask
	for range len(s.ghostTable) {
		e := s.ghostTable[pos]
		if e == s3TableEmpty {
			return false
		}
		if e != s3TableTomb {
			slot := e - 1
			if s.ghostLive[slot] != 0 && s.ghostKeys[slot] == fp {
				return true
			}
		}
		pos = (pos + 1) & s.ghostMask
	}
	return false
}

func (s *pageCacheS3State) ghostTableInsertLocked(h uint64, slot uint32) {
	pos := h & s.ghostMask
	firstTomb := -1
	for range len(s.ghostTable) {
		e := s.ghostTable[pos]
		if e == s3TableEmpty {
			if firstTomb >= 0 {
				s.ghostTable[firstTomb] = slot + 1
				s.ghostTombs--
			} else {
				s.ghostTable[pos] = slot + 1
			}
			return
		}
		if e == s3TableTomb && firstTomb < 0 {
			firstTomb = int(pos)
		}
		pos = (pos + 1) & s.ghostMask
	}
	if firstTomb >= 0 {
		s.ghostTable[firstTomb] = slot + 1
		s.ghostTombs--
	}
}

func (s *pageCacheS3State) ghostTableRemoveLocked(h uint64, slot uint32) {
	pos := h & s.ghostMask
	for range len(s.ghostTable) {
		e := s.ghostTable[pos]
		if e == s3TableEmpty {
			return
		}
		if e != s3TableTomb && e-1 == slot {
			s.ghostTable[pos] = s3TableTomb
			s.ghostTombs++
			return
		}
		pos = (pos + 1) & s.ghostMask
	}
}

func (s *pageCacheS3State) ghostRehashLocked() {
	clear(s.ghostTable)
	s.ghostTombs = 0
	for i := range s.ghostKeys {
		if s.ghostLive[i] == 0 {
			continue
		}
		pos := s3MixHash(s.ghostKeys[i]) & s.ghostMask
		for s.ghostTable[pos] != s3TableEmpty {
			pos = (pos + 1) & s.ghostMask
		}
		s.ghostTable[pos] = uint32(i + 1)
	}
}
