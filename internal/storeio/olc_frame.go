package storeio

import (
	"math/bits"
	"runtime"
	"sync"
	"sync/atomic"
)

const (
	olcLockBit uint64 = 1

	olcStateEvicted uint32 = 0
	olcStateHot     uint32 = 1
	olcStateCooling uint32 = 2

	olcTableEmpty uint32 = 0
	olcTableTomb  uint32 = ^uint32(0)

	olcMaxRehashSpin = 64
)

// OLCStats captures residency and lifecycle counters for an OLCFrameTable.
// Hot read hits perform zero atomic writes to keep multi-core reads uncontended.
type OLCStats struct {
	Cap        int
	Len        int
	HotLen     int
	CoolingLen int
	Coolings   uint64
	Reheats    uint64
	Evictions  uint64
	Retries    uint64
}

// OLCReadGuard represents an optimistic read snapshot on a single frame.
// Callers read payload fields via ReadVal, which validates the frame version
// and returns ok=false if a concurrent writer or eviction intervened.
type OLCReadGuard struct {
	frame   *olcFrame
	pageID  uint64
	version uint64
}

// olcFrame is a 64-byte cache-line-aligned, pointer-free buffer frame.
// All fields read concurrently under an optimistic ReadGuard are atomic to
// guarantee formal Go memory model race freedom with zero unsafe code.
type olcFrame struct {
	version    atomic.Uint64
	pageID     atomic.Uint64
	val        atomic.Uint64
	tag        atomic.Uint64
	state      atomic.Uint32
	coolingGen atomic.Uint32
	_          [24]byte
}

func (f *olcFrame) tryLock() (uint64, bool) {
	v := f.version.Load()
	if v&olcLockBit != 0 {
		return 0, false
	}
	if f.version.CompareAndSwap(v, v|olcLockBit) {
		return v, true
	}
	return 0, false
}

func (f *olcFrame) lock() uint64 {
	for {
		if v, ok := f.tryLock(); ok {
			return v
		}
		runtime.Gosched()
	}
}

func (f *olcFrame) unlock(prevVersion uint64) {
	// Advance version to the next even number, clearing the lock bit.
	f.version.Store((prevVersion | olcLockBit) + 1)
}

func olcHashPage(pageID uint64) uint64 {
	pageID ^= pageID >> 30
	pageID *= 0xbf58476d1ce4e5b9
	pageID ^= pageID >> 27
	pageID *= 0x94d049bb133111eb
	pageID ^= pageID >> 31
	return pageID
}

// OLCFrameTable implements an optimistic lock-coupling buffer frame table with
// a Hot -> Cooling -> Evicted cooling stage. Hot read hits take zero locks
// and perform zero atomic writes, scaling cleanly across many cores.
type OLCFrameTable struct {
	frames     []olcFrame
	capacity   int
	coolingCap int

	table []atomic.Uint32
	mask  uint64

	// dirMu serializes cold structural mutations (Insert, Remove, cooling sweep, rehash).
	// Hot read paths never acquire dirMu.
	dirMu       sync.Mutex
	dirVersion  atomic.Uint64
	freeList    []uint32
	tombCount   int
	coolRing    []uint64
	coolHead    int
	coolTail    int
	coolCount   int
	coolCursor  int
	liveCount   int
	coolingStat atomic.Uint64
	reheatStat  atomic.Uint64
	evictStat   atomic.Uint64
	retryStat   atomic.Uint64
}

// NewOLCFrameTable constructs a fixed-capacity, pointer-free OLCFrameTable.
func NewOLCFrameTable(capacity int) *OLCFrameTable {
	if capacity < 4 {
		capacity = 4
	}
	coolingCap := max(1, capacity/10)
	tableSize := 1 << bits.Len(uint(capacity*2-1))
	t := &OLCFrameTable{
		frames:     make([]olcFrame, capacity),
		capacity:   capacity,
		coolingCap: coolingCap,
		table:      make([]atomic.Uint32, tableSize),
		mask:       uint64(tableSize - 1),
		freeList:   make([]uint32, capacity),
		coolRing:   make([]uint64, capacity),
	}
	for i := range capacity {
		t.freeList[i] = uint32(capacity - 1 - i)
	}
	return t
}

func (t *OLCFrameTable) lookupLockFree(pageID uint64) (frameIdx uint32, v uint64, ok bool) {
	for spin := 0; spin < olcMaxRehashSpin; spin++ {
		d1 := t.dirVersion.Load()
		if d1&olcLockBit != 0 {
			runtime.Gosched()
			continue
		}
		pos := olcHashPage(pageID) & t.mask
		found := false
		for range len(t.table) {
			e := t.table[pos].Load()
			if e == olcTableEmpty {
				break
			}
			if e != olcTableTomb {
				idx := e - 1
				f := &t.frames[idx]
				fv := f.version.Load()
				if fv&olcLockBit != 0 {
					t.retryStat.Add(1)
					runtime.Gosched()
					found = false
					pos = olcHashPage(pageID) & t.mask
					break
				}
				if f.state.Load() != olcStateEvicted && f.pageID.Load() == pageID && f.version.Load() == fv {
					if t.dirVersion.Load() == d1 {
						return idx, fv, true
					}
					found = false
					break
				}
			}
			pos = (pos + 1) & t.mask
			found = true
		}
		if t.dirVersion.Load() == d1 {
			if !found {
				return 0, 0, false
			}
			return 0, 0, false
		}
	}
	return 0, 0, false
}

// BeginRead acquires an optimistic ReadGuard for pageID without taking any lock.
// If the page is Hot, zero atomic writes occur. If the page is Cooling, it is
// instantly re-heated back to Hot so the cooling sweeper skips it.
func (t *OLCFrameTable) BeginRead(pageID uint64) (OLCReadGuard, bool) {
	for {
		idx, v, ok := t.lookupLockFree(pageID)
		if !ok {
			return OLCReadGuard{}, false
		}
		f := &t.frames[idx]
		st := f.state.Load()
		if st == olcStateEvicted {
			return OLCReadGuard{}, false
		}
		if st == olcStateCooling {
			// Instant re-heat: rescue page before cooling sweeper evicts it.
			if f.state.CompareAndSwap(olcStateCooling, olcStateHot) {
				t.reheatStat.Add(1)
			}
		}
		if f.version.Load() != v || f.pageID.Load() != pageID || f.state.Load() == olcStateEvicted {
			t.retryStat.Add(1)
			runtime.Gosched()
			continue
		}
		return OLCReadGuard{frame: f, pageID: pageID, version: v}, true
	}
}

// ReadVal reads (val, tag) from a frame under guard and verifies that no
// concurrent writer or eviction invalidated guard.
func (t *OLCFrameTable) ReadVal(g OLCReadGuard) (val, tag uint64, ok bool) {
	if g.frame == nil {
		return 0, 0, false
	}
	f := g.frame
	v := f.val.Load()
	tg := f.tag.Load()
	if f.version.Load() != g.version || f.state.Load() == olcStateEvicted || f.pageID.Load() != g.pageID {
		return 0, 0, false
	}
	return v, tg, true
}

// Read performs a complete optimistic read of pageID, retrying automatically
// on concurrent modifications. Hot hits perform zero atomic writes.
func (t *OLCFrameTable) Read(pageID uint64) (val, tag uint64, found bool) {
	for {
		g, ok := t.BeginRead(pageID)
		if !ok {
			return 0, 0, false
		}
		if v, tg, valid := t.ReadVal(g); valid {
			return v, tg, true
		}
		t.retryStat.Add(1)
		runtime.Gosched()
	}
}

// Write updates an existing resident page under its exclusive version latch.
// Returns false if pageID is not currently resident. Re-heats if Cooling.
func (t *OLCFrameTable) Write(pageID, val, tag uint64) bool {
	for {
		idx, _, ok := t.lookupLockFree(pageID)
		if !ok {
			return false
		}
		f := &t.frames[idx]
		prev, locked := f.tryLock()
		if !locked {
			t.retryStat.Add(1)
			runtime.Gosched()
			continue
		}
		st := f.state.Load()
		if st == olcStateEvicted || f.pageID.Load() != pageID {
			f.unlock(prev)
			return false
		}
		f.val.Store(val)
		f.tag.Store(tag)
		if st == olcStateCooling {
			f.state.Store(olcStateHot)
			t.reheatStat.Add(1)
		}
		f.unlock(prev)
		return true
	}
}

// Insert inserts or updates (pageID, val, tag). When full, it advances the
// Hot -> Cooling stage and evicts a page that remained unreferenced while
// cooling. Returns (evictedPageID, true) when an eviction occurred.
func (t *OLCFrameTable) Insert(pageID, val, tag uint64) (evictedPage uint64, evicted bool) {
	t.dirMu.Lock()
	defer t.dirMu.Unlock()

	if idx, ok := t.tableLookupLocked(pageID); ok {
		f := &t.frames[idx]
		prev := f.lock()
		f.val.Store(val)
		f.tag.Store(tag)
		if f.state.Load() == olcStateCooling {
			f.state.Store(olcStateHot)
			t.reheatStat.Add(1)
		}
		f.unlock(prev)
		return 0, false
	}

	if len(t.freeList) == 0 {
		evictedPage, evicted = t.evictOneLocked()
	}

	idx := t.freeList[len(t.freeList)-1]
	t.freeList = t.freeList[:len(t.freeList)-1]

	f := &t.frames[idx]
	prev := f.lock()
	f.pageID.Store(pageID)
	f.val.Store(val)
	f.tag.Store(tag)
	f.state.Store(olcStateHot)
	f.unlock(prev)

	t.tableInsertLocked(pageID, idx)
	t.liveCount++

	// Keep a steady cooling pool once the table nears capacity.
	if t.liveCount >= t.capacity && t.coolCount < t.coolingCap {
		t.coolOneLocked()
	}
	return evictedPage, evicted
}

// Remove evicts pageID if resident and returns true if removed.
func (t *OLCFrameTable) Remove(pageID uint64) bool {
	t.dirMu.Lock()
	defer t.dirMu.Unlock()

	idx, ok := t.tableLookupLocked(pageID)
	if !ok {
		return false
	}
	f := &t.frames[idx]
	prev := f.lock()
	f.state.Store(olcStateEvicted)
	f.coolingGen.Add(1)
	f.val.Store(0)
	f.tag.Store(0)
	f.unlock(prev)

	t.tableRemoveLocked(pageID)
	t.freeList = append(t.freeList, idx)
	t.liveCount--
	return true
}

// CoolStep transitions up to one Hot frame into the Cooling stage.
func (t *OLCFrameTable) CoolStep() int {
	t.dirMu.Lock()
	defer t.dirMu.Unlock()
	if t.coolOneLocked() {
		return 1
	}
	return 0
}

// Stats returns a snapshot of buffer residency and lifecycle statistics.
func (t *OLCFrameTable) Stats() OLCStats {
	t.dirMu.Lock()
	defer t.dirMu.Unlock()
	var hot, cooling int
	for i := range t.frames {
		switch t.frames[i].state.Load() {
		case olcStateHot:
			hot++
		case olcStateCooling:
			cooling++
		}
	}
	return OLCStats{
		Cap:        t.capacity,
		Len:        hot + cooling,
		HotLen:     hot,
		CoolingLen: cooling,
		Coolings:   t.coolingStat.Load(),
		Reheats:    t.reheatStat.Load(),
		Evictions:  t.evictStat.Load(),
		Retries:    t.retryStat.Load(),
	}
}

func (t *OLCFrameTable) coolOneLocked() bool {
	if t.coolCount == len(t.coolRing) {
		t.compactCoolRingLocked()
		if t.coolCount == len(t.coolRing) {
			return false
		}
	}
	for range len(t.frames) {
		idx := t.coolCursor
		t.coolCursor++
		if t.coolCursor == len(t.frames) {
			t.coolCursor = 0
		}
		f := &t.frames[idx]
		if f.state.Load() != olcStateHot {
			continue
		}
		if f.state.CompareAndSwap(olcStateHot, olcStateCooling) {
			gen := f.coolingGen.Add(1)
			t.pushCoolRingLocked(gen, uint32(idx))
			t.coolingStat.Add(1)
			return true
		}
	}
	return false
}

func (t *OLCFrameTable) evictOneLocked() (uint64, bool) {
	for {
		if t.coolCount == 0 {
			if !t.coolOneLocked() {
				return 0, false
			}
		}
		gen, idx, ok := t.popCoolRingLocked()
		if !ok {
			continue
		}
		f := &t.frames[idx]
		if f.state.Load() != olcStateCooling || f.coolingGen.Load() != gen {
			// Page was re-heated or removed; skip stale ring entry lazily.
			continue
		}
		prev, locked := f.tryLock()
		if !locked {
			continue
		}
		if f.state.Load() != olcStateCooling || f.coolingGen.Load() != gen {
			f.unlock(prev)
			continue
		}
		evPage := f.pageID.Load()
		f.state.Store(olcStateEvicted)
		f.coolingGen.Add(1)
		f.val.Store(0)
		f.tag.Store(0)
		f.unlock(prev)

		t.tableRemoveLocked(evPage)
		t.freeList = append(t.freeList, idx)
		t.liveCount--
		t.evictStat.Add(1)
		return evPage, true
	}
}

func (t *OLCFrameTable) pushCoolRingLocked(gen, idx uint32) {
	if t.coolCount == len(t.coolRing) {
		t.compactCoolRingLocked()
	}
	if t.coolCount == len(t.coolRing) {
		return
	}
	t.coolRing[t.coolTail] = (uint64(gen) << 32) | uint64(idx)
	t.coolTail++
	if t.coolTail == len(t.coolRing) {
		t.coolTail = 0
	}
	t.coolCount++
}

func (t *OLCFrameTable) popCoolRingLocked() (gen, idx uint32, ok bool) {
	if t.coolCount == 0 {
		return 0, 0, false
	}
	v := t.coolRing[t.coolHead]
	t.coolHead++
	if t.coolHead == len(t.coolRing) {
		t.coolHead = 0
	}
	t.coolCount--
	return uint32(v >> 32), uint32(v), true
}

func (t *OLCFrameTable) compactCoolRingLocked() {
	n := t.coolCount
	write := 0
	for range n {
		gen, idx, ok := t.popCoolRingLocked()
		if !ok {
			break
		}
		f := &t.frames[idx]
		if f.state.Load() == olcStateCooling && f.coolingGen.Load() == gen {
			t.coolRing[write] = (uint64(gen) << 32) | uint64(idx)
			write++
		}
	}
	t.coolHead = 0
	t.coolTail = write
	if write == len(t.coolRing) {
		t.coolTail = 0
	}
	t.coolCount = write
}

func (t *OLCFrameTable) tableLookupLocked(pageID uint64) (uint32, bool) {
	pos := olcHashPage(pageID) & t.mask
	for range len(t.table) {
		e := t.table[pos].Load()
		if e == olcTableEmpty {
			return 0, false
		}
		if e != olcTableTomb {
			idx := e - 1
			if t.frames[idx].state.Load() != olcStateEvicted && t.frames[idx].pageID.Load() == pageID {
				return idx, true
			}
		}
		pos = (pos + 1) & t.mask
	}
	return 0, false
}

func (t *OLCFrameTable) tableInsertLocked(pageID uint64, idx uint32) {
	if t.tombCount > len(t.table)/4 {
		t.tableRehashLocked()
	}
	pos := olcHashPage(pageID) & t.mask
	firstTomb := -1
	for range len(t.table) {
		e := t.table[pos].Load()
		if e == olcTableEmpty {
			if firstTomb >= 0 {
				t.table[firstTomb].Store(idx + 1)
				t.tombCount--
			} else {
				t.table[pos].Store(idx + 1)
			}
			return
		}
		if e == olcTableTomb && firstTomb < 0 {
			firstTomb = int(pos)
		}
		pos = (pos + 1) & t.mask
	}
	if firstTomb >= 0 {
		t.table[firstTomb].Store(idx + 1)
		t.tombCount--
	}
}

func (t *OLCFrameTable) tableRemoveLocked(pageID uint64) {
	pos := olcHashPage(pageID) & t.mask
	for range len(t.table) {
		e := t.table[pos].Load()
		if e == olcTableEmpty {
			return
		}
		if e != olcTableTomb && t.frames[e-1].pageID.Load() == pageID {
			t.table[pos].Store(olcTableTomb)
			t.tombCount++
			return
		}
		pos = (pos + 1) & t.mask
	}
}

func (t *OLCFrameTable) tableRehashLocked() {
	dv := t.dirVersion.Load()
	t.dirVersion.Store(dv | olcLockBit)
	for i := range t.table {
		t.table[i].Store(olcTableEmpty)
	}
	t.tombCount = 0
	for i := range t.frames {
		if t.frames[i].state.Load() == olcStateEvicted {
			continue
		}
		pos := olcHashPage(t.frames[i].pageID.Load()) & t.mask
		for t.table[pos].Load() != olcTableEmpty {
			pos = (pos + 1) & t.mask
		}
		t.table[pos].Store(uint32(i + 1))
	}
	t.dirVersion.Store((dv | olcLockBit) + 1)
}
