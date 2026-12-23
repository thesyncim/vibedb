// Package ledger provides a single, goroutine-free, deamortized maintenance
// debt accountant shared across storage and index structures (delta fold,
// leaf coalesce, tail shrink, MVCC horizon, and derived index merge).
//
// All hot storage uses preallocated, pointer-free []uint64 slabs so GC scan
// cost is O(1). Zero unsafe, zero CGO, and zero background goroutines are used.
package ledger

import "math/bits"

// Class identifies one maintenance debt category tracked by Ledger.
type Class uint8

const (
	// ClassDeltaFold tracks deferred delta-to-leaf folding work.
	ClassDeltaFold Class = iota
	// ClassLeafCoalesce tracks fragmented or under-filled leaf coalescing.
	ClassLeafCoalesce
	// ClassTailShrink tracks reclaimable journal/tail bytes.
	ClassTailShrink
	// ClassMVCCHorizon tracks obsolete version chains blocked or ready to reclaim.
	ClassMVCCHorizon
	// ClassIndexMerge tracks deferred derived index merge work.
	ClassIndexMerge
	// ClassCount is the total number of fixed debt classes.
	ClassCount
)

// String returns the canonical label for c.
func (c Class) String() string {
	switch c {
	case ClassDeltaFold:
		return "delta_fold"
	case ClassLeafCoalesce:
		return "leaf_coalesce"
	case ClassTailShrink:
		return "tail_shrink"
	case ClassMVCCHorizon:
		return "mvcc_horizon"
	case ClassIndexMerge:
		return "index_merge"
	default:
		return "unknown"
	}
}

func (c Class) valid() bool {
	return c < ClassCount
}

// DebtEntry is a value snapshot of one tracked maintenance debt item.
type DebtEntry struct {
	ID       uint64
	Bytes    uint64
	Deadline uint64
	Class    Class
	Pinned   bool
}

// Pointer-free packed entry layout inside debtSlab.words (6 uint64s = 48 B/slot).
// Slot 0 is reserved as the noSlot sentinel so zero-initialized slices denote empty.
const (
	noSlot uint64 = 0

	entryWords    = 6
	offID         = 0
	offBytes      = 1
	offDeadline   = 2
	offMeta       = 3
	offPrev       = 4
	offNext       = 5
	metaPinnedBit = uint64(1) << 8
	metaUsedBit   = uint64(1) << 9
	metaClassMask = uint64(0xff)
)

// debtSlab stores all debt entries and the (class, id) -> slot hash table in
// flat, pointer-free []uint64 slabs (zero GC pointers).
type debtSlab struct {
	words    []uint64 // len = (capacity + 1) * entryWords; slot 0 unused
	freeList []uint64 // recycled slot indices (> 0)
	nextSlot uint64   // next never-used slot index (starts at 1)
	capSlots uint64

	// Open-addressed hash table with backward-shift deletion (zero tombstones).
	// hashSlots[i] holds either noSlot (0) or a valid slot index (> 0).
	hashSlots []uint64
	hashMask  uint64
	live      uint64

	// Aggregate counters split cleanly between reclaimable and snapshot-pinned debt.
	activeBytes   uint64
	pinnedBytes   uint64
	activeEntries uint64
	pinnedEntries uint64
	classActive   [ClassCount]uint64
	classPinned   [ClassCount]uint64
}

func newDebtSlab(initialCap int) debtSlab {
	if initialCap < 64 {
		initialCap = 64
	}
	tableSize := nextPow2U64(uint64(initialCap) * 2)
	return debtSlab{
		words:     make([]uint64, (initialCap+1)*entryWords),
		freeList:  make([]uint64, 0, initialCap),
		nextSlot:  1,
		capSlots:  uint64(initialCap),
		hashSlots: make([]uint64, tableSize),
		hashMask:  tableSize - 1,
	}
}

func nextPow2U64(n uint64) uint64 {
	if n <= 16 {
		return 16
	}
	return uint64(1) << bits.Len64(n-1)
}

func hashKey(class Class, id uint64) uint64 {
	x := id ^ (uint64(class) * 0x9e3779b97f4a7c15)
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func (s *debtSlab) base(slot uint64) int {
	return int(slot) * entryWords
}

func (s *debtSlab) entryID(slot uint64) uint64 {
	return s.words[s.base(slot)+offID]
}

func (s *debtSlab) entryBytes(slot uint64) uint64 {
	return s.words[s.base(slot)+offBytes]
}

func (s *debtSlab) entryDeadline(slot uint64) uint64 {
	return s.words[s.base(slot)+offDeadline]
}

func (s *debtSlab) entryMeta(slot uint64) uint64 {
	return s.words[s.base(slot)+offMeta]
}

func (s *debtSlab) entryClass(slot uint64) Class {
	return Class(s.entryMeta(slot) & metaClassMask)
}

func (s *debtSlab) entryPinned(slot uint64) bool {
	return (s.entryMeta(slot) & metaPinnedBit) != 0
}

func (s *debtSlab) entryPrev(slot uint64) uint64 {
	return s.words[s.base(slot)+offPrev]
}

func (s *debtSlab) entryNext(slot uint64) uint64 {
	return s.words[s.base(slot)+offNext]
}

func (s *debtSlab) setBytes(slot, b uint64) {
	s.words[s.base(slot)+offBytes] = b
}

func (s *debtSlab) setDeadline(slot, d uint64) {
	s.words[s.base(slot)+offDeadline] = d
}

func (s *debtSlab) setPinned(slot uint64, pinned bool) {
	idx := s.base(slot) + offMeta
	if pinned {
		s.words[idx] |= metaPinnedBit
	} else {
		s.words[idx] &^= metaPinnedBit
	}
}

func (s *debtSlab) setLinks(slot, prev, next uint64) {
	b := s.base(slot)
	s.words[b+offPrev] = prev
	s.words[b+offNext] = next
}

func (s *debtSlab) setPrev(slot, prev uint64) {
	s.words[s.base(slot)+offPrev] = prev
}

func (s *debtSlab) setNext(slot, next uint64) {
	s.words[s.base(slot)+offNext] = next
}

func (s *debtSlab) lookup(class Class, id uint64) uint64 {
	if len(s.hashSlots) == 0 {
		return noSlot
	}
	mask := s.hashMask
	pos := hashKey(class, id) & mask
	for {
		slot := s.hashSlots[pos]
		if slot == noSlot {
			return noSlot
		}
		if s.entryClass(slot) == class && s.entryID(slot) == id {
			return slot
		}
		pos = (pos + 1) & mask
	}
}

func (s *debtSlab) growEntries() {
	newCap := s.capSlots * 2
	if newCap < 64 {
		newCap = 64
	}
	grown := make([]uint64, (newCap+1)*entryWords)
	copy(grown, s.words)
	s.words = grown
	s.capSlots = newCap
}

func (s *debtSlab) growHash() {
	old := s.hashSlots
	newSize := uint64(len(old)) * 2
	if newSize < 128 {
		newSize = 128
	}
	s.hashSlots = make([]uint64, newSize)
	s.hashMask = newSize - 1
	for _, slot := range old {
		if slot != noSlot {
			s.insertHashOnly(slot)
		}
	}
}

func (s *debtSlab) insertHashOnly(slot uint64) {
	mask := s.hashMask
	pos := hashKey(s.entryClass(slot), s.entryID(slot)) & mask
	for s.hashSlots[pos] != noSlot {
		pos = (pos + 1) & mask
	}
	s.hashSlots[pos] = slot
}

func (s *debtSlab) allocSlot(class Class, id, bytes, deadline uint64) uint64 {
	// Keep hash table load factor <= 65% for constant-time lookups.
	if (s.live+1)*10 >= uint64(len(s.hashSlots))*6 {
		s.growHash()
	}
	var slot uint64
	if n := len(s.freeList); n > 0 {
		slot = s.freeList[n-1]
		s.freeList = s.freeList[:n-1]
	} else {
		if s.nextSlot > s.capSlots {
			s.growEntries()
		}
		slot = s.nextSlot
		s.nextSlot++
	}
	b := s.base(slot)
	s.words[b+offID] = id
	s.words[b+offBytes] = bytes
	s.words[b+offDeadline] = deadline
	s.words[b+offMeta] = uint64(class) | metaUsedBit
	s.words[b+offPrev] = noSlot
	s.words[b+offNext] = noSlot
	s.insertHashOnly(slot)
	s.live++
	return slot
}

// freeSlot removes slot from the hash table using tombstone-free backward-shift
// deletion and returns it to the free list (0 allocs).
func (s *debtSlab) freeSlot(slot uint64) {
	class := s.entryClass(slot)
	id := s.entryID(slot)
	mask := s.hashMask
	pos := hashKey(class, id) & mask
	for {
		cur := s.hashSlots[pos]
		if cur == noSlot {
			break
		}
		if cur == slot {
			// Backward-shift subsequent entries within the same probe cluster.
			i := pos
			j := (i + 1) & mask
			for {
				cand := s.hashSlots[j]
				if cand == noSlot {
					s.hashSlots[i] = noSlot
					break
				}
				ideal := hashKey(s.entryClass(cand), s.entryID(cand)) & mask
				if (i-ideal)&mask < (j-ideal)&mask {
					s.hashSlots[i] = cand
					i = j
				}
				j = (j + 1) & mask
			}
			s.live--
			break
		}
		pos = (pos + 1) & mask
	}
	b := s.base(slot)
	s.words[b+offMeta] = 0
	s.words[b+offPrev] = noSlot
	s.words[b+offNext] = noSlot
	s.freeList = append(s.freeList, slot)
}

func (s *debtSlab) addDebtCounter(class Class, bytes uint64, pinned bool) {
	if pinned {
		s.pinnedBytes += bytes
		s.classPinned[class] += bytes
		s.pinnedEntries++
	} else {
		s.activeBytes += bytes
		s.classActive[class] += bytes
		s.activeEntries++
	}
}

func (s *debtSlab) subDebtCounter(class Class, bytes uint64, pinned bool) {
	if pinned {
		if bytes >= s.pinnedBytes {
			s.pinnedBytes = 0
		} else {
			s.pinnedBytes -= bytes
		}
		if bytes >= s.classPinned[class] {
			s.classPinned[class] = 0
		} else {
			s.classPinned[class] -= bytes
		}
		if s.pinnedEntries > 0 {
			s.pinnedEntries--
		}
	} else {
		if bytes >= s.activeBytes {
			s.activeBytes = 0
		} else {
			s.activeBytes -= bytes
		}
		if bytes >= s.classActive[class] {
			s.classActive[class] = 0
		} else {
			s.classActive[class] -= bytes
		}
		if s.activeEntries > 0 {
			s.activeEntries--
		}
	}
}

func (s *debtSlab) adjustDebtBytes(class Class, oldBytes, newBytes uint64, pinned bool) {
	if newBytes == oldBytes {
		return
	}
	if pinned {
		if newBytes > oldBytes {
			delta := newBytes - oldBytes
			s.pinnedBytes += delta
			s.classPinned[class] += delta
		} else {
			delta := oldBytes - newBytes
			s.pinnedBytes -= delta
			s.classPinned[class] -= delta
		}
		return
	}
	if newBytes > oldBytes {
		delta := newBytes - oldBytes
		s.activeBytes += delta
		s.classActive[class] += delta
	} else {
		delta := oldBytes - newBytes
		s.activeBytes -= delta
		s.classActive[class] -= delta
	}
}
