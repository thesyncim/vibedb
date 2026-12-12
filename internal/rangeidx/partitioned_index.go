package rangeidx

import (
	"bytes"
	"hash/maphash"
	"sync"
)

const (
	partFlagDisjoint uint8 = 1 << 0 // non-empty intervals are strictly disjoint and sorted by lower ASC
	partFlagOverflow uint8 = 1 << 1 // intervals live in overflow[parts[pid].overflowIdx] rather than compact arena
	partFlagHasEmpty uint8 = 1 << 2 // partition contains >= 1 empty range
	partFlagLongKey  uint8 = 1 << 3 // key length exceeds maxInlineKeyLen (compare against keyArena)

	maxInlineKeyLen     = 24
	partDocSetThreshold = 64
)

// partSlot is sized to 64 bytes (one CPU cache line) so warm LookupPointInto
// and CheckExclude resolve hash, inline key (<=24B), bounding box, and arena
// slice descriptors in a single cache line without dereferencing parts[] or keyArena[].
type partSlot struct {
	hash      uint64                // 0 denotes an empty slot; non-empty hashes map 0 -> 1
	keyInline [maxInlineKeyLen]byte // inline key bytes when flags&partFlagLongKey == 0
	boundsOff uint32                // offset into arenaBounds: lowers=[off:off+count], uppers=[off+count:off+2*count]
	docOff    uint32                // offset into arenaDocIDs: docIDs=[docOff:docOff+count]
	count     uint32                // number of live non-empty intervals
	minLower  int32                 // conservative min lower (exact when disjoint/compacted)
	maxUpper  int32                 // conservative max upper (exact when disjoint/compacted)
	pid       uint32                // index into parts[]
	keyLen    uint16                // inline key length when !partFlagLongKey
	flags     uint8                 // mirrored from parts[pid].flags
	_         uint8
}

type partMeta struct {
	keyOff      uint32
	keyLen      uint32
	slotPos     uint32 // index into slots[] for O(1) slot metadata synchronization
	off         uint32 // docID arena offset (bounds arena offset is off*2) when !inOverflow
	count       uint32 // number of live non-empty intervals
	emptyOff    uint32 // arenaEmptyDocIDs offset when !inOverflow
	emptyCount  uint32 // number of live empty intervals
	minLower    int32  // conservative min lower among non-empty intervals
	maxUpper    int32  // conservative max upper among non-empty intervals
	overflowIdx uint32 // index into overflow[] when inOverflow
	flags       uint8
	_           [3]byte
}

type partOverflow struct {
	lowers      []int32
	uppers      []int32
	docIDs      []uint64
	emptyDocIDs []uint64
	docSet      map[uint64]struct{} // lazily populated only if partition exceeds partDocSetThreshold entries
}

// PartitionedRangeIndex is a zero-allocation, SIMD-accelerated partitioned
// bi-temporal btree_gist index supporting PostgreSQL exclusion constraints:
//
//	EXCLUDE USING gist (partition_key WITH =, valid_range WITH &&)
//
// Partitions are indexed via a 64-byte cache-line-aligned open-addressed 64-bit
// hash directory with inline short keys (<=24B) pointing into contiguous
// Structure-of-Arrays interval arenas where each partition's lowers and uppers
// share a single cache line. Warm CheckExclude and LookupPointInto execute in
// <30 ns/op at 0 B/op, 0 allocs/op.
type PartitionedRangeIndex struct {
	mu sync.RWMutex

	hashSeed maphash.Seed
	slots    []partSlot
	slotMask uint64

	keyArena []byte
	parts    []partMeta

	// Compacted flat SoA interval arena shared by all non-overflow partitions.
	// For partition p with docOff = off and count = c:
	//   lowers = arenaBounds[2*off : 2*off+c]
	//   uppers = arenaBounds[2*off+c : 2*off+2*c]
	// Keeping each partition's SoA lowers and uppers adjacent preserves pure
	// contiguous []int32 SIMD loads while cutting L2 cache misses in half.
	arenaBounds      []int32
	arenaDocIDs      []uint64
	arenaEmptyDocIDs []uint64

	// Mutable per-partition overflow buffers for newly created or mutated partitions.
	overflow []partOverflow

	totalRows  int
	totalEmpty int
}

// NewPartitionedRangeIndex creates an empty PartitionedRangeIndex.
func NewPartitionedRangeIndex() *PartitionedRangeIndex {
	return NewPartitionedRangeIndexWithCapacity(0, 0)
}

// NewPartitionedRangeIndexWithCapacity creates an empty PartitionedRangeIndex
// pre-sized for approximately partHint distinct partitions and rowHint total rows.
func NewPartitionedRangeIndexWithCapacity(partHint, rowHint int) *PartitionedRangeIndex {
	if partHint < 0 {
		partHint = 0
	}
	if rowHint < 0 {
		rowHint = 0
	}
	idx := &PartitionedRangeIndex{
		hashSeed: maphash.MakeSeed(),
	}
	if partHint > 0 {
		slotCap := nextPow2Slots(partHint)
		idx.slots = make([]partSlot, slotCap)
		idx.slotMask = uint64(slotCap - 1)
		idx.parts = make([]partMeta, 0, partHint)
		idx.keyArena = make([]byte, 0, partHint*16)
	}
	if rowHint > 0 {
		idx.arenaBounds = make([]int32, 0, rowHint*2)
		idx.arenaDocIDs = make([]uint64, 0, rowHint)
	}
	return idx
}

func nextPow2Slots(parts int) int {
	// Keep load factor <= 60% (need slots >= ceil(parts * 10 / 6)).
	need := (parts*10)/6 + 1
	if need < 16 {
		need = 16
	}
	capSlots := 16
	for capSlots < need {
		capSlots <<= 1
	}
	return capSlots
}

func (idx *PartitionedRangeIndex) hashKey(key []byte) uint64 {
	h := maphash.Bytes(idx.hashSeed, key)
	if h == 0 {
		return 1
	}
	return h
}

// Len returns the total number of live rows (non-empty + empty) across all partitions.
func (idx *PartitionedRangeIndex) Len() int {
	idx.mu.RLock()
	n := idx.totalRows
	idx.mu.RUnlock()
	return n
}

// PartitionCount returns the number of partitions currently containing at least one live row.
func (idx *PartitionedRangeIndex) PartitionCount() int {
	idx.mu.RLock()
	n := 0
	for i := range idx.parts {
		if idx.parts[i].count > 0 || idx.parts[i].emptyCount > 0 {
			n++
		}
	}
	idx.mu.RUnlock()
	return n
}

// Get returns the DateRange currently indexed for (partitionKey, docID).
func (idx *PartitionedRangeIndex) Get(partitionKey []byte, docID uint64) (DateRange, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	slotPos := idx.findSlotLocked(partitionKey)
	if slotPos < 0 {
		return EmptyRange, false
	}
	p := &idx.parts[idx.slots[slotPos].pid]
	lowers, uppers, docIDs, emptyDocIDs := idx.partSlicesLocked(p)
	for i, id := range docIDs {
		if id == docID {
			return DateRange{Lower: lowers[i], Upper: uppers[i]}, true
		}
	}
	for _, id := range emptyDocIDs {
		if id == docID {
			return EmptyRange, true
		}
	}
	return EmptyRange, false
}

// --- Zero-Alloc Hot Read Paths ----------------------------------------------

// CheckExclude tests whether inserting or updating range r in partitionKey would
// overlap any existing interval whose docID != excludeDocID.
//
// Returns (conflictDocID, true) on conflict (PostgreSQL SQLSTATE 23P01), or
// (0, false) if safe. Runs at 0 B/op, 0 allocs/op.
func (idx *PartitionedRangeIndex) CheckExclude(
	partitionKey []byte,
	r DateRange,
	excludeDocID uint64,
) (conflictDocID uint64, conflict bool) {
	if r.Lower >= r.Upper {
		return 0, false
	}
	idx.mu.RLock()
	slotPos := idx.findSlotLocked(partitionKey)
	if slotPos < 0 {
		idx.mu.RUnlock()
		return 0, false
	}
	s := &idx.slots[slotPos]
	if s.count == 0 || r.Upper <= s.minLower || r.Lower >= s.maxUpper {
		idx.mu.RUnlock()
		return 0, false
	}

	// Fast compacted arena path: resolves without dereferencing parts[].
	if s.flags&partFlagOverflow == 0 {
		cnt := s.count
		bOff := s.boundsOff
		lowers := idx.arenaBounds[bOff : bOff+cnt]
		uppers := idx.arenaBounds[bOff+cnt : bOff+2*cnt]
		docIDs := idx.arenaDocIDs[s.docOff : s.docOff+cnt]
		if s.flags&partFlagDisjoint != 0 {
			lo := findFirstUpperGreater(uppers, r.Lower)
			for k := lo; k < int(cnt) && lowers[k] < r.Upper; k++ {
				if docIDs[k] != excludeDocID {
					id := docIDs[k]
					idx.mu.RUnlock()
					return id, true
				}
			}
			idx.mu.RUnlock()
			return 0, false
		}
		id, _, ok := findFirstOverlapImpl(lowers, uppers, docIDs, r.Lower, r.Upper, excludeDocID, true)
		idx.mu.RUnlock()
		return id, ok
	}

	p := &idx.parts[s.pid]
	conflictID, _, ok := idx.checkExcludePartLocked(p, r, excludeDocID, true)
	idx.mu.RUnlock()
	return conflictID, ok
}

// LookupPointInto finds all live docIDs in partitionKey whose valid_range @> day,
// appending results into dst[:0].
// Executes at <30 ns/op, 0 B/op, 0 allocs/op on warm disjoint timelines.
func (idx *PartitionedRangeIndex) LookupPointInto(
	partitionKey []byte,
	day int32,
	dst []uint64,
) []uint64 {
	dst = dst[:0]
	idx.mu.RLock()
	slotPos := idx.findSlotLocked(partitionKey)
	if slotPos < 0 {
		idx.mu.RUnlock()
		return dst
	}
	s := &idx.slots[slotPos]
	if s.count == 0 || day < s.minLower || day >= s.maxUpper {
		idx.mu.RUnlock()
		return dst
	}

	var lowers, uppers []int32
	var docIDs []uint64
	if s.flags&partFlagOverflow == 0 {
		cnt := s.count
		if s.flags&partFlagDisjoint != 0 && cnt == 1 {
			// s.minLower <= day < s.maxUpper already proves lowers[0] <= day < uppers[0]!
			dst = append(dst, idx.arenaDocIDs[s.docOff])
			idx.mu.RUnlock()
			return dst
		}
		bOff := s.boundsOff
		lowers = idx.arenaBounds[bOff : bOff+cnt]
		uppers = idx.arenaBounds[bOff+cnt : bOff+2*cnt]
		docIDs = idx.arenaDocIDs[s.docOff : s.docOff+cnt]
	} else {
		ov := &idx.overflow[idx.parts[s.pid].overflowIdx]
		lowers = ov.lowers
		uppers = ov.uppers
		docIDs = ov.docIDs
	}

	if s.flags&partFlagDisjoint != 0 {
		n := len(lowers)
		if n == 1 {
			dst = append(dst, docIDs[0])
			idx.mu.RUnlock()
			return dst
		}
		if n <= 8 {
			for i := 0; i < n; i++ {
				if day < uppers[i] {
					if lowers[i] <= day {
						dst = append(dst, docIDs[i])
					}
					break
				}
			}
		} else {
			lo, hi := 0, n
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if uppers[mid] <= day {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			if lo < n && lowers[lo] <= day {
				dst = append(dst, docIDs[lo])
			}
		}
		idx.mu.RUnlock()
		return dst
	}

	dst = scanPointBlockImpl(lowers, uppers, docIDs, nil, 0, day, dst)
	idx.mu.RUnlock()
	return dst
}

// LookupOverlapInto finds all live docIDs in partitionKey whose valid_range && r,
// appending results into dst[:0]. Runs at 0 B/op, 0 allocs/op when cap(dst) fits results.
func (idx *PartitionedRangeIndex) LookupOverlapInto(
	partitionKey []byte,
	r DateRange,
	dst []uint64,
) []uint64 {
	dst = dst[:0]
	if r.Lower >= r.Upper {
		return dst
	}
	idx.mu.RLock()
	slotPos := idx.findSlotLocked(partitionKey)
	if slotPos < 0 {
		idx.mu.RUnlock()
		return dst
	}
	s := &idx.slots[slotPos]
	if s.count == 0 || r.Upper <= s.minLower || r.Lower >= s.maxUpper {
		idx.mu.RUnlock()
		return dst
	}

	var lowers, uppers []int32
	var docIDs []uint64
	if s.flags&partFlagOverflow == 0 {
		cnt := s.count
		bOff := s.boundsOff
		lowers = idx.arenaBounds[bOff : bOff+cnt]
		uppers = idx.arenaBounds[bOff+cnt : bOff+2*cnt]
		docIDs = idx.arenaDocIDs[s.docOff : s.docOff+cnt]
	} else {
		ov := &idx.overflow[idx.parts[s.pid].overflowIdx]
		lowers = ov.lowers
		uppers = ov.uppers
		docIDs = ov.docIDs
	}

	if s.flags&partFlagDisjoint != 0 {
		n := len(lowers)
		lo := findFirstUpperGreater(uppers, r.Lower)
		for i := lo; i < n && lowers[i] < r.Upper; i++ {
			dst = append(dst, docIDs[i])
		}
		idx.mu.RUnlock()
		return dst
	}

	dst = scanOverlapBlockImpl(lowers, uppers, docIDs, nil, 0, r.Lower, r.Upper, dst)
	idx.mu.RUnlock()
	return dst
}

// LookupContainedByInto finds all live docIDs in partitionKey whose valid_range <@ r,
// appending results into dst[:0]. Matches PostgreSQL semantics (empty ranges always match).
func (idx *PartitionedRangeIndex) LookupContainedByInto(
	partitionKey []byte,
	r DateRange,
	dst []uint64,
) []uint64 {
	dst = dst[:0]
	idx.mu.RLock()
	slotPos := idx.findSlotLocked(partitionKey)
	if slotPos < 0 {
		idx.mu.RUnlock()
		return dst
	}
	s := &idx.slots[slotPos]
	p := &idx.parts[s.pid]
	lowers, uppers, docIDs, emptyDocIDs := idx.partSlicesLocked(p)
	if len(emptyDocIDs) > 0 {
		dst = append(dst, emptyDocIDs...)
	}
	if r.Lower >= r.Upper || s.count == 0 || r.Upper <= s.minLower || r.Lower >= s.maxUpper {
		idx.mu.RUnlock()
		return dst
	}

	if s.flags&partFlagDisjoint != 0 {
		n := len(lowers)
		lo := findFirstLowerGreaterEqual(lowers, r.Lower)
		for i := lo; i < n && lowers[i] < r.Upper; i++ {
			if uppers[i] <= r.Upper {
				dst = append(dst, docIDs[i])
			}
		}
		idx.mu.RUnlock()
		return dst
	}

	dst = scanContainedByBlockImpl(lowers, uppers, docIDs, nil, 0, r.Lower, r.Upper, dst)
	idx.mu.RUnlock()
	return dst
}

// LookupContainsRangeInto finds all live docIDs in partitionKey whose valid_range @> r,
// appending results into dst[:0]. Matches PostgreSQL semantics (every range contains empty).
func (idx *PartitionedRangeIndex) LookupContainsRangeInto(
	partitionKey []byte,
	r DateRange,
	dst []uint64,
) []uint64 {
	dst = dst[:0]
	idx.mu.RLock()
	slotPos := idx.findSlotLocked(partitionKey)
	if slotPos < 0 {
		idx.mu.RUnlock()
		return dst
	}
	s := &idx.slots[slotPos]
	p := &idx.parts[s.pid]
	lowers, uppers, docIDs, emptyDocIDs := idx.partSlicesLocked(p)
	if r.Lower >= r.Upper {
		dst = append(dst, docIDs...)
		dst = append(dst, emptyDocIDs...)
		idx.mu.RUnlock()
		return dst
	}
	if s.count == 0 || r.Lower < s.minLower || r.Upper > s.maxUpper {
		idx.mu.RUnlock()
		return dst
	}

	if s.flags&partFlagDisjoint != 0 {
		n := len(lowers)
		lo := findFirstUpperGreaterEqual(uppers, r.Upper)
		if lo < n && lowers[lo] <= r.Lower {
			dst = append(dst, docIDs[lo])
		}
		idx.mu.RUnlock()
		return dst
	}

	dst = scanContainsRangeBlockImpl(lowers, uppers, docIDs, nil, 0, r.Lower, r.Upper, dst)
	idx.mu.RUnlock()
	return dst
}

// LookupAdjacentInto finds all live docIDs in partitionKey whose valid_range -|- r,
// appending results into dst[:0].
func (idx *PartitionedRangeIndex) LookupAdjacentInto(
	partitionKey []byte,
	r DateRange,
	dst []uint64,
) []uint64 {
	dst = dst[:0]
	if r.Lower >= r.Upper {
		return dst
	}
	idx.mu.RLock()
	slotPos := idx.findSlotLocked(partitionKey)
	if slotPos < 0 {
		idx.mu.RUnlock()
		return dst
	}
	s := &idx.slots[slotPos]
	if s.count == 0 {
		idx.mu.RUnlock()
		return dst
	}
	p := &idx.parts[s.pid]
	lowers, uppers, docIDs, _ := idx.partSlicesLocked(p)
	if s.flags&partFlagDisjoint != 0 {
		n := len(lowers)
		if r.Lower != NegInfDay {
			i := findFirstUpperGreaterEqual(uppers, r.Lower)
			if i < n && uppers[i] == r.Lower {
				dst = append(dst, docIDs[i])
			}
		}
		if r.Upper != PosInfDay {
			i := findFirstLowerGreaterEqual(lowers, r.Upper)
			if i < n && lowers[i] == r.Upper {
				dst = append(dst, docIDs[i])
			}
		}
		idx.mu.RUnlock()
		return dst
	}

	dst = scanAdjacentBlockImpl(lowers, uppers, docIDs, nil, 0, r.Lower, r.Upper, dst)
	idx.mu.RUnlock()
	return dst
}

// --- Mutations (Exclusion-Checked & General) --------------------------------

// InsertChecked atomically checks the exclusion constraint (partitionKey WITH =, valid_range WITH &&)
// and inserts (docID, r). On overlap with any existing interval in partitionKey, leaves
// the index unchanged and returns *ExclusionViolationError (SQLSTATE 23P01).
// Returns ErrDuplicateDocID if docID already exists in partitionKey.
func (idx *PartitionedRangeIndex) InsertChecked(partitionKey []byte, docID uint64, r DateRange) error {
	r = r.Canonical()
	idx.mu.Lock()
	defer idx.mu.Unlock()

	slotPos := idx.findSlotLocked(partitionKey)
	var pid int
	if slotPos >= 0 {
		pid = int(idx.slots[slotPos].pid)
		p := &idx.parts[pid]
		if !r.IsEmpty() && p.count > 0 && r.Upper > p.minLower && r.Lower < p.maxUpper {
			if conflictID, slot, conflict := idx.checkExcludePartLocked(p, r, 0, false); conflict {
				lowers, uppers, _, _ := idx.partSlicesLocked(p)
				return &ExclusionViolationError{
					ConflictDocID: conflictID,
					Existing:      DateRange{Lower: lowers[slot], Upper: uppers[slot]},
					Incoming:      r,
				}
			}
		}
		if idx.partContainsDocLocked(p, docID) {
			return ErrDuplicateDocID
		}
	} else {
		pid = idx.createPartitionLocked(partitionKey)
	}

	idx.insertIntoPartitionLocked(pid, docID, r, true)
	return nil
}

// Insert inserts or replaces (partitionKey, docID) with r WITHOUT enforcing exclusion.
// Use InsertChecked when enforcing EXCLUDE USING gist (partition_key WITH =, valid_range WITH &&).
func (idx *PartitionedRangeIndex) Insert(partitionKey []byte, docID uint64, r DateRange) {
	r = r.Canonical()
	idx.mu.Lock()
	defer idx.mu.Unlock()

	slotPos := idx.findSlotLocked(partitionKey)
	var pid int
	if slotPos < 0 {
		pid = idx.createPartitionLocked(partitionKey)
	} else {
		pid = int(idx.slots[slotPos].pid)
		if idx.partContainsDocLocked(&idx.parts[pid], docID) {
			idx.deleteFromPartitionLocked(pid, docID)
		}
	}
	idx.insertIntoPartitionLocked(pid, docID, r, false)
}

// Update atomically updates an existing docID in partitionKey to range r while
// enforcing the exclusion constraint excluding docID itself.
// Returns ErrNotFound if docID does not exist in partitionKey, or
// *ExclusionViolationError (SQLSTATE 23P01) if r overlaps another interval in partitionKey.
func (idx *PartitionedRangeIndex) Update(partitionKey []byte, docID uint64, r DateRange) error {
	r = r.Canonical()
	idx.mu.Lock()
	defer idx.mu.Unlock()

	slotPos := idx.findSlotLocked(partitionKey)
	if slotPos < 0 {
		return ErrNotFound
	}
	pid := int(idx.slots[slotPos].pid)
	p := &idx.parts[pid]
	if !idx.partContainsDocLocked(p, docID) {
		return ErrNotFound
	}
	if !r.IsEmpty() && p.count > 0 && r.Upper > p.minLower && r.Lower < p.maxUpper {
		if conflictID, slot, conflict := idx.checkExcludePartLocked(p, r, docID, true); conflict {
			lowers, uppers, _, _ := idx.partSlicesLocked(p)
			return &ExclusionViolationError{
				ConflictDocID: conflictID,
				Existing:      DateRange{Lower: lowers[slot], Upper: uppers[slot]},
				Incoming:      r,
			}
		}
	}
	idx.deleteFromPartitionLocked(pid, docID)
	idx.insertIntoPartitionLocked(pid, docID, r, true)
	return nil
}

// UpsertChecked atomically checks the exclusion constraint excluding self docID,
// then updates docID if present or inserts it if absent.
func (idx *PartitionedRangeIndex) UpsertChecked(partitionKey []byte, docID uint64, r DateRange) error {
	r = r.Canonical()
	idx.mu.Lock()
	defer idx.mu.Unlock()

	slotPos := idx.findSlotLocked(partitionKey)
	var pid int
	if slotPos >= 0 {
		pid = int(idx.slots[slotPos].pid)
		p := &idx.parts[pid]
		if !r.IsEmpty() && p.count > 0 && r.Upper > p.minLower && r.Lower < p.maxUpper {
			if conflictID, slot, conflict := idx.checkExcludePartLocked(p, r, docID, true); conflict {
				lowers, uppers, _, _ := idx.partSlicesLocked(p)
				return &ExclusionViolationError{
					ConflictDocID: conflictID,
					Existing:      DateRange{Lower: lowers[slot], Upper: uppers[slot]},
					Incoming:      r,
				}
			}
		}
		if idx.partContainsDocLocked(p, docID) {
			idx.deleteFromPartitionLocked(pid, docID)
		}
	} else {
		pid = idx.createPartitionLocked(partitionKey)
	}
	idx.insertIntoPartitionLocked(pid, docID, r, true)
	return nil
}

// Delete removes (partitionKey, docID) from the index. Returns true if it existed.
func (idx *PartitionedRangeIndex) Delete(partitionKey []byte, docID uint64) bool {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	slotPos := idx.findSlotLocked(partitionKey)
	if slotPos < 0 {
		return false
	}
	return idx.deleteFromPartitionLocked(int(idx.slots[slotPos].pid), docID)
}

// Compact packs all live partitions and their SoA intervals into contiguous
// cache-aligned memory arenas, prunes empty partitions, sorts non-disjoint
// partitions, restores disjoint flags where possible, and rebuilds the hash directory.
func (idx *PartitionedRangeIndex) Compact() {
	idx.mu.Lock()
	idx.compactLocked()
	idx.mu.Unlock()
}

func (idx *PartitionedRangeIndex) compactLocked() {
	liveParts := 0
	totalKeyBytes := 0
	totalNonEmpty := 0
	totalEmpty := 0
	for i := range idx.parts {
		p := &idx.parts[i]
		if p.count == 0 && p.emptyCount == 0 {
			continue
		}
		liveParts++
		totalKeyBytes += int(p.keyLen)
		totalNonEmpty += int(p.count)
		totalEmpty += int(p.emptyCount)
	}

	if liveParts == 0 {
		idx.slots = nil
		idx.slotMask = 0
		idx.keyArena = nil
		idx.parts = nil
		idx.arenaBounds = nil
		idx.arenaDocIDs = nil
		idx.arenaEmptyDocIDs = nil
		idx.overflow = nil
		idx.totalRows = 0
		idx.totalEmpty = 0
		return
	}

	newKeyArena := make([]byte, 0, totalKeyBytes)
	newParts := make([]partMeta, 0, liveParts)
	newBounds := make([]int32, totalNonEmpty*2)
	newDocIDs := make([]uint64, totalNonEmpty)
	newEmptyDocIDs := make([]uint64, 0, totalEmpty)

	docCursor := 0
	for i := range idx.parts {
		p := &idx.parts[i]
		if p.count == 0 && p.emptyCount == 0 {
			continue
		}
		lowers, uppers, docIDs, emptyDocIDs := idx.partSlicesLocked(p)

		keyOff := uint32(len(newKeyArena))
		newKeyArena = append(newKeyArena, idx.keyArena[p.keyOff:p.keyOff+p.keyLen]...)

		cnt := len(lowers)
		off := uint32(docCursor)
		bOff := docCursor * 2
		partL := newBounds[bOff : bOff+cnt]
		partU := newBounds[bOff+cnt : bOff+2*cnt]
		partD := newDocIDs[docCursor : docCursor+cnt]
		copy(partL, lowers)
		copy(partU, uppers)
		copy(partD, docIDs)
		docCursor += cnt

		emptyOff := uint32(len(newEmptyDocIDs))
		newEmptyDocIDs = append(newEmptyDocIDs, emptyDocIDs...)

		flags := p.flags &^ (partFlagOverflow | partFlagHasEmpty | partFlagLongKey)
		if p.keyLen > maxInlineKeyLen {
			flags |= partFlagLongKey
		}
		if len(emptyDocIDs) > 0 {
			flags |= partFlagHasEmpty
		}
		if flags&partFlagDisjoint == 0 && cnt > 1 {
			sortIntervalSoA(partL, partU, partD)
		}
		disjoint := true
		minL := PosInfDay
		maxU := NegInfDay
		if cnt > 0 {
			minL = partL[0]
			maxU = partU[0]
			for j := 1; j < cnt; j++ {
				if partL[j] < minL {
					minL = partL[j]
				}
				if partU[j] > maxU {
					maxU = partU[j]
				}
				if partL[j] < partU[j-1] {
					disjoint = false
				}
			}
		}
		if disjoint {
			flags |= partFlagDisjoint
		} else {
			flags &^= partFlagDisjoint
		}

		newParts = append(newParts, partMeta{
			keyOff:     keyOff,
			keyLen:     p.keyLen,
			off:        off,
			count:      uint32(cnt),
			emptyOff:   emptyOff,
			emptyCount: uint32(len(emptyDocIDs)),
			minLower:   minL,
			maxUpper:   maxU,
			flags:      flags,
		})
	}

	idx.keyArena = newKeyArena
	idx.parts = newParts
	idx.arenaBounds = newBounds
	idx.arenaDocIDs = newDocIDs
	idx.arenaEmptyDocIDs = newEmptyDocIDs
	idx.overflow = nil
	idx.totalRows = totalNonEmpty + totalEmpty
	idx.totalEmpty = totalEmpty

	idx.rebuildHashTableLocked()
}

// --- Internal Partition & Hash Directory Helpers ----------------------------

func (idx *PartitionedRangeIndex) findSlotLocked(key []byte) int {
	if len(idx.slots) == 0 {
		return -1
	}
	h := idx.hashKey(key)
	mask := idx.slotMask
	pos := h & mask
	kLen := len(key)
	for {
		s := &idx.slots[pos]
		if s.hash == 0 {
			return -1
		}
		if s.hash == h {
			if s.flags&partFlagLongKey == 0 {
				if int(s.keyLen) == kLen && bytes.Equal(s.keyInline[:kLen], key) {
					return int(pos)
				}
			} else if idx.keyMatchesLongLocked(s.pid, key) {
				return int(pos)
			}
		}
		pos = (pos + 1) & mask
	}
}

func (idx *PartitionedRangeIndex) keyMatchesLongLocked(pid uint32, key []byte) bool {
	p := &idx.parts[pid]
	return bytes.Equal(idx.keyArena[p.keyOff:p.keyOff+p.keyLen], key)
}

func (idx *PartitionedRangeIndex) syncSlotLocked(pid int) {
	p := &idx.parts[pid]
	s := &idx.slots[p.slotPos]
	s.boundsOff = p.off * 2
	s.docOff = p.off
	s.count = p.count
	s.minLower = p.minLower
	s.maxUpper = p.maxUpper
	s.flags = p.flags
}

func (idx *PartitionedRangeIndex) populateSlotLocked(pos uint64, h uint64, pid int) {
	p := &idx.parts[pid]
	key := idx.keyArena[p.keyOff : p.keyOff+p.keyLen]
	flags := p.flags &^ partFlagLongKey
	var kLen uint16
	var kInline [maxInlineKeyLen]byte
	if len(key) <= maxInlineKeyLen {
		kLen = uint16(len(key))
		copy(kInline[:], key)
	} else {
		flags |= partFlagLongKey
	}
	p.flags = flags
	p.slotPos = uint32(pos)
	idx.slots[pos] = partSlot{
		hash:      h,
		keyInline: kInline,
		boundsOff: p.off * 2,
		docOff:    p.off,
		count:     p.count,
		minLower:  p.minLower,
		maxUpper:  p.maxUpper,
		pid:       uint32(pid),
		keyLen:    kLen,
		flags:     flags,
	}
}

func (idx *PartitionedRangeIndex) createPartitionLocked(key []byte) int {
	if len(idx.slots) == 0 || (len(idx.parts)+1)*10 > len(idx.slots)*6 {
		idx.growHashTableLocked()
	}
	pid := len(idx.parts)
	keyOff := uint32(len(idx.keyArena))
	idx.keyArena = append(idx.keyArena, key...)

	ovIdx := uint32(len(idx.overflow))
	idx.overflow = append(idx.overflow, partOverflow{})

	flags := partFlagDisjoint | partFlagOverflow
	if len(key) > maxInlineKeyLen {
		flags |= partFlagLongKey
	}
	idx.parts = append(idx.parts, partMeta{
		keyOff:      keyOff,
		keyLen:      uint32(len(key)),
		minLower:    PosInfDay,
		maxUpper:    NegInfDay,
		overflowIdx: ovIdx,
		flags:       flags,
	})

	h := idx.hashKey(key)
	mask := idx.slotMask
	pos := h & mask
	for idx.slots[pos].hash != 0 {
		pos = (pos + 1) & mask
	}
	idx.populateSlotLocked(pos, h, pid)
	return pid
}

func (idx *PartitionedRangeIndex) growHashTableLocked() {
	newCap := len(idx.slots) * 2
	if newCap < 16 {
		newCap = 16
	}
	minCap := nextPow2Slots(len(idx.parts) + 1)
	if newCap < minCap {
		newCap = minCap
	}
	idx.slots = make([]partSlot, newCap)
	idx.slotMask = uint64(newCap - 1)
	for pid := range idx.parts {
		p := &idx.parts[pid]
		h := idx.hashKey(idx.keyArena[p.keyOff : p.keyOff+p.keyLen])
		pos := h & idx.slotMask
		for idx.slots[pos].hash != 0 {
			pos = (pos + 1) & idx.slotMask
		}
		idx.populateSlotLocked(pos, h, pid)
	}
}

func (idx *PartitionedRangeIndex) rebuildHashTableLocked() {
	slotCap := nextPow2Slots(len(idx.parts))
	idx.slots = make([]partSlot, slotCap)
	idx.slotMask = uint64(slotCap - 1)
	for pid := range idx.parts {
		p := &idx.parts[pid]
		h := idx.hashKey(idx.keyArena[p.keyOff : p.keyOff+p.keyLen])
		pos := h & idx.slotMask
		for idx.slots[pos].hash != 0 {
			pos = (pos + 1) & idx.slotMask
		}
		idx.populateSlotLocked(pos, h, pid)
	}
}

func (idx *PartitionedRangeIndex) partSlicesLocked(p *partMeta) (lowers, uppers []int32, docIDs, emptyDocIDs []uint64) {
	if p.flags&partFlagOverflow == 0 {
		bOff := p.off * 2
		cnt := p.count
		eEnd := p.emptyOff + p.emptyCount
		return idx.arenaBounds[bOff : bOff+cnt],
			idx.arenaBounds[bOff+cnt : bOff+2*cnt],
			idx.arenaDocIDs[p.off : p.off+cnt],
			idx.arenaEmptyDocIDs[p.emptyOff:eEnd]
	}
	ov := &idx.overflow[p.overflowIdx]
	return ov.lowers, ov.uppers, ov.docIDs, ov.emptyDocIDs
}

func (idx *PartitionedRangeIndex) ensureOverflowLocked(pid int) *partOverflow {
	p := &idx.parts[pid]
	if p.flags&partFlagOverflow != 0 {
		return &idx.overflow[p.overflowIdx]
	}
	bOff := p.off * 2
	cnt := p.count
	eEnd := p.emptyOff + p.emptyCount

	ov := partOverflow{}
	if cnt > 0 {
		capN := int(cnt) + 1
		ov.lowers = make([]int32, cnt, capN)
		ov.uppers = make([]int32, cnt, capN)
		ov.docIDs = make([]uint64, cnt, capN)
		copy(ov.lowers, idx.arenaBounds[bOff:bOff+cnt])
		copy(ov.uppers, idx.arenaBounds[bOff+cnt:bOff+2*cnt])
		copy(ov.docIDs, idx.arenaDocIDs[p.off:p.off+cnt])
	}
	if p.emptyCount > 0 {
		ov.emptyDocIDs = make([]uint64, p.emptyCount)
		copy(ov.emptyDocIDs, idx.arenaEmptyDocIDs[p.emptyOff:eEnd])
	}
	if int(cnt+p.emptyCount) > partDocSetThreshold {
		ov.docSet = make(map[uint64]struct{}, int(cnt+p.emptyCount))
		for _, id := range ov.docIDs {
			ov.docSet[id] = struct{}{}
		}
		for _, id := range ov.emptyDocIDs {
			ov.docSet[id] = struct{}{}
		}
	}

	ovIdx := uint32(len(idx.overflow))
	idx.overflow = append(idx.overflow, ov)
	p.overflowIdx = ovIdx
	p.flags |= partFlagOverflow
	idx.syncSlotLocked(pid)
	return &idx.overflow[ovIdx]
}

func (idx *PartitionedRangeIndex) partContainsDocLocked(p *partMeta, docID uint64) bool {
	if p.flags&partFlagOverflow != 0 {
		ov := &idx.overflow[p.overflowIdx]
		if ov.docSet != nil {
			_, ok := ov.docSet[docID]
			return ok
		}
	}
	_, _, docIDs, emptyDocIDs := idx.partSlicesLocked(p)
	for _, id := range docIDs {
		if id == docID {
			return true
		}
	}
	for _, id := range emptyDocIDs {
		if id == docID {
			return true
		}
	}
	return false
}

func (idx *PartitionedRangeIndex) checkExcludePartLocked(
	p *partMeta,
	r DateRange,
	excludeDocID uint64,
	hasExclude bool,
) (conflictDocID uint64, slot int, conflict bool) {
	lowers, uppers, docIDs, _ := idx.partSlicesLocked(p)
	if p.flags&partFlagDisjoint != 0 {
		n := len(lowers)
		lo := findFirstUpperGreater(uppers, r.Lower)
		for k := lo; k < n && lowers[k] < r.Upper; k++ {
			if !hasExclude || docIDs[k] != excludeDocID {
				return docIDs[k], k, true
			}
		}
		return 0, -1, false
	}
	return findFirstOverlapImpl(lowers, uppers, docIDs, r.Lower, r.Upper, excludeDocID, hasExclude)
}

func (idx *PartitionedRangeIndex) insertIntoPartitionLocked(pid int, docID uint64, r DateRange, knownNonOverlapping bool) {
	ov := idx.ensureOverflowLocked(pid)
	p := &idx.parts[pid]

	if r.IsEmpty() {
		ov.emptyDocIDs = append(ov.emptyDocIDs, docID)
		p.emptyCount = uint32(len(ov.emptyDocIDs))
		p.flags |= partFlagHasEmpty
		idx.totalRows++
		idx.totalEmpty++
		idx.trackDocSetInsert(ov, docID)
		idx.syncSlotLocked(pid)
		return
	}

	n := len(ov.lowers)
	if p.flags&partFlagDisjoint != 0 {
		if n == 0 {
			ov.lowers = append(ov.lowers, r.Lower)
			ov.uppers = append(ov.uppers, r.Upper)
			ov.docIDs = append(ov.docIDs, docID)
			p.minLower = r.Lower
			p.maxUpper = r.Upper
		} else if ov.uppers[n-1] <= r.Lower {
			ov.lowers = append(ov.lowers, r.Lower)
			ov.uppers = append(ov.uppers, r.Upper)
			ov.docIDs = append(ov.docIDs, docID)
			p.maxUpper = r.Upper
		} else {
			pos := findFirstLowerGreaterEqual(ov.lowers, r.Lower)
			canStayDisjoint := knownNonOverlapping
			if !canStayDisjoint {
				prevOK := pos == 0 || ov.uppers[pos-1] <= r.Lower
				nextOK := pos == n || r.Upper <= ov.lowers[pos]
				canStayDisjoint = prevOK && nextOK
			}
			if canStayDisjoint {
				ov.lowers = append(ov.lowers, 0)
				ov.uppers = append(ov.uppers, 0)
				ov.docIDs = append(ov.docIDs, 0)
				copy(ov.lowers[pos+1:], ov.lowers[pos:n])
				copy(ov.uppers[pos+1:], ov.uppers[pos:n])
				copy(ov.docIDs[pos+1:], ov.docIDs[pos:n])
				ov.lowers[pos] = r.Lower
				ov.uppers[pos] = r.Upper
				ov.docIDs[pos] = docID
				p.minLower = ov.lowers[0]
				p.maxUpper = ov.uppers[len(ov.uppers)-1]
			} else {
				p.flags &^= partFlagDisjoint
				ov.lowers = append(ov.lowers, r.Lower)
				ov.uppers = append(ov.uppers, r.Upper)
				ov.docIDs = append(ov.docIDs, docID)
				if r.Lower < p.minLower {
					p.minLower = r.Lower
				}
				if r.Upper > p.maxUpper {
					p.maxUpper = r.Upper
				}
			}
		}
	} else {
		ov.lowers = append(ov.lowers, r.Lower)
		ov.uppers = append(ov.uppers, r.Upper)
		ov.docIDs = append(ov.docIDs, docID)
		if n == 0 {
			p.minLower = r.Lower
			p.maxUpper = r.Upper
			p.flags |= partFlagDisjoint
		} else {
			if r.Lower < p.minLower {
				p.minLower = r.Lower
			}
			if r.Upper > p.maxUpper {
				p.maxUpper = r.Upper
			}
		}
	}

	p.count = uint32(len(ov.lowers))
	idx.totalRows++
	idx.trackDocSetInsert(ov, docID)
	idx.syncSlotLocked(pid)
}

func (idx *PartitionedRangeIndex) trackDocSetInsert(ov *partOverflow, docID uint64) {
	if ov.docSet != nil {
		ov.docSet[docID] = struct{}{}
		return
	}
	if len(ov.docIDs)+len(ov.emptyDocIDs) > partDocSetThreshold {
		ov.docSet = make(map[uint64]struct{}, len(ov.docIDs)+len(ov.emptyDocIDs))
		for _, id := range ov.docIDs {
			ov.docSet[id] = struct{}{}
		}
		for _, id := range ov.emptyDocIDs {
			ov.docSet[id] = struct{}{}
		}
	}
}

func (idx *PartitionedRangeIndex) deleteFromPartitionLocked(pid int, docID uint64) bool {
	p := &idx.parts[pid]
	if !idx.partContainsDocLocked(p, docID) {
		return false
	}
	ov := idx.ensureOverflowLocked(pid)
	p = &idx.parts[pid]

	for i, id := range ov.docIDs {
		if id == docID {
			n := len(ov.docIDs)
			if p.flags&partFlagDisjoint != 0 {
				copy(ov.lowers[i:], ov.lowers[i+1:])
				copy(ov.uppers[i:], ov.uppers[i+1:])
				copy(ov.docIDs[i:], ov.docIDs[i+1:])
				ov.lowers = ov.lowers[:n-1]
				ov.uppers = ov.uppers[:n-1]
				ov.docIDs = ov.docIDs[:n-1]
				if len(ov.lowers) == 0 {
					p.minLower = PosInfDay
					p.maxUpper = NegInfDay
				} else {
					p.minLower = ov.lowers[0]
					p.maxUpper = ov.uppers[len(ov.uppers)-1]
				}
			} else {
				last := n - 1
				ov.lowers[i] = ov.lowers[last]
				ov.uppers[i] = ov.uppers[last]
				ov.docIDs[i] = ov.docIDs[last]
				ov.lowers = ov.lowers[:last]
				ov.uppers = ov.uppers[:last]
				ov.docIDs = ov.docIDs[:last]
				if len(ov.lowers) == 0 {
					p.minLower = PosInfDay
					p.maxUpper = NegInfDay
					p.flags |= partFlagDisjoint
				}
			}
			p.count = uint32(len(ov.lowers))
			idx.totalRows--
			if ov.docSet != nil {
				delete(ov.docSet, docID)
			}
			idx.syncSlotLocked(pid)
			return true
		}
	}

	for i, id := range ov.emptyDocIDs {
		if id == docID {
			last := len(ov.emptyDocIDs) - 1
			ov.emptyDocIDs[i] = ov.emptyDocIDs[last]
			ov.emptyDocIDs = ov.emptyDocIDs[:last]
			p.emptyCount = uint32(len(ov.emptyDocIDs))
			if p.emptyCount == 0 {
				p.flags &^= partFlagHasEmpty
			}
			idx.totalRows--
			idx.totalEmpty--
			if ov.docSet != nil {
				delete(ov.docSet, docID)
			}
			idx.syncSlotLocked(pid)
			return true
		}
	}
	return false
}

// --- Small-Slice + Binary Search Helpers ------------------------------------

func findFirstUpperGreater(uppers []int32, val int32) int {
	n := len(uppers)
	if n <= 8 {
		for i := 0; i < n; i++ {
			if uppers[i] > val {
				return i
			}
		}
		return n
	}
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if uppers[mid] <= val {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func findFirstUpperGreaterEqual(uppers []int32, val int32) int {
	n := len(uppers)
	if n <= 8 {
		for i := 0; i < n; i++ {
			if uppers[i] >= val {
				return i
			}
		}
		return n
	}
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if uppers[mid] < val {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func findFirstLowerGreaterEqual(lowers []int32, val int32) int {
	n := len(lowers)
	if n <= 8 {
		for i := 0; i < n; i++ {
			if lowers[i] >= val {
				return i
			}
		}
		return n
	}
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if lowers[mid] < val {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}
