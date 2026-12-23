package durable

import (
	"errors"
	"math/bits"
	"runtime"
	"sync/atomic"
)

const (
	epochTIDLockBit    uint64 = 1
	epochTIDSeqShift   uint64 = 1
	epochTIDSeqMask    uint64 = (1 << 21) - 1
	epochTIDEpochShift uint64 = 22

	epochSlotEmpty     uint32 = 0
	epochSlotLive      uint32 = 1
	epochSlotTombstone uint32 = 2
)

var (
	// ErrEpochOCCConflict indicates optimistic validation or lock acquisition
	// failed due to a concurrent conflicting transaction.
	ErrEpochOCCConflict = errors.New("epoch occ: serialization conflict")
	// ErrEpochOCCTableFull indicates the fixed-capacity table has no empty or
	// reusable tombstone slots remaining.
	ErrEpochOCCTableFull = errors.New("epoch occ: table full")
)

func packEpochTID(epoch uint64, seq uint32, locked bool) uint64 {
	tid := (epoch << epochTIDEpochShift) | ((uint64(seq) & epochTIDSeqMask) << epochTIDSeqShift)
	if locked {
		tid |= epochTIDLockBit
	}
	return tid
}

func epochTIDEpoch(tid uint64) uint64 {
	return tid >> epochTIDEpochShift
}

func epochTIDSeq(tid uint64) uint32 {
	return uint32((tid >> epochTIDSeqShift) & epochTIDSeqMask)
}

func epochTIDLocked(tid uint64) bool {
	return tid&epochTIDLockBit != 0
}

func nextEpochCommitTID(epoch, maxObserved uint64) uint64 {
	obsEpoch := epochTIDEpoch(maxObserved)
	if epoch > obsEpoch {
		return packEpochTID(epoch, 0, false)
	}
	seq := epochTIDSeq(maxObserved)
	if uint64(seq) == epochTIDSeqMask {
		return packEpochTID(obsEpoch+1, 0, false)
	}
	return packEpochTID(obsEpoch, seq+1, false)
}

func epochHashKey(k uint64) uint64 {
	k ^= k >> 30
	k *= 0xbf58476d1ce4e5b9
	k ^= k >> 27
	k *= 0x94d049bb133111eb
	k ^= k >> 31
	return k
}

// epochOCCSlot stores a single cache-line-aligned versioned tuple.
// All fields read concurrently during lock-free validation are atomic so
// readers execute with zero locks, zero cache-line writes, and zero data races.
type epochOCCSlot struct {
	tid     atomic.Uint64
	nodeTID atomic.Uint64
	key     atomic.Uint64
	val     atomic.Uint64
	state   atomic.Uint32
	_       [28]byte
}

// EpochOCCTable is a lock-free optimistic concurrency control key-value table
// using 64-bit versioned TID words ([epoch | seq | lockBit]).
// Readers never write to shared lock state; writers acquire slot locks in
// strict sorted index order to guarantee deadlock freedom.
type EpochOCCTable struct {
	slots     []epochOCCSlot
	mask      uint64
	epoch     atomic.Uint64
	structTID atomic.Uint64
	live      atomic.Int64
}

// NewEpochOCCTable allocates a flat, pointer-free EpochOCCTable holding at
// least capacity slots (rounded up to a power of two).
func NewEpochOCCTable(capacity int) *EpochOCCTable {
	if capacity < 16 {
		capacity = 16
	}
	// Size open-addressed table at >= 2x requested capacity for short probes.
	size := 1 << bits.Len(uint(capacity*2-1))
	t := &EpochOCCTable{
		slots: make([]epochOCCSlot, size),
		mask:  uint64(size - 1),
	}
	t.epoch.Store(1)
	t.structTID.Store(packEpochTID(1, 0, false))
	return t
}

// Epoch returns the current global epoch.
func (t *EpochOCCTable) Epoch() uint64 {
	return t.epoch.Load()
}

// AdvanceEpoch increments the global epoch and returns the new epoch.
func (t *EpochOCCTable) AdvanceEpoch() uint64 {
	return t.epoch.Add(1)
}

// Len returns the approximate count of currently live keys.
func (t *EpochOCCTable) Len() int {
	return int(t.live.Load())
}

// Capacity returns the total slot count of the underlying open-addressed table.
func (t *EpochOCCTable) Capacity() int {
	return len(t.slots)
}

type epochReadEntry struct {
	idx    uint32
	tid    uint64
	isNode bool
}

type epochWriteEntry struct {
	key     uint64
	val     uint64
	slotIdx uint32
	hasSlot bool
	deleted bool
}

type epochLockEntry struct {
	idx     uint32
	prevTID uint64
}

// TxReadWriteSet holds caller-owned reusable read, write, and lock-ordering
// buffers for an EpochOCCTable transaction. Reusing a TxReadWriteSet across
// transactions via Reset achieves 0 B/op, 0 allocs/op on warm paths.
type TxReadWriteSet struct {
	reads         []epochReadEntry
	writes        []epochWriteEntry
	locks         []epochLockEntry
	maxReadTID    uint64
	hasStructRead bool
	structTID     uint64
}

// NewTxReadWriteSet constructs a reusable transaction buffer pre-sized for hint
// entries per set.
func NewTxReadWriteSet(hint int) *TxReadWriteSet {
	if hint < 4 {
		hint = 4
	}
	return &TxReadWriteSet{
		reads:  make([]epochReadEntry, 0, hint*2),
		writes: make([]epochWriteEntry, 0, hint),
		locks:  make([]epochLockEntry, 0, hint),
	}
}

// Reset clears the transaction sets while retaining slice capacities.
func (rw *TxReadWriteSet) Reset() {
	rw.reads = rw.reads[:0]
	rw.writes = rw.writes[:0]
	rw.locks = rw.locks[:0]
	rw.maxReadTID = 0
	rw.hasStructRead = false
	rw.structTID = 0
}

func (rw *TxReadWriteSet) recordRead(idx uint32, tid uint64, isNode bool) {
	rw.reads = append(rw.reads, epochReadEntry{idx: idx, tid: tid, isNode: isNode})
	if tid > rw.maxReadTID {
		rw.maxReadTID = tid
	}
}

func (rw *TxReadWriteSet) findWrite(key uint64) (int, bool) {
	for i := range rw.writes {
		if rw.writes[i].key == key {
			return i, true
		}
	}
	return -1, false
}

func readSlotConsistent(sl *epochOCCSlot) (key, val uint64, state uint32, tid, nodeTID uint64) {
	for {
		t1 := sl.tid.Load()
		if epochTIDLocked(t1) {
			runtime.Gosched()
			continue
		}
		k := sl.key.Load()
		v := sl.val.Load()
		st := sl.state.Load()
		nt := sl.nodeTID.Load()
		t2 := sl.tid.Load()
		if t1 == t2 {
			return k, v, st, t1, nt
		}
	}
}

// Read returns (val, found) for key with strict-serializable optimistic read
// tracking. Writes buffered in rw are observed immediately (read-your-own-writes).
func (t *EpochOCCTable) Read(rw *TxReadWriteSet, key uint64) (uint64, bool) {
	if i, ok := rw.findWrite(key); ok {
		w := rw.writes[i]
		if w.deleted {
			return 0, false
		}
		return w.val, true
	}

	pos := epochHashKey(key) & t.mask
	for range len(t.slots) {
		idx := uint32(pos)
		sl := &t.slots[idx]
		k, v, st, tid, nt := readSlotConsistent(sl)
		if st == epochSlotEmpty {
			// Guard against concurrent inserts into this empty probe terminator.
			rw.recordRead(idx, nt, true)
			return 0, false
		}
		if st == epochSlotLive && k == key {
			rw.recordRead(idx, tid, false)
			return v, true
		}
		if st == epochSlotTombstone && k == key {
			rw.recordRead(idx, tid, false)
			return 0, false
		}
		// Track structural node version of foreign slots along the probe chain
		// so a concurrent delete+reinsert of key earlier in the chain aborts us.
		rw.recordRead(idx, nt, true)
		pos = (pos + 1) & t.mask
	}
	return 0, false
}

// Put buffers an upsert of (key, val) in rw. It is invisible to other
// transactions until Commit succeeds.
func (t *EpochOCCTable) Put(rw *TxReadWriteSet, key, val uint64) {
	if i, ok := rw.findWrite(key); ok {
		rw.writes[i].val = val
		rw.writes[i].deleted = false
		return
	}
	rw.writes = append(rw.writes, epochWriteEntry{key: key, val: val})
}

// Delete buffers a deletion of key in rw.
func (t *EpochOCCTable) Delete(rw *TxReadWriteSet, key uint64) {
	if i, ok := rw.findWrite(key); ok {
		rw.writes[i].val = 0
		rw.writes[i].deleted = true
		return
	}
	rw.writes = append(rw.writes, epochWriteEntry{key: key, deleted: true})
}

// Scan visits all live keys in [minKey, maxKey] consistently and records a
// structural read guard so any concurrent insert or delete triggers abort on
// Commit (phantom protection).
func (t *EpochOCCTable) Scan(rw *TxReadWriteSet, minKey, maxKey uint64, visit func(key, val uint64) bool) {
	st1 := t.structTID.Load()
	if !rw.hasStructRead {
		rw.hasStructRead = true
		rw.structTID = st1
		if st1 > rw.maxReadTID {
			rw.maxReadTID = st1
		}
	}
	for i := range t.slots {
		k, v, st, tid, _ := readSlotConsistent(&t.slots[i])
		if st != epochSlotLive || k < minKey || k > maxKey {
			continue
		}
		rw.recordRead(uint32(i), tid, false)
		if !visit(k, v) {
			break
		}
	}
}

func (t *EpochOCCTable) resolveWriteSlot(key uint64, claimed []epochWriteEntry) (slotIdx uint32, found bool, ok bool) {
	pos := epochHashKey(key) & t.mask
	firstTomb := -1
	slotTaken := func(idx uint32) bool {
		for i := range claimed {
			if claimed[i].hasSlot && claimed[i].slotIdx == idx {
				return true
			}
		}
		return false
	}
	for range len(t.slots) {
		idx := uint32(pos)
		sl := &t.slots[idx]
		k, _, st, _, _ := readSlotConsistent(sl)
		if st == epochSlotEmpty {
			if firstTomb >= 0 {
				return uint32(firstTomb), false, true
			}
			if !slotTaken(idx) {
				return idx, false, true
			}
			pos = (pos + 1) & t.mask
			continue
		}
		if k == key && (st == epochSlotLive || st == epochSlotTombstone) {
			return idx, true, true
		}
		if st == epochSlotTombstone && firstTomb < 0 && !slotTaken(idx) {
			firstTomb = int(idx)
		}
		pos = (pos + 1) & t.mask
	}
	if firstTomb >= 0 {
		return uint32(firstTomb), false, true
	}
	return 0, false, false
}

// Commit validates the read set lock-free and atomically publishes all buffered
// writes using sorted exclusive slot locks (deadlock-free).
// On read-only transactions, Commit acquires zero locks and performs zero writes.
func (t *EpochOCCTable) Commit(rw *TxReadWriteSet) (uint64, error) {
	if len(rw.writes) == 0 {
		if !t.validateReads(rw, false) {
			return 0, ErrEpochOCCConflict
		}
		return rw.maxReadTID, nil
	}

	// 1. Resolve distinct target slot for every write (avoiding intra-tx collisions).
	rw.locks = rw.locks[:0]
	for i := range rw.writes {
		rw.writes[i].hasSlot = false
	}
	for i := range rw.writes {
		w := &rw.writes[i]
		idx, _, ok := t.resolveWriteSlot(w.key, rw.writes[:i])
		if !ok {
			return 0, ErrEpochOCCTableFull
		}
		w.slotIdx = idx
		w.hasSlot = true
		rw.locks = append(rw.locks, epochLockEntry{idx: idx})
	}

	// 2. Sort lock targets ascending by slot index (strict global order prevents deadlocks).
	sortEpochLocks(rw.locks)
	nUnique := 0
	for i := range rw.locks {
		if nUnique == 0 || rw.locks[i].idx != rw.locks[nUnique-1].idx {
			rw.locks[nUnique] = rw.locks[i]
			nUnique++
		}
	}
	rw.locks = rw.locks[:nUnique]

	// 3. Acquire exclusive lock bits in sorted order.
	acquired := 0
	var maxObserved uint64 = rw.maxReadTID
	for i := range rw.locks {
		idx := rw.locks[i].idx
		sl := &t.slots[idx]
		cur := sl.tid.Load()
		if epochTIDLocked(cur) || !sl.tid.CompareAndSwap(cur, cur|epochTIDLockBit) {
			t.releaseLocksUnchanged(rw.locks[:acquired])
			return 0, ErrEpochOCCConflict
		}
		rw.locks[i].prevTID = cur
		acquired++
		if cur > maxObserved {
			maxObserved = cur
		}
	}

	// 4. Verify each write still owns its intended slot and no duplicate key
	// appeared earlier in its probe chain after locking.
	for i := range rw.writes {
		w := &rw.writes[i]
		pos := epochHashKey(w.key) & t.mask
		valid := false
		for range len(t.slots) {
			idx := uint32(pos)
			sl := &t.slots[idx]
			if idx == w.slotIdx {
				st := sl.state.Load()
				if st == epochSlotEmpty || sl.key.Load() == w.key || st == epochSlotTombstone {
					valid = true
				}
				break
			}
			st := sl.state.Load()
			if st == epochSlotEmpty {
				if _, selfClaimed := findLockedPrev(rw.locks, idx); selfClaimed {
					pos = (pos + 1) & t.mask
					continue
				}
				break
			}
			if (st == epochSlotLive || st == epochSlotTombstone) && sl.key.Load() == w.key {
				// Duplicate key inserted earlier in probe chain concurrently.
				break
			}
			pos = (pos + 1) & t.mask
		}
		if !valid {
			t.releaseLocksUnchanged(rw.locks[:acquired])
			return 0, ErrEpochOCCConflict
		}
	}

	// 5. Validate entire read set lock-free against current TIDs and nodeTIDs.
	if !t.validateReads(rw, true) {
		t.releaseLocksUnchanged(rw.locks[:acquired])
		return 0, ErrEpochOCCConflict
	}

	// 6. Compute Silo commit TID strictly greater than epoch/read/write/struct TIDs.
	if stCur := t.structTID.Load(); stCur > maxObserved {
		maxObserved = stCur
	}
	commitTID := nextEpochCommitTID(t.epoch.Load(), maxObserved)

	// 7. Publish writes and release locks.
	structuralChange := false
	for i := range rw.writes {
		w := &rw.writes[i]
		sl := &t.slots[w.slotIdx]
		oldState := sl.state.Load()
		oldKey := sl.key.Load()
		if w.deleted {
			if oldState == epochSlotLive && oldKey == w.key {
				sl.val.Store(0)
				sl.state.Store(epochSlotTombstone)
				sl.nodeTID.Store(commitTID)
				t.live.Add(-1)
				structuralChange = true
			}
			continue
		}
		sl.key.Store(w.key)
		sl.val.Store(w.val)
		sl.state.Store(epochSlotLive)
		if oldState != epochSlotLive || oldKey != w.key {
			sl.nodeTID.Store(commitTID)
			if oldState != epochSlotLive {
				t.live.Add(1)
			}
			structuralChange = true
		}
	}
	if structuralChange {
		t.bumpStructTID(commitTID)
	}
	for i := range rw.locks {
		t.slots[rw.locks[i].idx].tid.Store(commitTID)
	}
	return commitTID, nil
}

func (t *EpochOCCTable) bumpStructTID(commitTID uint64) {
	for {
		cur := t.structTID.Load()
		if commitTID <= cur {
			return
		}
		if t.structTID.CompareAndSwap(cur, commitTID) {
			return
		}
	}
}

func (t *EpochOCCTable) releaseLocksUnchanged(locks []epochLockEntry) {
	for i := len(locks) - 1; i >= 0; i-- {
		t.slots[locks[i].idx].tid.Store(locks[i].prevTID)
	}
}

func (t *EpochOCCTable) validateReads(rw *TxReadWriteSet, hasLocks bool) bool {
	if rw.hasStructRead && t.structTID.Load() != rw.structTID {
		return false
	}
	for i := range rw.reads {
		r := rw.reads[i]
		sl := &t.slots[r.idx]
		if r.isNode {
			if sl.nodeTID.Load() != r.tid {
				return false
			}
			continue
		}
		cur := sl.tid.Load()
		if hasLocks {
			if prev, lockedBySelf := findLockedPrev(rw.locks, r.idx); lockedBySelf {
				if prev != r.tid {
					return false
				}
				continue
			}
		}
		if cur != r.tid {
			return false
		}
	}
	return true
}

func findLockedPrev(locks []epochLockEntry, idx uint32) (uint64, bool) {
	lo, hi := 0, len(locks)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if locks[mid].idx < idx {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(locks) && locks[lo].idx == idx {
		return locks[lo].prevTID, true
	}
	return 0, false
}

// sortEpochLocks uses insertion sort (lock sets are small and cache-hot; zero allocs).
func sortEpochLocks(locks []epochLockEntry) {
	for i := 1; i < len(locks); i++ {
		cur := locks[i]
		j := i - 1
		for j >= 0 && locks[j].idx > cur.idx {
			locks[j+1] = locks[j]
			j--
		}
		locks[j+1] = cur
	}
}
