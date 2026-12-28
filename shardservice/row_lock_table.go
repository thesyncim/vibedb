package shardservice

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/rowlock"
	"golang.org/x/sys/cpu"
)

const (
	rowLockShards    = 16
	rowLockShardMask = rowLockShards - 1
)

func timeToUnixNano(t time.Time) int64 {
	if t.IsZero() {
		return math.MinInt64
	}
	return t.UnixNano()
}

func unixNanoToTime(ns int64) time.Time {
	if ns == math.MinInt64 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

func hashRowLockKey(rel replication.RelationID, key []byte) int {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	h ^= uint64(rel)
	h *= prime64
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= prime64
	}
	return int((h ^ (h >> 32)) & rowLockShardMask)
}

func hashRowLockOwner(id RowLockOwnerID) int {
	return int((id[0] ^ id[7] ^ id[15]) & rowLockShardMask)
}

// rowLockOwnerLease holds cross-shard lease metadata for one active owner.
// state >= 0 is the active (rel, key) lock reference count across all key shards;
// state == -1 means retired and removed from ownerShards.
type rowLockOwnerLease struct {
	id         RowLockOwnerID
	ts         atomic.Uint64
	tag        uint64
	expiresAt  atomic.Int64 // UnixNano; math.MinInt64 means unset
	shardMask  atomic.Uint32
	state      atomic.Int64
	firstShard atomic.Int32
	firstEntry shardOwnerEntry
}

func (l *rowLockOwnerLease) tryAcquireRef() bool {
	for {
		cur := l.state.Load()
		if cur < 0 {
			return false
		}
		if l.state.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (l *rowLockOwnerLease) updateOnGrant(ts uint64, expiresNs int64) {
	if ts != 0 {
		for {
			cur := l.ts.Load()
			if cur != 0 && cur <= ts {
				break
			}
			if l.ts.CompareAndSwap(cur, ts) {
				break
			}
		}
	}
	l.expiresAt.Store(expiresNs)
}

const (
	ownerSlotEmpty uint8 = iota
	ownerSlotOccupied
	ownerSlotDeleted
)

type ownerTableSlot[V any] struct {
	key   RowLockOwnerID
	val   V
	state uint8
}

// ownerTable is a zero-unsafe open-addressed hash table keyed by fixed-size
// RowLockOwnerID ([16]byte). Keys contain zero Go pointers.
type ownerTable[V any] struct {
	slots      []ownerTableSlot[V]
	len        int
	tombstones int
}

func hashOwnerID64(id RowLockOwnerID) uint64 {
	h := binary.LittleEndian.Uint64(id[0:8]) ^ (binary.LittleEndian.Uint64(id[8:16]) * 0x9e3779b97f4a7c15)
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

func (t *ownerTable[V]) size() int { return t.len }

func (t *ownerTable[V]) get(key RowLockOwnerID) (V, bool) {
	var zero V
	n := len(t.slots)
	if n == 0 {
		return zero, false
	}
	mask := uint64(n - 1)
	idx := hashOwnerID64(key) & mask
	for {
		s := &t.slots[idx]
		if s.state == ownerSlotEmpty {
			return zero, false
		}
		if s.state == ownerSlotOccupied && s.key == key {
			return s.val, true
		}
		idx = (idx + 1) & mask
	}
}

func (t *ownerTable[V]) getOrZero(key RowLockOwnerID) V {
	v, _ := t.get(key)
	return v
}

func (t *ownerTable[V]) grow(newCap int) {
	if newCap < 8 {
		newCap = 8
	}
	// Round up to power of two.
	if newCap&(newCap-1) != 0 {
		newCap = 1 << bits.Len(uint(newCap-1))
	}
	old := t.slots
	t.slots = make([]ownerTableSlot[V], newCap)
	mask := uint64(newCap - 1)
	t.len = 0
	t.tombstones = 0
	for i := range old {
		if old[i].state != ownerSlotOccupied {
			continue
		}
		idx := hashOwnerID64(old[i].key) & mask
		for t.slots[idx].state == ownerSlotOccupied {
			idx = (idx + 1) & mask
		}
		t.slots[idx] = old[i]
		t.len++
	}
}

func (t *ownerTable[V]) put(key RowLockOwnerID, val V) {
	if len(t.slots) == 0 {
		t.grow(8)
	} else if (t.len+t.tombstones+1)*4 >= len(t.slots)*3 {
		if t.len*2 < len(t.slots) {
			t.grow(len(t.slots))
		} else {
			t.grow(len(t.slots) * 2)
		}
	}
	mask := uint64(len(t.slots) - 1)
	idx := hashOwnerID64(key) & mask
	firstTomb := -1
	for {
		s := &t.slots[idx]
		if s.state == ownerSlotEmpty {
			target := int(idx)
			if firstTomb >= 0 {
				target = firstTomb
				t.tombstones--
			}
			t.slots[target] = ownerTableSlot[V]{key: key, val: val, state: ownerSlotOccupied}
			t.len++
			return
		}
		if s.state == ownerSlotOccupied && s.key == key {
			s.val = val
			return
		}
		if s.state == ownerSlotDeleted && firstTomb < 0 {
			firstTomb = int(idx)
		}
		idx = (idx + 1) & mask
	}
}

func (t *ownerTable[V]) delete(key RowLockOwnerID) bool {
	n := len(t.slots)
	if n == 0 || t.len == 0 {
		return false
	}
	mask := uint64(n - 1)
	idx := hashOwnerID64(key) & mask
	for {
		s := &t.slots[idx]
		if s.state == ownerSlotEmpty {
			return false
		}
		if s.state == ownerSlotOccupied && s.key == key {
			var zero V
			s.key = RowLockOwnerID{}
			s.val = zero
			s.state = ownerSlotDeleted
			t.len--
			t.tombstones++
			if t.len == 0 {
				clear(t.slots)
				t.tombstones = 0
			}
			return true
		}
		idx = (idx + 1) & mask
	}
}

func (t *ownerTable[V]) clear() {
	if len(t.slots) > 0 {
		clear(t.slots)
	}
	t.len = 0
	t.tombstones = 0
}

func (t *ownerTable[V]) forEach(fn func(key RowLockOwnerID, val V)) {
	for i := range t.slots {
		if t.slots[i].state == ownerSlotOccupied {
			fn(t.slots[i].key, t.slots[i].val)
		}
	}
}

type rowLockOwnerShard struct {
	_      cpu.CacheLinePad
	mu     sync.RWMutex
	leases ownerTable[*rowLockOwnerLease]
	_      cpu.CacheLinePad
}

type rowLockHolder struct {
	owner    RowLockOwnerID
	lease    *rowLockOwnerLease
	strength RowLockStrength
}

type rowLockSlot struct {
	exclusive      RowLockOwnerID
	exclusiveLease *rowLockOwnerLease
	exclusiveStr   RowLockStrength
	shared         []rowLockHolder
	waitCh         chan struct{}
}

func (s *rowLockSlot) ensureWaitCh() chan struct{} {
	if s.waitCh == nil {
		s.waitCh = make(chan struct{})
	}
	return s.waitCh
}

func (s *rowLockSlot) notifyWaiters() {
	if s.waitCh != nil {
		close(s.waitCh)
		s.waitCh = nil
	}
}

func (s *rowLockSlot) empty() bool {
	return s.exclusive == (RowLockOwnerID{}) && len(s.shared) == 0
}

func (s *rowLockSlot) sharedIndex(owner RowLockOwnerID) int {
	for i := range s.shared {
		if s.shared[i].owner == owner {
			return i
		}
	}
	return -1
}

func (s *rowLockSlot) heldBy(owner RowLockOwnerID) bool {
	if owner == (RowLockOwnerID{}) {
		return false
	}
	return s.exclusive == owner || s.sharedIndex(owner) >= 0
}

// canAcquire reports whether owner may hold strength on the slot: no other
// owner holds a conflicting strength. The slot keeps at most one owner in
// the exclusive class (FOR NO KEY UPDATE and FOR UPDATE conflict with each
// other) beside FOR KEY SHARE / FOR SHARE holders that are compatible with it.
func (s *rowLockSlot) canAcquire(owner RowLockOwnerID, strength RowLockStrength) bool {
	if blocks(s.exclusive, owner, s.exclusiveStr, strength) {
		return false
	}
	for i := range s.shared {
		if s.shared[i].owner != owner && s.shared[i].strength.ConflictsWith(strength) {
			return false
		}
	}
	return true
}

// blocks reports whether holder h, holding held, blocks waiter's request
// for strength.
func blocks(h, waiter RowLockOwnerID, held, strength RowLockStrength) bool {
	return h != (RowLockOwnerID{}) && h != waiter && held.ConflictsWith(strength)
}

func (s *rowLockSlot) conflictsWithWrite(proposer RowLockOwnerID) bool {
	if s.exclusive != (RowLockOwnerID{}) && s.exclusive != proposer {
		return true
	}
	for i := range s.shared {
		if s.shared[i].owner != proposer {
			return true
		}
	}
	return false
}

const (
	ownerLockInlineKeyCap = 24
)

type ownerLockRef struct {
	rel       replication.RelationID
	keyLen    uint8
	inlineKey [ownerLockInlineKeyCap]byte
	keyBytes  []byte
}

func makeOwnerLockRef(rel replication.RelationID, key []byte) ownerLockRef {
	ref := ownerLockRef{rel: rel}
	if len(key) <= ownerLockInlineKeyCap {
		ref.keyLen = uint8(len(key))
		copy(ref.inlineKey[:], key)
	} else {
		ref.keyBytes = bytes.Clone(key)
	}
	return ref
}

func (r *ownerLockRef) key() []byte {
	if r.keyBytes != nil {
		return r.keyBytes
	}
	return r.inlineKey[:r.keyLen]
}

func (r *ownerLockRef) matches(rel replication.RelationID, key []byte) bool {
	return r.rel == rel && bytes.Equal(r.key(), key)
}

type shardOwnerEntry struct {
	lease      *rowLockOwnerLease
	locks      []ownerLockRef
	inlineLock [1]ownerLockRef
}

func (sh *rowLockShard) lookupSlotLocked(rel replication.RelationID, key []byte) *rowLockSlot {
	if table := sh.byRel[rel]; table != nil {
		if idx, found := table.Get(key); found {
			return &sh.slots[idx]
		}
	}
	return nil
}

func (sh *rowLockShard) acquireSlotLocked() uint32 {
	if n := len(sh.freeSlots); n > 0 {
		idx := sh.freeSlots[n-1]
		sh.freeSlots = sh.freeSlots[:n-1]
		return idx
	}
	idx := uint32(len(sh.slots))
	sh.slots = append(sh.slots, rowLockSlot{})
	return idx
}

func (sh *rowLockShard) releaseSlotLocked(idx uint32) {
	slot := &sh.slots[idx]
	if len(slot.shared) > 0 {
		clear(slot.shared)
	}
	*slot = rowLockSlot{}
	sh.freeSlots = append(sh.freeSlots, idx)
}

func (sh *rowLockShard) deleteOwnerEntryLocked(owner RowLockOwnerID, entry *shardOwnerEntry) {
	sh.ownerLocks.delete(owner)
	entry.lease.shardMask.And(^(uint32(1) << sh.idx))
	if entry == &entry.lease.firstEntry {
		clear(entry.locks)
		entry.locks = entry.locks[:0]
		entry.lease.firstShard.Store(-1)
	}
}

type rowLockShard struct {
	_         cpu.CacheLinePad
	mu        sync.Mutex
	idx       uint32
	term      uint64
	active    atomic.Int64
	opCounter uint64
	// Dense array indexed by RelationID [1..MaxRelationID] backed by
	// pointer-free bytemap.Table[uint32] slot handles (0 GC pointers).
	byRel      [replication.MaxRelationID + 1]*bytemap.Table[uint32]
	ownerLocks ownerTable[*shardOwnerEntry]
	slots      []rowLockSlot
	freeSlots  []uint32
	_          cpu.CacheLinePad
}

// groupLockTable shards row-lock slots across 16 cache-line-padded shards.
//
// Strict lock order (no cycles possible):
//  1. RowLockManager.groupsMu (never held with any groupLockTable lock)
//  2. groupLockTable.shards[i].mu in ascending index order 0..15
//  3. groupLockTable.waitMu (leaf lock)
//  4. groupLockTable.ownerShards[j].mu (leaf lock)
type groupLockTable struct {
	term        atomic.Uint64
	activeCount atomic.Int64
	shards      [rowLockShards]rowLockShard
	ownerShards [rowLockShards]rowLockOwnerShard
	waitMu      sync.Mutex
	waitingOn   ownerTable[[]RowLockOwnerID]
}

func newGroupLockTable(term uint64) *groupLockTable {
	gt := &groupLockTable{}
	gt.term.Store(term)
	for i := range gt.shards {
		gt.shards[i].idx = uint32(i)
		gt.shards[i].term = term
	}
	return gt
}

func (gt *groupLockTable) lockShards(mask uint16) {
	for m := mask; m != 0; m &= m - 1 {
		gt.shards[bits.TrailingZeros16(m)].mu.Lock()
	}
}

func (gt *groupLockTable) unlockShards(mask uint16) {
	for m := mask; m != 0; {
		hi := 15 - bits.LeadingZeros16(m)
		gt.shards[hi].mu.Unlock()
		m &^= 1 << uint(hi)
	}
}

func (gt *groupLockTable) lookupOwnerLease(owner RowLockOwnerID) *rowLockOwnerLease {
	osh := &gt.ownerShards[hashRowLockOwner(owner)]
	osh.mu.RLock()
	l := osh.leases.getOrZero(owner)
	osh.mu.RUnlock()
	return l
}

func (gt *groupLockTable) getOrCreateOwnerLease(owner RowLockOwnerID, ts, tag uint64, expiresNs int64) *rowLockOwnerLease {
	osh := &gt.ownerShards[hashRowLockOwner(owner)]
	osh.mu.RLock()
	l := osh.leases.getOrZero(owner)
	osh.mu.RUnlock()
	if l != nil && l.state.Load() >= 0 {
		return l
	}
	osh.mu.Lock()
	l = osh.leases.getOrZero(owner)
	if l == nil {
		l = &rowLockOwnerLease{id: owner, tag: tag}
		l.ts.Store(ts)
		l.expiresAt.Store(expiresNs)
		l.firstShard.Store(-1)
		osh.leases.put(owner, l)
	}
	osh.mu.Unlock()
	return l
}

func (gt *groupLockTable) tryRetireOwnerLease(l *rowLockOwnerLease) {
	if l == nil || l.state.Load() != 0 {
		return
	}
	osh := &gt.ownerShards[hashRowLockOwner(l.id)]
	osh.mu.Lock()
	if l.state.CompareAndSwap(0, -1) {
		osh.leases.delete(l.id)
	}
	osh.mu.Unlock()
}

func (gt *groupLockTable) retireOwnerLeases(leases []*rowLockOwnerLease) {
	for _, l := range leases {
		gt.tryRetireOwnerLease(l)
	}
}

func (gt *groupLockTable) ownerHasLocks(owner RowLockOwnerID) bool {
	if owner == (RowLockOwnerID{}) {
		return false
	}
	l := gt.lookupOwnerLease(owner)
	return l != nil && l.state.Load() > 0
}

func (m *RowLockManager) sweepExpiredInShardLocked(
	gt *groupLockTable,
	sh *rowLockShard,
	nowNs int64,
	retired []*rowLockOwnerLease,
) (int, []*rowLockOwnerLease) {
	reaped := 0
	for i := range sh.ownerLocks.slots {
		s := &sh.ownerLocks.slots[i]
		if s.state != ownerSlotOccupied {
			continue
		}
		if nowNs >= s.val.lease.expiresAt.Load() {
			retired = m.releaseOwnerInShardLocked(gt, sh, s.key, retired)
			reaped++
		}
	}
	return reaped, retired
}

// Releasing an owner can empty the slot, but never grows sh.slots. Walk
// shared holders backwards because removal swaps the last holder into place.
func (m *RowLockManager) reapSlotExpiredInShardLocked(
	gt *groupLockTable,
	sh *rowLockShard,
	slot *rowLockSlot,
	nowNs int64,
	retired []*rowLockOwnerLease,
) []*rowLockOwnerLease {
	if slot.exclusive != (RowLockOwnerID{}) &&
		(slot.exclusiveLease == nil || nowNs >= slot.exclusiveLease.expiresAt.Load()) {
		retired = m.releaseOwnerInShardLocked(gt, sh, slot.exclusive, retired)
	}
	for i := len(slot.shared) - 1; i >= 0; i-- {
		h := slot.shared[i]
		if h.lease == nil || nowNs >= h.lease.expiresAt.Load() {
			retired = m.releaseOwnerInShardLocked(gt, sh, h.owner, retired)
		}
	}
	return retired
}

func (s *rowLockSlot) removeShared(owner RowLockOwnerID) bool {
	idx := s.sharedIndex(owner)
	if idx < 0 {
		return false
	}
	last := len(s.shared) - 1
	s.shared[idx] = s.shared[last]
	s.shared[last] = rowLockHolder{}
	s.shared = s.shared[:last]
	return true
}

// releaseKeyLocked drops the holder and wakes waiters. Only the last
// holder frees a slot, so a shared release need not change active counts.
func (sh *rowLockShard) releaseKeyLocked(owner RowLockOwnerID, rel replication.RelationID, key []byte) (released, freed bool) {
	relMap := sh.byRel[rel]
	if relMap == nil {
		return false, false
	}
	idx, found := relMap.Get(key)
	if !found {
		return false, false
	}
	slot := &sh.slots[idx]
	if slot.exclusive == owner {
		slot.exclusive = RowLockOwnerID{}
		slot.exclusiveLease = nil
		slot.exclusiveStr = rowlock.None
	} else if !slot.removeShared(owner) {
		return false, false
	}
	slot.notifyWaiters()
	if !slot.empty() {
		return true, false
	}
	relMap.Delete(key)
	sh.releaseSlotLocked(idx)
	return true, true
}

// Count slots at all three levels while holding the key shard lock.
func (m *RowLockManager) subtractSlotsLocked(gt *groupLockTable, sh *rowLockShard, n int64) {
	if n != 0 {
		sh.active.Add(-n)
		gt.activeCount.Add(-n)
		m.totalActive.Add(-n)
	}
}

func (m *RowLockManager) releaseOwnerInShardLocked(
	gt *groupLockTable,
	sh *rowLockShard,
	owner RowLockOwnerID,
	retired []*rowLockOwnerLease,
) []*rowLockOwnerLease {
	entry := sh.ownerLocks.getOrZero(owner)
	if entry == nil {
		return retired
	}
	var freed int64
	for i := range entry.locks {
		ref := &entry.locks[i]
		if _, empty := sh.releaseKeyLocked(owner, ref.rel, ref.key()); empty {
			freed++
		}
	}
	m.subtractSlotsLocked(gt, sh, freed)
	lease, refs := entry.lease, len(entry.locks)
	sh.deleteOwnerEntryLocked(owner, entry)
	if refs > 0 && lease.state.Add(-int64(refs)) == 0 {
		retired = append(retired, lease)
	}
	return retired
}

func (m *RowLockManager) releaseOwnerAll(gt *groupLockTable, owner RowLockOwnerID) {
	l := gt.lookupOwnerLease(owner)
	if l == nil {
		return
	}
	mask := uint16(l.shardMask.Load())
	if mask == 0 {
		gt.tryRetireOwnerLease(l)
		return
	}
	var retiredBuf [4]*rowLockOwnerLease
	retired := retiredBuf[:0]
	for mask != 0 {
		idx := bits.TrailingZeros16(mask)
		mask &= mask - 1
		sh := &gt.shards[idx]
		sh.mu.Lock()
		retired = m.releaseOwnerInShardLocked(gt, sh, owner, retired)
		sh.mu.Unlock()
	}
	gt.clearWaitingOn(owner)
	gt.retireOwnerLeases(retired)
}

func (m *RowLockManager) releaseOwnerKeysInShardsLocked(
	gt *groupLockTable,
	owner RowLockOwnerID,
	keys []ReplicatedRowLockKey,
	retired []*rowLockOwnerLease,
) []*rowLockOwnerLease {
	for _, k := range keys {
		if k.Relation == 0 || k.Relation > replication.MaxRelationID {
			continue
		}
		sh := &gt.shards[hashRowLockKey(k.Relation, k.Key)]
		entry := sh.ownerLocks.getOrZero(owner)
		if entry == nil {
			continue
		}
		released, freed := sh.releaseKeyLocked(owner, k.Relation, k.Key)
		if !released {
			continue
		}
		if freed {
			m.subtractSlotsLocked(gt, sh, 1)
		}
		for j := len(entry.locks) - 1; j >= 0; j-- {
			if entry.locks[j].matches(k.Relation, k.Key) {
				last := len(entry.locks) - 1
				entry.locks[j] = entry.locks[last]
				entry.locks[last] = ownerLockRef{}
				entry.locks = entry.locks[:last]
				if entry.lease.state.Add(-1) == 0 {
					retired = append(retired, entry.lease)
				}
				break
			}
		}
		if len(entry.locks) == 0 {
			sh.deleteOwnerEntryLocked(owner, entry)
		}
	}
	return retired
}

// grantKeyInShardLocked grants (rel, key) to lease while sh.mu is held and
// lease has an active caller pin (state >= 1).
func (m *RowLockManager) grantKeyInShardLocked(
	gt *groupLockTable,
	sh *rowLockShard,
	lease *rowLockOwnerLease,
	rel replication.RelationID,
	key []byte,
	strength RowLockStrength,
) {
	entry := sh.ownerLocks.getOrZero(lease.id)
	if entry == nil {
		if lease.firstShard.CompareAndSwap(-1, int32(sh.idx)) {
			entry = &lease.firstEntry
		} else {
			entry = &shardOwnerEntry{}
		}
		entry.lease = lease
		entry.locks = entry.inlineLock[:0]
		sh.ownerLocks.put(lease.id, entry)
		lease.shardMask.Or(uint32(1) << sh.idx)
	}
	relMap := sh.byRel[rel]
	if relMap == nil {
		relMap = bytemap.NewTable[uint32](16)
		sh.byRel[rel] = relMap
	}
	slotIdx, found := relMap.Get(key)
	if !found {
		slotIdx = sh.acquireSlotLocked()
		slot := &sh.slots[slotIdx]
		relMap.Put(key, slotIdx)
		sh.active.Add(1)
		gt.activeCount.Add(1)
		m.totalActive.Add(1)
		if strength.IsExclusive() {
			slot.exclusive = lease.id
			slot.exclusiveLease = lease
			slot.exclusiveStr = strength
		} else {
			slot.shared = append(slot.shared, rowLockHolder{owner: lease.id, lease: lease, strength: strength})
		}
		lease.state.Add(1)
		entry.locks = append(entry.locks, makeOwnerLockRef(rel, key))
		return
	}
	slot := &sh.slots[slotIdx]
	if strength.IsExclusive() {
		if slot.exclusive == lease.id {
			if strength > slot.exclusiveStr {
				slot.exclusiveStr = strength
			}
			return
		}
		hadShared := slot.removeShared(lease.id)
		slot.exclusive = lease.id
		slot.exclusiveLease = lease
		slot.exclusiveStr = strength
		if !hadShared {
			lease.state.Add(1)
			entry.locks = append(entry.locks, makeOwnerLockRef(rel, key))
		}
		return
	}
	// Shared acquisition.
	if slot.exclusive == lease.id {
		return
	}
	if idx := slot.sharedIndex(lease.id); idx >= 0 {
		if strength > slot.shared[idx].strength {
			slot.shared[idx].strength = strength
		}
		return
	}
	slot.shared = append(slot.shared, rowLockHolder{owner: lease.id, lease: lease, strength: strength})
	lease.state.Add(1)
	entry.locks = append(entry.locks, makeOwnerLockRef(rel, key))
}
