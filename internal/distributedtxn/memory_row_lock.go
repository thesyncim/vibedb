package distributedtxn

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/cpu"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/hlc"
)

var _ ParticipantRowLocker = (*MemoryParticipantStore)(nil)

type memRowLockHolder struct {
	txnID    uint64
	ownerTS  hlc.Timestamp
	strength RowLockStrength
	expires  time.Time
}

type memRowLockSlot struct {
	holders   []memRowLockHolder
	holderBuf [1]memRowLockHolder
	waiters   []chan struct{}
}

const (
	memRowLockShardCount = 16
	memRowLockShardMask  = memRowLockShardCount - 1
)

func hashLockKeyBytes(k []byte) int {
	var h uint32 = 2166136261
	for _, b := range k {
		h ^= uint32(b)
		h *= 16777619
	}
	return int(h & memRowLockShardMask)
}

const (
	memRowLockPoolMax   = 128
	memRowLockKeyCapMax = 16
)

type memRowLockShard struct {
	mu          sync.Mutex
	slots       *bytemap.Table[*memRowLockSlot]
	ownerKeys   map[uint64]*bytemap.OrderedSlab // pointer-free key slabs per txn
	slotPool    []*memRowLockSlot
	slabPool    []*bytemap.OrderedSlab
	scratchSlab *bytemap.OrderedSlab
	_           cpu.CacheLinePad
}

func (sh *memRowLockShard) acquireSlotLocked() *memRowLockSlot {
	n := len(sh.slotPool)
	if n > 0 {
		slot := sh.slotPool[n-1]
		sh.slotPool[n-1] = nil
		sh.slotPool = sh.slotPool[:n-1]
		slot.holders = slot.holderBuf[:0]
		return slot
	}
	slot := new(memRowLockSlot)
	slot.holders = slot.holderBuf[:0]
	return slot
}

func (sh *memRowLockShard) releaseSlotLocked(key []byte, slot *memRowLockSlot, active *atomic.Int64) {
	sh.slots.Delete(key)
	active.Add(-1)
	if len(sh.slotPool) < memRowLockPoolMax && cap(slot.holders) <= 1 && cap(slot.waiters) == 0 {
		slot.holderBuf[0] = memRowLockHolder{}
		slot.holders = nil
		slot.waiters = nil
		sh.slotPool = append(sh.slotPool, slot)
	}
}

func (sh *memRowLockShard) releaseSlabLocked(slab *bytemap.OrderedSlab) {
	if slab == nil {
		return
	}
	if len(sh.slabPool) < memRowLockPoolMax && slab.Len() <= memRowLockKeyCapMax && slab.Bytes() <= 1024 {
		slab.Reset()
		sh.slabPool = append(sh.slabPool, slab)
	}
}

func (sh *memRowLockShard) appendOwnerKeyLocked(txnID uint64, key []byte) {
	slab := sh.ownerKeys[txnID]
	if slab == nil {
		if n := len(sh.slabPool); n > 0 {
			slab = sh.slabPool[n-1]
			sh.slabPool[n-1] = nil
			sh.slabPool = sh.slabPool[:n-1]
			slab.Reset()
		} else {
			slab = bytemap.NewOrderedSlab(2, max(len(key), 32))
		}
		sh.ownerKeys[txnID] = slab
	}
	slab.Append(key)
}

type memRowLockTable struct {
	active atomic.Int64
	_      cpu.CacheLinePad
	shards [memRowLockShardCount]memRowLockShard

	// waitMu guards wait-for edges for deadlock detection (rare contended path).
	// Lock order: ascending shard.mu, then waitMu.
	waitMu    sync.Mutex
	waitingOn map[uint64][]uint64
}

func newMemRowLockTable() *memRowLockTable {
	t := &memRowLockTable{
		waitingOn: make(map[uint64][]uint64),
	}
	for i := range t.shards {
		t.shards[i].slots = bytemap.NewTable[*memRowLockSlot](0)
		t.shards[i].ownerKeys = make(map[uint64]*bytemap.OrderedSlab)
	}
	return t
}

func memOwnerOlder(tsA hlc.Timestamp, idA uint64, tsB hlc.Timestamp, idB uint64) bool {
	if tsA != tsB {
		return tsA.Less(tsB)
	}
	return idA < idB
}

func (sh *memRowLockShard) removeOwnerKeyLocked(txnID uint64, key []byte) {
	slab := sh.ownerKeys[txnID]
	if slab == nil {
		return
	}
	n := slab.Len()
	if n == 0 {
		delete(sh.ownerKeys, txnID)
		sh.releaseSlabLocked(slab)
		return
	}
	if n == 1 {
		if bytes.Equal(slab.Get(0), key) {
			delete(sh.ownerKeys, txnID)
			sh.releaseSlabLocked(slab)
		}
		return
	}
	hit := -1
	for i := range n {
		if bytes.Equal(slab.Get(i), key) {
			hit = i
			break
		}
	}
	if hit < 0 {
		return
	}
	dst := sh.scratchSlab
	if dst == nil {
		dst = bytemap.NewOrderedSlab(n-1, slab.Bytes())
	} else {
		dst.Reset()
	}
	for i := range n {
		if i != hit {
			dst.Append(slab.Get(i))
		}
	}
	sh.ownerKeys[txnID] = dst
	slab.Reset()
	sh.scratchSlab = slab
}

func (sh *memRowLockShard) addOwnerKeyLocked(txnID uint64, key []byte) {
	slab := sh.ownerKeys[txnID]
	if slab != nil {
		for i := range slab.Len() {
			if bytes.Equal(slab.Get(i), key) {
				return
			}
		}
	}
	sh.appendOwnerKeyLocked(txnID, key)
}

// liveSlotLocked removes expired holders and returns the slot only if it
// still belongs to key. A released slot may already be in the shard pool.
func (t *memRowLockTable) liveSlotLocked(sh *memRowLockShard, key []byte, now time.Time) *memRowLockSlot {
	slot, _ := sh.slots.Get(key)
	if slot == nil {
		return nil
	}
	n := 0
	removed := false
	for _, h := range slot.holders {
		if !h.expires.IsZero() && !now.Before(h.expires) {
			sh.removeOwnerKeyLocked(h.txnID, key)
			removed = true
			continue
		}
		slot.holders[n] = h
		n++
	}
	slot.holders = slot.holders[:n]
	if removed {
		t.wakeSlotWaitersLocked(slot)
	}
	if len(slot.holders) == 0 && len(slot.waiters) == 0 {
		sh.releaseSlotLocked(key, slot, &t.active)
		return nil
	}
	return slot
}

func (t *memRowLockTable) wakeSlotWaitersLocked(slot *memRowLockSlot) {
	for _, w := range slot.waiters {
		select {
		case w <- struct{}{}:
		default:
		}
	}
}

func (slot *memRowLockSlot) conflictsWith(txnID uint64, strength RowLockStrength) bool {
	if slot == nil || len(slot.holders) == 0 {
		return false
	}
	for _, h := range slot.holders {
		if h.txnID != txnID && h.strength.ConflictsWith(strength) {
			return true
		}
	}
	return false
}

func (t *memRowLockTable) wouldCycleWaitLocked(waiter uint64, blocker uint64) bool {
	if waiter == blocker {
		return true
	}
	var visitedBuf [16]uint64
	visitedLen := 0
	var visitedMap map[uint64]struct{}
	var stackBuf [16]uint64
	stack := stackBuf[:1]
	stack[0] = blocker
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if cur == waiter {
			return true
		}
		if visitedMap != nil {
			if _, seen := visitedMap[cur]; seen {
				continue
			}
			visitedMap[cur] = struct{}{}
		} else {
			seen := false
			for i := range visitedLen {
				if visitedBuf[i] == cur {
					seen = true
					break
				}
			}
			if seen {
				continue
			}
			if visitedLen < len(visitedBuf) {
				visitedBuf[visitedLen] = cur
				visitedLen++
			} else {
				visitedMap = make(map[uint64]struct{}, 32)
				for i := range visitedLen {
					visitedMap[visitedBuf[i]] = struct{}{}
				}
				visitedMap[cur] = struct{}{}
			}
		}
		for _, next := range t.waitingOn[cur] {
			stack = append(stack, next)
		}
	}
	return false
}

func (t *memRowLockTable) grantKeyLocked(sh *memRowLockShard, key []byte, txnID uint64, ownerTS hlc.Timestamp, strength RowLockStrength, expires time.Time) {
	slot, _ := sh.slots.Get(key)
	if slot == nil {
		slot = sh.acquireSlotLocked()
		sh.slots.Put(key, slot)
		t.active.Add(1)
	}
	for i := range slot.holders {
		if slot.holders[i].txnID == txnID {
			if strength > slot.holders[i].strength {
				slot.holders[i].strength = strength
			}
			slot.holders[i].expires = expires
			return
		}
	}
	slot.holders = append(slot.holders, memRowLockHolder{
		txnID:    txnID,
		ownerTS:  ownerTS,
		strength: strength,
		expires:  expires,
	})
	sh.addOwnerKeyLocked(txnID, key)
}

func (t *memRowLockTable) txnHasAnyLock(txnID uint64) bool {
	for i := range t.shards {
		sh := &t.shards[i]
		sh.mu.Lock()
		slab := sh.ownerKeys[txnID]
		has := slab != nil && slab.Len() > 0
		sh.mu.Unlock()
		if has {
			return true
		}
	}
	return false
}

func (t *memRowLockTable) lockShards(mask uint16) {
	for i := range memRowLockShardCount {
		if mask&(1<<uint(i)) != 0 {
			t.shards[i].mu.Lock()
		}
	}
}

func (t *memRowLockTable) unlockShards(mask uint16) {
	for i := memRowLockShardCount - 1; i >= 0; i-- {
		if mask&(1<<uint(i)) != 0 {
			t.shards[i].mu.Unlock()
		}
	}
}

func (s *MemoryParticipantStore) getOrCreateLockTable(g *memoryGroupStore) *memRowLockTable {
	if lt := g.locks.Load(); lt != nil {
		return lt
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if lt := g.locks.Load(); lt != nil {
		return lt
	}
	lt := newMemRowLockTable()
	g.locks.Store(lt)
	return lt
}

func (s *MemoryParticipantStore) getLockTable(g *memoryGroupStore) *memRowLockTable {
	return g.locks.Load()
}

// ReleaseRowLocks implements ParticipantRowLocker on MemoryParticipantStore.
func (s *MemoryParticipantStore) ReleaseRowLocks(_ context.Context, groupID uint64, txnID uint64, keys [][]byte) error {
	g := s.getGroup(groupID)
	if g == nil {
		return nil
	}
	lt := s.getLockTable(g)
	if lt == nil || lt.active.Load() == 0 {
		return nil
	}
	if len(keys) == 0 {
		lt.releaseAll(txnID)
		return nil
	}
	if len(keys) == 1 {
		sh := &lt.shards[hashLockKeyBytes(keys[0])]
		sh.mu.Lock()
		lt.releaseShardKeyLocked(sh, txnID, keys[0])
		sh.mu.Unlock()
		return nil
	}
	var shardMask uint16
	for _, k := range keys {
		shardMask |= 1 << uint(hashLockKeyBytes(k))
	}
	lt.lockShards(shardMask)
	for _, k := range keys {
		sh := &lt.shards[hashLockKeyBytes(k)]
		lt.releaseShardKeyLocked(sh, txnID, k)
	}
	lt.unlockShards(shardMask)
	return nil
}

func (t *memRowLockTable) releaseShardKeyLocked(sh *memRowLockShard, txnID uint64, k []byte) {
	t.removeHolderLocked(sh, txnID, k)
	sh.removeOwnerKeyLocked(txnID, k)
}

// removeHolderLocked leaves ownerKeys intact so releaseShardAllLocked can
// visit the slab once and release it as a unit.
func (t *memRowLockTable) removeHolderLocked(sh *memRowLockShard, txnID uint64, k []byte) {
	slot, _ := sh.slots.Get(k)
	if slot != nil {
		n := 0
		for _, h := range slot.holders {
			if h.txnID == txnID {
				continue
			}
			slot.holders[n] = h
			n++
		}
		slot.holders = slot.holders[:n]
		t.wakeSlotWaitersLocked(slot)
		if len(slot.holders) == 0 && len(slot.waiters) == 0 {
			sh.releaseSlotLocked(k, slot, &t.active)
		}
	}
}

func (t *memRowLockTable) releaseAll(txnID uint64) {
	for i := range t.shards {
		sh := &t.shards[i]
		sh.mu.Lock()
		t.releaseShardAllLocked(sh, txnID)
		sh.mu.Unlock()
	}
}

func (t *memRowLockTable) releaseShardAllLocked(sh *memRowLockShard, txnID uint64) {
	slab := sh.ownerKeys[txnID]
	if slab == nil || slab.Len() == 0 {
		return
	}
	for i := range slab.Len() {
		t.removeHolderLocked(sh, txnID, slab.Get(i))
	}
	delete(sh.ownerKeys, txnID)
	sh.releaseSlabLocked(slab)
}

// RenewRowLocks implements ParticipantRowLocker on MemoryParticipantStore.
func (s *MemoryParticipantStore) RenewRowLocks(_ context.Context, groupID uint64, txnID uint64, leaseTTL time.Duration) (bool, error) {
	g := s.getGroup(groupID)
	if g == nil {
		return false, nil
	}
	lt := s.getLockTable(g)
	if lt == nil {
		return false, nil
	}
	if leaseTTL <= 0 {
		leaseTTL = DefaultRowLockLeaseTTL
	}
	now := time.Now()
	expires := now.Add(leaseTTL)
	active := false
	var keyBuf [64]byte
	for i := range lt.shards {
		sh := &lt.shards[i]
		sh.mu.Lock()
		slab := sh.ownerKeys[txnID]
		if slab == nil || slab.Len() == 0 {
			sh.mu.Unlock()
			continue
		}
		for idx := 0; idx < slab.Len(); {
			raw := slab.Get(idx)
			var k []byte
			if len(raw) <= len(keyBuf) {
				n := copy(keyBuf[:], raw)
				k = keyBuf[:n]
			} else {
				k = bytes.Clone(raw)
			}
			before := slab.Len()
			slot := lt.liveSlotLocked(sh, k, now)
			slab = sh.ownerKeys[txnID]
			if slab == nil {
				break
			}
			if slab.Len() < before {
				continue
			}
			if slot != nil {
				for j := range slot.holders {
					if slot.holders[j].txnID == txnID {
						slot.holders[j].expires = expires
						active = true
					}
				}
			}
			idx++
		}
		sh.mu.Unlock()
	}
	return active, nil
}

// VerifyRowLocks implements ParticipantRowLocker on MemoryParticipantStore.
func (s *MemoryParticipantStore) VerifyRowLocks(_ context.Context, groupID uint64, txnID uint64, keys [][]byte) (RowLockResult, error) {
	g := s.getGroup(groupID)
	if g == nil {
		return RowLockResult{KeyCount: len(keys)}, nil
	}
	lt := s.getLockTable(g)
	if lt == nil {
		return RowLockResult{KeyCount: len(keys)}, nil
	}
	var shardMask uint16
	for _, k := range keys {
		shardMask |= 1 << uint(hashLockKeyBytes(k))
	}
	lt.lockShards(shardMask)
	now := time.Now()
	bitmap := make([]byte, (len(keys)+7)/8)
	count := 0
	ownerActive := false
	for i, k := range keys {
		sh := &lt.shards[hashLockKeyBytes(k)]
		slot := lt.liveSlotLocked(sh, k, now)
		if slot == nil {
			continue
		}
		for _, h := range slot.holders {
			if h.txnID == txnID {
				bitmap[i>>3] |= 1 << (uint(i) & 7)
				count++
				ownerActive = true
				break
			}
		}
	}
	lt.unlockShards(shardMask)
	if !ownerActive {
		ownerActive = lt.txnHasAnyLock(txnID)
	}
	return RowLockResult{
		OwnerActive:   ownerActive,
		Term:          1,
		KeyCount:      len(keys),
		AcquiredCount: count,
		AcquiredMask:  bitmap,
	}, nil
}
