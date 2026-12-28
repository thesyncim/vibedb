package distributedtxn

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"

	"golang.org/x/sys/cpu"

	"github.com/thesyncim/vibedb/internal/hlc"
)

const (
	decisionShardCount      = 16
	decisionShardMask       = decisionShardCount - 1
	memoryDecisionInlineCap = 64
)

func u64Hash(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func u64NextPow2(n int) int {
	size := 16
	for size < n {
		size <<= 1
	}
	return size
}

type u64Slot[V any] struct {
	key  uint64
	val  V
	used bool
}

// u64Table is a flat, open-addressed hash table keyed by uint64 with Knuth
// Algorithm R backward-shift deletion (zero tombstones, single-probe locality).
// For pointer-free V, the backing slice resides entirely on noscan spans.
type u64Table[V any] struct {
	slots []u64Slot[V]
	n     int
}

func (t *u64Table[V]) len() int { return t.n }

func (t *u64Table[V]) initCap(capHint int) {
	if capHint <= 0 {
		return
	}
	t.slots = make([]u64Slot[V], u64NextPow2(capHint*2))
	t.n = 0
}

func (t *u64Table[V]) reset() {
	if len(t.slots) > 0 {
		clear(t.slots)
	}
	t.n = 0
}

func (t *u64Table[V]) clone() u64Table[V] {
	if t.n == 0 {
		return u64Table[V]{}
	}
	return u64Table[V]{
		slots: slices.Clone(t.slots),
		n:     t.n,
	}
}

func (t *u64Table[V]) grow(newCap int) {
	old := t.slots
	t.slots = make([]u64Slot[V], newCap)
	mask := uint64(newCap - 1)
	for i := range old {
		if !old[i].used {
			continue
		}
		pos := u64Hash(old[i].key) & mask
		for t.slots[pos].used {
			pos = (pos + 1) & mask
		}
		t.slots[pos] = old[i]
	}
}

func (t *u64Table[V]) get(key uint64) (V, bool) {
	if len(t.slots) == 0 {
		var zero V
		return zero, false
	}
	mask := uint64(len(t.slots) - 1)
	pos := u64Hash(key) & mask
	for {
		s := &t.slots[pos]
		if !s.used {
			var zero V
			return zero, false
		}
		if s.key == key {
			return s.val, true
		}
		pos = (pos + 1) & mask
	}
}

func (t *u64Table[V]) getOrZero(key uint64) V {
	v, _ := t.get(key)
	return v
}

func (t *u64Table[V]) has(key uint64) bool {
	_, ok := t.get(key)
	return ok
}

func (t *u64Table[V]) set(key uint64, val V) {
	if len(t.slots) == 0 {
		t.slots = make([]u64Slot[V], 16)
	} else if (t.n+1)*2 > len(t.slots) {
		t.grow(len(t.slots) * 2)
	}
	mask := uint64(len(t.slots) - 1)
	pos := u64Hash(key) & mask
	for {
		s := &t.slots[pos]
		if !s.used {
			s.key = key
			s.val = val
			s.used = true
			t.n++
			return
		}
		if s.key == key {
			s.val = val
			return
		}
		pos = (pos + 1) & mask
	}
}

func (t *u64Table[V]) delete(key uint64) bool {
	if t.n == 0 || len(t.slots) == 0 {
		return false
	}
	mask := uint64(len(t.slots) - 1)
	pos := u64Hash(key) & mask
	for {
		s := &t.slots[pos]
		if !s.used {
			return false
		}
		if s.key == key {
			break
		}
		pos = (pos + 1) & mask
	}
	t.n--
	i := pos
	j := i
	for {
		j = (j + 1) & mask
		if !t.slots[j].used {
			break
		}
		k := u64Hash(t.slots[j].key) & mask
		if i <= j {
			if i < k && k <= j {
				continue
			}
		} else {
			if i < k || k <= j {
				continue
			}
		}
		t.slots[i] = t.slots[j]
		i = j
	}
	var zero u64Slot[V]
	t.slots[i] = zero
	if t.n > 0 && len(t.slots) > 64 && t.n*8 < len(t.slots) {
		t.grow(max(u64NextPow2(t.n*2), 64))
	}
	return true
}

type decisionKV struct {
	key   uint64
	entry memoryDecisionEntry
}

// decisionTable stores decision entries packed in a contiguous noscan slice
// indexed by a compact uint32 open-addressed hash table (0 = empty, idx+1 =
// live entry index). Both backing slices are pointer-free (noscan spans),
// using half the memory of direct slot storage while keeping O(1) lookup,
// insert, and swap-remove delete with zero tombstones.
type decisionTable struct {
	entries []decisionKV
	slots   []uint32
}

func (t *decisionTable) len() int { return len(t.entries) }

func (t *decisionTable) growSlots(newCap int) {
	slots := make([]uint32, newCap)
	mask := uint64(newCap - 1)
	for i := range t.entries {
		pos := u64Hash(t.entries[i].key) & mask
		for slots[pos] != 0 {
			pos = (pos + 1) & mask
		}
		slots[pos] = uint32(i + 1)
	}
	t.slots = slots
}

func (t *decisionTable) get(key uint64) (memoryDecisionEntry, bool) {
	if len(t.slots) == 0 {
		return memoryDecisionEntry{}, false
	}
	mask := uint64(len(t.slots) - 1)
	pos := u64Hash(key) & mask
	for {
		slot := t.slots[pos]
		if slot == 0 {
			return memoryDecisionEntry{}, false
		}
		kv := &t.entries[slot-1]
		if kv.key == key {
			return kv.entry, true
		}
		pos = (pos + 1) & mask
	}
}

func (t *decisionTable) set(key uint64, entry memoryDecisionEntry) {
	if len(t.slots) > 0 {
		mask := uint64(len(t.slots) - 1)
		pos := u64Hash(key) & mask
		for {
			slot := t.slots[pos]
			if slot == 0 {
				break
			}
			kv := &t.entries[slot-1]
			if kv.key == key {
				kv.entry = entry
				return
			}
			pos = (pos + 1) & mask
		}
	}
	idx := len(t.entries)
	t.entries = append(t.entries, decisionKV{key: key, entry: entry})
	if len(t.slots) == 0 {
		t.growSlots(32)
		return
	}
	if len(t.entries)*4 > len(t.slots)*3 {
		t.growSlots(len(t.slots) * 2)
		return
	}
	mask := uint64(len(t.slots) - 1)
	pos := u64Hash(key) & mask
	for t.slots[pos] != 0 {
		pos = (pos + 1) & mask
	}
	t.slots[pos] = uint32(idx + 1)
}

func (t *decisionTable) removeSlot(pos uint64) {
	mask := uint64(len(t.slots) - 1)
	i := pos
	j := i
	for {
		j = (j + 1) & mask
		slot := t.slots[j]
		if slot == 0 {
			break
		}
		k := u64Hash(t.entries[slot-1].key) & mask
		if i <= j {
			if i < k && k <= j {
				continue
			}
		} else {
			if i < k || k <= j {
				continue
			}
		}
		t.slots[i] = slot
		i = j
	}
	t.slots[i] = 0
}

func (t *decisionTable) delete(key uint64) bool {
	if len(t.entries) == 0 || len(t.slots) == 0 {
		return false
	}
	mask := uint64(len(t.slots) - 1)
	pos := u64Hash(key) & mask
	var idx int
	for {
		slot := t.slots[pos]
		if slot == 0 {
			return false
		}
		if t.entries[slot-1].key == key {
			idx = int(slot - 1)
			break
		}
		pos = (pos + 1) & mask
	}
	last := len(t.entries) - 1
	// Remove deleted entry's slot via Algorithm R first (before swapping entries).
	t.removeSlot(pos)
	if idx != last {
		moved := t.entries[last]
		t.entries[idx] = moved
		// Update the single hash slot pointing to last -> idx.
		mpos := u64Hash(moved.key) & mask
		for {
			if t.slots[mpos] == uint32(last+1) {
				t.slots[mpos] = uint32(idx + 1)
				break
			}
			mpos = (mpos + 1) & mask
		}
	}
	t.entries[last] = decisionKV{}
	t.entries = t.entries[:last]
	return true
}

// memoryDecisionEntry is pointer-free so Go stores decisionTable entries
// on noscan spans (zero GC mark scanning across retained decisions).
// Records larger than memoryDecisionInlineCap store their bytes in shard.overflow.
type memoryDecisionEntry struct {
	inline   [memoryDecisionInlineCap]byte
	rawLen   uint8
	status   TxnDecisionStatus
	resolved bool
	commitTS hlc.Timestamp
}

type decisionShard struct {
	mu            sync.RWMutex
	records       decisionTable
	overflow      u64Table[[]byte] // empty unless a record exceeds memoryDecisionInlineCap
	unresolved    u64Table[struct{}]
	resolvedOrder []uint64
	resolvedHead  int
	maxTxnID      uint64
	_             cpu.CacheLinePad
}

// MemoryDecisionStore is a thread-safe, sharded in-memory DecisionStore backed
// by the compact binary DecisionRecord codec to enforce strict durable
// invariants while keeping resolved-decision memory strictly bounded and
// pointer-free for GC efficiency.
type MemoryDecisionStore struct {
	// 64-bit atomics first for 32-bit alignment safety.
	totalRecords  atomic.Int64
	totalResolved atomic.Int64
	maxResolved   atomic.Int64
	_             cpu.CacheLinePad

	shards [decisionShardCount]decisionShard
}

// NewMemoryDecisionStore constructs a new MemoryDecisionStore with bounded
// resolved-decision retention (DefaultMaxResolvedDecisions).
func NewMemoryDecisionStore() *MemoryDecisionStore {
	s := &MemoryDecisionStore{}
	s.maxResolved.Store(DefaultMaxResolvedDecisions)
	return s
}

func (s *MemoryDecisionStore) shard(txnID uint64) *decisionShard {
	return &s.shards[txnID&decisionShardMask]
}

// SetMaxResolved configures the maximum number of resolved historical decisions
// retained in memory (<= 0 disables eviction). Unresolved decisions are never evicted.
func (s *MemoryDecisionStore) SetMaxResolved(limit int) {
	s.maxResolved.Store(int64(limit))
	if limit > 0 && s.totalResolved.Load() > int64(limit) {
		s.evictGlobal(int64(limit), 0)
	}
}

// Len returns the number of decision records currently retained in memory.
func (s *MemoryDecisionStore) Len() int {
	n := s.totalRecords.Load()
	if n < 0 {
		return 0
	}
	return int(n)
}

// PruneResolvedBefore removes resolved decisions whose CommitTS is at or before
// safeTS and returns the number of pruned records. Unresolved decisions are untouched.
func (s *MemoryDecisionStore) PruneResolvedBefore(safeTS hlc.Timestamp) int {
	pruned := 0
	var victims []uint64
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		victims = victims[:0]
		for j := range sh.records.entries {
			kv := &sh.records.entries[j]
			if kv.entry.resolved && kv.entry.commitTS.LessEq(safeTS) {
				victims = append(victims, kv.key)
			}
		}
		for _, id := range victims {
			sh.records.delete(id)
			if sh.overflow.len() > 0 {
				sh.overflow.delete(id)
			}
		}
		shardPruned := len(victims)
		if shardPruned > 0 {
			sh.compactResolvedOrderLocked()
			s.totalRecords.Add(-int64(shardPruned))
			s.totalResolved.Add(-int64(shardPruned))
			pruned += shardPruned
		}
		sh.mu.Unlock()
	}
	return pruned
}

// PutDecision durably records or transitions a transaction decision record.
func (s *MemoryDecisionStore) PutDecision(ctx context.Context, rec DecisionRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if rec.TxnID == 0 || !rec.Status.valid() {
		return ErrInvalidState
	}

	var entry memoryDecisionEntry
	entry.status = rec.Status
	entry.commitTS = rec.CommitTS
	var bigRaw []byte
	if n, err := encodeDecisionInto(entry.inline[:], rec); err == nil {
		entry.rawLen = uint8(n)
	} else if !errors.Is(err, ErrTooLarge) {
		return err
	} else {
		encoded, err := AppendDecisionRecord(nil, rec)
		if err != nil {
			return err
		}
		bigRaw = encoded
	}

	sh := s.shard(rec.TxnID)
	sh.mu.Lock()
	existing, exists := sh.records.get(rec.TxnID)
	if exists {
		if !existing.status.CanTransitionTo(rec.Status) {
			sh.mu.Unlock()
			return ErrDecisionConflict
		}
		if existing.status == rec.Status {
			sh.mu.Unlock()
			// Idempotent retry on identical state.
			return nil
		}
	}
	sh.records.set(rec.TxnID, entry)
	if bigRaw != nil {
		sh.overflow.set(rec.TxnID, bigRaw)
	} else if sh.overflow.len() > 0 {
		sh.overflow.delete(rec.TxnID)
	}
	sh.unresolved.set(rec.TxnID, struct{}{})
	if rec.TxnID > sh.maxTxnID {
		sh.maxTxnID = rec.TxnID
	}
	sh.mu.Unlock()
	if !exists {
		s.totalRecords.Add(1)
	}
	if exists && existing.resolved {
		s.totalResolved.Add(-1)
	}
	return nil
}

// GetDecision retrieves the durable decision record for txnID.
func (s *MemoryDecisionStore) GetDecision(ctx context.Context, txnID uint64) (DecisionRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return DecisionRecord{}, false, err
	}
	sh := s.shard(txnID)
	sh.mu.RLock()
	entry, ok := sh.records.get(txnID)
	if !ok {
		sh.mu.RUnlock()
		return DecisionRecord{}, false, nil
	}
	var (
		rec DecisionRecord
		err error
	)
	if entry.rawLen > 0 {
		rec, err = decodeDecisionRecordNoCRC(entry.inline[:entry.rawLen], nil)
	} else {
		rec, err = DecodeDecisionRecord(sh.overflow.getOrZero(txnID))
	}
	sh.mu.RUnlock()
	if err != nil {
		return DecisionRecord{}, false, err
	}
	return rec, true, nil
}

// MarkDecisionResolved marks a terminal decision as resolved so recovery
// passes skip it and bounded retention may eventually reclaim it.
func (s *MemoryDecisionStore) MarkDecisionResolved(ctx context.Context, txnID uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if txnID == 0 {
		return ErrInvalidState
	}
	sh := s.shard(txnID)
	sh.mu.Lock()
	entry, ok := sh.records.get(txnID)
	if !ok {
		sh.mu.Unlock()
		return ErrJournalNotFound
	}
	if entry.resolved {
		sh.mu.Unlock()
		return nil
	}
	if entry.status != TxnDecisionCommitted && entry.status != TxnDecisionAborted {
		sh.mu.Unlock()
		return ErrInvalidState
	}
	entry.resolved = true
	sh.records.set(txnID, entry)
	sh.unresolved.delete(txnID)
	sh.resolvedOrder = append(sh.resolvedOrder, txnID)
	limit := s.maxResolved.Load()
	total := s.totalResolved.Add(1)
	var evictedLocal int64
	if limit > 0 && total > limit {
		evictedLocal = sh.evictOneBatchLocked(total - limit)
		if evictedLocal > 0 {
			s.totalResolved.Add(-evictedLocal)
			s.totalRecords.Add(-evictedLocal)
			total -= evictedLocal
		}
	}
	sh.mu.Unlock()
	if limit > 0 && total > limit {
		s.evictGlobal(limit, int(txnID&decisionShardMask)+1)
	}
	return nil
}

func (sh *decisionShard) evictOneBatchLocked(need int64) int64 {
	var evicted int64
	for evicted < need && sh.resolvedHead < len(sh.resolvedOrder) {
		victim := sh.resolvedOrder[sh.resolvedHead]
		sh.resolvedOrder[sh.resolvedHead] = 0
		sh.resolvedHead++
		if entry, ok := sh.records.get(victim); ok && entry.resolved {
			sh.records.delete(victim)
			if sh.overflow.len() > 0 {
				sh.overflow.delete(victim)
			}
			evicted++
		}
	}
	if sh.resolvedHead > 0 && sh.resolvedHead*2 >= len(sh.resolvedOrder) {
		remaining := copy(sh.resolvedOrder, sh.resolvedOrder[sh.resolvedHead:])
		clear(sh.resolvedOrder[remaining:])
		sh.resolvedOrder = sh.resolvedOrder[:remaining]
		sh.resolvedHead = 0
	}
	return evicted
}

func (s *MemoryDecisionStore) evictGlobal(limit int64, start int) {
	for pass := 0; pass < decisionShardCount; pass++ {
		total := s.totalResolved.Load()
		if total <= limit {
			return
		}
		// Evict fairly across shards (one per shard per round when many remain,
		// or the full remainder on the last shard).
		sh := &s.shards[(start+pass)&decisionShardMask]
		sh.mu.Lock()
		excess := s.totalResolved.Load() - limit
		if excess > 0 {
			take := excess
			if perShard := (excess + decisionShardCount - 1) / decisionShardCount; perShard < take {
				take = perShard
			}
			if evicted := sh.evictOneBatchLocked(take); evicted > 0 {
				s.totalResolved.Add(-evicted)
				s.totalRecords.Add(-evicted)
			}
		}
		sh.mu.Unlock()
	}
	// Final sweep if one shard held the bulk of resolved entries.
	for i := range s.shards {
		excess := s.totalResolved.Load() - limit
		if excess <= 0 {
			return
		}
		sh := &s.shards[i]
		sh.mu.Lock()
		if excess = s.totalResolved.Load() - limit; excess > 0 {
			if evicted := sh.evictOneBatchLocked(excess); evicted > 0 {
				s.totalResolved.Add(-evicted)
				s.totalRecords.Add(-evicted)
			}
		}
		sh.mu.Unlock()
	}
}

func (sh *decisionShard) compactResolvedOrderLocked() {
	write := 0
	for i := sh.resolvedHead; i < len(sh.resolvedOrder); i++ {
		id := sh.resolvedOrder[i]
		if entry, ok := sh.records.get(id); ok && entry.resolved {
			sh.resolvedOrder[write] = id
			write++
		}
	}
	clear(sh.resolvedOrder[write:])
	sh.resolvedOrder = sh.resolvedOrder[:write]
	sh.resolvedHead = 0
}

// ListDecisions returns all stored decision records sorted by TxnID ascending.
func (s *MemoryDecisionStore) ListDecisions(ctx context.Context) ([]DecisionRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []DecisionRecord
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.RLock()
		if sh.records.len() > 0 {
			out = slices.Grow(out, sh.records.len())
			for j := range sh.records.entries {
				kv := &sh.records.entries[j]
				id, entry := kv.key, kv.entry
				var (
					rec DecisionRecord
					err error
				)
				if entry.rawLen > 0 {
					rec, err = decodeDecisionRecordNoCRC(entry.inline[:entry.rawLen], nil)
				} else {
					rec, err = DecodeDecisionRecord(sh.overflow.getOrZero(id))
				}
				if err != nil {
					sh.mu.RUnlock()
					return nil, err
				}
				out = append(out, rec)
			}
		}
		sh.mu.RUnlock()
	}
	slices.SortFunc(out, compareDecisions)
	return out, nil
}

// ListUnresolvedDecisions returns only unresolved decision records sorted by
// TxnID ascending in O(unresolved) time.
func (s *MemoryDecisionStore) ListUnresolvedDecisions(ctx context.Context) ([]DecisionRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []DecisionRecord
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.RLock()
		if sh.unresolved.len() > 0 {
			out = slices.Grow(out, sh.unresolved.len())
			for j := range sh.unresolved.slots {
				if !sh.unresolved.slots[j].used {
					continue
				}
				id := sh.unresolved.slots[j].key
				if entry, ok := sh.records.get(id); ok && !entry.resolved {
					var (
						rec DecisionRecord
						err error
					)
					if entry.rawLen > 0 {
						rec, err = decodeDecisionRecordNoCRC(entry.inline[:entry.rawLen], nil)
					} else {
						rec, err = DecodeDecisionRecord(sh.overflow.getOrZero(id))
					}
					if err != nil {
						sh.mu.RUnlock()
						return nil, err
					}
					out = append(out, rec)
				}
			}
		}
		sh.mu.RUnlock()
	}
	if len(out) == 0 {
		return nil, nil
	}
	slices.SortFunc(out, compareDecisions)
	return out, nil
}

// MaxDecisionTxnID returns the highest TxnID recorded in the store in O(shards).
func (s *MemoryDecisionStore) MaxDecisionTxnID() uint64 {
	var maxID uint64
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.RLock()
		if sh.maxTxnID > maxID {
			maxID = sh.maxTxnID
		}
		sh.mu.RUnlock()
	}
	return maxID
}

var (
	_ DecisionStore           = (*MemoryDecisionStore)(nil)
	_ DecisionEnumerator      = (*MemoryDecisionStore)(nil)
	_ DecisionResolutionStore = (*MemoryDecisionStore)(nil)
)
