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

// memoryDecisionEntry is pointer-free so Go stores map[uint64]memoryDecisionEntry
// buckets on noscan spans (zero GC mark scanning across retained decisions).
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
	records       map[uint64]memoryDecisionEntry
	overflow      map[uint64][]byte // nil unless a record exceeds memoryDecisionInlineCap
	unresolved    map[uint64]struct{}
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
	for i := range s.shards {
		s.shards[i].records = make(map[uint64]memoryDecisionEntry)
		s.shards[i].unresolved = make(map[uint64]struct{})
	}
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
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		shardPruned := 0
		for id, entry := range sh.records {
			if entry.resolved && entry.commitTS.LessEq(safeTS) {
				delete(sh.records, id)
				if sh.overflow != nil {
					delete(sh.overflow, id)
				}
				shardPruned++
			}
		}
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
	existing, exists := sh.records[rec.TxnID]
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
	sh.records[rec.TxnID] = entry
	if bigRaw != nil {
		if sh.overflow == nil {
			sh.overflow = make(map[uint64][]byte)
		}
		sh.overflow[rec.TxnID] = bigRaw
	} else if sh.overflow != nil {
		delete(sh.overflow, rec.TxnID)
	}
	sh.unresolved[rec.TxnID] = struct{}{}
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
	entry, ok := sh.records[txnID]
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
		rec, err = DecodeDecisionRecord(sh.overflow[txnID])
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
	entry, ok := sh.records[txnID]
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
	sh.records[txnID] = entry
	delete(sh.unresolved, txnID)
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
		if entry, ok := sh.records[victim]; ok && entry.resolved {
			delete(sh.records, victim)
			if sh.overflow != nil {
				delete(sh.overflow, victim)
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
		if entry, ok := sh.records[id]; ok && entry.resolved {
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
		if len(sh.records) > 0 {
			out = slices.Grow(out, len(sh.records))
			for id, entry := range sh.records {
				var (
					rec DecisionRecord
					err error
				)
				if entry.rawLen > 0 {
					rec, err = decodeDecisionRecordNoCRC(entry.inline[:entry.rawLen], nil)
				} else {
					rec, err = DecodeDecisionRecord(sh.overflow[id])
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
		if len(sh.unresolved) > 0 {
			out = slices.Grow(out, len(sh.unresolved))
			for id := range sh.unresolved {
				if entry, ok := sh.records[id]; ok && !entry.resolved {
					var (
						rec DecisionRecord
						err error
					)
					if entry.rawLen > 0 {
						rec, err = decodeDecisionRecordNoCRC(entry.inline[:entry.rawLen], nil)
					} else {
						rec, err = DecodeDecisionRecord(sh.overflow[id])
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
