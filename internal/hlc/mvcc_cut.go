package hlc

import (
	"sync"
	"time"
)

// ReadDecision classifies an MVCC version timestamp against a ReadCut's
// uncertainty window [ReadTS, MaxTS].
type ReadDecision uint8

const (
	// ReadVisible means valueTS <= ReadTS: the version is definitively visible
	// at this snapshot cut.
	ReadVisible ReadDecision = iota

	// ReadUncertainRestart means ReadTS < valueTS <= MaxTS: due to bounded clock
	// skew, the write may have happened in real time before the read began.
	// The reader must restart with ReadTS advanced to valueTS (keeping MaxTS fixed).
	ReadUncertainRestart

	// ReadInvisible means valueTS > MaxTS: the version was definitively written
	// after this read cut in real time and must be skipped.
	ReadInvisible
)

// String returns a human-readable name for ReadDecision.
func (d ReadDecision) String() string {
	switch d {
	case ReadVisible:
		return "ReadVisible"
	case ReadUncertainRestart:
		return "ReadUncertainRestart"
	case ReadInvisible:
		return "ReadInvisible"
	default:
		return "ReadDecision(unknown)"
	}
}

// ReadCut represents a global MVCC read cut with an uncertainty window
// spanning [ReadTS, MaxTS], where MaxTS = ReadTS + MaxOffset.
// For closed-timestamp follower reads, MaxTS == ReadTS (zero uncertainty).
type ReadCut struct {
	ReadTS Timestamp
	MaxTS  Timestamp
}

// NewReadCut constructs a ReadCut at readTS with uncertainty window maxOffset.
// If maxOffset <= 0, MaxTS equals ReadTS (no uncertainty window).
func NewReadCut(readTS Timestamp, maxOffset time.Duration) ReadCut {
	if maxOffset <= 0 {
		return ReadCut{ReadTS: readTS, MaxTS: readTS}
	}
	return ReadCut{
		ReadTS: readTS,
		MaxTS:  readTS.Add(int64(maxOffset), 0),
	}
}

// NewClosedReadCut constructs a ReadCut with zero uncertainty window (MaxTS == ReadTS),
// suitable for follower reads at or below a group's closed timestamp.
func NewClosedReadCut(readTS Timestamp) ReadCut {
	return ReadCut{ReadTS: readTS, MaxTS: readTS}
}

// Classify evaluates whether a version written at valueTS is visible, requires
// an uncertainty restart, or is invisible to this ReadCut.
func (rc ReadCut) Classify(valueTS Timestamp) ReadDecision {
	if valueTS.LessEq(rc.ReadTS) {
		return ReadVisible
	}
	if valueTS.LessEq(rc.MaxTS) {
		return ReadUncertainRestart
	}
	return ReadInvisible
}

// Restart returns a new ReadCut after encountering an uncertain value at observedTS.
// When ReadTS < observedTS <= MaxTS, ReadTS advances to observedTS while MaxTS stays
// fixed, strictly shrinking the uncertainty window so restarts terminate in bounded steps.
func (rc ReadCut) Restart(observedTS Timestamp) ReadCut {
	if observedTS.LessEq(rc.ReadTS) {
		return rc
	}
	maxTS := rc.MaxTS
	if maxTS.Less(observedTS) {
		maxTS = observedTS
	}
	return ReadCut{
		ReadTS: observedTS,
		MaxTS:  maxTS,
	}
}

// IsClosed reports whether this ReadCut has an empty uncertainty window (MaxTS <= ReadTS).
func (rc ReadCut) IsClosed() bool {
	return rc.MaxTS.LessEq(rc.ReadTS)
}

const (
	closedTimestampShards = 64
	fibHashMul64          = 0x9e3779b97f4a7c15
)

type closedTimestampShard struct {
	mu     sync.RWMutex
	groups map[uint64]Timestamp
	_      [cacheLinePad]byte
}

// ClosedTimestampTracker is a sharded, cache-line-padded tracker of per-group
// closed-timestamp watermarks. Each group's closed timestamp is guaranteed to
// advance monotonically, enabling lock-minimal multi-group consistent follower reads.
type ClosedTimestampTracker struct {
	shards [closedTimestampShards]closedTimestampShard
}

// NewClosedTimestampTracker constructs a new ClosedTimestampTracker.
func NewClosedTimestampTracker() *ClosedTimestampTracker {
	return &ClosedTimestampTracker{}
}

func closedShardIdx(groupID uint64) uint64 {
	return (groupID * fibHashMul64) >> 58
}

// Advance monotonically advances the closed-timestamp watermark for groupID to closedTS.
// It returns true if the watermark strictly increased, and false if closedTS is not
// strictly greater than the zero Timestamp or does not exceed the group's current closed timestamp.
func (t *ClosedTimestampTracker) Advance(groupID uint64, closedTS Timestamp) bool {
	if closedTS.LessEq(Timestamp{}) {
		return false
	}
	shard := &t.shards[closedShardIdx(groupID)]

	// Fast path: check under RLock to avoid exclusive lock on stale/duplicate updates.
	shard.mu.RLock()
	if shard.groups != nil {
		if cur, ok := shard.groups[groupID]; ok && !cur.Less(closedTS) {
			shard.mu.RUnlock()
			return false
		}
	}
	shard.mu.RUnlock()

	shard.mu.Lock()
	if shard.groups == nil {
		shard.groups = make(map[uint64]Timestamp)
	}
	if cur, ok := shard.groups[groupID]; ok && !cur.Less(closedTS) {
		shard.mu.Unlock()
		return false
	}
	shard.groups[groupID] = closedTS
	shard.mu.Unlock()
	return true
}

// SafeFollowerReadTS returns the current closed timestamp for groupID, or the
// zero Timestamp if no closed timestamp has been recorded for that group.
func (t *ClosedTimestampTracker) SafeFollowerReadTS(groupID uint64) Timestamp {
	shard := &t.shards[closedShardIdx(groupID)]
	shard.mu.RLock()
	var ts Timestamp
	if shard.groups != nil {
		ts = shard.groups[groupID]
	}
	shard.mu.RUnlock()
	return ts
}

// GlobalSafeReadTS returns the minimum closed timestamp across all specified Raft groups,
// yielding a single globally consistent follower-read timestamp safe for every group in groups.
// Returns the zero Timestamp if groups is empty or if any group has not yet closed a timestamp.
func (t *ClosedTimestampTracker) GlobalSafeReadTS(groups []uint64) Timestamp {
	if len(groups) == 0 {
		return Timestamp{}
	}
	var minTS Timestamp
	for i, gid := range groups {
		ts := t.SafeFollowerReadTS(gid)
		if ts.IsEmpty() {
			return Timestamp{}
		}
		if i == 0 || ts.Less(minTS) {
			minTS = ts
		}
	}
	return minTS
}

// GlobalSafeReadCut returns a zero-uncertainty ReadCut at GlobalSafeReadTS(groups).
func (t *ClosedTimestampTracker) GlobalSafeReadCut(groups []uint64) ReadCut {
	return NewClosedReadCut(t.GlobalSafeReadTS(groups))
}

// Remove deletes tracking state for a removed or merged group.
func (t *ClosedTimestampTracker) Remove(groupID uint64) {
	shard := &t.shards[closedShardIdx(groupID)]
	shard.mu.Lock()
	if shard.groups != nil {
		delete(shard.groups, groupID)
	}
	shard.mu.Unlock()
}

// VersionEntry represents a single MVCC version (committed value, tombstone, or write intent).
type VersionEntry[T any] struct {
	TS      Timestamp
	Value   T
	Deleted bool
	Intent  bool
	TxnID   uint64
}

// ReadResult is the outcome of reading a VersionChain at a specific ReadCut.
type ReadResult[T any] struct {
	Decision       ReadDecision
	Entry          VersionEntry[T]
	Found          bool
	IntentConflict bool
}

// VersionChain is a lightweight, descending-timestamp-ordered MVCC version chain
// supporting committed versions, tombstones, write intents, read-uncertainty
// restarts, and closed-timestamp garbage collection.
type VersionChain[T any] struct {
	entries []VersionEntry[T]
}

// Len returns the number of entries currently stored in the chain.
func (vc *VersionChain[T]) Len() int {
	return len(vc.entries)
}

// Put inserts or replaces a committed version at ts.
func (vc *VersionChain[T]) Put(ts Timestamp, value T) {
	vc.upsert(VersionEntry[T]{TS: ts, Value: value})
}

// Delete inserts or replaces a committed tombstone at ts.
func (vc *VersionChain[T]) Delete(ts Timestamp) {
	vc.upsert(VersionEntry[T]{TS: ts, Deleted: true})
}

// PutIntent inserts an uncommitted write intent at ts owned by txnID.
func (vc *VersionChain[T]) PutIntent(ts Timestamp, txnID uint64, value T) {
	vc.upsert(VersionEntry[T]{TS: ts, Value: value, Intent: true, TxnID: txnID})
}

// DeleteIntent inserts an uncommitted delete intent at ts owned by txnID.
func (vc *VersionChain[T]) DeleteIntent(ts Timestamp, txnID uint64) {
	vc.upsert(VersionEntry[T]{TS: ts, Deleted: true, Intent: true, TxnID: txnID})
}

// ResolveIntent commits (commit=true) or aborts (commit=false) the write intent
// matching (ts, txnID). It returns true if a matching intent was found and resolved.
func (vc *VersionChain[T]) ResolveIntent(ts Timestamp, txnID uint64, commit bool) bool {
	for i := range vc.entries {
		if vc.entries[i].TS.Equal(ts) && vc.entries[i].Intent && vc.entries[i].TxnID == txnID {
			resolved := vc.entries[i]
			copy(vc.entries[i:], vc.entries[i+1:])
			var zero VersionEntry[T]
			vc.entries[len(vc.entries)-1] = zero
			vc.entries = vc.entries[:len(vc.entries)-1]
			if commit {
				resolved.Intent = false
				vc.upsert(resolved)
			}
			return true
		}
	}
	return false
}

// Read evaluates MVCC snapshot visibility at cut for readerTxnID (use 0 for read-only
// snapshots without an active transaction ID).
func (vc *VersionChain[T]) Read(cut ReadCut, readerTxnID uint64) ReadResult[T] {
	for _, entry := range vc.entries {
		decision := cut.Classify(entry.TS)
		switch decision {
		case ReadInvisible:
			continue

		case ReadUncertainRestart:
			if entry.Intent && readerTxnID != 0 && entry.TxnID == readerTxnID {
				return ReadResult[T]{
					Decision: ReadVisible,
					Entry:    entry,
					Found:    !entry.Deleted,
				}
			}
			return ReadResult[T]{
				Decision:       ReadUncertainRestart,
				Entry:          entry,
				Found:          false,
				IntentConflict: entry.Intent,
			}

		case ReadVisible:
			if entry.Intent {
				if readerTxnID != 0 && entry.TxnID == readerTxnID {
					return ReadResult[T]{
						Decision: ReadVisible,
						Entry:    entry,
						Found:    !entry.Deleted,
					}
				}
				return ReadResult[T]{
					Decision:       ReadVisible,
					Entry:          entry,
					Found:          false,
					IntentConflict: true,
				}
			}
			return ReadResult[T]{
				Decision: ReadVisible,
				Entry:    entry,
				Found:    !entry.Deleted,
			}
		}
	}
	return ReadResult[T]{Decision: ReadVisible, Found: false}
}

// GC prunes committed versions shadowed by a newer committed version at or before safeTS.
// Uncommitted intents and versions strictly newer than safeTS are always preserved.
// Returns the number of pruned entries.
func (vc *VersionChain[T]) GC(safeTS Timestamp) int {
	if len(vc.entries) == 0 {
		return 0
	}
	kept := vc.entries[:0]
	seenCommittedAtOrBeforeSafe := false
	pruned := 0

	for i, entry := range vc.entries {
		if entry.Intent || !entry.TS.LessEq(safeTS) {
			kept = append(kept, entry)
			continue
		}
		if !seenCommittedAtOrBeforeSafe {
			seenCommittedAtOrBeforeSafe = true
			if entry.Deleted {
				hasOlderIntent := false
				for _, older := range vc.entries[i+1:] {
					if older.Intent {
						hasOlderIntent = true
						break
					}
				}
				if !hasOlderIntent {
					// Tombstone at or before safeTS shadows all older committed versions and needs no retention.
					pruned++
					continue
				}
			}
			kept = append(kept, entry)
			continue
		}
		pruned++
	}
	clear(vc.entries[len(kept):])
	vc.entries = kept
	return pruned
}

func (vc *VersionChain[T]) upsert(entry VersionEntry[T]) {
	// Maintain descending TS order (newest first).
	// At the same TS, uncommitted intents precede the committed version so reads
	// detect intent conflicts (or own-txn writes) before falling through to committed data.
	idx := 0
	for idx < len(vc.entries) && entry.TS.Less(vc.entries[idx].TS) {
		idx++
	}
	if entry.Intent {
		for idx < len(vc.entries) && vc.entries[idx].TS.Equal(entry.TS) && vc.entries[idx].Intent {
			if vc.entries[idx].TxnID == entry.TxnID {
				vc.entries[idx] = entry
				return
			}
			idx++
		}
	} else {
		for idx < len(vc.entries) && vc.entries[idx].TS.Equal(entry.TS) && vc.entries[idx].Intent {
			idx++
		}
		if idx < len(vc.entries) && vc.entries[idx].TS.Equal(entry.TS) {
			vc.entries[idx] = entry
			return
		}
	}
	vc.entries = append(vc.entries, VersionEntry[T]{})
	copy(vc.entries[idx+1:], vc.entries[idx:])
	vc.entries[idx] = entry
}
