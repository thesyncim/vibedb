package hlc

import (
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/cpuwait"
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
	closedTimestampShards    = 64
	closedTimestampLinearCap = 16
	fibHashMul64             = 0x9e3779b97f4a7c15
)

type closedTimestampEntry struct {
	groupID uint64
	slot    *closedTimestampSlot
}

type closedTimestampTable struct {
	entries []closedTimestampEntry
	table   []uint32 // open-addressed 1-based indices into entries; nil when len(entries) <= closedTimestampLinearCap
}

func newClosedTimestampTable(groups map[uint64]*closedTimestampSlot) *closedTimestampTable {
	entries := make([]closedTimestampEntry, 0, len(groups))
	for k, v := range groups {
		entries = append(entries, closedTimestampEntry{groupID: k, slot: v})
	}
	t := &closedTimestampTable{entries: entries}
	if len(entries) > closedTimestampLinearCap {
		size := 16
		for size < len(entries)*2 {
			size <<= 1
		}
		table := make([]uint32, size)
		mask := uint64(size - 1)
		for i := range entries {
			pos := (entries[i].groupID * fibHashMul64) & mask
			for table[pos] != 0 {
				pos = (pos + 1) & mask
			}
			table[pos] = uint32(i + 1)
		}
		t.table = table
	}
	return t
}

func (t *closedTimestampTable) lookup(groupID uint64) *closedTimestampSlot {
	if t == nil {
		return nil
	}
	if t.table != nil {
		mask := uint64(len(t.table) - 1)
		for pos := (groupID * fibHashMul64) & mask; ; pos = (pos + 1) & mask {
			slot := t.table[pos]
			if slot == 0 {
				return nil
			}
			e := &t.entries[slot-1]
			if e.groupID == groupID {
				return e.slot
			}
		}
	}
	for i := range t.entries {
		if t.entries[i].groupID == groupID {
			return t.entries[i].slot
		}
	}
	return nil
}

type closedTimestampSlot struct {
	baseWall int64
	rawTS    Timestamp
	raw      bool
	// packed reuses clockEpoch's layout: bit 63 = retired, bits 31..62 = wall delta,
	// bits 0..30 = logical counter. Once retired, a slot is never reopened.
	packed atomic.Uint64
}

func newClosedTimestampSlot(ts Timestamp) *closedTimestampSlot {
	if ts.Logical >= 0 && uint64(ts.Logical) <= packedLogicalMask && ts.WallTime <= math.MaxInt64-int64(packedMaxDelta) {
		slot := &closedTimestampSlot{baseWall: ts.WallTime}
		slot.packed.Store(uint64(ts.Logical))
		return slot
	}
	return &closedTimestampSlot{rawTS: ts, raw: true}
}

func (s *closedTimestampSlot) retire() (Timestamp, bool) {
	if s.raw {
		return s.rawTS, true
	}
	for {
		p := s.packed.Load()
		if p&packedSlowBit != 0 {
			w, l := decodePacked(s.baseWall, p&^packedSlowBit)
			return Timestamp{WallTime: w, Logical: l}, false
		}
		if s.packed.CompareAndSwap(p, p|packedSlowBit) {
			w, l := decodePacked(s.baseWall, p)
			return Timestamp{WallTime: w, Logical: l}, true
		}
	}
}

type closedTimestampShard struct {
	snap atomic.Pointer[closedTimestampTable]
	_    [cacheLinePad - 8]byte
	mu   sync.Mutex
	// groups is mutated only under mu; snap always publishes an immutable flat table.
	groups map[uint64]*closedTimestampSlot
	_      [cacheLinePad - 16]byte
}

func (s *closedTimestampShard) publishLocked() {
	if len(s.groups) == 0 {
		s.snap.Store(nil)
		return
	}
	s.snap.Store(newClosedTimestampTable(s.groups))
}

// ClosedTimestampTracker is a sharded, cache-line-padded tracker of per-group
// closed-timestamp watermarks. Each group's closed timestamp is guaranteed to
// advance monotonically. Steady-state reads and in-window advances are lock-free
// and zero-allocation with no shared cache-line writes on reads.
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

func (s *closedTimestampSlot) tryAdvance(closedTS Timestamp, yield bool) (done, advanced bool) {
	if s.raw {
		if !s.rawTS.Less(closedTS) {
			return true, false
		}
		return false, false
	}
	var backoff cpuwait.Backoff
	for spins := 0; ; spins++ {
		p := s.packed.Load()
		if p&packedSlowBit != 0 {
			return false, false
		}
		curW, curL := decodePacked(s.baseWall, p)
		cur := Timestamp{WallTime: curW, Logical: curL}
		if !cur.Less(closedTS) {
			return true, false
		}
		nextP, ok := encodePacked(s.baseWall, closedTS.WallTime, closedTS.Logical)
		if !ok {
			return false, false
		}
		if s.packed.CompareAndSwap(p, nextP) {
			return true, true
		}
		if yield && spins >= maxSpinIters {
			backoff.Spin()
		}
	}
}

// Advance monotonically advances the closed-timestamp watermark for groupID to closedTS.
// It returns true if the watermark strictly increased, and false if closedTS is not
// strictly greater than the zero Timestamp or does not exceed the group's current closed timestamp.
func (t *ClosedTimestampTracker) Advance(groupID uint64, closedTS Timestamp) bool {
	if closedTS.LessEq(Timestamp{}) {
		return false
	}
	shard := &t.shards[closedShardIdx(groupID)]

	// Lock-free fast path: check/advance existing slot without acquiring shard.mu.
	if slot := shard.snap.Load().lookup(groupID); slot != nil {
		if done, advanced := slot.tryAdvance(closedTS, true); done {
			return advanced
		}
	}

	shard.mu.Lock()
	if shard.groups == nil {
		shard.groups = make(map[uint64]*closedTimestampSlot)
	}
	if old := shard.groups[groupID]; old != nil {
		if done, advanced := old.tryAdvance(closedTS, false); done {
			shard.mu.Unlock()
			return advanced
		}
		// Retire old slot first so concurrent lock-free Advances cannot mutate it
		// after we capture its final watermark.
		cur, _ := old.retire()
		if !cur.Less(closedTS) {
			slot := newClosedTimestampSlot(cur)
			shard.groups[groupID] = slot
			shard.publishLocked()
			shard.mu.Unlock()
			return false
		}
	}
	slot := newClosedTimestampSlot(closedTS)
	shard.groups[groupID] = slot
	shard.publishLocked()
	shard.mu.Unlock()
	return true
}

// SafeFollowerReadTS returns the current closed timestamp for groupID, or the
// zero Timestamp if no closed timestamp has been recorded for that group.
func (t *ClosedTimestampTracker) SafeFollowerReadTS(groupID uint64) Timestamp {
	shard := &t.shards[closedShardIdx(groupID)]
	var backoff cpuwait.Backoff
	for spins := 0; ; spins++ {
		slot := shard.snap.Load().lookup(groupID)
		if slot == nil {
			return Timestamp{}
		}
		if slot.raw {
			return slot.rawTS
		}
		p := slot.packed.Load()
		if p&packedSlowBit == 0 {
			w, l := decodePacked(slot.baseWall, p)
			return Timestamp{WallTime: w, Logical: l}
		}
		if spins >= maxSpinIters {
			backoff.Spin()
		}
	}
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
		if old := shard.groups[groupID]; old != nil {
			_, _ = old.retire()
			delete(shard.groups, groupID)
			shard.publishLocked()
		}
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

// VersionChain is a lightweight, ascending-timestamp-ordered MVCC version chain
// (O(1) append for monotonic writes, O(1) reverse read for latest versions)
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
	for i := len(vc.entries) - 1; i >= 0; i-- {
		if vc.entries[i].TS.Less(ts) {
			return false
		}
		if vc.entries[i].TS.Equal(ts) && vc.entries[i].Intent && vc.entries[i].TxnID == txnID {
			if commit {
				samePrev := i > 0 && vc.entries[i-1].TS.Equal(ts)
				sameNext := i+1 < len(vc.entries) && vc.entries[i+1].TS.Equal(ts)
				if !samePrev && !sameNext {
					vc.entries[i].Intent = false
					return true
				}
			}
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
	for i := len(vc.entries) - 1; i >= 0; i-- {
		entry := vc.entries[i]
		decision := cut.Classify(entry.TS)
		if decision == ReadInvisible {
			continue
		}
		if entry.Intent && readerTxnID != 0 && entry.TxnID == readerTxnID {
			return ReadResult[T]{
				Decision: ReadVisible,
				Entry:    entry,
				Found:    !entry.Deleted,
			}
		}
		if decision == ReadUncertainRestart {
			return ReadResult[T]{
				Decision:       ReadUncertainRestart,
				Entry:          entry,
				Found:          false,
				IntentConflict: entry.Intent,
			}
		}
		return ReadResult[T]{
			Decision:       ReadVisible,
			Entry:          entry,
			Found:          !entry.Deleted && !entry.Intent,
			IntentConflict: entry.Intent,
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
	// Locate the newest (highest-index) committed entry with TS <= safeTS.
	anchor := -1
	for i := len(vc.entries) - 1; i >= 0; i-- {
		if !vc.entries[i].Intent && vc.entries[i].TS.LessEq(safeTS) {
			anchor = i
			break
		}
	}
	if anchor < 0 {
		return 0
	}
	keepAnchor := true
	if vc.entries[anchor].Deleted {
		hasOlderIntent := false
		for j := 0; j < anchor; j++ {
			if vc.entries[j].Intent {
				hasOlderIntent = true
				break
			}
		}
		if !hasOlderIntent {
			// Tombstone at or before safeTS shadows all older committed versions and needs no retention.
			keepAnchor = false
		}
	}
	if anchor == 0 && keepAnchor {
		return 0
	}

	kept := vc.entries[:0]
	pruned := 0
	for i := 0; i < anchor; i++ {
		if vc.entries[i].Intent {
			kept = append(kept, vc.entries[i])
		} else {
			pruned++
		}
	}
	if keepAnchor {
		kept = append(kept, vc.entries[anchor])
	} else {
		pruned++
	}
	if pruned == 0 {
		return 0
	}
	if anchor+1 < len(vc.entries) {
		kept = append(kept, vc.entries[anchor+1:]...)
	}
	clear(vc.entries[len(kept):])
	if len(kept) == 0 {
		vc.entries = nil
	} else if cap(vc.entries) > 64 && len(kept)*4 < cap(vc.entries) {
		shrunk := make([]VersionEntry[T], len(kept))
		copy(shrunk, kept)
		vc.entries = shrunk
	} else {
		vc.entries = kept
	}
	return pruned
}

func (vc *VersionChain[T]) upsert(entry VersionEntry[T]) {
	// Maintain ascending TS order (oldest first, newest at tail) so monotonic
	// MVCC writes are O(1) appends instead of O(N) front-shifts. At equal TS,
	// committed entries precede uncommitted intents so reverse-order reads
	// observe intents before committed versions.
	n := len(vc.entries)
	if n == 0 || vc.entries[n-1].TS.Less(entry.TS) {
		vc.entries = append(vc.entries, entry)
		return
	}
	hi := n
	for hi > 0 && entry.TS.Less(vc.entries[hi-1].TS) {
		hi--
	}
	lo := hi
	for lo > 0 && vc.entries[lo-1].TS.Equal(entry.TS) {
		lo--
	}
	if entry.Intent {
		for i := hi - 1; i >= lo; i-- {
			if !vc.entries[i].Intent {
				break
			}
			if vc.entries[i].TxnID == entry.TxnID {
				vc.entries[i] = entry
				return
			}
		}
		idx := lo
		if idx < hi && !vc.entries[idx].Intent {
			idx++
		}
		vc.entries = append(vc.entries, VersionEntry[T]{})
		copy(vc.entries[idx+1:], vc.entries[idx:])
		vc.entries[idx] = entry
		return
	}
	if lo < hi && !vc.entries[lo].Intent {
		vc.entries[lo] = entry
		return
	}
	vc.entries = append(vc.entries, VersionEntry[T]{})
	copy(vc.entries[lo+1:], vc.entries[lo:])
	vc.entries[lo] = entry
}
