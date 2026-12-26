package shardservice

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/cpu"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replication"
)

// RowLockOwnerID uniquely identifies one transaction holding distributed row
// locks on a shard leader. It uses the same 16-byte canonical identity as
// distributedtxn.ID and replication.ID128. The all-zero value represents a
// non-transactional autocommit writer on the proposal write gate.
type RowLockOwnerID [16]byte

// RowLockAction selects the row-lock RPC operation.
type RowLockAction uint8

const (
	RowLockActionInvalid RowLockAction = iota
	RowLockActionAcquire
	RowLockActionRelease
	RowLockActionRenew
	RowLockActionVerify
)

func (a RowLockAction) valid() bool {
	return a >= RowLockActionAcquire && a <= RowLockActionVerify
}

// RowLockStrength identifies PostgreSQL row-level locking strength.
type RowLockStrength uint8

const (
	RowLockStrengthNone RowLockStrength = iota
	RowLockStrengthKeyShare
	RowLockStrengthShare
	RowLockStrengthNoKeyUpdate
	RowLockStrengthUpdate
)

func (s RowLockStrength) valid() bool {
	return s >= RowLockStrengthKeyShare && s <= RowLockStrengthUpdate
}

func (s RowLockStrength) isExclusive() bool {
	return s == RowLockStrengthUpdate || s == RowLockStrengthNoKeyUpdate
}

// conflictsWith reports whether a lock of strength s held by one owner
// blocks another owner from taking requested, per PostgreSQL's
// "Conflicting Row-Level Locks" table.
func (s RowLockStrength) conflictsWith(requested RowLockStrength) bool {
	return rowLockConflictTable[s&7]&(1<<(requested&7)) != 0
}

// rowLockConflictTable[held] has bit m set when held conflicts with strength m.
var rowLockConflictTable = [8]uint8{
	RowLockStrengthKeyShare:    1 << RowLockStrengthUpdate,
	RowLockStrengthShare:       1<<RowLockStrengthNoKeyUpdate | 1<<RowLockStrengthUpdate,
	RowLockStrengthNoKeyUpdate: 1<<RowLockStrengthShare | 1<<RowLockStrengthNoKeyUpdate | 1<<RowLockStrengthUpdate,
	RowLockStrengthUpdate:      1<<RowLockStrengthKeyShare | 1<<RowLockStrengthShare | 1<<RowLockStrengthNoKeyUpdate | 1<<RowLockStrengthUpdate,
}

// RowLockWaitMode controls conflict behavior during RowLockActionAcquire.
type RowLockWaitMode uint8

const (
	RowLockWaitBlock RowLockWaitMode = iota
	RowLockWaitNoWait
	RowLockWaitSkipLocked
)

func (w RowLockWaitMode) valid() bool {
	return w <= RowLockWaitSkipLocked
}

const (
	// MaxReplicatedRowLockKeys bounds the number of keys in a single Op-18 RPC.
	MaxReplicatedRowLockKeys = 1024

	// DefaultRowLockLeaseTTL is the default lease duration for shard-leader
	// row locks when the request specifies LeaseTTLMs == 0.
	DefaultRowLockLeaseTTL = 30 * time.Second

	// MaxRowLocksPerGroup bounds memory per shard group.
	MaxRowLocksPerGroup = 65536

	// MaxRowLocksTotal bounds aggregate active row-lock slots across all groups.
	MaxRowLocksTotal = 262144

	// replicatedRowLockWireVersion is the single canonical payload version byte.
	replicatedRowLockWireVersion = uint8(1)
	rowLockFlagHasPriorLocks     = uint8(1 << 0)
	rowLockResultFlagOwnerActive = uint8(1 << 0)

	rowLockRequestHeaderBytes = 1 + 1 + 1 + 1 + 1 + 16 + 8 + 8 + 4 + 4 + 2 // 47 bytes
	rowLockResultHeaderBytes  = 1 + 8 + 2 + 2 + 2                          // 15 bytes

	// MaxReplicatedRowLockRequestBytes is the exact maximum wire size of an
	// encoded ReplicatedRowLockRequest payload.
	MaxReplicatedRowLockRequestBytes = rowLockRequestHeaderBytes +
		MaxReplicatedRowLockKeys*(2+2+replication.MaxMutationKeyBytes)

	// MaxReplicatedRowLockResultBytes is the exact maximum wire size of an
	// encoded ReplicatedRowLockResultValue payload.
	MaxReplicatedRowLockResultBytes = rowLockResultHeaderBytes + (MaxReplicatedRowLockKeys+7)/8

	rowLockLazySweepMask = 255
)

var (
	// ErrRowLocked is returned when a row lock cannot be acquired due to NOWAIT
	// or wait-timeout expiration (PostgreSQL SQLSTATE 55P03).
	ErrRowLocked = errors.New("shardservice: could not obtain lock on row")

	// ErrRowLockDeadlock is returned when local wait-for cycle detection or
	// cross-shard Wait-Die aborts a conflicting lock request (SQLSTATE 40P01).
	ErrRowLockDeadlock = errors.New("shardservice: deadlock detected")

	// ErrRowLockStaleTerm is returned when a request's Raft term is older than
	// the shard leader's active lock table term.
	ErrRowLockStaleTerm = errors.New("shardservice: row lock term is stale")

	// ErrRowLockLimit is returned when acquiring new locks would exceed bounded
	// lock-table capacity.
	ErrRowLockLimit = errors.New("shardservice: row lock table capacity reached")

	// ErrRowLockInvalid is returned when a row-lock request payload is malformed.
	ErrRowLockInvalid = errors.New("shardservice: invalid row lock request")
)

// ReplicatedRowLockKey identifies one physical row in a replicated shard group.
type ReplicatedRowLockKey struct {
	Relation replication.RelationID
	Key      []byte
}

// ReplicatedRowLockRequest is the canonical wire payload for ReplicatedRowLock (Op-18).
type ReplicatedRowLockRequest struct {
	Action  RowLockAction
	OwnerID RowLockOwnerID
	OwnerTS uint64
	// OwnerTag is an opaque 8-byte tag the owner's gateway attaches to its
	// locks. A refusal names the blocking holder with its tag, so the
	// holder's own gateway can recognize a transaction of its own and settle
	// it inline (an idle-expired holder) without any reverse lookup.
	OwnerTag      uint64
	Strength      RowLockStrength
	WaitMode      RowLockWaitMode
	HasPriorLocks bool
	LeaseTTLMs    uint32
	WaitTimeoutMs uint32
	Keys          []ReplicatedRowLockKey
}

// ReplicatedRowLockResultValue is the canonical wire payload for ReplicatedRowLockResult (Kind-19).
type ReplicatedRowLockResultValue struct {
	OwnerActive    bool
	Term           uint64
	KeyCount       uint16
	AcquiredCount  uint16
	AcquiredBitmap []byte
}

// Acquired reports whether request key index i was acquired (Acquire/SKIP LOCKED)
// or verified held (Verify).
func (v ReplicatedRowLockResultValue) Acquired(i int) bool {
	if i < 0 || i >= int(v.KeyCount) {
		return false
	}
	byteIdx := i >> 3
	if byteIdx >= len(v.AcquiredBitmap) {
		return false
	}
	return (v.AcquiredBitmap[byteIdx] & (1 << uint(i&7))) != 0
}

// ValidateReplicatedRowLockRequest validates req against the closed Op-18 grammar.
func ValidateReplicatedRowLockRequest(req ReplicatedRowLockRequest) error {
	if !req.Action.valid() || req.OwnerID == (RowLockOwnerID{}) {
		return ErrRowLockInvalid
	}
	if len(req.Keys) > MaxReplicatedRowLockKeys {
		return ErrRowLockInvalid
	}
	switch req.Action {
	case RowLockActionAcquire:
		if !req.Strength.valid() || !req.WaitMode.valid() || len(req.Keys) == 0 {
			return ErrRowLockInvalid
		}
	case RowLockActionRelease:
		if req.Strength != RowLockStrengthNone || req.WaitMode != RowLockWaitBlock || req.WaitTimeoutMs != 0 {
			return ErrRowLockInvalid
		}
	case RowLockActionRenew:
		if req.Strength != RowLockStrengthNone || req.WaitMode != RowLockWaitBlock ||
			req.WaitTimeoutMs != 0 || len(req.Keys) != 0 {
			return ErrRowLockInvalid
		}
	case RowLockActionVerify:
		if req.Strength != RowLockStrengthNone || req.WaitMode != RowLockWaitBlock ||
			req.WaitTimeoutMs != 0 {
			return ErrRowLockInvalid
		}
	}
	for i := range req.Keys {
		k := req.Keys[i]
		if k.Relation == 0 || k.Relation > replication.MaxRelationID ||
			len(k.Key) == 0 || len(k.Key) > replication.MaxMutationKeyBytes {
			return ErrRowLockInvalid
		}
	}
	return nil
}

// AppendReplicatedRowLockRequest encodes req into dst in canonical binary form.
func AppendReplicatedRowLockRequest(dst []byte, req ReplicatedRowLockRequest) ([]byte, error) {
	if err := ValidateReplicatedRowLockRequest(req); err != nil {
		return nil, err
	}
	size := rowLockRequestHeaderBytes
	for i := range req.Keys {
		size += 4 + len(req.Keys[i].Key)
	}
	if size > MaxReplicatedRowLockRequestBytes {
		return nil, ErrRowLockInvalid
	}
	dst = slices.Grow(dst, size)
	flags := uint8(0)
	if req.HasPriorLocks {
		flags |= rowLockFlagHasPriorLocks
	}
	dst = append(dst,
		replicatedRowLockWireVersion,
		uint8(req.Action),
		flags,
		uint8(req.Strength),
		uint8(req.WaitMode),
	)
	dst = append(dst, req.OwnerID[:]...)
	dst = binary.BigEndian.AppendUint64(dst, req.OwnerTS)
	dst = binary.BigEndian.AppendUint64(dst, req.OwnerTag)
	dst = binary.BigEndian.AppendUint32(dst, req.LeaseTTLMs)
	dst = binary.BigEndian.AppendUint32(dst, req.WaitTimeoutMs)
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(req.Keys)))
	for i := range req.Keys {
		dst = binary.BigEndian.AppendUint16(dst, uint16(req.Keys[i].Relation))
		dst = binary.BigEndian.AppendUint16(dst, uint16(len(req.Keys[i].Key)))
		dst = append(dst, req.Keys[i].Key...)
	}
	return dst, nil
}

// OpenReplicatedRowLockRequest decodes and validates one canonical Op-18 payload.
// Key byte slices alias src and are capacity-clamped.
func OpenReplicatedRowLockRequest(src []byte) (ReplicatedRowLockRequest, error) {
	return OpenReplicatedRowLockRequestInto(src, nil)
}

// OpenReplicatedRowLockRequestInto decodes src using keyBuf as optional backing
// storage for Keys to avoid slice allocations on hot paths.
func OpenReplicatedRowLockRequestInto(src []byte, keyBuf []ReplicatedRowLockKey) (ReplicatedRowLockRequest, error) {
	if len(src) < rowLockRequestHeaderBytes || len(src) > MaxReplicatedRowLockRequestBytes {
		return ReplicatedRowLockRequest{}, ErrRowLockInvalid
	}
	if src[0] != replicatedRowLockWireVersion {
		return ReplicatedRowLockRequest{}, ErrRowLockInvalid
	}
	flags := src[2]
	if flags&^rowLockFlagHasPriorLocks != 0 {
		return ReplicatedRowLockRequest{}, ErrRowLockInvalid
	}
	var req ReplicatedRowLockRequest
	req.Action = RowLockAction(src[1])
	req.HasPriorLocks = flags&rowLockFlagHasPriorLocks != 0
	req.Strength = RowLockStrength(src[3])
	req.WaitMode = RowLockWaitMode(src[4])
	copy(req.OwnerID[:], src[5:21])
	req.OwnerTS = binary.BigEndian.Uint64(src[21:29])
	req.OwnerTag = binary.BigEndian.Uint64(src[29:37])
	req.LeaseTTLMs = binary.BigEndian.Uint32(src[37:41])
	req.WaitTimeoutMs = binary.BigEndian.Uint32(src[41:45])
	keyCount := int(binary.BigEndian.Uint16(src[45:47]))
	if keyCount > MaxReplicatedRowLockKeys {
		return ReplicatedRowLockRequest{}, ErrRowLockInvalid
	}
	off := rowLockRequestHeaderBytes
	if keyCount > 0 {
		if cap(keyBuf) >= keyCount {
			req.Keys = keyBuf[:keyCount]
		} else {
			req.Keys = make([]ReplicatedRowLockKey, keyCount)
		}
		for i := 0; i < keyCount; i++ {
			if len(src)-off < 4 {
				return ReplicatedRowLockRequest{}, ErrRowLockInvalid
			}
			rel := replication.RelationID(binary.BigEndian.Uint16(src[off : off+2]))
			klen := int(binary.BigEndian.Uint16(src[off+2 : off+4]))
			off += 4
			if klen == 0 || klen > replication.MaxMutationKeyBytes || len(src)-off < klen {
				return ReplicatedRowLockRequest{}, ErrRowLockInvalid
			}
			req.Keys[i] = ReplicatedRowLockKey{
				Relation: rel,
				Key:      src[off : off+klen : off+klen],
			}
			off += klen
		}
	}
	if off != len(src) {
		return ReplicatedRowLockRequest{}, ErrRowLockInvalid
	}
	if err := ValidateReplicatedRowLockRequest(req); err != nil {
		return ReplicatedRowLockRequest{}, err
	}
	return req, nil
}

// AppendReplicatedRowLockResultValue encodes v into dst.
func AppendReplicatedRowLockResultValue(dst []byte, v ReplicatedRowLockResultValue) ([]byte, error) {
	if v.KeyCount > MaxReplicatedRowLockKeys || v.AcquiredCount > v.KeyCount {
		return nil, ErrRowLockInvalid
	}
	wantBitmapLen := (int(v.KeyCount) + 7) / 8
	if len(v.AcquiredBitmap) != 0 && len(v.AcquiredBitmap) != wantBitmapLen {
		return nil, ErrRowLockInvalid
	}
	bitmapLen := len(v.AcquiredBitmap)
	dst = slices.Grow(dst, rowLockResultHeaderBytes+bitmapLen)
	flags := uint8(0)
	if v.OwnerActive {
		flags |= rowLockResultFlagOwnerActive
	}
	dst = append(dst, flags)
	dst = binary.BigEndian.AppendUint64(dst, v.Term)
	dst = binary.BigEndian.AppendUint16(dst, v.KeyCount)
	dst = binary.BigEndian.AppendUint16(dst, v.AcquiredCount)
	dst = binary.BigEndian.AppendUint16(dst, uint16(bitmapLen))
	dst = append(dst, v.AcquiredBitmap...)
	return dst, nil
}

// OpenReplicatedRowLockResultValue decodes and validates one Kind-19 payload.
func OpenReplicatedRowLockResultValue(src []byte) (ReplicatedRowLockResultValue, error) {
	if len(src) < rowLockResultHeaderBytes || len(src) > MaxReplicatedRowLockResultBytes {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	flags := src[0]
	if flags&^rowLockResultFlagOwnerActive != 0 {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	term := binary.BigEndian.Uint64(src[1:9])
	keyCount := binary.BigEndian.Uint16(src[9:11])
	acquiredCount := binary.BigEndian.Uint16(src[11:13])
	bitmapLen := int(binary.BigEndian.Uint16(src[13:15]))
	if term == 0 || keyCount > MaxReplicatedRowLockKeys || acquiredCount > keyCount {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	wantBitmapLen := (int(keyCount) + 7) / 8
	if bitmapLen != 0 && bitmapLen != wantBitmapLen {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	if len(src) != rowLockResultHeaderBytes+bitmapLen {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	var bitmap []byte
	if bitmapLen > 0 {
		bitmap = src[rowLockResultHeaderBytes : rowLockResultHeaderBytes+bitmapLen : rowLockResultHeaderBytes+bitmapLen]
	}
	return ReplicatedRowLockResultValue{
		OwnerActive:    flags&rowLockResultFlagOwnerActive != 0,
		Term:           term,
		KeyCount:       keyCount,
		AcquiredCount:  acquiredCount,
		AcquiredBitmap: bitmap,
	}, nil
}

func validReplicatedRowLockResultValue(src []byte) bool {
	_, err := OpenReplicatedRowLockResultValue(src)
	return err == nil
}

// --- Shard-Leader RowLockManager -------------------------------------------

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

type rowLockOwnerShard struct {
	_      cpu.CacheLinePad
	mu     sync.RWMutex
	leases map[RowLockOwnerID]*rowLockOwnerLease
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
	if s.exclusive != (RowLockOwnerID{}) && s.exclusive != owner && s.exclusiveStr.conflictsWith(strength) {
		return false
	}
	for i := range s.shared {
		if s.shared[i].owner != owner && s.shared[i].strength.conflictsWith(strength) {
			return false
		}
	}
	return true
}

// blocks reports whether holder h, holding held, blocks waiter's request
// for strength.
func blocks(h, waiter RowLockOwnerID, held, strength RowLockStrength) bool {
	return h != (RowLockOwnerID{}) && h != waiter && held.conflictsWith(strength)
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
	delete(sh.ownerLocks, owner)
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
	ownerLocks map[RowLockOwnerID]*shardOwnerEntry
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
	waitingOn   map[RowLockOwnerID][]RowLockOwnerID
}

func newGroupLockTable(term uint64) *groupLockTable {
	gt := &groupLockTable{
		waitingOn: make(map[RowLockOwnerID][]RowLockOwnerID),
	}
	gt.term.Store(term)
	for i := range gt.shards {
		gt.shards[i].idx = uint32(i)
		gt.shards[i].term = term
		gt.shards[i].ownerLocks = make(map[RowLockOwnerID]*shardOwnerEntry)
	}
	for i := range gt.ownerShards {
		gt.ownerShards[i].leases = make(map[RowLockOwnerID]*rowLockOwnerLease)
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
	l := osh.leases[owner]
	osh.mu.RUnlock()
	return l
}

func (gt *groupLockTable) getOrCreateOwnerLease(owner RowLockOwnerID, ts, tag uint64, expiresNs int64) *rowLockOwnerLease {
	osh := &gt.ownerShards[hashRowLockOwner(owner)]
	osh.mu.RLock()
	l := osh.leases[owner]
	osh.mu.RUnlock()
	if l != nil && l.state.Load() >= 0 {
		return l
	}
	osh.mu.Lock()
	l = osh.leases[owner]
	if l == nil {
		l = &rowLockOwnerLease{id: owner, tag: tag}
		l.ts.Store(ts)
		l.expiresAt.Store(expiresNs)
		l.firstShard.Store(-1)
		osh.leases[owner] = l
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
		delete(osh.leases, l.id)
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

// RowLockManager manages in-memory, Raft-term-fenced pessimistic row locks on
// one ReplicatedServer shard process.
//
// Group lookups use a wait-free RCU snapshot (atomic.Pointer), and each group's
// lock table is partitioned across 16 cache-line-padded shards. When no row locks
// are active, GateWrite performs a single atomic load and allocates zero bytes
// (0 B/op, 0 allocs/op).
type RowLockManager struct {
	totalActive atomic.Int64
	groupsMu    sync.Mutex
	groups      map[raftmember.GroupKey]*groupLockTable
	groupsSnap  atomic.Pointer[map[raftmember.GroupKey]*groupLockTable]
	nowFn       atomic.Pointer[func() time.Time]
}

// NewRowLockManager creates a new shard-leader RowLockManager.
func NewRowLockManager() *RowLockManager {
	m := &RowLockManager{
		groups: make(map[raftmember.GroupKey]*groupLockTable),
	}
	snap := make(map[raftmember.GroupKey]*groupLockTable)
	m.groupsSnap.Store(&snap)
	return m
}

// SetClock overrides the clock used for lease expiry (intended for tests).
func (m *RowLockManager) SetClock(nowFn func() time.Time) {
	if m == nil {
		return
	}
	if nowFn == nil {
		m.nowFn.Store(nil)
		return
	}
	f := nowFn
	m.nowFn.Store(&f)
}

func (m *RowLockManager) now() time.Time {
	if fn := m.nowFn.Load(); fn != nil {
		return (*fn)()
	}
	return time.Now()
}

// ActiveCount returns the total number of active row-lock slots across all groups.
func (m *RowLockManager) ActiveCount() int64 {
	if m == nil {
		return 0
	}
	return m.totalActive.Load()
}

func (m *RowLockManager) getGroup(group raftmember.GroupKey) *groupLockTable {
	snap := m.groupsSnap.Load()
	if snap == nil {
		return nil
	}
	return (*snap)[group]
}

func (m *RowLockManager) getOrCreateGroup(group raftmember.GroupKey, term uint64) *groupLockTable {
	if gt := m.getGroup(group); gt != nil {
		return gt
	}
	m.groupsMu.Lock()
	defer m.groupsMu.Unlock()
	if gt := m.groups[group]; gt != nil {
		return gt
	}
	gt := newGroupLockTable(term)
	m.groups[group] = gt
	next := make(map[raftmember.GroupKey]*groupLockTable, len(m.groups))
	for k, v := range m.groups {
		next[k] = v
	}
	m.groupsSnap.Store(&next)
	return gt
}

// DropGroup immediately discards all row locks held for group and wakes any
// blocked waiters.
func (m *RowLockManager) DropGroup(group raftmember.GroupKey) {
	if m == nil {
		return
	}
	gt := m.getGroup(group)
	if gt == nil {
		return
	}
	const allShards = uint16((1 << rowLockShards) - 1)
	gt.lockShards(allShards)
	retired := m.dropAllShardsLocked(gt, gt.term.Load()+1, nil)
	gt.unlockShards(allShards)
	gt.waitMu.Lock()
	clear(gt.waitingOn)
	gt.waitMu.Unlock()
	gt.retireOwnerLeases(retired)
}

// DropBelowTerm immediately drops all locks on group if its stored term is
// strictly below newTerm.
func (m *RowLockManager) DropBelowTerm(group raftmember.GroupKey, newTerm uint64) {
	if m == nil || newTerm == 0 {
		return
	}
	gt := m.getGroup(group)
	if gt == nil || gt.term.Load() >= newTerm {
		return
	}
	m.advanceGroupTerm(gt, newTerm)
}

func (m *RowLockManager) advanceGroupTerm(gt *groupLockTable, newTerm uint64) {
	const allShards = uint16((1 << rowLockShards) - 1)
	gt.lockShards(allShards)
	var retired []*rowLockOwnerLease
	changed := gt.shards[0].term < newTerm
	if changed {
		retired = m.dropAllShardsLocked(gt, newTerm, nil)
	}
	gt.unlockShards(allShards)
	if changed {
		gt.waitMu.Lock()
		clear(gt.waitingOn)
		gt.waitMu.Unlock()
		gt.retireOwnerLeases(retired)
	}
}

func (m *RowLockManager) dropAllShardsLocked(gt *groupLockTable, nextTerm uint64, retired []*rowLockOwnerLease) []*rowLockOwnerLease {
	for i := range gt.shards {
		sh := &gt.shards[i]
		for rel := range sh.byRel {
			if tbl := sh.byRel[rel]; tbl != nil {
				tbl.Iterate(func(_ []byte, idx uint32) bool {
					sh.slots[idx].notifyWaiters()
					return true
				})
				tbl.Reset()
			}
		}
		clear(sh.slots)
		sh.slots = sh.slots[:0]
		sh.freeSlots = sh.freeSlots[:0]
		for owner, entry := range sh.ownerLocks {
			if n := len(entry.locks); n > 0 {
				if entry.lease.state.Add(-int64(n)) == 0 {
					retired = append(retired, entry.lease)
				}
			}
			sh.deleteOwnerEntryLocked(owner, entry)
		}
		if prev := sh.active.Swap(0); prev != 0 {
			gt.activeCount.Add(-prev)
			m.totalActive.Add(-prev)
		}
		sh.term = nextTerm
	}
	gt.term.Store(nextTerm)
	return retired
}

func ownerOlder(tsA uint64, idA RowLockOwnerID, tsB uint64, idB RowLockOwnerID) bool {
	if tsA != tsB {
		return tsA < tsB
	}
	return bytes.Compare(idA[:], idB[:]) < 0
}

func effectiveLeaseTTL(ms uint32) time.Duration {
	if ms == 0 {
		return DefaultRowLockLeaseTTL
	}
	// The holder's lease is its idle window, whatever the gateway set
	// it to; the wire's millisecond count cannot overflow a Duration.
	return time.Duration(ms) * time.Millisecond
}

// ReapExpired sweeps all expired lock owners across all shard groups at now
// and returns the number of expired owner-shard entries reclaimed.
func (m *RowLockManager) ReapExpired(now time.Time) int {
	if m == nil || m.totalActive.Load() == 0 {
		return 0
	}
	if now.IsZero() {
		now = m.now()
	}
	snap := m.groupsSnap.Load()
	if snap == nil || len(*snap) == 0 {
		return 0
	}
	nowNs := timeToUnixNano(now)
	reaped := 0
	var retiredBuf [8]*rowLockOwnerLease
	for _, gt := range *snap {
		if gt.activeCount.Load() == 0 {
			continue
		}
		for i := range gt.shards {
			sh := &gt.shards[i]
			if sh.active.Load() == 0 {
				continue
			}
			sh.mu.Lock()
			n, retired := m.sweepExpiredInShardLocked(sh, nowNs, retiredBuf[:0])
			sh.mu.Unlock()
			reaped += n
			if len(retired) > 0 {
				gt.retireOwnerLeases(retired)
			}
		}
	}
	return reaped
}

func (m *RowLockManager) sweepExpiredInShardLocked(
	sh *rowLockShard,
	nowNs int64,
	retired []*rowLockOwnerLease,
) (int, []*rowLockOwnerLease) {
	if len(sh.ownerLocks) == 0 {
		return 0, retired
	}
	reaped := 0
	for id, entry := range sh.ownerLocks {
		if nowNs >= entry.lease.expiresAt.Load() {
			_, retired = m.releaseOwnerInShardLocked(sh, id, retired)
			reaped++
		}
	}
	return reaped, retired
}

func (m *RowLockManager) reapSlotExpiredInShardLocked(
	sh *rowLockShard,
	slotIdx uint32,
	nowNs int64,
	retired []*rowLockOwnerLease,
) []*rowLockOwnerLease {
	slot := &sh.slots[slotIdx]
	if slot.exclusive != (RowLockOwnerID{}) {
		if slot.exclusiveLease == nil || nowNs >= slot.exclusiveLease.expiresAt.Load() {
			_, retired = m.releaseOwnerInShardLocked(sh, slot.exclusive, retired)
		}
	}
	// Copy-free backward loop because releasing an owner mutates slot.shared.
	for i := len(sh.slots[slotIdx].shared) - 1; i >= 0; i-- {
		shared := sh.slots[slotIdx].shared
		if i >= len(shared) {
			continue
		}
		h := shared[i]
		if h.lease == nil || nowNs >= h.lease.expiresAt.Load() {
			_, retired = m.releaseOwnerInShardLocked(sh, h.owner, retired)
		}
	}
	return retired
}

func (m *RowLockManager) releaseOwnerInShardLocked(
	sh *rowLockShard,
	owner RowLockOwnerID,
	retired []*rowLockOwnerLease,
) (int, []*rowLockOwnerLease) {
	entry, ok := sh.ownerLocks[owner]
	if !ok {
		return 0, retired
	}
	released := 0
	for i := range entry.locks {
		ref := &entry.locks[i]
		relMap := sh.byRel[ref.rel]
		if relMap == nil {
			continue
		}
		rk := ref.key()
		slotIdx, found := relMap.Get(rk)
		if !found {
			continue
		}
		slot := &sh.slots[slotIdx]
		changed := false
		if slot.exclusive == owner {
			slot.exclusive = RowLockOwnerID{}
			slot.exclusiveLease = nil
			slot.exclusiveStr = RowLockStrengthNone
			changed = true
		}
		if idx := slot.sharedIndex(owner); idx >= 0 {
			last := len(slot.shared) - 1
			slot.shared[idx] = slot.shared[last]
			slot.shared[last] = rowLockHolder{}
			slot.shared = slot.shared[:last]
			changed = true
		}
		if changed {
			released++
			slot.notifyWaiters()
			if slot.empty() {
				relMap.Delete(rk)
				sh.releaseSlotLocked(slotIdx)
				sh.active.Add(-1)
				m.totalActive.Add(-1)
			}
		}
	}
	nRefs := len(entry.locks)
	sh.deleteOwnerEntryLocked(owner, entry)
	if nRefs > 0 {
		if entry.lease.state.Add(-int64(nRefs)) == 0 {
			retired = append(retired, entry.lease)
		}
	}
	return released, retired
}

func (m *RowLockManager) releaseOwnerInShardUpdateCountsLocked(
	gt *groupLockTable,
	sh *rowLockShard,
	owner RowLockOwnerID,
	retired []*rowLockOwnerLease,
) (int, []*rowLockOwnerLease) {
	before := sh.active.Load()
	released, retired := m.releaseOwnerInShardLocked(sh, owner, retired)
	if delta := sh.active.Load() - before; delta != 0 {
		gt.activeCount.Add(delta)
	}
	return released, retired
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
		_, retired = m.releaseOwnerInShardUpdateCountsLocked(gt, sh, owner, retired)
		sh.mu.Unlock()
	}
	gt.waitMu.Lock()
	delete(gt.waitingOn, owner)
	gt.waitMu.Unlock()
	gt.retireOwnerLeases(retired)
}

func (m *RowLockManager) releaseOwnerKeysInShardsLocked(
	gt *groupLockTable,
	owner RowLockOwnerID,
	keys []ReplicatedRowLockKey,
	retired []*rowLockOwnerLease,
) (int, []*rowLockOwnerLease) {
	released := 0
	for _, k := range keys {
		if k.Relation == 0 || k.Relation > replication.MaxRelationID {
			continue
		}
		sh := &gt.shards[hashRowLockKey(k.Relation, k.Key)]
		entry, ok := sh.ownerLocks[owner]
		if !ok {
			continue
		}
		relMap := sh.byRel[k.Relation]
		if relMap == nil {
			continue
		}
		slotIdx, found := relMap.Get(k.Key)
		if !found {
			continue
		}
		slot := &sh.slots[slotIdx]
		changed := false
		if slot.exclusive == owner {
			slot.exclusive = RowLockOwnerID{}
			slot.exclusiveLease = nil
			slot.exclusiveStr = RowLockStrengthNone
			changed = true
		}
		if idx := slot.sharedIndex(owner); idx >= 0 {
			last := len(slot.shared) - 1
			slot.shared[idx] = slot.shared[last]
			slot.shared[last] = rowLockHolder{}
			slot.shared = slot.shared[:last]
			changed = true
		}
		if changed {
			released++
			slot.notifyWaiters()
			if slot.empty() {
				relMap.Delete(k.Key)
				sh.releaseSlotLocked(slotIdx)
				sh.active.Add(-1)
				gt.activeCount.Add(-1)
				m.totalActive.Add(-1)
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
	}
	return released, retired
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
	entry := sh.ownerLocks[lease.id]
	if entry == nil {
		if lease.firstShard.CompareAndSwap(-1, int32(sh.idx)) {
			entry = &lease.firstEntry
		} else {
			entry = &shardOwnerEntry{}
		}
		entry.lease = lease
		entry.locks = entry.inlineLock[:0]
		sh.ownerLocks[lease.id] = entry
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
		if strength.isExclusive() {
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
	if strength.isExclusive() {
		if slot.exclusive == lease.id {
			if strength > slot.exclusiveStr {
				slot.exclusiveStr = strength
			}
			return
		}
		hadShared := false
		if idx := slot.sharedIndex(lease.id); idx >= 0 {
			hadShared = true
			last := len(slot.shared) - 1
			slot.shared[idx] = slot.shared[last]
			slot.shared[last] = rowLockHolder{}
			slot.shared = slot.shared[:last]
		}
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

func collectBlockers(waiter RowLockOwnerID, slot *rowLockSlot, strength RowLockStrength, buf []RowLockOwnerID) []RowLockOwnerID {
	out := buf[:0]
	if blocks(slot.exclusive, waiter, slot.exclusiveStr, strength) {
		out = append(out, slot.exclusive)
	}
	for i := range slot.shared {
		if h := slot.shared[i]; blocks(h.owner, waiter, h.strength, strength) {
			out = append(out, h.owner)
		}
	}
	return out
}

func (gt *groupLockTable) setWaitingOn(waiter RowLockOwnerID, blockers []RowLockOwnerID) {
	if waiter == (RowLockOwnerID{}) {
		return
	}
	gt.waitMu.Lock()
	if len(blockers) == 0 {
		delete(gt.waitingOn, waiter)
	} else {
		edges := append(gt.waitingOn[waiter][:0], blockers...)
		gt.waitingOn[waiter] = edges
	}
	gt.waitMu.Unlock()
}

func (gt *groupLockTable) clearWaitingOn(waiter RowLockOwnerID) {
	if waiter == (RowLockOwnerID{}) {
		return
	}
	gt.waitMu.Lock()
	delete(gt.waitingOn, waiter)
	gt.waitMu.Unlock()
}

// wouldCycle returns true if any conflicting holder in blockers transitively
// waits on waiter in gt.waitingOn. Uses stack buffers to stay zero-alloc for
// graphs up to 32 nodes.
func (gt *groupLockTable) wouldCycle(waiter RowLockOwnerID, blockers []RowLockOwnerID) bool {
	if waiter == (RowLockOwnerID{}) || len(blockers) == 0 {
		return false
	}
	gt.waitMu.Lock()
	defer gt.waitMu.Unlock()
	if len(gt.waitingOn) == 0 {
		return false
	}
	var stackBuf [32]RowLockOwnerID
	stack := stackBuf[:0]
	var visitedBuf [32]RowLockOwnerID
	visited := visitedBuf[:0]
	var visitedOverflow map[RowLockOwnerID]struct{}

	push := func(id RowLockOwnerID) {
		if id == (RowLockOwnerID{}) || id == waiter {
			return
		}
		if visitedOverflow != nil {
			if _, ok := visitedOverflow[id]; ok {
				return
			}
			visitedOverflow[id] = struct{}{}
		} else {
			for i := range visited {
				if visited[i] == id {
					return
				}
			}
			if len(visited) < len(visitedBuf) {
				visited = append(visited, id)
			} else {
				visitedOverflow = make(map[RowLockOwnerID]struct{}, 64)
				for i := range visited {
					visitedOverflow[visited[i]] = struct{}{}
				}
				visitedOverflow[id] = struct{}{}
			}
		}
		stack = append(stack, id)
	}

	for _, id := range blockers {
		if id == waiter {
			return true
		}
		push(id)
	}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		for _, next := range gt.waitingOn[cur] {
			if next == waiter {
				return true
			}
			push(next)
		}
	}
	return false
}

// waitDieMustAbortLocked returns true if any conflicting holder on slot is
// strictly older than (requesterTS, requesterID).
func waitDieMustAbortLocked(
	requesterID RowLockOwnerID,
	requesterTS uint64,
	strength RowLockStrength,
	slot *rowLockSlot,
) bool {
	if slot == nil {
		return false
	}
	checkHolder := func(holderID RowLockOwnerID, holderLease *rowLockOwnerLease, held RowLockStrength) bool {
		if holderID == (RowLockOwnerID{}) || holderID == requesterID || !held.conflictsWith(strength) {
			return false
		}
		var holderTS uint64
		if holderLease != nil {
			holderTS = holderLease.ts.Load()
		}
		return ownerOlder(holderTS, holderID, requesterTS, requesterID)
	}
	if checkHolder(slot.exclusive, slot.exclusiveLease, slot.exclusiveStr) {
		return true
	}
	for i := range slot.shared {
		if checkHolder(slot.shared[i].owner, slot.shared[i].lease, slot.shared[i].strength) {
			return true
		}
	}
	return false
}

func earliestConflictExpiryLocked(requester RowLockOwnerID, slot *rowLockSlot) time.Time {
	var earliestNs int64
	has := false
	observe := func(holder RowLockOwnerID, lease *rowLockOwnerLease) {
		if holder == (RowLockOwnerID{}) || holder == requester || lease == nil {
			return
		}
		exp := lease.expiresAt.Load()
		if exp == math.MinInt64 {
			return
		}
		if !has || exp < earliestNs {
			earliestNs = exp
			has = true
		}
	}
	observe(slot.exclusive, slot.exclusiveLease)
	for i := range slot.shared {
		observe(slot.shared[i].owner, slot.shared[i].lease)
	}
	if !has {
		return time.Time{}
	}
	return unixNanoToTime(earliestNs)
}

// waitLockSignal blocks until ch closes, ctx cancels, waitDeadline elapses, or
// earliestExpiry elapses. Returns (timedOutWait, ctxErr).
func waitLockSignal(
	ctx context.Context,
	ch <-chan struct{},
	now time.Time,
	waitDeadline time.Time,
	earliestExpiry time.Time,
) (timedOut bool, ctxErr error) {
	var wakeDur time.Duration
	hasWake := false
	wakeIsTimeout := false
	if !waitDeadline.IsZero() {
		d := waitDeadline.Sub(now)
		if d <= 0 {
			return true, nil
		}
		wakeDur = d
		hasWake = true
		wakeIsTimeout = true
	}
	if !earliestExpiry.IsZero() {
		d := earliestExpiry.Sub(now)
		if d <= 0 {
			return false, nil
		}
		if !hasWake || d < wakeDur {
			wakeDur = d
			hasWake = true
			wakeIsTimeout = false
		}
	}
	if !hasWake {
		select {
		case <-ch:
			return false, nil
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	timer := time.NewTimer(wakeDur)
	defer timer.Stop()
	select {
	case <-ch:
		return false, nil
	case <-ctx.Done():
		return false, ctx.Err()
	case <-timer.C:
		return wakeIsTimeout, nil
	}
}

type sortedLockKey struct {
	rel       replication.RelationID
	key       []byte
	origIndex int
	sameAsPrv bool
}

func sortRowLockKeys(keys []ReplicatedRowLockKey, buf []sortedLockKey) []sortedLockKey {
	n := len(keys)
	if cap(buf) >= n {
		buf = buf[:n]
	} else {
		buf = make([]sortedLockKey, n)
	}
	for i := 0; i < n; i++ {
		buf[i] = sortedLockKey{
			rel:       keys[i].Relation,
			key:       keys[i].Key,
			origIndex: i,
		}
	}
	if n > 1 {
		slices.SortFunc(buf, func(a, b sortedLockKey) int {
			if a.rel < b.rel {
				return -1
			}
			if a.rel > b.rel {
				return 1
			}
			if cmp := bytes.Compare(a.key, b.key); cmp != 0 {
				return cmp
			}
			if a.origIndex < b.origIndex {
				return -1
			}
			return 1
		})
		for i := 1; i < n; i++ {
			if buf[i].rel == buf[i-1].rel && bytes.Equal(buf[i].key, buf[i-1].key) {
				buf[i].sameAsPrv = true
			}
		}
	}
	return buf
}

func setBitmapBit(bitmap []byte, idx int) {
	bitmap[idx>>3] |= 1 << uint(idx&7)
}

// Acquire acquires row locks for req on (group, term).
// RowLockConflictError is a refused acquire (ErrRowLocked or
// ErrRowLockDeadlock) that names one holder blocking it: the exclusive
// holder, or else the first shared holder other than the requester. The
// refusal wire carries Holder and HolderTag so the waiter can settle that
// transaction directly. Errors.Is matches the wrapped refusal.
type RowLockConflictError struct {
	Holder    RowLockOwnerID
	HolderTag uint64
	Err       error
}

func (e *RowLockConflictError) Error() string { return e.Err.Error() }
func (e *RowLockConflictError) Unwrap() error { return e.Err }

// RowLockConflictHolder returns the holder a refused acquire named.
func RowLockConflictHolder(err error) (RowLockOwnerID, uint64, bool) {
	var conflict *RowLockConflictError
	if errors.As(err, &conflict) && conflict.Holder != (RowLockOwnerID{}) {
		return conflict.Holder, conflict.HolderTag, true
	}
	return RowLockOwnerID{}, 0, false
}

// conflictLocked builds the refusal for a conflict on slot. The slot's shard lock is held.
func conflictLocked(slot *rowLockSlot, requester RowLockOwnerID, refusal error) error {
	holder := slot.exclusive
	holderLease := slot.exclusiveLease
	if holder == requester {
		holder = RowLockOwnerID{}
		holderLease = nil
	}
	if holder == (RowLockOwnerID{}) {
		for i := range slot.shared {
			if slot.shared[i].owner != requester {
				holder = slot.shared[i].owner
				holderLease = slot.shared[i].lease
				break
			}
		}
	}
	if holder == (RowLockOwnerID{}) {
		return refusal
	}
	var tag uint64
	if holderLease != nil {
		tag = holderLease.tag
	}
	return &RowLockConflictError{Holder: holder, HolderTag: tag, Err: refusal}
}

func (m *RowLockManager) Acquire(
	ctx context.Context,
	group raftmember.GroupKey,
	term uint64,
	req ReplicatedRowLockRequest,
) (ReplicatedRowLockResultValue, error) {
	if m == nil || term == 0 {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	if err := ValidateReplicatedRowLockRequest(req); err != nil || req.Action != RowLockActionAcquire {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	if err := ctx.Err(); err != nil {
		return ReplicatedRowLockResultValue{}, err
	}

	leaseTTL := effectiveLeaseTTL(req.LeaseTTLMs)
	var waitDeadline time.Time
	if req.WaitMode == RowLockWaitBlock && req.WaitTimeoutMs > 0 {
		waitDeadline = m.now().Add(time.Duration(req.WaitTimeoutMs) * time.Millisecond)
	}

	var sortBuf [16]sortedLockKey
	sorted := sortRowLockKeys(req.Keys, sortBuf[:0])
	var shardMask uint16
	for i := range sorted {
		if !sorted[i].sameAsPrv {
			shardMask |= 1 << uint(hashRowLockKey(sorted[i].rel, sorted[i].key))
		}
	}
	firstShardIdx := bits.TrailingZeros16(shardMask)
	bitmapLen := (len(req.Keys) + 7) / 8
	bitmap := make([]byte, bitmapLen)

	gt := m.getOrCreateGroup(group, term)
	if gt.term.Load() > term {
		return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
	}

	var retiredBuf [8]*rowLockOwnerLease
	var blockersBuf [8]RowLockOwnerID
	waitExpired := false
	for {
		if err := ctx.Err(); err != nil {
			return ReplicatedRowLockResultValue{}, err
		}
		now := m.now()
		nowNs := timeToUnixNano(now)
		expiryNs := timeToUnixNano(now.Add(leaseTTL))
		lease := gt.getOrCreateOwnerLease(req.OwnerID, req.OwnerTS, req.OwnerTag, expiryNs)
		if lease.state.Load() > 0 && nowNs >= lease.expiresAt.Load() && uint16(lease.shardMask.Load()) != 0 {
			// Do not resurrect an owner's already-expired locks on other keys
			// by refreshing its lease on a new Acquire.
			m.releaseOwnerAll(gt, req.OwnerID)
			continue
		}

		gt.lockShards(shardMask)
		firstSh := &gt.shards[firstShardIdx]
		if firstSh.term < term {
			gt.unlockShards(shardMask)
			m.advanceGroupTerm(gt, term)
			continue
		}
		if firstSh.term > term {
			gt.unlockShards(shardMask)
			gt.tryRetireOwnerLease(lease)
			return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
		}

		retired := retiredBuf[:0]
		firstSh.opCounter++
		if firstSh.opCounter&rowLockLazySweepMask == 0 {
			for sm := shardMask; sm != 0; sm &= sm - 1 {
				sh := &gt.shards[bits.TrailingZeros16(sm)]
				before := sh.active.Load()
				_, retired = m.sweepExpiredInShardLocked(sh, nowNs, retired)
				if delta := sh.active.Load() - before; delta != 0 {
					gt.activeCount.Add(delta)
				}
			}
		}

		// Reap expired holders on every key in this batch first.
		for i := range sorted {
			if sorted[i].sameAsPrv {
				continue
			}
			sh := &gt.shards[hashRowLockKey(sorted[i].rel, sorted[i].key)]
			if relMap := sh.byRel[sorted[i].rel]; relMap != nil {
				if slotIdx, found := relMap.Get(sorted[i].key); found {
					before := sh.active.Load()
					retired = m.reapSlotExpiredInShardLocked(sh, slotIdx, nowNs, retired)
					if delta := sh.active.Load() - before; delta != 0 {
						gt.activeCount.Add(delta)
					}
				}
			}
		}

		if req.WaitMode == RowLockWaitSkipLocked {
			if !lease.tryAcquireRef() {
				gt.unlockShards(shardMask)
				gt.retireOwnerLeases(retired)
				continue
			}
			clear(bitmap)
			var acquired uint16
			var lastGranted bool
			grantedAny := false
			for i := range sorted {
				item := sorted[i]
				if item.sameAsPrv {
					if lastGranted {
						setBitmapBit(bitmap, item.origIndex)
						acquired++
					}
					continue
				}
				lastGranted = false
				sh := &gt.shards[hashRowLockKey(item.rel, item.key)]
				var slotIdx uint32
				var found bool
				if relMap := sh.byRel[item.rel]; relMap != nil {
					slotIdx, found = relMap.Get(item.key)
				}
				if found && !sh.slots[slotIdx].canAcquire(req.OwnerID, req.Strength) {
					continue
				}
				if !found {
					if gt.activeCount.Load() >= MaxRowLocksPerGroup || m.totalActive.Load() >= MaxRowLocksTotal {
						rem := lease.state.Add(-1)
						gt.unlockShards(shardMask)
						if rem == 0 {
							gt.tryRetireOwnerLease(lease)
						}
						gt.retireOwnerLeases(retired)
						return ReplicatedRowLockResultValue{}, ErrRowLockLimit
					}
				}
				if !grantedAny {
					lease.updateOnGrant(req.OwnerTS, expiryNs)
					grantedAny = true
				}
				m.grantKeyInShardLocked(gt, sh, lease, item.rel, item.key, req.Strength)
				setBitmapBit(bitmap, item.origIndex)
				acquired++
				lastGranted = true
			}
			rem := lease.state.Add(-1)
			active := rem > 0
			gt.unlockShards(shardMask)
			if rem == 0 {
				gt.tryRetireOwnerLease(lease)
			}
			gt.retireOwnerLeases(retired)
			return ReplicatedRowLockResultValue{
				OwnerActive:    active,
				Term:           term,
				KeyCount:       uint16(len(req.Keys)),
				AcquiredCount:  acquired,
				AcquiredBitmap: bitmap,
			}, nil
		}

		// All-or-nothing check for Block and NoWait modes.
		var conflictSlot *rowLockSlot
		newSlots := int64(0)
		for i := range sorted {
			item := sorted[i]
			if item.sameAsPrv {
				continue
			}
			sh := &gt.shards[hashRowLockKey(item.rel, item.key)]
			var slotIdx uint32
			var found bool
			if relMap := sh.byRel[item.rel]; relMap != nil {
				slotIdx, found = relMap.Get(item.key)
			}
			if !found {
				newSlots++
				continue
			}
			if slot := &sh.slots[slotIdx]; !slot.canAcquire(req.OwnerID, req.Strength) {
				conflictSlot = slot
				break
			}
		}

		if conflictSlot == nil {
			if newSlots > 0 &&
				(gt.activeCount.Load()+newSlots > MaxRowLocksPerGroup || m.totalActive.Load()+newSlots > MaxRowLocksTotal) {
				gt.unlockShards(shardMask)
				gt.tryRetireOwnerLease(lease)
				gt.retireOwnerLeases(retired)
				return ReplicatedRowLockResultValue{}, ErrRowLockLimit
			}
			if !lease.tryAcquireRef() {
				gt.unlockShards(shardMask)
				gt.retireOwnerLeases(retired)
				continue
			}
			lease.updateOnGrant(req.OwnerTS, expiryNs)
			for i := range sorted {
				item := sorted[i]
				if !item.sameAsPrv {
					sh := &gt.shards[hashRowLockKey(item.rel, item.key)]
					m.grantKeyInShardLocked(gt, sh, lease, item.rel, item.key, req.Strength)
				}
				setBitmapBit(bitmap, item.origIndex)
			}
			rem := lease.state.Add(-1)
			gt.unlockShards(shardMask)
			if rem == 0 {
				gt.tryRetireOwnerLease(lease)
			}
			gt.retireOwnerLeases(retired)
			return ReplicatedRowLockResultValue{
				OwnerActive:    true,
				Term:           term,
				KeyCount:       uint16(len(req.Keys)),
				AcquiredCount:  uint16(len(req.Keys)),
				AcquiredBitmap: bitmap,
			}, nil
		}

		// Conflict found.
		if req.WaitMode == RowLockWaitNoWait {
			err := conflictLocked(conflictSlot, req.OwnerID, ErrRowLocked)
			gt.unlockShards(shardMask)
			gt.tryRetireOwnerLease(lease)
			gt.retireOwnerLeases(retired)
			return ReplicatedRowLockResultValue{}, err
		}
		blockers := collectBlockers(req.OwnerID, conflictSlot, req.Strength, blockersBuf[:0])
		if gt.wouldCycle(req.OwnerID, blockers) {
			err := conflictLocked(conflictSlot, req.OwnerID, ErrRowLockDeadlock)
			gt.unlockShards(shardMask)
			gt.tryRetireOwnerLease(lease)
			gt.retireOwnerLeases(retired)
			return ReplicatedRowLockResultValue{}, err
		}
		if req.HasPriorLocks || lease.state.Load() > 0 {
			if waitDieMustAbortLocked(req.OwnerID, req.OwnerTS, req.Strength, conflictSlot) {
				err := conflictLocked(conflictSlot, req.OwnerID, ErrRowLockDeadlock)
				gt.unlockShards(shardMask)
				gt.tryRetireOwnerLease(lease)
				gt.retireOwnerLeases(retired)
				return ReplicatedRowLockResultValue{}, err
			}
		}
		if waitExpired || !waitDeadline.IsZero() && !now.Before(waitDeadline) {
			err := conflictLocked(conflictSlot, req.OwnerID, ErrRowLocked)
			gt.unlockShards(shardMask)
			gt.tryRetireOwnerLease(lease)
			gt.retireOwnerLeases(retired)
			return ReplicatedRowLockResultValue{}, err
		}

		gt.setWaitingOn(req.OwnerID, blockers)
		ch := conflictSlot.ensureWaitCh()
		earliestExpiry := earliestConflictExpiryLocked(req.OwnerID, conflictSlot)
		gt.unlockShards(shardMask)
		gt.retireOwnerLeases(retired)

		timedOut, ctxErr := waitLockSignal(ctx, ch, now, waitDeadline, earliestExpiry)

		gt.clearWaitingOn(req.OwnerID)
		if gt.term.Load() != term {
			gt.tryRetireOwnerLease(lease)
			return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
		}
		if ctxErr != nil {
			gt.tryRetireOwnerLease(lease)
			return ReplicatedRowLockResultValue{}, ctxErr
		}
		waitExpired = waitExpired || timedOut
	}
}

// Release releases either all locks held by ownerID (when len(keys) == 0) or
// only the listed keys on (group, term).
func (m *RowLockManager) Release(
	group raftmember.GroupKey,
	term uint64,
	ownerID RowLockOwnerID,
	keys []ReplicatedRowLockKey,
) (ReplicatedRowLockResultValue, error) {
	if m == nil || term == 0 || ownerID == (RowLockOwnerID{}) {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	if m.totalActive.Load() == 0 {
		return ReplicatedRowLockResultValue{Term: term}, nil
	}
	gt := m.getGroup(group)
	if gt == nil {
		return ReplicatedRowLockResultValue{Term: term}, nil
	}
	if cur := gt.term.Load(); cur < term {
		m.advanceGroupTerm(gt, term)
		return ReplicatedRowLockResultValue{Term: term}, nil
	} else if cur > term {
		return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
	}
	if len(keys) == 0 {
		m.releaseOwnerAll(gt, ownerID)
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term}, nil
	}
	var shardMask uint16
	for i := range keys {
		if keys[i].Relation != 0 && keys[i].Relation <= replication.MaxRelationID {
			shardMask |= 1 << uint(hashRowLockKey(keys[i].Relation, keys[i].Key))
		}
	}
	if shardMask == 0 {
		return ReplicatedRowLockResultValue{OwnerActive: gt.ownerHasLocks(ownerID), Term: term}, nil
	}
	var retiredBuf [4]*rowLockOwnerLease
	firstIdx := bits.TrailingZeros16(shardMask)
	gt.lockShards(shardMask)
	if gt.shards[firstIdx].term < term {
		gt.unlockShards(shardMask)
		m.advanceGroupTerm(gt, term)
		return ReplicatedRowLockResultValue{Term: term}, nil
	}
	if gt.shards[firstIdx].term > term {
		gt.unlockShards(shardMask)
		return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
	}
	_, retired := m.releaseOwnerKeysInShardsLocked(gt, ownerID, keys, retiredBuf[:0])
	gt.unlockShards(shardMask)
	gt.retireOwnerLeases(retired)
	return ReplicatedRowLockResultValue{
		OwnerActive: gt.ownerHasLocks(ownerID),
		Term:        term,
	}, nil
}

// ReleaseAll releases every lock held by ownerID on (group, term). Used after
// Raft Apply settles a terminal transaction command.
func (m *RowLockManager) ReleaseAll(group raftmember.GroupKey, term uint64, ownerID RowLockOwnerID) {
	if m == nil || ownerID == (RowLockOwnerID{}) || m.totalActive.Load() == 0 {
		return
	}
	gt := m.getGroup(group)
	if gt == nil || gt.activeCount.Load() == 0 {
		return
	}
	cur := gt.term.Load()
	if term != 0 && cur < term {
		m.advanceGroupTerm(gt, term)
		return
	}
	if term != 0 && cur != term {
		return
	}
	m.releaseOwnerAll(gt, ownerID)
}

// Renew extends ownerID's lock lease on (group, term) in O(1) without locking
// any key shard.
func (m *RowLockManager) Renew(
	group raftmember.GroupKey,
	term uint64,
	ownerID RowLockOwnerID,
	leaseTTLMs uint32,
) (ReplicatedRowLockResultValue, error) {
	if m == nil || term == 0 || ownerID == (RowLockOwnerID{}) {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	gt := m.getGroup(group)
	if gt == nil {
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term}, nil
	}
	if cur := gt.term.Load(); cur < term {
		m.advanceGroupTerm(gt, term)
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term}, nil
	} else if cur > term {
		return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
	}
	now := m.now()
	nowNs := timeToUnixNano(now)
	l := gt.lookupOwnerLease(ownerID)
	if l == nil || l.state.Load() <= 0 {
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term}, nil
	}
	if nowNs >= l.expiresAt.Load() {
		m.releaseOwnerAll(gt, ownerID)
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term}, nil
	}
	l.expiresAt.Store(timeToUnixNano(now.Add(effectiveLeaseTTL(leaseTTLMs))))
	return ReplicatedRowLockResultValue{OwnerActive: true, Term: term}, nil
}

// Verify checks whether ownerID still holds active locks on (group, term) and
// returns a bitmap indicating which requested keys remain held.
func (m *RowLockManager) Verify(
	group raftmember.GroupKey,
	term uint64,
	ownerID RowLockOwnerID,
	keys []ReplicatedRowLockKey,
) (ReplicatedRowLockResultValue, error) {
	if m == nil || term == 0 || ownerID == (RowLockOwnerID{}) || len(keys) > MaxReplicatedRowLockKeys {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	gt := m.getGroup(group)
	if gt == nil {
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term, KeyCount: uint16(len(keys))}, nil
	}
	if cur := gt.term.Load(); cur < term {
		m.advanceGroupTerm(gt, term)
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term, KeyCount: uint16(len(keys))}, nil
	} else if cur > term {
		return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
	}
	nowNs := timeToUnixNano(m.now())
	l := gt.lookupOwnerLease(ownerID)
	if l == nil || l.state.Load() <= 0 {
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term, KeyCount: uint16(len(keys))}, nil
	}
	if nowNs >= l.expiresAt.Load() {
		m.releaseOwnerAll(gt, ownerID)
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term, KeyCount: uint16(len(keys))}, nil
	}
	var bitmap []byte
	var held uint16
	if len(keys) > 0 {
		var shardMask uint16
		for i := range keys {
			if keys[i].Relation != 0 && keys[i].Relation <= replication.MaxRelationID {
				shardMask |= 1 << uint(hashRowLockKey(keys[i].Relation, keys[i].Key))
			}
		}
		bitmap = make([]byte, (len(keys)+7)/8)
		if shardMask != 0 {
			firstIdx := bits.TrailingZeros16(shardMask)
			gt.lockShards(shardMask)
			if gt.shards[firstIdx].term < term {
				gt.unlockShards(shardMask)
				m.advanceGroupTerm(gt, term)
				return ReplicatedRowLockResultValue{OwnerActive: false, Term: term, KeyCount: uint16(len(keys))}, nil
			}
			if gt.shards[firstIdx].term > term {
				gt.unlockShards(shardMask)
				return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
			}
			for i, k := range keys {
				if k.Relation == 0 || k.Relation > replication.MaxRelationID {
					continue
				}
				sh := &gt.shards[hashRowLockKey(k.Relation, k.Key)]
				if relMap := sh.byRel[k.Relation]; relMap != nil {
					if slotIdx, found := relMap.Get(k.Key); found && sh.slots[slotIdx].heldBy(ownerID) {
						setBitmapBit(bitmap, i)
						held++
					}
				}
			}
			gt.unlockShards(shardMask)
		}
	}
	return ReplicatedRowLockResultValue{
		OwnerActive:    true,
		Term:           term,
		KeyCount:       uint16(len(keys)),
		AcquiredCount:  held,
		AcquiredBitmap: bitmap,
	}, nil
}

// GateWrite checks every mutating key in view.RelationBatches() against active
// row locks held by owners other than proposerOwnerID on (group, term).
//
// When no row locks are active on the server (or on group), GateWrite returns
// immediately after an atomic load with 0 B/op and 0 allocs/op.
// Read-only check mutations (MutationCheckDigestEqual, MutationCheckAbsent) do
// not conflict with row locks.
func (m *RowLockManager) GateWrite(
	ctx context.Context,
	group raftmember.GroupKey,
	term uint64,
	proposerOwnerID RowLockOwnerID,
	view replication.CommandView,
	waitTimeout time.Duration,
) error {
	if m == nil || m.totalActive.Load() == 0 {
		return nil
	}
	gt := m.getGroup(group)
	if gt == nil || gt.activeCount.Load() == 0 {
		return nil
	}

	var shardMask uint16
	var singleRel replication.RelationID
	var singleKey []byte
	mutCount := 0
	for relIt := view.RelationBatches(); relIt.Next(); {
		batch := relIt.Batch()
		if batch.Relation == 0 || batch.Relation > replication.MaxRelationID {
			continue
		}
		for mutIt := batch.Mutations(); mutIt.Next(); {
			mut := mutIt.Mutation()
			if mut.Kind == replication.MutationCheckDigestEqual || mut.Kind == replication.MutationCheckAbsent {
				continue
			}
			shardMask |= 1 << uint(hashRowLockKey(batch.Relation, mut.Key))
			if mutCount == 0 {
				singleRel = batch.Relation
				singleKey = mut.Key
			}
			mutCount++
		}
	}
	if shardMask == 0 {
		return nil
	}
	firstIdx := bits.TrailingZeros16(shardMask)
	isSingle := mutCount == 1

	var waitDeadline time.Time
	deadlineInit := false
	var retiredBuf [4]*rowLockOwnerLease
	var blockersBuf [8]RowLockOwnerID

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		gt.lockShards(shardMask)
		if term != 0 {
			if gt.shards[firstIdx].term < term {
				gt.unlockShards(shardMask)
				m.advanceGroupTerm(gt, term)
				return nil
			}
			if gt.shards[firstIdx].term > term {
				gt.unlockShards(shardMask)
				return ErrRowLockStaleTerm
			}
		}
		if gt.activeCount.Load() == 0 {
			gt.unlockShards(shardMask)
			return nil
		}

		var conflictSlot *rowLockSlot
		var now time.Time
		var nowNs int64
		nowInit := false
		retired := retiredBuf[:0]

		if isSingle {
			sh := &gt.shards[firstIdx]
			if relMap := sh.byRel[singleRel]; relMap != nil && relMap.Len() > 0 {
				if slotIdx, found := relMap.Get(singleKey); found {
					slot := &sh.slots[slotIdx]
					if slot.conflictsWithWrite(proposerOwnerID) {
						now = m.now()
						nowNs = timeToUnixNano(now)
						nowInit = true
						before := sh.active.Load()
						retired = m.reapSlotExpiredInShardLocked(sh, slotIdx, nowNs, retired)
						if delta := sh.active.Load() - before; delta != 0 {
							gt.activeCount.Add(delta)
						}
						if sh.slots[slotIdx].conflictsWithWrite(proposerOwnerID) {
							conflictSlot = &sh.slots[slotIdx]
						}
					}
				}
			}
		} else {
			for relIt := view.RelationBatches(); relIt.Next(); {
				batch := relIt.Batch()
				if batch.Relation == 0 || batch.Relation > replication.MaxRelationID {
					continue
				}
				for mutIt := batch.Mutations(); mutIt.Next(); {
					mut := mutIt.Mutation()
					if mut.Kind == replication.MutationCheckDigestEqual || mut.Kind == replication.MutationCheckAbsent {
						continue
					}
					sh := &gt.shards[hashRowLockKey(batch.Relation, mut.Key)]
					relMap := sh.byRel[batch.Relation]
					if relMap == nil || relMap.Len() == 0 {
						continue
					}
					slotIdx, found := relMap.Get(mut.Key)
					if !found || !sh.slots[slotIdx].conflictsWithWrite(proposerOwnerID) {
						continue
					}
					if !nowInit {
						now = m.now()
						nowNs = timeToUnixNano(now)
						nowInit = true
					}
					before := sh.active.Load()
					retired = m.reapSlotExpiredInShardLocked(sh, slotIdx, nowNs, retired)
					if delta := sh.active.Load() - before; delta != 0 {
						gt.activeCount.Add(delta)
					}
					if sh.slots[slotIdx].conflictsWithWrite(proposerOwnerID) {
						conflictSlot = &sh.slots[slotIdx]
						break
					}
				}
				if conflictSlot != nil {
					break
				}
			}
		}

		if conflictSlot == nil {
			gt.unlockShards(shardMask)
			if len(retired) > 0 {
				gt.retireOwnerLeases(retired)
			}
			return nil
		}

		// Conflict with another active lock holder!
		var blockers []RowLockOwnerID
		if proposerOwnerID != (RowLockOwnerID{}) {
			blockers = collectBlockers(proposerOwnerID, conflictSlot, RowLockStrengthUpdate, blockersBuf[:0])
			if gt.wouldCycle(proposerOwnerID, blockers) {
				gt.unlockShards(shardMask)
				gt.retireOwnerLeases(retired)
				return ErrRowLockDeadlock
			}
			if l := gt.lookupOwnerLease(proposerOwnerID); l != nil && l.state.Load() > 0 {
				if waitDieMustAbortLocked(proposerOwnerID, l.ts.Load(), RowLockStrengthUpdate, conflictSlot) {
					gt.unlockShards(shardMask)
					gt.retireOwnerLeases(retired)
					return ErrRowLockDeadlock
				}
			}
		}

		if !nowInit {
			now = m.now()
		}
		if !deadlineInit && waitTimeout > 0 {
			waitDeadline = now.Add(waitTimeout)
			deadlineInit = true
		}
		if !waitDeadline.IsZero() && !now.Before(waitDeadline) {
			gt.unlockShards(shardMask)
			gt.retireOwnerLeases(retired)
			return ErrRowLocked
		}

		if proposerOwnerID != (RowLockOwnerID{}) {
			gt.setWaitingOn(proposerOwnerID, blockers)
		}
		ch := conflictSlot.ensureWaitCh()
		earliestExpiry := earliestConflictExpiryLocked(proposerOwnerID, conflictSlot)
		gt.unlockShards(shardMask)
		gt.retireOwnerLeases(retired)

		timedOut, ctxErr := waitLockSignal(ctx, ch, now, waitDeadline, earliestExpiry)

		if proposerOwnerID != (RowLockOwnerID{}) {
			gt.clearWaitingOn(proposerOwnerID)
		}
		if ctxErr != nil {
			return ctxErr
		}
		if timedOut {
			return ErrRowLocked
		}
	}
}
