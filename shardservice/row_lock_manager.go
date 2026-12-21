package shardservice

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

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

	// MaxRowLockLeaseTTL caps a single row-lock lease duration.
	MaxRowLockLeaseTTL = 5 * time.Minute

	// MaxRowLockWaitTimeout caps a single blocking lock acquisition wait.
	MaxRowLockWaitTimeout = 5 * time.Minute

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
	if time.Duration(req.LeaseTTLMs)*time.Millisecond > MaxRowLockLeaseTTL {
		return ErrRowLockInvalid
	}
	if time.Duration(req.WaitTimeoutMs)*time.Millisecond > MaxRowLockWaitTimeout {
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

type rowLockHolder struct {
	owner    RowLockOwnerID
	strength RowLockStrength
}

type rowLockSlot struct {
	exclusive    RowLockOwnerID
	exclusiveStr RowLockStrength
	shared       []rowLockHolder
	waitCh       chan struct{}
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

type ownerLockRef struct {
	rel replication.RelationID
	key string
}

type rowLockOwnerState struct {
	id        RowLockOwnerID
	ts        uint64
	tag       uint64
	expiresAt time.Time
	locks     []ownerLockRef
}

type groupLockTable struct {
	mu          sync.Mutex
	term        uint64
	activeCount atomic.Int64
	opCounter   uint64
	// Dense array indexed by RelationID [1..MaxRelationID] so GateWrite and
	// point lookups use Go's zero-alloc map[string] lookup with string([]byte).
	byRel     [replication.MaxRelationID + 1]map[string]*rowLockSlot
	owners    map[RowLockOwnerID]*rowLockOwnerState
	waitingOn map[RowLockOwnerID][]RowLockOwnerID
}

// RowLockManager manages in-memory, Raft-term-fenced pessimistic row locks on
// one ReplicatedServer shard process.
//
// When no row locks are active, GateWrite performs a single atomic load and
// allocates zero bytes (0 B/op, 0 allocs/op).
type RowLockManager struct {
	totalActive atomic.Int64
	groupsMu    sync.RWMutex
	groups      map[raftmember.GroupKey]*groupLockTable
	nowFn       func() time.Time
}

// NewRowLockManager creates a new shard-leader RowLockManager.
func NewRowLockManager() *RowLockManager {
	return &RowLockManager{
		groups: make(map[raftmember.GroupKey]*groupLockTable),
	}
}

// SetClock overrides the clock used for lease expiry (intended for tests).
func (m *RowLockManager) SetClock(nowFn func() time.Time) {
	if m == nil {
		return
	}
	m.groupsMu.Lock()
	m.nowFn = nowFn
	m.groupsMu.Unlock()
}

func (m *RowLockManager) now() time.Time {
	if m != nil && m.nowFn != nil {
		return m.nowFn()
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
	m.groupsMu.RLock()
	gt := m.groups[group]
	m.groupsMu.RUnlock()
	return gt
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
	gt := &groupLockTable{
		term:      term,
		owners:    make(map[RowLockOwnerID]*rowLockOwnerState),
		waitingOn: make(map[RowLockOwnerID][]RowLockOwnerID),
	}
	m.groups[group] = gt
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
	gt.mu.Lock()
	m.dropAllLocked(gt, gt.term+1)
	gt.mu.Unlock()
}

// DropBelowTerm immediately drops all locks on group if its stored term is
// strictly below newTerm.
func (m *RowLockManager) DropBelowTerm(group raftmember.GroupKey, newTerm uint64) {
	if m == nil || newTerm == 0 {
		return
	}
	gt := m.getGroup(group)
	if gt == nil {
		return
	}
	gt.mu.Lock()
	if gt.term < newTerm {
		m.dropAllLocked(gt, newTerm)
	}
	gt.mu.Unlock()
}

func (m *RowLockManager) dropAllLocked(gt *groupLockTable, nextTerm uint64) {
	for rel := range gt.byRel {
		for _, slot := range gt.byRel[rel] {
			slot.notifyWaiters()
		}
		gt.byRel[rel] = nil
	}
	clear(gt.owners)
	clear(gt.waitingOn)
	if prev := gt.activeCount.Swap(0); prev != 0 {
		m.totalActive.Add(-prev)
	}
	gt.term = nextTerm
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
	d := time.Duration(ms) * time.Millisecond
	if d > MaxRowLockLeaseTTL {
		return MaxRowLockLeaseTTL
	}
	return d
}

// ReapExpired sweeps all expired lock owners across all shard groups at now
// and returns the number of expired owners reclaimed.
func (m *RowLockManager) ReapExpired(now time.Time) int {
	if m == nil || m.totalActive.Load() == 0 {
		return 0
	}
	if now.IsZero() {
		now = m.now()
	}
	m.groupsMu.RLock()
	groups := make([]*groupLockTable, 0, len(m.groups))
	for _, gt := range m.groups {
		groups = append(groups, gt)
	}
	m.groupsMu.RUnlock()

	reaped := 0
	for _, gt := range groups {
		gt.mu.Lock()
		reaped += m.sweepExpiredLocked(gt, now)
		gt.mu.Unlock()
	}
	return reaped
}

func (m *RowLockManager) sweepExpiredLocked(gt *groupLockTable, now time.Time) int {
	if len(gt.owners) == 0 {
		return 0
	}
	reaped := 0
	for id, st := range gt.owners {
		if !now.Before(st.expiresAt) {
			m.releaseOwnerAllLocked(gt, id)
			reaped++
		}
	}
	return reaped
}

func (m *RowLockManager) reapSlotExpiredLocked(gt *groupLockTable, slot *rowLockSlot, now time.Time) {
	if slot == nil {
		return
	}
	if slot.exclusive != (RowLockOwnerID{}) {
		if st := gt.owners[slot.exclusive]; st == nil || !now.Before(st.expiresAt) {
			m.releaseOwnerAllLocked(gt, slot.exclusive)
		}
	}
	// Copy-free backward loop because releasing an owner mutates slot.shared.
	for i := len(slot.shared) - 1; i >= 0; i-- {
		if i >= len(slot.shared) {
			continue
		}
		h := slot.shared[i].owner
		if st := gt.owners[h]; st == nil || !now.Before(st.expiresAt) {
			m.releaseOwnerAllLocked(gt, h)
		}
	}
}

func (m *RowLockManager) releaseOwnerAllLocked(gt *groupLockTable, owner RowLockOwnerID) int {
	st, ok := gt.owners[owner]
	if !ok {
		return 0
	}
	released := 0
	for _, ref := range st.locks {
		relMap := gt.byRel[ref.rel]
		if relMap == nil {
			continue
		}
		slot := relMap[ref.key]
		if slot == nil {
			continue
		}
		changed := false
		if slot.exclusive == owner {
			slot.exclusive = RowLockOwnerID{}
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
				delete(relMap, ref.key)
				gt.activeCount.Add(-1)
				m.totalActive.Add(-1)
			}
		}
	}
	delete(gt.owners, owner)
	delete(gt.waitingOn, owner)
	return released
}

func (m *RowLockManager) releaseOwnerKeysLocked(gt *groupLockTable, owner RowLockOwnerID, keys []ReplicatedRowLockKey) int {
	st, ok := gt.owners[owner]
	if !ok {
		return 0
	}
	released := 0
	for _, k := range keys {
		if k.Relation == 0 || k.Relation > replication.MaxRelationID {
			continue
		}
		relMap := gt.byRel[k.Relation]
		if relMap == nil {
			continue
		}
		slot := relMap[string(k.Key)]
		if slot == nil {
			continue
		}
		changed := false
		if slot.exclusive == owner {
			slot.exclusive = RowLockOwnerID{}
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
				delete(relMap, string(k.Key))
				gt.activeCount.Add(-1)
				m.totalActive.Add(-1)
			}
			// Remove from st.locks.
			for j := len(st.locks) - 1; j >= 0; j-- {
				if st.locks[j].rel == k.Relation && len(st.locks[j].key) == len(k.Key) && st.locks[j].key == string(k.Key) {
					last := len(st.locks) - 1
					st.locks[j] = st.locks[last]
					st.locks[last] = ownerLockRef{}
					st.locks = st.locks[:last]
					break
				}
			}
		}
	}
	if len(st.locks) == 0 {
		delete(gt.owners, owner)
		delete(gt.waitingOn, owner)
	}
	return released
}

func (m *RowLockManager) grantKeyLocked(
	gt *groupLockTable,
	owner *rowLockOwnerState,
	rel replication.RelationID,
	key []byte,
	strength RowLockStrength,
) {
	relMap := gt.byRel[rel]
	if relMap == nil {
		relMap = make(map[string]*rowLockSlot, 16)
		gt.byRel[rel] = relMap
	}
	slot := relMap[string(key)]
	if slot == nil {
		keyStr := string(key)
		slot = &rowLockSlot{}
		relMap[keyStr] = slot
		gt.activeCount.Add(1)
		m.totalActive.Add(1)
		if strength.isExclusive() {
			slot.exclusive = owner.id
			slot.exclusiveStr = strength
		} else {
			slot.shared = append(slot.shared, rowLockHolder{owner: owner.id, strength: strength})
		}
		owner.locks = append(owner.locks, ownerLockRef{rel: rel, key: keyStr})
		return
	}
	if strength.isExclusive() {
		if slot.exclusive == owner.id {
			if strength > slot.exclusiveStr {
				slot.exclusiveStr = strength
			}
			return
		}
		// Move owner's own shared lock, if any, to the exclusive class;
		// other owners' compatible FOR KEY SHARE locks stay.
		hadShared := false
		if idx := slot.sharedIndex(owner.id); idx >= 0 {
			hadShared = true
			last := len(slot.shared) - 1
			slot.shared[idx] = slot.shared[last]
			slot.shared[last] = rowLockHolder{}
			slot.shared = slot.shared[:last]
		}
		slot.exclusive = owner.id
		slot.exclusiveStr = strength
		if !hadShared {
			owner.locks = append(owner.locks, ownerLockRef{rel: rel, key: string(key)})
		}
		return
	}
	// Shared acquisition.
	if slot.exclusive == owner.id {
		// Re-entrant weaker lock preserves existing exclusive lock.
		return
	}
	if idx := slot.sharedIndex(owner.id); idx >= 0 {
		if strength > slot.shared[idx].strength {
			slot.shared[idx].strength = strength
		}
		return
	}
	slot.shared = append(slot.shared, rowLockHolder{owner: owner.id, strength: strength})
	owner.locks = append(owner.locks, ownerLockRef{rel: rel, key: string(key)})
}

func (gt *groupLockTable) ownerHasLocksLocked(owner RowLockOwnerID) bool {
	if owner == (RowLockOwnerID{}) {
		return false
	}
	st := gt.owners[owner]
	return st != nil && len(st.locks) > 0
}

func (gt *groupLockTable) setWaitingOnLocked(waiter RowLockOwnerID, slot *rowLockSlot, strength RowLockStrength) {
	if waiter == (RowLockOwnerID{}) || slot == nil {
		return
	}
	edges := gt.waitingOn[waiter][:0]
	if blocks(slot.exclusive, waiter, slot.exclusiveStr, strength) {
		edges = append(edges, slot.exclusive)
	}
	for i := range slot.shared {
		if h := slot.shared[i]; blocks(h.owner, waiter, h.strength, strength) {
			edges = append(edges, h.owner)
		}
	}
	if len(edges) == 0 {
		delete(gt.waitingOn, waiter)
		return
	}
	gt.waitingOn[waiter] = edges
}

func (gt *groupLockTable) clearWaitingOnLocked(waiter RowLockOwnerID) {
	if waiter == (RowLockOwnerID{}) {
		return
	}
	delete(gt.waitingOn, waiter)
}

// wouldCycleLocked returns true if any conflicting holder on slot transitively
// waits on waiter in gt.waitingOn. Uses stack buffers to stay zero-alloc for
// graphs up to 32 nodes.
func (gt *groupLockTable) wouldCycleLocked(waiter RowLockOwnerID, slot *rowLockSlot, strength RowLockStrength) bool {
	if waiter == (RowLockOwnerID{}) || slot == nil || len(gt.waitingOn) == 0 {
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

	if blocks(slot.exclusive, waiter, slot.exclusiveStr, strength) {
		push(slot.exclusive)
	}
	for i := range slot.shared {
		if h := slot.shared[i]; blocks(h.owner, waiter, h.strength, strength) {
			push(h.owner)
		}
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
func (gt *groupLockTable) waitDieMustAbortLocked(
	requesterID RowLockOwnerID,
	requesterTS uint64,
	slot *rowLockSlot,
) bool {
	if slot == nil {
		return false
	}
	checkHolder := func(holderID RowLockOwnerID) bool {
		if holderID == (RowLockOwnerID{}) || holderID == requesterID {
			return false
		}
		var holderTS uint64
		if st := gt.owners[holderID]; st != nil {
			holderTS = st.ts
		}
		return ownerOlder(holderTS, holderID, requesterTS, requesterID)
	}
	if checkHolder(slot.exclusive) {
		return true
	}
	for i := range slot.shared {
		if checkHolder(slot.shared[i].owner) {
			return true
		}
	}
	return false
}

func (gt *groupLockTable) earliestConflictExpiryLocked(requester RowLockOwnerID, slot *rowLockSlot) time.Time {
	var earliest time.Time
	observe := func(holder RowLockOwnerID) {
		if holder == (RowLockOwnerID{}) || holder == requester {
			return
		}
		st := gt.owners[holder]
		if st == nil {
			return
		}
		if earliest.IsZero() || st.expiresAt.Before(earliest) {
			earliest = st.expiresAt
		}
	}
	observe(slot.exclusive)
	for i := range slot.shared {
		observe(slot.shared[i].owner)
	}
	return earliest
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

// conflictLocked builds the refusal for a conflict on slot. gt.mu is held.
func (gt *groupLockTable) conflictLocked(slot *rowLockSlot, requester RowLockOwnerID, refusal error) error {
	holder := slot.exclusive
	if holder == requester {
		holder = RowLockOwnerID{}
	}
	if holder == (RowLockOwnerID{}) {
		for i := range slot.shared {
			if slot.shared[i].owner != requester {
				holder = slot.shared[i].owner
				break
			}
		}
	}
	if holder == (RowLockOwnerID{}) {
		return refusal
	}
	var tag uint64
	if st := gt.owners[holder]; st != nil {
		tag = st.tag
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
	bitmapLen := (len(req.Keys) + 7) / 8
	bitmap := make([]byte, bitmapLen)

	gt := m.getOrCreateGroup(group, term)

	waitExpired := false
	for {
		if err := ctx.Err(); err != nil {
			return ReplicatedRowLockResultValue{}, err
		}
		gt.mu.Lock()
		if gt.term < term {
			m.dropAllLocked(gt, term)
		} else if gt.term > term {
			gt.mu.Unlock()
			return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
		}
		now := m.now()
		gt.opCounter++
		if gt.opCounter&rowLockLazySweepMask == 0 {
			m.sweepExpiredLocked(gt, now)
		}

		// Reap expired holders on every key in this batch first.
		for i := range sorted {
			if sorted[i].sameAsPrv {
				continue
			}
			if relMap := gt.byRel[sorted[i].rel]; relMap != nil {
				if slot := relMap[string(sorted[i].key)]; slot != nil {
					m.reapSlotExpiredLocked(gt, slot, now)
				}
			}
		}

		if req.WaitMode == RowLockWaitSkipLocked {
			clear(bitmap)
			var acquired uint16
			owner := gt.owners[req.OwnerID]
			ensureOwner := func() *rowLockOwnerState {
				if owner == nil {
					owner = &rowLockOwnerState{
						id:        req.OwnerID,
						ts:        req.OwnerTS,
						tag:       req.OwnerTag,
						expiresAt: now.Add(leaseTTL),
					}
					gt.owners[req.OwnerID] = owner
				} else {
					if owner.ts == 0 || (req.OwnerTS != 0 && req.OwnerTS < owner.ts) {
						owner.ts = req.OwnerTS
					}
					owner.expiresAt = now.Add(leaseTTL)
				}
				return owner
			}

			var lastGranted bool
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
				var slot *rowLockSlot
				if relMap := gt.byRel[item.rel]; relMap != nil {
					slot = relMap[string(item.key)]
				}
				if slot != nil && !slot.canAcquire(req.OwnerID, req.Strength) {
					continue
				}
				if slot == nil {
					if gt.activeCount.Load() >= MaxRowLocksPerGroup || m.totalActive.Load() >= MaxRowLocksTotal {
						gt.mu.Unlock()
						return ReplicatedRowLockResultValue{}, ErrRowLockLimit
					}
				}
				m.grantKeyLocked(gt, ensureOwner(), item.rel, item.key, req.Strength)
				setBitmapBit(bitmap, item.origIndex)
				acquired++
				lastGranted = true
			}
			active := gt.owners[req.OwnerID] != nil
			gt.mu.Unlock()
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
			var slot *rowLockSlot
			if relMap := gt.byRel[item.rel]; relMap != nil {
				slot = relMap[string(item.key)]
			}
			if slot == nil {
				newSlots++
				continue
			}
			if !slot.canAcquire(req.OwnerID, req.Strength) {
				conflictSlot = slot
				break
			}
		}

		if conflictSlot == nil {
			if newSlots > 0 &&
				(gt.activeCount.Load()+newSlots > MaxRowLocksPerGroup || m.totalActive.Load()+newSlots > MaxRowLocksTotal) {
				gt.mu.Unlock()
				return ReplicatedRowLockResultValue{}, ErrRowLockLimit
			}
			owner := gt.owners[req.OwnerID]
			if owner == nil {
				owner = &rowLockOwnerState{
					id:        req.OwnerID,
					ts:        req.OwnerTS,
					tag:       req.OwnerTag,
					expiresAt: now.Add(leaseTTL),
				}
				gt.owners[req.OwnerID] = owner
			} else {
				if owner.ts == 0 || (req.OwnerTS != 0 && req.OwnerTS < owner.ts) {
					owner.ts = req.OwnerTS
				}
				owner.expiresAt = now.Add(leaseTTL)
			}
			for i := range sorted {
				item := sorted[i]
				if !item.sameAsPrv {
					m.grantKeyLocked(gt, owner, item.rel, item.key, req.Strength)
				}
				setBitmapBit(bitmap, item.origIndex)
			}
			gt.mu.Unlock()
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
			err := gt.conflictLocked(conflictSlot, req.OwnerID, ErrRowLocked)
			gt.mu.Unlock()
			return ReplicatedRowLockResultValue{}, err
		}
		if gt.wouldCycleLocked(req.OwnerID, conflictSlot, req.Strength) {
			err := gt.conflictLocked(conflictSlot, req.OwnerID, ErrRowLockDeadlock)
			gt.mu.Unlock()
			return ReplicatedRowLockResultValue{}, err
		}
		if req.HasPriorLocks || gt.ownerHasLocksLocked(req.OwnerID) {
			if gt.waitDieMustAbortLocked(req.OwnerID, req.OwnerTS, conflictSlot) {
				err := gt.conflictLocked(conflictSlot, req.OwnerID, ErrRowLockDeadlock)
				gt.mu.Unlock()
				return ReplicatedRowLockResultValue{}, err
			}
		}
		if waitExpired || !waitDeadline.IsZero() && !now.Before(waitDeadline) {
			err := gt.conflictLocked(conflictSlot, req.OwnerID, ErrRowLocked)
			gt.mu.Unlock()
			return ReplicatedRowLockResultValue{}, err
		}

		gt.setWaitingOnLocked(req.OwnerID, conflictSlot, req.Strength)
		ch := conflictSlot.ensureWaitCh()
		earliestExpiry := gt.earliestConflictExpiryLocked(req.OwnerID, conflictSlot)
		gt.mu.Unlock()

		timedOut, ctxErr := waitLockSignal(ctx, ch, now, waitDeadline, earliestExpiry)

		gt.mu.Lock()
		gt.clearWaitingOnLocked(req.OwnerID)
		termChanged := gt.term != term
		gt.mu.Unlock()

		if termChanged {
			return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
		}
		if ctxErr != nil {
			return ReplicatedRowLockResultValue{}, ctxErr
		}
		// Past the wait deadline, the next pass acquires if the keys are
		// free and otherwise refuses, naming the holder.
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
	gt.mu.Lock()
	defer gt.mu.Unlock()
	if gt.term < term {
		m.dropAllLocked(gt, term)
		return ReplicatedRowLockResultValue{Term: term}, nil
	}
	if gt.term > term {
		return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
	}
	if len(keys) == 0 {
		m.releaseOwnerAllLocked(gt, ownerID)
	} else {
		m.releaseOwnerKeysLocked(gt, ownerID, keys)
	}
	return ReplicatedRowLockResultValue{
		OwnerActive: gt.owners[ownerID] != nil,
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
	gt.mu.Lock()
	if term != 0 && gt.term < term {
		m.dropAllLocked(gt, term)
	} else if term == 0 || gt.term == term {
		m.releaseOwnerAllLocked(gt, ownerID)
	}
	gt.mu.Unlock()
}

// Renew extends ownerID's lock lease on (group, term) in O(1).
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
	gt.mu.Lock()
	defer gt.mu.Unlock()
	if gt.term < term {
		m.dropAllLocked(gt, term)
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term}, nil
	}
	if gt.term > term {
		return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
	}
	now := m.now()
	st := gt.owners[ownerID]
	if st == nil {
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term}, nil
	}
	if !now.Before(st.expiresAt) {
		m.releaseOwnerAllLocked(gt, ownerID)
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term}, nil
	}
	st.expiresAt = now.Add(effectiveLeaseTTL(leaseTTLMs))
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
	gt.mu.Lock()
	defer gt.mu.Unlock()
	if gt.term < term {
		m.dropAllLocked(gt, term)
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term, KeyCount: uint16(len(keys))}, nil
	}
	if gt.term > term {
		return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
	}
	now := m.now()
	st := gt.owners[ownerID]
	if st == nil {
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term, KeyCount: uint16(len(keys))}, nil
	}
	if !now.Before(st.expiresAt) {
		m.releaseOwnerAllLocked(gt, ownerID)
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term, KeyCount: uint16(len(keys))}, nil
	}
	var bitmap []byte
	var held uint16
	if len(keys) > 0 {
		bitmap = make([]byte, (len(keys)+7)/8)
		for i, k := range keys {
			if k.Relation == 0 || k.Relation > replication.MaxRelationID {
				continue
			}
			if relMap := gt.byRel[k.Relation]; relMap != nil {
				if slot := relMap[string(k.Key)]; slot != nil && slot.heldBy(ownerID) {
					setBitmapBit(bitmap, i)
					held++
				}
			}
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

	var waitDeadline time.Time
	deadlineInit := false

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		gt.mu.Lock()
		if term != 0 {
			if gt.term < term {
				m.dropAllLocked(gt, term)
				gt.mu.Unlock()
				return nil
			}
			if gt.term > term {
				gt.mu.Unlock()
				return ErrRowLockStaleTerm
			}
		}
		if gt.activeCount.Load() == 0 {
			gt.mu.Unlock()
			return nil
		}

		var conflictSlot *rowLockSlot
		var now time.Time
		nowInit := false

		for relIt := view.RelationBatches(); relIt.Next(); {
			batch := relIt.Batch()
			if batch.Relation == 0 || batch.Relation > replication.MaxRelationID {
				continue
			}
			relMap := gt.byRel[batch.Relation]
			if len(relMap) == 0 {
				continue
			}
			for mutIt := batch.Mutations(); mutIt.Next(); {
				mut := mutIt.Mutation()
				if mut.Kind == replication.MutationCheckDigestEqual || mut.Kind == replication.MutationCheckAbsent {
					continue
				}
				slot := relMap[string(mut.Key)]
				if slot == nil || !slot.conflictsWithWrite(proposerOwnerID) {
					continue
				}
				if !nowInit {
					now = m.now()
					nowInit = true
				}
				m.reapSlotExpiredLocked(gt, slot, now)
				if slot.conflictsWithWrite(proposerOwnerID) {
					conflictSlot = slot
					break
				}
			}
			if conflictSlot != nil {
				break
			}
		}

		if conflictSlot == nil {
			gt.mu.Unlock()
			return nil
		}

		// Conflict with another active lock holder!
		if proposerOwnerID != (RowLockOwnerID{}) {
			if gt.wouldCycleLocked(proposerOwnerID, conflictSlot, RowLockStrengthUpdate) {
				gt.mu.Unlock()
				return ErrRowLockDeadlock
			}
			if st := gt.owners[proposerOwnerID]; st != nil && len(st.locks) > 0 {
				if gt.waitDieMustAbortLocked(proposerOwnerID, st.ts, conflictSlot) {
					gt.mu.Unlock()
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
			gt.mu.Unlock()
			return ErrRowLocked
		}

		if proposerOwnerID != (RowLockOwnerID{}) {
			gt.setWaitingOnLocked(proposerOwnerID, conflictSlot, RowLockStrengthUpdate)
		}
		ch := conflictSlot.ensureWaitCh()
		earliestExpiry := gt.earliestConflictExpiryLocked(proposerOwnerID, conflictSlot)
		gt.mu.Unlock()

		timedOut, ctxErr := waitLockSignal(ctx, ch, now, waitDeadline, earliestExpiry)

		if proposerOwnerID != (RowLockOwnerID{}) {
			gt.mu.Lock()
			gt.clearWaitingOnLocked(proposerOwnerID)
			gt.mu.Unlock()
		}
		if ctxErr != nil {
			return ctxErr
		}
		if timedOut {
			return ErrRowLocked
		}
	}
}
