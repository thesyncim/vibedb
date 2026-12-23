package multiraft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	pb "go.etcd.io/raft/v3/raftpb"
)

const AbsoluteMaxExecutionLanes = 64

const (
	executionLanesOpen uint32 = iota
	executionLanesClosing
	executionLanesClosed
)

var (
	ErrInvalidExecutionLanes = errors.New("multiraft: invalid execution lane count")
	ErrExecutionLane         = errors.New("multiraft: invalid execution lane")
)

// laneCounters fits inside executionLane's 256-byte stride. On supported
// amd64/arm64 targets with cache lines no larger than 128 bytes, the 192-byte
// gap between adjacent counter regions prevents false sharing even when the
// backing allocation itself is not cache-line aligned.
type laneCounters struct {
	calls      atomic.Uint64
	rejected   atomic.Uint64
	progressed atomic.Uint64
	failures   atomic.Uint64
	_          [32]byte
}

// laneGroupSnapshotEntry is the immutable per-group value snapshot published
// for lock-free concurrent lane reads. Storing pure value copies rather than a
// live Runtime pointer avoids any data race with concurrent Remove, Close,
// QuiesceSQLGeneration, or InstallSQLGeneration mutating Runtime.apply.
type laneGroupSnapshotEntry struct {
	policy     uint64
	protection uint64
	ownership  uint64
	schema     uint64
	routing    uint64
	generation uint64
	ok         bool
}

func hashGroupKey(k raftmember.GroupKey) uint64 {
	h := binary.LittleEndian.Uint64(k.GroupID[:8]) ^
		binary.LittleEndian.Uint64(k.GroupID[8:]) ^
		binary.LittleEndian.Uint64(k.ShardIncarnation[:8]) ^
		binary.LittleEndian.Uint64(k.ClusterID[:8]) ^
		k.TopologyRecoveryEpoch
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return h
}

func groupSlotTableSize(count int) int {
	size := 4
	for size < count*2 {
		size <<= 1
	}
	return size
}

type laneGroupSnapshotSlot struct {
	key  raftmember.GroupKey
	slot *atomic.Pointer[laneGroupSnapshotEntry]
}

// laneGroupSnapshot is an immutable open-addressed slot table of active groups
// in one lane whose per-group entries update lock-free in O(1) via
// atomic.Pointer without cloning the table on every epoch change or calling
// into the Go map runtime on reads.
type laneGroupSnapshot struct {
	closed bool
	count  int
	slots  []laneGroupSnapshotSlot // power-of-two table (slot == nil means empty)
}

func (snap *laneGroupSnapshot) lookupSlot(key raftmember.GroupKey) *atomic.Pointer[laneGroupSnapshotEntry] {
	if len(snap.slots) == 0 {
		return nil
	}
	mask := uint64(len(snap.slots) - 1)
	for pos := hashGroupKey(key) & mask; ; pos = (pos + 1) & mask {
		entry := snap.slots[pos]
		if entry.slot == nil {
			return nil
		}
		if entry.key == key {
			return entry.slot
		}
	}
}

func insertGroupSnapshotSlot(slots []laneGroupSnapshotSlot, key raftmember.GroupKey, slot *atomic.Pointer[laneGroupSnapshotEntry]) {
	mask := uint64(len(slots) - 1)
	for pos := hashGroupKey(key) & mask; ; pos = (pos + 1) & mask {
		if slots[pos].slot == nil {
			slots[pos] = laneGroupSnapshotSlot{key: key, slot: slot}
			return
		}
	}
}

// laneReadAuthorityEntry is an immutable per-group value cut published for
// lock-free TryReadPointAdmission and TryValidateReadAuthorityToken on warm
// reads. Any exclusive mutation on a group invalidates that group's slot before
// mutating Host/Runtime state.
type laneReadAuthorityEntry struct {
	group          raftmember.GroupKey
	identity       raftmember.RuntimeIdentity
	sourceOwner    raftmember.AppliedSourceOwner
	memberID       uint64
	status         raftmember.RuntimeStatus
	clock          *raftauthority.CheckedClock
	token          raftauthority.AuthorityToken
	hasSecondToken bool
	secondToken    raftauthority.AuthorityToken
	renewAt        time.Duration
	admissible     bool
	validatable    bool
}

type laneReadAuthoritySlot struct {
	key  raftmember.GroupKey
	slot *atomic.Pointer[laneReadAuthorityEntry]
}

// laneReadAuthoritySnapshot is an immutable per-lane open-addressed slot table
// of warm read-authority state. The outer table only rebuilds on Add, Remove,
// fault/quiesce membership transitions, or Close; per-group invalidations and
// refreshes update only that group's atomic.Pointer slot in O(1) without
// affecting sibling groups on the same lane. Single-group lanes store their
// single slot inline to avoid table probing on the hot path.
type laneReadAuthoritySnapshot struct {
	closed    bool
	hasSingle bool
	singleKey raftmember.GroupKey
	single    *atomic.Pointer[laneReadAuthorityEntry]
	slots     []laneReadAuthoritySlot // power-of-two table (slot == nil means empty)
}

func (snap *laneReadAuthoritySnapshot) lookupSlot(key raftmember.GroupKey) *atomic.Pointer[laneReadAuthorityEntry] {
	if snap.hasSingle {
		if snap.singleKey == key {
			return snap.single
		}
		return nil
	}
	if len(snap.slots) == 0 {
		return nil
	}
	mask := uint64(len(snap.slots) - 1)
	for pos := hashGroupKey(key) & mask; ; pos = (pos + 1) & mask {
		entry := snap.slots[pos]
		if entry.slot == nil {
			return nil
		}
		if entry.key == key {
			return entry.slot
		}
	}
}

func insertReadAuthoritySlot(slots []laneReadAuthoritySlot, key raftmember.GroupKey, slot *atomic.Pointer[laneReadAuthorityEntry]) {
	mask := uint64(len(slots) - 1)
	for pos := hashGroupKey(key) & mask; ; pos = (pos + 1) & mask {
		if slots[pos].slot == nil {
			slots[pos] = laneReadAuthoritySlot{key: key, slot: slot}
			return
		}
	}
}

type executionLane struct {
	mu                sync.RWMutex
	host              *Host
	counters          laneCounters
	snapshotRev       uint64
	readAuthorityRev  uint64
	_                 [16]byte
	snapshot          atomic.Pointer[laneGroupSnapshot]
	readAuthoritySnap atomic.Pointer[laneReadAuthoritySnapshot]
	_                 [112]byte
}

func (lane *executionLane) invalidateAllReadAuthorityLocked() {
	snap := lane.readAuthoritySnap.Load()
	if snap == nil {
		return
	}
	if snap.hasSingle {
		if snap.single != nil && snap.single.Load() != nil {
			snap.single.Store(nil)
		}
		return
	}
	for _, entry := range snap.slots {
		if entry.slot != nil && entry.slot.Load() != nil {
			entry.slot.Store(nil)
		}
	}
}

func (lane *executionLane) invalidateReadAuthorityGroupLocked(key raftmember.GroupKey) {
	if key == (raftmember.GroupKey{}) {
		return
	}
	snap := lane.readAuthoritySnap.Load()
	if snap == nil || snap.closed {
		return
	}
	if slot := snap.lookupSlot(key); slot != nil && slot.Load() != nil {
		slot.Store(nil)
	}
}

func captureReadAuthorityEntry(key raftmember.GroupKey, group *groupState) (laneReadAuthorityEntry, bool) {
	if group == nil || group.failure != nil || group.retiring || group.schemaQuiesced || group.runtime == nil {
		return laneReadAuthorityEntry{}, false
	}
	reader, ok := group.runtime.(readAuthoritySnapshotRuntime)
	if !ok {
		return laneReadAuthorityEntry{}, false
	}
	snap, ok := reader.ReadAuthoritySnapshot()
	if !ok || !snap.Validatable || snap.Clock == nil {
		return laneReadAuthorityEntry{}, false
	}
	admissible := snap.Admissible &&
		snap.Token.Group == raftauthorityGroup(key) &&
		snap.Token.Term == snap.Status.Term &&
		snap.Token.Holder == group.identity.MemberID &&
		snap.Token.HolderIncarnation == group.identity.NodeIncarnation
	return laneReadAuthorityEntry{
		group:          key,
		identity:       group.identity,
		sourceOwner:    group.sourceOwner,
		memberID:       group.memberID,
		status:         snap.Status,
		clock:          snap.Clock,
		token:          snap.Token,
		hasSecondToken: snap.HasSecondToken,
		secondToken:    snap.SecondToken,
		renewAt:        snap.RenewAt,
		admissible:     admissible,
		validatable:    true,
	}, true
}

func groupEligibleForReadAuthority(group *groupState) bool {
	if group == nil || group.failure != nil || group.retiring || group.schemaQuiesced || group.runtime == nil {
		return false
	}
	_, ok := group.runtime.(readAuthoritySnapshotRuntime)
	return ok
}

func (lane *executionLane) storeReadAuthoritySlotLocked(
	group *groupState,
	slot *atomic.Pointer[laneReadAuthorityEntry],
) {
	if group == nil || slot == nil {
		return
	}
	nextEntry, nextOK := captureReadAuthorityEntry(group.key, group)
	if !nextOK {
		if slot.Load() != nil {
			slot.Store(nil)
		}
		return
	}
	if prev := slot.Load(); prev != nil && *prev == nextEntry {
		return
	}
	copyEntry := nextEntry
	slot.Store(&copyEntry)
}

func (lane *executionLane) syncReadAuthorityTableLocked() {
	if lane.host == nil || lane.host.closed {
		lane.invalidateAllReadAuthorityLocked()
		if lane.host != nil {
			for _, group := range lane.host.groups {
				if group != nil {
					group.readAuthoritySlot = nil
				}
			}
		}
		if existing := lane.readAuthoritySnap.Load(); existing == nil || !existing.closed {
			lane.readAuthoritySnap.Store(&laneReadAuthoritySnapshot{closed: true})
		}
		if lane.host != nil {
			lane.readAuthorityRev = lane.host.snapshotRev
		}
		return
	}
	prev := lane.readAuthoritySnap.Load()
	if lane.host.snapshotRev == lane.readAuthorityRev && prev != nil && !prev.closed {
		return
	}
	// Clear any previously published slot whose group was removed, retired,
	// faulted, or schema-quiesced so concurrent readers holding that slot
	// immediately fail re-verification.
	if prev != nil && !prev.closed {
		if prev.hasSingle {
			group := lane.host.groups[prev.singleKey]
			if !groupEligibleForReadAuthority(group) {
				if prev.single != nil && prev.single.Load() != nil {
					prev.single.Store(nil)
				}
				if group != nil {
					group.readAuthoritySlot = nil
				}
			}
		} else {
			for _, entry := range prev.slots {
				if entry.slot == nil {
					continue
				}
				group := lane.host.groups[entry.key]
				if !groupEligibleForReadAuthority(group) {
					if entry.slot.Load() != nil {
						entry.slot.Store(nil)
					}
					if group != nil {
						group.readAuthoritySlot = nil
					}
				}
			}
		}
	}
	activeCount := 0
	var onlyKey raftmember.GroupKey
	var onlyGroup *groupState
	for key, group := range lane.host.groups {
		if !groupEligibleForReadAuthority(group) {
			if group != nil {
				group.readAuthoritySlot = nil
			}
			continue
		}
		activeCount++
		onlyKey = key
		onlyGroup = group
	}
	if activeCount == 0 {
		lane.readAuthoritySnap.Store(&laneReadAuthoritySnapshot{})
		lane.readAuthorityRev = lane.host.snapshotRev
		return
	}
	if activeCount == 1 {
		var slot *atomic.Pointer[laneReadAuthorityEntry]
		if prev != nil && !prev.closed {
			slot = prev.lookupSlot(onlyKey)
		}
		if slot == nil {
			slot = new(atomic.Pointer[laneReadAuthorityEntry])
			if entry, ok := captureReadAuthorityEntry(onlyKey, onlyGroup); ok {
				copyEntry := entry
				slot.Store(&copyEntry)
			}
		}
		onlyGroup.readAuthoritySlot = slot
		lane.readAuthoritySnap.Store(&laneReadAuthoritySnapshot{
			hasSingle: true,
			singleKey: onlyKey,
			single:    slot,
		})
		lane.readAuthorityRev = lane.host.snapshotRev
		return
	}
	slots := make([]laneReadAuthoritySlot, groupSlotTableSize(activeCount))
	for key, group := range lane.host.groups {
		if !groupEligibleForReadAuthority(group) {
			continue
		}
		var slot *atomic.Pointer[laneReadAuthorityEntry]
		if prev != nil && !prev.closed {
			slot = prev.lookupSlot(key)
		}
		if slot == nil {
			slot = new(atomic.Pointer[laneReadAuthorityEntry])
			if entry, ok := captureReadAuthorityEntry(key, group); ok {
				copyEntry := entry
				slot.Store(&copyEntry)
			}
		}
		group.readAuthoritySlot = slot
		insertReadAuthoritySlot(slots, key, slot)
	}
	lane.readAuthoritySnap.Store(&laneReadAuthoritySnapshot{slots: slots})
	lane.readAuthorityRev = lane.host.snapshotRev
}

func (lane *executionLane) refreshReadAuthorityGroupLocked(key raftmember.GroupKey) {
	lane.syncReadAuthorityTableLocked()
	if key == (raftmember.GroupKey{}) || lane.host == nil || lane.host.closed {
		return
	}
	group := lane.host.groups[key]
	if group == nil || group.readAuthoritySlot == nil {
		return
	}
	lane.storeReadAuthoritySlotLocked(group, group.readAuthoritySlot)
}

func captureGroupSnapshotEntry(group *groupState) (laneGroupSnapshotEntry, bool) {
	if group == nil || group.failure != nil || group.retiring || group.schemaQuiesced || group.runtime == nil {
		return laneGroupSnapshotEntry{}, false
	}
	source, ok := group.runtime.(logicalEpochRuntime)
	if !ok {
		return laneGroupSnapshotEntry{}, false
	}
	policy, protection, ownership, schema, routing, generation, published := source.PublishedLogicalEpochs()
	if !published {
		return laneGroupSnapshotEntry{}, false
	}
	return laneGroupSnapshotEntry{
		policy:     policy,
		protection: protection,
		ownership:  ownership,
		schema:     schema,
		routing:    routing,
		generation: generation,
		ok:         true,
	}, true
}

func (lane *executionLane) syncSnapshotLocked() {
	if lane.host == nil || lane.host.closed {
		if existing := lane.snapshot.Load(); existing == nil || !existing.closed {
			lane.snapshot.Store(&laneGroupSnapshot{closed: true})
		}
		if lane.host != nil {
			lane.snapshotRev = lane.host.snapshotRev
		}
		return
	}
	if lane.host.snapshotRev == lane.snapshotRev && lane.snapshot.Load() != nil {
		return
	}
	slots := make([]laneGroupSnapshotSlot, groupSlotTableSize(len(lane.host.groups)))
	count := 0
	for key, group := range lane.host.groups {
		if entry, ok := captureGroupSnapshotEntry(group); ok {
			slot := new(atomic.Pointer[laneGroupSnapshotEntry])
			copyEntry := entry
			slot.Store(&copyEntry)
			insertGroupSnapshotSlot(slots, key, slot)
			count++
		}
	}
	lane.snapshot.Store(&laneGroupSnapshot{count: count, slots: slots})
	lane.snapshotRev = lane.host.snapshotRev
}

func (lane *executionLane) syncGroupEpochsLocked(key raftmember.GroupKey) {
	lane.syncSnapshotLocked()
	if key == (raftmember.GroupKey{}) || lane.host == nil || lane.host.closed {
		return
	}
	snap := lane.snapshot.Load()
	if snap == nil || snap.closed {
		return
	}
	nextEntry, nextOK := captureGroupSnapshotEntry(lane.host.groups[key])
	if slot := snap.lookupSlot(key); slot != nil {
		prev := slot.Load()
		prevOK := prev != nil && prev.ok
		if nextOK == prevOK && (!nextOK || nextEntry == *prev) {
			return
		}
		if nextOK {
			copyEntry := nextEntry
			slot.Store(&copyEntry)
		} else {
			slot.Store(nil)
		}
		return
	}
	if !nextOK {
		return
	}
	nextCount := snap.count + 1
	slots := make([]laneGroupSnapshotSlot, groupSlotTableSize(nextCount))
	for _, entry := range snap.slots {
		if entry.slot != nil {
			insertGroupSnapshotSlot(slots, entry.key, entry.slot)
		}
	}
	slot := new(atomic.Pointer[laneGroupSnapshotEntry])
	copyEntry := nextEntry
	slot.Store(&copyEntry)
	insertGroupSnapshotSlot(slots, key, slot)
	lane.snapshot.Store(&laneGroupSnapshot{count: nextCount, slots: slots})
}

// ExecutionLanes routes each group to one immutable single-owner Host lane.
// Different lanes may execute concurrently; operations for one group remain
// serialized by its lane and retain Host's exact Raft/Ready ordering. Limits
// are per lane: worst-case aggregate retained input is
// lane-count*MaxQueueBytes and aggregate retained outbox data is
// lane-count*MaxOutboxBytes, in addition to bounded per-lane structure/runtime
// ownership.
type ExecutionLanes struct {
	closeMu sync.Mutex
	state   atomic.Uint32
	lanes   []executionLane
}

// Count returns the immutable number of execution lanes.
func (set *ExecutionLanes) Count() int {
	if set == nil {
		return 0
	}
	return len(set.lanes)
}

// ExecutionLane is a narrow single-owner view of one lane. Group-addressed
// methods reject keys assigned to another lane, so ingress cannot accidentally
// cross owner loops. Close retires only this lane; ExecutionLanes.Close remains
// the aggregate shutdown and settlement boundary.
type ExecutionLane struct {
	set   *ExecutionLanes
	index int
}

// OwnerLane returns the single-owner capability for index.
func (set *ExecutionLanes) OwnerLane(index int) (*ExecutionLane, error) {
	if set == nil || index < 0 || index >= len(set.lanes) {
		return nil, ErrExecutionLane
	}
	return &ExecutionLane{set: set, index: index}, nil
}

func (lane *ExecutionLane) accepts(key raftmember.GroupKey) error {
	if lane == nil || lane.set == nil {
		return ErrExecutionLane
	}
	index, err := lane.set.Lane(key)
	if err != nil || index != lane.index {
		return ErrExecutionLane
	}
	return nil
}

func (lane *ExecutionLane) AdoptMessage(key raftmember.GroupKey, message *pb.Message) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.AdoptMessage(key, message)
}

func (lane *ExecutionLane) AdoptMarkedMessage(
	key raftmember.GroupKey, message *pb.Message, marker raftmember.QuiescenceMarker,
) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.AdoptMarkedMessage(key, message, marker)
}

func (lane *ExecutionLane) AdoptRecyclableHeartbeat(
	key raftmember.GroupKey, message *pb.Message, marker raftmember.QuiescenceMarker, release func(),
) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.AdoptRecyclableHeartbeat(key, message, marker, release)
}

func (lane *ExecutionLane) AdoptAuthorityMessage(
	key raftmember.GroupKey,
	message *raftauthority.Message,
) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.AdoptAuthorityMessage(key, message)
}

func (lane *ExecutionLane) AdoptAuthenticatedAuthorityMessage(
	key raftmember.GroupKey,
	source uint64,
	message *raftauthority.Message,
) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.AdoptAuthenticatedAuthorityMessage(key, source, message)
}

func (lane *ExecutionLane) StartReadAuthorityRound(key raftmember.GroupKey) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.StartReadAuthorityRound(key)
}

func (lane *ExecutionLane) EnsureReadAuthorityRound(key raftmember.GroupKey) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.EnsureReadAuthorityRound(key)
}

func (lane *ExecutionLane) ReadAuthorityToken(
	key raftmember.GroupKey,
) (raftauthority.AuthorityToken, error) {
	if err := lane.accepts(key); err != nil {
		return raftauthority.AuthorityToken{}, err
	}
	return lane.set.ReadAuthorityToken(key)
}

func (lane *ExecutionLane) ValidateReadAuthorityToken(
	key raftmember.GroupKey, token raftauthority.AuthorityToken,
) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.ValidateReadAuthorityToken(key, token)
}

// TryValidateReadAuthorityToken is the opt-in concurrent validation edge used
// by raftservice's immutable serving permit. On warm reads it validates against
// an immutable atomic snapshot with zero mutex acquisitions and zero
// allocations; cold, busy, or mutating lanes fall back to the lane lock.
func (lane *ExecutionLane) TryValidateReadAuthorityToken(
	key raftmember.GroupKey,
	memberID, nodeIncarnation, term uint64,
	token raftauthority.AuthorityToken,
) (bool, error) {
	if err := lane.accepts(key); err != nil {
		return false, err
	}
	if lane.set.state.Load() != executionLanesOpen {
		return true, ErrHostClosed
	}
	entry := &lane.set.lanes[lane.index]
	if snap := entry.readAuthoritySnap.Load(); snap != nil {
		if snap.closed {
			return true, ErrHostClosed
		}
		if slot := snap.lookupSlot(key); slot != nil {
			if item := slot.Load(); item != nil && item.validatable {
				if item.memberID != memberID || item.sourceOwner.Group != key ||
					item.sourceOwner.MemberID != memberID || item.sourceOwner.NodeIncarnation != nodeIncarnation {
					return true, raftmodel.ErrNotLeader
				}
				if item.status.MemberID != memberID || item.status.LeaderID != memberID || item.status.Term != term {
					return true, raftmodel.ErrNotLeader
				}
				if token.Group != raftauthorityGroup(key) || token.Term != term ||
					token.Holder != memberID || token.HolderIncarnation != nodeIncarnation {
					return true, raftauthority.ErrObservationStale
				}
				if token != item.token && (!item.hasSecondToken || token != item.secondToken) {
					return true, raftauthority.ErrObservationStale
				}
				now, nowErr := item.clock.Now()
				// Re-verify the per-group slot pointer and lane state after
				// sampling the clock so a concurrent TransferLeader,
				// QuiesceSQLGeneration, Remove, Close, or step-down that
				// invalidated this group's slot cannot race past validation.
				if slot.Load() == item && lane.set.state.Load() == executionLanesOpen {
					if nowErr != nil {
						return true, nowErr
					}
					if now >= token.ExpiresAt {
						return true, raftauthority.ErrRoundExpired
					}
					return true, nil
				}
			}
		}
	}
	if entry.mu.TryRLock() {
		if lane.set.state.Load() != executionLanesOpen || entry.host == nil {
			entry.counters.calls.Add(1)
			entry.counters.rejected.Add(1)
			entry.mu.RUnlock()
			return true, ErrHostClosed
		}
		handled, err := entry.host.tryValidateReadAuthorityTokenReadOnly(
			key, memberID, nodeIncarnation, term, token,
		)
		if handled {
			entry.counters.calls.Add(1)
			if err != nil {
				entry.counters.rejected.Add(1)
			}
			entry.mu.RUnlock()
			return true, err
		}
		entry.mu.RUnlock()
	}
	if !entry.mu.TryLock() {
		return false, nil
	}
	defer entry.mu.Unlock()
	entry.counters.calls.Add(1)
	if lane.set.state.Load() != executionLanesOpen || entry.host == nil {
		entry.invalidateAllReadAuthorityLocked()
		entry.counters.rejected.Add(1)
		return true, ErrHostClosed
	}
	err := entry.host.tryValidateReadAuthorityToken(
		key, memberID, nodeIncarnation, term, token,
	)
	if err != nil {
		entry.invalidateReadAuthorityGroupLocked(key)
		entry.counters.rejected.Add(1)
	} else {
		entry.refreshReadAuthorityGroupLocked(key)
	}
	return true, err
}

// TryReadPointAdmission is the lock-free warm point-read admission edge. On
// warm reads it loads an immutable atomic authority snapshot with zero mutex
// acquisitions and zero allocations. Cold, renewal-due, or busy lanes fall
// back to the lane lock (and return attempted=false if the lane is busy).
func (lane *ExecutionLane) TryReadPointAdmission(
	key raftmember.GroupKey,
	expected raftmember.RuntimeIdentity,
	term uint64,
	authorize func(raftmember.RuntimeIdentity, raftmember.RuntimeStatus, raftauthority.AuthorityToken) bool,
) (attempted, admitted, authorized bool, result PointReadAdmission, err error) {
	if err := lane.accepts(key); err != nil {
		return false, false, false, PointReadAdmission{}, err
	}
	if lane.set.state.Load() != executionLanesOpen {
		return true, false, false, PointReadAdmission{}, ErrHostClosed
	}
	entry := &lane.set.lanes[lane.index]
	if snap := entry.readAuthoritySnap.Load(); snap != nil {
		if snap.closed {
			return true, false, false, PointReadAdmission{}, ErrHostClosed
		}
		if slot := snap.lookupSlot(key); slot != nil {
			if item := slot.Load(); item != nil {
				if item.identity != expected || item.memberID != expected.MemberID {
					return true, false, false, PointReadAdmission{}, raftmodel.ErrNotLeader
				}
				if item.status.MemberID != expected.MemberID || item.status.LeaderID != expected.MemberID ||
					item.status.Term != term {
					return true, false, false, PointReadAdmission{Identity: item.identity, Status: item.status}, raftmodel.ErrNotLeader
				}
				if item.admissible {
					now, nowErr := item.clock.Now()
					// On clock fault (nowErr != nil) or concurrent invalidation,
					// fall through to the locked path so this group's slot is
					// invalidated and the caller falls back cleanly to the
					// serialized Owner / ReadIndex path (matching tryReadPointAdmission).
					if nowErr == nil && now < item.renewAt &&
						slot.Load() == item &&
						lane.set.state.Load() == executionLanesOpen {
						result = PointReadAdmission{Identity: item.identity, Status: item.status, Token: item.token}
						if authorize != nil {
							okAuth := authorize(item.identity, item.status, item.token)
							if slot.Load() == item && lane.set.state.Load() == executionLanesOpen {
								return true, true, okAuth, result, nil
							}
						} else {
							return true, true, true, result, nil
						}
					}
				}
			}
		}
	}
	if !entry.mu.TryLock() {
		return false, false, false, PointReadAdmission{}, nil
	}
	defer entry.mu.Unlock()
	entry.invalidateReadAuthorityGroupLocked(key)
	entry.counters.calls.Add(1)
	if lane.set.state.Load() != executionLanesOpen || entry.host == nil {
		entry.invalidateAllReadAuthorityLocked()
		entry.counters.rejected.Add(1)
		return true, false, false, PointReadAdmission{}, ErrHostClosed
	}
	admitted, authorized, result, err = entry.host.tryReadPointAdmission(
		key, expected, term, authorize,
	)
	if err != nil {
		entry.counters.rejected.Add(1)
	} else if admitted {
		entry.refreshReadAuthorityGroupLocked(key)
	}
	return true, admitted, authorized, result, err
}
func (lane *ExecutionLane) EnqueueTrackedProposal(key raftmember.GroupKey, data []byte, token ProposalToken) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.EnqueueTrackedProposal(key, data, token)
}
func (lane *ExecutionLane) EnqueueProposal(key raftmember.GroupKey, data []byte) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.EnqueueProposal(key, data)
}
func (lane *ExecutionLane) ProposeConfChange(key raftmember.GroupKey, change pb.ConfChangeI) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.ProposeConfChange(key, change)
}
func (lane *ExecutionLane) ProposeControl(key raftmember.GroupKey, data []byte) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.ProposeControl(key, data)
}
func (lane *ExecutionLane) ProposeClockTick(key raftmember.GroupKey) (hlc.Timestamp, error) {
	if err := lane.accepts(key); err != nil {
		return hlc.Timestamp{}, err
	}
	return lane.set.ProposeClockTick(key)
}
func (lane *ExecutionLane) ReadIndex(key raftmember.GroupKey, context []byte) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.ReadIndex(key, context)
}
func (lane *ExecutionLane) PrepareLeaderTransfer(
	key raftmember.GroupKey, transferee uint64,
) (raftmember.LeaderTransferGuard, error) {
	if err := lane.accepts(key); err != nil {
		return raftmember.LeaderTransferGuard{}, err
	}
	return lane.set.PrepareLeaderTransfer(key, transferee)
}
func (lane *ExecutionLane) CheckLeaderTransferReady(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.CheckLeaderTransferReady(key, guard)
}
func (lane *ExecutionLane) TransferLeader(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.TransferLeader(key, guard)
}
func (lane *ExecutionLane) CancelLeaderTransfer(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.CancelLeaderTransfer(key, guard)
}
func (lane *ExecutionLane) LeaderTransferOutcome(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) (raftmember.LeaderTransferOutcome, bool, error) {
	if err := lane.accepts(key); err != nil {
		return raftmember.LeaderTransferOutcome{}, false, err
	}
	return lane.set.LeaderTransferOutcome(key, guard)
}
func (lane *ExecutionLane) RequestTick(key raftmember.GroupKey) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.RequestTick(key)
}
func (lane *ExecutionLane) HasActiveGroups() bool {
	if lane == nil || lane.set == nil || lane.index < 0 || lane.index >= len(lane.set.lanes) {
		return false
	}
	if lane.set.state.Load() != executionLanesOpen {
		return false
	}
	return lane.set.lanes[lane.index].host.HasActiveGroups()
}
func (lane *ExecutionLane) RequestTickActive() (int, int, error) {
	if lane == nil || lane.set == nil {
		return 0, 0, ErrHostClosed
	}
	return lane.set.requestTickActiveLane(lane.index)
}
func (lane *ExecutionLane) WakeGroup(key raftmember.GroupKey) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.WakeGroup(key)
}
func (lane *ExecutionLane) WakeIfQuiescent(key raftmember.GroupKey) (bool, error) {
	if err := lane.accepts(key); err != nil {
		return false, err
	}
	return lane.set.WakeIfQuiescent(key)
}
func (lane *ExecutionLane) WakeAll() int {
	if lane == nil || lane.set == nil || lane.index < 0 || lane.index >= len(lane.set.lanes) {
		return 0
	}
	entry := &lane.set.lanes[lane.index]
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if lane.set.state.Load() != executionLanesOpen {
		return 0
	}
	return entry.host.WakeAll()
}

// QuiescenceEntries reports this lane Host's entries into quiescence without
// taking the lane lock.
func (lane *ExecutionLane) QuiescenceEntries() uint64 {
	if lane == nil || lane.set == nil || lane.index < 0 || lane.index >= len(lane.set.lanes) {
		return 0
	}
	return lane.set.lanes[lane.index].host.QuiescenceEntries()
}

func (lane *ExecutionLane) WakeQuiescentGroups(match QuiescentMatch) int {
	if lane == nil || lane.set == nil || lane.index < 0 || lane.index >= len(lane.set.lanes) {
		return 0
	}
	entry := &lane.set.lanes[lane.index]
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if lane.set.state.Load() != executionLanesOpen {
		return 0
	}
	return entry.host.WakeQuiescentGroups(match)
}
func (lane *ExecutionLane) IsIdleQuiescent(key raftmember.GroupKey) (bool, error) {
	if err := lane.accepts(key); err != nil {
		return false, err
	}
	return lane.set.IsIdleQuiescent(key)
}
func (lane *ExecutionLane) IdleQuiescentCount() int {
	if lane == nil || lane.set == nil || lane.index < 0 || lane.index >= len(lane.set.lanes) {
		return 0
	}
	entry := &lane.set.lanes[lane.index]
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if lane.set.state.Load() != executionLanesOpen {
		return 0
	}
	return entry.host.IdleQuiescentCount()
}
func (lane *ExecutionLane) RequestCampaign(key raftmember.GroupKey) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.RequestCampaign(key)
}
func (lane *ExecutionLane) Publication(key raftmember.GroupKey) (raftmodel.Publication, error) {
	if err := lane.accepts(key); err != nil {
		return raftmodel.Publication{}, err
	}
	return lane.set.Publication(key)
}
func (lane *ExecutionLane) ConfigurationReplay(key raftmember.GroupKey) (raftmember.CommittedConfigurationReplay, error) {
	if err := lane.accepts(key); err != nil {
		return nil, err
	}
	return lane.set.ConfigurationReplay(key)
}
func (lane *ExecutionLane) Status(key raftmember.GroupKey) (raftmember.RuntimeStatus, error) {
	if err := lane.accepts(key); err != nil {
		return raftmember.RuntimeStatus{}, err
	}
	return lane.set.Status(key)
}
func (lane *ExecutionLane) Progress(key raftmember.GroupKey, memberID uint64) (raftmodel.MemberProgress, bool, error) {
	if err := lane.accepts(key); err != nil {
		return raftmodel.MemberProgress{}, false, err
	}
	return lane.set.Progress(key, memberID)
}
func (lane *ExecutionLane) DurablePromotion(key raftmember.GroupKey, memberID uint64) (raftmember.DurablePromotionProof, bool, error) {
	if err := lane.accepts(key); err != nil {
		return raftmember.DurablePromotionProof{}, false, err
	}
	return lane.set.DurablePromotion(key, memberID)
}
func (lane *ExecutionLane) SnapshotState(key raftmember.GroupKey) (replicatedstate.State, error) {
	if err := lane.accepts(key); err != nil {
		return replicatedstate.State{}, err
	}
	return lane.set.SnapshotState(key)
}
func (lane *ExecutionLane) SnapshotAuthorizationFence(key raftmember.GroupKey) (replicatedstate.SnapshotFence, error) {
	if err := lane.accepts(key); err != nil {
		return replicatedstate.SnapshotFence{}, err
	}
	return lane.set.SnapshotAuthorizationFence(key)
}
func (lane *ExecutionLane) PublishedLogicalEpochs(key raftmember.GroupKey) (uint64, uint64, uint64, uint64, uint64, uint64, bool) {
	if err := lane.accepts(key); err != nil {
		return 0, 0, 0, 0, 0, 0, false
	}
	return lane.set.PublishedLogicalEpochs(key)
}
func (lane *ExecutionLane) SnapshotBaseCertificate(key raftmember.GroupKey) (replicatedstate.SnapshotBaseCertificate, error) {
	if err := lane.accepts(key); err != nil {
		return replicatedstate.SnapshotBaseCertificate{}, err
	}
	return lane.set.SnapshotBaseCertificate(key)
}
func (lane *ExecutionLane) Remove(key raftmember.GroupKey) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.Remove(key)
}
func (lane *ExecutionLane) QuiesceSQLGeneration(key raftmember.GroupKey) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.QuiesceSQLGeneration(key)
}
func (lane *ExecutionLane) FenceCommittedSchemaGeneration(key raftmember.GroupKey) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.FenceCommittedSchemaGeneration(key)
}
func (lane *ExecutionLane) ObserveSchemaTransition(
	key raftmember.GroupKey, command []byte,
) (uint64, bool, error) {
	if err := lane.accepts(key); err != nil {
		return 0, false, err
	}
	return lane.set.ObserveSchemaTransition(key, command)
}
func (lane *ExecutionLane) InstallSQLGeneration(
	key raftmember.GroupKey, database *sqldriver.Database, apply *sqldriver.ReplicatedApply,
	expectedSQL sqldriver.ReplicatedShardStoreIdentity,
	expectedApply sqldriver.ReplicatedApplyIdentity,
) error {
	if err := lane.accepts(key); err != nil {
		return err
	}
	return lane.set.InstallSQLGeneration(key, database, apply, expectedSQL, expectedApply)
}

// Add transfers a Runtime to this exact deterministic lane. It exists for
// serialized live group adoption; callers cannot use a lane handle to place a
// group on a different owner.
func (lane *ExecutionLane) Add(runtime *raftmember.Runtime) error {
	if lane == nil || lane.set == nil || runtime == nil {
		return ErrGroupNotFound
	}
	index, err := lane.set.Lane(runtime.Identity().Group)
	if err != nil || index != lane.index {
		return errors.Join(ErrGroupNotFound, err)
	}
	return lane.set.Add(runtime)
}
func (lane *ExecutionLane) RunOne() (Progress, bool, error) {
	if lane == nil || lane.set == nil {
		return Progress{}, false, ErrExecutionLane
	}
	return lane.set.RunOne(lane.index)
}

// AsyncNotify exposes this lane's append-completion edge to its sole Owner.
// Each ExecutionLane wraps exactly one Host, so forwarding the Host channel
// preserves the same coalesced SPSC wakeup used by a standalone Host.
func (lane *ExecutionLane) AsyncNotify() <-chan struct{} {
	if lane == nil || lane.set == nil || lane.index < 0 || lane.index >= len(lane.set.lanes) {
		return nil
	}
	return lane.set.lanes[lane.index].host.AsyncNotify()
}

// WakePipelined drains this lane's completed groups after an append worker edge.
// The Owner is the serialized caller, but retain the lane lock so the wrapper
// has the same synchronization contract as every other ExecutionLane method.
func (lane *ExecutionLane) WakePipelined() {
	if lane == nil || lane.set == nil || lane.index < 0 || lane.index >= len(lane.set.lanes) {
		return
	}
	entry := &lane.set.lanes[lane.index]
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if lane.set.state.Load() == executionLanesOpen {
		entry.host.WakePipelined()
	}
}

func (lane *ExecutionLane) PopOutbound() (raftmember.OutboundMessage, bool) {
	if lane == nil || lane.set == nil {
		return raftmember.OutboundMessage{}, false
	}
	message, ok, _ := lane.set.PopOutbound(lane.index)
	return message, ok
}
func (lane *ExecutionLane) Close() error {
	if lane == nil || lane.set == nil {
		return nil
	}
	l := &lane.set.lanes[lane.index]
	l.mu.Lock()
	defer l.mu.Unlock()
	l.invalidateAllReadAuthorityLocked()
	err := l.host.Close()
	l.syncSnapshotLocked()
	l.syncReadAuthorityTableLocked()
	return err
}

// ExecutionLaneStats is an allocation-free snapshot when supplied through
// StatsInto with sufficient destination capacity. Queue and outbox bytes are
// exact retained payload charges; structural Host/runtime memory is excluded.
// A concurrent StatsInto is a per-lane exact vector cut in lane order, not one
// globally atomic instant: work may progress on lanes not currently locked.
type ExecutionLaneStats struct {
	Lane        int
	Groups      int
	Runnable    int
	QueueItems  int
	QueueBytes  int64
	OutboxItems int
	OutboxBytes int64
	Calls       uint64
	Rejected    uint64
	Progressed  uint64
	Failures    uint64
}

// NewExecutionLanes constructs non-serving lanes with identical independent
// per-lane limits. Count must be a power of two so routing is one stable mask.
// Every lane independently enforces MaxGroupBytes and aggregate MaxQueueBytes.
func NewExecutionLanes(count int, limits Limits) (*ExecutionLanes, error) {
	limits = sharedBootIncarnation(limits)
	return newExecutionLanes(count, func() (*Host, error) { return NewHost(limits) })
}

// sharedBootIncarnation makes every lane of one node bind the same boot
// incarnation into its quiescence markers.
func sharedBootIncarnation(limits Limits) Limits {
	if limits.BootIncarnation == 0 {
		limits.BootIncarnation = NewBootIncarnation()
	}
	return limits
}

// NewExecutionLanesWithResultSettlementSink constructs lanes sharing one
// concurrency-safe result sink. The sink may be invoked concurrently by
// different lanes and must not re-enter ExecutionLanes.

// NewExecutionLanesWithServingSinks constructs serving lanes sharing one set
// of concurrency-safe lifecycle sinks. Callbacks may run concurrently across
// lanes and must not re-enter ExecutionLanes.
func NewExecutionLanesWithServingSinks(
	count int,
	limits Limits,
	sinks ServingSinks,
) (*ExecutionLanes, error) {
	limits = sharedBootIncarnation(limits)
	return newExecutionLanes(count, func() (*Host, error) {
		return NewHostWithServingSinks(limits, sinks)
	})
}

func newExecutionLanes(count int, build func() (*Host, error)) (*ExecutionLanes, error) {
	if count <= 0 || count > AbsoluteMaxExecutionLanes || count&(count-1) != 0 || build == nil {
		return nil, ErrInvalidExecutionLanes
	}
	set := &ExecutionLanes{lanes: make([]executionLane, count)}
	for index := range set.lanes {
		host, err := build()
		if err != nil {
			for prior := 0; prior < index; prior++ {
				_ = set.lanes[prior].host.Close()
			}
			return nil, err
		}
		set.lanes[index].host = host
		set.lanes[index].syncSnapshotLocked()
		set.lanes[index].syncReadAuthorityTableLocked()
	}
	return set, nil
}

// Lane returns the deterministic immutable lane for key.
func (set *ExecutionLanes) Lane(key raftmember.GroupKey) (int, error) {
	if set == nil || len(set.lanes) == 0 || key == (raftmember.GroupKey{}) {
		return 0, ErrExecutionLane
	}
	return int(groupLaneHash(key) & uint64(len(set.lanes)-1)), nil
}

func groupLaneHash(key raftmember.GroupKey) uint64 {
	const offset = uint64(1469598103934665603)
	const prime = uint64(1099511628211)
	hash := offset
	mix := func(bytes *[16]byte) {
		for _, value := range bytes {
			hash ^= uint64(value)
			hash *= prime
		}
	}
	mix(&key.ClusterID)
	mix(&key.ClusterIncarnation)
	for shift := uint(0); shift < 64; shift += 8 {
		hash ^= uint64(byte(key.TopologyRecoveryEpoch >> shift))
		hash *= prime
	}
	mix(&key.ShardIncarnation)
	mix(&key.GroupID)
	return hash
}

func (set *ExecutionLanes) laneFor(key raftmember.GroupKey) (*executionLane, error) {
	index, err := set.Lane(key)
	if err != nil {
		return nil, err
	}
	if set.state.Load() != executionLanesOpen {
		return nil, ErrHostClosed
	}
	return &set.lanes[index], nil
}

func (set *ExecutionLanes) addRuntime(runtime memberRuntime) error {
	if runtime == nil {
		return ErrGroupNotFound
	}
	lane, err := set.laneFor(runtime.Identity().Group)
	if err != nil {
		return err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return ErrHostClosed
	}
	err = lane.host.addRuntime(runtime)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	lane.syncSnapshotLocked()
	lane.syncReadAuthorityTableLocked()
	return err
}

// BindEntryClock binds clock to every lane's Host, so every hosted Runtime and
// every Runtime added later stamps its leader entries from clock.
func (set *ExecutionLanes) BindEntryClock(clock *hlc.Clock) error {
	if set == nil {
		return ErrHostClosed
	}
	for index := range set.lanes {
		lane := &set.lanes[index]
		lane.mu.Lock()
		err := lane.host.BindEntryClock(clock)
		lane.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

// Add transfers runtime ownership to its deterministic lane only on success.
func (set *ExecutionLanes) Add(runtime *raftmember.Runtime) error {
	if runtime == nil {
		return ErrGroupNotFound
	}
	return set.addRuntime(runtime)
}

func (set *ExecutionLanes) withGroup(
	key raftmember.GroupKey,
	operation func(*Host) error,
) error {
	lane, err := set.laneFor(key)
	if err != nil {
		return err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.invalidateReadAuthorityGroupLocked(key)
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return ErrHostClosed
	}
	err = operation(lane.host)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	lane.syncSnapshotLocked()
	lane.refreshReadAuthorityGroupLocked(key)
	return err
}

// withGroupQueued executes a queue-only Host operation that cannot alter any
// Runtime's leadership, term, authority token, or group membership, leaving
// readAuthoritySnap intact for both key and all sibling groups.
func (set *ExecutionLanes) withGroupQueued(
	key raftmember.GroupKey,
	operation func(*Host) error,
) error {
	lane, err := set.laneFor(key)
	if err != nil {
		return err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return ErrHostClosed
	}
	err = operation(lane.host)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return err
}

func (set *ExecutionLanes) Remove(key raftmember.GroupKey) error {
	return set.withGroup(key, func(host *Host) error { return host.Remove(key) })
}

func (set *ExecutionLanes) QuiesceSQLGeneration(key raftmember.GroupKey) error {
	lane, err := set.laneFor(key)
	if err != nil {
		return err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.invalidateReadAuthorityGroupLocked(key)
	if set.state.Load() != executionLanesOpen {
		return ErrHostClosed
	}
	err = lane.host.QuiesceSQLGeneration(key)
	lane.syncSnapshotLocked()
	lane.syncReadAuthorityTableLocked()
	return err
}
func (set *ExecutionLanes) FenceCommittedSchemaGeneration(key raftmember.GroupKey) error {
	lane, err := set.laneFor(key)
	if err != nil {
		return err
	}
	return lane.host.FenceCommittedSchemaGeneration(key)
}

func (set *ExecutionLanes) ObserveSchemaTransition(
	key raftmember.GroupKey, command []byte,
) (uint64, bool, error) {
	lane, err := set.laneFor(key)
	if err != nil {
		return 0, false, err
	}
	return lane.host.ObserveSchemaTransition(key, command)
}

func (set *ExecutionLanes) InstallSQLGeneration(
	key raftmember.GroupKey, database *sqldriver.Database, apply *sqldriver.ReplicatedApply,
	expectedSQL sqldriver.ReplicatedShardStoreIdentity,
	expectedApply sqldriver.ReplicatedApplyIdentity,
) error {
	lane, err := set.laneFor(key)
	if err != nil {
		return err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.invalidateReadAuthorityGroupLocked(key)
	if set.state.Load() != executionLanesOpen {
		return ErrHostClosed
	}
	err = lane.host.InstallSQLGeneration(key, database, apply, expectedSQL, expectedApply)
	lane.syncSnapshotLocked()
	lane.refreshReadAuthorityGroupLocked(key)
	return err
}

func (set *ExecutionLanes) EnqueueMessage(key raftmember.GroupKey, message *pb.Message) error {
	return set.withGroupQueued(key, func(host *Host) error { return host.EnqueueMessage(key, message) })
}

func (set *ExecutionLanes) AdoptMessage(key raftmember.GroupKey, message *pb.Message) error {
	return set.withGroupQueued(key, func(host *Host) error { return host.AdoptMessage(key, message) })
}

func (set *ExecutionLanes) AdoptMarkedMessage(
	key raftmember.GroupKey, message *pb.Message, marker raftmember.QuiescenceMarker,
) error {
	return set.withGroupQueued(key, func(host *Host) error { return host.AdoptMarkedMessage(key, message, marker) })
}

func (set *ExecutionLanes) AdoptRecyclableHeartbeat(
	key raftmember.GroupKey, message *pb.Message, marker raftmember.QuiescenceMarker, release func(),
) error {
	return set.withGroupQueued(key, func(host *Host) error { return host.AdoptRecyclableHeartbeat(key, message, marker, release) })
}

// BootIncarnation reports the boot incarnation every lane binds into its
// quiescence markers.
func (set *ExecutionLanes) BootIncarnation() uint64 {
	if set == nil || len(set.lanes) == 0 || set.lanes[0].host == nil {
		return 0
	}
	return set.lanes[0].host.BootIncarnation()
}

func (set *ExecutionLanes) AdoptAuthorityMessage(
	key raftmember.GroupKey,
	message *raftauthority.Message,
) error {
	return set.withGroupQueued(key, func(host *Host) error {
		return host.AdoptAuthorityMessage(key, message)
	})
}

func (set *ExecutionLanes) AdoptAuthenticatedAuthorityMessage(
	key raftmember.GroupKey,
	source uint64,
	message *raftauthority.Message,
) error {
	return set.withGroupQueued(key, func(host *Host) error {
		return host.AdoptAuthenticatedAuthorityMessage(key, source, message)
	})
}

func (set *ExecutionLanes) StartReadAuthorityRound(key raftmember.GroupKey) error {
	return set.withGroup(key, func(host *Host) error {
		return host.StartReadAuthorityRound(key)
	})
}

func (set *ExecutionLanes) EnsureReadAuthorityRound(key raftmember.GroupKey) error {
	return set.withGroup(key, func(host *Host) error {
		return host.EnsureReadAuthorityRound(key)
	})
}

// ReadAuthorityRoundMetrics returns one detached aggregate over all execution
// lanes. Each lane is sampled under its owner lock, so a diagnostic cut never
// races a Runtime mutation or retains any group state.
func (set *ExecutionLanes) ReadAuthorityRoundMetrics() raftmember.ReadAuthorityRoundMetrics {
	if set == nil {
		return raftmember.ReadAuthorityRoundMetrics{}
	}
	var total raftmember.ReadAuthorityRoundMetrics
	for index := range set.lanes {
		lane := &set.lanes[index]
		lane.mu.Lock()
		metrics := lane.host.ReadAuthorityRoundMetrics()
		lane.mu.Unlock()
		total.RoundsStarted += metrics.RoundsStarted
		total.RequestsCreated += metrics.RequestsCreated
		total.GrantsAccepted += metrics.GrantsAccepted
	}
	return total
}

// ReadAuthorityEvidence returns detached per-group authority records. Every
// Host is sampled while its lane.mu is held, so a snapshot cannot race a
// Runtime mutation. Records are sorted by complete GroupKey identity to make
// SIGUSR1 output stable even when groups are distributed across lanes.
func (set *ExecutionLanes) ReadAuthorityEvidence() []raftmember.ReadAuthorityEvidence {
	if set == nil {
		return nil
	}
	var result []raftmember.ReadAuthorityEvidence
	for index := range set.lanes {
		lane := &set.lanes[index]
		lane.mu.Lock()
		if set.state.Load() == executionLanesOpen {
			result = append(result, lane.host.ReadAuthorityEvidence()...)
		}
		lane.mu.Unlock()
	}
	if len(result) > 1 {
		slices.SortFunc(result, func(left, right raftmember.ReadAuthorityEvidence) int {
			return compareAuthorityGroupKeys(left.Identity.Group, right.Identity.Group)
		})
	}
	return result
}

func compareAuthorityGroupKeys(left, right raftmember.GroupKey) int {
	if comparison := bytes.Compare(left.ClusterID[:], right.ClusterID[:]); comparison != 0 {
		return comparison
	}
	if comparison := bytes.Compare(left.ClusterIncarnation[:], right.ClusterIncarnation[:]); comparison != 0 {
		return comparison
	}
	if left.TopologyRecoveryEpoch < right.TopologyRecoveryEpoch {
		return -1
	}
	if left.TopologyRecoveryEpoch > right.TopologyRecoveryEpoch {
		return 1
	}
	if comparison := bytes.Compare(left.ShardIncarnation[:], right.ShardIncarnation[:]); comparison != 0 {
		return comparison
	}
	if comparison := bytes.Compare(left.GroupID[:], right.GroupID[:]); comparison != 0 {
		return comparison
	}
	return 0
}

func (set *ExecutionLanes) ReadAuthorityToken(
	key raftmember.GroupKey,
) (raftauthority.AuthorityToken, error) {
	lane, err := set.laneFor(key)
	if err != nil {
		return raftauthority.AuthorityToken{}, err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return raftauthority.AuthorityToken{}, ErrHostClosed
	}
	token, err := lane.host.ReadAuthorityToken(key)
	if err != nil {
		lane.invalidateReadAuthorityGroupLocked(key)
		lane.counters.rejected.Add(1)
	}
	return token, err
}

func (set *ExecutionLanes) ValidateReadAuthorityToken(
	key raftmember.GroupKey, token raftauthority.AuthorityToken,
) error {
	lane, err := set.laneFor(key)
	if err != nil {
		return err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return ErrHostClosed
	}
	err = lane.host.ValidateReadAuthorityToken(key, token)
	if err != nil {
		lane.invalidateReadAuthorityGroupLocked(key)
		lane.counters.rejected.Add(1)
	}
	return err
}

func (set *ExecutionLanes) EnqueueProposal(key raftmember.GroupKey, data []byte) error {
	return set.withGroupQueued(key, func(host *Host) error { return host.EnqueueProposal(key, data) })
}

func (set *ExecutionLanes) EnqueueTrackedProposal(
	key raftmember.GroupKey,
	data []byte,
	token ProposalToken,
) error {
	return set.withGroupQueued(key, func(host *Host) error {
		return host.EnqueueTrackedProposal(key, data, token)
	})
}

func (set *ExecutionLanes) ProposeConfChange(key raftmember.GroupKey, change pb.ConfChangeI) error {
	return set.withGroup(key, func(host *Host) error { return host.ProposeConfChange(key, change) })
}

func (set *ExecutionLanes) ProposeControl(key raftmember.GroupKey, data []byte) error {
	return set.withGroup(key, func(host *Host) error { return host.ProposeControl(key, data) })
}

func (set *ExecutionLanes) ProposeClockTick(key raftmember.GroupKey) (hlc.Timestamp, error) {
	var stamp hlc.Timestamp
	err := set.withGroup(key, func(host *Host) error {
		var tickErr error
		stamp, tickErr = host.ProposeClockTick(key)
		return tickErr
	})
	return stamp, err
}

func (set *ExecutionLanes) ReadIndex(key raftmember.GroupKey, context []byte) error {
	return set.withGroup(key, func(host *Host) error { return host.ReadIndex(key, context) })
}

func (set *ExecutionLanes) PrepareLeaderTransfer(
	key raftmember.GroupKey, transferee uint64,
) (raftmember.LeaderTransferGuard, error) {
	var guard raftmember.LeaderTransferGuard
	err := set.withGroup(key, func(host *Host) error {
		var err error
		guard, err = host.PrepareLeaderTransfer(key, transferee)
		return err
	})
	return guard, err
}
func (set *ExecutionLanes) CheckLeaderTransferReady(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) error {
	return set.withGroup(key, func(host *Host) error {
		return host.CheckLeaderTransferReady(key, guard)
	})
}
func (set *ExecutionLanes) TransferLeader(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) error {
	return set.withGroup(key, func(host *Host) error { return host.TransferLeader(key, guard) })
}
func (set *ExecutionLanes) CancelLeaderTransfer(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) error {
	return set.withGroup(key, func(host *Host) error { return host.CancelLeaderTransfer(key, guard) })
}
func (set *ExecutionLanes) LeaderTransferOutcome(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) (raftmember.LeaderTransferOutcome, bool, error) {
	var (
		outcome raftmember.LeaderTransferOutcome
		settled bool
	)
	err := set.withGroup(key, func(host *Host) error {
		var err error
		outcome, settled, err = host.LeaderTransferOutcome(key, guard)
		return err
	})
	return outcome, settled, err
}

func (set *ExecutionLanes) RequestTick(key raftmember.GroupKey) error {
	return set.withGroupQueued(key, func(host *Host) error { return host.RequestTick(key) })
}

func (set *ExecutionLanes) HasActiveGroups() bool {
	if set == nil || set.state.Load() != executionLanesOpen {
		return false
	}
	for index := range set.lanes {
		if set.lanes[index].host.HasActiveGroups() {
			return true
		}
	}
	return false
}

func (set *ExecutionLanes) requestTickActiveLane(laneIndex int) (int, int, error) {
	if set == nil || set.state.Load() != executionLanesOpen {
		return 0, 0, ErrHostClosed
	}
	if laneIndex < 0 || laneIndex >= len(set.lanes) {
		return 0, 0, ErrExecutionLane
	}
	lane := &set.lanes[laneIndex]
	if !lane.host.HasActiveGroups() {
		return 0, 0, nil
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return 0, 0, ErrHostClosed
	}
	ticked, skipped, err := lane.host.RequestTickActive()
	if err != nil {
		lane.counters.failures.Add(1)
	}
	return ticked, skipped, err
}

func (set *ExecutionLanes) WakeGroup(key raftmember.GroupKey) error {
	return set.withGroupQueued(key, func(host *Host) error { return host.WakeGroup(key) })
}

// WakeIfQuiescent wakes key only when it is quiesced and reports whether it
// did. An awake group costs one lane lock and nothing else.
func (set *ExecutionLanes) WakeIfQuiescent(key raftmember.GroupKey) (bool, error) {
	lane, err := set.laneFor(key)
	if err != nil {
		return false, err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	if set.state.Load() != executionLanesOpen {
		return false, ErrHostClosed
	}
	woke, err := lane.host.WakeIfQuiescent(key)
	if woke {
		lane.syncSnapshotLocked()
	}
	return woke, err
}

func (set *ExecutionLanes) WakeAll() int {
	if set == nil || set.state.Load() != executionLanesOpen {
		return 0
	}
	total := 0
	for index := range set.lanes {
		lane := &set.lanes[index]
		lane.mu.Lock()
		if set.state.Load() == executionLanesOpen {
			total += lane.host.WakeAll()
		}
		lane.mu.Unlock()
	}
	return total
}

// WakeQuiescentGroups applies Host.WakeQuiescentGroups to every lane.
func (set *ExecutionLanes) WakeQuiescentGroups(match QuiescentMatch) int {
	if set == nil || set.state.Load() != executionLanesOpen {
		return 0
	}
	total := 0
	for index := range set.lanes {
		lane := &set.lanes[index]
		lane.mu.Lock()
		if set.state.Load() == executionLanesOpen {
			total += lane.host.WakeQuiescentGroups(match)
		}
		lane.mu.Unlock()
	}
	return total
}

func (set *ExecutionLanes) IsIdleQuiescent(key raftmember.GroupKey) (bool, error) {
	lane, err := set.laneFor(key)
	if err != nil {
		return false, err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return false, ErrHostClosed
	}
	quiescent, err := lane.host.IsIdleQuiescent(key)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return quiescent, err
}

func (set *ExecutionLanes) IdleQuiescentCount() int {
	if set == nil || set.state.Load() != executionLanesOpen {
		return 0
	}
	total := 0
	for index := range set.lanes {
		lane := &set.lanes[index]
		lane.mu.Lock()
		if set.state.Load() == executionLanesOpen {
			total += lane.host.IdleQuiescentCount()
		}
		lane.mu.Unlock()
	}
	return total
}

func (set *ExecutionLanes) RequestCampaign(key raftmember.GroupKey) error {
	return set.withGroupQueued(key, func(host *Host) error { return host.RequestCampaign(key) })
}

func (set *ExecutionLanes) Publication(key raftmember.GroupKey) (raftmodel.Publication, error) {
	lane, err := set.laneFor(key)
	if err != nil {
		return raftmodel.Publication{}, err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return raftmodel.Publication{}, ErrHostClosed
	}
	result, err := lane.host.Publication(key)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return result, err
}

// ConfigurationReplay serializes capability acquisition with the owning lane.
// Entry verification through the returned capability does not acquire the lane.
func (set *ExecutionLanes) ConfigurationReplay(key raftmember.GroupKey) (raftmember.CommittedConfigurationReplay, error) {
	lane, err := set.laneFor(key)
	if err != nil {
		return nil, err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return nil, ErrHostClosed
	}
	result, err := lane.host.ConfigurationReplay(key)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return result, err
}

func (set *ExecutionLanes) SnapshotState(key raftmember.GroupKey) (replicatedstate.State, error) {
	lane, err := set.laneFor(key)
	if err != nil {
		return replicatedstate.State{}, err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return replicatedstate.State{}, ErrHostClosed
	}
	result, err := lane.host.SnapshotState(key)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return result, err
}

func (set *ExecutionLanes) SnapshotAuthorizationFence(
	key raftmember.GroupKey,
) (replicatedstate.SnapshotFence, error) {
	lane, err := set.laneFor(key)
	if err != nil {
		return replicatedstate.SnapshotFence{}, err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return replicatedstate.SnapshotFence{}, ErrHostClosed
	}
	result, err := lane.host.SnapshotAuthorizationFence(key)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return result, err
}

func (set *ExecutionLanes) PublishedLogicalEpochs(
	key raftmember.GroupKey,
) (policy, protection, ownership, schema, routing, generation uint64, ok bool) {
	lane, err := set.laneFor(key)
	if err != nil {
		return 0, 0, 0, 0, 0, 0, false
	}
	snap := lane.snapshot.Load()
	if snap == nil || snap.closed {
		return 0, 0, 0, 0, 0, 0, false
	}
	slot := snap.lookupSlot(key)
	if slot == nil {
		return 0, 0, 0, 0, 0, 0, false
	}
	entry := slot.Load()
	if entry == nil || !entry.ok {
		return 0, 0, 0, 0, 0, 0, false
	}
	return entry.policy, entry.protection, entry.ownership, entry.schema, entry.routing, entry.generation, true
}

func (set *ExecutionLanes) SnapshotBaseCertificate(
	key raftmember.GroupKey,
) (replicatedstate.SnapshotBaseCertificate, error) {
	lane, err := set.laneFor(key)
	if err != nil {
		return replicatedstate.SnapshotBaseCertificate{}, err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return replicatedstate.SnapshotBaseCertificate{}, ErrHostClosed
	}
	result, err := lane.host.SnapshotBaseCertificate(key)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return result, err
}

func (set *ExecutionLanes) Status(key raftmember.GroupKey) (raftmember.RuntimeStatus, error) {
	lane, err := set.laneFor(key)
	if err != nil {
		return raftmember.RuntimeStatus{}, err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return raftmember.RuntimeStatus{}, ErrHostClosed
	}
	result, err := lane.host.Status(key)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return result, err
}

func (set *ExecutionLanes) Progress(
	key raftmember.GroupKey,
	memberID uint64,
) (raftmodel.MemberProgress, bool, error) {
	lane, err := set.laneFor(key)
	if err != nil {
		return raftmodel.MemberProgress{}, false, err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return raftmodel.MemberProgress{}, false, ErrHostClosed
	}
	result, found, err := lane.host.Progress(key, memberID)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return result, found, err
}

func (set *ExecutionLanes) DurablePromotion(
	key raftmember.GroupKey,
	memberID uint64,
) (raftmember.DurablePromotionProof, bool, error) {
	lane, err := set.laneFor(key)
	if err != nil {
		return raftmember.DurablePromotionProof{}, false, err
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return raftmember.DurablePromotionProof{}, false, ErrHostClosed
	}
	result, found, err := lane.host.DurablePromotion(key, memberID)
	if err != nil {
		lane.counters.rejected.Add(1)
	}
	return result, found, err
}

// RunOne executes one bounded Host turn on lane. Callers may dedicate one
// goroutine per lane or invoke distinct lane indices concurrently.
func (set *ExecutionLanes) RunOne(index int) (Progress, bool, error) {
	if set == nil || index < 0 || index >= len(set.lanes) {
		return Progress{}, false, ErrExecutionLane
	}
	lane := &set.lanes[index]
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return Progress{}, false, ErrHostClosed
	}
	progress, done, err := lane.host.runOneForLane(lane)
	if done {
		lane.syncGroupEpochsLocked(progress.Group)
		lane.counters.progressed.Add(1)
	} else {
		lane.syncSnapshotLocked()
		lane.syncReadAuthorityTableLocked()
	}
	if err != nil {
		lane.counters.failures.Add(1)
	}
	return progress, done, err
}

// PopOutbound transfers one message from a specific lane. Per-lane outboxes
// intentionally avoid a cross-core global queue and its head-of-line blocking.
func (set *ExecutionLanes) PopOutbound(index int) (raftmember.OutboundMessage, bool, error) {
	if set == nil || index < 0 || index >= len(set.lanes) {
		return raftmember.OutboundMessage{}, false, ErrExecutionLane
	}
	lane := &set.lanes[index]
	lane.mu.Lock()
	defer lane.mu.Unlock()
	lane.counters.calls.Add(1)
	if set.state.Load() != executionLanesOpen {
		lane.counters.rejected.Add(1)
		return raftmember.OutboundMessage{}, false, ErrHostClosed
	}
	message, ok := lane.host.PopOutbound()
	return message, ok, nil
}

// StatsInto appends one exact snapshot per lane in lane order. Under concurrent
// work the returned slice is an exact per-lane vector cut, not a globally
// atomic snapshot across lanes. Reusing capacity for every lane allocates no
// memory.
func (set *ExecutionLanes) StatsInto(dst []ExecutionLaneStats) []ExecutionLaneStats {
	if set == nil {
		return dst
	}
	for index := range set.lanes {
		lane := &set.lanes[index]
		lane.mu.Lock()
		host := lane.host
		stats := ExecutionLaneStats{Lane: index,
			Calls: lane.counters.calls.Load(), Rejected: lane.counters.rejected.Load(),
			Progressed: lane.counters.progressed.Load(), Failures: lane.counters.failures.Load()}
		if host != nil {
			stats.Groups, stats.Runnable = len(host.groups), host.runnableLen()
			stats.QueueItems, stats.QueueBytes = host.queueItems, host.queueBytes
			stats.OutboxItems, stats.OutboxBytes = host.outbox.len(), host.outboxBytes
		}
		lane.mu.Unlock()
		dst = append(dst, stats)
	}
	return dst
}

// Close atomically stops new admission and locks every lane in ascending order.
// Its first close attempt performs a read-only all-lane settlement preflight;
// any pending settlement restores the open state with no Runtime, queue, or
// lane mutation so RunOne can retry it. After a successful preflight, queues
// and Runtimes close in lane order. A failed Runtime close leaves the set in
// closing state, remains owned, and is retried by a later Close call.
func (set *ExecutionLanes) Close() error {
	if set == nil {
		return nil
	}
	set.closeMu.Lock()
	defer set.closeMu.Unlock()
	state := set.state.Load()
	if state == executionLanesClosed {
		return nil
	}
	firstAttempt := state == executionLanesOpen
	if firstAttempt {
		set.state.Store(executionLanesClosing)
	}
	for index := range set.lanes {
		set.lanes[index].mu.Lock()
	}
	defer func() {
		for index := len(set.lanes) - 1; index >= 0; index-- {
			set.lanes[index].mu.Unlock()
		}
	}()
	if firstAttempt {
		for index := range set.lanes {
			host := set.lanes[index].host
			if host != nil && host.hasPendingResultSettlement() {
				set.state.Store(executionLanesOpen)
				return errors.Join(ErrGroupBusy, raftmember.ErrResultSettlementPending)
			}
		}
	}
	var joined error
	for index := range set.lanes {
		lane := &set.lanes[index]
		lane.invalidateAllReadAuthorityLocked()
		if lane.host != nil {
			joined = errors.Join(joined, lane.host.Close())
			lane.syncSnapshotLocked()
			lane.syncReadAuthorityTableLocked()
		}
	}
	if joined == nil {
		set.state.Store(executionLanesClosed)
	}
	return joined
}
