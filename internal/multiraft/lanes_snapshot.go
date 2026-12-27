package multiraft

import (
	"encoding/binary"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
)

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

// laneSlots is an open-addressed table shared by the epoch and read
// authority snapshots. Keys and slot addresses are immutable once published.
// An empty bucket has no slot. An invalidated group still owns its slot,
// but the slot's atomic pointer is nil.
type laneSlots[T any] []struct {
	key  raftmember.GroupKey
	slot *atomic.Pointer[T]
}

// laneGroupSnapshot is an immutable open-addressed slot table of active groups
// in one lane whose per-group entries update lock-free in O(1) via
// atomic.Pointer without cloning the table on every epoch change or calling
// into the Go map runtime on reads.
type laneGroupSnapshot struct {
	closed bool
	count  int
	slots  laneSlots[laneGroupSnapshotEntry] // power-of-two table (slot == nil means empty)
}

func (slots laneSlots[T]) lookup(key raftmember.GroupKey) *atomic.Pointer[T] {
	if len(slots) == 0 {
		return nil
	}
	mask := uint64(len(slots) - 1)
	for pos := hashGroupKey(key) & mask; ; pos = (pos + 1) & mask {
		entry := &slots[pos]
		if entry.slot == nil || entry.key == key {
			return entry.slot
		}
	}
}

func (slots laneSlots[T]) insert(key raftmember.GroupKey, slot *atomic.Pointer[T]) {
	mask := uint64(len(slots) - 1)
	for pos := hashGroupKey(key) & mask; ; pos = (pos + 1) & mask {
		if slots[pos].slot == nil {
			slots[pos].key = key
			slots[pos].slot = slot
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
	slots     laneSlots[laneReadAuthorityEntry] // power-of-two table (slot == nil means empty)
}

func (snap *laneReadAuthoritySnapshot) lookupSlot(key raftmember.GroupKey) *atomic.Pointer[laneReadAuthorityEntry] {
	if snap.hasSingle {
		if snap.singleKey == key {
			return snap.single
		}
		return nil
	}
	return snap.slots.lookup(key)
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

func (lane *executionLane) invalidateIneligibleSlotLocked(key raftmember.GroupKey, slot *atomic.Pointer[laneReadAuthorityEntry]) {
	group := lane.host.groups[key]
	if groupEligibleForReadAuthority(group) {
		return
	}
	if slot != nil && slot.Load() != nil {
		slot.Store(nil)
	}
	if group != nil {
		group.readAuthoritySlot = nil
	}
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
			lane.invalidateIneligibleSlotLocked(prev.singleKey, prev.single)
		} else {
			for _, entry := range prev.slots {
				if entry.slot != nil {
					lane.invalidateIneligibleSlotLocked(entry.key, entry.slot)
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
	next := &laneReadAuthoritySnapshot{}
	if activeCount == 1 {
		next.hasSingle = true
		next.singleKey = onlyKey
		next.single = prev.bindSlotLocked(onlyKey, onlyGroup)
	} else if activeCount > 1 {
		next.slots = make(laneSlots[laneReadAuthorityEntry], groupSlotTableSize(activeCount))
		for key, group := range lane.host.groups {
			if groupEligibleForReadAuthority(group) {
				next.slots.insert(key, prev.bindSlotLocked(key, group))
			}
		}
	}
	lane.readAuthoritySnap.Store(next)
	lane.readAuthorityRev = lane.host.snapshotRev
}

// bindSlotLocked preserves slot identity across membership changes, even
// when the existing slot is invalidated. Only a new slot needs a snapshot.
func (prev *laneReadAuthoritySnapshot) bindSlotLocked(
	key raftmember.GroupKey, group *groupState,
) *atomic.Pointer[laneReadAuthorityEntry] {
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
	return slot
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
	slots := make(laneSlots[laneGroupSnapshotEntry], groupSlotTableSize(len(lane.host.groups)))
	count := 0
	for key, group := range lane.host.groups {
		if entry, ok := captureGroupSnapshotEntry(group); ok {
			slot := new(atomic.Pointer[laneGroupSnapshotEntry])
			copyEntry := entry
			slot.Store(&copyEntry)
			slots.insert(key, slot)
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
	if slot := snap.slots.lookup(key); slot != nil {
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
	slots := make(laneSlots[laneGroupSnapshotEntry], groupSlotTableSize(nextCount))
	for _, entry := range snap.slots {
		if entry.slot != nil {
			slots.insert(entry.key, entry.slot)
		}
	}
	slot := new(atomic.Pointer[laneGroupSnapshotEntry])
	copyEntry := nextEntry
	slot.Store(&copyEntry)
	slots.insert(key, slot)
	lane.snapshot.Store(&laneGroupSnapshot{count: nextCount, slots: slots})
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
	slot := snap.slots.lookup(key)
	if slot == nil {
		return 0, 0, 0, 0, 0, 0, false
	}
	entry := slot.Load()
	if entry == nil || !entry.ok {
		return 0, 0, 0, 0, 0, 0, false
	}
	return entry.policy, entry.protection, entry.ownership, entry.schema, entry.routing, entry.generation, true
}
