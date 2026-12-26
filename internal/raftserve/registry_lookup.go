package raftserve

import (
	"github.com/thesyncim/vibedb/internal/raftmember"
)

func (registry *Registry) recordLookupProbes(probes int) {
	registry.stats.LastLookupProbes = probes
	if probes > registry.stats.PeakLookupProbes {
		registry.stats.PeakLookupProbes = probes
	}
}

func (registry *Registry) findEntryLocked(
	identity commandIdentity,
	hash uint64,
) (entry uint32, table uint32, found bool, err error) {
	mask := uint64(len(registry.table) - 1)
	probes := 0
	for offset := uint64(0); offset < uint64(len(registry.table)); offset++ {
		probes++
		index := uint32((hash + offset) & mask)
		slot := &registry.table[index]
		switch slot.state {
		case tableEmpty:
			registry.recordLookupProbes(probes)
			return noIndex, index, false, nil
		case tableOccupied:
			if int(slot.entry) >= len(registry.entries) {
				registry.recordLookupProbes(probes)
				return noIndex, noIndex, false, ErrRegistryCorrupt
			}
			candidate := &registry.entries[slot.entry]
			if !candidate.active || candidate.generation != slot.generation ||
				candidate.tableSlot != index ||
				int(candidate.tenantLen) > tenantSlotBytes ||
				int(candidate.completionLen) > completionSlotBytes ||
				candidate.position.group == (raftmember.GroupKey{}) ||
				(candidate.attemptCount == 0) != (candidate.attemptHead == noIndex) {
				registry.recordLookupProbes(probes)
				return noIndex, noIndex, false, ErrRegistryCorrupt
			}
			if slot.hash == hash && registry.entryPositionEqual(slot.entry, candidate, identity) {
				registry.recordLookupProbes(probes)
				return slot.entry, index, true, nil
			}
		default:
			registry.recordLookupProbes(probes)
			return noIndex, noIndex, false, ErrRegistryCorrupt
		}
	}
	registry.recordLookupProbes(probes)
	return noIndex, noIndex, false, ErrIdentityCapacity
}

func (registry *Registry) findGroupLocked(
	group raftmember.GroupKey,
) (uint32, bool, error) {
	hash := hashGroup(registry.seed, group) & registry.hashMask
	mask := uint64(len(registry.groupTable) - 1)
	for offset := uint64(0); offset < uint64(len(registry.groupTable)); offset++ {
		index := uint32((hash + offset) & mask)
		slot := &registry.groupTable[index]
		switch slot.state {
		case tableEmpty:
			return index, false, nil
		case tableOccupied:
			if slot.hash == hash && slot.group == group {
				return index, true, nil
			}
		default:
			return noIndex, false, ErrRegistryCorrupt
		}
	}
	return noIndex, false, ErrGroupCapacity
}

func (registry *Registry) groupOwnerEpochLocked(group raftmember.GroupKey) (uint64, error) {
	index, found, err := registry.findGroupLocked(group)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, ErrRegistryCorrupt
	}
	slot := &registry.groupTable[index]
	if slot.identityCount == 0 || slot.entryHead == noIndex {
		return 0, ErrRegistryCorrupt
	}
	return slot.ownerEpoch, nil
}

func (registry *Registry) tenantSlot(index uint32) []byte {
	if int(index) >= len(registry.entries) {
		return nil
	}
	start := int(index) * tenantSlotBytes
	return registry.tenantArena[start : start+tenantSlotBytes : start+tenantSlotBytes]
}

func (registry *Registry) completionSlot(index uint32) []byte {
	if int(index) >= len(registry.entries) {
		return nil
	}
	start := int(index) * completionSlotBytes
	return registry.completionArena[start : start+completionSlotBytes : start+completionSlotBytes]
}

// Stats returns current live use and immutable capacity bounds.
