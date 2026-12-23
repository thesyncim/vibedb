package raftstore

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"time"

	"github.com/thesyncim/vibedb/internal/raftstore/seglog"
	pb "go.etcd.io/raft/v3/raftpb"
)

// BeginIncarnations durably allocates the exact next incarnation for each
// caller-sorted group in one control wave and one durability barrier.
func (s *NodeStore) BeginIncarnations(groups []uint64) ([]GroupIncarnation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return nil, err
	}
	if s.sequencer != nil {
		return nil, ErrSequencerActive
	}
	if len(groups) == 0 || len(groups) > MaxPersistGroupBatches {
		return nil, ErrInvalid
	}
	requests := make([]GroupIncarnation, len(groups))
	if err := s.beginIncarnationsLocked(groups, requests); err != nil {
		return requests, err
	}
	return requests, nil
}

func (s *NodeStore) beginIncarnationsSequenced(groups []uint64, requests []GroupIncarnation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return err
	}
	if s.sequencer == nil {
		return ErrInvalid
	}
	return s.beginIncarnationsLocked(groups, requests)
}

func (s *NodeStore) beginIncarnationsLocked(groups []uint64, requests []GroupIncarnation) error {
	if len(groups) == 0 || len(groups) > MaxPersistGroupBatches || len(requests) != len(groups) {
		return ErrInvalid
	}
	const op = "begin group incarnation"
	for i, group := range groups {
		if i > 0 && groups[i-1] >= group {
			return groupRefusal(op, group, ErrInvalid, "log keys not ascending after %d", groups[i-1])
		}
		if _, err := s.activeGroupLocked(op, group, ErrInvalid); err != nil {
			return err
		}
		state, ok := s.engine.Summary(group)
		if !ok {
			return groupRefusal(op, group, ErrInvalid, "registered group has no log summary")
		}
		if state.NodeIncarnation == math.MaxUint64 {
			return groupRefusal(op, group, ErrInvalid, "incarnation %d is exhausted", state.NodeIncarnation)
		}
		requests[i] = GroupIncarnation{GroupID: group, Incarnation: state.NodeIncarnation + 1}
	}
	if err := s.persistIncarnationsLocked(requests); err != nil {
		return err
	}
	return nil
}

// PersistIncarnations is the exact retry form for an allocation whose sync
// outcome was unknown. A request already durable with ReadyID zero is omitted.
func (s *NodeStore) PersistIncarnations(requests []GroupIncarnation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return err
	}
	if s.sequencer != nil {
		return ErrSequencerActive
	}
	return s.persistIncarnationsLocked(requests)
}

func (s *NodeStore) persistIncarnationsSequenced(requests []GroupIncarnation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return err
	}
	if s.sequencer == nil {
		return ErrInvalid
	}
	return s.persistIncarnationsLocked(requests)
}

func (s *NodeStore) persistIncarnationsLocked(requests []GroupIncarnation) error {
	if len(requests) == 0 || len(requests) > MaxPersistGroupBatches {
		return ErrInvalid
	}
	if err := s.proveNamespace(); err != nil {
		s.poisonWithStateLock(err)
		return err
	}
	if flushErr := s.flushAllCommitHintsDecoupledLocked(); flushErr != nil {
		return flushErr
	}
	mapped := 0
	var canonical [MaxPersistGroupBatches * 16]byte
	const op = "persist group incarnation"
	for i, request := range requests {
		if request.Incarnation == 0 || i > 0 && requests[i-1].GroupID >= request.GroupID {
			return groupRefusal(op, request.GroupID, ErrInvalid, "incarnation %d or log key order is invalid", request.Incarnation)
		}
		if _, err := s.activeGroupLocked(op, request.GroupID, ErrInvalid); err != nil {
			return err
		}
		state, ok := s.engine.Summary(request.GroupID)
		if !ok {
			return groupRefusal(op, request.GroupID, ErrInvalid, "registered group has no log summary")
		}
		if request.Incarnation == state.NodeIncarnation && state.ReadyID == 0 {
			continue
		}
		if request.Incarnation != state.NodeIncarnation+1 {
			return groupRefusal(op, request.GroupID, ErrInvalid,
				"incarnation %d does not follow durable incarnation %d (ready %d)", request.Incarnation, state.NodeIncarnation, state.ReadyID)
		}
		binary.LittleEndian.PutUint64(canonical[mapped*16:mapped*16+8], request.GroupID)
		binary.LittleEndian.PutUint64(canonical[mapped*16+8:mapped*16+16], request.Incarnation)
		s.waveBatches[mapped] = seglog.ReadyBatch{GroupID: request.GroupID, BeginIncarnation: request.Incarnation}
		mapped++
	}
	if mapped == 0 {
		return nil
	}
	digest := sha256.Sum256(canonical[:mapped*16])
	var id seglog.WaveID
	copy(id[:], digest[:16])
	wave := seglog.Wave{ID: id, Batches: s.waveBatches[:mapped]}
	if err := s.engine.PersistWave(wave); err != nil {
		if fatal := s.engine.FatalError(); fatal != nil {
			s.poisonWithStateLock(fatal)
			return errors.Join(ErrPersistenceUnknown, err, fatal)
		}
		if errors.Is(err, seglog.ErrBackpressure) {
			return errors.Join(ErrDurabilityBackpressure, err)
		}
		return s.rejectedWave("persist group incarnations", wave, err)
	}
	if err := s.proveNamespace(); err != nil {
		s.poisonWithStateLock(err)
		return errors.Join(ErrPersistenceUnknown, err)
	}
	return nil
}

// RegisterGroup atomically publishes an exact portable group descriptor and
// begins incarnation one in the same authenticated log frame and data sync.
// An existing descriptor returns its current incarnation without a write;
// initial CreateNodeStore groups return zero until their first runtime starts.
// It is disabled once the node sequencer owns submission ordering.
func (s *NodeStore) RegisterGroup(descriptor GroupDescriptor) (GroupIncarnation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return GroupIncarnation{}, err
	}
	if s.sequencer != nil {
		return GroupIncarnation{}, ErrSequencerActive
	}
	return s.registerGroupLocked(descriptor, nil)
}

// RegisterGroupWithSnapshot provisions a group with an immutable application
// checkpoint. The descriptor, initial term/commit and incarnation become
// authoritative together in one node-log wave, after the checkpoint is durable.
// This is a cold path; while a sequencer owns the store, use a Submission.
// An exact retry is accepted while this checkpoint is still the group's base;
// a conflicting or superseded base never silently resets existing Raft state.
// A retry preserves the current incarnation, including zero for initial groups
// that have never started a runtime.
func (s *NodeStore) RegisterGroupWithSnapshot(descriptor GroupDescriptor, snapshot *pb.Snapshot) (GroupIncarnation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return GroupIncarnation{}, err
	}
	if s.sequencer != nil {
		return GroupIncarnation{}, ErrSequencerActive
	}
	if snapshot == nil {
		return GroupIncarnation{}, ErrInvalid
	}
	return s.registerGroupLocked(descriptor, snapshot)
}

// registerGroupSequencedAt is the node-log publication primitive used by a
// dynamic learner install. The requested incarnation is authenticated in the
// same descriptor/checkpoint wave; it is never inferred from a local counter
// after the controller has committed the target identity.
func (s *NodeStore) registerGroupSequencedAt(
	descriptor GroupDescriptor, snapshot *pb.Snapshot, incarnation uint64, replaces *GroupDescriptor,
) (GroupIncarnation, error) {
	s.mu.Lock()
	if err := s.usable(); err != nil {
		s.mu.Unlock()
		return GroupIncarnation{}, err
	}
	if s.sequencer == nil {
		s.mu.Unlock()
		return GroupIncarnation{}, ErrInvalid
	}
	result, previousCP, err := s.registerGroupLockedMode(descriptor, snapshot, incarnation, true, replaces)
	s.mu.Unlock()
	if err == nil && previousCP.id != ([16]byte{}) {
		s.reclaimSupersededCheckpoint(previousCP.group, previousCP.id)
	}
	return result, err
}

func (s *NodeStore) registerGroupLocked(descriptor GroupDescriptor, snapshot *pb.Snapshot) (GroupIncarnation, error) {
	result, _, err := s.registerGroupLockedMode(descriptor, snapshot, 1, false, nil)
	return result, err
}

func (s *NodeStore) registerGroupLockedAt(
	descriptor GroupDescriptor, snapshot *pb.Snapshot, incarnation uint64,
) (GroupIncarnation, error) {
	result, _, err := s.registerGroupLockedMode(descriptor, snapshot, incarnation, true, nil)
	return result, err
}

// Ordinary descriptor retries preserve the existing incarnation. Dynamic installs
// must additionally match the incarnation committed by their controller.
func (s *NodeStore) registerGroupLockedMode(descriptor GroupDescriptor, snapshot *pb.Snapshot, incarnation uint64, exactIncarnation bool, replaces *GroupDescriptor) (GroupIncarnation, groupCheckpointKey, error) {
	if descriptor.LogKey != 0 || validateGroupDescriptor(descriptor, true) != nil {
		return GroupIncarnation{}, groupCheckpointKey{}, ErrBounds
	}
	if incarnation == 0 {
		return GroupIncarnation{}, groupCheckpointKey{}, ErrInvalid
	}
	if snapshot != nil {
		if err := validateSnapshotBase(snapshot, descriptor.MemberID); err != nil {
			return GroupIncarnation{}, groupCheckpointKey{}, err
		}
	}
	position, found := slices.BinarySearchFunc(s.descriptorOrder, descriptor.GroupID, func(index uint32, target [16]byte) int {
		return bytes.Compare(s.descriptors[index].GroupID[:], target[:])
	})
	var previous GroupDescriptor
	var previousCP groupCheckpointKey
	var retiredIncarnation uint64
	if !found && replaces != nil {
		return GroupIncarnation{}, groupCheckpointKey{}, ErrIdentityMismatch
	}
	if found && replaces != nil {
		existing := s.descriptors[s.descriptorOrder[position]]
		request := descriptor
		request.LogKey = existing.LogKey
		if existing == request {
			var predecessor GroupDescriptor
			for _, retained := range s.descriptors[:existing.LogKey-1] {
				if isRetiredGroupDescriptor(retained) {
					continue
				}
				if retained.GroupID == existing.GroupID {
					predecessor = retained
				}
			}
			if predecessor != *replaces {
				return GroupIncarnation{}, groupCheckpointKey{}, ErrIdentityMismatch
			}
		} else {
			if existing != *replaces || !replacementDescriptor(existing, descriptor) || snapshot == nil {
				return GroupIncarnation{}, groupCheckpointKey{}, ErrIdentityMismatch
			}
			conf := snapshot.GetMetadata().GetConfState()
			if slices.Contains(conf.Voters, existing.MemberID) || slices.Contains(conf.Learners, existing.MemberID) ||
				len(conf.VotersOutgoing) != 0 || len(conf.LearnersNext) != 0 || conf.GetAutoLeave() {
				return GroupIncarnation{}, groupCheckpointKey{}, ErrIdentityMismatch
			}
			state, ok := s.engine.Summary(existing.LogKey)
			if !ok || state.NodeIncarnation == math.MaxUint64 {
				return GroupIncarnation{}, groupCheckpointKey{}, ErrCorrupt
			}
			metadata, ok := s.engine.Metadata(existing.LogKey)
			if !ok || snapshot.GetMetadata().GetIndex() < metadata.Hard.Commit {
				return GroupIncarnation{}, groupCheckpointKey{}, ErrRetryConflict
			}
			for _, retained := range s.descriptors {
				if isRetiredGroupDescriptor(retained) {
					continue
				}
				if retained.GroupID == descriptor.GroupID &&
					(retained.MemberID == descriptor.MemberID || retained.StoreID == descriptor.StoreID) {
					return GroupIncarnation{}, groupCheckpointKey{}, ErrIdentityMismatch
				}
			}
			previous, retiredIncarnation = existing, state.NodeIncarnation+1
			if metadata.Checkpoint.ID != ([16]byte{}) {
				previousCP = groupCheckpointKey{group: existing.LogKey, id: metadata.Checkpoint.ID}
			}
		}
	}
	if found && previous.LogKey == 0 {
		existing := s.descriptors[s.descriptorOrder[position]]
		request := descriptor
		request.LogKey = existing.LogKey
		if existing != request {
			return GroupIncarnation{}, groupCheckpointKey{}, ErrIdentityMismatch
		}
		state, ok := s.engine.Summary(existing.LogKey)
		// CreateNodeStore installs initial groups before their first runtime
		// incarnation. Zero is valid here: an exact retry must return the
		// retained fence, not reject or silently mint a new one.
		if !ok {
			return GroupIncarnation{}, groupCheckpointKey{}, ErrCorrupt
		}
		if snapshot != nil {
			metadata, ok := s.engine.Metadata(existing.LogKey)
			if !ok {
				return GroupIncarnation{}, groupCheckpointKey{}, ErrCorrupt
			}
			if metadata.Checkpoint.Index != snapshot.GetMetadata().GetIndex() ||
				metadata.Checkpoint.Term != snapshot.GetMetadata().GetTerm() {
				return GroupIncarnation{}, groupCheckpointKey{}, ErrRetryConflict
			}
			retained, err := s.loadCheckpoint(existing.LogKey, metadata.Checkpoint)
			if err != nil {
				return GroupIncarnation{}, groupCheckpointKey{}, err
			}
			// Compare the canonical wire payload, not protobuf pointer presence.
			want, err := marshalSnapshot(snapshot)
			if err != nil {
				return GroupIncarnation{}, groupCheckpointKey{}, err
			}
			got, err := marshalSnapshot(retained)
			if err != nil {
				return GroupIncarnation{}, groupCheckpointKey{}, err
			}
			if !bytes.Equal(got, want) {
				return GroupIncarnation{}, groupCheckpointKey{}, ErrRetryConflict
			}
		}
		if exactIncarnation && state.NodeIncarnation != incarnation {
			return GroupIncarnation{}, groupCheckpointKey{}, ErrRetryConflict
		}
		return GroupIncarnation{GroupID: existing.LogKey, Incarnation: state.NodeIncarnation}, groupCheckpointKey{}, nil
	}
	// Capacity limits apply to new groups, not exact unknown-outcome retries.
	if len(s.descriptors) == cap(s.descriptors) || s.nextLogKey == 0 || s.nextLogKey >= nodeDescriptorGroup {
		return GroupIncarnation{}, groupCheckpointKey{}, ErrBounds
	}
	descriptor.LogKey = s.nextLogKey
	var checkpoint seglog.Checkpoint
	if snapshot != nil {
		var err error
		checkpoint, err = s.publishCheckpointPinnedKey(descriptor.LogKey, snapshot)
		if err != nil {
			return GroupIncarnation{}, groupCheckpointKey{}, err
		}
		defer s.unpinCheckpoint(descriptor.LogKey, checkpoint.ID)
		if s.checkpointHookTest != nil {
			if err = s.checkpointHookTest(CheckpointBeforeLogReference); err != nil {
				return GroupIncarnation{}, groupCheckpointKey{}, err
			}
		}
	}
	if err := s.engine.ReserveGroup(descriptor.LogKey, int(s.bounds.maxEntriesPerGroup)); err != nil {
		return GroupIncarnation{}, groupCheckpointKey{}, err
	}
	s.plainArena = s.plainArena[:0]
	var err error
	s.plainArena, err = appendGroupDescriptor(s.plainArena, descriptor)
	if err != nil {
		return GroupIncarnation{}, groupCheckpointKey{}, err
	}
	s.waveEntryArena[0] = seglog.Entry{Index: descriptor.LogKey, Term: 1, DataOffset: 0, DataBytes: uint64(len(s.plainArena))}
	s.waveBatches[0] = seglog.ReadyBatch{GroupID: descriptor.LogKey, BeginIncarnation: incarnation}
	if snapshot != nil {
		s.waveCheckpoint[0] = checkpoint
		s.waveHard[0] = seglog.HardState{Term: checkpoint.Term, Commit: checkpoint.Index}
		s.waveBatches[0].Checkpoint, s.waveBatches[0].Hard = &s.waveCheckpoint[0], &s.waveHard[0]
	}
	s.waveHard[1] = seglog.HardState{Term: 1, Commit: descriptor.LogKey}
	s.waveBatches[1] = seglog.ReadyBatch{GroupID: nodeDescriptorGroup, Entries: s.waveEntryArena[:1:1], Hard: &s.waveHard[1]}
	digest := sha256.Sum256(s.plainArena)
	if snapshot != nil {
		var identity [48]byte
		copy(identity[:32], digest[:])
		copy(identity[32:], checkpoint.ID[:])
		digest = sha256.Sum256(identity[:])
	}
	var waveID seglog.WaveID
	copy(waveID[:], digest[:16])
	waveCount := 2
	if previous.LogKey != 0 {
		s.waveBatches[2] = seglog.ReadyBatch{GroupID: previous.LogKey, BeginIncarnation: retiredIncarnation}
		waveCount = 3
		// Physical waves use ascending log keys; the old replica predates
		// both the new replica and the descriptor catalog.
		s.waveBatches[0], s.waveBatches[1], s.waveBatches[2] = s.waveBatches[2], s.waveBatches[0], s.waveBatches[1]
	}
	if err = s.packWaveExtents(waveID, waveCount); err != nil {
		return GroupIncarnation{}, groupCheckpointKey{}, err
	}
	if err = s.engine.PersistWave(seglog.Wave{ID: waveID, Batches: s.waveBatches[:waveCount], Blob: s.cipherArena}); err != nil {
		if fatal := s.engine.FatalError(); fatal != nil {
			s.poisonWithStateLock(fatal)
			return GroupIncarnation{}, groupCheckpointKey{}, errors.Join(ErrPersistenceUnknown, err, fatal)
		}
		return GroupIncarnation{}, groupCheckpointKey{}, err
	}
	if err = s.proveNamespace(); err != nil {
		s.poisonWithStateLock(err)
		return GroupIncarnation{}, groupCheckpointKey{}, errors.Join(ErrPersistenceUnknown, err)
	}
	s.stateMu.Lock()
	s.descriptors = append(s.descriptors, descriptor)
	if !found {
		s.descriptorOrder = append(s.descriptorOrder, 0)
		copy(s.descriptorOrder[position+1:], s.descriptorOrder[position:len(s.descriptorOrder)-1])
	}
	s.descriptorOrder[position] = uint32(len(s.descriptors) - 1)
	s.nextLogKey++
	s.publishStateSnapshotLocked()
	s.publishCoordinatesLocked(nodeDescriptorGroup, nil, nil)
	s.publishCoordinatesLocked(descriptor.LogKey, nil, nil)
	if previous.LogKey != 0 {
		delete(s.commitHints, previous.LogKey)
		s.coordinateMu.Lock()
		delete(s.coordinates, previous.LogKey)
		s.coordinateMu.Unlock()
	}
	s.stateMu.Unlock()
	if previous.LogKey != 0 {
		// Unpin sealed WAL segments held by the superseded replica so dead
		// segments remain reclaimable. Backpressure defers safely to MaintainNodeLog.
		if truncErr := s.truncateDeadLogKeyLocked(previous.LogKey); truncErr != nil && errors.Is(truncErr, ErrPersistenceUnknown) {
			return GroupIncarnation{}, previousCP, truncErr
		}
	}
	return GroupIncarnation{GroupID: descriptor.LogKey, Incarnation: incarnation}, previousCP, nil
}

// RetireGroup durably unregisters an active group from the node-wide log and
// fences its previous log key so no stale runtime incarnation can append to it.
// It is idempotent: retiring a group that is already retired or not registered
// returns nil. While a sequencer owns the store, use Submission.PrepareRetireGroup.
func (s *NodeStore) RetireGroup(groupID [16]byte) error {
	if s == nil || groupID == ([16]byte{}) {
		return ErrInvalid
	}
	for {
		s.mu.Lock()
		if err := s.usable(); err != nil {
			s.mu.Unlock()
			return err
		}
		if s.sequencer != nil {
			s.mu.Unlock()
			return ErrSequencerActive
		}
		retiredCP, err := s.retireGroupLocked(groupID)
		s.mu.Unlock()
		if !errors.Is(err, ErrDurabilityBackpressure) {
			if err == nil && retiredCP.id != ([16]byte{}) {
				s.reclaimSupersededCheckpoint(retiredCP.group, retiredCP.id)
			}
			return err
		}
		if waitErr := s.engine.WaitSeal(); waitErr != nil {
			return errors.Join(ErrPersistenceUnknown, err, waitErr)
		}
		time.Sleep(50 * time.Microsecond)
	}
}

func (s *NodeStore) retireGroupSequenced(groupID [16]byte) error {
	s.mu.Lock()
	if err := s.usable(); err != nil {
		s.mu.Unlock()
		return err
	}
	if s.sequencer == nil {
		s.mu.Unlock()
		return ErrInvalid
	}
	retiredCP, err := s.retireGroupLocked(groupID)
	s.mu.Unlock()
	if err == nil && retiredCP.id != ([16]byte{}) {
		s.reclaimSupersededCheckpoint(retiredCP.group, retiredCP.id)
	}
	return err
}

func (s *NodeStore) retireGroupLocked(groupID [16]byte) (groupCheckpointKey, error) {
	if groupID == ([16]byte{}) {
		return groupCheckpointKey{}, ErrInvalid
	}
	position, found := slices.BinarySearchFunc(s.descriptorOrder, groupID, func(index uint32, target [16]byte) int {
		return bytes.Compare(s.descriptors[index].GroupID[:], target[:])
	})
	if !found {
		return groupCheckpointKey{}, nil
	}
	existing := s.descriptors[s.descriptorOrder[position]]
	state, ok := s.engine.Summary(existing.LogKey)
	if !ok || state.NodeIncarnation == math.MaxUint64 {
		return groupCheckpointKey{}, groupRefusal("retire group", existing.LogKey, ErrCorrupt, "log summary present=%t incarnation %d", ok, state.NodeIncarnation)
	}
	var retiredCP groupCheckpointKey
	if meta, metaOK := s.engine.Metadata(existing.LogKey); metaOK && meta.Checkpoint.ID != ([16]byte{}) {
		retiredCP = groupCheckpointKey{group: existing.LogKey, id: meta.Checkpoint.ID}
	}
	if len(s.descriptors) == cap(s.descriptors) || s.nextLogKey == 0 || s.nextLogKey >= nodeDescriptorGroup {
		return groupCheckpointKey{}, groupRefusal("retire group", existing.LogKey, ErrBounds,
			"descriptor slots %d/%d, next log key %d", len(s.descriptors), cap(s.descriptors), s.nextLogKey)
	}
	retiredIncarnation := state.NodeIncarnation + 1
	tombstone := makeRetiredGroupDescriptor(s.nextLogKey, existing)
	s.plainArena = s.plainArena[:0]
	var err error
	s.plainArena, err = appendGroupDescriptor(s.plainArena, tombstone)
	if err != nil {
		return groupCheckpointKey{}, err
	}
	s.waveEntryArena[0] = seglog.Entry{Index: tombstone.LogKey, Term: 1, DataOffset: 0, DataBytes: uint64(len(s.plainArena))}
	s.waveBatches[0] = seglog.ReadyBatch{GroupID: existing.LogKey, BeginIncarnation: retiredIncarnation}
	s.waveHard[1] = seglog.HardState{Term: 1, Commit: tombstone.LogKey}
	s.waveBatches[1] = seglog.ReadyBatch{GroupID: nodeDescriptorGroup, Entries: s.waveEntryArena[:1:1], Hard: &s.waveHard[1]}
	digest := sha256.Sum256(s.plainArena)
	var waveID seglog.WaveID
	copy(waveID[:], digest[:16])
	if err := s.proveNamespace(); err != nil {
		s.poisonWithStateLock(err)
		return groupCheckpointKey{}, err
	}
	if err = s.packWaveExtents(waveID, 2); err != nil {
		return groupCheckpointKey{}, err
	}
	retireWave := seglog.Wave{ID: waveID, Batches: s.waveBatches[:2], Blob: s.cipherArena}
	if err = s.engine.PersistWave(retireWave); err != nil {
		if fatal := s.engine.FatalError(); fatal != nil {
			s.poisonWithStateLock(fatal)
			return groupCheckpointKey{}, errors.Join(ErrPersistenceUnknown, err, fatal)
		}
		if errors.Is(err, seglog.ErrBackpressure) {
			return groupCheckpointKey{}, errors.Join(ErrDurabilityBackpressure, err)
		}
		return groupCheckpointKey{}, s.describeRejectedWave("retire group", retireWave, err)
	}
	if err = s.proveNamespace(); err != nil {
		s.poisonWithStateLock(err)
		return groupCheckpointKey{}, errors.Join(ErrPersistenceUnknown, err)
	}
	s.stateMu.Lock()
	s.descriptors = append(s.descriptors, tombstone)
	s.descriptorOrder = slices.Delete(s.descriptorOrder, position, position+1)
	if s.retiredLogKeys == nil {
		s.retiredLogKeys = make(map[uint64]struct{})
	}
	s.retiredLogKeys[existing.LogKey] = struct{}{}
	s.nextLogKey++
	delete(s.commitHints, existing.LogKey)
	s.publishStateSnapshotLocked()
	s.coordinateMu.Lock()
	delete(s.coordinates, existing.LogKey)
	s.coordinateMu.Unlock()
	s.publishCoordinatesLocked(nodeDescriptorGroup, nil, nil)
	s.stateMu.Unlock()
	// Immediately unpin sealed WAL segments held by the retired group so
	// dead segments past the retired group remain reclaimable. Backpressure
	// defers safely to MaintainNodeLog (or a direct WaitSeal retry).
	if truncErr := s.truncateDeadLogKeyLocked(existing.LogKey); truncErr != nil && errors.Is(truncErr, ErrPersistenceUnknown) {
		return retiredCP, truncErr
	}
	return retiredCP, nil
}

// isActiveLogKeyLocked reports whether logKey is currently the active
// descriptor for its Raft GroupID. Requires s.stateMu (RLock or Lock).
func (s *NodeStore) isActiveLogKeyLocked(logKey uint64) bool {
	if logKey == 0 || logKey > uint64(len(s.descriptors)) {
		return false
	}
	d := s.descriptors[logKey-1]
	if isRetiredGroupDescriptor(d) {
		return false
	}
	if _, retired := s.retiredLogKeys[logKey]; retired {
		return false
	}
	position, found := slices.BinarySearchFunc(s.descriptorOrder, d.GroupID, func(index uint32, target [16]byte) int {
		return bytes.Compare(s.descriptors[index].GroupID[:], target[:])
	})
	return found && s.descriptors[s.descriptorOrder[position]].LogKey == logKey
}

func (s *NodeStore) deadLogKeysNeedingTruncate() []uint64 {
	if s == nil {
		return nil
	}
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	if s.usableReadLocked() != nil || s.engine == nil {
		return nil
	}
	var dead []uint64
	for i := range s.descriptors {
		d := s.descriptors[i]
		if isRetiredGroupDescriptor(d) || s.isActiveLogKeyLocked(d.LogKey) {
			continue
		}
		if meta, ok := s.engine.Metadata(d.LogKey); ok && meta.LastIndex != 0 && meta.FirstIndex <= meta.LastIndex {
			dead = append(dead, d.LogKey)
		}
	}
	return dead
}

func (s *NodeStore) truncateDeadLogKeySequenced(logKey uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return err
	}
	if s.sequencer == nil {
		return ErrInvalid
	}
	s.stateMu.RLock()
	active := s.isActiveLogKeyLocked(logKey)
	s.stateMu.RUnlock()
	if active {
		return nil
	}
	return s.truncateDeadLogKeyLocked(logKey)
}

// truncateDeadLogKeyLocked truncates all retained WAL entries of an already
// fenced (retired or replaced) log key through its LastIndex so seglog drops
// all sealedRunRefs and never pins dead WAL segments behind the dead group.
// Requires s.mu.Lock() and must NOT hold s.stateMu.
func (s *NodeStore) truncateDeadLogKeyLocked(logKey uint64) error {
	if logKey == 0 || logKey >= nodeDescriptorGroup || s.engine == nil {
		return nil
	}
	meta, ok := s.engine.Metadata(logKey)
	if !ok || meta.LastIndex == 0 || meta.FirstIndex > meta.LastIndex {
		return nil
	}
	_, lastTerm, compacted, found, err := s.engine.LookupExact(logKey, meta.LastIndex)
	if err != nil {
		if errors.Is(err, seglog.ErrBackpressure) {
			return errors.Join(ErrDurabilityBackpressure, err)
		}
		return err
	}
	if !found || compacted || lastTerm == 0 {
		return nil
	}
	if err = s.proveNamespace(); err != nil {
		s.poisonWithStateLock(err)
		return errors.Join(ErrPersistenceUnknown, err)
	}
	s.waveBatches[0] = seglog.ReadyBatch{
		GroupID:       logKey,
		TruncateIndex: meta.LastIndex,
		TruncateTerm:  lastTerm,
	}
	if meta.Hard.Commit < meta.LastIndex {
		h := meta.Hard
		if lastTerm > h.Term {
			h.Term = lastTerm
			h.Vote = 0
		}
		h.Commit = meta.LastIndex
		s.waveHard[0] = h
		s.waveBatches[0].Hard = &s.waveHard[0]
	}
	var canonical [48]byte
	copy(canonical[:24], []byte("vibedb/dead-log-truncate"))
	binary.LittleEndian.PutUint64(canonical[24:32], logKey)
	binary.LittleEndian.PutUint64(canonical[32:40], meta.LastIndex)
	binary.LittleEndian.PutUint64(canonical[40:48], lastTerm)
	digest := sha256.Sum256(canonical[:])
	var waveID seglog.WaveID
	copy(waveID[:], digest[:16])
	if err = s.engine.PersistWave(seglog.Wave{ID: waveID, Batches: s.waveBatches[:1]}); err != nil {
		if fatal := s.engine.FatalError(); fatal != nil {
			s.poisonWithStateLock(fatal)
			return errors.Join(ErrPersistenceUnknown, err, fatal)
		}
		if errors.Is(err, seglog.ErrBackpressure) {
			return errors.Join(ErrDurabilityBackpressure, err)
		}
		return err
	}
	if err = s.proveNamespace(); err != nil {
		s.poisonWithStateLock(err)
		return errors.Join(ErrPersistenceUnknown, err)
	}
	return nil
}
