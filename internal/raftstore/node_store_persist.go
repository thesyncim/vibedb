package raftstore

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"time"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore/seglog"
	pb "go.etcd.io/raft/v3/raftpb"
)

func (s *NodeStore) PersistWave(ready []NodeReady) error { return s.persistUnsequencedWave(ready) }

// persistUnsequencedWave is the synchronous (no device sequencer) persist
// path. Seal backpressure is transient engine maintenance, not a refusal of
// the Ready: like the device sequencer, wait for the pending seal and retry
// the exact wave so direct callers observe only durable success or a real
// failure.
func (s *NodeStore) persistUnsequencedWave(ready []NodeReady) error {
	for {
		err := s.persistWave(ready, false)
		if !errors.Is(err, ErrDurabilityBackpressure) {
			return err
		}
		if waitErr := s.engine.WaitSeal(); waitErr != nil {
			return errors.Join(ErrPersistenceUnknown, err, waitErr)
		}
		// Backpressure without a pending seal means the metadata lane is
		// replenishing reserves or checkpointing; yield so it can publish.
		time.Sleep(50 * time.Microsecond)
	}
}

// PersistReadySeries persists one bounded same-group series as one logical
// node wave batch. The caller's descriptors and every value reachable through
// them are borrowed until this call returns; this synchronous path does not
// retain them. A multi-Ready series cannot carry a snapshot yet, so callers
// can fall back to singleton Persist calls for that transition.
func (s *NodeStore) PersistReadySeries(group uint64, batches []raftmodel.PersistBatch) error {
	if len(batches) == 0 || len(batches) > MaxReadySeries {
		// Route the invalid geometry through persistWave when a store exists so
		// its established Closed, SequencerActive, and PersistenceUnknown
		// precedence remains unchanged. The sentinel count is rejected before
		// any caller data is copied or any workspace is touched.
		if s == nil {
			return ErrBounds
		}
		return s.persistUnsequencedWave([]NodeReady{{GroupID: group, seriesCount: uint8(MaxReadySeries + 1)}})
	}
	var item NodeReady
	item.GroupID, item.seriesCount = group, uint8(len(batches))
	copy(item.series[:], batches)
	return s.persistUnsequencedWave([]NodeReady{item})
}

func (s *NodeStore) persistSequencedWave(ready []NodeReady) error { return s.persistWave(ready, true) }

// validateReadySeriesDescriptors performs the part of series admission that
// is independent of the current durable group cursor. It intentionally does
// no I/O and does not touch store state, allowing sequencer admission to reject
// malformed or unsupported series before taking a ticket.
func validateReadySeriesDescriptors(group uint64, batches []raftmodel.PersistBatch) error {
	if group == 0 || len(batches) == 0 || len(batches) > MaxReadySeries {
		return ErrBounds
	}
	incarnation, readyID := batches[0].NodeIncarnation, batches[0].ReadyID
	if incarnation == 0 || readyID == 0 {
		return ErrInvalid
	}
	var previousHard *pb.HardState
	for i := range batches {
		batch := batches[i]
		if batch.NodeIncarnation != incarnation || batch.ReadyID == 0 ||
			(i != 0 && (readyID > math.MaxUint64-uint64(i) || batch.ReadyID != readyID+uint64(i))) {
			return ErrInvalid
		}
		if len(batches) > 1 && batch.Snapshot != nil {
			return ErrUnsupportedSnapshot
		}
		if _, err := readyPayloadSize(batch); err != nil {
			return err
		}
		if !isEmptyHardState(batch.HardState) {
			if previousHard != nil && (batch.HardState.GetTerm() < previousHard.GetTerm() ||
				batch.HardState.GetCommit() < previousHard.GetCommit() ||
				batch.HardState.GetTerm() == previousHard.GetTerm() && previousHard.GetVote() != 0 &&
					batch.HardState.GetVote() != 0 && batch.HardState.GetVote() != previousHard.GetVote()) {
				return ErrInvalid
			}
			previousHard = batch.HardState
		}
	}
	return nil
}

// nodeReadySeriesCount returns one for the ordinary NodeReady form. The
// private fixed descriptors are used by Submission and PersistReadySeries.
func nodeReadySeriesCount(item NodeReady) int {
	if item.seriesCount == 0 {
		return 1
	}
	return int(item.seriesCount)
}

// nodeReadySeriesBatch accesses one logical descriptor without allocating a
// temporary slice. Callers must pass an index below nodeReadySeriesCount.
func nodeReadySeriesBatch(item *NodeReady, index int) *raftmodel.PersistBatch {
	if item.seriesCount == 0 {
		return &item.Batch
	}
	return &item.series[index]
}

// aggregateReadySeriesInto validates and folds one NodeReady's descriptors
// into a PersistBatch. Entry pointers remain borrowed; only the caller's
// supplied pointer row is populated. The returned digest is the normal Ready
// digest for a singleton and a domain-separated composite over (ReadyID,
// digest) for a multi-Ready series. It is the allocation-free aggregate path
// used by wave preflight. A caller that retains a multi-series result across
// another aggregation must copy its pointers into stable storage first;
// persistWave does this in seriesEntryArena before preflighting the next item.
func (s *NodeStore) aggregateReadySeriesInto(item *NodeReady, entryPtrs []*pb.Entry) (raftmodel.PersistBatch, [16]byte, error) {
	count := nodeReadySeriesCount(*item)
	if count < 1 || count > MaxReadySeries {
		return raftmodel.PersistBatch{}, [16]byte{}, ErrBounds
	}
	if len(entryPtrs) < MaxReadyEntries {
		return raftmodel.PersistBatch{}, [16]byte{}, ErrBounds
	}
	if item.seriesCount != 0 {
		batches := item.series[:count]
		if err := validateReadySeriesDescriptors(item.GroupID, batches); err != nil {
			return raftmodel.PersistBatch{}, [16]byte{}, err
		}
	}
	first := nodeReadySeriesBatch(item, 0)
	result := raftmodel.PersistBatch{NodeIncarnation: first.NodeIncarnation, ReadyID: first.ReadyID}
	if count == 1 {
		result = *first
		var snapshotBytes []byte
		if !canonicalEmptySnapshot(result.Snapshot) {
			var err error
			snapshotBytes, err = marshalSnapshot(result.Snapshot)
			if err != nil {
				return raftmodel.PersistBatch{}, [16]byte{}, err
			}
		}
		digest, err := s.readyDigest.digest(result, snapshotBytes)
		return result, digest, err
	}
	if first.ReadyID > math.MaxUint64-uint64(count-1) {
		return raftmodel.PersistBatch{}, [16]byte{}, ErrBounds
	}
	result.ReadyID = first.ReadyID + uint64(count-1)
	result.MustSync = false
	entryCount := 0
	var outputFirst, outputLast uint64
	var previousHard *pb.HardState
	var digestIDs [MaxReadySeries]uint64
	var digestValues [MaxReadySeries][16]byte
	for i := 0; i < count; i++ {
		batch := nodeReadySeriesBatch(item, i)
		digestIDs[i] = batch.ReadyID
		if batch.MustSync {
			result.MustSync = true
		}
		if !isEmptyHardState(batch.HardState) {
			if previousHard != nil && (batch.HardState.GetTerm() < previousHard.GetTerm() ||
				batch.HardState.GetCommit() < previousHard.GetCommit() ||
				batch.HardState.GetTerm() == previousHard.GetTerm() && previousHard.GetVote() != 0 &&
					batch.HardState.GetVote() != 0 && batch.HardState.GetVote() != previousHard.GetVote()) {
				return raftmodel.PersistBatch{}, [16]byte{}, ErrInvalid
			}
			result.HardState = batch.HardState
			previousHard = batch.HardState
		}
		// Apply each constituent's entry suffix to the aggregate in the same
		// order as Raft would apply it. Consecutive appends are concatenated;
		// an overlapping suffix replaces the already aggregated tail. A gap is
		// unsupported because one ReadyBatch cannot encode it safely. This keeps
		// replacement semantics correct while allowing ordinary replacement
		// sequences to remain one physical batch.
		if len(batch.Entries) != 0 {
			firstIndex := batch.Entries[0].GetIndex()
			if firstIndex == 0 {
				return raftmodel.PersistBatch{}, [16]byte{}, ErrInvalid
			}
			for entryIndex, entry := range batch.Entries {
				if entry == nil || entry.GetTerm() == 0 ||
					uint64(entryIndex) > math.MaxUint64-firstIndex ||
					entry.GetIndex() != firstIndex+uint64(entryIndex) {
					return raftmodel.PersistBatch{}, [16]byte{}, ErrInvalid
				}
			}
			if entryCount == 0 {
				outputFirst = firstIndex
			} else if firstIndex > outputLast {
				if outputLast == math.MaxUint64 || firstIndex != outputLast+1 {
					return raftmodel.PersistBatch{}, [16]byte{}, ErrInvalid
				}
			} else if firstIndex < outputFirst {
				entryCount = 0
				outputFirst = firstIndex
			} else {
				delta := firstIndex - outputFirst
				if delta > uint64(len(entryPtrs)) {
					return raftmodel.PersistBatch{}, [16]byte{}, ErrBounds
				}
				entryCount = int(delta)
				if entryCount < 0 || entryCount > len(entryPtrs) {
					return raftmodel.PersistBatch{}, [16]byte{}, ErrBounds
				}
			}
			if len(batch.Entries) > len(entryPtrs)-entryCount {
				return raftmodel.PersistBatch{}, [16]byte{}, ErrBounds
			}
			for _, entry := range batch.Entries {
				entryPtrs[entryCount] = entry
				entryCount++
			}
			if uint64(len(batch.Entries)-1) > math.MaxUint64-firstIndex {
				return raftmodel.PersistBatch{}, [16]byte{}, ErrBounds
			}
			outputLast = firstIndex + uint64(len(batch.Entries)) - 1
		}
		canonical := batch
		var snapshotBytes []byte
		if !canonicalEmptySnapshot(canonical.Snapshot) {
			return raftmodel.PersistBatch{}, [16]byte{}, ErrUnsupportedSnapshot
		}
		digest, err := s.readyDigest.digest(*canonical, snapshotBytes)
		if err != nil {
			return raftmodel.PersistBatch{}, [16]byte{}, err
		}
		digestValues[i] = digest
	}
	plainBytes := 0
	for i := 0; i < entryCount; i++ {
		if plainBytes > math.MaxInt-len(entryPtrs[i].GetData()) {
			return raftmodel.PersistBatch{}, [16]byte{}, ErrBounds
		}
		plainBytes += len(entryPtrs[i].GetData())
	}
	if uint64(entryCount) > s.bounds.maxEntriesPerGroup && s.bounds.maxEntriesPerGroup != 0 ||
		uint64(plainBytes) > s.bounds.maxWaveBytes && s.bounds.maxWaveBytes != 0 {
		return raftmodel.PersistBatch{}, [16]byte{}, ErrBounds
	}
	result.Entries = entryPtrs[:entryCount:entryCount]
	return result, compositeReadyDigest(digestIDs, digestValues, count), nil
}

// compositeReadyDigest is fixed-size and allocation-free. The domain marker
// prevents a series identity from being confused with a normal Ready digest;
// the count keeps concatenations unambiguous, followed by every
// (ReadyID, canonical Ready digest) pair in order.
func compositeReadyDigest(ids [MaxReadySeries]uint64, digests [MaxReadySeries][16]byte, count int) (result [16]byte) {
	var canonical [len("vibedb/raftstore/ready-series/v1") + 8 + MaxReadySeries*24]byte
	offset := copy(canonical[:], "vibedb/raftstore/ready-series/v1")
	binary.LittleEndian.PutUint64(canonical[offset:offset+8], uint64(count))
	offset += 8
	for i := 0; i < count; i++ {
		binary.LittleEndian.PutUint64(canonical[offset:offset+8], ids[i])
		copy(canonical[offset+8:offset+24], digests[i][:])
		offset += 24
	}
	digest := sha256.Sum256(canonical[:offset])
	copy(result[:], digest[:len(result)])
	return result
}

// validateReadySeriesTransitions proves that folding the logical Readies has
// exactly the same admission semantics as persisting them one at a time. The
// final aggregate alone is insufficient: an early Ready can commit an entry
// which a later Ready then replaces, or contain an invalid intermediate
// HardState that a later valid HardState would otherwise conceal.
func validateReadySeriesTransitions(
	state seglog.GroupSummary,
	metadata seglog.GroupMetadata,
	batches []raftmodel.PersistBatch,
) error {
	last := state.LastIndex
	hard := metadata.Hard
	for index := range batches {
		batch := &batches[index]
		if len(batch.Entries) != 0 {
			first := batch.Entries[0].GetIndex()
			if first <= last {
				if first <= hard.Commit {
					return ErrInvalid
				}
			} else if last == math.MaxUint64 || first != last+1 {
				return ErrInvalid
			}
			last = batch.Entries[len(batch.Entries)-1].GetIndex()
		}
		if isEmptyHardState(batch.HardState) {
			continue
		}
		next := seglog.HardState{
			Term: batch.HardState.GetTerm(), Vote: batch.HardState.GetVote(), Commit: batch.HardState.GetCommit(),
		}
		if next.Term < hard.Term || next.Commit < hard.Commit || next.Commit > last ||
			next.Term == 0 && next.Vote != 0 ||
			next.Term == hard.Term && hard.Vote != 0 && next.Vote != hard.Vote ||
			len(batch.Entries) != 0 && next.Term < batch.Entries[len(batch.Entries)-1].GetTerm() {
			return ErrInvalid
		}
		hard = next
	}
	return nil
}

// preflightReadyItem resolves the current durable cursor and computes the
// exact retry identity without publishing anything. The series cursor check
// intentionally compares the first logical Ready against the durable cursor;
// seglog receives the final ReadyID together with ReadySpan and performs the
// corresponding final cursor transition atomically.
func (s *NodeStore) preflightReadyItem(item *NodeReady, entryPtrs []*pb.Entry) (raftmodel.PersistBatch, seglog.GroupSummary, [16]byte, bool, error) {
	batch, digest, err := s.aggregateReadySeriesInto(item, entryPtrs)
	if err != nil {
		return raftmodel.PersistBatch{}, seglog.GroupSummary{}, [16]byte{}, false, err
	}
	state, ok := s.engine.Summary(item.GroupID)
	if !ok || batch.NodeIncarnation == 0 || batch.NodeIncarnation != state.NodeIncarnation {
		return raftmodel.PersistBatch{}, seglog.GroupSummary{}, [16]byte{}, false, ErrInvalid
	}
	if hint, exists := s.commitHints[item.GroupID]; exists {
		state.ReadyID, state.ReadyDigest = hint.readyID, hint.digest
	}
	if batch.ReadyID == state.ReadyID {
		if digest != state.ReadyDigest {
			return raftmodel.PersistBatch{}, seglog.GroupSummary{}, [16]byte{}, false, ErrRetryConflict
		}
		return batch, state, digest, true, nil
	}
	metadata, metadataOK := s.engine.Metadata(item.GroupID)
	if !metadataOK {
		return raftmodel.PersistBatch{}, seglog.GroupSummary{}, [16]byte{}, false, ErrInvalid
	}
	metadata = s.liveNodeMetadata(item.GroupID, metadata)
	if canonicalEmptySnapshot(batch.Snapshot) {
		series := item.series[:item.seriesCount]
		if item.seriesCount == 0 {
			series = []raftmodel.PersistBatch{item.Batch}
		}
		if err := validateReadySeriesTransitions(state, metadata, series); err != nil {
			return raftmodel.PersistBatch{}, seglog.GroupSummary{}, [16]byte{}, false, err
		}
	}
	if len(batch.Entries) != 0 && batch.Entries[0].GetIndex() <= state.LastIndex &&
		batch.Entries[0].GetIndex() <= metadata.Hard.Commit {
		// The seglog validator would reject a suffix replacement at or below
		// the committed prefix. Reject during preflight so a multi-Ready series
		// cannot publish an earlier checkpoint or consume a wave workspace before
		// this deterministic failure is reported.
		return raftmodel.PersistBatch{}, seglog.GroupSummary{}, [16]byte{}, false, ErrInvalid
	}
	firstID := batch.ReadyID
	if item.seriesCount != 0 {
		firstID = item.series[0].ReadyID
	}
	if state.ReadyID == math.MaxUint64 || firstID != state.ReadyID+1 {
		return raftmodel.PersistBatch{}, seglog.GroupSummary{}, [16]byte{}, false, ErrInvalid
	}
	return batch, state, digest, false, nil
}

func (s *NodeStore) persistWave(ready []NodeReady, sequenced bool) error {
	var superseded [MaxPersistGroupBatches]groupCheckpointKey
	supersededCount := 0
	if err := s.persistWaveLocked(ready, sequenced, &superseded, &supersededCount); err != nil {
		return err
	}
	for i := 0; i < supersededCount; i++ {
		s.reclaimSupersededCheckpoint(superseded[i].group, superseded[i].id)
	}
	return nil
}

func (s *NodeStore) persistWaveLocked(ready []NodeReady, sequenced bool, superseded *[MaxPersistGroupBatches]groupCheckpointKey, supersededCount *int) error {
	if !sequenced && s.closingFlag.Load() {
		return ErrClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.closing && !sequenced {
		return ErrClosed
	}
	if !sequenced && s.sequencer != nil {
		return ErrSequencerActive
	}
	if s.poisoned != nil {
		return errors.Join(ErrPersistenceUnknown, s.poisoned)
	}
	if err := s.engine.PublishedFailure(); err != nil {
		s.poisonWithStateLock(err)
		return errors.Join(ErrPersistenceUnknown, err)
	}
	if err := s.proveNamespace(); err != nil {
		s.poisonWithStateLock(err)
		return err
	}
	if len(ready) == 0 || len(ready) > MaxPersistGroupBatches {
		return ErrInvalid
	}
	for i := range ready {
		if nodeReadySeriesCount(ready[i]) > MaxReadySeries {
			return ErrBounds
		}
		_, registered := s.descriptorForLogKey(ready[i].GroupID)
		if !registered || i > 0 && ready[i-1].GroupID >= ready[i].GroupID {
			return ErrInvalid
		}
	}
	id := nodeWaveID(ready)
	// Preflight every outer item before touching the checkpoint directory or
	// invoking seglog. This is particularly important for a series: a bad
	// constituent must not leave an earlier constituent's checkpoint published.
	var batches [MaxPersistGroupBatches]raftmodel.PersistBatch
	var states [MaxPersistGroupBatches]seglog.GroupSummary
	var digests [MaxPersistGroupBatches][16]byte
	var pinnedCheckpoints [MaxPersistGroupBatches]groupCheckpointKey
	pinnedCount := 0
	preflightEntryCount := 0
	seriesScratchUsed := false
	defer func() {
		for i := 0; i < pinnedCount; i++ {
			s.unpinCheckpoint(pinnedCheckpoints[i].group, pinnedCheckpoints[i].id)
		}
		// The aggregate scratch and stable preflight arena borrow every protobuf
		// entry in the caller's Ready. Drop those roots on every success and
		// failure path once mapping has copied their data into the node wave.
		if seriesScratchUsed {
			// Aggregation can replace a long suffix with a shorter one, and a
			// later group can use fewer entries than an earlier group. Clear the
			// whole fixed row so no overwritten suffix retains caller-owned roots.
			clear(s.seriesEntryPtrs[:])
		}
		if preflightEntryCount != 0 {
			clear(s.seriesEntryArena[:preflightEntryCount])
		}
	}()
	duplicates := 0
	totalPlain, totalEntries := 0, 0
	for i := range ready {
		item := &ready[i]
		if item.seriesCount > 1 {
			seriesScratchUsed = true
		}
		batch, state, digest, duplicate, err := s.preflightReadyItem(item, s.seriesEntryPtrs[:])
		if err != nil {
			return err
		}
		if item.seriesCount > 1 {
			if len(batch.Entries) > len(s.seriesEntryArena)-preflightEntryCount {
				return ErrBounds
			}
			copy(s.seriesEntryArena[preflightEntryCount:], batch.Entries)
			batch.Entries = s.seriesEntryArena[preflightEntryCount : preflightEntryCount+len(batch.Entries) : preflightEntryCount+len(batch.Entries)]
			preflightEntryCount += len(batch.Entries)
		}
		batches[i] = batch
		states[i], digests[i] = state, digest
		if duplicate {
			duplicates++
		}
		for _, entry := range batch.Entries {
			if entry == nil || totalPlain > math.MaxInt-len(entry.GetData()) {
				return ErrBounds
			}
			totalPlain += len(entry.GetData())
			totalEntries++
		}
	}
	if totalPlain > cap(s.plainArena) || totalEntries > cap(s.pageRefs) || totalEntries > (cap(s.cipherArena)-totalPlain)/s.crypto.aead.Overhead() {
		return ErrBounds
	}
	// A large caller series may not fit beside earlier volatile Readies in one
	// bounded on-disk span. Flush only previously acknowledged hints, after the
	// entire incoming wave has passed preflight.
	var overflowGroups [MaxPersistGroupBatches]uint64
	var cachedDurable [MaxPersistGroupBatches]seglog.GroupSummary
	var hasDurable [MaxPersistGroupBatches]bool
	overflowCount := 0
	if len(s.commitHints) != 0 {
		for i := range ready {
			last := nodeReadySeriesBatch(&ready[i], nodeReadySeriesCount(ready[i])-1)
			if last.ReadyID == states[i].ReadyID {
				continue
			} // exact retries never flush a pending span
			if hint, ok := s.commitHints[ready[i].GroupID]; ok {
				durable, _ := s.engine.Summary(ready[i].GroupID)
				cachedDurable[i] = durable
				hasDurable[i] = true
				if hint.readyID-durable.ReadyID+uint64(nodeReadySeriesCount(ready[i])) > seglog.MaximumReadySpan {
					overflowGroups[overflowCount] = ready[i].GroupID
					overflowCount++
				}
			}
		}
		if overflowCount != 0 {
			if flushErr := s.flushCommitHintsDecoupledLocked(overflowGroups[:overflowCount]); flushErr != nil {
				return flushErr
			}
		}
	}
	var deferred [MaxPersistGroupBatches]nodeCommitHint
	var deferGroup [MaxPersistGroupBatches]bool
	s.plainArena = s.plainArena[:totalPlain]
	s.cipherArena = s.cipherArena[:0]
	plainOffset, entryOffset, mappedCount := 0, 0, 0
	for i := range ready {
		item := &ready[i]
		batch := batches[i]
		state, retryDigest := states[i], digests[i]
		if batch.NodeIncarnation == state.NodeIncarnation && batch.ReadyID == state.ReadyID {
			continue
		}
		durable := cachedDurable[i]
		if overflowCount != 0 || !hasDurable[i] {
			durable, _ = s.engine.Summary(item.GroupID)
		}
		metadata, _ := s.engine.Metadata(item.GroupID)
		metadata = s.liveNodeMetadata(item.GroupID, metadata)
		span := batch.ReadyID - durable.ReadyID
		if nodeHintEligible(batch, metadata.Hard) && span < seglog.MaximumReadySpan {
			hard := metadata.Hard
			if !isEmptyHardState(batch.HardState) {
				hard = seglog.HardState{Term: batch.HardState.GetTerm(), Vote: batch.HardState.GetVote(), Commit: batch.HardState.GetCommit()}
			}
			deferred[i] = nodeCommitHint{incarnation: batch.NodeIncarnation, readyID: batch.ReadyID, digest: retryDigest, hard: hard}
			deferGroup[i] = true
			continue
		}
		if len(batch.Entries) > len(s.waveEntryArena)-entryOffset {
			return ErrBounds
		}
		entries := s.waveEntryArena[entryOffset : entryOffset : entryOffset+len(batch.Entries)]
		for _, entry := range batch.Entries {
			data := entry.GetData()
			copy(s.plainArena[plainOffset:], data)
			entries = append(entries, seglog.Entry{Index: entry.GetIndex(), Term: entry.GetTerm(), Type: entry.GetType(), DataOffset: uint64(plainOffset), DataBytes: uint64(len(data))})
			plainOffset += len(data)
		}
		entryOffset += len(entries)
		mapped := seglog.ReadyBatch{GroupID: item.GroupID, NodeIncarnation: batch.NodeIncarnation, ReadyID: batch.ReadyID, ReadyDigest: retryDigest, Entries: entries}
		if span > 1 {
			mapped.ReadySpan = span
		}
		if len(entries) > 0 && entries[0].Index <= state.LastIndex {
			mapped.ReplaceFrom = entries[0].Index
		}
		if batch.HardState != nil && !isEmptyHardState(batch.HardState) {
			s.waveHard[mappedCount] = seglog.HardState{Term: batch.HardState.GetTerm(), Vote: batch.HardState.GetVote(), Commit: batch.HardState.GetCommit()}
			mapped.Hard = &s.waveHard[mappedCount]
		}
		if mapped.Hard == nil && len(s.commitHints) != 0 && s.commitHints[item.GroupID].readyID != 0 {
			s.waveHard[mappedCount] = metadata.Hard
			mapped.Hard = &s.waveHard[mappedCount]
		}
		if !canonicalEmptySnapshot(batch.Snapshot) {
			prevID := metadata.Checkpoint.ID
			cp, err := s.publishCheckpointPinnedKey(item.GroupID, batch.Snapshot)
			if err != nil {
				return err
			}
			pinnedCheckpoints[pinnedCount] = groupCheckpointKey{group: item.GroupID, id: cp.ID}
			pinnedCount++
			if prevID != ([16]byte{}) && prevID != cp.ID {
				superseded[*supersededCount] = groupCheckpointKey{group: item.GroupID, id: prevID}
				*supersededCount++
			}
			s.waveCheckpoint[mappedCount] = cp
			mapped.Checkpoint = &s.waveCheckpoint[mappedCount]
			if s.checkpointHookTest != nil {
				if err = s.checkpointHookTest(CheckpointBeforeLogReference); err != nil {
					return err
				}
			}
		}
		s.waveBatches[mappedCount] = mapped
		mappedCount++
	}
	if duplicates == len(ready) {
		return nil
	}
	if mappedCount == 0 {
		s.stateMu.Lock()
		for i := range ready {
			if deferGroup[i] {
				s.publishCommitHintLocked(ready[i].GroupID, deferred[i])
			}
		}
		s.stateMu.Unlock()
		return nil
	}
	s.plainArena = s.plainArena[:plainOffset]
	s.stageEntryPayloadsLocked(mappedCount)
	if err := s.packWaveExtents(id, mappedCount); err != nil {
		return err
	}
	wave := seglog.Wave{ID: id, Batches: s.waveBatches[:mappedCount], Blob: s.cipherArena}
	var persistErr error
	if s.persistWaveTest != nil {
		persistErr = s.persistWaveTest(wave)
	} else {
		persistErr = s.engine.PersistWave(wave)
	}
	if persistErr != nil {
		if fatal := s.engine.FatalError(); fatal != nil {
			s.poisonWithStateLock(fatal)
			return errors.Join(ErrPersistenceUnknown, persistErr, fatal)
		}
		if errors.Is(persistErr, seglog.ErrBackpressure) {
			return errors.Join(ErrDurabilityBackpressure, persistErr)
		}
		return s.rejectedWave("persist ready wave", wave, persistErr)
	}
	if err := s.proveNamespace(); err != nil {
		s.poisonWithStateLock(err)
		return errors.Join(ErrPersistenceUnknown, err)
	}
	s.stateMu.Lock()
	clearHints := len(s.commitHints) != 0
	for index := 0; index < mappedCount; index++ {
		batch := &s.waveBatches[index]
		if clearHints {
			delete(s.commitHints, batch.GroupID)
		}
		s.publishCoordinatesLocked(batch.GroupID, batch, &s.pendingEntryPayloads[index])
	}

	for i := range ready {
		if deferGroup[i] {
			s.publishCommitHintLocked(ready[i].GroupID, deferred[i])
		}
	}
	s.cacheValid = false
	s.stateMu.Unlock()
	return nil
}

func (s *NodeStore) appendPackedEntry(raw []byte) {
	if len(raw) == 0 {
		return
	}
	if len(raw) >= nodeExtentMinCompressBytes && uint64(len(raw)) <= math.MaxUint32 {
		bound := lz4.CompressBlockBound(len(raw))
		if len(s.lz4Scratch) < bound {
			s.lz4Scratch = make([]byte, bound)
		}
		if s.lz4Compressor == nil {
			s.lz4Compressor = new(lz4.Compressor)
		}
		n, err := s.lz4Compressor.CompressBlock(raw, s.lz4Scratch[:bound])
		if err == nil && n > 0 && nodeExtentHeaderLZ4Bytes+n < len(raw) {
			s.packedArena = append(s.packedArena, nodeExtentMagic[0], nodeExtentMagic[1], nodeExtentMagic[2], nodeExtentMagic[3], nodeExtentCodecLZ4)
			s.packedArena = binary.LittleEndian.AppendUint32(s.packedArena, uint32(len(raw)))
			s.packedArena = append(s.packedArena, s.lz4Scratch[:n]...)
			return
		}
	}
	if len(raw) >= len(nodeExtentMagic) &&
		raw[0] == nodeExtentMagic[0] && raw[1] == nodeExtentMagic[1] &&
		raw[2] == nodeExtentMagic[2] && raw[3] == nodeExtentMagic[3] {
		s.packedArena = append(s.packedArena, nodeExtentMagic[0], nodeExtentMagic[1], nodeExtentMagic[2], nodeExtentMagic[3], nodeExtentCodecRaw)
	}
	s.packedArena = append(s.packedArena, raw...)
}

// packWaveExtents packs caller-sorted group data into entry-aligned shared
// pages, transparently LZ4-compressing entries that shrink before AEAD sealing.
// The tag is paid once per page, including pages shared by tiny groups;
// an entry larger than the target receives one dedicated extent.
func (s *NodeStore) packWaveExtents(id seglog.WaveID, batches int) error {
	s.pageRefs = s.pageRefs[:0]
	if len(s.plainArena) == 0 {
		s.cipherArena = s.cipherArena[:0]
		return nil
	}
	for bi := 0; bi < batches; bi++ {
		hasData := false
		for ei := range s.waveBatches[bi].Entries {
			hasData = hasData || s.waveBatches[bi].Entries[ei].DataBytes != 0
		}
		if !hasData {
			for ei := range s.waveBatches[bi].Entries {
				s.waveBatches[bi].Entries[ei].DataOffset = 0
			}
			continue
		}
		for ei := range s.waveBatches[bi].Entries {
			s.pageRefs = append(s.pageRefs, pageEntryRef{batch: uint32(bi), entry: uint32(ei)})
		}
	}
	s.cipherArena = s.cipherArena[:0]
	aad := &s.groupAAD
	logID := s.engine.LogID()
	copy(aad[:16], logID[:])
	copy(aad[16:32], id[:])
	for first, extentID := 0, uint64(1); first < len(s.pageRefs); extentID++ {
		firstEntry := &s.waveBatches[s.pageRefs[first].batch].Entries[s.pageRefs[first].entry]
		if firstEntry.DataOffset > uint64(len(s.plainArena)) || firstEntry.DataBytes > uint64(len(s.plainArena))-firstEntry.DataOffset {
			return ErrBounds
		}
		plainStart, plainEnd := firstEntry.DataOffset, firstEntry.DataOffset+firstEntry.DataBytes
		last := first + 1
		for last < len(s.pageRefs) {
			entry := &s.waveBatches[s.pageRefs[last].batch].Entries[s.pageRefs[last].entry]
			if entry.DataOffset < plainEnd || entry.DataOffset > uint64(len(s.plainArena)) || entry.DataBytes > uint64(len(s.plainArena))-entry.DataOffset {
				return ErrBounds
			}
			end := entry.DataOffset + entry.DataBytes
			if entry.DataBytes != 0 && plainEnd > plainStart && end > plainStart+nodeDataExtentBytes {
				break
			}
			plainEnd = end
			last++
		}
		if plainEnd > uint64(len(s.plainArena)) || plainStart > plainEnd {
			return ErrBounds
		}
		s.packedArena = s.packedArena[:0]
		for i := first; i < last; i++ {
			entry := &s.waveBatches[s.pageRefs[i].batch].Entries[s.pageRefs[i].entry]
			raw := s.plainArena[entry.DataOffset : entry.DataOffset+entry.DataBytes]
			packedStart := uint64(len(s.packedArena))
			s.appendPackedEntry(raw)
			entry.DataOffset = packedStart
			entry.DataBytes = uint64(len(s.packedArena)) - packedStart
		}
		extentOffset := uint64(len(s.cipherArena))
		binary.LittleEndian.PutUint64(aad[32:40], extentID)
		nonceDigest := sha256.Sum256(aad[:])
		s.groupNonce = s.cryptoWork.deriveObjectNonce("node-page", extentID, nonceDigest)
		s.cipherArena = s.crypto.aead.Seal(s.cipherArena, s.groupNonce[:], s.packedArena, aad[:])
		if uint64(len(s.cipherArena)) > s.bounds.maxWaveBytes {
			return ErrBounds
		}
		extentBytes := uint64(len(s.cipherArena)) - extentOffset
		for i := first; i < last; i++ {
			entry := &s.waveBatches[s.pageRefs[i].batch].Entries[s.pageRefs[i].entry]
			entry.ExtentID, entry.ExtentOffset, entry.ExtentBytes = extentID, extentOffset, extentBytes
		}
		first = last
	}
	return nil
}

func nodeWaveID(ready []NodeReady) seglog.WaveID {
	var canonical [MaxPersistGroupBatches * 24]byte
	for i, item := range ready {
		word := canonical[i*24 : i*24+24]
		binary.LittleEndian.PutUint64(word[0:8], item.GroupID)
		batch := item.Batch
		if item.seriesCount != 0 {
			batch = item.series[item.seriesCount-1]
		}
		binary.LittleEndian.PutUint64(word[8:16], batch.NodeIncarnation)
		binary.LittleEndian.PutUint64(word[16:24], batch.ReadyID)
	}
	digest := sha256.Sum256(canonical[:len(ready)*24])
	var id seglog.WaveID
	copy(id[:], digest[:16])
	return id
}
