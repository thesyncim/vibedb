package distributedtxn

import (
	"errors"
	"io"
	"os"
	"slices"
)

const (
	// MinimumJournalCompactionReclaimBytes prevents tiny terminal transitions
	// from turning the durability path into a rewrite loop.
	MinimumJournalCompactionReclaimBytes = uint64(1 << 20)
	journalCompactionRatio               = uint64(4)
	journalCompactionPressureBytes       = MaxRetainedJournalBytes * 3 / 4
)

// JournalCompactionOpportunity is an exact snapshot of the current generation
// and its canonical compact replacement. Recommended becomes true after at
// least 1 MiB can be reclaimed and either dead bytes occupy at least one
// quarter of the journal or admission is under 75%-of-capacity pressure.
type JournalCompactionOpportunity struct {
	RetainedBytes    uint64
	CompactedBytes   uint64
	ReclaimableBytes uint64
	Recommended      bool
}

// CompactionOpportunity performs no I/O and allocates no payload copies. It is
// intended for a bounded background driver, never the request hot path.
func (j *Journal) CompactionOpportunity() JournalCompactionOpportunity {
	if j == nil {
		return JournalCompactionOpportunity{}
	}
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.closed || j.sticky != nil {
		return JournalCompactionOpportunity{RetainedBytes: j.retainedBytes}
	}
	compacted, ok := j.compactedBytesLocked()
	if !ok || compacted >= j.retainedBytes {
		return JournalCompactionOpportunity{
			RetainedBytes: j.retainedBytes, CompactedBytes: compacted,
		}
	}
	reclaimable := j.retainedBytes - compacted
	recommended := reclaimable >= MinimumJournalCompactionReclaimBytes &&
		(reclaimable >= (j.retainedBytes+journalCompactionRatio-1)/journalCompactionRatio ||
			j.retainedBytes >= journalCompactionPressureBytes)
	return JournalCompactionOpportunity{
		RetainedBytes: j.retainedBytes, CompactedBytes: compacted,
		ReclaimableBytes: reclaimable, Recommended: recommended,
	}
}

func (j *Journal) compactedBytesLocked() (uint64, bool) {
	var total uint64
	add := func(payload int) bool {
		bytes := journalEncodedEntryBytes(payload)
		if total > MaxRetainedJournalBytes || bytes > MaxRetainedJournalBytes-total {
			return false
		}
		total += bytes
		return true
	}
	for i := range j.coordinators.slots {
		if !j.coordinators.slots[i].used {
			continue
		}
		record := j.coordinators.slots[i].val
		if record == nil {
			return total, false
		}
		if record.status.CoordinatorState == CoordinatorRetired {
			if !record.hasStage() || !add(compactedCoordinatorTombstoneBytes) {
				return total, false
			}
			continue
		}
		if len(record.stage) == 0 || !add(len(record.stage)) {
			return total, false
		}
		if record.hasManifest {
			manifest := j.manifests.getOrZero(record.status.ID)
			if manifest == nil {
				return total, false
			}
			for _, page := range manifest.segments {
				if !add(len(page)) {
					return total, false
				}
			}
		}
		if record.status.CoordinatorState == CoordinatorCommitted ||
			record.status.CoordinatorState == CoordinatorAborted {
			payload := 0
			if record.hasManifest {
				payload = manifestDescriptorBytes
			}
			if !add(payload) {
				return total, false
			}
		}
	}
	for i := range j.targets.slots {
		if !j.targets.slots[i].used {
			continue
		}
		record := j.targets.slots[i].val
		if record == nil {
			return total, false
		}
		if record.status.TargetState == TargetAborted ||
			record.status.TargetState == TargetReleased {
			payload := 0
			if record.hasStage() {
				payload = compactedTargetTombstoneBytes
			}
			if !add(payload) {
				return total, false
			}
			continue
		}
		if !add(len(record.stage)) {
			return total, false
		}
		transitions := int(record.status.Revision) - 1
		for range transitions {
			if !add(0) {
				return total, false
			}
		}
	}
	ok := true
	j.decisions.forEach(func(_ uint64, record *journalDecisionRecord) bool {
		if record == nil || len(record.raw) == 0 || !add(len(record.raw)) {
			ok = false
			return false
		}
		if record.resolved && !add(0) {
			ok = false
			return false
		}
		return true
	})
	if !ok {
		return total, false
	}
	return total, true
}

// Compact rewrites the journal's current authoritative state into one
// canonical generation and atomically installs it at the original path.
//
// Active coordinator manifests and target mutation stages remain intact:
// recovery still needs them. Retired coordinator manifests, terminal stage
// payloads, and superseded transition entries do not. Terminal records retain
// only fixed-size digest tombstones in one compact entry, preserving delayed
// idempotent retry and conflict detection without an unsafe time- or
// process-local tombstone horizon.
func (j *Journal) Compact() error {
	if j == nil {
		return ErrJournalClosed
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	for j.draining {
		if j.closed || j.closing {
			return ErrJournalClosed
		}
		ch := j.compactDone
		if ch == nil {
			ch = make(chan struct{})
			j.compactDone = ch
		}
		j.mu.Unlock()
		<-ch
		j.mu.Lock()
	}
	if j.closed || j.closing {
		return ErrJournalClosed
	}
	if j.sticky != nil {
		return j.sticky
	}
	j.draining = true
	defer func() {
		j.draining = false
		if j.compactDone != nil {
			close(j.compactDone)
			j.compactDone = nil
		}
	}()
	j.drainInFlightLocked()
	if j.closed || j.closing {
		return ErrJournalClosed
	}
	if j.sticky != nil {
		return j.sticky
	}
	if j.path == "" {
		return ErrJournalConflict
	}

	temporary := j.path + ".compact"
	removed := false
	if err := os.Remove(temporary); err == nil {
		removed = true
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if removed {
		if err := syncJournalDirectory(j.path); err != nil {
			return err
		}
	}
	file, err := os.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	renamed := false
	defer func() {
		if !renamed {
			_ = file.Close()
			_ = os.Remove(temporary)
		}
	}()

	retained, err := j.writeCompactedLocked(file)
	if err == nil {
		err = file.Sync()
	}
	if err != nil {
		return err
	}
	candidateClosed, currentClosed, installErr := installJournalCompaction(
		temporary, j.path, file, j.file,
	)
	if installErr != nil {
		if currentClosed {
			reopened, reopenErr := os.OpenFile(j.path, os.O_RDWR, 0o600)
			if reopenErr != nil {
				j.sticky = errors.Join(ErrOutcomeUnknown, installErr, reopenErr)
				return j.sticky
			}
			j.file = reopened
		}
		return installErr
	}
	if candidateClosed {
		file, err = os.OpenFile(j.path, os.O_RDWR, 0o600)
		if err != nil {
			j.sticky = errors.Join(ErrOutcomeUnknown, err)
			return j.sticky
		}
	}
	renamed = true
	if err = syncJournalDirectory(j.path); err != nil {
		j.sticky = errors.Join(ErrOutcomeUnknown, err, file.Close())
		return j.sticky
	}

	old := j.file
	j.file = file
	j.retainedBytes = retained
	j.pruneCompactedTombstonesLocked()
	if currentClosed {
		return nil
	}
	return old.Close()
}

func (j *Journal) pruneCompactedTombstonesLocked() {
	for i := range j.coordinators.slots {
		if !j.coordinators.slots[i].used {
			continue
		}
		record := j.coordinators.slots[i].val
		if record == nil || record.status.CoordinatorState != CoordinatorRetired {
			continue
		}
		if digest, ok := record.stageHash(); ok {
			record.stageDigest = digest
			record.stageDigested = true
		}
		record.stage = nil
		record.manifest = ManifestDescriptor{}
	}
	for i := range j.targets.slots {
		if !j.targets.slots[i].used {
			continue
		}
		record := j.targets.slots[i].val
		if record == nil ||
			(record.status.TargetState != TargetAborted && record.status.TargetState != TargetReleased) {
			continue
		}
		if digest, ok := record.stageHash(); ok {
			record.stageDigest = digest
			record.stageDigested = true
		}
		record.stage = nil
		record.scopes = nil
		record.bucketBits = 0
	}
}

func (j *Journal) writeCompactedLocked(file *os.File) (uint64, error) {
	coordinatorIDs := make([]ID, 0, j.coordinators.len())
	for i := range j.coordinators.slots {
		if j.coordinators.slots[i].used {
			coordinatorIDs = append(coordinatorIDs, j.coordinators.slots[i].key)
		}
	}
	slices.SortFunc(coordinatorIDs, compareJournalID)
	targetIDs := make([]ID, 0, j.targets.len())
	for i := range j.targets.slots {
		if j.targets.slots[i].used {
			targetIDs = append(targetIDs, j.targets.slots[i].key)
		}
	}
	slices.SortFunc(targetIDs, compareJournalID)

	var retained uint64
	var entryBuf []byte
	write := func(kind journalEntryKind, state byte, revision uint64, id ID, payload []byte) error {
		entryBytes := journalEncodedEntryBytes(len(payload))
		if retained > MaxRetainedJournalBytes || entryBytes > MaxRetainedJournalBytes-retained ||
			uint64(len(payload)) > MaxTargetRecordBytes {
			return ErrTooLarge
		}
		entryBuf = appendJournalEntry(entryBuf[:0], kind, state, revision, id, payload)
		n, err := file.Write(entryBuf)
		if err != nil {
			return err
		}
		if n != len(entryBuf) {
			return io.ErrShortWrite
		}
		retained += entryBytes
		return nil
	}

	for _, id := range coordinatorIDs {
		record := j.coordinators.getOrZero(id)
		if record == nil {
			return 0, ErrCorrupt
		}
		state := record.status.CoordinatorState
		if state == CoordinatorRetired {
			digest, ok := record.stageHash()
			if !ok {
				return 0, ErrCorrupt
			}
			var tombstone [compactedCoordinatorTombstoneBytes]byte
			copy(tombstone[:4], compactedCoordinatorTombstoneMagic[:])
			if record.hasManifest {
				tombstone[4] = 1
			}
			copy(tombstone[5:37], digest[:])
			if err := write(journalCompactedCoordinator, byte(state), record.status.Revision, id, tombstone[:]); err != nil {
				return 0, err
			}
			continue
		}
		if len(record.stage) == 0 {
			return 0, ErrCorrupt
		}
		stageKind := journalCoordinatorStage
		if record.hasManifest {
			stageKind = journalManifestCoordinatorStage
		}
		if err := write(stageKind, byte(CoordinatorStaging), 1, id, record.stage); err != nil {
			return 0, err
		}
		if record.hasManifest {
			manifest := j.manifests.getOrZero(id)
			if manifest == nil {
				return 0, ErrCorrupt
			}
			for index, page := range manifest.segments {
				if err := write(journalManifestSegment, 0, uint64(index)+1, id, page); err != nil {
					return 0, err
				}
			}
		}
		switch state {
		case CoordinatorStaging:
		case CoordinatorCommitted, CoordinatorAborted:
			if record.status.Revision != 2 {
				return 0, ErrCorrupt
			}
			if record.hasManifest {
				if !record.manifest.valid() {
					return 0, ErrCorrupt
				}
				var descBuf [manifestDescriptorBytes]byte
				appendManifestDescriptorTo(descBuf[:], record.manifest)
				if err := write(journalManifestCoordinatorSeal, byte(state), 2, id, descBuf[:]); err != nil {
					return 0, err
				}
			} else if err := write(journalCoordinatorTransition, byte(state), 2, id, nil); err != nil {
				return 0, err
			}
		default:
			return 0, ErrCorrupt
		}
	}

	for _, id := range targetIDs {
		record := j.targets.getOrZero(id)
		if record == nil {
			return 0, ErrCorrupt
		}
		state := record.status.TargetState
		if state == TargetAborted || state == TargetReleased {
			var payload []byte
			if digest, ok := record.stageHash(); ok {
				var tombstone [compactedTargetTombstoneBytes]byte
				copy(tombstone[:4], compactedTargetTombstoneMagic[:])
				copy(tombstone[4:36], digest[:])
				copy(tombstone[36:68], record.status.MutationDigest[:])
				payload = tombstone[:]
			}
			if err := write(journalCompactedTarget, byte(state), record.status.Revision, id, payload); err != nil {
				return 0, err
			}
			continue
		}
		if len(record.stage) == 0 || record.status.Revision != uint64(state) {
			return 0, ErrCorrupt
		}
		if err := write(journalTargetStage, byte(TargetStaged), 1, id, record.stage); err != nil {
			return 0, err
		}
		if state >= TargetPrepared {
			if err := write(journalTargetTransition, byte(TargetPrepared), 2, id, nil); err != nil {
				return 0, err
			}
		}
		if state == TargetApplied {
			if err := write(journalTargetTransition, byte(TargetApplied), 3, id, nil); err != nil {
				return 0, err
			}
		}
	}
	if j.decisions.len() > 0 {
		decisionIDs := make([]uint64, 0, j.decisions.len())
		j.decisions.forEach(func(id uint64, _ *journalDecisionRecord) bool {
			decisionIDs = append(decisionIDs, id)
			return true
		})
		slices.Sort(decisionIDs)
		for _, txnID := range decisionIDs {
			record := j.decisions.getOrZero(txnID)
			if record == nil || len(record.raw) == 0 {
				return 0, ErrCorrupt
			}
			id := decisionEntryID(txnID)
			if err := write(journalInteractiveDecision, byte(record.status), txnID, id, record.raw); err != nil {
				return 0, err
			}
			if record.resolved {
				if err := write(journalInteractiveDecisionResolved, 0, txnID, id, nil); err != nil {
					return 0, err
				}
			}
		}
	}
	return retained, nil
}

func compareJournalID(left, right ID) int {
	return slices.Compare(left[:], right[:])
}

func removeStaleJournalCompaction(path string) error {
	temporary := path + ".compact"
	if err := os.Remove(temporary); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return syncJournalDirectory(path)
}
