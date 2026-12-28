package raftserve

import (
	"errors"
	"fmt"
	"hash/maphash"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

const settlementIndexSlots = 2 * raftmodel.MaxNormalApplyBatchEntries

type settlementAttemptItem struct {
	attempt            uint32
	attemptGeneration  uint64
	entry              uint32
	entryGeneration    uint64
	appliedIndex       uint64
	completionApplied  uint64
	completionBytes    uint16
	outcome            OutcomeCode
	originalOutcome    OutcomeCode
	originalState      attemptState
	originalCompletion bool
	observed           bool
}

type settlementEntryItem struct {
	entry                     uint32
	entryGeneration           uint64
	originalCompletionApplied uint64
	completionApplied         uint64
	originalCompletionBytes   uint16
	completionBytes           uint16
	touched                   bool
}

type settlementLookupItem struct {
	offset  uint16
	attempt uint16
	entry   uint16
}

type settlementIndexSlot struct {
	key  uint32
	item uint16
	used bool
}

type settlementWorkspace struct {
	attempts         [raftmodel.MaxNormalApplyBatchEntries]settlementAttemptItem
	entries          [raftmodel.MaxNormalApplyBatchEntries]settlementEntryItem
	lookups          [raftmodel.MaxNormalApplyBatchEntries]settlementLookupItem
	identities       [raftmodel.MaxNormalApplyBatchEntries]commandIdentity
	attemptTable     [settlementIndexSlots]settlementIndexSlot
	entryTable       [settlementIndexSlots]settlementIndexSlot
	attemptTableUsed [raftmodel.MaxNormalApplyBatchEntries]uint16
	entryTableUsed   [raftmodel.MaxNormalApplyBatchEntries]uint16
	refusals         [raftmodel.MaxNormalApplyBatchEntries][raftmodel.MaxNormalApplyRefusalBytes]byte
	refusalLens      [raftmodel.MaxNormalApplyBatchEntries]uint8
	refusalCount     int
	returnDocArena   []byte
	returnDocOffsets [raftmodel.MaxNormalApplyBatchEntries]uint32
	returnDocLengths [raftmodel.MaxNormalApplyBatchEntries]uint16
	returnDocCount   int
}

type appliedBatchView interface {
	Len() int
	Group() raftmember.GroupKey
	Source() raftmember.AppliedBatchSource
	ReadyID() uint64
	FirstIndex() uint64
	LastIndex() uint64
	Entry(int) (raftmodel.NormalApply, bool)
	Refusal(int) ([]byte, bool)
	ReturnDocs(int) ([]byte, bool)
	FinalPublication() raftmodel.Publication
	LookupCompletionInto(int, []byte) (replicatedstate.CompletionLookup, bool, error)
	BeginCompletionLookup(*raftmember.AppliedBatchCompletionWorkspace) error
	LookupCompletionIntoWorkspace(
		*raftmember.AppliedBatchCompletionWorkspace,
		int,
		[]byte,
	) (replicatedstate.CompletionLookup, bool, error)
	EndCompletionLookup(*raftmember.AppliedBatchCompletionWorkspace) error
}

// SettleAppliedBatch resolves locally registered attempts in one exact
// published range. Replay entries without a local waiter are accepted. All
// matched attempts become visible together after the complete range validates.
func (registry *Registry) SettleAppliedBatch(batch raftmember.AppliedBatch) error {
	return settleAppliedBatch(registry, batch)
}

func isControlEntry(data []byte) bool {
	return len(data) == 0 ||
		replicatedstate.IsOwnershipTransition(data) ||
		replicatedstate.IsSchemaTransition(data)
}

func settleAppliedBatchPositionSharded[Batch appliedBatchView](
	parent *Registry,
	batch Batch,
	token raftmember.AppliedSourceToken,
	owned bool,
) error {
	if batch.Len() == 1 {
		entry, ok := batch.Entry(0)
		if !ok {
			return ErrSettlementRange
		}
		if isControlEntry(entry.Data) {
			return settleAppliedBatchWithFilter(
				&parent.shards[0].registry, batch, token, owned,
				false, parent.shardSeed, parent.shardMask, 0,
			)
		}
		identity, err := openCommandIdentity(batch.Group(), entry.Data)
		if err != nil {
			return fmt.Errorf("%w: command: %v", ErrSettlementResult, err)
		}
		shardIdx := hashPosition(parent.shardSeed, identity.position, identity.tenant) & parent.shardMask
		return settleAppliedBatchWithFilter(
			&parent.shards[shardIdx].registry, batch, token, owned,
			true, parent.shardSeed, parent.shardMask, shardIdx,
		)
	}
	var touched [maxRegistryShards]bool
	anyTouched := false
	for offset := 0; offset < batch.Len(); offset++ {
		entry, ok := batch.Entry(offset)
		if !ok {
			return ErrSettlementRange
		}
		if isControlEntry(entry.Data) {
			continue
		}
		identity, err := openCommandIdentity(batch.Group(), entry.Data)
		if err != nil {
			return fmt.Errorf("%w: command: %v", ErrSettlementResult, err)
		}
		shardIdx := hashPosition(parent.shardSeed, identity.position, identity.tenant) & parent.shardMask
		touched[shardIdx] = true
		anyTouched = true
	}
	if !anyTouched {
		return validateBatchSource(batch)
	}
	for shardIdx := range parent.shards {
		if !touched[shardIdx] {
			continue
		}
		if err := settleAppliedBatchWithFilter(
			&parent.shards[shardIdx].registry, batch, token, owned,
			true, parent.shardSeed, parent.shardMask, uint64(shardIdx),
		); err != nil {
			return err
		}
	}
	return nil
}

func (registry *Registry) settleOwnedAppliedBatch(
	owner raftmember.AppliedSourceOwner,
	token raftmember.AppliedSourceToken,
	batch raftmember.AppliedBatch,
) error {
	if batch.Source().Owner() != owner {
		return ErrSourceOwnerMismatch
	}
	return settleAppliedBatchOwned(registry, batch, token)
}

func settleAppliedBatch[Batch appliedBatchView](
	registry *Registry,
	batch Batch,
) error {
	return settleAppliedBatchWithOwner(registry, batch, raftmember.AppliedSourceToken{}, false)
}

func settleAppliedBatchOwned[Batch appliedBatchView](
	registry *Registry,
	batch Batch,
	token raftmember.AppliedSourceToken,
) error {
	return settleAppliedBatchWithOwner(registry, batch, token, true)
}

func settleAppliedBatchWithOwner[Batch appliedBatchView](
	registry *Registry,
	batch Batch,
	token raftmember.AppliedSourceToken,
	owned bool,
) error {
	if registry != nil && registry.shardByPosition {
		return settleAppliedBatchPositionSharded(registry, batch, token, owned)
	}
	return settleAppliedBatchWithFilter(registry, batch, token, owned, false, maphash.Seed{}, 0, 0)
}

func settleAppliedBatchWithFilter[Batch appliedBatchView](
	registry *Registry,
	batch Batch,
	token raftmember.AppliedSourceToken,
	owned bool,
	filterPosition bool,
	shardSeed maphash.Seed,
	shardMask uint64,
	wantShard uint64,
) error {
	if registry == nil {
		return ErrRegistryClosed
	}
	registry = registry.shardForGroup(batch.Group())
	registry.settleMu.Lock()
	defer registry.settleMu.Unlock()
	if err := validateBatchSource(batch); err != nil {
		return err
	}

	work := registry.settlementWork
	if work == nil {
		work = &settlementWorkspace{}
		registry.settlementWork = work
	}
	attemptCount, entryCount, lookupCount := 0, 0, 0
	defer func() {
		for i := 0; i < attemptCount; i++ {
			work.attemptTable[work.attemptTableUsed[i]] = settlementIndexSlot{}
		}
		for i := 0; i < entryCount; i++ {
			work.entryTable[work.entryTableUsed[i]] = settlementIndexSlot{}
		}
		// Clear borrowed tenant/executionPin slices so batch buffers are never retained.
		clear(work.identities[:lookupCount])
		if work.refusalCount != 0 {
			clear(work.refusalLens[:lookupCount])
			work.refusalCount = 0
		}
		if work.returnDocCount != 0 {
			work.returnDocArena = work.returnDocArena[:0]
			clear(work.returnDocLengths[:lookupCount])
			work.returnDocCount = 0
		}
	}()
	registry.mu.Lock()
	if registry.closed {
		registry.mu.Unlock()
		return ErrRegistryClosed
	}
	if registry.failure != nil {
		failure := registry.failure
		registry.mu.Unlock()
		return failure
	}
	ownerEpoch := uint64(0)
	if owned {
		if _, sourceErr := registry.validateSourceOwnerLocked(batch.Source().Owner(), token); sourceErr != nil {
			registry.mu.Unlock()
			return sourceErr
		}
		ownerEpoch = token.OwnerEpoch
	} else if groupIndex, found, sourceErr := registry.findGroupLocked(batch.Group()); sourceErr != nil {
		registry.mu.Unlock()
		return sourceErr
	} else if found && registry.groupTable[groupIndex].ownerEpoch != 0 {
		registry.mu.Unlock()
		return ErrSourceOwnerMismatch
	}
	var stageErr error
	attemptCount, entryCount, lookupCount, stageErr = stageSettlementLocked(
		registry, batch, ownerEpoch, work, filterPosition, shardSeed, shardMask, wantShard,
	)
	if stageErr != nil {
		rollbackErr := rollbackSettlementLocked(
			registry, &work.attempts, attemptCount, &work.entries, entryCount,
		)
		if rollbackErr == nil && errors.Is(stageErr, ErrRegistryCorrupt) {
			stageErr = registry.corruptLocked(stageErr)
		}
		registry.mu.Unlock()
		if rollbackErr != nil {
			return rollbackErr
		}
		return stageErr
	}
	if lookupCount == 0 {
		registry.mu.Unlock()
		return nil
	}
	registry.mu.Unlock()

	lookupErr := lookupSettlementBatch(
		registry, batch, work, lookupCount,
	)

	registry.mu.Lock()
	if lookupErr != nil || registry.closed || registry.failure != nil {
		rollbackErr := rollbackSettlementLocked(
			registry, &work.attempts, attemptCount, &work.entries, entryCount,
		)
		if lookupErr == nil {
			switch {
			case registry.failure != nil:
				lookupErr = registry.failure
			case registry.closed:
				lookupErr = ErrRegistryClosed
			}
		}
		registry.mu.Unlock()
		if rollbackErr != nil {
			return rollbackErr
		}
		return lookupErr
	}
	commitErr := commitSettlementLocked(
		registry, batch.Group(), &work.attempts, attemptCount, &work.entries, entryCount,
	)
	if commitErr == nil && work.refusalCount != 0 {
		for index := 0; index < lookupCount; index++ {
			if n := work.refusalLens[index]; n != 0 {
				stagedEntry := &work.entries[work.lookups[index].entry]
				registry.storeRefusalLocked(stagedEntry.entry, stagedEntry.entryGeneration, work.refusals[index][:n])
			}
		}
	}
	if commitErr == nil && work.returnDocCount != 0 {
		for index := 0; index < lookupCount; index++ {
			if n := work.returnDocLengths[index]; n != 0 {
				off := work.returnDocOffsets[index]
				stagedEntry := &work.entries[work.lookups[index].entry]
				registry.storeReturnDocsLocked(stagedEntry.entry, stagedEntry.entryGeneration, work.returnDocArena[off:off+uint32(n)])
			}
		}
	}
	if commitErr != nil && registry.failure == nil {
		rollbackErr := rollbackSettlementLocked(
			registry, &work.attempts, attemptCount, &work.entries, entryCount,
		)
		if rollbackErr != nil {
			commitErr = rollbackErr
		} else if errors.Is(commitErr, ErrRegistryCorrupt) {
			commitErr = registry.corruptLocked(commitErr)
		}
	}
	registry.mu.Unlock()
	return commitErr
}

func stagedAttemptFence(
	registry *Registry,
	item settlementAttemptItem,
) (*attemptRecord, *entryRecord, bool) {
	if int(item.attempt) >= len(registry.attempts) || int(item.entry) >= len(registry.entries) {
		return nil, nil, false
	}
	attempt := &registry.attempts[item.attempt]
	entry := &registry.entries[item.entry]
	wantState := item.originalState
	if wantState == attemptPending {
		wantState = attemptSettling
	}
	if !attempt.hasFlag(attemptActive) || attempt.generation != item.attemptGeneration ||
		attempt.entry != item.entry || attempt.entryGeneration != item.entryGeneration ||
		!entry.active || entry.generation != item.entryGeneration ||
		!attempt.hasFlag(attemptSettlementPinned) || attempt.state != wantState {
		return nil, nil, false
	}
	return attempt, entry, true
}

func rollbackSettlementLocked(
	registry *Registry,
	attempts *[raftmodel.MaxNormalApplyBatchEntries]settlementAttemptItem,
	attemptCount int,
	entries *[raftmodel.MaxNormalApplyBatchEntries]settlementEntryItem,
	entryCount int,
) error {
	for index := 0; index < entryCount; index++ {
		item := entries[index]
		if item.touched {
			if item.originalCompletionBytes != 0 {
				return registry.corruptLocked(errors.New("settlement touched a published completion"))
			}
			clear(registry.completionSlot(item.entry))
		}
	}
	for index := 0; index < attemptCount; index++ {
		item := attempts[index]
		attempt, _, ok := stagedAttemptFence(registry, item)
		if !ok {
			return registry.corruptLocked(errors.New("settlement rollback lost its generation fence"))
		}
		attempt.clearFlag(attemptSettlementPinned)
		if item.originalState == attemptPending {
			if !attempt.hasFlag(attemptLifecyclePending) &&
				!attempt.hasFlag(attemptAdmitted) {
				if attempt.outcome == OutcomePending {
					return registry.corruptLocked(errors.New("settlement rollback lost proposal refusal outcome"))
				}
				attempt.state = attemptComplete
				if !registry.signalAttemptLocked(item.attempt, attempt) {
					return registry.failure
				}
			} else {
				attempt.state = attemptPending
			}
		}
	}
	for index := 0; index < attemptCount; index++ {
		item := attempts[index]
		attempt := &registry.attempts[item.attempt]
		if attempt.hasFlag(attemptActive) && attempt.generation == item.attemptGeneration &&
			attempt.waiterCount == 0 && registry.attemptRemovableLocked(attempt) {
			if !registry.removeAttemptLocked(item.attempt) {
				return registry.failure
			}
		}
	}
	return nil
}

func commitSettlementLocked(
	registry *Registry,
	group raftmember.GroupKey,
	attempts *[raftmodel.MaxNormalApplyBatchEntries]settlementAttemptItem,
	attemptCount int,
	entries *[raftmodel.MaxNormalApplyBatchEntries]settlementEntryItem,
	entryCount int,
) error {
	pendingToRelease := 0
	completionToRetain := 0
	for index := 0; index < attemptCount; index++ {
		item := attempts[index]
		if !item.observed {
			return errors.Join(ErrRegistryCorrupt, errors.New("settlement staged an invalid attempt"))
		}
		attempt, _, ok := stagedAttemptFence(registry, item)
		if !ok {
			return errors.Join(ErrRegistryCorrupt, errors.New("settlement staged attempt changed ownership"))
		}
		if item.originalState == attemptComplete &&
			(attempt.outcome != item.originalOutcome ||
				attempt.hasFlag(attemptHasCompletion) != item.originalCompletion ||
				attempt.hasFlag(attemptAdmitted)) {
			return errors.Join(ErrRegistryCorrupt, errors.New("complete settlement changed while staged"))
		}
		if item.originalState == attemptPending && attempt.hasFlag(attemptAdmitted) {
			if attempt.hasFlag(attemptLifecyclePending) {
				return errors.Join(ErrRegistryCorrupt, errors.New("admitted settlement retained a lifecycle callback"))
			}
			pendingToRelease++
		}
	}
	if pendingToRelease != 0 {
		groupIndex, found, groupErr := registry.findGroupLocked(group)
		if groupErr != nil || !found ||
			registry.groupTable[groupIndex].pendingAttempts < uint32(pendingToRelease) ||
			registry.stats.PendingGroups == 0 ||
			registry.stats.PendingAdmittedAttempts < pendingToRelease {
			return errors.Join(ErrRegistryCorrupt, errors.New("settlement pending-group counters are inconsistent"))
		}
	}
	for index := 0; index < entryCount; index++ {
		item := entries[index]
		if int(item.entry) >= len(registry.entries) {
			return errors.Join(ErrRegistryCorrupt, errors.New("settlement entry index is out of range"))
		}
		entry := &registry.entries[item.entry]
		if !entry.active || entry.generation != item.entryGeneration ||
			entry.completionLen != item.originalCompletionBytes ||
			entry.completionApplied != item.originalCompletionApplied {
			return errors.Join(ErrRegistryCorrupt, errors.New("settlement completion identity changed before commit"))
		}
		if item.completionBytes == 0 {
			if item.touched {
				clear(registry.completionSlot(item.entry))
			}
			continue
		}
		if item.originalCompletionBytes != 0 || !item.touched ||
			int(item.completionBytes) > completionSlotBytes || item.completionApplied == 0 {
			return errors.Join(ErrRegistryCorrupt, errors.New("settlement staged invalid completion metadata"))
		}
		completionToRetain += int(item.completionBytes)
	}
	if registry.stats.RetainedCompletionBytes < 0 ||
		registry.stats.RetainedCompletionBytes > len(registry.completionArena) ||
		completionToRetain > len(registry.completionArena)-registry.stats.RetainedCompletionBytes ||
		int64(completionToRetain) > registry.limits.MaxRetainedCompletionBytes-
			int64(registry.stats.RetainedCompletionBytes) {
		return errors.Join(ErrRegistryCorrupt, errors.New("settlement completion byte counter is inconsistent"))
	}
	for index := 0; index < entryCount; index++ {
		item := entries[index]
		if item.completionBytes == 0 {
			continue
		}
		entry := &registry.entries[item.entry]
		entry.completionLen = item.completionBytes
		entry.completionApplied = item.completionApplied
		registry.stats.RetainedCompletionBytes += int(item.completionBytes)
		registry.stats.PeakCompletionBytes = max(
			registry.stats.PeakCompletionBytes,
			registry.stats.RetainedCompletionBytes,
		)
	}
	for index := 0; index < attemptCount; index++ {
		item := attempts[index]
		attempt := &registry.attempts[item.attempt]
		if item.originalState == attemptPending {
			if attempt.hasFlag(attemptAdmitted) {
				if !registry.unlinkGroupPendingAttemptLocked(item.attempt) {
					registry.poisonLocked(errors.New("settled attempt lost its pending group record"))
					return registry.failure
				}
			}
			attempt.appliedIndex = item.appliedIndex
			attempt.outcome = item.outcome
			if item.completionBytes != 0 {
				attempt.setFlag(attemptHasCompletion)
			} else {
				attempt.clearFlag(attemptHasCompletion)
			}
			attempt.state = attemptComplete
		}
		attempt.clearFlag(attemptSettlementPinned)
	}
	for index := 0; index < attemptCount; index++ {
		item := attempts[index]
		attempt := &registry.attempts[item.attempt]
		if item.originalState == attemptPending &&
			!registry.signalAttemptLocked(item.attempt, attempt) {
			return registry.failure
		}
		if attempt.waiterCount == 0 && registry.attemptRemovableLocked(attempt) {
			if !registry.removeAttemptLocked(item.attempt) {
				return registry.failure
			}
		}
	}
	return nil
}
