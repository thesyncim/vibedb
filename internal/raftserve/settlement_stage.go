package raftserve

import (
	"bytes"
	"errors"
	"fmt"
	"hash/maphash"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
	pb "go.etcd.io/raft/v3/raftpb"
)

func stageSettlementLocked[Batch appliedBatchView](
	registry *Registry,
	batch Batch,
	ownerEpoch uint64,
	work *settlementWorkspace,
	filterPosition bool,
	shardSeed maphash.Seed,
	shardMask uint64,
	wantShard uint64,
) (attemptCount, entryCount, lookupCount int, err error) {
	attempts := &work.attempts
	entries := &work.entries
	lookups := &work.lookups
	attemptTable := &work.attemptTable
	entryTable := &work.entryTable
	for offset := 0; offset < batch.Len(); offset++ {
		entry, ok := batch.Entry(offset)
		if !ok || entry.Meta.Type != pb.EntryNormal ||
			entry.Meta.Index != batch.FirstIndex()+uint64(offset) {
			return attemptCount, entryCount, lookupCount, ErrSettlementRange
		}
		if len(entry.Data) == 0 {
			continue
		}
		if replicatedstate.IsOwnershipTransition(entry.Data) {
			transition, transitionErr := replicatedstate.OpenOwnershipTransition(entry.Data)
			if transitionErr != nil || !transitionMatchesGroup(transition, batch.Group()) {
				return attemptCount, entryCount, lookupCount,
					fmt.Errorf("%w: ownership transition", ErrSettlementResult)
			}
			continue
		}
		if replicatedstate.IsSchemaTransition(entry.Data) {
			transition, transitionErr := replicatedstate.OpenSchemaTransition(entry.Data)
			if transitionErr != nil || !schemaTransitionMatchesGroup(transition, batch.Group()) {
				return attemptCount, entryCount, lookupCount,
					fmt.Errorf("%w: schema transition", ErrSettlementResult)
			}
			// Schema transitions are internal control entries. They have no
			// client command identity and therefore no proposal-registry waiter
			// or completion to settle.
			continue
		}
		identity, identityErr := openCommandIdentity(batch.Group(), entry.Data)
		if identityErr != nil {
			return attemptCount, entryCount, lookupCount,
				fmt.Errorf("%w: command: %v", ErrSettlementResult, identityErr)
		}
		if filterPosition && (hashPosition(shardSeed, identity.position, identity.tenant)&shardMask) != wantShard {
			continue
		}
		hash := hashPosition(registry.seed, identity.position, identity.tenant) & registry.hashMask
		entryIndex, _, found, findErr := registry.findEntryLocked(identity, hash)
		if errors.Is(findErr, ErrIdentityCapacity) {
			found = false
			findErr = nil
		}
		if findErr != nil {
			return attemptCount, entryCount, lookupCount, findErr
		}
		if !found {
			continue
		}
		logical := &registry.entries[entryIndex]
		if logical.fingerprint != identity.fingerprint || logical.logical != identity.logical {
			continue
		}
		attemptIndex, found, attemptErr := registry.findAttemptLocked(
			logical, identity.attempt, ownerEpoch,
		)
		if attemptErr != nil {
			return attemptCount, entryCount, lookupCount, attemptErr
		}
		if !found {
			continue
		}
		attempt := &registry.attempts[attemptIndex]
		if attempt.ownerEpoch != ownerEpoch {
			if attempt.hasFlag(attemptAdmitted) || attempt.state == attemptPending ||
				attempt.state == attemptSettling {
				return attemptCount, entryCount, lookupCount,
					errors.Join(ErrRegistryCorrupt, errors.New("settlement found a foreign source epoch"))
			}
			continue
		}
		if attempt.state == attemptComplete && infrastructureOutcome(attempt.outcome) {
			continue
		}

		stagedAttempt, repeatedAttempt := settlementIndexLookup(attemptTable, attemptIndex)
		if !repeatedAttempt {
			if attempt.hasFlag(attemptSettlementPinned) || attempt.entry != entryIndex ||
				attempt.entryGeneration != logical.generation {
				return attemptCount, entryCount, lookupCount,
					errors.Join(ErrRegistryCorrupt, errors.New("settlement found an invalid attempt owner"))
			}
			switch attempt.state {
			case attemptPending:
				if attempt.hasFlag(attemptLifecyclePending) ==
					attempt.hasFlag(attemptAdmitted) {
					return attemptCount, entryCount, lookupCount,
						errors.Join(ErrRegistryCorrupt, errors.New("pending settlement has an invalid lifecycle"))
				}
			case attemptComplete:
				if attempt.hasFlag(attemptAdmitted) ||
					attempt.hasFlag(attemptHasCompletion) && logical.completionLen == 0 {
					return attemptCount, entryCount, lookupCount,
						errors.Join(ErrRegistryCorrupt, errors.New("complete settlement has invalid retained state"))
				}
			default:
				return attemptCount, entryCount, lookupCount,
					errors.Join(ErrRegistryCorrupt, errors.New("settlement found an invalid attempt state"))
			}
			stagedAttempt = uint16(attemptCount)
			attempts[attemptCount] = settlementAttemptItem{
				attempt: attemptIndex, attemptGeneration: attempt.generation,
				entry: entryIndex, entryGeneration: logical.generation,
				appliedIndex:    entry.Meta.Index,
				originalOutcome: attempt.outcome, originalState: attempt.state,
				originalCompletion: attempt.hasFlag(attemptHasCompletion),
			}
			attempt.setFlag(attemptSettlementPinned)
			if attempt.state == attemptPending {
				attempt.state = attemptSettling
			}
			work.attemptTableUsed[attemptCount] = settlementIndexInsert(attemptTable, attemptIndex, stagedAttempt)
			attemptCount++
		} else {
			item := &attempts[stagedAttempt]
			wantState := item.originalState
			if wantState == attemptPending {
				wantState = attemptSettling
			}
			if !attempt.hasFlag(attemptSettlementPinned) || attempt.state != wantState ||
				item.entry != entryIndex || item.entryGeneration != logical.generation {
				return attemptCount, entryCount, lookupCount,
					errors.Join(ErrRegistryCorrupt, errors.New("settlement duplicate lost its generation fence"))
			}
		}

		stagedEntry, repeatedEntry := settlementIndexLookup(entryTable, entryIndex)
		if !repeatedEntry {
			if (logical.completionLen == 0) != (logical.completionApplied == 0) {
				return attemptCount, entryCount, lookupCount,
					errors.Join(ErrRegistryCorrupt, errors.New("settlement found invalid retained completion metadata"))
			}
			stagedEntry = uint16(entryCount)
			entries[entryCount] = settlementEntryItem{
				entry: entryIndex, entryGeneration: logical.generation,
				originalCompletionApplied: logical.completionApplied,
				originalCompletionBytes:   logical.completionLen,
			}
			work.entryTableUsed[entryCount] = settlementIndexInsert(entryTable, entryIndex, stagedEntry)
			entryCount++
		} else if entries[stagedEntry].entryGeneration != logical.generation {
			return attemptCount, entryCount, lookupCount,
				errors.Join(ErrRegistryCorrupt, errors.New("settlement entry generation changed while staging"))
		}
		lookups[lookupCount] = settlementLookupItem{
			offset: uint16(offset), attempt: stagedAttempt, entry: stagedEntry,
		}
		work.identities[lookupCount] = identity
		lookupCount++
	}
	return attemptCount, entryCount, lookupCount, nil
}

func lookupSettlementBatch[Batch appliedBatchView](
	registry *Registry,
	batch Batch,
	work *settlementWorkspace,
	lookupCount int,
) error {
	attempts := &work.attempts
	entries := &work.entries
	lookups := &work.lookups
	if err := batch.BeginCompletionLookup(&registry.settlementLookup); err != nil {
		return unexpectedSettlementError(err)
	}
	var lookupErr error
	for index := 0; index < lookupCount; index++ {
		item := lookups[index]
		identity := work.identities[index]
		stagedEntry := &entries[item.entry]
		dst := registry.settlementScratch[:0]
		direct := stagedEntry.originalCompletionBytes == 0 && stagedEntry.completionBytes == 0
		if direct {
			dst = registry.completionSlot(stagedEntry.entry)[:0]
			stagedEntry.touched = true
		}
		lookup, outcome, resultErr := settlementLookup(
			batch, &registry.settlementLookup, int(item.offset), dst, identity,
		)
		if resultErr == nil && outcome == OutcomeCompletion {
			if ref, ok := batch.Refusal(int(item.offset)); ok && len(ref) > 0 && len(ref) <= raftmodel.MaxNormalApplyRefusalBytes {
				copy(work.refusals[index][:len(ref)], ref)
				work.refusalLens[index] = uint8(len(ref))
				work.refusalCount++
			}
			if docs, ok := batch.ReturnDocs(int(item.offset)); ok && len(docs) > 0 && len(docs) <= raftmodel.MaxNormalApplyReturnDocsBytes {
				work.returnDocOffsets[index] = uint32(len(work.returnDocArena))
				work.returnDocLengths[index] = uint16(len(docs))
				work.returnDocArena = append(work.returnDocArena, docs...)
				work.returnDocCount++
			}
		}
		if resultErr == nil && len(lookup.Bytes) != 0 &&
			(len(dst) != 0 || cap(dst) == 0 || &lookup.Bytes[0] != &dst[:cap(dst)][0]) {
			resultErr = ErrSettlementResult
		}
		if resultErr != nil {
			if !direct {
				clear(registry.settlementScratch)
			}
			lookupErr = resultErr
			break
		}
		completionBytes := uint16(len(lookup.Bytes))
		stagedAttempt := &attempts[item.attempt]
		if stagedAttempt.observed {
			if stagedAttempt.outcome != outcome ||
				stagedAttempt.completionBytes != completionBytes ||
				stagedAttempt.completionApplied != lookup.AppliedSequence {
				lookupErr = ErrSettlementResult
			}
		} else {
			stagedAttempt.outcome = outcome
			stagedAttempt.completionBytes = completionBytes
			stagedAttempt.completionApplied = lookup.AppliedSequence
			stagedAttempt.observed = true
		}
		if lookupErr == nil && stagedAttempt.originalState == attemptComplete &&
			(stagedAttempt.originalOutcome != outcome ||
				stagedAttempt.originalCompletion != (completionBytes != 0)) {
			lookupErr = ErrSettlementResult
		}
		if lookupErr == nil && completionBytes != 0 {
			slot := registry.completionSlot(stagedEntry.entry)
			switch {
			case stagedEntry.originalCompletionBytes != 0:
				if stagedEntry.originalCompletionApplied != lookup.AppliedSequence ||
					stagedEntry.originalCompletionBytes != completionBytes ||
					!bytes.Equal(slot[:stagedEntry.originalCompletionBytes], lookup.Bytes) {
					lookupErr = ErrSettlementResult
				}
			case stagedEntry.completionBytes != 0:
				if stagedEntry.completionApplied != lookup.AppliedSequence ||
					stagedEntry.completionBytes != completionBytes ||
					!bytes.Equal(slot[:stagedEntry.completionBytes], lookup.Bytes) {
					lookupErr = ErrSettlementResult
				}
			default:
				if !direct || lookup.AppliedSequence == 0 {
					lookupErr = ErrSettlementResult
				} else {
					stagedEntry.completionApplied = lookup.AppliedSequence
					stagedEntry.completionBytes = completionBytes
				}
			}
		}
		if !direct {
			clear(registry.settlementScratch)
		}
		if lookupErr != nil {
			break
		}
	}
	endErr := batch.EndCompletionLookup(&registry.settlementLookup)
	if endErr != nil {
		endErr = unexpectedSettlementError(endErr)
	}
	return errors.Join(lookupErr, endErr)
}

func validateBatchSource[Batch appliedBatchView](batch Batch) error {
	source := batch.Source()
	publication := batch.FinalPublication()
	if batch.Len() <= 0 || batch.Len() > raftmodel.MaxNormalApplyBatchEntries ||
		source.Group == (raftmember.GroupKey{}) || source.Group != batch.Group() ||
		source.AllocationGeneration == 0 ||
		source.MemberID == 0 ||
		source.StoreID == ([16]byte{}) || source.NodeIncarnation == 0 ||
		source.ReadyID == 0 || source.FirstIndex == 0 || source.LastIndex < source.FirstIndex ||
		source.FirstIndex != batch.FirstIndex() || source.LastIndex != batch.LastIndex() ||
		source.ReadyID != batch.ReadyID() ||
		source.LastIndex-source.FirstIndex+1 != uint64(batch.Len()) ||
		publication.Applied != source.LastIndex ||
		publication.DataChainDigest == ([32]byte{}) ||
		source.FinalDataChainDigest != publication.DataChainDigest {
		return ErrSettlementRange
	}
	return nil
}

func settlementIndexLookup(
	table *[settlementIndexSlots]settlementIndexSlot,
	key uint32,
) (uint16, bool) {
	start := uint32(uint64(key) * 11400714819323198485 >> 56)
	for offset := uint32(0); offset < settlementIndexSlots; offset++ {
		slot := table[(start+offset)&(settlementIndexSlots-1)]
		if !slot.used {
			return 0, false
		}
		if slot.key == key {
			return slot.item, true
		}
	}
	return 0, false
}

func settlementIndexInsert(
	table *[settlementIndexSlots]settlementIndexSlot,
	key uint32,
	item uint16,
) uint16 {
	start := uint32(uint64(key) * 11400714819323198485 >> 56)
	for offset := uint32(0); offset < settlementIndexSlots; offset++ {
		index := (start + offset) & (settlementIndexSlots - 1)
		if !table[index].used {
			table[index] = settlementIndexSlot{key: key, item: item, used: true}
			return uint16(index)
		}
	}
	panic("raftserve: bounded settlement index overflow")
}

func settlementLookup[Batch appliedBatchView](
	batch Batch,
	workspace *raftmember.AppliedBatchCompletionWorkspace,
	offset int,
	dst []byte,
	identity commandIdentity,
) (replicatedstate.CompletionLookup, OutcomeCode, error) {
	lookup, hasCommand, lookupErr := batch.LookupCompletionIntoWorkspace(
		workspace, offset, dst,
	)
	if !hasCommand {
		return replicatedstate.CompletionLookup{}, OutcomePending, ErrSettlementResult
	}
	outcome, known := outcomeCode(lookupErr)
	if !known {
		return replicatedstate.CompletionLookup{}, OutcomePending,
			unexpectedSettlementError(lookupErr)
	}
	if lookupErr != nil {
		return replicatedstate.CompletionLookup{}, outcome, nil
	}
	if err := validateCompletionLookup(identity, lookup); err != nil {
		return replicatedstate.CompletionLookup{}, OutcomePending, err
	}
	if len(lookup.Bytes) > completionSlotBytes {
		return replicatedstate.CompletionLookup{}, OutcomePending, ErrSettlementResult
	}
	return lookup, outcome, nil
}

func transitionMatchesGroup(
	transition replicatedstate.OwnershipTransitionView,
	group raftmember.GroupKey,
) bool {
	return sameGroup(
		transition.ClusterID, transition.ClusterIncarnation, transition.TopologyRecoveryEpoch,
		transition.ShardIncarnation, transition.GroupID, group,
	)
}

func schemaTransitionMatchesGroup(
	transition replicatedstate.SchemaTransitionView,
	group raftmember.GroupKey,
) bool {
	from := transition.From
	return sameGroup(
		from.ClusterID, from.ClusterIncarnation, from.TopologyRecoveryEpoch,
		from.ShardIncarnation, from.GroupID, group,
	)
}

func validateCompletionLookup(
	identity commandIdentity,
	lookup replicatedstate.CompletionLookup,
) error {
	if lookup.Key != identity.completionKey || len(lookup.Bytes) == 0 ||
		lookup.AppliedSequence == 0 {
		return ErrSettlementResult
	}
	completion, err := replication.OpenCompletion(lookup.Bytes)
	if err != nil {
		return fmt.Errorf("%w: completion: %v", ErrSettlementResult, err)
	}
	position := identity.position
	if !sameGroup(
		completion.ClusterID, completion.ClusterIncarnation, completion.TopologyRecoveryEpoch,
		completion.ShardIncarnation, completion.GroupID, position.group,
	) ||
		!bytes.Equal(completion.Tenant, identity.tenant) ||
		completion.ClientID != position.clientID ||
		completion.ClientSequence != position.sequence ||
		completion.Fingerprint != identity.fingerprint ||
		completion.AppliedSequence != lookup.AppliedSequence ||
		completion.Storage != replication.CompletionInline {
		return ErrSettlementResult
	}
	if identity.kind == replication.CommandRequestLedger {
		if completion.ResultFormat != replicatedstate.ResultFormatRequestLedger ||
			completion.ResultLength != uint64(len(completion.InlineResult)) {
			return ErrSettlementResult
		}
		result, resultErr := replicatedstate.OpenRequestLedgerCompletionResult(
			completion.ResultCode, completion.InlineResult,
		)
		if resultErr != nil || result.Operation != identity.ledgerOperation ||
			result.KeyDigest != identity.ledgerKeyDigest ||
			result.RequestDigest != identity.ledgerRequestDigest ||
			result.PlanRoot != identity.ledgerPlanRoot ||
			result.RangeIdentity != identity.ledgerRangeIdentity {
			return ErrSettlementResult
		}
	} else if identity.kind == replication.CommandExecutionPin {
		if err := validateExecutionPinSettlement(identity, completion); err != nil {
			return err
		}
	} else if identity.transactionRole != 0 {
		result, resultErr := replicatedstate.OpenTransactionCompletionResult(
			completion.ResultCode, completion.InlineResult,
		)
		if resultErr != nil ||
			completion.ResultFormat != replicatedstate.ResultFormatTransaction ||
			completion.ResultLength != uint64(len(completion.InlineResult)) ||
			result.Role != identity.transactionRole ||
			result.Operation != identity.transactionOperation {
			return ErrSettlementResult
		}
	} else if identity.kind == replication.CommandRouteGate {
		if completion.ResultFormat != replicatedstate.ResultFormatRouteGate ||
			completion.ResultCode != replicatedstate.ResultRouteGate ||
			completion.ResultLength != uint64(len(completion.InlineResult)) {
			return ErrSettlementResult
		}
		if _, resultErr := routegate.OpenOutcome(completion.InlineResult); resultErr != nil {
			return ErrSettlementResult
		}
	} else {
		if completion.ResultFormat != replicatedstate.ResultFormatMutation ||
			completion.ResultLength != uint64(len(completion.InlineResult)) {
			return ErrSettlementResult
		}
		if _, resultErr := replicatedstate.OpenMutationCompletionResult(
			completion.ResultCode, completion.InlineResult,
		); resultErr != nil {
			return ErrSettlementResult
		}
	}
	if position.namespace == requestNamespaceOpen {
		if position.epoch != 0 || completion.ClientEpoch == 0 {
			return ErrSettlementResult
		}
	} else if completion.ClientEpoch != position.epoch {
		return ErrSettlementResult
	}
	return nil
}
