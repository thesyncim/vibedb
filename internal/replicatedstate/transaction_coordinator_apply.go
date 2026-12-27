package replicatedstate

import (
	"crypto/sha256"
	"errors"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"math"
)

func (m *Machine) planInlineCoordinatorStage(
	plan transactionCommandPlan,
	command replication.CommandView,
	control distributedtxn.ReplicatedCommand,
	applied uint64,
	commandDigest replication.Digest,
	controlKey [transactionControlStorageKeyBytes]byte,
	targetOrdinal uint64,
	prepareResult uint32,
) (transactionCommandPlan, error) {
	var targets [distributedtxn.MaxInlineTargets]distributedtxn.TransactionTargetRef
	record, err := distributedtxn.OpenCoordinatorInto(control.Payload, targets[:])
	if err != nil || record.ID != control.ID || record.Revision != 1 {
		return transactionCommandPlan{}, ErrTransactionStateCorrupt
	}
	payloadRecord, err := AppendTransactionCoordinatorPayload(
		nil, control.ID, control.PayloadKind, control.Payload,
	)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	payloadKey, _ := TransactionCoordinatorPayloadStorageKey(control.ID)
	controlBytes, _ := TransactionControlResidentBytes(0)
	payloadBytes, _ := TransactionCoordinatorPayloadResidentBytes(len(control.Payload))
	payloadDigest := distributedtxn.Digest(sha256.Sum256(control.Payload))
	durableControl := TransactionControl{
		ID: control.ID, Role: control.Role, State: uint8(distributedtxn.CoordinatorStaging),
		Revision: 1, PayloadKind: control.PayloadKind,
		ControllerEpoch: control.ControllerEpoch, ExecutionPinDigest: control.ExecutionPinDigest,
		BeginWall:     control.BeginWall,
		PayloadDigest: payloadDigest, PayloadBytes: uint64(len(control.Payload)),
		PayloadCount:     uint64(len(record.Targets)),
		CoordinatorGroup: command.GroupID, CoordinatorShardIncarnation: command.ShardIncarnation,
		CoordinatorAllocation: command.AllocationGeneration, MutationDigest: payloadDigest,
		CoordinatorTargetOrdinal: targetOrdinal,
		PrepareResultCode:        prepareResult,
		ResidentControlBytes:     controlBytes, ResidentPayloadBytes: payloadBytes,
		LastOperation: control.Operation, LastExpectedRevision: 0,
		LastCommandDigest: commandDigest, LastResultCode: transactionPrepareResultOrApplied(prepareResult),
		LastAppliedIndex: applied,
	}
	encodedControl, err := AppendTransactionControl(nil, durableControl)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	plan.rows = append(plan.rows,
		newTransactionPut(controlKey[:], encodedControl),
		newTransactionPut(payloadKey[:], payloadRecord),
	)
	plan.delta = transactionStateDelta{controls: 1, active: 1, payloadRows: 1,
		residentByte: int64(controlBytes + payloadBytes)}
	plan.command.resultCode = ResultApplied
	return plan, nil
}

func (m *Machine) planManifestCoordinatorStage(
	plan transactionCommandPlan,
	command replication.CommandView,
	control distributedtxn.ReplicatedCommand,
	applied uint64,
	commandDigest replication.Digest,
	controlKey [transactionControlStorageKeyBytes]byte,
	targetOrdinal uint64,
	prepareResult uint32,
) (transactionCommandPlan, error) {
	coordinatorRaw, pages, err := distributedtxn.OpenReplicatedManifestStart(control.Payload)
	if err != nil {
		return transactionCommandPlan{}, ErrTransactionStateCorrupt
	}
	record, err := distributedtxn.OpenManifestCoordinator(coordinatorRaw)
	if err != nil || record.ID != control.ID || record.Revision != 1 {
		return transactionCommandPlan{}, ErrTransactionStateCorrupt
	}
	payloadRecord, err := AppendTransactionCoordinatorPayload(
		nil, control.ID, control.PayloadKind, coordinatorRaw,
	)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	payloadKey, _ := TransactionCoordinatorPayloadStorageKey(control.ID)
	controlBytes, _ := TransactionControlResidentBytes(0)
	payloadBytes, _ := TransactionCoordinatorPayloadResidentBytes(len(coordinatorRaw))
	manifestBytes := uint64(0)
	manifestRows := int64(0)
	manifestChain := distributedtxn.Digest{}
	iterator := pages.Iterator()
	var firstPage []byte
	for iterator.Next() {
		segment := iterator.Segment()
		if firstPage == nil {
			firstPage = segment.Raw
		}
		pageRecord, appendErr := AppendTransactionManifestPage(nil, control.ID, segment)
		if appendErr != nil {
			return transactionCommandPlan{}, appendErr
		}
		pageKey, _ := TransactionManifestPageStorageKey(control.ID, segment.Index)
		plan.rows = append(plan.rows, newTransactionPut(pageKey[:], pageRecord))
		pageBytes, _ := TransactionManifestPageResidentBytes(len(segment.Raw))
		manifestBytes += pageBytes
		manifestRows++
		manifestChain = advanceTransactionManifestChain(
			manifestChain, segment.Index, segment.Digest,
		)
	}
	if manifestRows == 0 || firstPage == nil {
		return transactionCommandPlan{}, ErrTransactionStateCorrupt
	}
	payloadDigest := distributedtxn.Digest(sha256.Sum256(control.Payload))
	durableControl := TransactionControl{
		ID: control.ID, Role: control.Role, State: uint8(distributedtxn.CoordinatorStaging),
		Revision: uint64(pages.Count()), PayloadKind: control.PayloadKind,
		ControllerEpoch: control.ControllerEpoch, ExecutionPinDigest: control.ExecutionPinDigest,
		BeginWall:     control.BeginWall,
		PayloadDigest: payloadDigest, PayloadBytes: record.Manifest.EncodedBytes,
		PayloadCount:     record.Manifest.TargetCount,
		CoordinatorGroup: command.GroupID, CoordinatorShardIncarnation: command.ShardIncarnation,
		CoordinatorAllocation:    command.AllocationGeneration,
		MutationDigest:           transactionManifestStartDigest(coordinatorRaw, firstPage),
		CoordinatorTargetOrdinal: targetOrdinal,
		PrepareResultCode:        prepareResult,
		ResidentControlBytes:     controlBytes, ResidentPayloadBytes: payloadBytes,
		ResidentManifestBytes: manifestBytes,
		LastOperation:         control.Operation, LastExpectedRevision: 0,
		LastCommandDigest: commandDigest, LastResultCode: transactionPrepareResultOrApplied(prepareResult),
		LastAppliedIndex:     applied,
		ManifestNextPage:     uint32(pages.Count()),
		ManifestNextTarget:   pages.TargetCount(),
		ManifestEncodedBytes: pages.EncodedBytes(),
		ManifestChainDigest:  manifestChain,
	}
	encodedControl, err := AppendTransactionControl(nil, durableControl)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	plan.rows = append(plan.rows,
		newTransactionPut(controlKey[:], encodedControl),
		newTransactionPut(payloadKey[:], payloadRecord),
	)
	plan.delta = transactionStateDelta{controls: 1, active: 1, payloadRows: manifestRows + 1,
		residentByte: int64(controlBytes + payloadBytes + manifestBytes)}
	plan.command.resultCode = ResultApplied
	return plan, nil
}

func (m *Machine) planManifestSegmentsStage(
	plan transactionCommandPlan,
	command replication.CommandView,
	control distributedtxn.ReplicatedCommand,
	existing TransactionControl,
	applied uint64,
	commandDigest replication.Digest,
	controlKey [transactionControlStorageKeyBytes]byte,
	snapshot pointSnapshot,
) (transactionCommandPlan, error) {
	if existing.Role != distributedtxn.ReplicatedRoleCoordinator ||
		existing.PayloadKind != distributedtxn.ReplicatedPayloadManifestCoordinator ||
		distributedtxn.CoordinatorState(existing.State) != distributedtxn.CoordinatorStaging {
		return transactionConflict(plan), nil
	}
	segments, err := distributedtxn.OpenManifestSegmentSequence(control.Payload)
	if err != nil || segments.FirstIndex() != existing.ManifestNextPage ||
		segments.FirstTarget() != existing.ManifestNextTarget ||
		uint64(segments.Count()) > uint64(math.MaxUint32-existing.ManifestNextPage) ||
		segments.TargetCount() > existing.PayloadCount-existing.ManifestNextTarget ||
		segments.EncodedBytes() > existing.PayloadBytes-existing.ManifestEncodedBytes {
		return transactionConflict(plan), nil
	}
	if err = segments.ValidateAuthorityWitnesses(); err != nil {
		plan.command.refusal = ErrAdmissionBound
		return plan, nil
	}
	descriptor, descriptorErr := transactionManifestDescriptorAt(snapshot, control.ID)
	if descriptorErr != nil {
		return transactionCommandPlan{}, descriptorErr
	}
	remainingPages := uint32(0)
	if existing.ManifestNextPage <= descriptor.SegmentCount {
		remainingPages = descriptor.SegmentCount - existing.ManifestNextPage
	}
	wantPages := uint32(distributedtxn.MaxManifestSegmentsPerCommand)
	if remainingPages < wantPages {
		wantPages = remainingPages
	}
	follows, followErr := transactionManifestSequenceFollowsRetained(
		snapshot, control.ID, existing.ManifestNextPage, segments,
	)
	if followErr != nil {
		return transactionCommandPlan{}, followErr
	}
	if descriptor.TargetCount != existing.PayloadCount ||
		descriptor.EncodedBytes != existing.PayloadBytes || wantPages == 0 ||
		uint32(segments.Count()) != wantPages || !follows {
		return transactionConflict(plan), nil
	}
	var target TransactionControlView
	if existing.PrepareResultCode != 0 {
		targetKey, _ := TransactionControlStorageKey(
			distributedtxn.ReplicatedRoleTarget, control.ID,
		)
		var found bool
		target, found, err = transactionControlAt(snapshot, targetKey)
		// A paged own target votes only at its last page, after the begin
		// recorded its staged page 0 as accepted.
		if err != nil || !found || !target.Paged && target.PrepareResultCode != existing.PrepareResultCode {
			return transactionCommandPlan{}, errors.Join(err, ErrTransactionStateCorrupt)
		}
	}
	resident := uint64(0)
	rows := int64(0)
	iterator := segments.Iterator()
	for iterator.Next() {
		segment := iterator.Segment()
		if existing.PrepareResultCode != 0 &&
			existing.CoordinatorTargetOrdinal >= segment.FirstTarget &&
			existing.CoordinatorTargetOrdinal <
				segment.FirstTarget+uint64(segment.TargetCount) {
			want := distributedtxn.TransactionTargetRef{
				Distribution: command.Distribution, Shard: command.Shard,
				RoutingVersion:       command.RoutingVersion,
				AllocationGeneration: command.AllocationGeneration,
				OwnershipEpoch:       command.OwnershipEpoch,
				AuthorityWitness:     m.transactionRouteAuthorityWitness(command),
				MutationDigest:       target.MutationDigest,
				State:                distributedtxn.TargetStaged,
			}
			present, matches, matchErr := distributedtxn.ManifestSegmentMatchesTarget(
				segment.Raw, existing.CoordinatorTargetOrdinal, want,
			)
			if matchErr != nil || !present {
				return transactionCommandPlan{}, errors.Join(matchErr, ErrTransactionStateCorrupt)
			}
			if !matches {
				plan.command.refusal = ErrAdmissionBound
				return plan, nil
			}
		}
		pageRecord, appendErr := AppendTransactionManifestPage(nil, control.ID, segment)
		if appendErr != nil {
			return transactionCommandPlan{}, appendErr
		}
		pageKey, _ := TransactionManifestPageStorageKey(control.ID, segment.Index)
		plan.rows = append(plan.rows, newTransactionPut(pageKey[:], pageRecord))
		pageBytes, _ := TransactionManifestPageResidentBytes(len(segment.Raw))
		resident += pageBytes
		rows++
		existing.ManifestChainDigest = advanceTransactionManifestChain(
			existing.ManifestChainDigest, segment.Index, segment.Digest,
		)
	}
	existing.Revision += uint64(segments.Count())
	existing.ResidentManifestBytes += resident
	existing.ManifestNextPage += uint32(segments.Count())
	existing.ManifestNextTarget += segments.TargetCount()
	existing.ManifestEncodedBytes += segments.EncodedBytes()
	stampTransactionWitness(&existing, control, commandDigest, applied, ResultApplied)
	encoded, err := AppendTransactionControl(nil, existing)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	plan.rows = append(plan.rows, newTransactionPut(controlKey[:], encoded))
	plan.delta.payloadRows = rows
	plan.delta.residentByte = int64(resident)
	plan.command.resultCode = ResultApplied
	return plan, nil
}

func (m *Machine) transactionRouteAuthorityWitness(
	command replication.CommandView,
) distributedtxn.AuthorityWitness {
	membership := command.ReplicaSetVersion
	if command.AuthorityClass == replication.CommandAuthorityMembershipStableData {
		membership = 0
	}
	digest := replication.RouteAuthorityDigest(replication.RouteAuthority{
		ClusterID: command.ClusterID, ClusterIncarnation: command.ClusterIncarnation,
		TopologyRecoveryEpoch: command.TopologyRecoveryEpoch,
		ShardIncarnation:      command.ShardIncarnation, GroupID: command.GroupID,
		AllocationGeneration:   command.AllocationGeneration,
		ReplicaSetVersion:      membership,
		ActivePolicyGeneration: command.ActivePolicyGeneration,
		ProtectionEpoch:        command.ProtectionEpoch, OwnershipEpoch: command.OwnershipEpoch,
		SchemaGeneration:       command.SchemaGeneration,
		RelationManifestDigest: replication.Digest(m.manifestDigest),
		RoutingVersion:         command.RoutingVersion, RouteGeneration: command.RouteGeneration,
	})
	if command.AuthorityClass == replication.CommandAuthorityMembershipStableData {
		digest = replication.MembershipStableRouteAuthorityDigest(digest)
	}
	var witness distributedtxn.AuthorityWitness
	copy(witness[:], digest[:len(witness)])
	return witness
}

func transactionManifestDescriptorAt(
	snapshot pointSnapshot,
	id distributedtxn.ID,
) (distributedtxn.ManifestDescriptor, error) {
	payloadKey, _ := TransactionCoordinatorPayloadStorageKey(id)
	raw, found, err := snapshot.appendRaw(nil, payloadKey[:])
	if err != nil || !found {
		return distributedtxn.ManifestDescriptor{}, errors.Join(err, ErrTransactionStateCorrupt)
	}
	payload, err := OpenTransactionCoordinatorPayload(raw)
	if err != nil || payload.ID != id ||
		payload.Kind != distributedtxn.ReplicatedPayloadManifestCoordinator {
		return distributedtxn.ManifestDescriptor{}, errors.Join(err, ErrTransactionStateCorrupt)
	}
	record, err := distributedtxn.OpenManifestCoordinator(payload.Payload)
	if err != nil || record.ID != id {
		return distributedtxn.ManifestDescriptor{}, errors.Join(err, ErrTransactionStateCorrupt)
	}
	return record.Manifest, nil
}

func transactionManifestSequenceFollowsRetained(
	snapshot pointSnapshot,
	id distributedtxn.ID,
	nextPage uint32,
	segments distributedtxn.ManifestSegmentSequence,
) (bool, error) {
	if nextPage == 0 {
		return false, ErrTransactionStateCorrupt
	}
	previousKey, _ := TransactionManifestPageStorageKey(id, nextPage-1)
	raw, found, err := snapshot.appendRaw(nil, previousKey[:])
	if err != nil || !found {
		return false, errors.Join(err, ErrTransactionStateCorrupt)
	}
	storedID, meta, previous, err := openTransactionManifestPageWitness(raw)
	if err != nil || storedID != id || meta.Index != nextPage-1 {
		return false, errors.Join(err, ErrTransactionStateCorrupt)
	}
	return distributedtxn.ManifestSegmentSequenceFollows(previous, segments) == nil, nil
}

func (m *Machine) planCoordinatorTransition(
	plan transactionCommandPlan,
	control distributedtxn.ReplicatedCommand,
	existing TransactionControl,
	applied uint64,
	commandDigest replication.Digest,
	controlKey [transactionControlStorageKeyBytes]byte,
	snapshot pointSnapshot,
) (transactionCommandPlan, error) {
	state := distributedtxn.CoordinatorState(existing.State)
	var next distributedtxn.CoordinatorState
	switch control.Operation {
	case distributedtxn.ReplicatedCommitCoordinator:
		next = distributedtxn.CoordinatorCommitted
	case distributedtxn.ReplicatedAbortCoordinator:
		next = distributedtxn.CoordinatorAborted
	case distributedtxn.ReplicatedRetireCoordinator:
		next = distributedtxn.CoordinatorRetired
	}
	if !state.CanTransitionTo(next) || state == next {
		return transactionConflict(plan), nil
	}
	if next == distributedtxn.CoordinatorCommitted &&
		(transactionRejectedVote(existing.PrepareResultCode) ||
			existing.PrepareResultCode == ResultWrongShard) {
		return transactionConflict(plan), nil
	}
	if next == distributedtxn.CoordinatorCommitted &&
		existing.PayloadKind == distributedtxn.ReplicatedPayloadManifestCoordinator {
		payloadKey, _ := TransactionCoordinatorPayloadStorageKey(control.ID)
		raw, found, err := snapshot.appendRaw(nil, payloadKey[:])
		if err != nil || !found {
			return transactionCommandPlan{}, errors.Join(err, ErrTransactionStateCorrupt)
		}
		payload, err := OpenTransactionCoordinatorPayload(raw)
		if err != nil || payload.ID != control.ID {
			return transactionCommandPlan{}, errors.Join(err, ErrTransactionStateCorrupt)
		}
		pageKey, _ := TransactionManifestPageStorageKey(control.ID, 0)
		pageRaw, pageFound, pageErr := snapshot.appendRaw(nil, pageKey[:])
		if pageErr != nil || !pageFound {
			return transactionCommandPlan{}, errors.Join(pageErr, ErrTransactionStateCorrupt)
		}
		pageID, pageMeta, nestedPage, pageErr := openTransactionManifestPageWitness(pageRaw)
		if pageErr != nil || pageID != control.ID || pageMeta.Index != 0 ||
			transactionManifestStartDigest(payload.Payload, nestedPage) != existing.MutationDigest {
			return transactionCommandPlan{}, errors.Join(pageErr, ErrTransactionStateCorrupt)
		}
		descriptor, err := distributedtxn.OpenManifestCoordinator(payload.Payload)
		if err != nil || existing.ManifestNextPage != descriptor.Manifest.SegmentCount ||
			existing.ManifestNextTarget != descriptor.Manifest.TargetCount ||
			existing.ManifestEncodedBytes != descriptor.Manifest.EncodedBytes ||
			finishTransactionManifestRoot(
				existing.ManifestChainDigest, existing.ManifestNextTarget,
				existing.ManifestEncodedBytes, existing.ManifestNextPage,
			) != descriptor.Manifest.Root {
			return transactionConflict(plan), nil
		}
	}
	if next == distributedtxn.CoordinatorCommitted {
		targetKey, _ := TransactionControlStorageKey(distributedtxn.ReplicatedRoleTarget, control.ID)
		target, found, err := transactionControlAt(snapshot, targetKey)
		if err != nil {
			return transactionCommandPlan{}, err
		}
		if found && target.Paged &&
			(distributedtxn.TargetState(target.State) != distributedtxn.TargetPrepared ||
				target.PrepareResultCode != ResultApplied) {
			// The begin accepted the own target's page 0; only its final page
			// votes, and a commit must follow that yes vote.
			return transactionConflict(plan), nil
		}
	}
	if next == distributedtxn.CoordinatorCommitted {
		commitTimestamp, err := coordinatorCommitTimestamp(snapshot, control)
		if err != nil {
			return transactionCommandPlan{}, err
		}
		if commitTimestamp.IsEmpty() {
			// No participant reported a prepare timestamp: refuse rather than
			// record a commit without one.
			return transactionConflict(plan), nil
		}
		existing.CommitTimestamp = commitTimestamp
	}
	existing.State = uint8(next)
	existing.Revision++
	if next == distributedtxn.CoordinatorCommitted || next == distributedtxn.CoordinatorAborted {
		existing.CoordinatorDecision = next
	}
	if next == distributedtxn.CoordinatorRetired {
		summary, err := distributedtxn.OpenReplicatedRetirementSummary(control.Payload)
		if err != nil {
			return transactionCommandPlan{}, errors.Join(err, ErrTransactionStateCorrupt)
		}
		committed := state == distributedtxn.CoordinatorCommitted
		if summary.AffectedRowsValid != committed ||
			!committed && summary.AffectedRows != 0 {
			return transactionConflict(plan), nil
		}
		existing.AffectedRows = summary.AffectedRows
		existing.AffectedRowsValid = summary.AffectedRowsValid
		payloadKey, _ := TransactionCoordinatorPayloadStorageKey(control.ID)
		plan.rows = append(
			plan.rows, newTransactionDelete(payloadKey[:]),
		)
		rows := int64(1)
		for page := uint32(0); page < existing.ManifestNextPage; page++ {
			pageKey, _ := TransactionManifestPageStorageKey(control.ID, page)
			plan.rows = append(
				plan.rows, newTransactionDelete(pageKey[:]),
			)
			rows++
		}
		removed := existing.ResidentPayloadBytes + existing.ResidentManifestBytes
		existing.ResidentPayloadBytes, existing.ResidentManifestBytes = 0, 0
		plan.delta.active = -1
		plan.delta.payloadRows = -rows
		plan.delta.residentByte = -int64(removed)
	}
	stampTransactionWitness(&existing, control, commandDigest, applied, ResultApplied)
	encoded, err := AppendTransactionControl(nil, existing)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	plan.rows = append(
		plan.rows, newTransactionPut(controlKey[:], encoded),
	)
	plan.command.resultCode = ResultApplied
	return plan, nil
}

// coordinatorCommitTimestamp is the commit timestamp a decision records: the
// one the command carries, raised to the prepare timestamp of the coordinator
// group's own participant. The runner's maximum covers every other
// participant; folding this one in here keeps the runner's input the same
// set whether it observed the coordinator's prepare or recovered after it.
func coordinatorCommitTimestamp(
	snapshot pointSnapshot,
	control distributedtxn.ReplicatedCommand,
) (hlc.Timestamp, error) {
	commitTimestamp := control.CommitTimestamp
	targetKey, err := TransactionControlStorageKey(distributedtxn.ReplicatedRoleTarget, control.ID)
	if err != nil {
		return hlc.Timestamp{}, err
	}
	var scopes [distributedtxn.MaxIntentScopes]distributedtxn.IntentScope
	var read [MaxTransactionControlRecordBytes]byte
	raw, found, err := snapshot.appendRaw(read[:0], targetKey[:])
	if err != nil || !found {
		return commitTimestamp, err
	}
	target, err := OpenTransactionControlInto(raw, scopes[:])
	if err != nil {
		return hlc.Timestamp{}, err
	}
	if commitTimestamp.Less(target.PrepareTimestamp) {
		commitTimestamp = target.PrepareTimestamp
	}
	return commitTimestamp, nil
}
