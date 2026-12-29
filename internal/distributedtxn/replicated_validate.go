package distributedtxn

import (
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func validateReplicatedMeta(
	role ReplicatedRole,
	operation ReplicatedOperation,
	payloadKind ReplicatedPayloadKind,
	id ID,
	expectedRevision uint64,
	controllerEpoch uint64,
	executionPinDigest Digest,
	page TargetPage,
	beginWall int64,
	commitTS hlc.Timestamp,
) (wantPayload ReplicatedPayloadKind, carriesTarget, abortFence bool, err error) {
	if id.IsZero() || controllerEpoch == 0 || executionPinDigest == (Digest{}) {
		return 0, false, false, ErrCorrupt
	}
	wantRole, wantPayload, creation, ok := replicatedOperationShape(operation)
	abortFence = operation == ReplicatedAbortReleaseTarget && expectedRevision == 0
	if abortFence {
		wantPayload, creation = ReplicatedPayloadTargetStage, true
	}
	creation, ok = replicatedPagedShape(operation, page, creation, ok, abortFence)
	if !ok || role != wantRole || payloadKind != wantPayload ||
		(creation && expectedRevision != 0) || (!creation && expectedRevision == 0) ||
		!replicatedBeginWallValid(operation, creation, beginWall) {
		return 0, false, false, ErrCorrupt
	}
	if replicatedCommandCarriesCommitTimestamp(operation) {
		if !validCommitTimestamp(operation, commitTS) {
			return 0, false, false, ErrCorrupt
		}
	} else if commitTS != (hlc.Timestamp{}) {
		return 0, false, false, ErrCorrupt
	}
	return wantPayload, replicatedCommandCarriesTarget(operation, expectedRevision), abortFence, nil
}

func (command *ReplicatedCommand) validatedSize() (int, error) {
	if replicatedPageIndexPayload(command.Operation, command.Page) && len(command.Payload) != 0 {
		return 0, ErrCorrupt
	}
	wantPayload, carriesTarget, abortFence, err := validateReplicatedMeta(
		command.Role, command.Operation, command.PayloadKind,
		command.ID, command.ExpectedRevision, command.ControllerEpoch,
		command.ExecutionPinDigest, command.Page, command.BeginWall,
		command.CommitTimestamp,
	)
	if err != nil {
		return 0, err
	}
	if !carriesTarget && !command.Target.isZero() {
		return 0, ErrCorrupt
	}
	if carriesTarget {
		if command.Target.CoordinatorGroup.IsZero() ||
			command.Target.CoordinatorShardIncarnation.IsZero() ||
			command.Target.CoordinatorAllocation == 0 ||
			command.Target.MutationDigest == (Digest{}) ||
			!ValidateIntentScopes(command.Target.IntentScopes, command.Target.BucketBits) {
			return 0, ErrCorrupt
		}
		if abortFence && (command.Target.BucketBits != 0 ||
			len(command.Target.IntentScopes) != 0) {
			return 0, ErrCorrupt
		}
	}
	if err := validateReplicatedPayload(
		command.Operation, wantPayload, command.ID, command.Payload,
		command.Target.TargetOrdinal, command.Target.MutationDigest,
	); err != nil {
		return 0, err
	}
	total := command.encodedSize()
	if total > MaxReplicatedCommandBytes || !command.shapeWithinBound() {
		return 0, ErrTooLarge
	}
	return total, nil
}

func validateReplicatedPayload(
	operation ReplicatedOperation,
	kind ReplicatedPayloadKind,
	id ID,
	payload []byte,
	targetOrdinal uint32,
	mutationDigest Digest,
) error {
	switch kind {
	case ReplicatedPayloadNone:
		if len(payload) != 0 {
			return ErrCorrupt
		}
	case ReplicatedPayloadCoordinator:
		if err := validateReplicatedCoordinatorPayload(
			operation, id, payload, targetOrdinal, mutationDigest,
		); err != nil {
			return err
		}
		return ValidateReplicatedCoordinatorAuthorityWitnesses(payload)
	case ReplicatedPayloadManifestCoordinator:
		_, record, segments, err := openReplicatedManifestStartRecord(payload)
		if err != nil || record.ID != id || record.State != CoordinatorStaging || record.Revision != 1 {
			return ErrCorrupt
		}
		want := int(record.Manifest.SegmentCount)
		if want > MaxManifestSegmentsPerCommand {
			want = MaxManifestSegmentsPerCommand
		}
		if operation != ReplicatedBeginPrepareManifestCoordinator || segments.Count() != want {
			return ErrCorrupt
		}
		ordinal := uint64(targetOrdinal)
		if ordinal >= record.Manifest.TargetCount {
			return ErrCorrupt
		}
		iterator := segments.Iterator()
		for iterator.nextRaw() {
			page := iterator.Segment()
			if ordinal < page.FirstTarget ||
				ordinal >= page.FirstTarget+uint64(page.TargetCount) {
				continue
			}
			if !manifestSegmentMatchesDigestOnly(page.Raw, ordinal, mutationDigest) {
				return ErrCorrupt
			}
			break
		}
		if err = segments.ValidateAuthorityWitnesses(); err != nil {
			return err
		}
	case ReplicatedPayloadManifestSegments:
		segments, err := OpenManifestSegmentSequence(payload)
		if err != nil {
			return err
		}
		if operation != ReplicatedAppendManifestSegments || segments.FirstIndex() == 0 ||
			segments.FirstTarget() == 0 {
			return ErrCorrupt
		}
		if err = segments.ValidateAuthorityWitnesses(); err != nil {
			return err
		}
	case ReplicatedPayloadTargetStage:
		// Only a single-target apply carries a payload: its range checks.
		if len(payload) != 0 {
			if operation != ReplicatedApplySingleTarget {
				return ErrCorrupt
			}
			if _, err := OpenRangeChecks(payload); err != nil {
				return err
			}
		}
	case ReplicatedPayloadRetirement:
		if operation != ReplicatedRetireCoordinator {
			return ErrCorrupt
		}
		if _, err := OpenReplicatedRetirementSummary(payload); err != nil {
			return err
		}
	case ReplicatedPayloadInteractiveCoordinator:
		if operation != ReplicatedBeginInteractiveCoordinator {
			return ErrCorrupt
		}
		record, err := OpenInteractiveCoordinator(payload)
		if err != nil {
			return err
		}
		if record.ID() != id || record.ExpiryWall() != 0 {
			return ErrCorrupt
		}
	default:
		return ErrCorrupt
	}
	return nil
}

func validateReplicatedCoordinatorPayload(
	operation ReplicatedOperation,
	id ID,
	payload []byte,
	targetOrdinal uint32,
	mutationDigest Digest,
) error {
	if len(payload) > MaxCoordinatorRecordBytes {
		return ErrTooLarge
	}
	var targetScratch [MaxInlineTargets]TransactionTargetRef
	record, err := openInlineCoordinatorCanonical(payload, targetScratch[:])
	if err != nil || record.ID != id ||
		record.State != CoordinatorStaging || record.Revision != 1 ||
		operation != ReplicatedBeginPrepareCoordinator {
		return ErrCorrupt
	}
	ordinal := uint64(targetOrdinal)
	if ordinal >= uint64(len(record.Targets)) ||
		record.Targets[ordinal].MutationDigest != mutationDigest {
		return ErrCorrupt
	}
	return nil
}

func (command *ReplicatedCommand) shapeWithinBound() bool {
	scopeBytes := len(command.Target.IntentScopes) * 8
	switch command.Operation {
	case ReplicatedBeginPrepareManifestCoordinator:
		return len(command.Payload) <= ReplicatedManifestCoordinatorRecordBytes+
			MaxManifestSegmentSequenceBytes && scopeBytes <= MaxIntentScopes*8
	case ReplicatedAppendManifestSegments:
		return scopeBytes == 0 && len(command.Payload) <= MaxManifestSegmentSequenceBytes
	case ReplicatedBeginInteractiveCoordinator:
		return scopeBytes == 0 && len(command.Payload) <= MaxInteractiveCoordinatorRecordBytes
	case ReplicatedApplySingleTarget:
		return scopeBytes <= MaxIntentScopes*8 && len(command.Payload) <= MaxRangeCheckPayloadBytes
	case ReplicatedBeginPrepareCoordinator, ReplicatedStagePrepareTarget,
		ReplicatedStagePrepareTargetPage:
		return scopeBytes <= MaxIntentScopes*8
	default:
		return scopeBytes == 0
	}
}

func validateIntentScopeBytes(raw []byte, bucketBits uint8, count int) bool {
	if count == 0 {
		return bucketBits == 0 && len(raw) == 0
	}
	if count > MaxIntentScopes || bucketBits < 8 || bucketBits > 24 || len(raw) != count*8 {
		return false
	}
	limit := uint32(1) << bucketBits
	var priorEnd uint32
	for i := 0; i < count; i++ {
		start := binary.LittleEndian.Uint32(raw[i*8 : i*8+4])
		end := binary.LittleEndian.Uint32(raw[i*8+4 : i*8+8])
		if start >= end || end > limit || (i != 0 && priorEnd >= start) {
			return false
		}
		priorEnd = end
	}
	return true
}

func allZero(raw []byte) bool {
	var combined byte
	for i := range raw {
		combined |= raw[i]
	}
	return combined == 0
}

// replicatedBeginWallValid allows a begin wall only on a command that can
// create a control (a creation or a direct apply) and on an interactive
// record heartbeat, which may raise the record's begin. Every other command
// carries zero. The value is never negative.
//
// An abort-side transition (a coordinator abort, retirement or manifest
// segment append, or a target abort release) may carry the begin of a
// transaction whose creation the group refused at its reclaim floor. Its
// control can then never exist, so the group settles the transition as
// applied without writing anything (see replicatedstate).
func replicatedBeginWallValid(operation ReplicatedOperation, creation bool, beginWall int64) bool {
	if creation || operation == ReplicatedApplySingleTarget ||
		operation == ReplicatedHeartbeatInteractiveCoordinator ||
		ReplicatedOperationSettlesBelowFloor(operation) {
		return beginWall >= 0
	}
	return beginWall == 0
}

// ReplicatedOperationSettlesBelowFloor reports the abort-side transitions
// that settle as applied, writing nothing, on an absent control whose
// carried begin is below the group's reclaim floor: no creation of that
// control can ever apply, so the transaction holds nothing there and cannot
// commit through it.
func ReplicatedOperationSettlesBelowFloor(operation ReplicatedOperation) bool {
	switch operation {
	case ReplicatedAbortCoordinator, ReplicatedRetireCoordinator,
		ReplicatedAppendManifestSegments, ReplicatedAbortReleaseTarget:
		return true
	}
	return false
}

func replicatedOperationShape(operation ReplicatedOperation) (
	ReplicatedRole,
	ReplicatedPayloadKind,
	bool,
	bool,
) {
	switch operation {
	case ReplicatedCommitCoordinator, ReplicatedAbortCoordinator:
		return ReplicatedRoleCoordinator, ReplicatedPayloadNone, false, true
	case ReplicatedRetireCoordinator:
		return ReplicatedRoleCoordinator, ReplicatedPayloadRetirement, false, true
	case ReplicatedBeginPrepareCoordinator:
		return ReplicatedRoleCoordinator, ReplicatedPayloadCoordinator, true, true
	case ReplicatedBeginPrepareManifestCoordinator:
		return ReplicatedRoleCoordinator, ReplicatedPayloadManifestCoordinator, true, true
	case ReplicatedAppendManifestSegments:
		return ReplicatedRoleCoordinator, ReplicatedPayloadManifestSegments, false, true
	case ReplicatedBeginInteractiveCoordinator:
		return ReplicatedRoleCoordinator, ReplicatedPayloadInteractiveCoordinator, true, true
	case ReplicatedHeartbeatInteractiveCoordinator, ReplicatedPushAbortCoordinator:
		return ReplicatedRoleCoordinator, ReplicatedPayloadNone, false, true
	case ReplicatedStagePrepareTarget:
		return ReplicatedRoleTarget, ReplicatedPayloadTargetStage, true, true
	case ReplicatedApplySingleTarget:
		// Direct apply uses ExpectedRevision as the issuer-lane sequence. The
		// participant keeps one advancing terminal witness per lane instead of
		// retaining one transaction record per request.
		return ReplicatedRoleTarget, ReplicatedPayloadTargetStage, false, true
	case ReplicatedApplyReleaseTarget, ReplicatedAbortReleaseTarget:
		return ReplicatedRoleTarget, ReplicatedPayloadNone, false, true
	case ReplicatedStagePrepareTargetPage:
		// Page zero creates the control; replicatedPagedShape refines this.
		return ReplicatedRoleTarget, ReplicatedPayloadTargetStage, true, true
	case ReplicatedApplyReleaseTargetPage, ReplicatedAbortReleaseTargetPage:
		return ReplicatedRoleTarget, ReplicatedPayloadNone, false, true
	default:
		return ReplicatedRoleInvalid, ReplicatedPayloadNone, false, false
	}
}

// replicatedPagedShape validates a command's page placement and returns
// whether it creates its control. An unpaged command keeps a zero page and a
// page operation is always paged. A paged target stages pages 0..n-2 with
// ReplicatedStagePrepareTargetPage (page 0 creates the control, or rides in
// the coordinator begin) and votes with ReplicatedStagePrepareTarget at page
// n-1 >= 1. Release pages use the page operations and the last page the
// ordinary release. An abort's last page is the last staged page, which may
// be page 0.
func replicatedPagedShape(
	operation ReplicatedOperation,
	page TargetPage,
	creation, ok, abortFence bool,
) (bool, bool) {
	if !ok {
		return creation, false
	}
	pageOperation := operation == ReplicatedStagePrepareTargetPage ||
		operation == ReplicatedApplyReleaseTargetPage ||
		operation == ReplicatedAbortReleaseTargetPage
	if !page.Paged {
		return creation, page.Index == 0 && !pageOperation
	}
	if abortFence || page.Index == ^uint64(0) {
		return creation, false
	}
	switch operation {
	case ReplicatedBeginPrepareCoordinator, ReplicatedBeginPrepareManifestCoordinator:
		return true, page.Index == 0
	case ReplicatedStagePrepareTargetPage:
		return page.Index == 0, true
	case ReplicatedStagePrepareTarget, ReplicatedApplyReleaseTarget:
		return false, page.Index != 0
	case ReplicatedApplyReleaseTargetPage, ReplicatedAbortReleaseTargetPage,
		ReplicatedAbortReleaseTarget:
		return false, true
	default:
		return creation, false
	}
}

func replicatedCommandCarriesTarget(
	operation ReplicatedOperation,
	expectedRevision uint64,
) bool {
	switch operation {
	case ReplicatedBeginPrepareCoordinator,
		ReplicatedBeginPrepareManifestCoordinator, ReplicatedStagePrepareTarget,
		ReplicatedStagePrepareTargetPage, ReplicatedApplySingleTarget:
		return true
	case ReplicatedAbortReleaseTarget:
		return expectedRevision == 0
	default:
		return false
	}
}

// ReplicatedCommitTimestampFloor returns the commit timestamp an admitted
// control body carries, or an empty timestamp. It reads fixed offsets only
// and validates nothing: a leader calls it on a command it already admitted,
// to absorb the timestamp into its entry clock before stamping the entry.
func ReplicatedCommitTimestampFloor(control []byte) hlc.Timestamp {
	if len(control) < replicatedCommandHeaderBytes ||
		!replicatedCommandCarriesCommitTimestamp(ReplicatedOperation(control[6])) {
		return hlc.Timestamp{}
	}
	return hlc.Timestamp{
		WallTime: int64(binary.LittleEndian.Uint64(control[48:56])),
		Logical:  int32(binary.LittleEndian.Uint32(control[56:60])),
	}
}

// replicatedCommandCarriesCommitTimestamp reports the operations whose header
// carries the transaction commit timestamp.
func replicatedCommandCarriesCommitTimestamp(operation ReplicatedOperation) bool {
	return operation == ReplicatedCommitCoordinator || operation == ReplicatedApplyReleaseTarget ||
		operation == ReplicatedApplyReleaseTargetPage
}

// validCommitTimestamp bounds a carried commit timestamp. A decision may
// carry an empty one only when the coordinator group is the sole participant:
// the group raises it to its own prepare timestamp when it records the
// decision. An apply-release without one comes from the interactive
// participant store, which has no cross-group decision timestamp yet.
func validCommitTimestamp(_ ReplicatedOperation, ts hlc.Timestamp) bool {
	return ts.WallTime >= 0 && ts.Logical >= 0
}

func (stage TransactionTargetStage) isZero() bool {
	return stage.CoordinatorGroup.IsZero() && stage.CoordinatorShardIncarnation.IsZero() &&
		stage.CoordinatorAllocation == 0 && stage.BucketBits == 0 &&
		len(stage.IntentScopes) == 0 && stage.MutationDigest == (Digest{}) &&
		stage.TargetOrdinal == 0
}

func canonicalCoordinatorBytes(raw []byte) bool {
	if len(raw) < coordinatorHeaderBytes+4 {
		return false
	}
	count := int(binary.LittleEndian.Uint16(raw[6:8]))
	cursor, end := coordinatorHeaderBytes, len(raw)-4
	for i := 0; i < count; i++ {
		if end-cursor < coordinatorEntryBytes || raw[cursor+3] != 0 {
			return false
		}
		cursor += coordinatorEntryBytes + int(raw[cursor]) + int(raw[cursor+1])
		if cursor > end {
			return false
		}
	}
	return cursor == end
}
