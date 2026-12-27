package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"hash/crc32"
	"math"
	"unicode/utf8"
)

func transactionTimestampValid(ts hlc.Timestamp) bool {
	return ts.WallTime >= 0 && ts.Logical >= 0
}

// transactionControlTimestampsValid binds the timestamps to the role and
// state that own them: a coordinator holds a commit timestamp exactly when it
// decided commit; a target holds a prepare timestamp only after a yes vote,
// and a commit timestamp only once released by a commit at or above it.
func transactionControlTimestampsValid(control TransactionControl) bool {
	if !transactionTimestampValid(control.PrepareTimestamp) ||
		!transactionTimestampValid(control.CommitTimestamp) {
		return false
	}
	if control.Role == distributedtxn.ReplicatedRoleCoordinator {
		return control.PrepareTimestamp.IsEmpty() &&
			(control.CoordinatorDecision == distributedtxn.CoordinatorCommitted) ==
				!control.CommitTimestamp.IsEmpty()
	}
	if !control.PrepareTimestamp.IsEmpty() && control.PrepareResultCode != ResultApplied {
		return false
	}
	return control.CommitTimestamp.IsEmpty() ||
		!control.PrepareTimestamp.IsEmpty() &&
			!control.CommitTimestamp.Less(control.PrepareTimestamp) &&
			(distributedtxn.TargetState(control.State) == distributedtxn.TargetReleased &&
				control.AffectedRowsValid ||
				control.Paged && distributedtxn.TargetState(control.State) == distributedtxn.TargetReleasing &&
					control.LastOperation == distributedtxn.ReplicatedApplyReleaseTargetPage)
}

func transactionControlValid(control TransactionControl) bool {
	if !transactionControlTimestampsValid(control) {
		return false
	}
	cancellation := transactionCancellationWitnessValid(control)
	if control.BeginWall < 0 || control.ID.IsZero() || !transactionRoleValid(control.Role) || control.Revision == 0 ||
		control.ControllerEpoch == 0 || control.ExecutionPinDigest == (distributedtxn.Digest{}) ||
		control.Role == distributedtxn.ReplicatedRoleCoordinator && control.BucketBits != 0 ||
		control.PayloadDigest == (distributedtxn.Digest{}) ||
		(!cancellation && (control.PayloadBytes == 0 || control.PayloadCount == 0)) ||
		control.CoordinatorGroup == (replication.ID128{}) ||
		control.CoordinatorShardIncarnation == (replication.ID128{}) ||
		control.CoordinatorAllocation == 0 || control.MutationDigest == (distributedtxn.Digest{}) ||
		control.LastCommandDigest == (replication.Digest{}) || control.LastResultCode == 0 ||
		control.LastAppliedIndex == 0 || !transactionOperationRole(control.LastOperation, control.Role) ||
		(!transactionStateOperationCompatible(control.Role, control.State, control.LastOperation) &&
			!transactionFailedFusedPrepareWitness(control)) {
		return false
	}
	if control.Paged {
		// A paged control's creation is its page-0 stage. Its later stage
		// pages and its vote reuse stage operations at a nonzero revision.
		if control.LastExpectedRevision == 0 &&
			control.LastOperation != distributedtxn.ReplicatedStagePrepareTargetPage {
			return false
		}
	} else {
		creation := control.LastOperation == distributedtxn.ReplicatedBeginPrepareCoordinator ||
			control.LastOperation == distributedtxn.ReplicatedBeginPrepareManifestCoordinator ||
			control.LastOperation == distributedtxn.ReplicatedBeginInteractiveCoordinator ||
			control.LastOperation == distributedtxn.ReplicatedStagePrepareTarget ||
			control.CancellationWitness
		if creation != (control.LastExpectedRevision == 0) {
			return false
		}
	}
	wantControl, err := transactionControlRecordResidentBytes(control)
	if err != nil || control.ResidentControlBytes != wantControl ||
		!transactionResidentCountersValid(control) {
		return false
	}
	if control.Paged {
		return transactionPagedTargetValid(control)
	}
	if control.Role == distributedtxn.ReplicatedRoleCoordinator {
		if control.CancellationWitness {
			return false
		}
		if control.PayloadBytes > distributedtxn.MaxManifestBytes ||
			control.PayloadCount > distributedtxn.MaxManifestBytes {
			return false
		}
		active := distributedtxn.CoordinatorState(control.State) != distributedtxn.CoordinatorRetired
		if active != (control.ResidentPayloadBytes != 0) ||
			control.ResidentMutationBytes != 0 || control.ResidentIntentBytes != 0 {
			return false
		}
		if control.PayloadKind == distributedtxn.ReplicatedPayloadCoordinator &&
			(control.ResidentManifestBytes != 0 ||
				control.PayloadBytes > distributedtxn.MaxCoordinatorRecordBytes ||
				control.PayloadCount > distributedtxn.MaxInlineTargets ||
				!transactionManifestProgressZero(control)) {
			return false
		}
		if control.PayloadKind == distributedtxn.ReplicatedPayloadManifestCoordinator &&
			(active != (control.ResidentManifestBytes != 0) ||
				!transactionManifestProgressValid(control)) {
			return false
		}
		// An interactive coordinator stages no target of its own: it has
		// no vote but the begin's, no target ordinal, and no manifest.
		if control.PayloadKind == distributedtxn.ReplicatedPayloadInteractiveCoordinator &&
			(control.ResidentManifestBytes != 0 ||
				control.PayloadBytes > distributedtxn.MaxInteractiveCoordinatorRecordBytes ||
				control.PrepareResultCode != ResultApplied ||
				control.CoordinatorTargetOrdinal != 0 ||
				!transactionManifestProgressZero(control)) {
			return false
		}
		if control.PrepareResultCode != ResultApplied &&
			!transactionRejectedVote(control.PrepareResultCode) &&
			control.PrepareResultCode != ResultWrongShard {
			return false
		}
		if control.CoordinatorTargetOrdinal >= control.PayloadCount {
			return false
		}
		return (control.PayloadKind == distributedtxn.ReplicatedPayloadCoordinator ||
			control.PayloadKind == distributedtxn.ReplicatedPayloadManifestCoordinator ||
			control.PayloadKind == distributedtxn.ReplicatedPayloadInteractiveCoordinator) &&
			control.PayloadRelationCount == 0 && control.BucketBits == 0 && len(control.IntentScopes) == 0 &&
			transactionCoordinatorAffectedRowsValid(control) &&
			transactionCoordinatorDecisionValid(control) &&
			control.State >= uint8(distributedtxn.CoordinatorStaging) &&
			control.State <= uint8(distributedtxn.CoordinatorRetired)
	}
	if control.CancellationWitness {
		return cancellation
	}
	if control.TargetOrdinal != 0 {
		return false
	}
	if control.PayloadKind != distributedtxn.ReplicatedPayloadTargetStage ||
		control.PayloadBytes > replication.MaxCommandBytes ||
		control.PayloadCount > replication.MaxMutations ||
		control.PayloadRelationCount == 0 ||
		control.PayloadRelationCount > replication.MaxRelationsPerBundle ||
		uint64(control.PayloadRelationCount) > control.PayloadCount ||
		!distributedtxn.ValidateIntentScopes(control.IntentScopes, control.BucketBits) ||
		control.State != uint8(distributedtxn.TargetPrepared) &&
			control.State != uint8(distributedtxn.TargetReleased) || control.AffectedRows < 0 ||
		control.ResidentPayloadBytes != 0 || control.ResidentManifestBytes != 0 ||
		!transactionManifestProgressZero(control) ||
		control.CoordinatorDecision != distributedtxn.CoordinatorInvalid ||
		control.CoordinatorTargetOrdinal != 0 ||
		control.PrepareResultCode == 0 ||
		control.PrepareCommandDigest == (replication.Digest{}) ||
		(control.PrepareResultCode != ResultApplied &&
			!transactionRejectedVote(control.PrepareResultCode) &&
			control.PrepareResultCode != ResultWrongShard &&
			!transactionDirectIntentBusyResult(control)) {
		return false
	}
	active := distributedtxn.TargetState(control.State) != distributedtxn.TargetReleased
	if active != (control.ResidentMutationBytes != 0) || active != (control.ResidentIntentBytes != 0) {
		return false
	}
	// A replicated target control is only ever prepared or released: the
	// fused operations stage and prepare in one entry and finish with the
	// release.
	if distributedtxn.TargetState(control.State) == distributedtxn.TargetReleased {
		return !control.AffectedRowsValid && control.AffectedRows == 0 || control.AffectedRowsValid
	}
	return !control.AffectedRowsValid && control.AffectedRows == 0
}

// transactionPagedTargetValid checks a paged target control. Its progress is
// PagesStaged and PagesReleased; the rows of pages [PagesReleased,
// PagesStaged) remain. A refused page leaves the control staged with the
// vote recorded until abort pages remove the earlier pages.
func transactionPagedTargetValid(control TransactionControl) bool {
	if control.Role != distributedtxn.ReplicatedRoleTarget || control.CancellationWitness ||
		control.TargetOrdinal != 0 ||
		control.PayloadKind != distributedtxn.ReplicatedPayloadTargetStage ||
		control.PayloadRelationCount != 0 ||
		!distributedtxn.ValidateIntentScopes(control.IntentScopes, control.BucketBits) ||
		control.ResidentPayloadBytes != 0 || control.ResidentManifestBytes != 0 ||
		control.ManifestEncodedBytes != 0 ||
		control.CoordinatorDecision != distributedtxn.CoordinatorInvalid ||
		control.CoordinatorTargetOrdinal != 0 || control.AffectedRows < 0 ||
		control.PagesReleased > control.PagesStaged ||
		control.PrepareResultCode != 0 && control.PrepareResultCode != ResultApplied &&
			!transactionRejectedVote(control.PrepareResultCode) &&
			control.PrepareResultCode != ResultWrongShard {
		return false
	}
	state := distributedtxn.TargetState(control.State)
	active := state != distributedtxn.TargetReleased
	if active != (control.ResidentMutationBytes != 0) || active != (control.ResidentIntentBytes != 0) ||
		active != (control.PagesStaged > control.PagesReleased) ||
		active && (control.PayloadCount == 0 || control.PayloadBytes == 0) {
		return false
	}
	noRows := !control.AffectedRowsValid && control.AffectedRows == 0
	voted := control.PrepareResultCode != 0
	if voted != (control.PrepareCommandDigest != (replication.Digest{})) {
		return false
	}
	switch state {
	case distributedtxn.TargetStaged:
		if control.PagesReleased != 0 || !noRows || !control.PrepareTimestamp.IsEmpty() ||
			control.PrepareResultCode == ResultApplied {
			return false
		}
		if !voted {
			return control.PageChain != (distributedtxn.Digest{}) &&
				control.LastOperation == distributedtxn.ReplicatedStagePrepareTargetPage
		}
		return control.LastOperation == distributedtxn.ReplicatedStagePrepareTargetPage ||
			control.LastOperation == distributedtxn.ReplicatedStagePrepareTarget
	case distributedtxn.TargetPrepared:
		return control.PrepareResultCode == ResultApplied && control.PagesStaged >= 2 &&
			control.PagesReleased == 0 && !control.PrepareTimestamp.IsEmpty() &&
			control.CommitTimestamp.IsEmpty() && noRows &&
			control.LastOperation == distributedtxn.ReplicatedStagePrepareTarget
	case distributedtxn.TargetReleasing:
		if control.PagesReleased == 0 || control.AffectedRowsValid {
			return false
		}
		if control.LastOperation == distributedtxn.ReplicatedApplyReleaseTargetPage {
			return control.PrepareResultCode == ResultApplied && control.PagesStaged >= 2
		}
		return control.LastOperation == distributedtxn.ReplicatedAbortReleaseTargetPage &&
			control.CommitTimestamp.IsEmpty() && control.AffectedRows == 0
	case distributedtxn.TargetReleased:
		switch control.LastOperation {
		case distributedtxn.ReplicatedApplyReleaseTarget:
			return control.PrepareResultCode == ResultApplied &&
				control.PagesStaged >= 2 && control.PagesReleased == control.PagesStaged &&
				control.AffectedRowsValid
		case distributedtxn.ReplicatedAbortReleaseTarget:
			return control.PagesReleased == control.PagesStaged && noRows &&
				control.CommitTimestamp.IsEmpty()
		case distributedtxn.ReplicatedStagePrepareTargetPage:
			// Page 0 refused: nothing became durable but the vote witness.
			return control.PagesStaged == 0 && control.LastExpectedRevision == 0 &&
				voted && control.PrepareResultCode != ResultApplied && noRows &&
				control.PrepareTimestamp.IsEmpty() && control.CommitTimestamp.IsEmpty()
		}
		return false
	default:
		return false
	}
}

func transactionDirectIntentBusyResult(control TransactionControl) bool {
	return control.PrepareResultCode == ResultIntentBusy &&
		control.Role == distributedtxn.ReplicatedRoleTarget &&
		!control.CancellationWitness &&
		distributedtxn.TargetState(control.State) == distributedtxn.TargetReleased &&
		control.LastOperation == distributedtxn.ReplicatedApplySingleTarget &&
		control.PrepareResultCode == control.LastResultCode &&
		control.LastExpectedRevision == control.Revision
}

func transactionCoordinatorAffectedRowsValid(control TransactionControl) bool {
	if distributedtxn.CoordinatorState(control.State) != distributedtxn.CoordinatorRetired {
		return !control.AffectedRowsValid && control.AffectedRows == 0
	}
	if control.CoordinatorDecision == distributedtxn.CoordinatorCommitted {
		return control.AffectedRowsValid && control.AffectedRows >= 0
	}
	return control.CoordinatorDecision == distributedtxn.CoordinatorAborted &&
		!control.AffectedRowsValid && control.AffectedRows == 0
}

func transactionCancellationWitnessValid(control TransactionControl) bool {
	return control.CancellationWitness &&
		control.Role == distributedtxn.ReplicatedRoleTarget &&
		distributedtxn.TargetState(control.State) == distributedtxn.TargetReleased &&
		control.Revision == 1 &&
		control.PayloadKind == distributedtxn.ReplicatedPayloadTargetStage &&
		control.PayloadDigest == control.MutationDigest && control.PayloadBytes == 0 &&
		control.PayloadCount == 0 && control.PayloadRelationCount == 0 &&
		control.BucketBits == 0 && len(control.IntentScopes) == 0 &&
		!control.AffectedRowsValid && control.AffectedRows == 0 &&
		control.PrepareResultCode == 0 && control.PrepareCommandDigest == (replication.Digest{}) &&
		control.CoordinatorDecision == distributedtxn.CoordinatorInvalid &&
		control.CoordinatorTargetOrdinal == 0 &&
		control.ResidentPayloadBytes == 0 && control.ResidentManifestBytes == 0 &&
		control.ResidentMutationBytes == 0 && control.ResidentIntentBytes == 0 &&
		transactionManifestProgressZero(control) &&
		control.LastOperation == distributedtxn.ReplicatedAbortReleaseTarget &&
		control.LastExpectedRevision == 0 && control.LastResultCode == ResultApplied
}

func transactionFailedFusedPrepareWitness(control TransactionControl) bool {
	return control.Role == distributedtxn.ReplicatedRoleTarget &&
		distributedtxn.TargetState(control.State) == distributedtxn.TargetReleased &&
		(control.LastOperation == distributedtxn.ReplicatedStagePrepareTarget ||
			control.Paged && control.LastOperation == distributedtxn.ReplicatedStagePrepareTargetPage) &&
		control.LastExpectedRevision == 0 &&
		(transactionRejectedVote(control.LastResultCode) ||
			control.LastResultCode == ResultWrongShard) &&
		control.PrepareResultCode == control.LastResultCode &&
		!control.AffectedRowsValid && control.AffectedRows == 0 &&
		control.ResidentMutationBytes == 0 && control.ResidentIntentBytes == 0
}

func transactionCoordinatorDecisionValid(control TransactionControl) bool {
	switch distributedtxn.CoordinatorState(control.State) {
	case distributedtxn.CoordinatorStaging:
		return control.CoordinatorDecision == distributedtxn.CoordinatorInvalid
	case distributedtxn.CoordinatorCommitted:
		return control.CoordinatorDecision == distributedtxn.CoordinatorCommitted
	case distributedtxn.CoordinatorAborted:
		return control.CoordinatorDecision == distributedtxn.CoordinatorAborted
	case distributedtxn.CoordinatorRetired:
		return control.CoordinatorDecision == distributedtxn.CoordinatorCommitted ||
			control.CoordinatorDecision == distributedtxn.CoordinatorAborted
	default:
		return false
	}
}

func transactionManifestProgressZero(control TransactionControl) bool {
	return control.ManifestNextPage == 0 && control.ManifestNextTarget == 0 &&
		control.ManifestEncodedBytes == 0 &&
		control.ManifestChainDigest == (distributedtxn.Digest{})
}

func transactionManifestProgressValid(control TransactionControl) bool {
	zero := transactionManifestProgressZero(control)
	if control.ManifestNextPage == 0 || control.ManifestNextTarget == 0 ||
		control.ManifestEncodedBytes == 0 ||
		control.ManifestChainDigest == (distributedtxn.Digest{}) {
		return zero
	}
	return uint64(control.ManifestNextPage) <= control.PayloadCount &&
		control.ManifestNextTarget <= control.PayloadCount &&
		control.ManifestEncodedBytes <= control.PayloadBytes
}

// advanceTransactionManifestChain and finishTransactionManifestRoot mirror
// the canonical distributedtxn manifest construction. Keeping the O(1)
// transition here lets apply validate a final VTCM descriptor without opening
// any previously retained page row.
func advanceTransactionManifestChain(
	chain distributedtxn.Digest,
	index uint32,
	page distributedtxn.Digest,
) distributedtxn.Digest {
	var encoded [8 + 32 + 4 + 32]byte
	copy(encoded[0:8], transactionManifestChainDomain[:])
	copy(encoded[8:40], chain[:])
	binary.LittleEndian.PutUint32(encoded[40:44], index)
	copy(encoded[44:76], page[:])
	return sha256.Sum256(encoded[:])
}

func finishTransactionManifestRoot(
	chain distributedtxn.Digest,
	targetCount uint64,
	encodedBytes uint64,
	segmentCount uint32,
) distributedtxn.Digest {
	var encoded [8 + 32 + 8 + 8 + 4]byte
	copy(encoded[0:8], transactionManifestRootDomain[:])
	copy(encoded[8:40], chain[:])
	binary.LittleEndian.PutUint64(encoded[40:48], targetCount)
	binary.LittleEndian.PutUint64(encoded[48:56], encodedBytes)
	binary.LittleEndian.PutUint32(encoded[56:60], segmentCount)
	return sha256.Sum256(encoded[:])
}

func transactionResidentCountersValid(control TransactionControl) bool {
	ceiling := uint64(MaxTransactionResidentBytes)
	if control.Paged {
		// A paged target has no byte ceiling; its counters must only not
		// overflow their uint64 sum.
		ceiling = math.MaxUint64
	}
	total := control.ResidentControlBytes
	for _, value := range [...]uint64{
		control.ResidentPayloadBytes, control.ResidentManifestBytes,
		control.ResidentMutationBytes, control.ResidentIntentBytes,
	} {
		if total > ceiling || value > ceiling-total {
			return false
		}
		total += value
	}
	terminal := control.Role == distributedtxn.ReplicatedRoleCoordinator &&
		distributedtxn.CoordinatorState(control.State) == distributedtxn.CoordinatorRetired ||
		control.Role == distributedtxn.ReplicatedRoleTarget &&
			distributedtxn.TargetState(control.State) == distributedtxn.TargetReleased
	return !terminal || control.ResidentPayloadBytes == 0 &&
		control.ResidentManifestBytes == 0 && control.ResidentMutationBytes == 0 &&
		control.ResidentIntentBytes == 0
}

func transactionCoordinatorPayloadValid(
	id distributedtxn.ID,
	kind distributedtxn.ReplicatedPayloadKind,
	payload []byte,
) bool {
	if id.IsZero() || len(payload) == 0 || len(payload) > maxTransactionCoordinatorPayloadBytes {
		return false
	}
	switch kind {
	case distributedtxn.ReplicatedPayloadInteractiveCoordinator:
		record, err := distributedtxn.OpenInteractiveCoordinator(payload)
		return err == nil && record.ID() == id
	case distributedtxn.ReplicatedPayloadCoordinator:
		if len(payload) > distributedtxn.MaxCoordinatorRecordBytes {
			return false
		}
		var scratch [distributedtxn.MaxInlineTargets]distributedtxn.TransactionTargetRef
		record, err := distributedtxn.OpenCoordinatorInto(payload, scratch[:])
		return err == nil && record.ID == id && record.State == distributedtxn.CoordinatorStaging &&
			transactionInlineCoordinatorCanonical(payload)
	case distributedtxn.ReplicatedPayloadManifestCoordinator:
		record, err := distributedtxn.OpenManifestCoordinator(payload)
		return err == nil && record.ID == id && record.State == distributedtxn.CoordinatorStaging
	default:
		return false
	}
}

func transactionInlineCoordinatorCanonical(raw []byte) bool {
	const (
		headerBytes = 48
		entryBytes  = 76
		checksum    = 4
	)
	if len(raw) < headerBytes+entryBytes+checksum {
		return false
	}
	count := int(binary.LittleEndian.Uint16(raw[6:8]))
	cursor, end := headerBytes, len(raw)-checksum
	for index := 0; index < count; index++ {
		if end-cursor < entryBytes || raw[cursor+3] != 0 {
			return false
		}
		cursor += entryBytes + int(raw[cursor]) + int(raw[cursor+1])
		if cursor > end {
			return false
		}
	}
	return cursor == end
}

func transactionRoleValid(role distributedtxn.ReplicatedRole) bool {
	return role == distributedtxn.ReplicatedRoleCoordinator ||
		role == distributedtxn.ReplicatedRoleTarget
}

func transactionRelationValid(relation replication.RelationID) bool {
	return relation > 0 && relation <= replication.MaxRelationID
}

func transactionOperationRole(
	operation distributedtxn.ReplicatedOperation,
	role distributedtxn.ReplicatedRole,
) bool {
	switch operation {
	case distributedtxn.ReplicatedBeginPrepareCoordinator,
		distributedtxn.ReplicatedBeginPrepareManifestCoordinator,
		distributedtxn.ReplicatedAppendManifestSegments,
		distributedtxn.ReplicatedCommitCoordinator,
		distributedtxn.ReplicatedAbortCoordinator,
		distributedtxn.ReplicatedRetireCoordinator,
		distributedtxn.ReplicatedBeginInteractiveCoordinator,
		distributedtxn.ReplicatedHeartbeatInteractiveCoordinator,
		distributedtxn.ReplicatedPushAbortCoordinator:
		return role == distributedtxn.ReplicatedRoleCoordinator
	case distributedtxn.ReplicatedStagePrepareTarget,
		distributedtxn.ReplicatedApplySingleTarget,
		distributedtxn.ReplicatedApplyReleaseTarget,
		distributedtxn.ReplicatedAbortReleaseTarget,
		distributedtxn.ReplicatedStagePrepareTargetPage,
		distributedtxn.ReplicatedApplyReleaseTargetPage,
		distributedtxn.ReplicatedAbortReleaseTargetPage:
		return role == distributedtxn.ReplicatedRoleTarget
	default:
		return false
	}
}

func transactionStateOperationCompatible(
	role distributedtxn.ReplicatedRole,
	state uint8,
	operation distributedtxn.ReplicatedOperation,
) bool {
	if role == distributedtxn.ReplicatedRoleCoordinator {
		switch distributedtxn.CoordinatorState(state) {
		case distributedtxn.CoordinatorStaging:
			return operation == distributedtxn.ReplicatedBeginPrepareCoordinator ||
				operation == distributedtxn.ReplicatedBeginPrepareManifestCoordinator ||
				operation == distributedtxn.ReplicatedAppendManifestSegments ||
				operation == distributedtxn.ReplicatedBeginInteractiveCoordinator ||
				operation == distributedtxn.ReplicatedHeartbeatInteractiveCoordinator
		case distributedtxn.CoordinatorCommitted:
			return operation == distributedtxn.ReplicatedCommitCoordinator
		case distributedtxn.CoordinatorAborted:
			return operation == distributedtxn.ReplicatedAbortCoordinator ||
				operation == distributedtxn.ReplicatedPushAbortCoordinator
		case distributedtxn.CoordinatorRetired:
			return operation == distributedtxn.ReplicatedRetireCoordinator
		}
		return false
	}
	switch distributedtxn.TargetState(state) {
	case distributedtxn.TargetStaged:
		return operation == distributedtxn.ReplicatedStagePrepareTargetPage ||
			operation == distributedtxn.ReplicatedStagePrepareTarget
	case distributedtxn.TargetPrepared:
		return operation == distributedtxn.ReplicatedStagePrepareTarget
	case distributedtxn.TargetReleasing:
		return operation == distributedtxn.ReplicatedApplyReleaseTargetPage ||
			operation == distributedtxn.ReplicatedAbortReleaseTargetPage
	case distributedtxn.TargetReleased:
		return operation == distributedtxn.ReplicatedApplyReleaseTarget ||
			operation == distributedtxn.ReplicatedApplySingleTarget ||
			operation == distributedtxn.ReplicatedAbortReleaseTarget
	default:
		return false
	}
}

func transactionMutationValid(mutation replication.Mutation) bool {
	if len(mutation.Key) == 0 || len(mutation.Key) > replication.MaxMutationKeyBytes {
		return false
	}
	if mutation.Times != nil && (!mutation.Kind.StoresRow() || !mutation.Times.Valid()) {
		return false
	}
	zeroExpected := mutation.ExpectedValueLength == 0 &&
		mutation.ExpectedValueDigest == (replication.Digest{})
	switch mutation.Kind {
	case replication.MutationPutConflict:
		_, _, ok := replication.OpenConflictValue(mutation.Value)
		return ok && zeroExpected
	case replication.MutationJSONInt64Delta:
		ok := replication.ValidJSONInt64Delta(mutation.Value)
		return ok && zeroExpected
	case replication.MutationPut, replication.MutationPutAbsentOrEqual,
		replication.MutationPutAbsent, replication.MutationPutPresent, replication.MutationPutIfAbsent:
		return len(mutation.Value) > 0 && len(mutation.Value) <= replication.MaxMutationValueBytes &&
			zeroExpected
	case replication.MutationDelete, replication.MutationCheckAbsent:
		return len(mutation.Value) == 0 && zeroExpected
	case replication.MutationDeleteDigestEqual, replication.MutationCheckDigestEqual:
		return len(mutation.Value) == 0 && mutation.ExpectedValueLength > 0 &&
			mutation.ExpectedValueLength <= replication.MaxMutationValueBytes &&
			mutation.ExpectedValueDigest != (replication.Digest{})
	case replication.MutationPutDigestEqual:
		return len(mutation.Value) > 0 && len(mutation.Value) <= replication.MaxMutationValueBytes &&
			mutation.ExpectedValueLength > 0 &&
			mutation.ExpectedValueLength <= replication.MaxMutationValueBytes &&
			mutation.ExpectedValueDigest != (replication.Digest{})
	default:
		return false
	}
}

type transactionManifestSegmentMeta struct {
	Index       uint32
	FirstTarget uint64
	TargetCount uint32
	Digest      distributedtxn.Digest
}

// openTransactionManifestSegmentMeta validates the exact VTM1 grammar without
// materializing target slices. Full recovery decoding still uses
// distributedtxn.OpenManifestSegment with caller scratch.
func openTransactionManifestSegmentMeta(raw []byte) (transactionManifestSegmentMeta, bool) {
	const (
		headerBytes = 32
		entryBytes  = 80
		checksum    = 4
	)
	if len(raw) < headerBytes+entryBytes+checksum ||
		len(raw) > distributedtxn.ManifestSegmentBytes ||
		!bytes.Equal(raw[:4], []byte{'V', 'T', 'M', '1'}) || raw[4] != distributedtxn.FormatVersion ||
		raw[5] != 0 || raw[6] != 0 || raw[7] != 0 ||
		binary.LittleEndian.Uint32(raw[len(raw)-checksum:]) !=
			crc32.Checksum(raw[:len(raw)-checksum], transactionManifestCRC) {
		return transactionManifestSegmentMeta{}, false
	}
	index := binary.LittleEndian.Uint32(raw[8:12])
	count := binary.LittleEndian.Uint32(raw[12:16])
	first := binary.LittleEndian.Uint64(raw[16:24])
	payloadBytes := binary.LittleEndian.Uint32(raw[24:28])
	if count == 0 || count > distributedtxn.MaxManifestPageTargets ||
		binary.LittleEndian.Uint32(raw[28:32]) != 0 ||
		uint64(headerBytes)+uint64(payloadBytes)+checksum != uint64(len(raw)) {
		return transactionManifestSegmentMeta{}, false
	}
	cursor, end := headerBytes, len(raw)-checksum
	var priorDistribution, priorShard [distributedtxn.MaxShardIdentityBytes]byte
	priorDistributionBytes, priorShardBytes := 0, 0
	for target := uint32(0); target < count; target++ {
		if end-cursor < entryBytes {
			return transactionManifestSegmentMeta{}, false
		}
		entry := raw[cursor:]
		distributionPrefix, distributionSuffix := int(entry[0]), int(entry[1])
		shardPrefix, shardSuffix := int(entry[2]), int(entry[3])
		distributionBytes := distributionPrefix + distributionSuffix
		shardBytes := shardPrefix + shardSuffix
		state := distributedtxn.TargetState(entry[4])
		if entry[5] != 0 || entry[6] != 0 || entry[7] != 0 ||
			(target == 0 && (distributionPrefix != 0 || shardPrefix != 0)) ||
			distributionPrefix > priorDistributionBytes || shardPrefix > priorShardBytes ||
			distributionBytes == 0 || distributionBytes > distributedtxn.MaxShardIdentityBytes ||
			shardBytes == 0 || shardBytes > distributedtxn.MaxShardIdentityBytes ||
			end-cursor-entryBytes < distributionSuffix+shardSuffix ||
			state < distributedtxn.TargetStaged || state > distributedtxn.TargetReleased ||
			binary.LittleEndian.Uint64(entry[8:16]) == 0 ||
			binary.LittleEndian.Uint64(entry[16:24]) == 0 ||
			binary.LittleEndian.Uint64(entry[24:32]) == 0 || allZero(entry[32:64]) {
			return transactionManifestSegmentMeta{}, false
		}
		cursor += entryBytes
		var distribution, shard [distributedtxn.MaxShardIdentityBytes]byte
		copy(distribution[:distributionPrefix], priorDistribution[:distributionPrefix])
		copy(distribution[distributionPrefix:distributionBytes], raw[cursor:cursor+distributionSuffix])
		cursor += distributionSuffix
		copy(shard[:shardPrefix], priorShard[:shardPrefix])
		copy(shard[shardPrefix:shardBytes], raw[cursor:cursor+shardSuffix])
		cursor += shardSuffix
		currentDistribution := distribution[:distributionBytes]
		currentShard := shard[:shardBytes]
		priorDistributionView := priorDistribution[:priorDistributionBytes]
		priorShardView := priorShard[:priorShardBytes]
		if !utf8.Valid(currentDistribution) || !utf8.Valid(currentShard) ||
			(target != 0 && (transactionIdentityCompare(
				priorDistributionView, priorShardView, currentDistribution, currentShard,
			) >= 0 || transactionCommonPrefix(priorDistributionView, currentDistribution) != distributionPrefix ||
				transactionCommonPrefix(priorShardView, currentShard) != shardPrefix)) {
			return transactionManifestSegmentMeta{}, false
		}
		priorDistribution, priorShard = distribution, shard
		priorDistributionBytes, priorShardBytes = distributionBytes, shardBytes
	}
	if cursor != end {
		return transactionManifestSegmentMeta{}, false
	}
	return transactionManifestSegmentMeta{
		Index: index, FirstTarget: first, TargetCount: count,
		Digest: distributedtxn.Digest(sha256.Sum256(raw)),
	}, true
}

func transactionIdentityCompare(
	leftDistribution, leftShard, rightDistribution, rightShard []byte,
) int {
	if order := bytes.Compare(leftDistribution, rightDistribution); order != 0 {
		return order
	}
	return bytes.Compare(leftShard, rightShard)
}

func transactionCommonPrefix(left, right []byte) int {
	limit := min(len(left), len(right))
	index := 0
	for index < limit && left[index] == right[index] {
		index++
	}
	return index
}
