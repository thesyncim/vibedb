package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/resultformat"
)

const (
	// ResultFormatTransaction is the sole fixed transaction result grammar. It
	// is a grammar selector, not a version ladder.
	ResultFormatTransaction uint16 = resultformat.Transaction
	// ResultTransactionConflict is a transaction-control CAS loss. It is
	// intentionally distinct from ResultIndexConflict, which is a user-data
	// mutation precondition failure and, for a fused prepare, also the
	// rejected vote cast on meeting another transaction's intent.
	ResultTransactionConflict uint32 = 13

	transactionCompletionResultBytes      = 36
	MaxTransactionCompletionEnvelopeBytes = replication.MaxEmptyResultCompletionEnvelopeBytes +
		transactionCompletionResultBytes
	// MaxCompletionEnvelopeBytes is the largest fixed result across every frozen
	// completion grammar.
	MaxCompletionEnvelopeBytes = max(
		MaxTransactionCompletionEnvelopeBytes,
		MaxRouteGateCompletionEnvelopeBytes,
		replication.MaxEmptyResultCompletionEnvelopeBytes+RequestLedgerCompletionResultBytes,
		MaxExecutionPinCompletionEnvelopeBytes,
	)
)

const (
	transactionCompletionAffectedRows    = byte(1)
	transactionCompletionControlRevision = byte(2)
)

// TransactionCompletionResult is the strict fixed-width result carried by a
// transaction completion. Revision is the durable control cut which settled
// the retry. AffectedRows is meaningful only when AffectedRowsValid is true.
// Timestamp is the participant's prepare timestamp for a yes prepare vote,
// and the transaction commit timestamp for a commit decision, a committed
// retirement, and a commit apply-release; it is empty otherwise.
type TransactionCompletionResult struct {
	Role              distributedtxn.ReplicatedRole
	Operation         distributedtxn.ReplicatedOperation
	Revision          uint64
	RevisionValid     bool
	AffectedRows      int64
	AffectedRowsValid bool
	Timestamp         hlc.Timestamp
}

// OpenTransactionCompletionResult opens the sole fixed transaction-result
// grammar. It rejects unknown flags, reserved bytes, invalid roles/operations,
// and affected-row claims outside target Apply or committed coordinator
// retirement.
func OpenTransactionCompletionResult(
	resultCode uint32,
	raw []byte,
) (TransactionCompletionResult, error) {
	if len(raw) != transactionCompletionResultBytes || raw[3] != 0 ||
		!allZero(raw[4:8]) ||
		raw[2]&^(transactionCompletionAffectedRows|transactionCompletionControlRevision) != 0 {
		return TransactionCompletionResult{}, ErrCompletionCorrupt
	}
	result := TransactionCompletionResult{
		Role:              distributedtxn.ReplicatedRole(raw[0]),
		Operation:         distributedtxn.ReplicatedOperation(raw[1]),
		AffectedRowsValid: raw[2]&transactionCompletionAffectedRows != 0,
		RevisionValid:     raw[2]&transactionCompletionControlRevision != 0,
		Revision:          binary.LittleEndian.Uint64(raw[8:16]),
		AffectedRows:      int64(binary.LittleEndian.Uint64(raw[16:24])),
		Timestamp:         transactionTimestampAt(raw[24:36]),
	}
	if !transactionCompletionTimestampValid(resultCode, result) {
		return TransactionCompletionResult{}, ErrCompletionCorrupt
	}
	if !transactionOperationRole(result.Operation, result.Role) ||
		result.AffectedRows < 0 ||
		result.AffectedRowsValid &&
			result.Operation != distributedtxn.ReplicatedApplyReleaseTarget &&
			result.Operation != distributedtxn.ReplicatedApplySingleTarget &&
			result.Operation != distributedtxn.ReplicatedRetireCoordinator ||
		!result.AffectedRowsValid && result.AffectedRows != 0 ||
		result.RevisionValid != (result.Revision != 0) {
		return TransactionCompletionResult{}, ErrCompletionCorrupt
	}
	if resultCode == ResultTransactionReclaimed {
		if result.RevisionValid || result.AffectedRowsValid ||
			!transactionOperationCanCreate(result.Operation) {
			return TransactionCompletionResult{}, ErrCompletionCorrupt
		}
		return result, nil
	}
	if resultCode == ResultStaleFence {
		if result.AffectedRowsValid {
			return TransactionCompletionResult{}, ErrCompletionCorrupt
		}
	} else if (resultCode != ResultApplied && !transactionRejectedVote(resultCode) &&
		resultCode != ResultWrongShard && resultCode != ResultIntentBusy &&
		resultCode != ResultTransactionConflict) ||
		!result.RevisionValid {
		return TransactionCompletionResult{}, ErrCompletionCorrupt
	}
	if resultCode == ResultIntentBusy &&
		(result.Role != distributedtxn.ReplicatedRoleTarget ||
			result.Operation != distributedtxn.ReplicatedApplySingleTarget) {
		return TransactionCompletionResult{}, ErrCompletionCorrupt
	}
	if (transactionRejectedVote(resultCode) || resultCode == ResultWrongShard) &&
		!transactionOperationCanRejectPrepare(
			result.Role, result.Operation,
		) {
		return TransactionCompletionResult{}, ErrCompletionCorrupt
	}
	apply := result.Operation == distributedtxn.ReplicatedApplyReleaseTarget ||
		result.Operation == distributedtxn.ReplicatedApplySingleTarget
	if resultCode == ResultApplied &&
		(apply && !result.AffectedRowsValid ||
			!apply && result.Operation != distributedtxn.ReplicatedRetireCoordinator &&
				result.AffectedRowsValid) ||
		(transactionRejectedVote(resultCode) || resultCode == ResultWrongShard ||
			resultCode == ResultIntentBusy ||
			resultCode == ResultTransactionConflict) &&
			result.AffectedRowsValid {
		return TransactionCompletionResult{}, ErrCompletionCorrupt
	}
	return result, nil
}

// transactionCompletionTimestampOperation reports which control timestamp an
// applied operation's completion carries.
func transactionCompletionTimestampOperation(operation distributedtxn.ReplicatedOperation) (prepare, commit bool) {
	switch operation {
	case distributedtxn.ReplicatedStagePrepareTarget:
		return true, false
	case distributedtxn.ReplicatedCommitCoordinator, distributedtxn.ReplicatedRetireCoordinator,
		distributedtxn.ReplicatedApplyReleaseTarget:
		return false, true
	}
	return false, false
}

func transactionCompletionTimestampValid(resultCode uint32, result TransactionCompletionResult) bool {
	if resultCode == ResultTransactionReclaimed {
		// The timestamp is the reclaim floor that refused the creation.
		return result.Timestamp.WallTime > 0 && result.Timestamp.Logical == 0
	}
	if result.Timestamp.IsEmpty() {
		// A yes vote and a commit decision always carry their timestamp.
		return resultCode != ResultApplied ||
			result.Operation != distributedtxn.ReplicatedStagePrepareTarget &&
				result.Operation != distributedtxn.ReplicatedCommitCoordinator &&
				!(result.Operation == distributedtxn.ReplicatedRetireCoordinator && result.AffectedRowsValid)
	}
	prepare, commit := transactionCompletionTimestampOperation(result.Operation)
	return resultCode == ResultApplied && (prepare || commit) &&
		transactionTimestampValid(result.Timestamp) &&
		(result.Operation != distributedtxn.ReplicatedRetireCoordinator || result.AffectedRowsValid)
}

// transactionOperationCanCreate reports the operations that can create a
// control, the only ones the reclaim floor can refuse.
func transactionOperationCanCreate(operation distributedtxn.ReplicatedOperation) bool {
	switch operation {
	case distributedtxn.ReplicatedBeginPrepareCoordinator,
		distributedtxn.ReplicatedBeginPrepareManifestCoordinator,
		distributedtxn.ReplicatedBeginInteractiveCoordinator,
		distributedtxn.ReplicatedStagePrepareTarget,
		distributedtxn.ReplicatedStagePrepareTargetPage,
		distributedtxn.ReplicatedApplySingleTarget:
		return true
	}
	return false
}

func transactionOperationCanRejectPrepare(
	role distributedtxn.ReplicatedRole,
	operation distributedtxn.ReplicatedOperation,
) bool {
	if role == distributedtxn.ReplicatedRoleTarget {
		return operation == distributedtxn.ReplicatedStagePrepareTarget ||
			operation == distributedtxn.ReplicatedStagePrepareTargetPage ||
			operation == distributedtxn.ReplicatedApplySingleTarget
	}
	return role == distributedtxn.ReplicatedRoleCoordinator &&
		(operation == distributedtxn.ReplicatedBeginPrepareCoordinator ||
			operation == distributedtxn.ReplicatedBeginPrepareManifestCoordinator)
}

type transactionRetryDisposition uint8

const (
	transactionRetryUnknown transactionRetryDisposition = iota
	transactionRetryExact
	transactionRetryConflict
)

func (m *Machine) lookupTransactionCompletionAtSnapshot(
	command replication.CommandView,
	completionScratch []byte,
	workspace *CompletionLookupWorkspace,
) (CompletionLookup, error) {
	transaction, err := command.OpenTransactionInto(workspace.transactionCommandScopes[:])
	if err != nil {
		return CompletionLookup{}, err
	}
	storageKey, err := TransactionControlStorageKey(transaction.Role, transaction.ID)
	if err != nil {
		return CompletionLookup{}, m.fail(err)
	}
	snapshot := workspace.snapshot
	raw, found, err := snapshot.appendRaw(workspace.transactionRead[:0], storageKey[:])
	if err != nil {
		return CompletionLookup{}, m.fail(err)
	}
	if !found {
		if code, settled := m.transactionCreationBelowFloor(transaction); settled {
			// The floor refused this creation, or would refuse it now. A
			// fence below it holds without a witness and settles as
			// applied at revision 1; any other creation settles as
			// reclaimed. Neither persisted a row.
			control := TransactionControl{LastAppliedIndex: m.state.Applied}
			if code == ResultApplied {
				control.Revision = transaction.Command().ExpectedRevision + 1
			}
			completion, appendErr := m.appendTransactionCompletion(
				completionScratch[:0], command, transaction, control, code, false,
			)
			if appendErr != nil {
				return CompletionLookup{}, m.fail(appendErr)
			}
			key := SessionKey(command.AuthorityClass, command.Tenant, command.ClientID)
			return CompletionLookup{
				Key: key, Bytes: completion, AppliedSequence: m.state.Applied,
			}, nil
		}
		if m.mutableBindingMatchesState(command, m.state) {
			return CompletionLookup{}, ErrCompletionNotFound
		}
		control := TransactionControl{Revision: 0, LastAppliedIndex: m.state.Applied}
		completion, appendErr := m.appendTransactionCompletion(
			completionScratch[:0], command, transaction, control,
			ResultStaleFence, false,
		)
		if appendErr != nil {
			return CompletionLookup{}, m.fail(appendErr)
		}
		key := SessionKey(command.AuthorityClass, command.Tenant, command.ClientID)
		return CompletionLookup{
			Key: key, Bytes: completion, AppliedSequence: m.state.Applied,
		}, nil
	}
	control, err := OpenTransactionControlInto(raw, workspace.transactionControlScopes[:])
	if err != nil || control.ID != transaction.ID || control.Role != transaction.Role {
		return CompletionLookup{}, m.fail(ErrTransactionStateCorrupt)
	}
	disposition, resultCode, err := transactionCompletionDisposition(
		transaction, LogicalCommandDigest(command), control.TransactionControl, snapshot,
	)
	if err != nil {
		return CompletionLookup{}, m.fail(err)
	}
	settlementControl := control.TransactionControl
	if disposition == transactionRetryUnknown {
		if m.mutableBindingMatchesState(command, m.state) {
			return CompletionLookup{}, ErrCompletionNotFound
		}
		resultCode = ResultStaleFence
		settlementControl.LastAppliedIndex = m.state.Applied
	}
	if disposition == transactionRetryConflict {
		resultCode = ResultTransactionConflict
	}
	completion, err := m.appendTransactionCompletion(
		completionScratch[:0], command, transaction, settlementControl,
		resultCode, disposition == transactionRetryExact,
	)
	if err != nil {
		return CompletionLookup{}, m.fail(err)
	}
	key := SessionKey(command.AuthorityClass, command.Tenant, command.ClientID)
	return CompletionLookup{
		Key: key, Bytes: completion, AppliedSequence: settlementControl.LastAppliedIndex,
	}, nil
}

// transactionCreationBelowFloor reports whether a command whose control is
// absent is a creation the reclaim floor refuses, and the result it settles
// with. The floor only rises, so the answer never changes once true.
func (m *Machine) transactionCreationBelowFloor(
	transaction distributedtxn.ReplicatedCommandView,
) (uint32, bool) {
	command := transaction.Command()
	if transactionAbsentSettlesBelowFloor(command, m.state.TransactionReclaimFloor) {
		return ResultApplied, true
	}
	fence := command.Operation == distributedtxn.ReplicatedAbortReleaseTarget &&
		command.ExpectedRevision == 0
	creation := transactionOperationCanCreate(command.Operation) &&
		(command.Operation != distributedtxn.ReplicatedStagePrepareTarget || !command.Page.Paged) &&
		(command.Operation != distributedtxn.ReplicatedStagePrepareTargetPage || command.Page.Index == 0)
	if !fence && !creation {
		return 0, false
	}
	if command.BeginWall >= m.state.TransactionReclaimFloor {
		return 0, false
	}
	if fence {
		return ResultApplied, true
	}
	return ResultTransactionReclaimed, true
}

// transactionAbsentSettlesBelowFloor reports whether an abort-side
// transition on an absent control settles as applied without writing
// anything: it carries a begin, and the begin is below the reclaim floor.
//
// Every creation of that control is refused at the floor, and the floor only
// rises, so the control is gone for good: never created, or reclaimed after
// it retired. Either way the transaction holds nothing in this group and can
// never commit through it, which is what an abort, an abort release, a
// manifest append of an aborting transaction and an aborted retirement
// establish. A retirement that carries a commit summary never settles here:
// a reclaimed coordinator may have committed, and the group no longer knows.
//
// Only a sender that saw the transaction's creation refused at a floor
// carries a begin on these transitions (the durable request runner); a zero
// begin carries none, so an ordinary transition racing a reclaim keeps its
// conflict.
func transactionAbsentSettlesBelowFloor(command distributedtxn.ReplicatedCommand, floor int64) bool {
	if command.BeginWall <= 0 || command.BeginWall >= floor || command.ExpectedRevision == 0 ||
		!distributedtxn.ReplicatedOperationSettlesBelowFloor(command.Operation) {
		return false
	}
	switch command.Operation {
	case distributedtxn.ReplicatedAbortReleaseTarget:
		return !command.Page.Paged
	case distributedtxn.ReplicatedRetireCoordinator:
		summary, err := distributedtxn.OpenReplicatedRetirementSummary(command.Payload)
		return err == nil && !summary.AffectedRowsValid
	}
	return true
}

func transactionCompletionDisposition(
	command distributedtxn.ReplicatedCommandView,
	commandDigest replication.Digest,
	control TransactionControl,
	snapshot pointSnapshot,
) (transactionRetryDisposition, uint32, error) {
	if command.ID != control.ID || command.Role != control.Role {
		return transactionRetryUnknown, 0, ErrTransactionStateCorrupt
	}
	lastIdentity := control.LastOperation == command.Operation &&
		control.LastExpectedRevision == command.ExpectedRevision
	if lastIdentity && control.LastCommandDigest == commandDigest {
		switch control.LastResultCode {
		case ResultApplied:
			return transactionRetryExact, ResultApplied, nil
		case ResultIndexConflict, ResultKeyExists, ResultUniqueIndexViolation,
			ResultNotNullViolation, ResultTypeViolation:
			if !transactionOperationCanRejectPrepare(command.Role, command.Operation) {
				return transactionRetryUnknown, 0, ErrTransactionStateCorrupt
			}
			return transactionRetryExact, control.LastResultCode, nil
		case ResultWrongShard:
			if !transactionOperationCanRejectPrepare(command.Role, command.Operation) {
				return transactionRetryUnknown, 0, ErrTransactionStateCorrupt
			}
			return transactionRetryExact, ResultWrongShard, nil
		case ResultIntentBusy:
			if command.Role != distributedtxn.ReplicatedRoleTarget ||
				command.Operation != distributedtxn.ReplicatedApplySingleTarget ||
				control.PrepareResultCode != ResultIntentBusy {
				return transactionRetryUnknown, 0, ErrTransactionStateCorrupt
			}
			return transactionRetryExact, ResultIntentBusy, nil
		default:
			return transactionRetryUnknown, 0, ErrTransactionStateCorrupt
		}
	}
	if lastIdentity && (command.Operation == distributedtxn.ReplicatedStagePrepareTarget ||
		command.Operation == distributedtxn.ReplicatedBeginPrepareCoordinator ||
		command.Operation == distributedtxn.ReplicatedBeginPrepareManifestCoordinator ||
		command.Operation == distributedtxn.ReplicatedApplySingleTarget ||
		command.Operation == distributedtxn.ReplicatedApplyReleaseTarget ||
		command.Operation == distributedtxn.ReplicatedAbortReleaseTarget ||
		command.Operation == distributedtxn.ReplicatedStagePrepareTargetPage ||
		command.Operation == distributedtxn.ReplicatedApplyReleaseTargetPage ||
		command.Operation == distributedtxn.ReplicatedAbortReleaseTargetPage) {
		return transactionRetryConflict, ResultTransactionConflict, nil
	}
	exact, historicalResult, err := transactionHistoricalRetryExact(
		command, commandDigest, control, snapshot,
	)
	if err != nil {
		return transactionRetryUnknown, 0, err
	}
	if exact {
		return transactionRetryExact, historicalResult, nil
	}
	if lastIdentity {
		return transactionRetryConflict, ResultTransactionConflict, nil
	}
	// Creation loses as soon as the exact ID already exists. A transition loses
	// only after its expected revision is durably behind the current control.
	// Equal/future revisions have no durable execution witness and remain
	// unknown so lookup never manufactures a completion for an eligible command.
	if command.ExpectedRevision == 0 || command.ExpectedRevision < control.Revision {
		return transactionRetryConflict, ResultTransactionConflict, nil
	}
	return transactionRetryUnknown, ResultApplied, nil
}

func transactionHistoricalRetryExact(
	command distributedtxn.ReplicatedCommandView,
	commandDigest replication.Digest,
	control TransactionControl,
	snapshot pointSnapshot,
) (bool, uint32, error) {
	if command.Role == distributedtxn.ReplicatedRoleTarget && command.Page.Paged {
		return transactionPagedRetryExact(command, commandDigest, control)
	}
	switch command.Operation {
	case distributedtxn.ReplicatedBeginPrepareCoordinator,
		distributedtxn.ReplicatedBeginPrepareManifestCoordinator:
		return transactionCoordinatorBeginRetryExact(
			command, commandDigest, control, snapshot,
		)
	case distributedtxn.ReplicatedAppendManifestSegments:
		exact, err := transactionManifestSegmentsRetryExact(
			snapshot, control.ID, command.Payload, command.ExpectedRevision,
			distributedtxn.CoordinatorState(control.State) != distributedtxn.CoordinatorRetired,
		)
		return exact, ResultApplied, err
	case distributedtxn.ReplicatedStagePrepareTarget:
		return transactionTargetStageRetryExact(command, control) &&
			control.PrepareCommandDigest == commandDigest &&
			(control.PrepareResultCode == ResultApplied ||
				transactionRejectedVote(control.PrepareResultCode) ||
				control.PrepareResultCode == ResultWrongShard), control.PrepareResultCode, nil
	case distributedtxn.ReplicatedApplySingleTarget:
		return transactionTargetStageRetryExact(command, control) &&
			control.PrepareCommandDigest == commandDigest &&
			distributedtxn.TargetState(control.State) == distributedtxn.TargetReleased &&
			control.Revision == command.ExpectedRevision &&
			(control.PrepareResultCode == ResultApplied ||
				transactionRejectedVote(control.PrepareResultCode) ||
				control.PrepareResultCode == ResultWrongShard ||
				control.PrepareResultCode == ResultIntentBusy), control.PrepareResultCode, nil
	case distributedtxn.ReplicatedCommitCoordinator:
		return control.CoordinatorDecision == distributedtxn.CoordinatorCommitted &&
			transactionCoordinatorDecisionExpected(control) == command.ExpectedRevision, ResultApplied, nil
	case distributedtxn.ReplicatedAbortCoordinator:
		return control.CoordinatorDecision == distributedtxn.CoordinatorAborted &&
			transactionCoordinatorDecisionExpected(control) == command.ExpectedRevision, ResultApplied, nil
	case distributedtxn.ReplicatedBeginInteractiveCoordinator:
		// The stable creation digest excludes the stamped expiry, so it
		// equals the begin payload's digest for the record's whole life.
		if control.PayloadKind != distributedtxn.ReplicatedPayloadInteractiveCoordinator {
			return false, 0, nil
		}
		record, err := distributedtxn.OpenInteractiveCoordinator(command.Payload)
		if err != nil {
			return false, 0, errors.Join(err, ErrTransactionStateCorrupt)
		}
		return control.PayloadDigest == record.Digest(), ResultApplied, nil
	case distributedtxn.ReplicatedHeartbeatInteractiveCoordinator:
		// Only heartbeats advance a staging interactive coordinator's
		// revision, so every heartbeat below its last staging revision applied.
		return control.PayloadKind == distributedtxn.ReplicatedPayloadInteractiveCoordinator &&
			command.ExpectedRevision < transactionInteractiveStagingRevision(control), ResultApplied, nil
	case distributedtxn.ReplicatedPushAbortCoordinator:
		return control.PayloadKind == distributedtxn.ReplicatedPayloadInteractiveCoordinator &&
			control.CoordinatorDecision == distributedtxn.CoordinatorAborted &&
			transactionCoordinatorDecisionExpected(control) == command.ExpectedRevision, ResultApplied, nil
	case distributedtxn.ReplicatedRetireCoordinator:
		summary, err := distributedtxn.OpenReplicatedRetirementSummary(command.Payload)
		if err != nil {
			return false, 0, errors.Join(err, ErrTransactionStateCorrupt)
		}
		return distributedtxn.CoordinatorState(control.State) == distributedtxn.CoordinatorRetired &&
			control.Revision == command.ExpectedRevision+1 &&
			control.AffectedRowsValid == summary.AffectedRowsValid &&
			control.AffectedRows == summary.AffectedRows, ResultApplied, nil
	case distributedtxn.ReplicatedApplyReleaseTarget:
		return command.ExpectedRevision == 2 && control.AffectedRowsValid &&
			distributedtxn.TargetState(control.State) == distributedtxn.TargetReleased &&
			control.Revision == 4, ResultApplied, nil
	case distributedtxn.ReplicatedAbortReleaseTarget:
		if command.ExpectedRevision == 0 {
			return transactionTargetAbortFenceRetryExact(command, control),
				ResultApplied, nil
		}
		return command.ExpectedRevision == 2 && !control.AffectedRowsValid &&
			distributedtxn.TargetState(control.State) == distributedtxn.TargetReleased &&
			control.Revision == 4, ResultApplied, nil
	default:
		return false, 0, ErrTransactionStateCorrupt
	}
}

// transactionPagedRetryExact settles an earlier page command of a paged
// target from its progress counters. Pages apply strictly in index order, so
// a page below the counter applied, and a refused page is the one the
// counter stopped at.
func transactionPagedRetryExact(
	command distributedtxn.ReplicatedCommandView,
	commandDigest replication.Digest,
	control TransactionControl,
) (bool, uint32, error) {
	if !control.Paged {
		return false, 0, nil
	}
	stage := command.Operation == distributedtxn.ReplicatedStagePrepareTargetPage ||
		command.Operation == distributedtxn.ReplicatedStagePrepareTarget
	// Release and abort commands carry no stage; the control's identity and
	// counters settle them.
	if stage && !transactionTargetStageRetryExact(command, control) {
		return false, 0, nil
	}
	index := command.Page.Index
	state := distributedtxn.TargetState(control.State)
	refused := control.PrepareResultCode != 0 && control.PrepareResultCode != ResultApplied
	switch command.Operation {
	case distributedtxn.ReplicatedStagePrepareTargetPage:
		if index < control.PagesStaged {
			return true, ResultApplied, nil
		}
		return refused && index == control.PagesStaged &&
			control.PrepareCommandDigest == commandDigest, control.PrepareResultCode, nil
	case distributedtxn.ReplicatedStagePrepareTarget:
		return control.PrepareCommandDigest == commandDigest &&
			(control.PrepareResultCode == ResultApplied || refused), control.PrepareResultCode, nil
	case distributedtxn.ReplicatedApplyReleaseTargetPage, distributedtxn.ReplicatedApplyReleaseTarget:
		decided := state == distributedtxn.TargetReleasing &&
			control.LastOperation == distributedtxn.ReplicatedApplyReleaseTargetPage ||
			state == distributedtxn.TargetReleased &&
				control.LastOperation == distributedtxn.ReplicatedApplyReleaseTarget
		final := command.Operation == distributedtxn.ReplicatedApplyReleaseTarget
		return decided && index < control.PagesReleased &&
			final == (index+1 == control.PagesStaged), ResultApplied, nil
	case distributedtxn.ReplicatedAbortReleaseTargetPage, distributedtxn.ReplicatedAbortReleaseTarget:
		decided := state == distributedtxn.TargetReleasing &&
			control.LastOperation == distributedtxn.ReplicatedAbortReleaseTargetPage ||
			state == distributedtxn.TargetReleased &&
				control.LastOperation == distributedtxn.ReplicatedAbortReleaseTarget
		final := command.Operation == distributedtxn.ReplicatedAbortReleaseTarget
		return decided && index < control.PagesReleased &&
			final == (index+1 == control.PagesStaged), ResultApplied, nil
	}
	return false, 0, ErrTransactionStateCorrupt
}

func transactionTargetAbortFenceRetryExact(
	command distributedtxn.ReplicatedCommandView,
	control TransactionControl,
) bool {
	stage := command.Target
	return control.CancellationWitness && control.Revision == 1 &&
		distributedtxn.TargetState(control.State) == distributedtxn.TargetReleased &&
		control.PayloadKind == distributedtxn.ReplicatedPayloadTargetStage &&
		control.PayloadDigest == stage.MutationDigest &&
		control.MutationDigest == stage.MutationDigest &&
		control.CoordinatorGroup == replication.ID128(stage.CoordinatorGroup) &&
		control.CoordinatorShardIncarnation == replication.ID128(stage.CoordinatorShardIncarnation) &&
		control.CoordinatorAllocation == stage.CoordinatorAllocation &&
		control.TargetOrdinal == stage.TargetOrdinal &&
		stage.BucketBits == 0 && len(stage.IntentScopes) == 0
}

func transactionManifestSegmentsRetryExact(
	snapshot pointSnapshot,
	id distributedtxn.ID,
	raw []byte,
	expectedRevision uint64,
	requireRetained bool,
) (bool, error) {
	segments, err := distributedtxn.OpenManifestSegmentSequence(raw)
	if err != nil || uint64(segments.FirstIndex()) != expectedRevision {
		return false, nil
	}
	iterator := segments.Iterator()
	for iterator.Next() {
		segment := iterator.Segment()
		exact, retryErr := transactionManifestPageRetryExact(
			snapshot, id, segment.Raw, uint64(segment.Index), requireRetained,
		)
		if retryErr != nil || !exact {
			return false, retryErr
		}
	}
	return true, nil
}

// transactionInteractiveStagingRevision is the last revision an interactive
// coordinator held while staging: its current revision, or the revision its
// decision applied at.
func transactionInteractiveStagingRevision(control TransactionControl) uint64 {
	if distributedtxn.CoordinatorState(control.State) == distributedtxn.CoordinatorStaging {
		return control.Revision
	}
	return transactionCoordinatorDecisionExpected(control)
}

func transactionCoordinatorDecisionExpected(control TransactionControl) uint64 {
	if control.Revision == 0 {
		return 0
	}
	if distributedtxn.CoordinatorState(control.State) == distributedtxn.CoordinatorRetired {
		if control.Revision < 2 {
			return 0
		}
		return control.Revision - 2
	}
	return control.Revision - 1
}

func transactionTargetStageRetryExact(
	command distributedtxn.ReplicatedCommandView,
	control TransactionControl,
) bool {
	stage := command.Target
	return control.PayloadKind == distributedtxn.ReplicatedPayloadTargetStage &&
		control.MutationDigest == stage.MutationDigest &&
		control.CoordinatorGroup == replication.ID128(stage.CoordinatorGroup) &&
		control.CoordinatorShardIncarnation == replication.ID128(stage.CoordinatorShardIncarnation) &&
		control.CoordinatorAllocation == stage.CoordinatorAllocation &&
		control.BucketBits == stage.BucketBits && slices.Equal(control.IntentScopes, stage.IntentScopes)
}

func transactionCoordinatorBeginRetryExact(
	command distributedtxn.ReplicatedCommandView,
	commandDigest replication.Digest,
	control TransactionControl,
	snapshot pointSnapshot,
) (bool, uint32, error) {
	wantKind := distributedtxn.ReplicatedPayloadCoordinator
	if command.Operation == distributedtxn.ReplicatedBeginPrepareManifestCoordinator {
		wantKind = distributedtxn.ReplicatedPayloadManifestCoordinator
	}
	if control.PayloadKind != wantKind ||
		control.PayloadDigest != distributedtxn.Digest(sha256.Sum256(command.Payload)) ||
		distributedtxn.CoordinatorState(control.State) != distributedtxn.CoordinatorRetired &&
			control.CoordinatorTargetOrdinal != uint64(command.Target.TargetOrdinal) ||
		(control.PrepareResultCode != ResultApplied &&
			!transactionRejectedVote(control.PrepareResultCode) &&
			control.PrepareResultCode != ResultWrongShard) {
		return false, 0, nil
	}
	key, err := TransactionControlStorageKey(
		distributedtxn.ReplicatedRoleTarget, command.ID,
	)
	if err != nil {
		return false, 0, err
	}
	raw, found, err := snapshot.appendRaw(nil, key[:])
	if err != nil {
		return false, 0, err
	}
	if !found {
		return false, 0, ErrTransactionStateCorrupt
	}
	target, err := OpenTransactionControl(raw)
	if err != nil || target.ID != command.ID ||
		target.Role != distributedtxn.ReplicatedRoleTarget {
		return false, 0, errors.Join(err, ErrTransactionStateCorrupt)
	}
	if !transactionTargetStageRetryExact(command, target.TransactionControl) ||
		target.Paged != command.Page.Paged {
		return false, 0, nil
	}
	if target.Paged {
		// The begin staged page 0. It was accepted if the target's counter
		// passed it, and refused if the target's vote is this command's.
		if target.PagesStaged != 0 {
			return control.PrepareResultCode == ResultApplied, ResultApplied, nil
		}
		return target.PrepareCommandDigest == commandDigest &&
			target.PrepareResultCode == control.PrepareResultCode, control.PrepareResultCode, nil
	}
	if target.PrepareResultCode != control.PrepareResultCode ||
		target.PrepareCommandDigest != commandDigest {
		return false, 0, nil
	}
	return true, control.PrepareResultCode, nil
}

func transactionManifestPageRetryExact(
	snapshot pointSnapshot,
	id distributedtxn.ID,
	rawPage []byte,
	expectedRevision uint64,
	requireRetained bool,
) (bool, error) {
	meta, ok := openTransactionManifestSegmentMeta(rawPage)
	if !ok || uint64(meta.Index) != expectedRevision {
		return false, nil
	}
	key, err := TransactionManifestPageStorageKey(id, meta.Index)
	if err != nil {
		return false, err
	}
	var pageRead [MaxTransactionManifestPageRecordBytes]byte
	stored, found, err := snapshot.appendRaw(pageRead[:0], key[:])
	if err != nil || !found {
		if err != nil {
			return false, err
		}
		if requireRetained {
			return false, ErrTransactionStateCorrupt
		}
		return false, nil
	}
	storedID, storedMeta, _, err := openTransactionManifestPageWitness(stored)
	if err != nil {
		return false, err
	}
	return storedID == id && storedMeta.Index == meta.Index &&
		storedMeta.Digest == meta.Digest, nil
}

func openTransactionManifestPageWitness(
	src []byte,
) (distributedtxn.ID, transactionManifestSegmentMeta, []byte, error) {
	if len(src) < transactionManifestHeaderBytes+1+recordChecksumLen ||
		len(src) > MaxTransactionManifestPageRecordBytes ||
		!bytes.Equal(src[0:8], transactionManifestMagic[:]) ||
		binary.LittleEndian.Uint16(src[8:10]) != transactionCodecSentinel ||
		binary.LittleEndian.Uint16(src[10:12]) != transactionManifestHeaderBytes ||
		binary.LittleEndian.Uint32(src[12:16]) != uint32(len(src)) ||
		binary.LittleEndian.Uint32(src[36:40]) != 0 ||
		!allZero(src[88:transactionManifestHeaderBytes]) ||
		!verifyRecord(src, transactionManifestChecksumDomain) {
		return distributedtxn.ID{}, transactionManifestSegmentMeta{}, nil, ErrTransactionStateCorrupt
	}
	rawBytes := uint64(binary.LittleEndian.Uint32(src[16:20]))
	if rawBytes > distributedtxn.ManifestSegmentBytes ||
		uint64(transactionManifestHeaderBytes+recordChecksumLen)+rawBytes != uint64(len(src)) {
		return distributedtxn.ID{}, transactionManifestSegmentMeta{}, nil, ErrTransactionStateCorrupt
	}
	var id distributedtxn.ID
	copy(id[:], src[40:56])
	end := transactionManifestHeaderBytes + int(rawBytes)
	meta, ok := openTransactionManifestSegmentMeta(src[transactionManifestHeaderBytes:end:end])
	var digest distributedtxn.Digest
	copy(digest[:], src[56:88])
	if !ok || id.IsZero() || meta.Index != binary.LittleEndian.Uint32(src[20:24]) ||
		meta.FirstTarget != binary.LittleEndian.Uint64(src[24:32]) ||
		meta.TargetCount != binary.LittleEndian.Uint32(src[32:36]) ||
		meta.Digest != digest {
		return distributedtxn.ID{}, transactionManifestSegmentMeta{}, nil, ErrTransactionStateCorrupt
	}
	return id, meta, src[transactionManifestHeaderBytes:end:end], nil
}

func (m *Machine) appendTransactionCompletion(
	dst []byte,
	command replication.CommandView,
	transaction distributedtxn.ReplicatedCommandView,
	control TransactionControl,
	resultCode uint32,
	exact bool,
) ([]byte, error) {
	if resultCode != ResultApplied && !transactionRejectedVote(resultCode) &&
		resultCode != ResultWrongShard && resultCode != ResultIntentBusy &&
		resultCode != ResultTransactionConflict &&
		resultCode != ResultStaleFence && resultCode != ResultTransactionReclaimed {
		return dst, ErrCompletionCorrupt
	}
	var result [transactionCompletionResultBytes]byte
	result[0] = byte(transaction.Role)
	result[1] = byte(transaction.Operation)
	if control.Revision != 0 {
		result[2] |= transactionCompletionControlRevision
	}
	binary.LittleEndian.PutUint64(result[8:16], control.Revision)
	apply := transaction.Operation == distributedtxn.ReplicatedApplyReleaseTarget ||
		transaction.Operation == distributedtxn.ReplicatedApplySingleTarget
	retire := transaction.Operation == distributedtxn.ReplicatedRetireCoordinator
	if exact && resultCode == ResultApplied && (apply || retire) {
		if apply && (!control.AffectedRowsValid || control.AffectedRows < 0) ||
			retire && !transactionCoordinatorAffectedRowsValid(control) {
			return dst, ErrTransactionStateCorrupt
		}
		if control.AffectedRowsValid {
			result[2] |= transactionCompletionAffectedRows
			binary.LittleEndian.PutUint64(result[16:24], uint64(control.AffectedRows))
		}
	}
	if resultCode == ResultTransactionReclaimed {
		putTransactionTimestamp(result[24:36], hlc.Timestamp{WallTime: m.state.TransactionReclaimFloor})
	}
	if exact && resultCode == ResultApplied {
		prepare, commit := transactionCompletionTimestampOperation(transaction.Operation)
		if prepare {
			putTransactionTimestamp(result[24:36], control.PrepareTimestamp)
		} else if commit {
			putTransactionTimestamp(result[24:36], control.CommitTimestamp)
		}
	}
	resultDigest := replication.CompletionResultDigest(
		resultCode, ResultFormatTransaction, result[:],
	)
	membership := m.state.ReplicaSetVersion
	if command.AuthorityClass == replication.CommandAuthorityMembershipStableData {
		// The exact retained request, not a later membership observation,
		// owns its completion metadata. Keep legacy reconstruction unchanged.
		membership = command.ReplicaSetVersion
	}
	return replication.AppendCompletionBytes(dst, replication.CompletionBytes{
		ClusterID:              m.binding.ClusterID,
		ClusterIncarnation:     m.binding.ClusterIncarnation,
		TopologyRecoveryEpoch:  m.binding.TopologyRecoveryEpoch,
		Distribution:           m.distribution,
		Shard:                  m.shard,
		AllocationGeneration:   m.binding.AllocationGeneration,
		ShardIncarnation:       m.binding.ShardIncarnation,
		GroupID:                m.binding.GroupID,
		ReplicaSetVersion:      membership,
		ActivePolicyGeneration: m.state.Binding.ActivePolicyGeneration,
		ProtectionEpoch:        m.state.Binding.ProtectionEpoch,
		RoutingVersion:         m.state.Binding.RoutingVersion,
		RouteGeneration:        m.state.Binding.RouteGeneration,
		Tenant:                 command.Tenant,
		ClientID:               command.ClientID,
		ClientEpoch:            command.ClientEpoch,
		ClientSequence:         command.ClientSequence,
		Fingerprint:            command.Fingerprint,
		RetryHome:              command.RetryHome,
		AppliedSequence:        control.LastAppliedIndex,
		ResultCode:             resultCode,
		ResultFormat:           ResultFormatTransaction,
		Storage:                replication.CompletionInline,
		ResultLength:           transactionCompletionResultBytes,
		ResultDigest:           resultDigest,
		InlineResult:           result[:],
	})
}
