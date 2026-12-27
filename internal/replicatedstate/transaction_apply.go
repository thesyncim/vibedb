package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
)

var ErrTransactionIntentActive = errors.New("replicatedstate: transaction intent is active")

// TransactionIntentActiveError is a read refused by one transaction's
// intent. Owner is the intent's transaction ID, so the reader can go
// straight to that transaction's record instead of searching for it. It
// matches ErrTransactionIntentActive.
type TransactionIntentActiveError struct {
	Owner distributedtxn.ID
}

func (e *TransactionIntentActiveError) Error() string {
	return fmt.Sprintf("%s (owner %x)", ErrTransactionIntentActive.Error(), e.Owner[:])
}

func (e *TransactionIntentActiveError) Is(target error) bool {
	return target == ErrTransactionIntentActive
}

// TransactionIntentOwner returns the owner err names when err is a read
// refused by one known transaction's intent.
func TransactionIntentOwner(err error) (distributedtxn.ID, bool) {
	var active *TransactionIntentActiveError
	if err == nil || !errors.As(err, &active) || active.Owner == (distributedtxn.ID{}) {
		return distributedtxn.ID{}, false
	}
	return active.Owner, true
}

// ErrCommitBelowPrepare refuses an apply-release whose commit timestamp is
// below the participant's prepare timestamp.
var ErrCommitBelowPrepare = errors.New("replicatedstate: commit timestamp below prepare timestamp")

type transactionRowMutation struct {
	key    []byte
	value  []byte
	delete bool
}

type transactionStateDelta struct {
	controls     int64
	active       int64
	payloadRows  int64
	intentRows   int64
	residentByte int64
	// reclaimFloor is the reclaim floor this plan's reclaimed controls
	// require: one past the greatest begin wall among them, or zero.
	reclaimFloor int64
}

type transactionCommandPlan struct {
	intentScratch *intentWorkspace
	command       commandPlan
	delta         transactionStateDelta
	rows          []transactionRowMutation
	// entryClock is the commit clock the entry applies at; a yes prepare vote
	// records it as the participant's prepare timestamp.
	entryClock hlc.Timestamp
	// commitTimestamp is the transaction commit timestamp a commit
	// apply-release publishes at; the entry's commit clock is raised to it.
	commitTimestamp hlc.Timestamp
	// holdAdd is the prepare timestamp of a target this plan moves into the
	// prepared state, and holdRelease that of a target it moves out of it.
	// Only a published plan applies them to the machine's prepared holds.
	holdAdd     hlc.Timestamp
	holdRelease hlc.Timestamp
	// drainVote marks a direct apply whose no vote is decided only by the
	// group's draining route gate. Apply records the vote as usual; leader
	// admission refuses it before proposal (ErrRouteGateDraining) so a held
	// drain's applied cut does not advance under ordinary write traffic.
	drainVote bool
}

func (m *Machine) planTransactionCommand(
	command replication.CommandView,
	applied uint64,
	state State,
	systemSnapshot pointSnapshot,
	relationSnapshots relationPointSnapshots,
	entryClock hlc.Timestamp,
	scratch *commandPlanScratch,
	intents *intentWorkspace,
	batchExcluded ...map[[transactionControlStorageKeyBytes]byte]struct{},
) (transactionCommandPlan, error) {
	var excluded map[[transactionControlStorageKeyBytes]byte]struct{}
	if len(batchExcluded) != 0 {
		excluded = batchExcluded[0]
	}
	plan := transactionCommandPlan{command: commandPlan{
		command: command, dataChainDigest: state.DataChainDigest,
	}, entryClock: entryClock, intentScratch: intents}
	if scratch != nil {
		clear(scratch.transactionRows)
		scratch.transactionRows = scratch.transactionRows[:0]
		plan.rows = scratch.transactionRows[:0]
	}
	if command.Kind() != replication.CommandTransaction {
		return transactionCommandPlan{}, ErrStateCorrupt
	}
	if !m.mutableBindingMatchesState(command, state) {
		plan.command.resultCode = ResultStaleFence
		return plan, nil
	}
	var controlView distributedtxn.ReplicatedCommandView
	var err error
	if scratch != nil {
		controlView, err = distributedtxn.OpenReplicatedCommandInto(
			command.TransactionBytes(), scratch.ensureTransactionCommandScopes(),
		)
	} else {
		controlView, err = distributedtxn.OpenReplicatedCommand(command.TransactionBytes())
	}
	if err != nil {
		return transactionCommandPlan{}, ErrTransactionStateCorrupt
	}
	control := controlView.Command()
	plan.command.stagesRows = m.transactionStagesRows(control.Operation)
	commandDigest := LogicalCommandDigest(command)
	if control.Operation == distributedtxn.ReplicatedBeginPrepareCoordinator ||
		control.Operation == distributedtxn.ReplicatedBeginPrepareManifestCoordinator {
		return m.planCoordinatorBeginPrepare(
			plan, command, control, applied, state, commandDigest,
			systemSnapshot, relationSnapshots, excluded,
		)
	}
	storageKey, err := TransactionControlStorageKey(control.Role, control.ID)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	existing, found, err := transactionControlAtScratch(systemSnapshot, storageKey, scratch)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	if found && (control.ExecutionPinDigest != existing.ExecutionPinDigest ||
		control.ControllerEpoch < existing.ControllerEpoch) {
		plan.command.resultCode = ResultTransactionConflict
		plan.command.conflict = true
		return plan, nil
	}
	if found && control.ControllerEpoch > existing.ControllerEpoch {
		existing.ControllerEpoch = control.ControllerEpoch
	}
	if found && existing.LastOperation == control.Operation &&
		existing.LastExpectedRevision == control.ExpectedRevision &&
		existing.LastCommandDigest == commandDigest {
		plan.command.resultCode = existing.LastResultCode
		plan.command.exactDuplicate = true
		return plan, nil
	}
	if found && existing.LastOperation == control.Operation &&
		existing.LastExpectedRevision == control.ExpectedRevision {
		plan.command.resultCode = ResultTransactionConflict
		plan.command.conflict = true
		return plan, nil
	}
	direct := control.Operation == distributedtxn.ReplicatedApplySingleTarget
	creation := control.Operation == distributedtxn.ReplicatedStagePrepareTarget && !control.Page.Paged ||
		control.Operation == distributedtxn.ReplicatedStagePrepareTargetPage && control.Page.Index == 0 ||
		control.Operation == distributedtxn.ReplicatedBeginInteractiveCoordinator ||
		control.Operation == distributedtxn.ReplicatedAbortReleaseTarget &&
			control.ExpectedRevision == 0
	if found && control.Role == distributedtxn.ReplicatedRoleTarget && !direct &&
		!creation && existing.Paged != control.Page.Paged {
		// A paged control moves only by paged commands, and an unpaged one
		// only by unpaged commands.
		return transactionConflict(plan), nil
	}
	if direct && found && (existing.LastOperation != distributedtxn.ReplicatedApplySingleTarget ||
		distributedtxn.TargetState(existing.State) != distributedtxn.TargetReleased ||
		control.ExpectedRevision <= existing.Revision) {
		plan.command.resultCode = ResultTransactionConflict
		plan.command.conflict = true
		return plan, nil
	}
	if !found && transactionAbsentSettlesBelowFloor(control, state.TransactionReclaimFloor) {
		// The control can never exist again: the transition holds without
		// a witness and settles as applied, writing nothing.
		plan.command.resultCode = ResultApplied
		return plan, nil
	}
	if !direct && creation != !found {
		plan.command.resultCode = ResultTransactionConflict
		plan.command.conflict = true
		return plan, nil
	}
	if !direct && !creation && (existing.ID != control.ID || existing.Role != control.Role ||
		existing.Revision != control.ExpectedRevision) {
		plan.command.resultCode = ResultTransactionConflict
		plan.command.conflict = true
		return plan, nil
	}
	if !found && (creation || direct) && transactionBeginBelowFloor(control, state) {
		if control.Operation == distributedtxn.ReplicatedAbortReleaseTarget {
			// Every creation of this ID is already refused, so the fence
			// holds without a witness: it writes nothing and settles as
			// applied.
			plan.command.resultCode = ResultApplied
			return plan, nil
		}
		plan.command.resultCode = ResultTransactionReclaimed
		return plan, nil
	}
	ceiling := m.maxRetainedTransactions()
	neededSlots := uint64(0)
	if !found && (creation || direct) {
		neededSlots = 1
	}
	if neededSlots != 0 && state.TransactionControlCount >= ceiling {
		var previewBuf [maxRetiredTransactionReclaimPerApply]retiredTransactionEntry
		preview := m.selectRetiredTransactionReclaimCandidates(
			applied, state, neededSlots, storageKey, [transactionControlStorageKeyBytes]byte{}, excluded, maxRetiredTransactionReclaimPerApply, previewBuf[:0],
		)
		if state.TransactionControlCount-uint64(len(preview)) >= ceiling {
			plan.command.refusal = ErrAdmissionBound
			return plan, nil
		}
	}

	var planned transactionCommandPlan
	switch control.Operation {
	case distributedtxn.ReplicatedAppendManifestSegments:
		planned, err = m.planManifestSegmentsStage(
			plan, command, control, existing.TransactionControl, applied, commandDigest,
			storageKey, systemSnapshot,
		)
	case distributedtxn.ReplicatedCommitCoordinator,
		distributedtxn.ReplicatedAbortCoordinator,
		distributedtxn.ReplicatedRetireCoordinator:
		planned, err = m.planCoordinatorTransition(
			plan, control, existing.TransactionControl, applied, commandDigest,
			storageKey, systemSnapshot,
		)
	case distributedtxn.ReplicatedBeginInteractiveCoordinator:
		planned, err = m.planInteractiveCoordinatorBegin(
			plan, command, control, applied, commandDigest, storageKey,
		)
	case distributedtxn.ReplicatedHeartbeatInteractiveCoordinator,
		distributedtxn.ReplicatedPushAbortCoordinator:
		planned, err = m.planInteractiveCoordinatorLease(
			plan, control, existing.TransactionControl, applied, commandDigest,
			storageKey, systemSnapshot,
		)
	case distributedtxn.ReplicatedStagePrepareTarget, distributedtxn.ReplicatedStagePrepareTargetPage:
		if control.Page.Paged {
			planned, err = m.planTargetStagePage(
				plan, command, control, existing.TransactionControl, found, applied,
				commandDigest, storageKey, systemSnapshot, relationSnapshots,
				control.Operation == distributedtxn.ReplicatedStagePrepareTarget,
			)
			break
		}
		planned, err = m.planTargetStagePrepared(
			plan, command, control, applied, commandDigest, storageKey,
			systemSnapshot, relationSnapshots,
		)
	case distributedtxn.ReplicatedApplyReleaseTargetPage, distributedtxn.ReplicatedAbortReleaseTargetPage:
		planned, err = m.planTargetReleasePage(
			plan, command, control, existing.TransactionControl, applied,
			commandDigest, storageKey, systemSnapshot, relationSnapshots,
		)
	case distributedtxn.ReplicatedApplySingleTarget:
		planned, err = m.planSingleTargetApply(
			plan, command, control, applied, commandDigest, storageKey,
			systemSnapshot, relationSnapshots, existing.TransactionControl, found, scratch,
		)
	case distributedtxn.ReplicatedAbortReleaseTarget:
		if control.ExpectedRevision == 0 {
			planned, err = m.planTargetAbortFence(
				plan, control, applied, commandDigest, storageKey,
			)
		} else if control.Page.Paged {
			planned, err = m.planTargetReleasePage(
				plan, command, control, existing.TransactionControl, applied,
				commandDigest, storageKey, systemSnapshot, relationSnapshots,
			)
		} else {
			planned, err = m.planTargetTransition(
				plan, command, control, existing.TransactionControl, applied,
				commandDigest, storageKey, systemSnapshot, relationSnapshots,
			)
		}
	case distributedtxn.ReplicatedApplyReleaseTarget:
		if control.Page.Paged {
			planned, err = m.planTargetReleasePage(
				plan, command, control, existing.TransactionControl, applied,
				commandDigest, storageKey, systemSnapshot, relationSnapshots,
			)
			break
		}
		planned, err = m.planTargetTransition(
			plan, command, control, existing.TransactionControl, applied,
			commandDigest, storageKey, systemSnapshot, relationSnapshots,
		)
	default:
		return transactionCommandPlan{}, ErrTransactionStateCorrupt
	}
	if err != nil {
		return transactionCommandPlan{}, err
	}
	if planned.drainVote && control.Operation == distributedtxn.ReplicatedBeginInteractiveCoordinator {
		// A begin refused by the drain keeps no state, reclaim included.
		return planned, nil
	}
	if err := m.attachRetiredTransactionReclaim(
		&planned, applied, state, neededSlots, storageKey, [transactionControlStorageKeyBytes]byte{}, systemSnapshot, excluded,
	); err != nil {
		return transactionCommandPlan{}, err
	}
	if neededSlots != 0 && planned.command.refusal == nil && !planned.command.conflict &&
		!planned.command.exactDuplicate && planned.command.resultCode != ResultStaleFence {
		if int64(state.TransactionControlCount)+planned.delta.controls > int64(ceiling) {
			planned.command.refusal = ErrAdmissionBound
			planned.rows = nil
			planned.delta = transactionStateDelta{}
			return planned, nil
		}
	}
	return planned, nil
}

// ResultTransactionReclaimed refuses a command that would create a
// transaction control when its begin wall is below the group's reclaim floor:
// the group may already have reclaimed that transaction's control, so
// creating it again could resurrect state. The refusal records nothing and is
// retryable with a new transaction. For a one-round direct apply retried
// after an unknown outcome it means the outcome is unknown: the first attempt
// may have applied and been reclaimed since.
const ResultTransactionReclaimed uint32 = 22

// transactionStagesRows reports whether State.ContentApplied counts a
// transaction entry whose fence is current. The answer uses the operation and
// the route gate alone: how a prepare votes, or whether a release finds its
// transaction, depends on rows, and replicas whose rows differ must still
// agree here.
//
// A prepare counts unless a drain refuses it. A committing release always
// counts, whatever the drain state: a transaction prepared before the drain
// began may still release its rows during it, and an image cut before that
// release lacks them. A duplicate release counts too; it can only make a
// schema change start over from a later cut.
func (m *Machine) transactionStagesRows(operation distributedtxn.ReplicatedOperation) bool {
	switch operation {
	case distributedtxn.ReplicatedBeginPrepareCoordinator,
		distributedtxn.ReplicatedBeginPrepareManifestCoordinator,
		distributedtxn.ReplicatedStagePrepareTarget,
		distributedtxn.ReplicatedStagePrepareTargetPage,
		distributedtxn.ReplicatedApplySingleTarget:
		return !m.routeGate.Draining()
	case distributedtxn.ReplicatedApplyReleaseTarget,
		distributedtxn.ReplicatedApplyReleaseTargetPage:
		return true
	}
	return false
}

// transactionBeginBelowFloor reports that a command that would create a
// control carries a begin wall below the group's reclaim floor.
//
// Every creation carries a begin, an issuer-lane direct apply included: its
// begin is stamped into the request ID when the request is first issued, so
// a lane retry that outlives its lane control's retention is refused here
// rather than applied a second time. A lane control keeps the largest begin
// applied through it, so reclaiming it fences every request it served.
//
// A begin wall is a gateway's clock reading and is compared only with other
// begin walls: the group's own entry clock plays no part, so a group whose
// clock lags refuses nothing an honest gateway sends.
func transactionBeginBelowFloor(control distributedtxn.ReplicatedCommand, state State) bool {
	return control.BeginWall < state.TransactionReclaimFloor
}

func (m *Machine) planTargetAbortFence(
	plan transactionCommandPlan,
	control distributedtxn.ReplicatedCommand,
	applied uint64,
	commandDigest replication.Digest,
	controlKey [transactionControlStorageKeyBytes]byte,
) (transactionCommandPlan, error) {
	controlBytes, err := TransactionControlResidentBytes(0)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	durableControl := TransactionControl{
		ID: control.ID, Role: distributedtxn.ReplicatedRoleTarget,
		State: uint8(distributedtxn.TargetReleased), Revision: 1,
		ControllerEpoch: control.ControllerEpoch, ExecutionPinDigest: control.ExecutionPinDigest,
		PayloadKind:      control.PayloadKind,
		PayloadDigest:    control.Target.MutationDigest,
		CoordinatorGroup: replication.ID128(control.Target.CoordinatorGroup),
		CoordinatorShardIncarnation: replication.ID128(
			control.Target.CoordinatorShardIncarnation,
		),
		CoordinatorAllocation: control.Target.CoordinatorAllocation,
		MutationDigest:        control.Target.MutationDigest,
		TargetOrdinal:         control.Target.TargetOrdinal,
		CancellationWitness:   true,
		BeginWall:             control.BeginWall,
		ResidentControlBytes:  controlBytes,
		LastOperation:         control.Operation,
		LastExpectedRevision:  0,
		LastCommandDigest:     commandDigest,
		LastResultCode:        ResultApplied,
		LastAppliedIndex:      applied,
	}
	encoded, err := AppendTransactionControl(nil, durableControl)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	plan.rows = append(plan.rows, newTransactionPut(controlKey[:], encoded))
	plan.delta = transactionStateDelta{controls: 1, residentByte: int64(controlBytes)}
	plan.command.resultCode = ResultApplied
	return plan, nil
}

func transactionControlAt(
	snapshot pointSnapshot,
	key [transactionControlStorageKeyBytes]byte,
) (TransactionControlView, bool, error) {
	return transactionControlAtScratch(snapshot, key, nil)
}

func transactionControlAtScratch(
	snapshot pointSnapshot,
	key [transactionControlStorageKeyBytes]byte,
	scratch *commandPlanScratch,
) (TransactionControlView, bool, error) {
	var dst []byte
	if scratch != nil {
		dst = scratch.transactionControlRead[:0]
	}
	raw, found, err := snapshot.appendRaw(dst, key[:])
	if scratch != nil {
		scratch.transactionControlRead = raw
	}
	if err != nil || !found {
		return TransactionControlView{}, found, err
	}
	var view TransactionControlView
	if scratch != nil {
		view, err = OpenTransactionControlInto(raw, scratch.ensureTransactionControlScopes())
	} else {
		view, err = OpenTransactionControl(raw)
	}
	if err != nil {
		return TransactionControlView{}, false, err
	}
	want, err := view.StorageKey()
	if err != nil || want != key {
		return TransactionControlView{}, false, ErrTransactionStateCorrupt
	}
	return view, true, nil
}

func (m *Machine) planCoordinatorBeginPrepare(
	plan transactionCommandPlan,
	command replication.CommandView,
	control distributedtxn.ReplicatedCommand,
	applied uint64,
	state State,
	commandDigest replication.Digest,
	systemSnapshot pointSnapshot,
	relationSnapshots relationPointSnapshots,
	batchExcluded map[[transactionControlStorageKeyBytes]byte]struct{},
) (transactionCommandPlan, error) {
	if replication.ID128(control.Target.CoordinatorGroup) != command.GroupID ||
		replication.ID128(control.Target.CoordinatorShardIncarnation) != command.ShardIncarnation ||
		control.Target.CoordinatorAllocation != command.AllocationGeneration {
		plan.command.resultCode = ResultStaleFence
		return plan, nil
	}
	if err := distributedtxn.ValidateReplicatedCoordinatorAuthorityWitnesses(
		control.Payload,
	); err != nil {
		plan.command.refusal = ErrAdmissionBound
		return plan, nil
	}
	authorityWitness := m.transactionRouteAuthorityWitness(command)
	if authorityWitness == (distributedtxn.AuthorityWitness{}) {
		return transactionCommandPlan{}, ErrTransactionStateCorrupt
	}
	coordinatorKey, _ := TransactionControlStorageKey(
		distributedtxn.ReplicatedRoleCoordinator, control.ID,
	)
	targetKey, _ := TransactionControlStorageKey(
		distributedtxn.ReplicatedRoleTarget, control.ID,
	)
	coordinator, coordinatorFound, err := transactionControlAt(systemSnapshot, coordinatorKey)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	target, targetFound, err := transactionControlAt(systemSnapshot, targetKey)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	if coordinatorFound || targetFound {
		targetStage := distributedtxn.ReplicatedStagePrepareTarget
		if control.Page.Paged {
			targetStage = distributedtxn.ReplicatedStagePrepareTargetPage
		}
		if coordinatorFound && targetFound &&
			coordinator.LastOperation == control.Operation &&
			coordinator.LastExpectedRevision == 0 &&
			coordinator.LastCommandDigest == commandDigest &&
			target.LastOperation == targetStage &&
			target.LastExpectedRevision == 0 &&
			target.LastCommandDigest == commandDigest &&
			target.Paged == control.Page.Paged &&
			(control.Page.Paged || coordinator.PrepareResultCode == target.PrepareResultCode) {
			plan.command.resultCode = coordinator.PrepareResultCode
			plan.command.exactDuplicate = true
			return plan, nil
		}
		return transactionConflict(plan), nil
	}
	if transactionBeginBelowFloor(control, state) {
		plan.command.resultCode = ResultTransactionReclaimed
		return plan, nil
	}
	if m.routeGate.Draining() && control.BeginWall < math.MaxInt64 {
		// A coordinator is an active control until its retirement, so a begin
		// that applies during a drain must not create one: the drain's
		// operation (schema DDL, topology step) already relies on there being
		// none. Raising the reclaim floor past this begin refuses it for good
		// without keeping a record: a later copy of the same begin is refused
		// after the drain ends too, the transaction can never commit, and every
		// abort-side transition of it settles as applied. The requester runs the
		// statement again under a new begin.
		plan.delta.reclaimFloor = control.BeginWall + 1
		plan.command.resultCode = ResultTransactionReclaimed
		return plan, nil
	}
	ceiling := m.maxRetainedTransactions()
	if state.TransactionControlCount > ceiling-2 {
		var previewBuf [maxRetiredTransactionReclaimPerApply]retiredTransactionEntry
		preview := m.selectRetiredTransactionReclaimCandidates(
			applied, state, 2, coordinatorKey, targetKey, batchExcluded, maxRetiredTransactionReclaimPerApply, previewBuf[:0],
		)
		if state.TransactionControlCount-uint64(len(preview)) > ceiling-2 {
			plan.command.refusal = ErrAdmissionBound
			return plan, nil
		}
	}
	wantTarget := distributedtxn.TransactionTargetRef{
		Distribution:         command.Distribution,
		Shard:                command.Shard,
		RoutingVersion:       command.RoutingVersion,
		AllocationGeneration: command.AllocationGeneration,
		OwnershipEpoch:       command.OwnershipEpoch,
		AuthorityWitness:     authorityWitness,
		MutationDigest:       control.Target.MutationDigest,
		State:                distributedtxn.TargetStaged,
	}
	present, matches, err := distributedtxn.ReplicatedCoordinatorBindsTarget(
		control.Payload, uint64(control.Target.TargetOrdinal), wantTarget,
	)
	if err != nil {
		return transactionCommandPlan{}, ErrTransactionStateCorrupt
	}
	if present && !matches {
		plan.command.refusal = ErrAdmissionBound
		return plan, nil
	}

	targetControl := distributedtxn.ReplicatedCommand{
		Role:               distributedtxn.ReplicatedRoleTarget,
		Operation:          distributedtxn.ReplicatedStagePrepareTarget,
		ID:                 control.ID,
		PayloadKind:        distributedtxn.ReplicatedPayloadTargetStage,
		Target:             control.Target,
		ControllerEpoch:    control.ControllerEpoch,
		ExecutionPinDigest: control.ExecutionPinDigest,
		BeginWall:          control.BeginWall,
	}
	targetControl.Target.TargetOrdinal = 0
	var targetPlan transactionCommandPlan
	if control.Page.Paged {
		// The coordinator record and the target's staged page 0 become
		// durable in one entry, so every staged page has a durable owner
		// that can drive its abort.
		targetControl.Operation = distributedtxn.ReplicatedStagePrepareTargetPage
		targetControl.Page = distributedtxn.TargetPage{Paged: true}
		targetPlan, err = m.planTargetStagePage(
			transactionCommandPlan{command: plan.command, entryClock: plan.entryClock, intentScratch: plan.intentScratch}, command,
			targetControl, TransactionControl{}, false, applied, commandDigest, targetKey,
			systemSnapshot, relationSnapshots, false,
		)
	} else {
		targetPlan, err = m.planTargetStagePrepared(
			transactionCommandPlan{command: plan.command, entryClock: plan.entryClock, intentScratch: plan.intentScratch}, command,
			targetControl, applied, commandDigest, targetKey,
			systemSnapshot, relationSnapshots,
		)
	}
	if err != nil {
		return transactionCommandPlan{}, err
	}
	if targetPlan.command.resultCode == ResultTransactionConflict {
		return transactionConflict(plan), nil
	}
	if targetPlan.command.resultCode != ResultApplied &&
		!transactionRejectedVote(targetPlan.command.resultCode) &&
		targetPlan.command.resultCode != ResultWrongShard {
		return transactionCommandPlan{}, ErrTransactionStateCorrupt
	}
	targetOrdinal := uint64(control.Target.TargetOrdinal)
	prepareResult := targetPlan.command.resultCode
	var coordinatorPlan transactionCommandPlan
	switch control.Operation {
	case distributedtxn.ReplicatedBeginPrepareCoordinator:
		coordinatorPlan, err = m.planInlineCoordinatorStage(
			plan, command, control, applied, commandDigest, coordinatorKey,
			targetOrdinal, prepareResult,
		)
	case distributedtxn.ReplicatedBeginPrepareManifestCoordinator:
		coordinatorPlan, err = m.planManifestCoordinatorStage(
			plan, command, control, applied, commandDigest, coordinatorKey,
			targetOrdinal, prepareResult,
		)
	default:
		return transactionCommandPlan{}, ErrTransactionStateCorrupt
	}
	if err != nil {
		return transactionCommandPlan{}, err
	}
	coordinatorPlan.rows = append(coordinatorPlan.rows, targetPlan.rows...)
	coordinatorPlan.holdAdd = targetPlan.holdAdd
	coordinatorPlan.delta.controls += targetPlan.delta.controls
	coordinatorPlan.delta.active += targetPlan.delta.active
	coordinatorPlan.delta.payloadRows += targetPlan.delta.payloadRows
	coordinatorPlan.delta.intentRows += targetPlan.delta.intentRows
	coordinatorPlan.delta.residentByte += targetPlan.delta.residentByte
	wantActive := int64(1)
	if targetPlan.command.resultCode == ResultApplied {
		wantActive = 2
	}
	if coordinatorPlan.delta.controls != 2 || coordinatorPlan.delta.active != wantActive {
		return transactionCommandPlan{}, ErrTransactionStateCorrupt
	}
	coordinatorPlan.command.resultCode = prepareResult
	if err := m.attachRetiredTransactionReclaim(
		&coordinatorPlan, applied, state, 2, coordinatorKey, targetKey, systemSnapshot, batchExcluded,
	); err != nil {
		return transactionCommandPlan{}, err
	}
	if int64(state.TransactionControlCount)+coordinatorPlan.delta.controls > int64(ceiling) {
		coordinatorPlan.command.refusal = ErrAdmissionBound
		coordinatorPlan.rows = nil
		coordinatorPlan.delta = transactionStateDelta{}
		return coordinatorPlan, nil
	}
	return coordinatorPlan, nil
}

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
	if descriptorErr == nil && existing.ManifestNextPage <= descriptor.SegmentCount {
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

// planSingleTargetApply is the one-consensus-round transaction kernel.
// The command identity, user mutations, deterministic result, and compact
// retry witness become durable in one state-machine transaction. Unlike the
// distributed lane it never installs intents or retained mutation payloads.
func (m *Machine) planSingleTargetApply(
	plan transactionCommandPlan,
	command replication.CommandView,
	control distributedtxn.ReplicatedCommand,
	applied uint64,
	commandDigest replication.Digest,
	controlKey [transactionControlStorageKeyBytes]byte,
	snapshot pointSnapshot,
	relationSnapshots relationPointSnapshots,
	existing TransactionControl,
	found bool,
	scratch *commandPlanScratch,
) (transactionCommandPlan, error) {
	controlBytes, err := TransactionControlResidentBytes(len(control.Target.IntentScopes))
	if err != nil {
		return transactionCommandPlan{}, fmt.Errorf("%w: size direct control", err)
	}
	var payloads []TransactionRelationPayloadView
	if scratch == nil {
		payloads = make([]TransactionRelationPayloadView, 0, replication.MaxRelationsPerBundle)
	} else {
		if scratch.transactionPayloadsUsed > 0 {
			clear(scratch.transactionPayloads[:scratch.transactionPayloadsUsed])
			scratch.transactionPayloadsUsed = 0
		}
		payloads = scratch.transactionPayloads[:0]
	}
	blocked := false
	relations := command.RelationBatches()
	relationOrdinal := 0
	for relations.Next() {
		if relationOrdinal >= replication.MaxRelationsPerBundle {
			return transactionCommandPlan{}, ErrAdmissionBound
		}
		batch := relations.Batch()
		var (
			blockedNow bool
			blockErr   error
		)
		if batch.IsCompact() {
			blockedNow, blockErr = m.transactionBatchBlockedCompact(snapshot, batch)
		} else {
			blockedNow, blockErr = transactionBatchBlocked(snapshot, batch)
		}
		if blockErr != nil {
			return transactionCommandPlan{}, fmt.Errorf("%w: check direct intent", blockErr)
		} else if blockedNow {
			blocked = true
		}
		var payload TransactionRelationPayloadView
		if batch.IsCompact() {
			payload = TransactionRelationPayloadView{ID: control.ID, Relation: batch.Relation, Batch: batch}
		} else {
			var destination []byte
			if scratch != nil {
				destination = scratch.transactionRelationRecord[relationOrdinal][:0]
			}
			row, appendErr := AppendTransactionRelationPayload(destination, control.ID, batch)
			if appendErr != nil {
				return transactionCommandPlan{}, fmt.Errorf("%w: encode direct relation", appendErr)
			}
			if scratch != nil {
				scratch.transactionRelationRecord[relationOrdinal] = row
				if relationOrdinal+1 > scratch.transactionRelationUsed {
					scratch.transactionRelationUsed = relationOrdinal + 1
				}
			}
			var openErr error
			payload, openErr = OpenTransactionRelationPayload(row)
			if openErr != nil {
				return transactionCommandPlan{}, fmt.Errorf("%w: reopen direct relation", openErr)
			}
		}
		payloads = append(payloads, payload)
		if scratch != nil && len(payloads) > scratch.transactionPayloadsUsed {
			scratch.transactionPayloadsUsed = len(payloads)
		}
		relationOrdinal++
	}
	// A direct apply that arrives while the route gate is draining keeps
	// ResultIndexConflict, the no vote a prepare casts: it would publish rows
	// the drain has stopped admitting.
	resultCode := uint32(ResultIndexConflict)
	var affectedRows int64
	rangeCode := uint32(ResultApplied)
	if !blocked && !m.routeGate.Draining() && len(control.Payload) != 0 {
		// Range checks (read-span validation) decide before any mutation.
		if rangeCode, err = m.planTransactionRangeChecks(
			command, control.Payload, snapshot, relationSnapshots,
		); err != nil {
			return transactionCommandPlan{}, fmt.Errorf("%w: range check", err)
		}
	}
	if blocked {
		resultCode = ResultIntentBusy
	} else if m.routeGate.Draining() {
		plan.drainVote = true
	} else if rangeCode != ResultApplied {
		resultCode = rangeCode
	} else {
		changes, spans, digest, rows, code, planErr := m.planStoredTransactionMutations(
			command, payloads, plan.command.dataChainDigest, relationSnapshots, scratch,
		)
		if planErr != nil {
			return transactionCommandPlan{}, planErr
		}
		if code != ResultApplied && !transactionRejectedVote(code) && code != ResultWrongShard {
			return transactionCommandPlan{}, fmt.Errorf(
				"%w: direct participant result %d", ErrTransactionStateCorrupt, code,
			)
		}
		resultCode = code
		if code == ResultApplied {
			plan.command.changes = changes
			plan.command.relations = spans
			plan.command.dataChainDigest = digest
			affectedRows = rows
		} else if scratch != nil && scratch.hasRefusal {
			plan.command.refusalDetail = scratch.refusal
			plan.command.hasRefusalDetail = true
		} else if scratch == nil && m.hasLastRefusal {
			plan.command.refusalDetail = m.lastRefusal
			plan.command.hasRefusalDetail = true
		}
	}
	durableControl := TransactionControl{
		ID: control.ID, Role: control.Role,
		State: uint8(distributedtxn.TargetReleased), Revision: control.ExpectedRevision,
		ControllerEpoch: control.ControllerEpoch, ExecutionPinDigest: control.ExecutionPinDigest,
		BeginWall:   max(existing.BeginWall, control.BeginWall),
		PayloadKind: control.PayloadKind, PayloadDigest: control.Target.MutationDigest,
		// Range checks count as payload, so a check-only command has a
		// nonzero payload like any other target.
		PayloadBytes:                transactionCanonicalRelationBytes(command) + uint64(len(control.Payload)),
		PayloadCount:                uint64(command.MutationCount()) + uint64(rangeCheckCount(control.Payload)),
		PayloadRelationCount:        transactionPayloadRelationCount(command, control.Payload),
		CoordinatorGroup:            replication.ID128(control.Target.CoordinatorGroup),
		CoordinatorShardIncarnation: replication.ID128(control.Target.CoordinatorShardIncarnation),
		CoordinatorAllocation:       control.Target.CoordinatorAllocation,
		MutationDigest:              control.Target.MutationDigest,
		BucketBits:                  control.Target.BucketBits, IntentScopes: control.Target.IntentScopes,
		AffectedRows: affectedRows, AffectedRowsValid: resultCode == ResultApplied,
		PrepareResultCode: resultCode, PrepareCommandDigest: commandDigest,
		ResidentControlBytes: controlBytes,
		LastOperation:        control.Operation, LastExpectedRevision: control.ExpectedRevision,
		LastCommandDigest: commandDigest, LastResultCode: resultCode, LastAppliedIndex: applied,
	}
	var controlDestination []byte
	if scratch != nil {
		controlDestination = scratch.transactionControlRecord[:0]
	}
	encoded, err := AppendTransactionControl(controlDestination, durableControl)
	if err != nil {
		return transactionCommandPlan{}, fmt.Errorf("%w: encode direct result", err)
	}
	if scratch != nil {
		scratch.transactionControlRecord = encoded
		scratch.transactionControlKey = controlKey
		plan.rows = append(plan.rows, transactionRowMutation{
			key:   scratch.transactionControlKey[:],
			value: encoded,
		})
		scratch.transactionRows = plan.rows
	} else {
		plan.rows = append(plan.rows, newTransactionPut(controlKey[:], encoded))
	}
	plan.delta = transactionStateDelta{residentByte: int64(controlBytes)}
	if found {
		plan.delta.residentByte -= int64(existing.ResidentControlBytes)
	} else {
		plan.delta.controls = 1
	}
	plan.command.resultCode = resultCode
	return plan, nil
}

func (m *Machine) planTargetStagePrepared(
	plan transactionCommandPlan,
	command replication.CommandView,
	control distributedtxn.ReplicatedCommand,
	applied uint64,
	commandDigest replication.Digest,
	controlKey [transactionControlStorageKeyBytes]byte,
	snapshot pointSnapshot,
	relationSnapshots relationPointSnapshots,
) (transactionCommandPlan, error) {
	controlBytes, _ := TransactionControlResidentBytes(len(control.Target.IntentScopes))
	residentMutation, residentIntent := uint64(0), uint64(0)
	relationRows, intentRows := int64(0), int64(0)
	var payloadArena [replication.MaxRelationsPerBundle]TransactionRelationPayloadView
	payloads := payloadArena[:0]
	intents := plan.intentRows(command.MutationCount(), command.RelationCount())
	// A fused prepare that meets another transaction's intent votes no, as a
	// failed condition does. It never waits: the vote is decided here, at
	// apply, from the replicated intent rows alone. A prepare that arrives
	// while the group's route gate is draining votes no the same way, so a
	// drain never gains a prepared participant. A coordinator begin never
	// reaches here during a drain (planCoordinatorBeginPrepare).
	foreignIntent := m.routeGate.Draining()
	relations := command.RelationBatches()
relationLoop:
	for !foreignIntent && relations.Next() {
		batch := relations.Batch()
		relationRow, err := AppendTransactionRelationPayload(nil, control.ID, batch)
		if err != nil {
			return transactionCommandPlan{}, err
		}
		relationKey, _ := TransactionRelationPayloadStorageKey(control.ID, batch.Relation)
		plan.rows = append(
			plan.rows, newTransactionPut(relationKey[:], relationRow),
		)
		payload, openErr := OpenTransactionRelationPayload(relationRow)
		if openErr != nil {
			return transactionCommandPlan{}, openErr
		}
		payloads = append(payloads, payload)
		relationResident, _ := TransactionRelationPayloadResidentBytes(len(batch.MutationBytes()))
		if residentMutation > MaxTransactionResidentBytes-relationResident {
			return transactionCommandPlan{}, ErrAdmissionBound
		}
		residentMutation += relationResident
		relationRows++
		mutations := batch.Mutations()
		for mutations.Next() {
			view := mutations.Mutation()
			intentKey, fresh, err := intents.reserve(plan.rows, batch.Relation, view.Key)
			if err != nil {
				return transactionCommandPlan{}, err
			}
			if !fresh {
				continue
			}
			if raw, found, err := snapshot.appendRaw(nil, intentKey.slice()); err != nil {
				return transactionCommandPlan{}, err
			} else if found {
				intent, openErr := OpenTransactionIntentForKey(raw, batch.Relation, view.Key)
				if openErr != nil {
					return transactionCommandPlan{}, openErr
				}
				if intent.ID != control.ID {
					foreignIntent = true
					break relationLoop
				}
				return transactionCommandPlan{}, ErrTransactionStateCorrupt
			}
			if err := intents.put(&plan, intentKey.slice(), control.ID, batch.Relation, view.Key); err != nil {
				return transactionCommandPlan{}, err
			}
			intentBytes, _ := TransactionIntentResidentBytes(len(view.Key))
			if residentIntent > MaxTransactionResidentBytes-intentBytes {
				return transactionCommandPlan{}, ErrAdmissionBound
			}
			residentIntent += intentBytes
			intentRows++
		}
	}
	if uint64(controlBytes)+residentMutation+residentIntent > MaxTransactionResidentBytes {
		return transactionCommandPlan{}, ErrAdmissionBound
	}
	var changes []finalMutation
	var spans []plannedRelationChanges
	var digest [sha256.Size]byte
	resultCode := uint32(ResultIndexConflict)
	if !foreignIntent {
		var err error
		changes, spans, digest, _, resultCode, err = m.planStoredTransactionMutations(
			command, payloads, plan.command.dataChainDigest, relationSnapshots, nil,
		)
		if err != nil {
			return transactionCommandPlan{}, err
		}
	}
	if resultCode != ResultApplied && !transactionRejectedVote(resultCode) &&
		resultCode != ResultWrongShard {
		return transactionCommandPlan{}, fmt.Errorf(
			"%w: fused participant prepare result %d", ErrTransactionStateCorrupt, resultCode,
		)
	}
	var state distributedtxn.TargetState
	var revision uint64
	var finishPlan commandPlan
	if resultCode == ResultApplied {
		state, revision = distributedtxn.TargetPrepared, 2
		finishPlan = commandPlan{changes: changes, relations: spans, dataChainDigest: digest}
	} else {
		// A rejected vote, whether from a failed condition or a foreign
		// intent, retains only the compact control witness. No intent or
		// mutation row becomes durable, so cleanup needs no proposal.
		state, revision = distributedtxn.TargetReleased, 3
		plan.rows = plan.rows[:0]
		residentMutation, residentIntent = 0, 0
		relationRows, intentRows = 0, 0
	}
	durableControl := TransactionControl{
		ID: control.ID, Role: control.Role, State: uint8(state),
		Revision: revision, PayloadKind: control.PayloadKind,
		ControllerEpoch: control.ControllerEpoch, ExecutionPinDigest: control.ExecutionPinDigest,
		BeginWall:     control.BeginWall,
		PayloadDigest: control.Target.MutationDigest,
		PayloadBytes:  transactionCanonicalRelationBytes(command), PayloadCount: uint64(command.MutationCount()),
		PayloadRelationCount:        uint16(command.RelationCount()),
		CoordinatorGroup:            replication.ID128(control.Target.CoordinatorGroup),
		CoordinatorShardIncarnation: replication.ID128(control.Target.CoordinatorShardIncarnation),
		CoordinatorAllocation:       control.Target.CoordinatorAllocation,
		MutationDigest:              control.Target.MutationDigest,
		BucketBits:                  control.Target.BucketBits, IntentScopes: control.Target.IntentScopes,
		ResidentControlBytes: controlBytes, ResidentMutationBytes: residentMutation,
		ResidentIntentBytes:  residentIntent,
		PrepareResultCode:    resultCode,
		PrepareCommandDigest: commandDigest,
		LastOperation:        control.Operation, LastExpectedRevision: 0,
		LastCommandDigest: commandDigest, LastResultCode: resultCode,
		LastAppliedIndex: applied,
	}
	if resultCode == ResultApplied {
		durableControl.PrepareTimestamp = plan.entryClock
		plan.holdAdd = plan.entryClock
	}
	encoded, err := AppendTransactionControl(nil, durableControl)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	plan.rows = append(
		plan.rows, newTransactionPut(controlKey[:], encoded),
	)
	active := int64(1)
	if state == distributedtxn.TargetReleased {
		active = 0
	}
	plan.delta = transactionStateDelta{
		controls: 1, active: active, payloadRows: relationRows, intentRows: intentRows,
		residentByte: int64(uint64(controlBytes) + residentMutation + residentIntent),
	}
	plan.command.resultCode = resultCode
	if resultCode == ResultApplied {
		// Finishing publishes the user mutations and deletes their durable
		// intents/payloads atomically. A prepare that fits by itself can still
		// exceed the frozen transaction budget at finish. Refuse before storing
		// any prepared intent, while retaining the same exact apply limits.
		if err := m.checkPreparedRelease(command, plan, finishPlan); err != nil {
			return transactionCommandPlan{}, err
		}
	}
	return plan, nil
}

// checkPreparedRelease proves the eventual finish fits before voting yes.
// The control value has fixed width apart from its unchanged scope list.
func (m *Machine) checkPreparedRelease(command replication.CommandView, plan transactionCommandPlan, finish commandPlan) error {
	if len(plan.rows) == 0 {
		return ErrTransactionStateCorrupt
	}
	next, err := m.hypotheticalTransactionState(command, plan)
	if err != nil {
		return err
	}
	next.DataChainDigest = finish.dataChainDigest
	return m.checkPlannedCapacity(next, finish.changes, finish, capacityRows{rows: plan.rows, release: true})
}

func (m *Machine) planTargetTransition(
	plan transactionCommandPlan,
	command replication.CommandView,
	control distributedtxn.ReplicatedCommand,
	existing TransactionControl,
	applied uint64,
	commandDigest replication.Digest,
	controlKey [transactionControlStorageKeyBytes]byte,
	snapshot pointSnapshot,
	relationSnapshots relationPointSnapshots,
) (transactionCommandPlan, error) {
	// Apply-release and abort-release both finish a prepared yes vote and
	// release the target.
	applyRelease := control.Operation == distributedtxn.ReplicatedApplyReleaseTarget
	if distributedtxn.TargetState(existing.State) != distributedtxn.TargetPrepared ||
		existing.PrepareResultCode != ResultApplied {
		return transactionConflict(plan), nil
	}
	// Leaving the prepared state releases its hold, but only once the
	// transition is planned to publish: a refused plan keeps it.
	var releaseHold hlc.Timestamp
	if targetHoldsClosure(existing) {
		releaseHold = existing.PrepareTimestamp
	}
	if applyRelease && !control.CommitTimestamp.IsEmpty() {
		// A participant never publishes below its own prepare timestamp: that
		// commit would be visible at a time its prepare kept open.
		if existing.PrepareTimestamp.IsEmpty() ||
			control.CommitTimestamp.Less(existing.PrepareTimestamp) {
			// Admission refuses the proposal outright; a copy that reaches
			// the log through another leader leaves the participant unchanged.
			plan = transactionConflict(plan)
			plan.command.refusal = ErrCommitBelowPrepare
			return plan, nil
		}
		existing.CommitTimestamp = control.CommitTimestamp
		plan.commitTimestamp = control.CommitTimestamp
	}
	batches, err := loadTransactionRelationPayloads(
		snapshot, control.ID, existing.PayloadCount, existing.PayloadRelationCount,
	)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	if applyRelease {
		changes, spans, digest, affectedRows, code, err := m.planStoredTransactionMutations(
			command, batches, plan.command.dataChainDigest, relationSnapshots, nil,
		)
		if err != nil {
			return transactionCommandPlan{}, err
		}
		if code != ResultApplied {
			return transactionCommandPlan{}, fmt.Errorf(
				"%w: prepared transaction apply result %d", ErrTransactionStateCorrupt, code,
			)
		}
		plan.command.changes, plan.command.relations = changes, spans
		plan.command.dataChainDigest = digest
		existing.AffectedRows, existing.AffectedRowsValid = affectedRows, true
	}
	existing.State = uint8(distributedtxn.TargetReleased)
	existing.Revision += 2
	intents := plan.intentRows(int(existing.PayloadCount), len(batches))
	var relationRows int64
	for _, payload := range batches {
		key, _ := payload.StorageKey()
		plan.rows = append(plan.rows, newTransactionDelete(key[:]))
		relationRows++
		mutations := payload.Batch.Mutations()
		for mutations.Next() {
			if _, err := intents.remove(&plan, payload.Relation, mutations.Mutation().Key); err != nil {
				return transactionCommandPlan{}, err
			}
		}
	}
	removed := existing.ResidentMutationBytes + existing.ResidentIntentBytes
	existing.ResidentMutationBytes, existing.ResidentIntentBytes = 0, 0
	plan.delta.active = -1
	plan.delta.payloadRows = -relationRows
	plan.delta.residentByte = -int64(removed)
	stampTransactionWitness(&existing, control, commandDigest, applied, ResultApplied)
	encoded, err := AppendTransactionControl(nil, existing)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	plan.rows = append(
		plan.rows, newTransactionPut(controlKey[:], encoded),
	)
	plan.command.resultCode = ResultApplied
	plan.holdRelease = releaseHold
	return plan, nil
}

func loadTransactionRelationPayloads(
	snapshot pointSnapshot,
	id distributedtxn.ID,
	wantMutations uint64,
	wantRelations uint16,
) ([]TransactionRelationPayloadView, error) {
	if snapshot.value == nil && snapshot.live == nil || snapshot.overlay != nil || wantMutations == 0 ||
		wantMutations > replication.MaxMutations || wantRelations == 0 ||
		wantRelations > replication.MaxRelationsPerBundle {
		return nil, ErrTransactionStateCorrupt
	}
	var prefix [17]byte
	prefix[0] = transactionMutationPrefix
	copy(prefix[1:], id[:])
	rows := make([]TransactionRelationPayloadView, 0, wantRelations)
	seen := uint64(0)
	err := snapshot.rangePrefixRaw(prefix[:], func(key, value []byte) error {
		owned := bytes.Clone(value)
		view, err := OpenTransactionRelationPayload(owned)
		if err != nil || view.ID != id {
			return errors.Join(err, ErrTransactionStateCorrupt)
		}
		wantKey, _ := view.StorageKey()
		if !bytes.Equal(key, wantKey[:]) {
			return ErrTransactionStateCorrupt
		}
		if len(rows) != 0 && rows[len(rows)-1].Relation >= view.Relation ||
			len(rows) == int(wantRelations) {
			return ErrTransactionStateCorrupt
		}
		rows = append(rows, view)
		seen += uint64(view.Count)
		return nil
	})
	if err != nil || seen != wantMutations || len(rows) != int(wantRelations) {
		return nil, errors.Join(err, fmt.Errorf("%w: payload scan read %d/%d mutations across %d/%d relations",
			ErrTransactionStateCorrupt, seen, wantMutations, len(rows), wantRelations))
	}
	return rows, nil
}

func (m *Machine) planStoredTransactionMutations(
	command replication.CommandView,
	rows []TransactionRelationPayloadView,
	dataChain [sha256.Size]byte,
	snapshots relationPointSnapshots,
	scratch *commandPlanScratch,
) ([]finalMutation, []plannedRelationChanges, [sha256.Size]byte, int64, uint32, error) {
	if scratch != nil {
		scratch.begin()
	}
	m.canonicalMutations.begin(command, rows)
	if snapshots.count != uint16(len(m.relations)) {
		return nil, nil, dataChain, 0, 0, ErrInconsistentSnapshot
	}
	clear(m.bundlePlan)
	m.bundlePlan = m.bundlePlan[:0]
	clear(m.bundleRelations)
	m.bundleRelations = m.bundleRelations[:0]
	if command.IsCompactBatches() {
		m.rmbKeyArena = m.rmbKeyArena[:0]
		m.rmbValArena = m.rmbValArena[:0]
		m.rmbTimesArena = m.rmbTimesArena[:0]
		if need := command.MutationCount(); cap(m.rmbTimesArena) < need {
			m.rmbTimesArena = make([]hlc.StatementTimes, 0, need)
		}
	}
	var affectedRows int64
	for _, row := range rows {
		batch := row.Batch
		ordinal := int(batch.Relation) - 1
		if ordinal < 0 || ordinal >= len(m.relations) {
			return nil, nil, dataChain, 0, ResultUnknownRelation, nil
		}
		changes, batchAffectedRows, code, err := m.planMutations(
			&m.relations[ordinal], batch, snapshots.values[ordinal], scratch, false,
		)
		if err != nil {
			return nil, nil, dataChain, 0, 0, fmt.Errorf(
				"%w: plan transaction relation %d", err, batch.Relation,
			)
		}
		if code == ResultInvalidDocument || code == ResultTargetBound {
			// Invalid or relation-bounded mutation bytes are caller-data
			// failures with no SQL class of their own, not corrupt transaction
			// state; normalize them to the conflict vote before the prepare
			// persists it. Data refusals (key present, NOT NULL,
			// type, unique index) keep their own vote.
			code = ResultIndexConflict
		}
		if code != ResultApplied {
			return nil, nil, dataChain, 0, code, nil
		}
		if m.relations[ordinal].kind == RelationJSON {
			affectedRows, err = addMutationAffectedRows(affectedRows, batchAffectedRows)
			if err != nil {
				return nil, nil, dataChain, 0, 0, err
			}
		}
		if len(changes) == 0 {
			continue
		}
		start := len(m.bundlePlan)
		m.bundlePlan = append(m.bundlePlan, changes...)
		m.bundleRelations = append(m.bundleRelations, plannedRelationChanges{
			ordinal: uint16(ordinal), start: uint32(start), end: uint32(len(m.bundlePlan)),
		})
		var descriptors []mutationValueDescriptor
		if scratch != nil {
			descriptors = scratch.descriptors
		}
		dataChain, err = dataChainTransitionDigest(
			m.dataChainHash, dataChain, m.relations[ordinal].contract,
			m.bundlePlan[start:], descriptors,
		)
		if err != nil {
			return nil, nil, dataChain, 0, 0, err
		}
	}
	return m.bundlePlan, m.bundleRelations, dataChain, affectedRows, ResultApplied, nil
}

func lookupTransactionIntentOwner(
	snapshot pointSnapshot,
	relation replication.RelationID,
	key []byte,
) (distributedtxn.ID, bool, error) {
	var keyBuf [maxTransactionIntentKeyBytes]byte
	storageKey, err := AppendTransactionIntentStorageKey(keyBuf[:0], relation, key)
	if err != nil {
		return distributedtxn.ID{}, false, err
	}
	raw, found, err := snapshot.appendRaw(nil, storageKey[:])
	if err != nil || !found {
		return distributedtxn.ID{}, found, err
	}
	intent, err := OpenTransactionIntentForKey(raw, relation, key)
	if err != nil {
		return distributedtxn.ID{}, false, err
	}
	return intent.ID, true, nil
}

func transactionBatchBlocked(
	snapshot pointSnapshot,
	batch replication.RelationBatchView,
) (bool, error) {
	if batch.IsCompact() {
		return transactionBatchBlockedCompact(snapshot, batch)
	}
	mutations := batch.Mutations()
	for mutations.Next() {
		_, found, err := lookupTransactionIntentOwner(snapshot, batch.Relation, mutations.Mutation().Key)
		if err != nil || found {
			return found, err
		}
	}
	return false, nil
}

func (m *Machine) transactionBatchBlockedCompact(
	snapshot pointSnapshot,
	batch replication.RelationBatchView,
) (bool, error) {
	if m.rmbCursor == nil {
		m.rmbCursor = new(replication.CompactBatchCursor)
	}
	tail, err := m.rmbCursor.Open(batch.MutationBytes())
	if err != nil || len(tail) != 0 {
		return false, replication.ErrCompactBatchCorrupt
	}
	for {
		mv, ok, decErr := m.rmbCursor.NextMutationInto(m.rmbRowKey[:0], m.rmbRowVal[:0], &m.rmbRowTimes)
		if decErr != nil {
			return false, decErr
		}
		if !ok {
			return false, nil
		}
		m.rmbRowVal = mv.Value
		_, found, lookErr := lookupTransactionIntentOwner(snapshot, batch.Relation, mv.Key)
		if lookErr != nil || found {
			return found, lookErr
		}
	}
}

func transactionBatchBlockedCompact(
	snapshot pointSnapshot,
	batch replication.RelationBatchView,
) (bool, error) {
	cur := replication.AcquireCompactBatchCursor()
	defer replication.ReleaseCompactBatchCursor(cur)
	return transactionBatchBlockedWithCursor(snapshot, batch, cur)
}

func transactionBatchBlockedWithCursor(
	snapshot pointSnapshot,
	batch replication.RelationBatchView,
	cur *replication.CompactBatchCursor,
) (bool, error) {
	tail, err := cur.Open(batch.MutationBytes())
	if err != nil || len(tail) != 0 {
		return false, replication.ErrCompactBatchCorrupt
	}
	var keyBuf [replication.MaxMutationKeyBytes]byte
	var valBuf []byte
	var times hlc.StatementTimes
	for {
		mv, ok, decErr := cur.NextMutationInto(keyBuf[:0], valBuf[:0], &times)
		if decErr != nil {
			return false, decErr
		}
		if !ok {
			return false, nil
		}
		valBuf = mv.Value
		_, found, lookErr := lookupTransactionIntentOwner(snapshot, batch.Relation, mv.Key)
		if lookErr != nil || found {
			return found, lookErr
		}
	}
}

func stampTransactionWitness(
	control *TransactionControl,
	command distributedtxn.ReplicatedCommand,
	digest replication.Digest,
	applied uint64,
	result uint32,
) {
	control.LastOperation = command.Operation
	control.LastExpectedRevision = command.ExpectedRevision
	control.LastCommandDigest = digest
	control.LastResultCode = result
	control.LastAppliedIndex = applied
}

func transactionManifestStartDigest(
	coordinator []byte,
	pageZero []byte,
) distributedtxn.Digest {
	h := sha256.New()
	_, _ = h.Write(coordinator)
	_, _ = h.Write(pageZero)
	var digest distributedtxn.Digest
	h.Sum(digest[:0])
	return digest
}

func transactionCanonicalRelationBytes(command replication.CommandView) uint64 {
	total := uint64(0)
	relations := command.RelationBatches()
	for relations.Next() {
		batch := relations.Batch()
		if command.RelationCount() > 1 {
			total += 8
		}
		total += uint64(len(batch.MutationBytes()))
	}
	return total
}

func transactionConflict(plan transactionCommandPlan) transactionCommandPlan {
	plan.command.resultCode = ResultTransactionConflict
	plan.command.conflict = true
	return plan
}

func transactionPrepareResultOrApplied(result uint32) uint32 {
	if result == 0 {
		return ResultApplied
	}
	return result
}

func newTransactionPut(key, value []byte) transactionRowMutation {
	return transactionRowMutation{key: bytes.Clone(key), value: value}
}

func newTransactionDelete(key []byte) transactionRowMutation {
	return transactionRowMutation{key: bytes.Clone(key), delete: true}
}

func applyTransactionStateDelta(next *State, delta transactionStateDelta) error {
	if next == nil {
		return ErrStateCorrupt
	}
	apply := func(value *uint64, change int64) bool {
		if change < 0 {
			amount := uint64(-change)
			if *value < amount {
				return false
			}
			*value -= amount
			return true
		}
		amount := uint64(change)
		if *value > math.MaxUint64-amount {
			return false
		}
		*value += amount
		return true
	}
	if !apply(&next.TransactionControlCount, delta.controls) ||
		!apply(&next.ActiveTransactionCount, delta.active) ||
		!apply(&next.TransactionPayloadRows, delta.payloadRows) ||
		!apply(&next.TransactionIntentRows, delta.intentRows) ||
		!apply(&next.TransactionResidentBytes, delta.residentByte) ||
		delta.reclaimFloor < 0 {
		return fmt.Errorf("%w: transaction accounting", ErrStateCorrupt)
	}
	next.TransactionReclaimFloor = max(next.TransactionReclaimFloor, delta.reclaimFloor)
	return nil
}

// ErrRouteGateDraining is a leader-local pre-proposal refusal: the group's
// route gate is held by an exclusive drain and the direct apply would only
// record the drain's no vote. Nothing entered Raft; the proposer retries the
// same request after the drain ends.
var ErrRouteGateDraining = errors.New("replicatedstate: route gate is draining; command not proposed")
