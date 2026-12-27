package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"math"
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
		return transactionConflict(plan), nil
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
		return transactionConflict(plan), nil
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
		return transactionConflict(plan), nil
	}
	if !found && transactionAbsentSettlesBelowFloor(control, state.TransactionReclaimFloor) {
		// The control can never exist again: the transition holds without
		// a witness and settles as applied, writing nothing.
		plan.command.resultCode = ResultApplied
		return plan, nil
	}
	if !direct && creation != !found {
		return transactionConflict(plan), nil
	}
	if !direct && !creation && (existing.ID != control.ID || existing.Role != control.Role ||
		existing.Revision != control.ExpectedRevision) {
		return transactionConflict(plan), nil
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
	case distributedtxn.ReplicatedAbortReleaseTarget, distributedtxn.ReplicatedApplyReleaseTarget:
		if control.Operation == distributedtxn.ReplicatedAbortReleaseTarget && control.ExpectedRevision == 0 {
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
