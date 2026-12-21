package rebalance

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

var ErrReplicatedMove = errors.New("rebalance: replicated replica move conflicts with durable evidence")

// ErrReplicaMoveBaseUnavailable refuses to acknowledge a snapshot step whose
// base the controller could not bind right after the step. The step stays
// executing and its completion is not journaled: an acknowledged step without
// its base would leave nothing durable that holds the base. Exactly one of
// the two causes below accompanies it.
var ErrReplicaMoveBaseUnavailable = errors.New("rebalance: replica move snapshot base is not served by its target")

// ErrReplicaMoveTargetUnobserved: the target reported no installed state, as
// when it is unreachable. A later observation can bind the base.
var ErrReplicaMoveTargetUnobserved = errors.New("rebalance: replica move target reported no installed state")

// ErrReplicaMoveBaseReplaced: the target reports an installed base but serves
// no certificate of it, because a checkpoint already replaced its WAL base.
var ErrReplicaMoveBaseReplaced = errors.New("rebalance: replica move target no longer serves its installed base")

const (
	replicaMoveCursorReady uint64 = iota + 1
	replicaMoveCursorExecuting
	replicaMoveCursorApplied
)

// ReplicatedOperationJournal is the sole durable controller journal. The
// shipped implementation is gateway.ReplicatedCatalogAuthority, backed by the
// catalog RF3 group; the controller creates no local side journal or second
// consensus authority.
type ReplicatedOperationJournal interface {
	ReadOperation(context.Context, [32]byte) (gateway.ReplicatedOperationRecord, error)
	SubmitOperation(context.Context, gateway.ReplicatedOperationRecord) error
	PublishOperation(context.Context, uint64, gateway.ReplicatedOperationRecord) error
	DeleteOperation(context.Context, [32]byte, uint64) error
	RetryPending(context.Context) error
}

// ReplicatedOperationSetJournal atomically admits multiple independent move
// records into the catalog RF3 work directory. Execution remains a per-group
// saga; only admission is cross-group atomic.
type ReplicatedOperationSetJournal interface {
	SubmitOperationsIfDirectory(context.Context, []gateway.ReplicatedOperationRecord, [][32]byte) error
}

// ReplicatedMoveCut is one detached observation. SnapshotBase is the verified
// durable certificate recovered from the shard runtime after snapshot
// creation. It is never copied into the bounded catalog operation record.
type ReplicatedMoveCut struct {
	Observation
	SnapshotBase *replicatedstate.SnapshotBaseCertificate
}

// ReplicatedMoveObserver obtains the complete evidence cut for one exact
// operation identity. Command, transport, and snapshot wiring remain outside
// the controller core.
type ReplicatedMoveObserver interface {
	ObserveReplicaMove(
		context.Context, OperationID, gateway.ReplicatedOperationRecord, *Plan,
	) (ReplicatedMoveCut, error)
}

// ReplicatedMoveActionExecutor executes one idempotent action. OperationID and
// Action are the complete retry key. Returning nil means the action's durable
// effect has completed; an outcome-unknown crash can invoke the same tuple
// again safely.
type ReplicatedMoveActionExecutor interface {
	ExecuteReplicaMove(context.Context, OperationID, *Plan, ReplicatedMoveExecution) error
}

// ReplicatedMoveExecution is the exact, constant-size request witness passed to
// an executor. Reconcile's Action alone is not an idempotency key: membership
// commands depend on the observed replica-set version, and leader transfer is
// term-fenced. Proof also commits to the full snapshot-base digest when bound.
type ReplicatedMoveExecution struct {
	Action                Action
	PublicationApplied    uint64
	PublicationReplicaSet uint64
	LeaderTerm            uint64
	SnapshotBaseDigest    [32]byte
	// TransitionReceiptDigest is the predecessor receipt observed immediately
	// before a receipt-aware publication. It is zero only for the first
	// publication of an operation.
	TransitionReceiptDigest [32]byte
	// BaseReplacement is true when ActionCreateSnapshotBase is re-dispatched
	// because the target checkpointed away a prior snapshot base before the
	// controller could bind its certificate.
	BaseReplacement bool
	Proof           [32]byte
}

// OpenReplicatedMoveExecution verifies the already-journaled execution cut.
// A move-set publisher may combine siblings only after each one has frozen
// its own exact publication action; a fresh observation alone is not enough.
//
// TransitionReceiptDigest is deliberately excluded from that frozen witness:
// unlike Proof, it is not part of this action's idempotency identity - it is
// only a pass-through of the already-durable predecessor receipt a
// receipt-aware publication chains against. The caller's current cut
// supplies it fresh on every call (including every retry), the same way a
// first-time execution derives it, so a receipt published after this
// action's cursor first entered the executing state is never permanently
// invisible to it.
func OpenReplicatedMoveExecution(
	record gateway.ReplicatedOperationRecord, plan *Plan, cut ReplicatedMoveCut,
) (ReplicatedMoveExecution, bool) {
	if plan == nil || !validReplicaMoveRecord(record, plan.OperationID()) || record.State != gateway.ReplicatedOperationRunning || record.Cursor[3] != replicaMoveCursorExecuting {
		return ReplicatedMoveExecution{}, false
	}
	base, ok := replicaMoveRecordBaseDigest(record, plan)
	if !ok {
		return ReplicatedMoveExecution{}, false
	}
	if record.Proof != replicaMoveActionProof(plan.OperationID(), record.IntentDigest, base, record.Cursor) {
		return ReplicatedMoveExecution{}, false
	}
	action := Action{Kind: ActionKind(record.Cursor[0]), Member: record.Cursor[1], CatalogGeneration: record.Cursor[2]}
	if action.Kind == ActionRefreshCatalogFence {
		action.ReplicaSetVersion = record.Cursor[4]
	}
	execution := ReplicatedMoveExecution{Action: action, PublicationApplied: record.Cursor[5],
		PublicationReplicaSet: record.Cursor[4], LeaderTerm: record.Cursor[6], SnapshotBaseDigest: base, Proof: record.Proof}
	if cut.TransitionReceiptFound {
		if digest, err := cut.TransitionReceipt.ReceiptDigest(); err == nil {
			execution.TransitionReceiptDigest = digest
		}
	}
	return execution, true
}

// ownershipPublicationSteps bounds the steps a turn may take after its first
// inside the window: Reconcile derives at most two passive waits between the
// ownership step and the catalog publication (a leader to observe, the target
// to apply the step), then the publication, and one re-resolution of a
// publication that lost its compare-and-set to another group's publication.
const ownershipPublicationSteps = 4

// ExecuteReplicatedMoveTurn is one controller turn for a move: one step, and,
// when that step was the ownership transition, the steps Reconcile derives
// after it up to and including the catalog publication. Between those two
// steps every replica of the group refuses statements routed with the previous
// command, so that window must not wait for the caller's next turn: a
// controller pass starts the next turn only after every other move's step has
// returned, and another group's step can wait out a read-authority promise.
// A turn that starts with the window already open (the leader applied the
// ownership step and the catalog still names the previous route: a restart,
// a lost reply, or a previous turn that ended without progress) continues the
// same way, whichever step it derives first. The chain stops at the
// publication, which closes the window: the steps Reconcile derives after it
// belong to later turns. It also stops at the first error other than a
// publication that lost its compare-and-set, at a barrier, and when Reconcile
// derives the action that just ran again (no progress); the next turn resumes
// from the journal and a fresh observation either way.
func ExecuteReplicatedMoveTurn(
	ctx context.Context,
	operation OperationID,
	journal ReplicatedOperationJournal,
	observer ReplicatedMoveObserver,
	executor ReplicatedMoveActionExecutor,
) (Action, error) {
	var fenceOpen bool
	action, err := executeReplicatedMoveStep(ctx, operation, nil, journal, observer, executor, &fenceOpen)
	switch {
	case action.Kind != ActionAdvanceOwnership && !fenceOpen:
		// Outside the window a turn is exactly one step.
		return action, err
	case err == nil && action.Kind == ActionPublishCatalog:
		return action, nil
	case err != nil && !lostCatalogPublication(action, err):
		return action, err
	}
	for range ownershipPublicationSteps {
		next, err := executeReplicatedMoveStep(ctx, operation, nil, journal, observer, executor, &fenceOpen)
		switch {
		case err == nil && next.Kind == ActionPublishCatalog:
			return next, nil
		case lostCatalogPublication(next, err):
			// Another group's publication advanced the head between this
			// turn's observation and its compare-and-set. The next step
			// observes the new head and derives the publication from it.
			action = next
			continue
		case err != nil:
			return next, err
		case next.Kind == action.Kind || !passiveReplicaMoveAction(next.Kind):
			return next, nil
		}
		action = next
	}
	if action.Kind == ActionPublishCatalog {
		return action, fmt.Errorf("rebalance: catalog publication kept losing its compare-and-set in one turn: %w",
			gateway.ErrReplicatedCatalogConflict)
	}
	return action, nil
}

// lostCatalogPublication reports a catalog publication refused because another
// publication advanced the head first. It changed nothing, and the next
// observation derives the publication again from the new head.
func lostCatalogPublication(action Action, err error) bool {
	return err != nil && action.Kind == ActionPublishCatalog &&
		errors.Is(err, gateway.ErrReplicatedCatalogConflict)
}

// settleReplicaMoveLeaderTransfer decides a leader transfer from the leadership
// observed after it, not from the executor's reply alone. While the retiring
// member still leads, the transfer did not take effect, whatever the reply
// said: the step waits on BarrierLeaderTransferNotEffective with its record
// still executing, and the next turn dispatches the same transfer again from a
// fresh observation. Once another member leads, the transfer took effect even
// when its reply was lost. With no leader observed, the executor's reply
// decides: a completed transfer means the retiring member left the leadership
// of the term the transfer was admitted in.
func settleReplicaMoveLeaderTransfer(
	ctx context.Context,
	operation OperationID,
	record gateway.ReplicatedOperationRecord,
	plan *Plan,
	observer ReplicatedMoveObserver,
	executeErr error,
) error {
	cut, observeErr := observer.ObserveReplicaMove(ctx, operation, record, plan)
	if observeErr != nil {
		return fmt.Errorf("rebalance: observe leadership after %s for group %x: %w",
			ActionTransferLeader, plan.Group().GroupID, errors.Join(executeErr, observeErr))
	}
	leader := cut.LeaderStatus
	switch {
	case isLeaderObservation(leader) && leader.MemberID == plan.request.RetiringMember:
		cause := fmt.Errorf("member %d still leads term %d", leader.MemberID, leader.Term)
		if executeErr != nil {
			cause = fmt.Errorf("member %d still leads term %d: %w", leader.MemberID, leader.Term, executeErr)
		}
		return &BarrierError{Reason: BarrierLeaderTransferNotEffective, Cause: cause}
	case isLeaderObservation(leader):
		return nil
	default:
		return executeErr
	}
}

// ExecuteReplicatedMoveStep recovers one immutable move intent, derives exactly
// one action from current durable evidence, journals it before execution, and
// journals successful completion afterwards. The optional initial plan is used
// only to submit a missing operation; restarts recover exclusively from the
// canonical record and observed authorities.
func ExecuteReplicatedMoveStep(
	ctx context.Context,
	operation OperationID,
	initial *Plan,
	journal ReplicatedOperationJournal,
	observer ReplicatedMoveObserver,
	executor ReplicatedMoveActionExecutor,
) (Action, error) {
	return executeReplicatedMoveStep(ctx, operation, initial, journal, observer, executor, nil)
}

// executeReplicatedMoveStep is ExecuteReplicatedMoveStep. When ownershipFence
// is not nil it also reports whether the observation that derived the step
// shows the group's ownership step applied on its leader while the catalog
// still names the previous route: the window in which the group's replicas
// refuse statements routed with the previous command.
func executeReplicatedMoveStep(
	ctx context.Context,
	operation OperationID,
	initial *Plan,
	journal ReplicatedOperationJournal,
	observer ReplicatedMoveObserver,
	executor ReplicatedMoveActionExecutor,
	ownershipFence *bool,
) (Action, error) {
	if ownershipFence != nil {
		*ownershipFence = false
	}
	if ctx == nil || operation == (OperationID{}) || journal == nil || observer == nil ||
		executor == nil || initial != nil && initial.OperationID() != operation {
		return Action{}, ErrReplicatedMove
	}
	record, readErr := journal.ReadOperation(ctx, [32]byte(operation))
	if readErr != nil && !errors.Is(readErr, gateway.ErrReplicatedOperationMissing) {
		return Action{}, readErr
	}
	cut, err := observer.ObserveReplicaMove(ctx, operation, record, initial)
	if err != nil || cut.Catalog == nil {
		return Action{}, errors.Join(err, ErrReplicatedMove)
	}
	var plan *Plan
	if errors.Is(readErr, gateway.ErrReplicatedOperationMissing) {
		if initial == nil {
			return Action{}, gateway.ErrReplicatedOperationMissing
		}
		plan = initial
		intent, appendErr := AppendReplicaMoveIntent(nil, cut.Catalog, plan)
		if appendErr != nil {
			return Action{}, errors.Join(appendErr, ErrReplicatedMove)
		}
		action, reconcileErr := Reconcile(plan, cut.Observation)
		if reconcileErr != nil {
			return Action{}, reconcileErr
		}
		record = newReplicaMoveRecord(
			operation, cut.Catalog.Generation(), intent, plan, cut, action,
		)
		if err = settleReplicaMoveSubmit(ctx, journal, record); err != nil {
			return Action{}, err
		}
	} else {
		if !validReplicaMoveRecord(record, operation) {
			return Action{}, ErrReplicatedMove
		}
		plan, err = OpenReplicaMoveRecord(record, cut.Catalog, cut.Publication, cut.SnapshotBase)
		if err != nil || plan.OperationID() != operation {
			return Action{}, fmt.Errorf("rebalance: recover move intent: state=%d revision=%d cursor=%v catalog=%d receipt=%t certificate=%t recorded_base=%t target_member=%d target_checkpoint=%d target_base=%x: %w",
				record.State, record.Revision, record.Cursor, cut.Catalog.Generation(), cut.TransitionReceiptFound,
				cut.SnapshotBase != nil, len(record.MoveBase) != 0, cut.TargetStatus.MemberID,
				cut.TargetStatus.CheckpointApplied, cut.TargetState.SnapshotBaseDigest[:8], errors.Join(err, ErrReplicatedMove))
		}
	}
	action, err := Reconcile(plan, cut.Observation)
	if err != nil {
		return Action{}, fmt.Errorf("rebalance: reconcile move: %w", err)
	}
	if ownershipFence != nil {
		*ownershipFence = plan.ownershipFenceOpen(cut.Observation)
	}
	if (action.Kind == ActionRefreshCatalogFence) != (action.ReplicaSetVersion != 0) ||
		action.ReplicaSetVersion != 0 &&
			action.ReplicaSetVersion != cut.Publication.ReplicaSetVersion {
		return Action{}, ErrReplicatedMove
	}
	if action.Kind == ActionAdvanceOwnership && cut.LeaderState.ActiveTransactionCount != 0 {
		// The ownership transition is refused while any transaction is open
		// on the group, at admission and again at apply. Wait, journaling
		// nothing, until the transactions settle; the controller's caller
		// demands a recovery pass for the requests that hold them.
		return action, &BarrierError{Reason: BarrierSourceTransactionsActive, Cause: fmt.Errorf(
			"source holds %d active transaction(s) at applied %d",
			cut.LeaderState.ActiveTransactionCount, cut.LeaderState.Applied)}
	}
	if record.CatalogGeneration < plan.CatalogGeneration() || record.CatalogGeneration > cut.Catalog.Generation() {
		return Action{}, fmt.Errorf("%w: journal catalog head %d is outside source %d and current %d", ErrReplicatedMove, record.CatalogGeneration, plan.CatalogGeneration(), cut.Catalog.Generation())
	}
	// Reconcile has authenticated this move's exact descriptor, route, and
	// membership (or its committed publication receipt). An owned transition
	// can therefore retain its execution witness while another group advances
	// the shared head. Legacy plans still require the same catalog generation.
	catalogEvidenceOK := record.CatalogGeneration == cut.Catalog.Generation() || plan.transitionReady
	if record.State == gateway.ReplicatedOperationComplete {
		if action.Kind != ActionComplete || !catalogEvidenceOK || !replicaMoveCompletedRecordMatches(
			record, operation, plan, cut,
		) {
			return Action{}, fmt.Errorf("%w: completed record differs from current action %d", ErrReplicatedMove, action.Kind)
		}
		if err = settleReplicaMoveDelete(ctx, journal, record); err != nil {
			return Action{}, err
		}
		return action, nil
	}
	recordBaseDigest, recordBaseOK := replicaMoveRecordBaseDigest(record, plan)
	if !recordBaseOK || record.Proof != replicaMoveActionProof(
		operation, record.IntentDigest, recordBaseDigest, record.Cursor,
	) {
		return Action{}, fmt.Errorf("%w: action witness digest differs at cursor %v", ErrReplicatedMove, record.Cursor)
	}
	if record.State == gateway.ReplicatedOperationRunning &&
		record.Cursor[3] == replicaMoveCursorExecuting &&
		(record.Cursor[5] > cut.Publication.Applied || record.Cursor[6] > cut.LeaderStatus.Term) {
		return Action{}, fmt.Errorf("%w: executing evidence regressed at cursor %v publication=%d term=%d", ErrReplicatedMove, record.Cursor, cut.Publication.Applied, cut.LeaderStatus.Term)
	}
	// baseReplaced is true when ActionCreateSnapshotBase previously installed a
	// base on the target (TargetState.SnapshotBaseDigest is nonzero), yet the
	// move still has no bound base because a target checkpoint replaced the WAL
	// base before binding. In that case we must not pin the witness forever to
	// the stale (Applied, Term) tuple; allowing a fresh snapshot step lets the
	// controller re-dispatch and re-bind cleanly on retry instead of stranding.
	baseReplaced := action.Kind == ActionCreateSnapshotBase &&
		!plan.baseBound &&
		cut.TargetState.SnapshotBaseDigest != ([32]byte{})
	// A prepared snapshot export and its target bootstrap share one exact Step.
	// In particular, a catalog self-move advances Publication.Applied just by
	// journaling this action. Keep its admitted witness across retries unless
	// the target replaced the prior snapshot base before binding; making a new
	// proof otherwise would strand the already prepared source export or
	// bootstrap. Reconcile above still proves the current membership/catalog
	// stage, and no replica-set, snapshot-base, or catalog authority change is
	// accepted here.
	if action.Kind == ActionCreateSnapshotBase && !baseReplaced &&
		(record.State == gateway.ReplicatedOperationPlanned && record.Cursor[3] == replicaMoveCursorReady ||
			record.State == gateway.ReplicatedOperationRunning && record.Cursor[3] == replicaMoveCursorExecuting) &&
		sameReplicaMoveAction(record.Cursor, replicaMoveActionCursor(action, record.Cursor[3], plan, cut)) {
		if !catalogEvidenceOK ||
			record.Cursor[4] != cut.Publication.ReplicaSetVersion ||
			record.Cursor[5] > cut.Publication.Applied || record.Cursor[6] > cut.LeaderStatus.Term ||
			record.Proof != replicaMoveActionProof(operation, record.IntentDigest, recordBaseDigest, record.Cursor) {
			return Action{}, fmt.Errorf("%w: snapshot witness cursor=%v catalog=%d/%d publication=%d/%d term=%d", ErrReplicatedMove, record.Cursor, record.CatalogGeneration, cut.Catalog.Generation(), cut.Publication.ReplicaSetVersion, cut.Publication.Applied, cut.LeaderStatus.Term)
		}
		cut.Publication.Applied = record.Cursor[5]
		cut.LeaderStatus.Term = record.Cursor[6]
	}
	wanted, wantedProof := replicaMoveActionWitness(
		operation, record.IntentDigest, plan, cut, action, replicaMoveCursorReady,
	)
	currentCursor := wanted
	currentCursor[3] = record.Cursor[3]
	currentProof := replicaMoveActionProof(
		operation, record.IntentDigest, recordBaseDigest, currentCursor,
	)
	if record.Cursor == currentCursor && record.Proof != currentProof {
		return Action{}, fmt.Errorf("%w: action witness digest differs at cursor %v", ErrReplicatedMove, record.Cursor)
	}
	executingEvidenceOK := record.State == gateway.ReplicatedOperationRunning &&
		record.Cursor[3] == replicaMoveCursorExecuting &&
		record.Cursor[5] <= cut.Publication.Applied &&
		record.Cursor[6] <= cut.LeaderStatus.Term &&
		catalogEvidenceOK &&
		record.Cursor[4] == cut.Publication.ReplicaSetVersion &&
		recordBaseOK && recordBaseDigest == replicaMovePlanBaseDigest(plan)
	sameAction := sameReplicaMoveAction(record.Cursor, wanted)
	// ActionRefreshCatalogFence.ReplicaSetVersion is always re-derived from
	// the live observation (Reconcile sets it from
	// observed.Publication.ReplicaSetVersion), unlike other actions' frozen
	// parameters: it is expected to legitimately advance across retries as
	// unrelated catalog activity commits. That advance alone must not read as
	// "evidence regressed" and permanently strand this action; the cursor
	// mismatch it produces still falls through to the ordinary re-plan path
	// below, which re-freezes the witness against the current live value.
	refreshFenceAdvanced := (action.Kind == ActionRefreshCatalogFence || action.Kind == ActionPublishCatalog) &&
		ActionKind(record.Cursor[0]) == action.Kind &&
		cut.Publication.ReplicaSetVersion > record.Cursor[4]
	// ActionAwaitCatchUp and ActionAwaitSnapshotInstall are passive progress
	// polls, not membership commands: neither proposes a raft config change,
	// so the group's replica-set version is not part of their idempotency
	// witness the way it is for ActionAddLearner/PromoteVoter/RemoveSource.
	// An unrelated or already-in-flight config change on the same group can
	// legitimately advance the live version past the frozen witness while
	// this same await is outstanding; that advance alone must not read as
	// "evidence regressed" and permanently strand it, since the live version
	// can never regress back to match. Mirrors refreshFenceAdvanced above for
	// the identical reason.
	passiveAwaitAdvanced := (action.Kind == ActionAwaitCatchUp || action.Kind == ActionAwaitSnapshotInstall) &&
		ActionKind(record.Cursor[0]) == action.Kind &&
		cut.Publication.ReplicaSetVersion > record.Cursor[4]
	if record.State == gateway.ReplicatedOperationRunning &&
		record.Cursor[3] == replicaMoveCursorExecuting && sameAction && !executingEvidenceOK &&
		!refreshFenceAdvanced && !passiveAwaitAdvanced {
		return Action{}, fmt.Errorf("%w: executing action evidence regressed at cursor %v", ErrReplicatedMove, record.Cursor)
	}
	if record.State == gateway.ReplicatedOperationRunning &&
		record.Cursor[3] == replicaMoveCursorExecuting && action.Kind == ActionAwaitLeader && !executingEvidenceOK {
		return Action{}, fmt.Errorf("%w: cannot replace executing action while leader is unavailable", ErrReplicatedMove)
	}
	// The ownership step and source retirement are journaled by step on the
	// node that runs them, which refuses any other step for the same
	// operation. Once dispatched, such an action settles only under the step
	// it was dispatched with. A passive wait Reconcile derives meanwhile (a
	// busy group briefly shows the target behind the leader's publication)
	// proves neither that the action applied nor that it cannot: wait without
	// replacing the witness, and retry or advance from the next observation.
	if record.State == gateway.ReplicatedOperationRunning && record.Cursor[3] == replicaMoveCursorExecuting &&
		stepJournaledReplicaMoveAction(ActionKind(record.Cursor[0])) && !sameAction &&
		passiveReplicaMoveAction(action.Kind) {
		return action, nil
	}
	if executingEvidenceOK && action.Kind == ActionAwaitLeader && !sameAction {
		return action, nil
	}
	replanReplacedBase := baseReplaced &&
		record.State == gateway.ReplicatedOperationRunning &&
		record.Cursor[3] == replicaMoveCursorExecuting &&
		(cut.Publication.Applied > record.Cursor[5] || cut.LeaderStatus.Term > record.Cursor[6])
	if (record.Cursor != currentCursor || record.Proof != currentProof) && (!(executingEvidenceOK && sameAction) || replanReplacedBase) {
		if record.State == gateway.ReplicatedOperationRunning &&
			record.Cursor[3] == replicaMoveCursorApplied &&
			sameReplicaMoveAction(record.Cursor, wanted) {
			return action, nil
		}
		// Atomic set admission can itself advance the catalog RF3 log. A
		// still-planned action has never been dispatched, so its observation
		// may advance at the same placement cut. A passive wait can also be
		// satisfied while the controller is down (election/catchup/drain).
		// Reconcile has authenticated its successor above. Verify the old
		// witness before publishing the replacement; an executing action must
		// retain its original external idempotency tuple instead.
		// A partition can hide completion of AddLearner after its immutable
		// intent was admitted. Reconcile has authenticated the exact learner
		// roster; do not strand that already-applied transition at its old step.
		learnerObserved := ActionKind(record.Cursor[0]) == ActionAddLearner &&
			record.Cursor[1] == plan.TargetMember() && action.Kind == ActionCreateSnapshotBase &&
			cut.Publication.ReplicaSetVersion > record.Cursor[4]
		// Owned publications reserve no catalog generation until dispatch.
		// Another group may have committed between planning and this retry.
		// Both witnesses must name the immediate successor of their own head.
		headAdvanced := plan.transitionReady && record.CatalogGeneration < cut.Catalog.Generation() &&
			(action.Kind == ActionPublishCatalog || action.Kind == ActionRefreshCatalogFence) &&
			ActionKind(record.Cursor[0]) == action.Kind && record.Cursor[1] == wanted[1] &&
			record.Cursor[2] == record.CatalogGeneration+1 && wanted[2] == cut.Catalog.Generation()+1 &&
			recordBaseDigest == replicaMovePlanBaseDigest(plan)
		refreshPlanned := record.State == gateway.ReplicatedOperationPlanned &&
			record.Cursor[3] == replicaMoveCursorReady &&
			(sameAction || headAdvanced || passiveReplicaMoveAction(ActionKind(record.Cursor[0])) || learnerObserved) &&
			catalogEvidenceOK &&
			(record.Cursor[4] == cut.Publication.ReplicaSetVersion || learnerObserved) &&
			record.Cursor[5] <= cut.Publication.Applied && record.Cursor[6] <= cut.LeaderStatus.Term &&
			record.Proof == replicaMoveActionProof(operation, record.IntentDigest, recordBaseDigest, record.Cursor)
		if record.State != gateway.ReplicatedOperationRunning && !refreshPlanned {
			return Action{}, fmt.Errorf("%w: cannot refresh planned action: state=%d cursor=%v wanted=%v catalog=%d/%d", ErrReplicatedMove, record.State, record.Cursor, wanted, record.CatalogGeneration, cut.Catalog.Generation())
		}
		next := record
		next.State = gateway.ReplicatedOperationPlanned
		next.Revision++
		next.CatalogGeneration = cut.Catalog.Generation()
		next.Cursor = wanted
		next.Proof = wantedProof
		if err = publishReplicaMoveRecord(ctx, journal, plan, record.Revision, &next); err != nil {
			return Action{}, err
		}
		record = next
	}
	if action.Kind == ActionComplete {
		next := record
		next.State = gateway.ReplicatedOperationComplete
		next.Revision++
		next.Cursor, next.Proof = replicaMoveActionWitness(
			operation, next.IntentDigest, plan, cut, action, replicaMoveCursorApplied,
		)
		if err = publishReplicaMoveRecord(ctx, journal, plan, record.Revision, &next); err != nil {
			return Action{}, err
		}
		if err = settleReplicaMoveDelete(ctx, journal, next); err != nil {
			return Action{}, err
		}
		return action, nil
	}
	if record.State == gateway.ReplicatedOperationRunning {
		phase := record.Cursor[3]
		switch phase {
		case replicaMoveCursorApplied:
			return action, nil
		case replicaMoveCursorExecuting:
		default:
			return Action{}, ErrReplicatedMove
		}
	} else if record.State == gateway.ReplicatedOperationPlanned {
		if record.Cursor[3] != replicaMoveCursorReady {
			return Action{}, ErrReplicatedMove
		}
		next := record
		next.State = gateway.ReplicatedOperationRunning
		next.Revision++
		next.Cursor, next.Proof = replicaMoveActionWitness(
			operation, next.IntentDigest, plan, cut, action, replicaMoveCursorExecuting,
		)
		if err = publishReplicaMoveRecord(ctx, journal, plan, record.Revision, &next); err != nil {
			return Action{}, err
		}
		record = next
	} else {
		return Action{}, ErrReplicatedMove
	}
	var execution ReplicatedMoveExecution
	if record.State == gateway.ReplicatedOperationRunning &&
		record.Cursor[3] == replicaMoveCursorExecuting {
		var ok bool
		execution, ok = OpenReplicatedMoveExecution(record, plan, cut)
		if !ok || execution.Action != action {
			return Action{}, fmt.Errorf("%w: executing action witness does not match current action", ErrReplicatedMove)
		}
	} else {
		execution = replicaMoveExecution(operation, record.IntentDigest, plan, cut, action)
	}
	if baseReplaced {
		execution.BaseReplacement = true
	}
	err = executor.ExecuteReplicaMove(ctx, operation, plan, execution)
	if action.Kind == ActionTransferLeader {
		err = settleReplicaMoveLeaderTransfer(ctx, operation, record, plan, observer, err)
		if err != nil {
			return action, err
		}
	}
	if err != nil {
		return action, fmt.Errorf("rebalance: execute %s for group %x: %w", action.Kind, plan.Group().GroupID, err)
	}
	if action.Kind == ActionCreateSnapshotBase && !plan.baseBound {
		// The step has just installed the base on the target, which serves
		// its certificate only until its next checkpoint. Bind it now so the
		// completion below records it in the same compare-and-set.
		if plan, err = bindCreatedReplicaMoveBase(ctx, operation, record, observer); err != nil {
			return action, err
		}
	}
	next := record
	next.Revision++
	next.Cursor[3] = replicaMoveCursorApplied
	next.Proof = replicaMoveActionProof(
		operation, next.IntentDigest, execution.SnapshotBaseDigest, next.Cursor,
	)
	if err = publishReplicaMoveRecord(ctx, journal, plan, record.Revision, &next); err != nil {
		return action, err
	}
	return action, nil
}

// bindCreatedReplicaMoveBase re-observes a move right after its snapshot step
// and returns the plan bound to the base the target installed. The target
// serves that certificate only while it is the target's current base, so a
// target that already checkpointed it away yields ErrReplicaMoveBaseUnavailable
// and the step is not acknowledged.
func bindCreatedReplicaMoveBase(
	ctx context.Context,
	operation OperationID,
	record gateway.ReplicatedOperationRecord,
	observer ReplicatedMoveObserver,
) (*Plan, error) {
	cut, err := observer.ObserveReplicaMove(ctx, operation, record, nil)
	if err != nil || cut.Catalog == nil {
		return nil, fmt.Errorf("rebalance: observe snapshot base after bootstrap: %w", errors.Join(err, ErrReplicatedMove))
	}
	plan, err := OpenReplicaMoveRecord(record, cut.Catalog, cut.Publication, cut.SnapshotBase)
	if err != nil || plan.OperationID() != operation {
		return nil, fmt.Errorf("rebalance: bind snapshot base after bootstrap: %w", errors.Join(err, ErrReplicatedMove))
	}
	if !plan.baseBound || !plan.snapshotInstalled(cut.TargetState) {
		served := [8]byte{}
		if cut.SnapshotBase != nil {
			copy(served[:], cut.SnapshotBase.Digest[:8])
		}
		cause := ErrReplicaMoveBaseReplaced
		if cut.TargetState.SnapshotBaseDigest == ([32]byte{}) {
			cause = ErrReplicaMoveTargetUnobserved
		}
		return nil, fmt.Errorf("%w: %w: target member %d applied %d checkpoint %d installed base %x served certificate %x",
			ErrReplicaMoveBaseUnavailable, cause, cut.TargetStatus.MemberID, cut.TargetState.Applied,
			cut.TargetStatus.CheckpointApplied, cut.TargetState.SnapshotBaseDigest[:8], served)
	}
	return plan, nil
}

// publishReplicaMoveRecord publishes the next revision of a move record. The
// first revision written after the plan binds its snapshot base also retains
// that base, so the base becomes durable with the first witness that commits
// to its digest. A replica serves the certificate only while it is the
// replica's current WAL base, and a checkpoint can replace it at any time;
// from this write on, recovery reads the base from the record instead.
func publishReplicaMoveRecord(
	ctx context.Context,
	journal ReplicatedOperationJournal,
	plan *Plan,
	expected uint64,
	next *gateway.ReplicatedOperationRecord,
) error {
	if err := retainReplicaMoveBase(next, plan); err != nil {
		return err
	}
	return settleReplicaMovePublish(ctx, journal, expected, *next)
}

func retainReplicaMoveBase(record *gateway.ReplicatedOperationRecord, plan *Plan) error {
	if plan == nil || !plan.baseBound || len(record.MoveBase) != 0 {
		return nil
	}
	base, err := appendReplicaMoveBase(nil, plan)
	if err != nil {
		return errors.Join(err, ErrReplicatedMove)
	}
	record.MoveBase = base
	return nil
}

// PrepareReplicatedMoveRecord observes and freezes revision one without
// executing an external action. It is the admission half used by a move set;
// ordinary Resume performs a fresh observation after the atomic catalog batch.
func PrepareReplicatedMoveRecord(
	ctx context.Context, plan *Plan, observer ReplicatedMoveObserver,
) (gateway.ReplicatedOperationRecord, error) {
	if ctx == nil || plan == nil || observer == nil || plan.OperationID() == (OperationID{}) {
		return gateway.ReplicatedOperationRecord{}, ErrReplicatedMove
	}
	operation := plan.OperationID()
	cut, err := observer.ObserveReplicaMove(ctx, operation, gateway.ReplicatedOperationRecord{}, plan)
	if err != nil || cut.Catalog == nil {
		return gateway.ReplicatedOperationRecord{}, errors.Join(err, ErrReplicatedMove)
	}
	intent, err := AppendReplicaMoveIntent(nil, cut.Catalog, plan)
	if err != nil {
		return gateway.ReplicatedOperationRecord{}, errors.Join(err, ErrReplicatedMove)
	}
	action, err := Reconcile(plan, cut.Observation)
	if err != nil {
		return gateway.ReplicatedOperationRecord{}, err
	}
	return newReplicaMoveRecord(operation, cut.Catalog.Generation(), intent, plan, cut, action), nil
}

func newReplicaMoveRecord(
	operation OperationID,
	catalogGeneration uint64,
	intent []byte,
	plan *Plan,
	cut ReplicatedMoveCut,
	action Action,
) gateway.ReplicatedOperationRecord {
	digest := sha256.Sum256(intent)
	cursor, proof := replicaMoveActionWitness(
		operation, digest, plan, cut, action, replicaMoveCursorReady,
	)
	return gateway.ReplicatedOperationRecord{
		ID: [32]byte(operation), Kind: gateway.ReplicatedOperationMove,
		State: gateway.ReplicatedOperationPlanned, Revision: 1,
		CatalogGeneration: catalogGeneration, Cursor: cursor,
		Proof:        proof,
		IntentDigest: digest, Intent: intent,
	}
}

func validReplicaMoveRecord(record gateway.ReplicatedOperationRecord, operation OperationID) bool {
	if record.ID != [32]byte(operation) || record.Kind != gateway.ReplicatedOperationMove ||
		record.Revision == 0 || record.CatalogGeneration == 0 || len(record.Intent) == 0 ||
		sha256.Sum256(record.Intent) != record.IntentDigest ||
		record.State < gateway.ReplicatedOperationPlanned ||
		record.State > gateway.ReplicatedOperationComplete {
		return false
	}
	phase := record.Cursor[3]
	if phase < replicaMoveCursorReady || phase > replicaMoveCursorApplied ||
		record.Cursor[4] == 0 || record.Cursor[5] == 0 {
		return false
	}
	return record.Proof != ([32]byte{})
}

func replicaMoveCompletedRecordMatches(
	record gateway.ReplicatedOperationRecord,
	operation OperationID,
	plan *Plan,
	cut ReplicatedMoveCut,
) bool {
	base, ok := replicaMoveRecordBaseDigest(record, plan)
	if !ok || base != replicaMovePlanBaseDigest(plan) || record.Proof != replicaMoveActionProof(
		operation, record.IntentDigest, base, record.Cursor,
	) {
		return false
	}
	cursor := replicaMoveActionCursor(Action{Kind: ActionComplete}, replicaMoveCursorApplied, plan, cut)
	// Completion is already durable. New writes or an election may advance the
	// terminal group's observation before journal deletion is retried, while
	// Reconcile still proves the exact final membership and retired source.
	return sameReplicaMoveAction(record.Cursor, cursor) && record.Cursor[3] == cursor[3] &&
		record.Cursor[4] == cursor[4] && record.Cursor[5] <= cursor[5] &&
		record.Cursor[6] <= cursor[6] && record.Cursor[7] == cursor[7]
}

func replicaMoveRecordBaseDigest(
	record gateway.ReplicatedOperationRecord, plan *Plan,
) ([32]byte, bool) {
	if plan == nil {
		return [32]byte{}, false
	}
	// Cursor[7] is only a compact hint. The proof authenticates the complete
	// digest, so use it to distinguish an historical unbound witness from a
	// currently bound digest whose low word happens to be zero.
	zero := [32]byte{}
	if plan.baseBound && record.Cursor[7] == binary.LittleEndian.Uint64(plan.baseDigest[:8]) &&
		record.Proof == replicaMoveActionProof(
			plan.OperationID(), record.IntentDigest, plan.baseDigest, record.Cursor,
		) {
		return plan.baseDigest, true
	}
	if record.Cursor[7] == 0 && record.Proof == replicaMoveActionProof(
		plan.OperationID(), record.IntentDigest, zero, record.Cursor,
	) {
		return zero, true
	}
	return zero, false
}

func replicaMovePlanBaseDigest(plan *Plan) [32]byte {
	if plan != nil && plan.baseBound {
		return plan.baseDigest
	}
	return [32]byte{}
}

func replicaMoveActionCursor(
	action Action, phase uint64, plan *Plan, cut ReplicatedMoveCut,
) [8]uint64 {
	baseTag := uint64(0)
	if plan != nil && plan.baseBound {
		baseTag = binary.LittleEndian.Uint64(plan.baseDigest[:8])
	}
	return [8]uint64{
		uint64(action.Kind), action.Member, action.CatalogGeneration, phase,
		cut.Publication.ReplicaSetVersion, cut.Publication.Applied,
		cut.LeaderStatus.Term, baseTag,
	}
}

func sameReplicaMoveAction(left, right [8]uint64) bool {
	return left[0] == right[0] && left[1] == right[1] && left[2] == right[2]
}

// stepJournaledReplicaMoveAction reports the actions the executing node
// journals under their exact step (replicaaction): a retry must reuse it.
func stepJournaledReplicaMoveAction(kind ActionKind) bool {
	return kind == ActionAdvanceOwnership || kind == ActionRetireSource
}

func passiveReplicaMoveAction(kind ActionKind) bool {
	switch kind {
	case ActionAwaitLeader, ActionAwaitSnapshotInstall, ActionAwaitCatchUp, ActionAwaitCatalogDrain:
		return true
	default:
		return false
	}
}

func replicaMoveActionProof(
	operation OperationID,
	intentDigest [32]byte,
	baseDigest [32]byte,
	cursor [8]uint64,
) [32]byte {
	var raw [32 + 32 + 32 + 8*8]byte
	copy(raw[:32], operation[:])
	copy(raw[32:64], intentDigest[:])
	copy(raw[64:96], baseDigest[:])
	for index := range cursor {
		binary.LittleEndian.PutUint64(raw[96+index*8:], cursor[index])
	}
	return sha256.Sum256(raw[:])
}

func replicaMoveActionWitness(
	operation OperationID,
	intentDigest [32]byte,
	plan *Plan,
	cut ReplicatedMoveCut,
	action Action,
	phase uint64,
) ([8]uint64, [32]byte) {
	cursor := replicaMoveActionCursor(action, phase, plan, cut)
	baseDigest := [32]byte{}
	if plan != nil && plan.baseBound {
		baseDigest = plan.baseDigest
	}
	return cursor, replicaMoveActionProof(operation, intentDigest, baseDigest, cursor)
}

func replicaMoveExecution(
	operation OperationID,
	intentDigest [32]byte,
	plan *Plan,
	cut ReplicatedMoveCut,
	action Action,
) ReplicatedMoveExecution {
	_, proof := replicaMoveActionWitness(
		operation, intentDigest, plan, cut, action, replicaMoveCursorExecuting,
	)
	execution := ReplicatedMoveExecution{
		Action: action, PublicationApplied: cut.Publication.Applied,
		PublicationReplicaSet: cut.Publication.ReplicaSetVersion,
		LeaderTerm:            cut.LeaderStatus.Term, Proof: proof,
	}
	if plan != nil && plan.baseBound {
		execution.SnapshotBaseDigest = plan.baseDigest
	}
	if cut.TransitionReceiptFound {
		if digest, err := cut.TransitionReceipt.ReceiptDigest(); err == nil {
			execution.TransitionReceiptDigest = digest
		}
	}
	return execution
}

func settleReplicaMoveSubmit(
	ctx context.Context,
	journal ReplicatedOperationJournal,
	record gateway.ReplicatedOperationRecord,
) error {
	err := journal.SubmitOperation(ctx, record)
	if !errors.Is(err, gateway.ErrReplicatedCatalogPending) {
		return err
	}
	if err = journal.RetryPending(ctx); err != nil {
		return err
	}
	settled, err := journal.ReadOperation(ctx, record.ID)
	if err != nil || !settled.Equal(record) {
		return errors.Join(err, ErrReplicatedMove)
	}
	return nil
}

func settleReplicaMovePublish(
	ctx context.Context,
	journal ReplicatedOperationJournal,
	expected uint64,
	record gateway.ReplicatedOperationRecord,
) error {
	err := journal.PublishOperation(ctx, expected, record)
	if !errors.Is(err, gateway.ErrReplicatedCatalogPending) {
		return err
	}
	if err = journal.RetryPending(ctx); err != nil {
		return err
	}
	settled, err := journal.ReadOperation(ctx, record.ID)
	if err != nil || !settled.Equal(record) {
		return errors.Join(err, ErrReplicatedMove)
	}
	return nil
}

func settleReplicaMoveDelete(
	ctx context.Context,
	journal ReplicatedOperationJournal,
	record gateway.ReplicatedOperationRecord,
) error {
	err := journal.DeleteOperation(ctx, record.ID, record.Revision)
	if errors.Is(err, gateway.ErrReplicatedCatalogPending) {
		if err = journal.RetryPending(ctx); err != nil {
			return err
		}
	}
	if err != nil {
		return err
	}
	_, err = journal.ReadOperation(ctx, record.ID)
	if !errors.Is(err, gateway.ErrReplicatedOperationMissing) {
		return errors.Join(err, ErrReplicatedMove)
	}
	return nil
}
