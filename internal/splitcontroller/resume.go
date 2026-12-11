package splitcontroller

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/gateway"
)

// SplitPhase is the split operation's phase high-water mark, held in cursor
// slot gateway.SplitCursorPhase. Actions may repeat within a phase; the
// catalog refuses a cursor whose phase decreases.
type SplitPhase uint64

const (
	// PhasePreparation is a row whose cursor does not yet name an action.
	PhasePreparation SplitPhase = iota
	// PhaseCapture starts the source capture on the source leader.
	PhaseCapture
	// PhaseArtifacts builds the child artifacts from the capture.
	PhaseArtifacts
	// PhaseStage stages children, translates the unsealed tail, and proposes
	// the seal. A seal that a write or transaction raced into the log ahead of
	// it applies as a recorded refusal (binding unchanged on every replica)
	// and leaves the split here: the tail must catch up before the next
	// attempt.
	PhaseStage
	// PhaseSeal is reached once the sealed source binding is observed: the
	// tail translates up to the seal entry.
	PhaseSeal
	// PhaseCertify translates the sealed tail and certifies the cutover.
	PhaseCertify
	// PhaseChildren activates, binds, adopts and readies every child.
	PhaseChildren
	// PhasePublish publishes the split catalog generation.
	PhasePublish
	// PhaseDrain waits for every gateway to drain the older generation.
	PhaseDrain
	// PhasePrune prunes the retained source and releases its capture and
	// sessions.
	PhasePrune
	phaseReserved
	// PhaseComplete deletes the row.
	PhaseComplete
)

const (
	_ uint64 = uint64(PhaseComplete) - gateway.MaxSplitOperationPhase
	_ uint64 = gateway.MaxSplitOperationPhase - uint64(PhaseComplete)
)

// BarrierReason names why a pass decided to wait instead of acting. A barrier
// writes no action and no wave; it records only the reason in cursor slot
// gateway.SplitCursorBarrier, and only when the reason changes.
type BarrierReason uint64

const (
	BarrierNone BarrierReason = iota
	// BarrierSourceLeaderUnknown: the action needs the source leader and no
	// source member answered as leader.
	BarrierSourceLeaderUnknown
	// BarrierSourceOwnerNotLeader: the action needs the source leader and the
	// member holding the source evidence is a follower.
	BarrierSourceOwnerNotLeader
	// BarrierObservationBehindCursor: no answering source member carries the
	// evidence the cursor's phase implies, or the action derived from the
	// chosen member is in an earlier phase than the cursor.
	BarrierObservationBehindCursor
	// BarrierSessionsHeld: the source still holds client sessions that must
	// be released before the seal or the publication.
	BarrierSessionsHeld
	// BarrierPendingWave: the outcome-unknown wave the row retains did not
	// settle on replay.
	BarrierPendingWave
	// BarrierActionUnroutable: a destination of the decided action has no
	// exact shard-control route.
	BarrierActionUnroutable
	// BarrierSourceOwnerUnreachable: the source member that owns the split's
	// evidence did not answer.
	BarrierSourceOwnerUnreachable
	// BarrierSourceTransactionsActive: the source still has open distributed
	// transactions, which an ownership seal refuses.
	BarrierSourceTransactionsActive
	// BarrierReasonCount bounds the reason values.
	BarrierReasonCount
)

var barrierReasonNames = [BarrierReasonCount]string{
	BarrierNone:                     "none",
	BarrierSourceLeaderUnknown:      "source_leader_unknown",
	BarrierSourceOwnerNotLeader:     "source_owner_not_leader",
	BarrierObservationBehindCursor:  "observation_behind_cursor",
	BarrierSessionsHeld:             "sessions_held",
	BarrierPendingWave:              "pending_wave",
	BarrierActionUnroutable:         "action_unroutable",
	BarrierSourceOwnerUnreachable:   "source_owner_unreachable",
	BarrierSourceTransactionsActive: "source_transactions_active",
}

func (reason BarrierReason) String() string {
	if reason < BarrierReasonCount {
		return barrierReasonNames[reason]
	}
	return fmt.Sprintf("barrier(%d)", uint64(reason))
}

// Decision is the outcome of one pass over one split row: either an action
// whose phase is not below the row's phase, or a barrier.
type Decision struct {
	Action Action
	// Phase is the action's phase, or the row's phase for a barrier.
	Phase   SplitPhase
	Barrier BarrierReason
	// Cause describes the barrier for operators. It is never persisted.
	Cause error
}

// Waiting reports whether the pass decided to wait.
func (decision Decision) Waiting() bool { return decision.Barrier != BarrierNone }

// SourceView is the observation a decision is made from, with the source
// members the observer heard from. Once a split has an evidence owner, the
// observer reads the source only from that owner: Member differs from the
// owner exactly when the owner did not answer.
type SourceView struct {
	Observed Observation
	// Member is the source member whose cut Observed carries.
	Member uint64
	// Leader is the source member that answered as leader; zero when none did.
	Leader uint64
}

// SplitRowOwner is the source member that owns a split's member-local
// evidence; zero before the cursor first reaches BuildArtifacts.
func SplitRowOwner(record gateway.ReplicatedOperationRecord) uint64 {
	if record.Kind != gateway.ReplicatedOperationSplit || record.Cursor[0] == 0 {
		return 0
	}
	return record.Cursor[gateway.SplitCursorOwner]
}

// SplitRowPhase is the phase high-water mark of a split row; zero while its
// cursor is in preparation.
func SplitRowPhase(record gateway.ReplicatedOperationRecord) SplitPhase {
	if record.Kind != gateway.ReplicatedOperationSplit || record.Cursor[0] == 0 {
		return PhasePreparation
	}
	return SplitPhase(record.Cursor[gateway.SplitCursorPhase])
}

// sourceEvidence is the member-local source progress an observation carries.
type sourceEvidence uint8

const (
	evidenceCapture sourceEvidence = 1 << iota
	evidenceArtifacts
	evidenceTail
	evidenceSealedTail
	evidenceCertificate
	evidencePrune
)

func observationEvidence(observed Observation) sourceEvidence {
	var evidence sourceEvidence
	if _, ok := observationCaptureHead(observed); ok {
		evidence |= evidenceCapture
	}
	if observed.Artifacts != nil {
		evidence |= evidenceArtifacts
	}
	if observed.Tail != nil {
		evidence |= evidenceTail
		if observed.Tail.Sealed() {
			evidence |= evidenceSealedTail
		}
	}
	if observed.Certificate != nil {
		evidence |= evidenceCertificate
	}
	if observed.Prune != nil {
		evidence |= evidencePrune
	}
	return evidence
}

// impliedEvidence is the least source evidence any member that executed the
// row's committed actions must carry. The capture descriptor is not implied
// from the prune phase on, where its retirement is legal; the prune cursor is
// never implied, since the first prune step creates it.
func impliedEvidence(phase SplitPhase) sourceEvidence {
	var evidence sourceEvidence
	if phase >= PhaseArtifacts && phase <= PhaseDrain {
		evidence |= evidenceCapture
	}
	if phase >= PhaseStage && phase <= PhaseCertify {
		evidence |= evidenceArtifacts
	}
	if phase >= PhaseSeal && phase <= PhaseCertify {
		evidence |= evidenceTail
	}
	if phase == PhaseCertify {
		evidence |= evidenceSealedTail
	}
	if phase >= PhaseChildren {
		evidence |= evidenceCertificate
	}
	return evidence
}

func (evidence sourceEvidence) String() string {
	return fmt.Sprintf("capture=%t artifacts=%t tail=%t sealed_tail=%t certificate=%t prune=%t",
		evidence&evidenceCapture != 0, evidence&evidenceArtifacts != 0, evidence&evidenceTail != 0,
		evidence&evidenceSealedTail != 0, evidence&evidenceCertificate != 0, evidence&evidencePrune != 0)
}

// phaseOf is the phase an action belongs to. CatchUpTail spans three phases:
// before the seal applies, after the sealed binding is observed, and once the
// tail itself is sealed. AwaitSourceLeader has no phase: it is a barrier.
func phaseOf(plan *Plan, action Action, observed Observation) (SplitPhase, bool) {
	switch action.Kind {
	case ActionStartCapture:
		return PhaseCapture, true
	case ActionBuildArtifacts:
		return PhaseArtifacts, true
	case ActionStageChild, ActionSealSource:
		return PhaseStage, true
	case ActionCatchUpTail:
		switch {
		case observed.Tail != nil && observed.Tail.Sealed():
			return PhaseCertify, true
		case plan.sourceBindingSealed(observed.SourceState.Binding):
			return PhaseSeal, true
		default:
			return PhaseStage, true
		}
	case ActionCertifyCutover:
		return PhaseCertify, true
	case ActionActivateChild, ActionCreateChildWAL, ActionAdoptChildRuntime, ActionAwaitChildReady:
		return PhaseChildren, true
	case ActionPublishCatalog:
		return PhasePublish, true
	case ActionAwaitCatalogDrain:
		return PhaseDrain, true
	case ActionPruneRetained:
		return PhasePrune, true
	case ActionComplete:
		return PhaseComplete, true
	default:
		return 0, false
	}
}

// operationCursor is the row cursor for a decided action: the action in
// slots 0-2, the phase, the evidence owner carried over from the row, and no
// barrier.
func operationCursor(action Action, phase SplitPhase, owner uint64) [8]uint64 {
	cursor := replicatedActionCursor(action)
	cursor[gateway.SplitCursorPhase] = uint64(phase)
	cursor[gateway.SplitCursorOwner] = owner
	return cursor
}

// operationProof binds a split row's cursor without its barrier slot, so a
// barrier write never changes the proof of the action the row names.
func operationProof(operation [32]byte, cursor [8]uint64) [32]byte {
	cursor[gateway.SplitCursorBarrier] = 0
	return replicatedActionProof(operation, cursor)
}

// rowAction is the action named by an action cursor, or false for a
// preparation cursor or a cursor whose slots are not a split action cursor.
func rowAction(record gateway.ReplicatedOperationRecord) (Action, bool) {
	cursor := record.Cursor
	if cursor[0] == 0 || cursor[0] >= uint64(ActionComplete)+1 || ActionKind(cursor[0]) < ActionAwaitSourceLeader ||
		cursor[1] > 0xff || cursor[gateway.SplitCursorPhase] == 0 ||
		cursor[gateway.SplitCursorPhase] > gateway.MaxSplitOperationPhase ||
		cursor[gateway.SplitCursorBarrier] >= uint64(BarrierReasonCount) || cursor[6] != 0 || cursor[7] != 0 ||
		record.Proof != operationProof(record.ID, cursor) {
		return Action{}, false
	}
	return Action{Kind: ActionKind(cursor[0]), Child: uint8(cursor[1]), CatalogGeneration: cursor[2]}, true
}

// Resume decides one pass for a split row: an action whose phase is not
// below the row's phase, or a barrier. It performs no I/O. The view must
// carry the evidence the row's phase implies; a view that does not, or whose
// derived action is in an earlier phase, is behind the cursor and the pass
// waits for a member that is not.
func Resume(plan *Plan, row gateway.ReplicatedOperationRecord, view SourceView) (Decision, error) {
	if plan == nil || view.Observed.Catalog == nil {
		return Decision{}, ErrInvalidPlan
	}
	rowPhase := SplitRowPhase(row)
	wait := func(reason BarrierReason, cause error) (Decision, error) {
		return Decision{Phase: rowPhase, Barrier: reason, Cause: cause}, nil
	}
	if owner := SplitRowOwner(row); owner != 0 && view.Member != owner {
		return wait(BarrierSourceOwnerUnreachable, fmt.Errorf(
			"evidence owner member %d did not answer (leader %d)", owner, view.Leader))
	}
	evidence := observationEvidence(view.Observed)
	if missing := impliedEvidence(rowPhase) &^ evidence; missing != 0 {
		return wait(BarrierObservationBehindCursor, fmt.Errorf(
			"cursor phase %d implies %v; member %d (leader %d) lacks %v",
			rowPhase, impliedEvidence(rowPhase), view.Member, view.Leader, missing))
	}
	action, err := Reconcile(plan, view.Observed)
	switch {
	case errors.Is(err, ErrSessionTransferRequired):
		return wait(BarrierSessionsHeld, err)
	case err != nil:
		return Decision{}, err
	}
	if actionNeedsSourceLeader(action.Kind) && view.Leader != view.Member {
		if view.Leader != 0 {
			return wait(BarrierSourceOwnerNotLeader, fmt.Errorf(
				"member %d holds %v; leader is member %d", view.Member, evidence, view.Leader))
		}
		return wait(BarrierSourceLeaderUnknown, fmt.Errorf(
			"member %d holds %v; no member answered as leader", view.Member, evidence))
	}
	if action.Kind == ActionAwaitSourceLeader {
		if view.Leader != 0 && view.Leader != view.Member {
			return wait(BarrierSourceOwnerNotLeader, fmt.Errorf(
				"member %d holds %v; leader is member %d", view.Member, evidence, view.Leader))
		}
		return wait(BarrierSourceLeaderUnknown, fmt.Errorf(
			"member %d holds %v; no member answered as leader", view.Member, evidence))
	}
	if action.Kind == ActionSealSource && view.Observed.SourceState.ActiveTransactionCount != 0 {
		return wait(BarrierSourceTransactionsActive, fmt.Errorf(
			"source holds %d active transaction(s) at applied %d",
			view.Observed.SourceState.ActiveTransactionCount, view.Observed.SourceState.Applied))
	}
	phase, ok := phaseOf(plan, action, view.Observed)
	if !ok {
		return Decision{}, ErrInvalidPlan
	}
	if phase < rowPhase {
		return wait(BarrierObservationBehindCursor, fmt.Errorf(
			"member %d (leader %d) holding %v derives action %d in phase %d below cursor phase %d",
			view.Member, view.Leader, evidence, action.Kind, phase, rowPhase))
	}
	return Decision{Action: action, Phase: phase}, nil
}

func actionNeedsSourceLeader(kind ActionKind) bool {
	switch kind {
	case ActionStartCapture, ActionSealSource, ActionPruneRetained:
		return true
	default:
		return false
	}
}
