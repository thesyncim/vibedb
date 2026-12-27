package rebalance

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibedb/gateway"
)

const (
	replicaMoveCursorReady uint64 = iota + 1
	replicaMoveCursorExecuting
	replicaMoveCursorApplied
)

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
	base, ok := verifiedReplicaMoveBase(record, plan)
	if !ok {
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
	err := journal.PublishOperation(ctx, expected, *next)
	return settleReplicaMoveWrite(ctx, journal, *next, err)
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
	plan *Plan,
	cut ReplicatedMoveCut,
) bool {
	base, ok := verifiedReplicaMoveBase(record, plan)
	if !ok || base != replicaMovePlanBaseDigest(plan) {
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

// verifiedReplicaMoveBase authenticates the complete stored cursor and its
// base against the plan's operation ID. A caller may compare this cursor to
// newer observations only after the proof matches.
func verifiedReplicaMoveBase(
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
	return cursor, replicaMoveActionProof(operation, intentDigest, replicaMovePlanBaseDigest(plan), cursor)
}

// A pending submission or revision must resolve to the exact record before
// the controller can use it as evidence. Deletion instead requires absence.
func settleReplicaMoveWrite(
	ctx context.Context,
	journal ReplicatedOperationJournal,
	record gateway.ReplicatedOperationRecord,
	err error,
) error {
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
