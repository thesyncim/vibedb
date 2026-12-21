package replicatedstate

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
)

// ResultTransactionLive is a push-abort's outcome while the interactive
// coordinator's lease has not expired at the entry clock. The push changes
// nothing and leaves no witness, so a later push with the same bytes is
// evaluated again. Leader admission refuses such a push before proposal
// (ErrTransactionLive); an entry that reaches apply anyway records nothing
// and its completion stays unknown.
const ResultTransactionLive uint32 = 21

// ErrTransactionLive is a leader-local pre-proposal refusal: the push-abort
// names an interactive coordinator whose lease is still live at the leader's
// clock estimate. Nothing entered Raft; the pusher retries after the
// coordinator's expiry.
var ErrTransactionLive = errors.New("replicatedstate: interactive transaction lease is live; command not proposed")

// planInteractiveCoordinatorBegin creates an interactive coordinator: a
// staging control at revision 1 and its VTCI payload row with the lease
// expiry stamped from the entry clock. It stages no target. A begin that
// applies while the group's route gate is draining keeps no state and
// returns the drain's no vote; leader admission refuses it before proposal.
func (m *Machine) planInteractiveCoordinatorBegin(
	plan transactionCommandPlan,
	command replication.CommandView,
	control distributedtxn.ReplicatedCommand,
	applied uint64,
	commandDigest replication.Digest,
	controlKey [transactionControlStorageKeyBytes]byte,
) (transactionCommandPlan, error) {
	if m.routeGate.Draining() {
		plan.drainVote = true
		plan.command.resultCode = ResultIndexConflict
		return plan, nil
	}
	record, err := distributedtxn.OpenInteractiveCoordinator(control.Payload)
	if err != nil || record.ID() != control.ID || record.ExpiryWall() != 0 {
		return transactionCommandPlan{}, errors.Join(err, ErrTransactionStateCorrupt)
	}
	stored := make([]byte, len(control.Payload))
	copy(stored, control.Payload)
	expiry := distributedtxn.InteractiveCoordinatorExpiry(plan.entryClock.WallTime, record.LeaseNanos())
	if err := distributedtxn.SetInteractiveCoordinatorExpiry(stored, expiry); err != nil {
		return transactionCommandPlan{}, errors.Join(err, ErrTransactionStateCorrupt)
	}
	payloadRecord, err := AppendTransactionCoordinatorPayload(nil, control.ID, control.PayloadKind, stored)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	payloadKey, _ := TransactionCoordinatorPayloadStorageKey(control.ID)
	controlBytes, _ := TransactionControlResidentBytes(0)
	payloadBytes, err := TransactionCoordinatorPayloadResidentBytes(len(stored))
	if err != nil {
		return transactionCommandPlan{}, err
	}
	digest := record.Digest()
	durableControl := TransactionControl{
		ID: control.ID, Role: control.Role, State: uint8(distributedtxn.CoordinatorStaging),
		Revision: 1, PayloadKind: control.PayloadKind,
		ControllerEpoch: control.ControllerEpoch, ExecutionPinDigest: control.ExecutionPinDigest,
		BeginWall:     control.BeginWall,
		PayloadDigest: digest, PayloadBytes: uint64(len(stored)),
		PayloadCount:     uint64(record.ParticipantCount()),
		CoordinatorGroup: command.GroupID, CoordinatorShardIncarnation: command.ShardIncarnation,
		CoordinatorAllocation: command.AllocationGeneration, MutationDigest: digest,
		PrepareResultCode:    ResultApplied,
		ResidentControlBytes: controlBytes, ResidentPayloadBytes: payloadBytes,
	}
	stampTransactionWitness(&durableControl, control, commandDigest, applied, ResultApplied)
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

// planInteractiveCoordinatorLease renews (heartbeat) or push-aborts a staging
// interactive coordinator. A heartbeat moves the expiry to entry wall +
// lease, never lowering it, and advances the revision. A push-abort at or
// before the expiry changes nothing and stamps no witness; after it, the
// push decides abort exactly as AbortCoordinator does.
func (m *Machine) planInteractiveCoordinatorLease(
	plan transactionCommandPlan,
	control distributedtxn.ReplicatedCommand,
	existing TransactionControl,
	applied uint64,
	commandDigest replication.Digest,
	controlKey [transactionControlStorageKeyBytes]byte,
	snapshot pointSnapshot,
) (transactionCommandPlan, error) {
	if existing.Role != distributedtxn.ReplicatedRoleCoordinator ||
		existing.PayloadKind != distributedtxn.ReplicatedPayloadInteractiveCoordinator ||
		distributedtxn.CoordinatorState(existing.State) != distributedtxn.CoordinatorStaging {
		return transactionConflict(plan), nil
	}
	payloadKey, _ := TransactionCoordinatorPayloadStorageKey(control.ID)
	raw, found, err := snapshot.appendRaw(nil, payloadKey[:])
	if err != nil || !found {
		return transactionCommandPlan{}, errors.Join(err, ErrTransactionStateCorrupt)
	}
	payload, err := OpenTransactionCoordinatorPayload(raw)
	if err != nil || payload.ID != control.ID || payload.Kind != existing.PayloadKind {
		return transactionCommandPlan{}, errors.Join(err, ErrTransactionStateCorrupt)
	}
	record, err := distributedtxn.OpenInteractiveCoordinator(payload.Payload)
	if err != nil || record.Digest() != existing.PayloadDigest ||
		uint64(len(payload.Payload)) != existing.PayloadBytes {
		return transactionCommandPlan{}, errors.Join(err, ErrTransactionStateCorrupt)
	}
	expiry := record.ExpiryWall()
	if control.Operation == distributedtxn.ReplicatedPushAbortCoordinator {
		if plan.entryClock.WallTime <= expiry {
			plan.command.resultCode = ResultTransactionLive
			return plan, nil
		}
		existing.State = uint8(distributedtxn.CoordinatorAborted)
		existing.CoordinatorDecision = distributedtxn.CoordinatorAborted
		existing.Revision++
		stampTransactionWitness(&existing, control, commandDigest, applied, ResultApplied)
		encoded, err := AppendTransactionControl(nil, existing)
		if err != nil {
			return transactionCommandPlan{}, err
		}
		plan.rows = append(plan.rows, newTransactionPut(controlKey[:], encoded))
		plan.command.resultCode = ResultApplied
		return plan, nil
	}
	if renewed := distributedtxn.InteractiveCoordinatorExpiry(
		plan.entryClock.WallTime, record.LeaseNanos(),
	); renewed > expiry {
		expiry = renewed
	}
	// The payload view aliases the snapshot read, which this plan owns.
	if err := distributedtxn.SetInteractiveCoordinatorExpiry(payload.Payload, expiry); err != nil {
		return transactionCommandPlan{}, errors.Join(err, ErrTransactionStateCorrupt)
	}
	payloadRecord, err := AppendTransactionCoordinatorPayload(
		nil, control.ID, existing.PayloadKind, payload.Payload,
	)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	// A heartbeat may raise the record's begin, never lower it. Recovery
	// fences the record's participants with the begin it reads after the
	// record is decided, so it covers every begin the owner moved to while
	// the record was staging.
	existing.BeginWall = max(existing.BeginWall, control.BeginWall)
	existing.Revision++
	stampTransactionWitness(&existing, control, commandDigest, applied, ResultApplied)
	encoded, err := AppendTransactionControl(nil, existing)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	plan.rows = append(plan.rows,
		newTransactionPut(controlKey[:], encoded),
		newTransactionPut(payloadKey[:], payloadRecord),
	)
	plan.command.resultCode = ResultApplied
	return plan, nil
}

// transactionInteractiveCoordinatorPayloadValid checks a stored VTCI against
// its control: the stable creation digest, size, participant count, and
// resident charge. The expiry is the one field the lease rewrites.
func transactionInteractiveCoordinatorPayloadValid(
	control TransactionControl,
	payload []byte,
) bool {
	record, err := distributedtxn.OpenInteractiveCoordinator(payload)
	if err != nil {
		return false
	}
	resident, err := TransactionCoordinatorPayloadResidentBytes(len(payload))
	return err == nil && record.ID() == control.ID &&
		record.Digest() == control.PayloadDigest &&
		uint64(len(payload)) == control.PayloadBytes &&
		uint64(record.ParticipantCount()) == control.PayloadCount &&
		resident == control.ResidentPayloadBytes
}
