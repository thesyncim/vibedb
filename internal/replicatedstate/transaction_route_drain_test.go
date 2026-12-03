package replicatedstate

import (
	"crypto/sha256"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
)

// These tests state the contract between a distributed transaction and a
// topology or schema drain on one participant group, in terms of the
// transaction commands alone: a participant's prepare holds the group's
// route gate until that participant's apply-release or abort-release, so a
// drain begun in between stays pending and no DDL or topology step can
// proceed past a prepared transaction. A prepare that arrives while a drain
// is pending or active is refused with a no vote, so new work cannot starve
// the drain. Who holds the gate, and through which entries, is not part of
// the contract.

type drainParticipant struct {
	fixture relationBundleFixture
	machine *Machine
	next    uint64
	// topology is the topology session the drain commands use.
	topology replication.Command
}

func newDrainParticipant(t *testing.T) *drainParticipant {
	t.Helper()
	fixture := newRelationBundleFixture(t, true)
	return &drainParticipant{fixture: fixture, machine: fixture.machine, next: 3}
}

func (participant *drainParticipant) index() uint64 {
	index := participant.next
	participant.next++
	return index
}

func drainTestBatches(key string) []replication.RelationMutationBatch {
	return []replication.RelationMutationBatch{{
		Relation: 1,
		Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: []byte(key),
			Value: []byte(`{"email":"` + key + `@example.com"}`),
		}},
	}}
}

// prepare applies the participant's fused stage-and-prepare for id and
// returns its completion code and whether it left the transaction prepared.
func (participant *drainParticipant) prepare(
	t *testing.T, id distributedtxn.ID, key string, epoch uint64,
) (uint32, bool) {
	t.Helper()
	batches := drainTestBatches(key)
	control := fusedTargetControl(t, participant.fixture, id, distributedtxn.ReplicatedStagePrepareTarget, 0, batches)
	control.ControllerEpoch = epoch
	command := transactionCompletionCommand(t, participant.fixture.binding, control, batches)
	if err := participant.machine.AdmitCommand(command); err != nil {
		t.Fatalf("admit prepare: %v", err)
	}
	if _, err := participant.machine.ApplyNormal(normalMeta(participant.index()), command); err != nil {
		t.Fatalf("apply prepare: %v", err)
	}
	completion, _ := openTransactionCompletion(t, participant.machine, command)
	return completion.ResultCode, participant.targetState(t, id) == uint8(distributedtxn.TargetPrepared)
}

// finish applies the participant's fused apply-release or abort-release.
func (participant *drainParticipant) finish(
	t *testing.T, id distributedtxn.ID, operation distributedtxn.ReplicatedOperation, epoch uint64,
) {
	t.Helper()
	control := fusedTargetControl(t, participant.fixture, id, operation, 2, nil)
	control.ControllerEpoch = epoch
	command := transactionCompletionCommand(t, participant.fixture.binding, control, nil)
	applyTransactionCommand(t, participant.machine, participant.index(), command)
	if state := participant.targetState(t, id); state != uint8(distributedtxn.TargetReleased) {
		t.Fatalf("finished participant state = %d, want released", state)
	}
}

func (participant *drainParticipant) targetState(t *testing.T, id distributedtxn.ID) uint8 {
	t.Helper()
	key, _ := TransactionControlStorageKey(distributedtxn.ReplicatedRoleTarget, id)
	raw, found, err := participant.fixture.system.Collection.AppendRaw(nil, key[:])
	if err != nil || !found {
		t.Fatalf("read participant control: found=%v err=%v", found, err)
	}
	control, err := OpenTransactionControl(raw)
	if err != nil {
		t.Fatal(err)
	}
	return control.State
}

// beginDrain opens a topology session and proposes the group's exclusive
// drain, as a schema rollout or replica move does.
func (participant *drainParticipant) beginDrain(t *testing.T) routegate.Status {
	t.Helper()
	status, err := participant.machine.RouteGateStatus()
	if err != nil {
		t.Fatal(err)
	}
	topology := commandValue(participant.fixture.binding, 1)
	topology.AuthorityClass = replication.CommandAuthorityTopology
	topology.ClientID = id128(98)
	_, _, epoch := applySessionOpen(t, participant.machine, participant.index(), topology)
	topology.ClientEpoch = epoch
	topology.ClientSequence = 2
	participant.topology = topology
	gate, err := routegate.AppendCommand(nil, routegate.Command{
		Operation: routegate.OperationBeginExclusive, Epoch: status.Epoch,
		Identity: routegate.Identity(sha256.Sum256([]byte("schema-rollout/drain"))),
		Binding:  routegate.Binding(sha256.Sum256([]byte("catalog-op=9"))),
	})
	if err != nil {
		t.Fatal(err)
	}
	topology.Kind, topology.Batches, topology.RouteGate = replication.CommandRouteGate, nil, gate
	topology.Fingerprint = sha256.Sum256(append([]byte("route-gate/"), gate...))
	encoded := encodeCommand(t, topology)
	if _, err := participant.machine.ApplyNormal(normalMeta(participant.index()), encoded); err != nil {
		t.Fatalf("apply drain: %v", err)
	}
	return participant.gate(t)
}

func (participant *drainParticipant) gate(t *testing.T) routegate.Status {
	t.Helper()
	status, err := participant.machine.RouteGateStatus()
	if err != nil {
		t.Fatal(err)
	}
	return status
}

// requireDrainHeldByPrepared fails unless the drain is still pending behind
// a prepared transaction: a DDL or topology step needs an active drain with
// no pins, so a pending drain is what keeps it from proceeding.
func requireDrainHeldByPrepared(t *testing.T, name string, participant *drainParticipant) {
	t.Helper()
	status := participant.gate(t)
	if participant.machine.state.ActiveTransactionCount == 0 {
		t.Fatalf("%s: no prepared transaction to hold the drain", name)
	}
	if status.Drain.State == routegate.DrainActive || status.ActivePins+status.HeldTransactions == 0 {
		t.Fatalf("%s: drain %+v with %d active pins and %d held transactions completed while %d transactions are prepared",
			name, status.Drain, status.ActivePins, status.HeldTransactions,
			participant.machine.state.ActiveTransactionCount)
	}
}

func requireDrainActive(t *testing.T, name string, participant *drainParticipant) {
	t.Helper()
	status := participant.gate(t)
	if status.Drain.State != routegate.DrainActive || status.ActivePins != 0 ||
		status.HeldTransactions != 0 || participant.machine.state.ActiveTransactionCount != 0 {
		t.Fatalf("%s: drain %+v with %d active pins and %d prepared transactions, want it active over none",
			name, status.Drain, status.ActivePins, participant.machine.state.ActiveTransactionCount)
	}
}

// (i) A drain begun between a transaction's prepare and its apply-release
// stays pending on every participant until that participant has applied or
// aborted it, so no participant applies the transaction after a schema or
// route change the drain admits.
func TestTransactionPreparedParticipantHoldsDrainUntilRelease(t *testing.T) {
	committed, aborted := newDrainParticipant(t), newDrainParticipant(t)
	id := transactionCodecID(171)
	for _, participant := range []*drainParticipant{committed, aborted} {
		if code, prepared := participant.prepare(t, id, "drain-held", 7); code != ResultApplied || !prepared {
			t.Fatalf("prepare result=%d prepared=%v", code, prepared)
		}
		participant.beginDrain(t)
		requireDrainHeldByPrepared(t, "after the drain began", participant)
	}
	committed.finish(t, id, distributedtxn.ReplicatedApplyReleaseTarget, 7)
	requireDrainActive(t, "after apply-release", committed)
	requireDrainHeldByPrepared(t, "the other participant before its release", aborted)
	aborted.finish(t, id, distributedtxn.ReplicatedAbortReleaseTarget, 7)
	requireDrainActive(t, "after abort-release", aborted)
}

// (ii) The drain is not starved: a prepare that arrives after the drain began
// is refused with a no vote and holds nothing, so the drain completes as soon
// as the transactions prepared before it are done, however many new ones
// keep arriving. Refusing rather than queueing keeps a participant from
// holding a request behind a drain of unbounded length; the refused request
// aborts and its client retries.
func TestTransactionPrepareAfterDrainBeganIsRefusedAndDrainCompletes(t *testing.T) {
	participant := newDrainParticipant(t)
	early := transactionCodecID(172)
	if code, prepared := participant.prepare(t, early, "drain-early", 7); code != ResultApplied || !prepared {
		t.Fatalf("early prepare result=%d prepared=%v", code, prepared)
	}
	participant.beginDrain(t)
	for ordinal := byte(0); ordinal < 4; ordinal++ {
		late := transactionCodecID(180 + ordinal)
		code, prepared := participant.prepare(t, late, "drain-late-"+string('a'+ordinal), 7)
		if code == ResultApplied || prepared {
			t.Fatalf("prepare %d after the drain began: result=%d prepared=%v, want a no vote", ordinal, code, prepared)
		}
		requireDrainHeldByPrepared(t, "while late prepares arrive", participant)
	}
	participant.finish(t, early, distributedtxn.ReplicatedApplyReleaseTarget, 7)
	requireDrainActive(t, "once the early transaction is done", participant)
}

// (iii) The holder's controller is lost mid-transaction and a replacement
// takes the request over with a new epoch; the participant replica restarts
// in between. The drain stays pending across both and completes once the
// replacement's recovery aborts the prepared participant.
func TestTransactionDrainCompletesAfterHolderTakeoverAndReplicaRestart(t *testing.T) {
	participant := newDrainParticipant(t)
	id := transactionCodecID(173)
	if code, prepared := participant.prepare(t, id, "drain-takeover", 7); code != ResultApplied || !prepared {
		t.Fatalf("prepare result=%d prepared=%v", code, prepared)
	}
	participant.beginDrain(t)
	requireDrainHeldByPrepared(t, "after the drain began", participant)
	participant.machine = reopenRelationBundleFixture(t, participant.fixture)
	requireDrainHeldByPrepared(t, "after the replica restarted", participant)
	participant.finish(t, id, distributedtxn.ReplicatedAbortReleaseTarget, 8)
	requireDrainActive(t, "after the replacement aborted it", participant)
}
