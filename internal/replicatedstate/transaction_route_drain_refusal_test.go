package replicatedstate

import (
	"crypto/sha256"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
)

// A single-group direct apply is one entry, so it is never in flight across a
// drain; while a drain is pending or active it votes no and publishes
// nothing, the same refusal a prepare gets.
func TestTransactionDirectApplyDuringDrainVotesNo(t *testing.T) {
	participant := newDrainParticipant(t)
	participant.beginDrain(t)
	requireDrainActive(t, "after the drain began on an idle group", participant)
	rows := participant.fixture.base.Collection.Len()
	batches := drainTestBatches("drain-direct")
	control := fusedTargetControl(t, participant.fixture, transactionCodecID(190),
		distributedtxn.ReplicatedApplySingleTarget, 1, batches)
	command := transactionCompletionCommand(t, participant.fixture.binding, control, batches)
	code, _, err := applyTransactionCommandCode(t, participant.machine, participant.index(), command)
	if err != nil || code != ResultIndexConflict {
		t.Fatalf("direct apply during a drain = %d, %v, want ResultIndexConflict", code, err)
	}
	if after := participant.fixture.base.Collection.Len(); after != rows {
		t.Fatalf("direct apply during a drain changed the relation from %d to %d rows", rows, after)
	}
	requireDrainActive(t, "after the refused direct apply", participant)
}

// A schema transition never lands over a prepared participant: the drain a
// schema change takes already waits for it, and a transition proposed
// without that drain is refused at apply until the participant has released.
func TestTransactionSchemaTransitionRefusedOverPreparedParticipant(t *testing.T) {
	participant := newDrainParticipant(t)
	id := transactionCodecID(191)
	if code, prepared := participant.prepare(t, id, "drain-schema", 7); code != ResultApplied || !prepared {
		t.Fatalf("prepare result=%d prepared=%v", code, prepared)
	}
	machine := participant.machine
	transition := testSchemaTransition(participant.fixture.binding, machine.manifestDigest, machine.applyContract,
		sha256.Sum256([]byte("drain-target-manifest")), sha256.Sum256([]byte("drain-target-contract")),
		machine.state.ReplicaSetVersion)
	transition.FromPlacementDigest = machine.state.RelationPlacementDigest
	encoded, err := AppendSchemaTransition(nil, transition)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := machine.ApplyNormal(normalMeta(participant.index()), encoded); err != nil {
		t.Fatalf("apply refused schema transition: %v", err)
	}
	if machine.state.LastKind == RecordSchema ||
		machine.state.TransitionRefusal.Reason != TransitionRefusedActiveTransactions {
		t.Fatalf("schema transition over a prepared participant: last kind %d, refusal %+v",
			machine.state.LastKind, machine.state.TransitionRefusal)
	}
	participant.finish(t, id, distributedtxn.ReplicatedApplyReleaseTarget, 7)
	if _, err := machine.ApplyNormal(normalMeta(participant.index()), encoded); err != nil ||
		machine.state.LastKind != RecordSchema {
		t.Fatalf("schema transition after the release = %v, last kind %d", err, machine.state.LastKind)
	}
}
