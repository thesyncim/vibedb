package replicatedstate

import (
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
)

// A single-group direct apply proposed before a drain applied but committed
// after it votes no and publishes nothing, the same refusal a prepare gets.
// Leader admission refuses new ones while the drain is held.
func TestTransactionDirectApplyDuringDrainVotesNo(t *testing.T) {
	participant := newDrainParticipant(t)
	participant.beginDrain(t)
	requireDrainActive(t, "after the drain began on an idle group", participant)
	rows := participant.fixture.base.Table.Len()
	batches := drainTestBatches("drain-direct")
	control := fusedTargetControl(t, participant.fixture, transactionCodecID(190),
		distributedtxn.ReplicatedApplySingleTarget, 1, batches)
	command := transactionCompletionCommand(t, participant.fixture.binding, control, batches)
	code, _, err := applyProposedTransactionCommandCode(t, participant.machine, participant.index(), command)
	if err != nil || code != ResultIndexConflict {
		t.Fatalf("direct apply during a drain = %d, %v, want ResultIndexConflict", code, err)
	}
	if after := participant.fixture.base.Table.Len(); after != rows {
		t.Fatalf("direct apply during a drain changed the relation from %d to %d rows", rows, after)
	}
	requireDrainActive(t, "after the refused direct apply", participant)
}

// A leader never proposes a direct apply that would only cast the drain's no
// vote: the refusal is pre-proposal, so the drain's applied cut stays exactly
// where the drain owner observed it however many writers keep arriving. Apply
// still records the vote for an entry proposed before the drain applied.
func TestTransactionDirectApplyDuringDrainRefusedBeforeProposal(t *testing.T) {
	participant := newDrainParticipant(t)
	batches := drainTestBatches("drain-admit")
	control := fusedTargetControl(t, participant.fixture, transactionCodecID(192),
		distributedtxn.ReplicatedApplySingleTarget, 1, batches)
	command := transactionCompletionCommand(t, participant.fixture.binding, control, batches)
	if err := participant.machine.AdmitCommand(command); err != nil {
		t.Fatalf("admit direct apply before the drain: %v", err)
	}
	participant.beginDrain(t)
	requireDrainActive(t, "after the drain began on an idle group", participant)
	applied := participant.machine.Applied()
	for range 3 {
		if err := participant.machine.AdmitCommand(command); !errors.Is(err, ErrRouteGateDraining) {
			t.Fatalf("admit direct apply during a drain = %v, want ErrRouteGateDraining", err)
		}
	}
	if got := participant.machine.Applied(); got != applied {
		t.Fatalf("refused admission moved applied from %d to %d", applied, got)
	}
	// An entry that was already proposed still applies as the drain's vote.
	code, _, err := applyProposedTransactionCommandCode(t, participant.machine, participant.index(), command)
	if err != nil || code != ResultIndexConflict {
		t.Fatalf("direct apply during a drain = %d, %v, want ResultIndexConflict", code, err)
	}
	requireDrainActive(t, "after the straggler vote", participant)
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
	transition.SourceApplied = machine.state.Applied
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
	// The release changed rows, so the change built before it is refused and
	// one built after it applies.
	if _, err := machine.ApplyNormal(normalMeta(participant.index()), encoded); err != nil {
		t.Fatal(err)
	}
	requireContentRefusal(t, machine)
	transition.SourceApplied = machine.ContentApplied()
	if encoded, err = AppendSchemaTransition(nil, transition); err != nil {
		t.Fatal(err)
	}
	if _, err := machine.ApplyNormal(normalMeta(participant.index()), encoded); err != nil ||
		machine.state.LastKind != RecordSchema {
		t.Fatalf("schema transition after the release = %v, last kind %d", err, machine.state.LastKind)
	}
}
