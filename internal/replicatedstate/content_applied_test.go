package replicatedstate

import (
	"crypto/sha256"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
)

// schemaChangeFrom is a schema change whose target was built at cut.
func schemaChangeFrom(t *testing.T, binding Binding, machine *Machine, cut uint64) []byte {
	t.Helper()
	transition := testSchemaTransition(binding, machine.manifestDigest, machine.applyContract,
		sha256.Sum256([]byte("content-manifest")), sha256.Sum256([]byte("content-contract")),
		machine.state.ReplicaSetVersion)
	transition.FromPlacementDigest = machine.state.RelationPlacementDigest
	transition.SourceApplied = cut
	encoded, err := AppendSchemaTransition(nil, transition)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

// applyAtTerm applies command as the leader of term committed it.
func (participant *drainParticipant) applyAtTerm(t *testing.T, term uint64, command []byte) {
	t.Helper()
	meta := normalMeta(participant.index())
	meta.Term = term
	if _, err := participant.machine.ApplyNormal(meta, command); err != nil {
		t.Fatal(err)
	}
}

func requireContentRefusal(t *testing.T, machine *Machine) {
	t.Helper()
	if machine.state.LastKind == RecordSchema || machine.state.TransitionRefusal.Reason != TransitionRefusedContent {
		t.Fatalf("change from a stale image: last kind %d, refusal %+v",
			machine.state.LastKind, machine.state.TransitionRefusal)
	}
}

func requireSchemaChange(t *testing.T, machine *Machine) {
	t.Helper()
	if machine.state.LastKind != RecordSchema || machine.state.ContentApplied != machine.state.Applied {
		t.Fatalf("schema change: last kind %d, content %d of %d, refusal %+v", machine.state.LastKind,
			machine.state.ContentApplied, machine.state.Applied, machine.state.TransitionRefusal)
	}
}

// A transaction prepared before the drain releases its rows during it. An
// image cut between the two lacks those rows, so the change built from it is
// refused, whichever leader committed the release and across a reopen. An
// aborting release changes no row and refuses nothing.
func TestSchemaChangeRefusesImageCutBeforeRelease(t *testing.T) {
	for _, test := range []struct {
		name      string
		operation distributedtxn.ReplicatedOperation
		refused   bool
	}{
		{"commit", distributedtxn.ReplicatedApplyReleaseTarget, true},
		{"abort", distributedtxn.ReplicatedAbortReleaseTarget, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			p := newDrainParticipant(t)
			id := transactionCodecID(193)
			if code, prepared := p.prepare(t, id, "content", 7); code != ResultApplied || !prepared {
				t.Fatalf("prepare result=%d prepared=%v", code, prepared)
			}
			if status := p.beginDrain(t); status.Drain.State != routegate.DrainPending {
				t.Fatalf("drain over a prepared transaction = %d, want pending", status.Drain.State)
			}
			cut := p.machine.Applied()
			if !p.machine.ContentUnchangedSince(cut) {
				t.Fatal("beginning a drain counted as a content change")
			}
			p.applyAtTerm(t, 2, nil)
			if !p.machine.ContentUnchangedSince(cut) {
				t.Fatal("a leader change counted as a content change")
			}
			control := fusedTargetControl(t, p.fixture, id, test.operation, 2, nil)
			control.ControllerEpoch = 7
			p.applyAtTerm(t, 2, transactionCompletionCommand(t, p.fixture.binding, control, nil))
			requireDrainActive(t, "after the release", p)

			p.machine = reopenRelationBundleFixture(t, p.fixture)
			p.applyAtTerm(t, 3, schemaChangeFrom(t, p.fixture.binding, p.machine, cut))
			if !test.refused {
				requireSchemaChange(t, p.machine)
				return
			}
			requireContentRefusal(t, p.machine)
			// The refusal itself changed nothing, so a target rebuilt at the
			// release is current.
			p.applyAtTerm(t, 3, schemaChangeFrom(t, p.fixture.binding, p.machine, p.machine.ContentApplied()))
			requireSchemaChange(t, p.machine)
		})
	}
}

// Writes the drain refuses leave the cut current, however many arrive.
func TestSchemaChangeIgnoresWritesTheDrainRefuses(t *testing.T) {
	p := newDrainParticipant(t)
	p.beginDrain(t)
	cut := p.machine.Applied()
	batches := drainTestBatches("late")
	for round := range 3 {
		control := fusedTargetControl(t, p.fixture, transactionCodecID(byte(80+round)),
			distributedtxn.ReplicatedApplySingleTarget, 1, batches)
		direct := transactionCompletionCommand(t, p.fixture.binding, control, batches)
		if code, _, err := applyProposedTransactionCommandCode(t, p.machine, p.index(), direct); err != nil || code != ResultIndexConflict {
			t.Fatalf("direct apply during a drain = %d, %v", code, err)
		}
	}
	if content := p.machine.ContentApplied(); content > cut {
		t.Fatalf("refused writes moved content to %d, past the cut %d", content, cut)
	}
	p.applyAtTerm(t, 2, schemaChangeFrom(t, p.fixture.binding, p.machine, cut))
	requireSchemaChange(t, p.machine)
}

// Two replicas whose rows differ still agree on which entries count: a delete
// one of them finds nothing for, and an insert only one of them refuses.
func TestContentAppliedDoesNotDependOnRows(t *testing.T) {
	left, right := newRelationBundleFixture(t, true), newRelationBundleFixture(t, true)
	put := func(key, value string) []replication.RelationMutationBatch {
		return []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: []byte(key), Value: []byte(value)}}}}
	}
	// The third entry differs between the replicas: right has diverged.
	if _, err := left.machine.ApplyNormal(normalMeta(3), left.command(t, 1, put("a", `{"email":"a"}`)...)); err != nil {
		t.Fatal(err)
	}
	if _, err := right.machine.ApplyNormal(normalMeta(3), right.command(t, 1, put("b", `{"email":"b"}`)...)); err != nil {
		t.Fatal(err)
	}
	for i, batches := range [][]replication.RelationMutationBatch{
		put("b", `{"email":"other"}`),
		{{Relation: 1, Mutations: []replication.Mutation{{Kind: replication.MutationDelete, Key: []byte("a")}}}},
		{{Relation: 1, Mutations: []replication.Mutation{{Kind: replication.MutationDelete, Key: []byte("absent")}}}},
	} {
		index := uint64(4 + i)
		command := left.command(t, uint64(2+i), batches...)
		for _, f := range []relationBundleFixture{left, right} {
			if _, err := f.machine.ApplyNormal(normalMeta(index), command); err != nil {
				t.Fatal(err)
			}
		}
		if l, r := left.machine.ContentApplied(), right.machine.ContentApplied(); l != index || r != index {
			t.Fatalf("entry %d: content %d and %d, want both %d", index, l, r, index)
		}
	}
}
