package replicatedstate

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/routegate"
)

// A coordinator that is not retired holds its group's route gate as a
// prepared participant does: its remaining waves (decision, abort,
// retirement) are sealed with the group's current coordinates, so a schema
// transition under it would refuse them as stale fences forever and leave
// ActiveTransactionCount nonzero, which refuses every later ownership step.

// schemaTransitionCommand is the fixture's next schema transition: one
// schema generation up, same placement.
func schemaTransitionCommand(t *testing.T, fixture relationBundleFixture) []byte {
	t.Helper()
	machine := fixture.machine
	toBinding := fixture.binding
	toBinding.SchemaGeneration++
	specs := relationBundleTables(fixture.base, fixture.global, fixture.index, RelationGlobalIndex)
	if err := fixture.base.Table.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := fixture.global.Table.Flush(); err != nil {
		t.Fatal(err)
	}
	audit, err := AuditSchemaImages(toBinding, specs)
	proof := audit.Certificate()
	if err != nil || !proof.Valid() {
		t.Fatalf("audit: %v", err)
	}
	contract, err := RelationBundleApplyContractDigest(toBinding, specs, BundleApplyContractOptions{
		MaxSessions: fixture.options.MaxSessions, RetryWindow: fixture.options.RetryWindow})
	if err != nil {
		t.Fatal(err)
	}
	transition := testSchemaTransition(fixture.binding, machine.manifestDigest, machine.applyContract,
		proof.ManifestDigest, contract, machine.state.ReplicaSetVersion)
	transition.FromPlacementDigest = machine.state.RelationPlacementDigest
	transition.SourceApplied = machine.state.Applied
	transition.ToPlacementDigest = proof.PlacementDigest
	encoded, err := AppendSchemaTransition(nil, transition)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func requireCoordinatorHoldsDrain(t *testing.T, name string, machine *Machine) {
	t.Helper()
	status, err := machine.RouteGateStatus()
	if err != nil {
		t.Fatal(err)
	}
	if machine.state.ActiveTransactionCount != 1 || status.HeldTransactions != 1 ||
		status.Drain.State != routegate.DrainPending {
		t.Fatalf("%s: drain %+v held=%d active=%d, want pending behind the one active coordinator",
			name, status.Drain, status.HeldTransactions, machine.state.ActiveTransactionCount)
	}
}

func testCoordinatorHoldsSchemaDrain(t *testing.T, variant string) {
	fixture := newSchemaPlacementFixture(t)
	id := transactionCodecID(61)
	p := &drainParticipant{fixture: fixture, machine: fixture.machine, next: 3}
	var finalWaves [][]byte
	switch variant {
	case "committed-unretired":
		applyTransactionCommand(t, fixture.machine, p.index(), fusedBeginCommand(t, fixture, id, []byte("hold")))
		applyTransactionCommand(t, fixture.machine, p.index(), commitDecisionCommand(t, fixture, id, hlc.Timestamp{}))
		applyTransactionCommand(t, fixture.machine, p.index(), applyReleaseCommand(t, fixture, id, hlc.Timestamp{}))
		p.beginDrain(t)
		finalWaves = append(finalWaves, transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
			Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedRetireCoordinator,
			ID: id, ExpectedRevision: 2, PayloadKind: distributedtxn.ReplicatedPayloadRetirement,
			Payload: transactionRetirementPayload(t, distributedtxn.ReplicatedRetirementSummary{
				AffectedRows: 1, AffectedRowsValid: true}),
		}, nil))
	case "staging-after-no-vote":
		p.beginDrain(t)
		code, _, err := applyTransactionCommandCode(t, fixture.machine, p.index(),
			fusedBeginCommand(t, fixture, id, []byte("hold")))
		if err != nil || !transactionRejectedVote(code) {
			t.Fatalf("begin during a drain: vote=%d err=%v, want a no vote", code, err)
		}
		finalWaves = append(finalWaves, transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
			Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedAbortCoordinator,
			ID: id, ExpectedRevision: 1, PayloadKind: distributedtxn.ReplicatedPayloadNone,
		}, nil), transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
			Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedRetireCoordinator,
			ID: id, ExpectedRevision: 2, PayloadKind: distributedtxn.ReplicatedPayloadRetirement,
			Payload: transactionRetirementPayload(t, distributedtxn.ReplicatedRetirementSummary{}),
		}, nil))
	}
	requireCoordinatorHoldsDrain(t, variant, fixture.machine)

	// A schema transition proposed without waiting for the drain is refused
	// at apply and changes nothing.
	transition := schemaTransitionCommand(t, fixture)
	if _, err := fixture.machine.ApplyNormal(normalMeta(p.index()), transition); err != nil {
		t.Fatalf("apply refused schema transition: %v", err)
	}
	if fixture.machine.state.LastKind == RecordSchema ||
		fixture.machine.state.TransitionRefusal.Reason != TransitionRefusedActiveTransactions {
		t.Fatalf("schema transition under an active coordinator: kind=%d refusal=%+v",
			fixture.machine.state.LastKind, fixture.machine.state.TransitionRefusal)
	}

	// The coordinator's sealed waves still apply, which ends the hold and
	// activates the drain; the transition then applies.
	for i, wave := range finalWaves {
		if code, _, err := applyTransactionCommandCode(t, fixture.machine, p.index(), wave); err != nil || code != ResultApplied {
			t.Fatalf("%s: sealed wave %d code=%d err=%v", variant, i, code, err)
		}
	}
	requireDrainActive(t, variant, p)
	if _, err := fixture.machine.ApplyNormal(normalMeta(p.index()), schemaTransitionCommand(t, fixture)); err != nil {
		t.Fatalf("apply schema transition: %v", err)
	}
	if fixture.machine.state.LastKind != RecordSchema {
		t.Fatalf("%s: schema transition after the coordinator retired: kind=%d refusal=%+v",
			variant, fixture.machine.state.LastKind, fixture.machine.state.TransitionRefusal)
	}
}

func TestCommittedUnretiredCoordinatorHoldsSchemaDrain(t *testing.T) {
	testCoordinatorHoldsSchemaDrain(t, "committed-unretired")
}

func TestCoordinatorStagedDuringDrainHoldsItUntilRetired(t *testing.T) {
	testCoordinatorHoldsSchemaDrain(t, "staging-after-no-vote")
}

// The coordinator's hold is derived from replicated state on every open: a
// replica reopened while a committed coordinator awaits retirement holds the
// drain pending, and the retirement activates it.
func TestCoordinatorHoldOnDrainSurvivesReopen(t *testing.T) {
	p := newDrainParticipant(t)
	fixture := p.fixture
	id := transactionCodecID(62)
	applyTransactionCommand(t, p.machine, p.index(), fusedBeginCommand(t, fixture, id, []byte("hold")))
	applyTransactionCommand(t, p.machine, p.index(), commitDecisionCommand(t, fixture, id, hlc.Timestamp{}))
	applyTransactionCommand(t, p.machine, p.index(), applyReleaseCommand(t, fixture, id, hlc.Timestamp{}))
	p.beginDrain(t)
	requireCoordinatorHoldsDrain(t, "before reopen", p.machine)
	p.machine = reopenRelationBundleFixture(t, fixture)
	requireCoordinatorHoldsDrain(t, "after reopen", p.machine)
	retire := transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedRetireCoordinator,
		ID: id, ExpectedRevision: 2, PayloadKind: distributedtxn.ReplicatedPayloadRetirement,
		Payload: transactionRetirementPayload(t, distributedtxn.ReplicatedRetirementSummary{
			AffectedRows: 1, AffectedRowsValid: true}),
	}, nil)
	if code, _, err := applyTransactionCommandCode(t, p.machine, p.index(), retire); err != nil || code != ResultApplied {
		t.Fatalf("retire after reopen: code=%d err=%v", code, err)
	}
	requireDrainActive(t, "after the coordinator retired", p)
}

// The first copy of a schema change that applies decides the change. One
// refused under an active transaction stays refused once that transaction
// ends, in any member's copy and across a reopen: a member that learned of the
// refusal has given its prepared schema up, so a later copy must not commit it.
// A change prepared after the refusal applies.
func TestRefusedSchemaChangeStaysRefused(t *testing.T) {
	p := newDrainParticipant(t)
	fixture := p.fixture
	id := transactionCodecID(63)
	applyTransactionCommand(t, p.machine, p.index(), fusedBeginCommand(t, fixture, id, []byte("hold")))
	applyTransactionCommand(t, p.machine, p.index(), commitDecisionCommand(t, fixture, id, hlc.Timestamp{}))
	applyTransactionCommand(t, p.machine, p.index(), applyReleaseCommand(t, fixture, id, hlc.Timestamp{}))
	change := schemaChangeFrom(t, fixture.binding, p.machine, p.machine.Applied())
	view, err := OpenSchemaTransition(change)
	if err != nil {
		t.Fatal(err)
	}
	sibling := view.SchemaTransition
	sibling.CatalogCASDigest[0]++
	fromSibling, err := AppendSchemaTransition(nil, sibling)
	if err != nil {
		t.Fatal(err)
	}
	refused := func(when string, command []byte) {
		t.Helper()
		index := p.index()
		if _, err := p.machine.ApplyNormal(normalMeta(index), command); err != nil {
			t.Fatalf("%s: %v", when, err)
		}
		if state := p.machine.state; state.LastKind != RecordTransitionRefused || state.TransitionRefusal.Applied != index {
			t.Fatalf("%s: kind=%d refusal=%+v at %d, want refused", when, state.LastKind, state.TransitionRefusal, index)
		}
	}
	refused("under a coordinator", change)
	if reason := p.machine.state.TransitionRefusal.Reason; reason != TransitionRefusedActiveTransactions {
		t.Fatalf("first refusal reason = %d", reason)
	}
	applyTransactionCommand(t, p.machine, p.index(), transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedRetireCoordinator,
		ID: id, ExpectedRevision: 2, PayloadKind: distributedtxn.ReplicatedPayloadRetirement,
		Payload: transactionRetirementPayload(t, distributedtxn.ReplicatedRetirementSummary{
			AffectedRows: 1, AffectedRowsValid: true}),
	}, nil))
	if active := p.machine.state.ActiveTransactionCount; active != 0 {
		t.Fatalf("%d active transactions after the retirement", active)
	}
	p.machine = reopenRelationBundleFixture(t, fixture)
	for name, command := range map[string][]byte{"the refused copy": change, "another member's copy": fromSibling} {
		if _, committed, err := p.machine.ObserveSchemaTransition(command); committed || !errors.Is(err, ErrTransitionRefused) {
			t.Fatalf("observe %s: committed=%v err=%v", name, committed, err)
		}
	}
	refused("another member's copy after a reopen", fromSibling)
	refused("the same copy", change)
	if _, err := p.machine.ApplyNormal(normalMeta(p.index()), schemaChangeFrom(t, fixture.binding, p.machine, p.machine.Applied())); err != nil {
		t.Fatal(err)
	}
	requireSchemaChange(t, p.machine)
}
