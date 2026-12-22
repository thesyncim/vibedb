package replicatedstate

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/store/durable"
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

// drainedBeginWaves are the waves a requester may still send, or have in
// flight, for a transaction whose begin a drain refused.
func drainedBeginWaves(t *testing.T, fixture relationBundleFixture, id distributedtxn.ID) [][]byte {
	t.Helper()
	return [][]byte{transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedAbortCoordinator,
		ID: id, ExpectedRevision: 1, PayloadKind: distributedtxn.ReplicatedPayloadNone,
		BeginWall: floorTestWall,
	}, nil), transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedRetireCoordinator,
		ID: id, ExpectedRevision: 2, PayloadKind: distributedtxn.ReplicatedPayloadRetirement,
		Payload:   transactionRetirementPayload(t, distributedtxn.ReplicatedRetirementSummary{}),
		BeginWall: floorTestWall,
	}, nil)}
}

// installOnNewReplica opens a new replica from machine's snapshot artifact.
func installOnNewReplica(t *testing.T, machine *Machine) *Machine {
	t.Helper()
	snapshot, err := machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	artifact, manifest := writeSnapshotArtifactFixture(t, snapshot)
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	dir, system, base, global, index := snapshotStageBundleTargets(t)
	relations := snapshotStageBundleSpecs(base, global, index)
	stage, err := NewBundleSnapshotArtifactStage(manifest, system, relations, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stage.Receive(bytes.NewReader(artifact), func([]byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	installed, err := stage.OpenCandidateBundle(testBootstrap(), log, snapshotStageBundleOptions(relations))
	if err != nil {
		t.Fatal(err)
	}
	return installed
}

// A coordinator begin that applies during a drain creates no control, so it
// cannot refuse the schema change the drain is for, and the same begin stays
// refused: under the drain, after it ends, across a reopen, and on
// a replica built from a snapshot.
func TestCoordinatorBeginDuringDrainIsRefusedForGood(t *testing.T) {
	p := newDrainParticipant(t)
	fixture, id := p.fixture, transactionCodecID(61)
	begin := fusedBeginCommandAt(t, fixture, id, []byte("hold"), floorTestWall)
	requireRefused := func(step string) {
		t.Helper()
		before := p.machine.state
		code, _, err := applyTransactionCommandCode(t, p.machine, p.index(), begin)
		if err != nil || code != ResultTransactionReclaimed {
			t.Fatalf("%s: begin code=%d err=%v, want reclaimed", step, code, err)
		}
		after := p.machine.state
		if after.ActiveTransactionCount != 0 || after.TransactionControlCount != before.TransactionControlCount ||
			after.TransactionPayloadRows != before.TransactionPayloadRows ||
			after.TransactionIntentRows != before.TransactionIntentRows ||
			after.TransactionReclaimFloor != floorTestWall+1 {
			t.Fatalf("%s: refused begin left state %+v", step, after)
		}
	}
	p.beginDrain(t)
	requireDrainActive(t, "before the begin", p)
	requireRefused("under the drain")
	requireDrainActive(t, "after the begin", p)
	for i, wave := range drainedBeginWaves(t, fixture, id) {
		if code, _, err := applyTransactionCommandCode(t, p.machine, p.index(), wave); err != nil || code != ResultApplied {
			t.Fatalf("abort wave %d code=%d err=%v", i, code, err)
		}
	}
	requireRefused("again under the drain")
	p.machine = reopenRelationBundleFixture(t, fixture)
	requireDrainActive(t, "after reopen", p)
	requireRefused("after reopen")
	p.machine = installOnNewReplica(t, p.machine)
	requireDrainActive(t, "after snapshot install", p)
	requireRefused("after snapshot install")
	p.releaseDrain(t)
	requireRefused("after the drain ended")
}

// The schema change applies with a refused begin, its duplicate and its
// aborting waves around it in any order.
func TestSchemaChangeAppliesAroundDrainedBegin(t *testing.T) {
	for position := range 5 {
		t.Run(fmt.Sprintf("after-%d-waves", position), func(t *testing.T) {
			fixture := newSchemaPlacementFixture(t)
			id := transactionCodecID(61)
			p := &drainParticipant{fixture: fixture, machine: fixture.machine, next: 3}
			begin := fusedBeginCommandAt(t, fixture, id, []byte("hold"), floorTestWall)
			waves := append([][]byte{begin, begin}, drainedBeginWaves(t, fixture, id)...)
			p.beginDrain(t)
			for i, wave := range waves[:position] {
				if _, _, err := applyTransactionCommandCode(t, p.machine, p.index(), wave); err != nil {
					t.Fatalf("wave %d: %v", i, err)
				}
			}
			if _, err := p.machine.ApplyNormal(normalMeta(p.index()), schemaTransitionCommand(t, fixture)); err != nil {
				t.Fatal(err)
			}
			if p.machine.state.LastKind != RecordSchema {
				t.Fatalf("schema change refused: %+v", p.machine.state.TransitionRefusal)
			}
		})
	}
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

// The floor a refused begin raises only refuses transactions the group has
// not seen. One it already holds, whose begin is older than that floor, still
// commits, aborts and retires, also when a replica reopens in between and the
// recovery driver finishes it.
func TestRefusedBeginKeepsOlderTransactions(t *testing.T) {
	const older int64 = floorTestWall - 10
	for _, commit := range []bool{true, false} {
		for _, reopen := range []bool{false, true} {
			t.Run(fmt.Sprintf("commit=%v,reopen=%v", commit, reopen), func(t *testing.T) {
				p := newDrainParticipant(t)
				owned, remote := transactionCodecID(71), transactionCodecID(72)
				prepare := func(id distributedtxn.ID, key string) (uint32, error) {
					batches := drainTestBatches(key)
					control := fusedTargetControl(t, p.fixture, id, distributedtxn.ReplicatedStagePrepareTarget, 0, batches)
					control.BeginWall = older
					code, _, err := applyTransactionCommandCode(t, p.machine, p.index(),
						transactionCompletionCommand(t, p.fixture.binding, control, batches))
					return code, err
				}
				applyTransactionCommand(t, p.machine, p.index(),
					fusedBeginCommandAt(t, p.fixture, owned, []byte("owned"), older))
				if code, err := prepare(remote, "remote"); err != nil || code != ResultApplied {
					t.Fatalf("prepare before the drain: code=%d err=%v", code, err)
				}
				p.beginDrain(t)
				if code, _, err := applyTransactionCommandCode(t, p.machine, p.index(),
					fusedBeginCommandAt(t, p.fixture, transactionCodecID(73), []byte("new"), floorTestWall)); err != nil ||
					code != ResultTransactionReclaimed || p.machine.state.TransactionReclaimFloor <= older {
					t.Fatalf("begin under the drain: code=%d err=%v floor=%d", code, err, p.machine.state.TransactionReclaimFloor)
				}
				if reopen {
					p.machine = reopenRelationBundleFixture(t, p.fixture)
				}
				if active := p.machine.state.ActiveTransactionCount; active != 3 {
					t.Fatalf("active controls = %d, want a coordinator and two participants", active)
				}

				decide, finish := distributedtxn.ReplicatedAbortCoordinator, distributedtxn.ReplicatedAbortReleaseTarget
				summary, begin := distributedtxn.ReplicatedRetirementSummary{}, older
				if commit { // only abort-side transitions carry their begin
					begin = 0
					decide, finish = distributedtxn.ReplicatedCommitCoordinator, distributedtxn.ReplicatedApplyReleaseTarget
					summary = distributedtxn.ReplicatedRetirementSummary{AffectedRows: 1, AffectedRowsValid: true}
				}
				advance := func(operation distributedtxn.ReplicatedOperation, revision uint64,
					kind distributedtxn.ReplicatedPayloadKind, payload []byte) {
					t.Helper()
					applyTransactionCommand(t, p.machine, p.index(), transactionCompletionCommand(t, p.fixture.binding,
						distributedtxn.ReplicatedCommand{Role: distributedtxn.ReplicatedRoleCoordinator, Operation: operation,
							ID: owned, ExpectedRevision: revision, PayloadKind: kind, Payload: payload, BeginWall: begin}, nil))
				}
				advance(decide, 1, distributedtxn.ReplicatedPayloadNone, nil)
				p.finish(t, owned, finish, 0)
				p.finish(t, remote, finish, 0)
				advance(distributedtxn.ReplicatedRetireCoordinator, 2, distributedtxn.ReplicatedPayloadRetirement,
					transactionRetirementPayload(t, summary))
				requireDrainActive(t, "after the older transactions finished", p)
				for _, key := range []string{"owned", "remote"} {
					row, err := p.machine.PointReadInto(1, []byte(key), 1, p.machine.relations[0].target.Limits.MaxDocumentBytes, nil)
					if err != nil || row.Found != commit {
						t.Fatalf("row %q found=%v err=%v, want found=%v", key, row.Found, err, commit)
					}
				}

				// An older transaction the group first hears of after the raise
				// is refused without a record, so its requester runs it again.
				p.releaseDrain(t)
				if code, err := prepare(transactionCodecID(74), "late"); err != nil || code != ResultTransactionReclaimed {
					t.Fatalf("older prepare after the raise: code=%d err=%v", code, err)
				}
				if p.machine.state.ActiveTransactionCount != 0 {
					t.Fatal("refused prepare left an active control")
				}
			})
		}
	}
}
