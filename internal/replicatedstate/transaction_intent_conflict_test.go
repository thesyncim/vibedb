package replicatedstate

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
)

// applyTransactionCommandCode applies one transaction command and returns
// the completion the proposer settles from durable lookup, whatever its
// code. A lookup error is returned as-is: it is what the proposer sees.
func applyTransactionCommandCode(
	t testing.TB,
	machine *Machine,
	index uint64,
	command []byte,
) (uint32, TransactionCompletionResult, error) {
	t.Helper()
	if err := machine.AdmitCommand(command); err != nil {
		t.Fatalf("admit transaction at %d: %v", index, err)
	}
	if _, err := machine.ApplyNormal(normalMeta(index), command); err != nil {
		t.Fatalf("apply transaction at %d: %v", index, err)
	}
	lookup, err := machine.LookupCompletion(command)
	if err != nil {
		return 0, TransactionCompletionResult{}, err
	}
	completion, err := replication.OpenCompletion(lookup.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	result, err := OpenTransactionCompletionResult(completion.ResultCode, completion.InlineResult)
	if err != nil {
		t.Fatal(err)
	}
	return completion.ResultCode, result, nil
}

func fusedBeginControl(
	t testing.TB,
	fixture relationBundleFixture,
	id distributedtxn.ID,
	batches []replication.RelationMutationBatch,
) distributedtxn.ReplicatedCommand {
	t.Helper()
	digest, err := replication.TransactionMutationDigest(batches)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := distributedtxn.AppendCoordinator(nil, distributedtxn.CoordinatorRecord{
		ID: id, State: distributedtxn.CoordinatorStaging, Revision: 1,
		CatalogGeneration: fixture.binding.SchemaGeneration, RecoveryDeadline: 1,
		Targets: []distributedtxn.TransactionTargetRef{{
			Distribution:         []byte(fixture.binding.Distribution),
			Shard:                []byte(fixture.binding.Shard),
			RoutingVersion:       fixture.binding.RoutingVersion,
			AllocationGeneration: fixture.binding.AllocationGeneration,
			OwnershipEpoch:       fixture.binding.OwnershipEpoch,
			AuthorityWitness:     transactionRouteAuthorityWitness(fixture.binding, fixture.machine.manifestDigest),
			MutationDigest:       digest, State: distributedtxn.TargetStaged,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return distributedtxn.ReplicatedCommand{
		Role:        distributedtxn.ReplicatedRoleCoordinator,
		Operation:   distributedtxn.ReplicatedBeginPrepareCoordinator,
		ID:          id,
		PayloadKind: distributedtxn.ReplicatedPayloadCoordinator,
		Payload:     payload,
		Target: distributedtxn.TransactionTargetStage{
			CoordinatorGroup:            distributedtxn.ID(fixture.binding.GroupID),
			CoordinatorShardIncarnation: distributedtxn.ID(fixture.binding.ShardIncarnation),
			CoordinatorAllocation:       fixture.binding.AllocationGeneration,
			BucketBits:                  8,
			IntentScopes:                []distributedtxn.IntentScope{{Start: 0, End: 256}},
			MutationDigest:              digest,
		},
	}
}

func intentConflictPutBatches(key []byte, document string) []replication.RelationMutationBatch {
	return []replication.RelationMutationBatch{{
		Relation: 1,
		Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: key, Value: []byte(document),
		}},
	}}
}

func transactionControlFound(
	t testing.TB,
	fixture relationBundleFixture,
	role distributedtxn.ReplicatedRole,
	id distributedtxn.ID,
) (TransactionControlView, bool) {
	t.Helper()
	key, err := TransactionControlStorageKey(role, id)
	if err != nil {
		t.Fatal(err)
	}
	raw, found, err := fixture.system.Collection.AppendRaw(nil, key[:])
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		return TransactionControlView{}, false
	}
	view, err := OpenTransactionControl(raw)
	if err != nil {
		t.Fatal(err)
	}
	return view, true
}

// TestTransactionFusedPrepareMeetingForeignIntentLeavesNoVote pins the
// pre-vote behaviour: a fused prepare that meets another transaction's
// intent plans ResultTransactionConflict but persists nothing, so the loser
// has no durable vote and its proposer finds no completion at all.
// Re-proposing the same bytes after the holder releases prepares normally,
// so the outcome depends on retry timing.
func TestTransactionFusedPrepareMeetingForeignIntentLeavesNoVote(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	key := []byte("intent-collision")
	holder := transactionCodecID(201)
	loser := transactionCodecID(202)
	holderBatches := intentConflictPutBatches(key, `{"email":"holder@example.com"}`)
	loserBatches := intentConflictPutBatches(key, `{"email":"loser@example.com"}`)
	holderPrepare := transactionCompletionCommand(t, fixture.binding, fusedTargetControl(
		t, fixture, holder, distributedtxn.ReplicatedStagePrepareTarget, 0, holderBatches,
	), holderBatches)
	applyTransactionCommand(t, fixture.machine, 3, holderPrepare)
	before := fixture.machine.state

	loserPrepare := transactionCompletionCommand(t, fixture.binding, fusedTargetControl(
		t, fixture, loser, distributedtxn.ReplicatedStagePrepareTarget, 0, loserBatches,
	), loserBatches)
	if code, _, err := applyTransactionCommandCode(t, fixture.machine, 4, loserPrepare); !errors.Is(err, ErrCompletionNotFound) {
		t.Fatalf("foreign-intent prepare completion=%d err=%v, want not found", code, err)
	}
	if _, found := transactionControlFound(t, fixture, distributedtxn.ReplicatedRoleTarget, loser); found {
		t.Fatal("foreign-intent prepare persisted a control record")
	}
	after := fixture.machine.state
	if after.TransactionControlCount != before.TransactionControlCount ||
		after.ActiveTransactionCount != before.ActiveTransactionCount ||
		after.TransactionIntentRows != before.TransactionIntentRows {
		t.Fatalf("foreign-intent prepare changed accounting: before=%+v after=%+v", before, after)
	}

	abort := transactionCompletionCommand(t, fixture.binding, fusedTargetControl(
		t, fixture, holder, distributedtxn.ReplicatedAbortReleaseTarget, 2, nil,
	), nil)
	applyTransactionCommand(t, fixture.machine, 5, abort)
	code, result, err := applyTransactionCommandCode(t, fixture.machine, 6, loserPrepare)
	if err != nil || code != ResultApplied || result.Revision != 2 {
		t.Fatalf("re-proposed prepare after release result=%d %+v err=%v", code, result, err)
	}
}

// TestTransactionFusedBeginMeetingForeignIntentLeavesNoVote pins the same
// behaviour for the coordinator's fused begin: neither the coordinator nor
// its local target is created.
func TestTransactionFusedBeginMeetingForeignIntentLeavesNoVote(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	key := []byte("intent-collision-begin")
	holder := transactionCodecID(203)
	loser := transactionCodecID(204)
	holderBatches := intentConflictPutBatches(key, `{"email":"holder@example.com"}`)
	loserBatches := intentConflictPutBatches(key, `{"email":"loser@example.com"}`)
	holderPrepare := transactionCompletionCommand(t, fixture.binding, fusedTargetControl(
		t, fixture, holder, distributedtxn.ReplicatedStagePrepareTarget, 0, holderBatches,
	), holderBatches)
	applyTransactionCommand(t, fixture.machine, 3, holderPrepare)

	begin := transactionCompletionCommand(
		t, fixture.binding, fusedBeginControl(t, fixture, loser, loserBatches), loserBatches,
	)
	if code, _, err := applyTransactionCommandCode(t, fixture.machine, 4, begin); !errors.Is(err, ErrCompletionNotFound) {
		t.Fatalf("foreign-intent begin completion=%d err=%v, want not found", code, err)
	}
	for _, role := range []distributedtxn.ReplicatedRole{
		distributedtxn.ReplicatedRoleCoordinator, distributedtxn.ReplicatedRoleTarget,
	} {
		if _, found := transactionControlFound(t, fixture, role, loser); found {
			t.Fatalf("foreign-intent begin persisted role %d", role)
		}
	}
	if fixture.machine.state.TransactionControlCount != 1 ||
		fixture.machine.state.TransactionIntentRows != 1 {
		t.Fatalf("foreign-intent begin accounting=%+v", fixture.machine.state)
	}
}
