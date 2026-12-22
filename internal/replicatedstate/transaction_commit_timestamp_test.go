package replicatedstate

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
)

const commitTimestampHour = int64(3_600_000_000_000)

func wallStampedMeta(index uint64, wall int64) raftmodel.ApplyMeta {
	meta := normalMeta(index)
	meta.Stamp = raftmodel.EntryStamp{Form: raftmodel.EntryStampAbsolute, Wall: wall}
	return meta
}

func applyStampedTransaction(
	t *testing.T, machine *Machine, meta raftmodel.ApplyMeta, command []byte,
) (replication.CompletionView, TransactionCompletionResult) {
	t.Helper()
	if err := machine.AdmitCommand(command); err != nil {
		t.Fatalf("admit transaction at %d: %v", meta.Index, err)
	}
	if _, err := machine.ApplyNormal(meta, command); err != nil {
		t.Fatalf("apply transaction at %d: %v", meta.Index, err)
	}
	return openTransactionCompletion(t, machine, command)
}

func readTransactionControl(
	t testing.TB, fixture relationBundleFixture, role distributedtxn.ReplicatedRole, id distributedtxn.ID,
) TransactionControl {
	t.Helper()
	key, _ := TransactionControlStorageKey(role, id)
	raw, found, err := fixture.system.Table.AppendRaw(nil, key[:])
	if err != nil || !found {
		t.Fatalf("read control role %d: found=%v err=%v", role, found, err)
	}
	control, err := OpenTransactionControl(raw)
	if err != nil {
		t.Fatal(err)
	}
	return control.TransactionControl
}

func fusedBeginCommand(
	t *testing.T, fixture relationBundleFixture, id distributedtxn.ID, key []byte,
) []byte {
	t.Helper()
	return fusedBeginCommandAt(t, fixture, id, key, 0)
}

func fusedBeginCommandAt(
	t *testing.T, fixture relationBundleFixture, id distributedtxn.ID, key []byte, begin int64,
) []byte {
	t.Helper()
	batches := []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{{
		Kind: replication.MutationPutAbsentOrEqual, Key: key, Value: []byte(`{"email":"` + string(key) + `@example.com"}`),
	}}}}
	digest, err := replication.TransactionMutationDigest(batches)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := distributedtxn.AppendCoordinator(nil, distributedtxn.CoordinatorRecord{
		ID: id, State: distributedtxn.CoordinatorStaging, Revision: 1,
		CatalogGeneration: fixture.binding.SchemaGeneration, RecoveryLease: 1,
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
	return transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedBeginPrepareCoordinator,
		ID: id, PayloadKind: distributedtxn.ReplicatedPayloadCoordinator, Payload: payload,
		BeginWall: begin,
		Target: distributedtxn.TransactionTargetStage{
			CoordinatorGroup:            distributedtxn.ID(fixture.binding.GroupID),
			CoordinatorShardIncarnation: distributedtxn.ID(fixture.binding.ShardIncarnation),
			CoordinatorAllocation:       fixture.binding.AllocationGeneration,
			BucketBits:                  8,
			IntentScopes:                []distributedtxn.IntentScope{{Start: 0, End: 256}},
			MutationDigest:              digest,
		},
	}, batches)
}

func commitDecisionCommand(
	t *testing.T, fixture relationBundleFixture, id distributedtxn.ID, carried hlc.Timestamp,
) []byte {
	t.Helper()
	return transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedCommitCoordinator,
		ID: id, ExpectedRevision: 1, PayloadKind: distributedtxn.ReplicatedPayloadNone,
		CommitTimestamp: carried,
	}, nil)
}

func applyReleaseCommand(
	t *testing.T, fixture relationBundleFixture, id distributedtxn.ID, commit hlc.Timestamp,
) []byte {
	t.Helper()
	control := fusedTargetControl(t, fixture, id, distributedtxn.ReplicatedApplyReleaseTarget, 2, nil)
	control.CommitTimestamp = commit
	return transactionCompletionCommand(t, fixture.binding, control, nil)
}

// TestTransactionCommitsAtOneTimestampAboveEveryPrepare follows one
// participant group that is also the coordinator group:
//   - the yes vote records the group's commit clock after the prepare entry;
//   - the decision records the carried maximum of the other participants'
//     prepare timestamps, raised to this group's own;
//   - apply-release publishes at the decision timestamp even when the entry
//     is stamped an hour behind it, and leaves the commit clock at or above it;
//   - controls, clock and completions survive reopen.
func TestTransactionCommitsAtOneTimestampAboveEveryPrepare(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	const base = int64(1_900_000_000_000_000_000)

	ahead := transactionCodecID(150)
	begin := fusedBeginCommand(t, fixture, ahead, []byte("ts-ahead"))
	applyStampedTransaction(t, fixture.machine, wallStampedMeta(3, base), begin)
	prepared := readTransactionControl(t, fixture, distributedtxn.ReplicatedRoleTarget, ahead)
	if prepared.PrepareTimestamp != fixture.machine.CommitClock() ||
		prepared.PrepareTimestamp != (hlc.Timestamp{WallTime: base}) {
		t.Fatalf("prepare timestamp %s, clock after prepare %s", prepared.PrepareTimestamp, fixture.machine.CommitClock())
	}

	// Another participant prepared an hour later; its timestamp wins.
	other := hlc.Timestamp{WallTime: base + commitTimestampHour, Logical: 3}
	decision := commitDecisionCommand(t, fixture, ahead, other)
	completion, result := applyStampedTransaction(t, fixture.machine, wallStampedMeta(4, base+1), decision)
	coordinator := readTransactionControl(t, fixture, distributedtxn.ReplicatedRoleCoordinator, ahead)
	if completion.ResultCode != ResultApplied || result.Timestamp != other || coordinator.CommitTimestamp != other {
		t.Fatalf("decision result %+v, recorded %s, want %s", result, coordinator.CommitTimestamp, other)
	}
	if !fixture.machine.CommitClock().Less(other) {
		t.Fatalf("decision raised the coordinator clock to %s", fixture.machine.CommitClock())
	}

	// A commit below the prepare is refused as a settled conflict, without
	// touching the participant.
	low := applyReleaseCommand(t, fixture, ahead, hlc.Timestamp{WallTime: base - 1})
	if err := fixture.machine.AdmitCommand(low); !errors.Is(err, ErrCommitBelowPrepare) {
		t.Fatalf("commit below prepare admission error %v", err)
	}
	if _, err := fixture.machine.ApplyNormal(wallStampedMeta(5, base+2), low); err != nil {
		t.Fatal(err)
	}
	if still := readTransactionControl(t, fixture, distributedtxn.ReplicatedRoleTarget, ahead); still.State != uint8(distributedtxn.TargetPrepared) ||
		!still.CommitTimestamp.IsEmpty() {
		t.Fatalf("commit below prepare changed the participant: %+v", still)
	}

	// The participant's own leader stamps the apply-release an hour behind
	// the decision; the published clock still reaches the decision.
	release := applyReleaseCommand(t, fixture, ahead, other)
	completion, result = applyStampedTransaction(t, fixture.machine, wallStampedMeta(6, base+3), release)
	released := readTransactionControl(t, fixture, distributedtxn.ReplicatedRoleTarget, ahead)
	if completion.ResultCode != ResultApplied || result.Timestamp != other ||
		released.CommitTimestamp != other || released.PrepareTimestamp != prepared.PrepareTimestamp {
		t.Fatalf("apply-release result %+v, control %+v", result, released)
	}
	if fixture.machine.CommitClock() != other {
		t.Fatalf("clock after commit %s, want %s", fixture.machine.CommitClock(), other)
	}

	// A decision carrying less than this group's own prepare is raised to it.
	low2 := transactionCodecID(151)
	applyStampedTransaction(t, fixture.machine, wallStampedMeta(7, base+4*commitTimestampHour),
		fusedBeginCommand(t, fixture, low2, []byte("ts-low")))
	ownPrepare := readTransactionControl(t, fixture, distributedtxn.ReplicatedRoleTarget, low2).PrepareTimestamp
	_, result = applyStampedTransaction(t, fixture.machine, wallStampedMeta(8, base+4*commitTimestampHour+1),
		commitDecisionCommand(t, fixture, low2, hlc.Timestamp{WallTime: 1}))
	if result.Timestamp != ownPrepare ||
		readTransactionControl(t, fixture, distributedtxn.ReplicatedRoleCoordinator, low2).CommitTimestamp != ownPrepare {
		t.Fatalf("decision %s, want own prepare %s", result.Timestamp, ownPrepare)
	}

	clock := fixture.machine.CommitClock()
	reopened := reopenRelationBundleFixture(t, fixture)
	if reopened.CommitClock() != clock {
		t.Fatalf("reopened clock %s, want %s", reopened.CommitClock(), clock)
	}
	if _, after := openTransactionCompletion(t, reopened, release); after.Timestamp != other {
		t.Fatalf("reopened apply-release timestamp %s, want %s", after.Timestamp, other)
	}
	if _, after := openTransactionCompletion(t, reopened, decision); after.Timestamp != other {
		t.Fatalf("reopened decision timestamp %s, want %s", after.Timestamp, other)
	}
}
