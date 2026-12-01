package replicatedstate

import (
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

// promoteSecondVoter applies the membership every ownership transition
// fixture needs: the source and target are both voters.
func promoteSecondVoter(t *testing.T, machine *Machine, index uint64, voters ...uint64) {
	t.Helper()
	if len(voters) == 0 {
		voters = []uint64{1, 2}
	}
	if _, err := machine.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: index, Term: 2, Type: pb.EntryConfChange,
	}, &pb.ConfState{Voters: voters}); err != nil {
		t.Fatalf("apply configuration at %d: %v", index, err)
	}
}

// transactionCommandAt is transactionCompletionCommand at an explicit replica
// set version, for fixtures whose membership has moved past bootstrap.
func transactionCommandAt(
	t *testing.T,
	binding Binding,
	replicaSetVersion uint64,
	control distributedtxn.ReplicatedCommand,
	batches []replication.RelationMutationBatch,
) []byte {
	t.Helper()
	control.ControllerEpoch = 7
	control.ExecutionPinDigest = transactionCodecDigest(19)
	transaction, err := distributedtxn.AppendReplicatedCommand(nil, control)
	if err != nil {
		t.Fatal(err)
	}
	sequence, err := replication.TransactionClientSequence(transaction)
	if err != nil {
		t.Fatal(err)
	}
	return encodeCommand(t, replication.Command{
		Kind:      replication.CommandTransaction,
		ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
		Distribution:          binding.Distribution, Shard: binding.Shard,
		AllocationGeneration: binding.AllocationGeneration,
		ShardIncarnation:     binding.ShardIncarnation, GroupID: binding.GroupID,
		ReplicaSetVersion: replicaSetVersion, ActivePolicyGeneration: binding.ActivePolicyGeneration,
		ProtectionEpoch: binding.ProtectionEpoch, OwnershipEpoch: binding.OwnershipEpoch,
		SchemaGeneration: binding.SchemaGeneration, RoutingVersion: binding.RoutingVersion,
		RouteGeneration: binding.RouteGeneration,
		Tenant:          []byte("tenant"), ClientID: replication.ID128(control.ID),
		ClientEpoch: uint64(control.Role), ClientSequence: sequence,
		Fingerprint: sha256.Sum256(transaction), Transaction: transaction, Batches: batches,
	})
}

func assertTransitionRefused(t *testing.T, machine *Machine, index uint64, before Binding) {
	t.Helper()
	if err := machine.poisonError(); err != nil {
		t.Fatalf("refused transition poisoned the machine: %v", err)
	}
	state := machine.state
	if state.Applied != index || state.LastKind != RecordTransitionRefused || state.Binding != before ||
		machine.binding != before {
		t.Fatalf("refused transition state applied=%d kind=%d binding=%+v, want %d refused %+v",
			state.Applied, state.LastKind, state.Binding, index, before)
	}
}

// A transaction stage committed between the leader's admission and the
// transition's apply must refuse the transition on every replica, not poison
// the group. The identical bytes apply once the transaction drains.
func TestOwnershipTransitionRefusedAtApplyByActiveTransaction(t *testing.T) {
	t.Run("plain", func(t *testing.T) { testOwnershipTransitionRefusedByActiveTransaction(t, false) })
	// A live transition capture records the refused entry as a no-change
	// transition; the capture must not turn the refusal into a failure.
	t.Run("capturing", func(t *testing.T) { testOwnershipTransitionRefusedByActiveTransaction(t, true) })
}

func testOwnershipTransitionRefusedByActiveTransaction(t *testing.T, capturing bool) {
	fixture := newRelationBundleFixture(t, true)
	if capturing {
		limits := durable.Options{MaxDocumentBytes: 1024, InlineValueBytes: 128}
		fixture = newRelationBundleFixtureWithCollectionOptions(t, true, true, limits, limits)
		capture := &relationTestCapture{
			sessionLeaseCapture: sessionLeaseCapture{target: fixture.options.TransitionCaptureTarget}, all: true,
		}
		if err := fixture.machine.BeginTransitionCapture(capture); err != nil {
			t.Fatal(err)
		}
	}
	machine := fixture.machine
	promoteSecondVoter(t, machine, 3)
	before := machine.binding
	transition, err := AppendOwnershipTransition(nil, testOwnershipTransition(before, 3))
	if err != nil {
		t.Fatal(err)
	}
	if err := machine.AdmitCommand(transition); err != nil {
		t.Fatalf("admit transition before the transaction: %v", err)
	}
	id := transactionCodecID(240)
	batches := []replication.RelationMutationBatch{{
		Relation: 1,
		Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: []byte("raced-seal"),
			Value: []byte(`{"email":"raced@example.com"}`),
		}},
	}}
	mutationDigest, err := replication.TransactionMutationDigest(batches)
	if err != nil {
		t.Fatal(err)
	}
	stage := transactionCommandAt(t, before, 3, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleTarget, Operation: distributedtxn.ReplicatedStageTarget,
		ID: id, PayloadKind: distributedtxn.ReplicatedPayloadTargetStage,
		Target: distributedtxn.TransactionTargetStage{
			CoordinatorGroup:            distributedtxn.ID(before.GroupID),
			CoordinatorShardIncarnation: distributedtxn.ID(before.ShardIncarnation),
			CoordinatorAllocation:       before.AllocationGeneration,
			BucketBits:                  8,
			IntentScopes:                []distributedtxn.IntentScope{{Start: 0, End: 256}},
			MutationDigest:              mutationDigest,
		},
	}, batches)
	targetStep := func(operation distributedtxn.ReplicatedOperation, expected uint64) []byte {
		return transactionCommandAt(t, before, 3, distributedtxn.ReplicatedCommand{
			Role: distributedtxn.ReplicatedRoleTarget, Operation: operation, ID: id,
			ExpectedRevision: expected, PayloadKind: distributedtxn.ReplicatedPayloadNone,
		}, nil)
	}
	applyTransactionCommand(t, machine, 4, stage)
	if machine.state.ActiveTransactionCount != 1 {
		t.Fatalf("active transactions = %d, want 1", machine.state.ActiveTransactionCount)
	}
	if _, err := machine.ApplyNormal(normalMeta(5), transition); err != nil {
		t.Fatalf("apply raced transition: %v", err)
	}
	assertTransitionRefused(t, machine, 5, before)
	if refusal := machine.LastTransitionRefusal(); refusal.Applied != 5 ||
		refusal.Reason != TransitionRefusedActiveTransactions ||
		refusal.Digest != TransitionCommandDigest(transition) {
		t.Fatalf("recorded refusal = %+v", refusal)
	}
	// Replaying the published refused entry is idempotent.
	if _, err := machine.ApplyNormal(normalMeta(5), transition); err != nil {
		t.Fatalf("replay refused transition: %v", err)
	}
	if err := machine.AdmitCommand(transition); !errors.Is(err, ErrOwnershipTransition) {
		t.Fatalf("admission while the transaction is active = %v", err)
	}
	applyTransactionCommand(t, machine, 6, targetStep(distributedtxn.ReplicatedAbortTarget, 1))
	applyTransactionCommand(t, machine, 7, targetStep(distributedtxn.ReplicatedReleaseTarget, 2))
	if machine.state.ActiveTransactionCount != 0 {
		t.Fatalf("active transactions after release = %d", machine.state.ActiveTransactionCount)
	}
	if err := machine.AdmitCommand(transition); err != nil {
		t.Fatalf("admit transition after drain: %v", err)
	}
	if _, err := machine.ApplyNormal(normalMeta(8), transition); err != nil {
		t.Fatalf("apply transition after drain: %v", err)
	}
	if machine.state.LastKind != RecordOwnership ||
		machine.state.Binding.OwnershipEpoch != before.OwnershipEpoch+1 {
		t.Fatalf("drained transition state = %+v", machine.state)
	}
}

func TestOwnershipTransitionRefusedAtApplyByStaleCoordinates(t *testing.T) {
	for _, test := range []struct {
		name  string
		race  func(t *testing.T, fixture machineFixture, transition []byte) uint64
		cause TransitionRefusalReason
	}{
		{
			name: "replica set moved",
			race: func(t *testing.T, fixture machineFixture, _ []byte) uint64 {
				promoteSecondVoter(t, fixture.machine, 3, 1, 2, 3)
				return 4
			},
			cause: TransitionRefusedReplicaSet,
		},
		{
			name: "duplicate copy after the first applied",
			race: func(t *testing.T, fixture machineFixture, transition []byte) uint64 {
				if _, err := fixture.machine.ApplyNormal(normalMeta(3), transition); err != nil {
					t.Fatalf("first copy: %v", err)
				}
				if fixture.machine.state.LastKind != RecordOwnership {
					t.Fatalf("first copy kind = %d", fixture.machine.state.LastKind)
				}
				return 4
			},
			cause: TransitionRefusedCoordinates,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newMachineFixture(t)
			machine := fixture.machine
			if _, err := machine.InstallSnapshot(fixture.bootstrap); err != nil {
				t.Fatal(err)
			}
			promoteSecondVoter(t, machine, 2)
			transition, err := AppendOwnershipTransition(nil, testOwnershipTransition(machine.binding, 2))
			if err != nil {
				t.Fatal(err)
			}
			if err := machine.AdmitCommand(transition); err != nil {
				t.Fatal(err)
			}
			index := test.race(t, fixture, transition)
			before := machine.binding
			if _, err := machine.ApplyNormal(normalMeta(index), transition); err != nil {
				t.Fatalf("apply raced transition: %v", err)
			}
			assertTransitionRefused(t, machine, index, before)
			if refusal := machine.LastTransitionRefusal(); refusal.Reason != test.cause {
				t.Fatalf("refusal reason = %d, want %d", refusal.Reason, test.cause)
			}
			reopened, err := Open(
				fixture.binding, fixture.bootstrap, fixture.system,
				UserCollection{Name: "docs", Target: fixture.user}, fixture.log, machine.options,
			)
			if err != nil {
				t.Fatalf("reopen after refusal: %v", err)
			}
			if reopened.state.Applied != index || reopened.state.LastKind != RecordTransitionRefused ||
				reopened.LastTransitionRefusal() != machine.LastTransitionRefusal() {
				t.Fatalf("reopened refusal state=%+v refusal=%+v", reopened.state, reopened.LastTransitionRefusal())
			}
			if _, err := reopened.ApplyNormal(normalMeta(index), transition); err != nil {
				t.Fatalf("replay after reopen: %v", err)
			}
			if _, err := reopened.ApplyNormal(normalMeta(index+1), nil); err != nil {
				t.Fatalf("group stopped serving after refusal: %v", err)
			}
		})
	}
}

// Identity that admission proved cannot change between admission and apply;
// a mismatch there is divergence and still stops the replica.
func TestOwnershipTransitionImmutableIdentityMismatchStillPoisons(t *testing.T) {
	fixture := newMachineFixture(t)
	machine := fixture.machine
	if _, err := machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	promoteSecondVoter(t, machine, 2)
	foreign := machine.binding
	foreign.GroupID[0] ^= 0xff
	transition, err := AppendOwnershipTransition(nil, testOwnershipTransition(foreign, 2))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := machine.ApplyNormal(normalMeta(3), transition); !errors.Is(err, ErrOwnershipTransition) {
		t.Fatalf("foreign transition apply = %v", err)
	}
	if machine.poisonError() == nil {
		t.Fatal("foreign transition did not stop the replica")
	}
}

// A schema transition that a configuration entry raced is refused at apply:
// the source bundle keeps serving and the settlement probe reports the exact
// command as definitely refused instead of pending forever.
func TestSchemaTransitionRefusedAtApplyKeepsSourceBundle(t *testing.T) {
	fixture := newMachineFixture(t)
	machine := fixture.machine
	if _, err := machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	toBinding := fixture.binding
	toBinding.SchemaGeneration++
	toRelations, toManifest, err := prepareRelationCollections(toBinding, []RelationCollection{{
		Relation: 1, Kind: RelationJSON, Name: "docs", Target: fixture.user,
	}})
	if err != nil {
		t.Fatal(err)
	}
	toContract, err := bundleApplyContractDigest(
		toManifest, toRelations, machine.options.MaxSessions, machine.options.RetryWindow,
		machine.options.RequestLedgerCapacityBytes, machine.options.RequestLedgerCleanupReserveBytes,
		machine.options.RequestLedgerRange, routeGateRecordLimit(),
	)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := AppendSchemaTransition(nil, testSchemaTransition(
		fixture.binding, machine.manifestDigest, machine.applyContract,
		toManifest, toContract, machine.state.ReplicaSetVersion,
	))
	if err != nil {
		t.Fatal(err)
	}
	if err := machine.AdmitCommand(encoded); err != nil {
		t.Fatal(err)
	}
	promoteSecondVoter(t, machine, 2)
	before := machine.binding
	if _, err := machine.ApplyNormal(normalMeta(3), encoded); err != nil {
		t.Fatalf("apply raced schema transition: %v", err)
	}
	assertTransitionRefused(t, machine, 3, before)
	if machine.schemaTransitioned || machine.state.TransitionRefusal.Reason != TransitionRefusedReplicaSet {
		t.Fatalf("refused schema transition latched the bundle: refusal=%+v", machine.state.TransitionRefusal)
	}
	if _, err := machine.RelationManifestDigest(); err != nil {
		t.Fatalf("source bundle stopped serving: %v", err)
	}
	if _, committed, err := machine.ObserveSchemaTransition(encoded); committed ||
		!errors.Is(err, ErrTransitionRefused) {
		t.Fatalf("observe refused schema transition committed=%t err=%v", committed, err)
	}
	if _, err := machine.ApplyNormal(normalMeta(3), encoded); err != nil {
		t.Fatalf("replay refused schema transition: %v", err)
	}
	if _, err := machine.ApplyNormal(normalMeta(4), nil); err != nil {
		t.Fatalf("group stopped applying after refusal: %v", err)
	}
}
