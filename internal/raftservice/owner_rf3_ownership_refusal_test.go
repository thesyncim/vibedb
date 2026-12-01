package raftservice_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/orderedkey"
)

// An ownership transition (a split seal or a replica-move step) admitted while
// a transaction stage is proposed but not yet applied lands behind that stage
// in the log. Every replica must refuse it at apply and keep serving; once the
// transaction drains the same operation retries and applies.
func TestRF3OwnershipTransitionRacedByTransactionStageIsRefusedNotPoisoned(t *testing.T) {
	cluster := newMultiGroupTransactionRF3Cluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	const group = 1
	key := cluster.groups[group].key
	if err := cluster.owners[0].Campaign(ctx, key); err != nil {
		t.Fatal(err)
	}
	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, key)
	base := cluster.groups[group].bases[leader]
	open := rf3SessionOpenCommand(base)
	opened, err := cluster.submit(ctx, group, leader, appendRF3Command(t, open), multiGroupRF3NoFault)
	if err != nil {
		t.Fatal(err)
	}
	waitRF3Applied(t, ctx, cluster.owners[:], nil, key, opened.Outcome.AppliedIndex)

	serving := mustRF3State(t, ctx, cluster.owners[leader], key)
	target := uint64(leader+1)%multiGroupRF3Voters + 1
	observed, err := cluster.owners[leader].ObserveReplica(ctx, key, target)
	if err != nil {
		t.Fatal(err)
	}
	from := observed.State.Binding
	transition, err := replicatedstate.AppendOwnershipTransition(nil, replicatedstate.OwnershipTransition{
		From: from, ExpectedReplicaSetVersion: observed.State.ReplicaSetVersion,
		SourceMember: serving.Status.MemberID, TargetMember: target,
		ToOwnershipEpoch: from.OwnershipEpoch + 1, ToRoutingVersion: from.RoutingVersion + 1,
		ToRouteGeneration: from.RouteGeneration + 1, ToOwnedRange: from.OwnedRange,
	})
	if err != nil {
		t.Fatal(err)
	}

	rowKey, ok := orderedkey.AppendJSONString(nil, []byte(`"raced-ownership"`), orderedkey.Ascending)
	if !ok {
		t.Fatal("encode row key")
	}
	batches := []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{{
		Kind: replication.MutationPut, Key: rowKey, Value: []byte(`{"id":"raced-ownership"}`),
	}}}}
	mutationDigest, err := replication.TransactionMutationDigest(batches)
	if err != nil {
		t.Fatal(err)
	}
	id := distributedtxn.ID{0x6f, 0x77, 0x6e, 0x2d, 0x72, 0x61, 0x63, 0x65}
	binding := base.Binding
	stage := rf3TransactionCommand(t, base, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleTarget, Operation: distributedtxn.ReplicatedStageTarget,
		ID: id, PayloadKind: distributedtxn.ReplicatedPayloadTargetStage,
		Target: distributedtxn.TransactionTargetStage{
			CoordinatorGroup:            distributedtxn.ID(binding.GroupID),
			CoordinatorShardIncarnation: distributedtxn.ID(binding.ShardIncarnation),
			CoordinatorAllocation:       binding.AllocationGeneration,
			BucketBits:                  8, IntentScopes: []distributedtxn.IntentScope{{Start: 0, End: 256}},
			MutationDigest: mutationDigest,
		},
	}, batches)
	targetStep := func(operation distributedtxn.ReplicatedOperation, expected uint64) []byte {
		return rf3TransactionCommand(t, base, distributedtxn.ReplicatedCommand{
			Role: distributedtxn.ReplicatedRoleTarget, Operation: operation, ID: id,
			ExpectedRevision: expected, PayloadKind: distributedtxn.ReplicatedPayloadNone,
		}, nil)
	}

	// Order the log: with the leader cut off, the stage is proposed but cannot
	// commit, so the transition's admission still sees zero active
	// transactions and lands behind it once the partition heals.
	cluster.network.isolate(leader)
	staged := make(chan error, 1)
	go func() {
		_, err := cluster.submit(ctx, group, leader, stage, multiGroupRF3NoFault)
		staged <- err
	}()
	time.Sleep(20 * time.Millisecond)
	if err := cluster.owners[leader].ProposeOwnershipTransition(ctx, serving.Fence(), transition); err != nil {
		cluster.network.heal(leader)
		t.Fatalf("propose ownership transition behind the stage: %v", err)
	}
	cluster.network.heal(leader)
	if err := <-staged; err != nil {
		t.Fatalf("stage: %v", err)
	}

	refused := func(member int) (replicatedstate.State, bool) {
		observation, err := cluster.owners[member].ObserveReplica(ctx, key, target)
		if err != nil {
			return replicatedstate.State{}, false
		}
		refusal := observation.State.TransitionRefusal
		return observation.State, refusal.Applied != 0 &&
			refusal.Digest == replicatedstate.TransitionCommandDigest(transition)
	}
	for member := range cluster.owners {
		for {
			state, done := refused(member)
			if done {
				if state.TransitionRefusal.Reason != replicatedstate.TransitionRefusedActiveTransactions ||
					state.Binding.OwnershipEpoch != from.OwnershipEpoch || state.ActiveTransactionCount != 1 {
					t.Fatalf("member %d refusal state = %+v", member, state)
				}
				break
			}
			if ctx.Err() != nil {
				t.Fatalf("member %d never recorded the refusal", member)
			}
			time.Sleep(time.Millisecond)
		}
	}

	// The group keeps serving on every replica: the leader admits the
	// transaction's own resolution, which the stale latch must not refuse.
	for _, step := range [][]byte{
		targetStep(distributedtxn.ReplicatedAbortTarget, 1),
		targetStep(distributedtxn.ReplicatedReleaseTarget, 2),
	} {
		result, err := cluster.submit(ctx, group, leader, step, multiGroupRF3NoFault)
		if err != nil {
			t.Fatalf("resolve raced transaction: %v", err)
		}
		waitRF3Applied(t, ctx, cluster.owners[:], nil, key, result.Outcome.AppliedIndex)
	}

	// The same operation retries its exact bytes and now applies everywhere.
	for {
		err := cluster.owners[leader].ProposeOwnershipTransition(ctx, serving.Fence(), transition)
		if err == nil {
			break
		}
		if !errors.Is(err, replicatedstate.ErrOwnershipTransition) || ctx.Err() != nil {
			t.Fatalf("retry after drain: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	for member := range cluster.owners {
		for {
			observation, err := cluster.owners[member].ObserveReplica(ctx, key, target)
			if err == nil && observation.State.Binding.OwnershipEpoch == from.OwnershipEpoch+1 {
				break
			}
			if ctx.Err() != nil {
				t.Fatalf("member %d never applied the retried transition: %v", member, err)
			}
			time.Sleep(time.Millisecond)
		}
	}
}
