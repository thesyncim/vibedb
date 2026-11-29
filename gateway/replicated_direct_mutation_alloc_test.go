package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/shardservice"
)

func TestReplicatedDirectMutationPreparedEncodeZeroAlloc(t *testing.T) {
	request := directMutationAllocationFixture(t)
	encoded, _, err := appendReplicatedDirectMutationCommand(nil, request)
	if err != nil {
		t.Fatal(err)
	}
	workspace := make([]byte, 0, len(encoded))
	var encodeWorkspace directMutationEncodeWorkspace
	prepared, preparedControl, err := appendReplicatedDirectMutationCommandPrepared(
		workspace[:0], &encodeWorkspace, request,
	)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(prepared, encoded) {
		t.Fatal("prepared direct mutation bytes differ from canonical encode")
	}
	if preparedControl.ExpectedRevision != request.Key.IssuerSequence {
		t.Fatalf("prepared revision=%d", preparedControl.ExpectedRevision)
	}
	controlBytes, sizeErr := distributedtxn.ReplicatedCommandSize(preparedControl)
	if sizeErr != nil {
		t.Fatal(sizeErr)
	}
	sequence, sequenceErr := replication.TransactionClientSequence(
		encodeWorkspace.control[:controlBytes],
	)
	if sequenceErr != nil || sequence != request.Key.IssuerSequence {
		t.Fatalf("prepared sequence=%d err=%v", sequence, sequenceErr)
	}
	allocations := testing.AllocsPerRun(1000, func() {
		var encodeErr error
		workspace, _, encodeErr = appendReplicatedDirectMutationCommandPrepared(
			workspace[:0], &encodeWorkspace, request,
		)
		if encodeErr != nil {
			panic(encodeErr)
		}
	})
	if allocations != 0 {
		t.Fatalf("prepared direct mutation encode allocations=%f", allocations)
	}
}

func BenchmarkReplicatedDirectMutationPreparedEncode(b *testing.B) {
	request := directMutationAllocationFixture(b)
	encoded, _, err := appendReplicatedDirectMutationCommand(nil, request)
	if err != nil {
		b.Fatal(err)
	}
	workspace := make([]byte, 0, len(encoded))
	var encodeWorkspace directMutationEncodeWorkspace
	_, _, err = appendReplicatedDirectMutationCommandPrepared(
		workspace[:0], &encodeWorkspace, request,
	)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(encoded)))
	b.ResetTimer()
	for range b.N {
		workspace, _, err = appendReplicatedDirectMutationCommandPrepared(
			workspace[:0], &encodeWorkspace, request,
		)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkReplicatedDirectMutationEncode(b *testing.B) {
	request := directMutationAllocationFixture(b)
	encoded, _, err := appendReplicatedDirectMutationCommand(nil, request)
	if err != nil {
		b.Fatal(err)
	}
	workspace := make([]byte, 0, len(encoded))
	b.ReportAllocs()
	b.SetBytes(int64(len(encoded)))
	b.ResetTimer()
	for range b.N {
		workspace, _, err = appendReplicatedDirectMutationCommand(workspace[:0], request)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func directMutationAllocationFixture(tb testing.TB) ReplicatedDirectMutation {
	tb.Helper()
	route, _, _ := testReplicatedRouteCommand(tb)
	tenant := []byte("tenant")
	return ReplicatedDirectMutation{
		Key: requestledger.RequestKey{
			Scope: requestledger.ScopeAuthenticated, TenantDigest: requestledger.Digest(sha256.Sum256(tenant)),
			Principal: requestledger.PrincipalID{0x21}, Request: requestledger.RequestID{0x31},
			IssuerEpoch: 7, IssuerSequence: 1, IssuerLane: requestledger.IssuerLane{0x32},
		},
		RequestDigest: replication.Digest{0x41}, Tenant: tenant,
		Target: ReplicatedTransactionTarget{
			Route: route, BucketBits: 8,
			IntentScopes: []distributedtxn.IntentScope{{Start: 0, End: 256}},
			Batches: []replication.RelationMutationBatch{{
				Relation: 1, Mutations: []replication.Mutation{{
					Kind: replication.MutationPutAbsentOrEqual,
					Key:  []byte("direct-key"), Value: []byte(`{"id":1,"state":"paid"}`),
				}},
			}},
		},
	}
}

type directMutateIntoMockClient struct {
	state      shardservice.ReplicatedMemberState
	applied    atomic.Uint64
	completion []byte
	digest     [sha256.Size]byte
}

func (m *directMutateIntoMockClient) DoReplicated(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	dst := new(shardservice.ReplicatedResponse)
	if err := m.DoReplicatedInto(ctx, endpoint, request, dst, nil); err != nil {
		return nil, err
	}
	return dst, nil
}

func (m *directMutateIntoMockClient) DoReplicatedInto(
	_ context.Context,
	_ ReplicatedEndpoint,
	_ *shardservice.ReplicatedRequest,
	dst *shardservice.ReplicatedResponse,
	payloadBuf *[]byte,
) error {
	applied := m.applied.Add(1)
	state := m.state
	state.Commit = applied
	state.Applied = applied
	var completion []byte
	if payloadBuf != nil {
		*payloadBuf = append((*payloadBuf)[:0], m.completion...)
		completion = *payloadBuf
	} else {
		completion = append([]byte(nil), m.completion...)
	}
	*dst = shardservice.ReplicatedResponse{
		Kind:          shardservice.ReplicatedCompletion,
		HasState:      true,
		State:         state,
		RequestDigest: m.digest,
		Outcome: raftserve.Outcome{
			Code:                      raftserve.OutcomeCompletion,
			AppliedIndex:              applied,
			CompletionAppliedSequence: state.Applied - 1,
			CompletionBytes:           len(completion),
		},
		Completion: completion,
	}
	// Keep CompletionAppliedSequence matching the prebuilt completion envelope's AppliedSequence.
	dst.Outcome.CompletionAppliedSequence = 1
	return nil
}

func newDirectMutateIntoFixture(tb testing.TB) (*ReplicatedExecutor, ReplicatedDirectMutation) {
	tb.Helper()
	route, _, states := testReplicatedRouteCommand(tb)
	request := directMutationAllocationFixture(tb)
	request.Target.Route = route
	endpoint := route.Replicas[1]
	state := states[endpoint.Address]

	encoded, control, err := appendReplicatedDirectMutationCommand(nil, request)
	if err != nil {
		tb.Fatal(err)
	}
	view, err := replication.OpenCommand(encoded)
	if err != nil {
		tb.Fatal(err)
	}
	payload := transactionOrchestratorResult(
		control.Role, control.Operation, request.Key.IssuerSequence, 1,
	)
	payload[2] |= 1
	binary.LittleEndian.PutUint64(payload[16:24], 1)
	completion := appendTransactionOrchestratorCompletion(
		view, replicatedstate.ResultApplied, payload[:], 1,
	)
	client := &directMutateIntoMockClient{
		state:      state,
		completion: completion,
		digest:     replicatedRequestDigest(encoded),
	}
	client.applied.Store(state.Applied)
	executor, err := NewReplicatedExecutor(client, 3, time.Minute)
	if err != nil {
		tb.Fatal(err)
	}
	executor.leaderHints.publish(route, endpoint, state)
	return executor, request
}

func TestDirectMutateIntoZeroAlloc(t *testing.T) {
	executor, request := newDirectMutateIntoFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	// Warm pools.
	if _, err := executor.DirectMutate(ctx, request); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(500, func() {
		if _, err := executor.DirectMutate(ctx, request); err != nil {
			panic(err)
		}
	})
	if !raceDetectorEnabled && allocs != 0 {
		t.Fatalf("DirectMutate via DoReplicatedInto allocs = %v, want 0", allocs)
	}
}

func BenchmarkDirectMutateInto(b *testing.B) {
	executor, request := newDirectMutateIntoFixture(b)
	ctx, cancel := context.WithTimeout(b.Context(), 30*time.Second)
	defer cancel()
	if _, err := executor.DirectMutate(ctx, request); err != nil {
		b.Fatal(err)
	}
	b.Run("C1", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, err := executor.DirectMutate(ctx, request); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("C8", func(b *testing.B) {
		b.ReportAllocs()
		b.SetParallelism(8)
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := executor.DirectMutate(ctx, request); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
}
