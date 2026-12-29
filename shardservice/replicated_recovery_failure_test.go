package shardservice

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

func TestRecoveryReadFailure(t *testing.T) {
	owner := &fakeReplicatedOwner{probeErr: raftmodel.ErrNotLeader}
	server := ReplicatedServer{owner: owner}
	var state ReplicatedMemberState
	state.Fence.Term = 19
	for _, tc := range []struct {
		op   ReplicatedOperation
		err  error
		code ReplicatedRefusalCode
	}{
		{ReplicatedTransactionRead, replicatedstate.ErrTransactionRecoveryRead, ReplicatedRefusalTransactionReadMalformed},
		{ReplicatedRequestLedgerRead, raftservice.ErrRequestLedgerUnauthorized, ReplicatedRefusalUnauthorized},
		{ReplicatedOpenRequestScan, raftservice.ErrRequestLedgerUnauthorized, ReplicatedRefusalUnavailable},
		{ReplicatedOpenRequestScan, raftservice.ErrTransactionRecoveryUnauthorized, ReplicatedRefusalUnauthorized},
		{ReplicatedExecutionPinRead, raftservice.ErrExecutionPinUnauthorized, ReplicatedRefusalUnauthorized},
		{ReplicatedExecutionPinScan, raftservice.ErrTransactionRecoveryUnauthorized, ReplicatedRefusalUnauthorized},
		{ReplicatedExecutionPinScan, replicatedstate.ErrExecutionPinStateCorrupt, ReplicatedRefusalExecutionPinReadMalformed},
		{ReplicatedExecutionPinScan, raftservice.ErrServingFence, ReplicatedRefusalStaleFence},
		{ReplicatedTransactionRead, replicatedstate.ErrReadBufferBound, ReplicatedRefusalReadBufferBound},
		{ReplicatedOpenRequestScan, replicatedstate.ErrReadBehind, ReplicatedRefusalReadBehind},
		{ReplicatedRequestLedgerRead, raftservice.ErrPendingReadsFull, ReplicatedRefusalAdmissionBound},
	} {
		dst := ReplicatedResponse{Value: []byte("discard")}
		req := ReplicatedRequest{Operation: tc.op}
		got := server.recoveryReadFailure(t.Context(), &req, state, fmt.Errorf("read: %w", tc.err), &dst)
		if got != &dst || got.Kind != ReplicatedRefusal || got.Refusal != tc.code || !got.HasState || got.State.Fence.Term != 19 || got.Value != nil {
			t.Fatalf("%v %v got %v", tc.op, tc.err, got.Refusal)
		}
		owner.probeErr = nil
		got = server.recoveryReadFailure(t.Context(), &req, state, raftmodel.ErrReadLeadershipLost, &dst)
		if got.Kind != ReplicatedNotLeader || got.State.Fence.Term != 0 || got.Refusal != 0 {
			t.Fatal("stale refusal after refresh")
		}
		owner.probeErr = raftmodel.ErrNotLeader
	}
}

func BenchmarkRecoveryReadFailure(b *testing.B) {
	server := ReplicatedServer{owner: &fakeReplicatedOwner{}}
	req := ReplicatedRequest{Operation: ReplicatedOpenRequestScan}
	var dst ReplicatedResponse
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if server.recoveryReadFailure(ctx, &req, ReplicatedMemberState{}, raftservice.ErrServingFence, &dst).Refusal != ReplicatedRefusalStaleFence {
			b.Fatal("fence")
		}
	}
}

func TestRecoveryReadInvalidLease(t *testing.T) {
	var lease testPointReadLease
	var dst ReplicatedResponse
	got := finishReplicatedReadInto(&dst, ReplicatedOpenRequestScanResult, ReplicatedFence{}, raftservice.ServingState{}, 0, []byte("discard"), &lease, false)
	if got != &dst || !lease.released.Load() || got.Value != nil || got.readLease != nil || got.Refusal != ReplicatedRefusalUnavailable {
		t.Fatal("invalid recovery response retained a lease or payload")
	}
}
