package shardservice

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replication"
)

func TestReplicatedWireRowLockRoundTrip(t *testing.T) {
	state := testReplicatedServingState()
	wireState := replicatedWireState(state)

	ownerA := RowLockOwnerID{1, 2, 3, 4}
	payload, err := AppendReplicatedRowLockRequest(nil, ReplicatedRowLockRequest{
		Action:        RowLockActionAcquire,
		OwnerID:       ownerA,
		OwnerTS:       123456,
		Strength:      RowLockStrengthUpdate,
		WaitMode:      RowLockWaitSkipLocked,
		HasPriorLocks: true,
		LeaseTTLMs:    30_000,
		WaitTimeoutMs: 500,
		Keys: []ReplicatedRowLockKey{
			{Relation: 1, Key: []byte("k1")},
			{Relation: 2, Key: []byte("k2")},
		},
	})
	if err != nil {
		t.Fatalf("AppendReplicatedRowLockRequest: %v", err)
	}
	req := &ReplicatedRequest{
		Operation: ReplicatedRowLock,
		Fence:     wireState.Fence,
		RowLock:   payload,
	}

	// Sequential wire round-trip
	var buf bytes.Buffer
	if err := EncodeReplicatedRequest(&buf, req); err != nil {
		t.Fatalf("EncodeReplicatedRequest: %v", err)
	}
	decoded, err := DecodeReplicatedRequest(&buf)
	if err != nil {
		t.Fatalf("DecodeReplicatedRequest: %v", err)
	}
	if decoded.Operation != ReplicatedRowLock || !bytes.Equal(decoded.RowLock, req.RowLock) {
		t.Fatalf("decoded sequential req = %+v", decoded)
	}

	// Borrowed wire round-trip
	buf.Reset()
	if err := EncodeReplicatedRequestBorrowed(&buf, req); err != nil {
		t.Fatalf("EncodeReplicatedRequestBorrowed: %v", err)
	}
	decodedBorrowed, err := DecodeReplicatedRequest(&buf)
	if err != nil {
		t.Fatalf("DecodeReplicatedRequest (borrowed): %v", err)
	}
	if decodedBorrowed.Operation != ReplicatedRowLock || !bytes.Equal(decodedBorrowed.RowLock, req.RowLock) {
		t.Fatalf("decoded borrowed req = %+v", decodedBorrowed)
	}

	// Mux full request + route registration + compact request round-trip
	buf.Reset()
	var enc FrameEncoder
	routes := newServerRouteTable(16)
	if !canUseReplicatedRouteHandle(req) {
		t.Fatal("expected ReplicatedRowLock to support mux route handles")
	}
	if err := enc.EncodeReplicatedMuxRequest(&buf, 7, 42, req); err != nil {
		t.Fatalf("mux EncodeReplicatedMuxRequest: %v", err)
	}
	muxFull, _, _, _, err := decodeReplicatedMuxRequestInto(&buf, nil, routes, nil, false)
	if err != nil {
		t.Fatalf("decodeReplicatedMuxRequestInto full: %v", err)
	}
	if muxFull.streamID != 7 || muxFull.registerHandle != 42 ||
		muxFull.request.Operation != ReplicatedRowLock || !bytes.Equal(muxFull.request.RowLock, req.RowLock) {
		t.Fatalf("mux full decoded = %+v", muxFull)
	}
	if !routes.register(muxFull.registerHandle, routeKeyFromRequest(muxFull.request)) {
		t.Fatal("failed to register mux route handle")
	}

	buf.Reset()
	if err := enc.EncodeReplicatedMuxCompactRequest(&buf, 9, 42, req); err != nil {
		t.Fatalf("mux EncodeReplicatedMuxCompactRequest: %v", err)
	}
	muxCompact, _, _, _, err := decodeReplicatedMuxRequestInto(&buf, nil, routes, nil, false)
	if err != nil {
		t.Fatalf("decodeReplicatedMuxRequestInto compact: %v", err)
	}
	if muxCompact.streamID != 9 || muxCompact.routeHandle != 42 ||
		muxCompact.request.Operation != ReplicatedRowLock || !bytes.Equal(muxCompact.request.RowLock, req.RowLock) {
		t.Fatalf("mux compact decoded = %+v", muxCompact)
	}

	// Direct muxSliceWriter fast path (compact)
	sw := &muxSliceWriter{buf: make([]byte, 0, 512), limit: 4096}
	if err := enc.EncodeReplicatedMuxCompactRequest(sw, 11, 42, req); err != nil {
		t.Fatalf("muxSliceWriter compact: %v", err)
	}
	muxDirect, _, _, _, err := decodeReplicatedMuxRequestInto(bytes.NewReader(sw.buf), nil, routes, nil, false)
	if err != nil || muxDirect.streamID != 11 || !bytes.Equal(muxDirect.request.RowLock, req.RowLock) {
		t.Fatalf("mux direct compact decoded = %+v err=%v", muxDirect, err)
	}

	// Response round-trip: ReplicatedRowLockResult + RefusalRowLocked + RefusalDeadlock
	resBytes, err := AppendReplicatedRowLockResultValue(nil, ReplicatedRowLockResultValue{
		OwnerActive:    true,
		Term:           wireState.Fence.Term,
		KeyCount:       2,
		AcquiredCount:  2,
		AcquiredBitmap: []byte{0b11},
	})
	if err != nil {
		t.Fatalf("AppendReplicatedRowLockResultValue: %v", err)
	}
	for _, resp := range []*ReplicatedResponse{
		{
			Kind:        ReplicatedRowLockResult,
			HasState:    true,
			State:       wireState,
			ReadApplied: wireState.Applied,
			Value:       resBytes,
		},
		{
			Kind:     ReplicatedRefusal,
			Refusal:  ReplicatedRefusalRowLocked,
			HasState: true,
			State:    wireState,
		},
		{
			Kind:     ReplicatedRefusal,
			Refusal:  ReplicatedRefusalDeadlock,
			HasState: true,
			State:    wireState,
		},
	} {
		buf.Reset()
		if err := EncodeReplicatedResponse(&buf, resp); err != nil {
			t.Fatalf("EncodeReplicatedResponse(%v): %v", resp.Kind, err)
		}
		got, err := DecodeReplicatedResponse(&buf)
		if err != nil {
			t.Fatalf("DecodeReplicatedResponse(%v): %v", resp.Kind, err)
		}
		if got.Kind != resp.Kind || got.Refusal != resp.Refusal || !bytes.Equal(got.Value, resp.Value) {
			t.Fatalf("response mismatch: got=%+v want=%+v", got, resp)
		}
	}
}

func TestReplicatedServerRowLockAndProposalWriteGate(t *testing.T) {
	fence := testReplicatedFence()
	state := testReplicatedServingState()
	state.Status.Commit = 9
	state.Status.Applied = 8
	state.Status.CheckpointApplied = 7
	wireState := replicatedWireState(state)
	owner := &fakeReplicatedOwner{state: state}
	server, err := NewReplicatedServer(owner, 1<<20, time.Second)
	if err != nil {
		t.Fatalf("NewReplicatedServer: %v", err)
	}

	ownerA := RowLockOwnerID{0xAA, 1}
	ownerB := RowLockOwnerID{0xBB, 2}

	doLock := func(req ReplicatedRowLockRequest) *ReplicatedResponse {
		t.Helper()
		payload, err := AppendReplicatedRowLockRequest(nil, req)
		if err != nil {
			t.Fatalf("encode lock req: %v", err)
		}
		return server.executeReplicated(t.Context(), &ReplicatedRequest{
			Operation: ReplicatedRowLock,
			Fence:     wireState.Fence,
			RowLock:   payload,
		})
	}

	// 1. OwnerA acquires FOR UPDATE on (rel=1, key="r1").
	resp := doLock(ReplicatedRowLockRequest{
		Action:     RowLockActionAcquire,
		OwnerID:    ownerA,
		OwnerTS:    100,
		Strength:   RowLockStrengthUpdate,
		WaitMode:   RowLockWaitBlock,
		LeaseTTLMs: 30_000,
		Keys:       []ReplicatedRowLockKey{{Relation: 1, Key: []byte("r1")}},
	})
	if resp.Kind != ReplicatedRowLockResult {
		t.Fatalf("acquire ownerA = %+v, want ReplicatedRowLockResult", resp)
	}
	resVal, err := OpenReplicatedRowLockResultValue(resp.Value)
	if err != nil || resVal.AcquiredCount != 1 || resVal.Term != wireState.Fence.Term {
		t.Fatalf("unexpected lock result: %+v err=%v", resVal, err)
	}

	// 2. OwnerB tries NOWAIT -> ReplicatedRefusalRowLocked (22).
	resp = doLock(ReplicatedRowLockRequest{
		Action:     RowLockActionAcquire,
		OwnerID:    ownerB,
		OwnerTS:    200,
		Strength:   RowLockStrengthUpdate,
		WaitMode:   RowLockWaitNoWait,
		LeaseTTLMs: 30_000,
		Keys:       []ReplicatedRowLockKey{{Relation: 1, Key: []byte("r1")}},
	})
	if resp.Kind != ReplicatedRefusal || resp.Refusal != ReplicatedRefusalRowLocked {
		t.Fatalf("nowait ownerB = %+v, want ReplicatedRefusalRowLocked", resp)
	}

	// 3. OwnerB with prior locks (younger TS=200 vs 100) -> Wait-Die ReplicatedRefusalDeadlock (23).
	resp = doLock(ReplicatedRowLockRequest{
		Action:        RowLockActionAcquire,
		OwnerID:       ownerB,
		OwnerTS:       200,
		Strength:      RowLockStrengthUpdate,
		WaitMode:      RowLockWaitBlock,
		HasPriorLocks: true,
		LeaseTTLMs:    30_000,
		WaitTimeoutMs: 500,
		Keys:          []ReplicatedRowLockKey{{Relation: 1, Key: []byte("r1")}},
	})
	if resp.Kind != ReplicatedRefusal || resp.Refusal != ReplicatedRefusalDeadlock {
		t.Fatalf("wait-die ownerB = %+v, want ReplicatedRefusalDeadlock", resp)
	}

	// 4. Verify & Renew succeed for ownerA.
	resp = doLock(ReplicatedRowLockRequest{
		Action:  RowLockActionVerify,
		OwnerID: ownerA,
		Keys:    []ReplicatedRowLockKey{{Relation: 1, Key: []byte("r1")}},
	})
	if resp.Kind != ReplicatedRowLockResult {
		t.Fatalf("verify ownerA = %+v", resp)
	}
	vVal, err := OpenReplicatedRowLockResultValue(resp.Value)
	if err != nil || vVal.AcquiredCount != 1 {
		t.Fatalf("verify result = %+v err=%v", vVal, err)
	}
	resp = doLock(ReplicatedRowLockRequest{
		Action:     RowLockActionRenew,
		OwnerID:    ownerA,
		LeaseTTLMs: 30_000,
	})
	if resp.Kind != ReplicatedRowLockResult {
		t.Fatalf("renew ownerA = %+v", resp)
	}

	// 5. Proposal Write Gate blocks a conflicting autocommit CommandMutationBatch while ownerA holds lock.
	mutCmd, err := replication.AppendCommand(nil, replication.Command{
		Kind:                   replication.CommandMutationBatch,
		ClusterID:              state.Identity.Group.ClusterID,
		ClusterIncarnation:     state.Identity.Group.ClusterIncarnation,
		TopologyRecoveryEpoch:  state.Identity.Group.TopologyRecoveryEpoch,
		ShardIncarnation:       state.Identity.Group.ShardIncarnation,
		GroupID:                state.Identity.Group.GroupID,
		AllocationGeneration:   state.Identity.AllocationGeneration,
		ReplicaSetVersion:      state.Command.ReplicaSetVersion,
		ActivePolicyGeneration: state.Command.ActivePolicyGeneration,
		ProtectionEpoch:        state.Command.ProtectionEpoch,
		OwnershipEpoch:         state.Command.OwnershipEpoch,
		SchemaGeneration:       state.Command.SchemaGeneration,
		RoutingVersion:         state.Command.RoutingVersion,
		RouteGeneration:        state.Command.RouteGeneration,
		Distribution:           "data",
		Shard:                  "s1",
		Tenant:                 []byte("t"),
		ClientID:               replication.ID128{9, 9},
		ClientEpoch:            1,
		ClientSequence:         1,
		Fingerprint:            replication.Digest{1},
		Batches: []replication.RelationMutationBatch{{
			Relation: 1,
			Mutations: []replication.Mutation{{
				Kind:  replication.MutationPut,
				Key:   []byte("r1"),
				Value: []byte("updated"),
			}},
		}},
	})
	if err != nil {
		t.Fatalf("AppendCommand mutation: %v", err)
	}
	shortCtx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	propResp := server.executeReplicated(shortCtx, &ReplicatedRequest{
		Operation: ReplicatedPropose,
		Fence:     wireState.Fence,
		Command:   mutCmd,
	})
	if propResp.Kind != ReplicatedRefusal || propResp.Refusal != ReplicatedRefusalRowLocked {
		t.Fatalf("gated autocommit proposal = %+v, want ReplicatedRefusalRowLocked", propResp)
	}

	// 6. OwnerA's own ReplicatedApplySingleTarget passes the gate AND auto-releases ownerA's lock!
	txBatches := []replication.RelationMutationBatch{{
		Relation: 1,
		Mutations: []replication.Mutation{{
			Kind:  replication.MutationPut,
			Key:   []byte("r1"),
			Value: []byte("ownerA-write"),
		}},
	}}
	mutDigest, err := replication.TransactionMutationDigest(txBatches)
	if err != nil {
		t.Fatalf("TransactionMutationDigest: %v", err)
	}
	ctrlBytes, err := distributedtxn.AppendReplicatedCommand(nil, distributedtxn.ReplicatedCommand{
		Role:               distributedtxn.ReplicatedRoleTarget,
		Operation:          distributedtxn.ReplicatedApplySingleTarget,
		ID:                 distributedtxn.ID(ownerA),
		ExpectedRevision:   1,
		PayloadKind:        distributedtxn.ReplicatedPayloadTargetStage,
		ControllerEpoch:    1,
		ExecutionPinDigest: distributedtxn.Digest{1},
		Target: distributedtxn.TransactionTargetStage{
			CoordinatorGroup:            distributedtxn.ID(state.Identity.Group.GroupID),
			CoordinatorShardIncarnation: distributedtxn.ID(state.Identity.Group.ShardIncarnation),
			CoordinatorAllocation:       state.Identity.AllocationGeneration,
			BucketBits:                  8,
			IntentScopes:                []distributedtxn.IntentScope{{Start: 0, End: 1}},
			MutationDigest:              mutDigest,
		},
	})
	if err != nil {
		t.Fatalf("AppendReplicatedCommand: %v", err)
	}
	txSeq, err := replication.TransactionClientSequence(ctrlBytes)
	if err != nil {
		t.Fatalf("TransactionClientSequence: %v", err)
	}
	txCmd, err := replication.AppendCommand(nil, replication.Command{
		Kind:                   replication.CommandTransaction,
		ClusterID:              state.Identity.Group.ClusterID,
		ClusterIncarnation:     state.Identity.Group.ClusterIncarnation,
		TopologyRecoveryEpoch:  state.Identity.Group.TopologyRecoveryEpoch,
		ShardIncarnation:       state.Identity.Group.ShardIncarnation,
		GroupID:                state.Identity.Group.GroupID,
		AllocationGeneration:   state.Identity.AllocationGeneration,
		ReplicaSetVersion:      state.Command.ReplicaSetVersion,
		ActivePolicyGeneration: state.Command.ActivePolicyGeneration,
		ProtectionEpoch:        state.Command.ProtectionEpoch,
		OwnershipEpoch:         state.Command.OwnershipEpoch,
		SchemaGeneration:       state.Command.SchemaGeneration,
		RoutingVersion:         state.Command.RoutingVersion,
		RouteGeneration:        state.Command.RouteGeneration,
		Distribution:           "data",
		Shard:                  "s1",
		Tenant:                 []byte("t"),
		ClientID:               replication.ID128(ownerA),
		ClientEpoch:            2,
		ClientSequence:         txSeq,
		Fingerprint:            replication.Digest{2},
		Transaction:            ctrlBytes,
		Batches:                txBatches,
	})
	if err != nil {
		t.Fatalf("AppendCommand tx: %v", err)
	}
	completionBytes := testReplicatedCompletion(t, fence, 8)
	owner.result = raftservice.Result{
		State: state,
		Outcome: raftserve.Outcome{
			Code:                      raftserve.OutcomeCompletion,
			AppliedIndex:              8,
			CompletionAppliedSequence: 8,
			CompletionBytes:           len(completionBytes),
		},
		Completion: completionBytes,
	}
	txResp := server.executeReplicated(t.Context(), &ReplicatedRequest{
		Operation: ReplicatedPropose,
		Fence:     wireState.Fence,
		Command:   txCmd,
	})
	if txResp.Kind != ReplicatedCompletion {
		t.Fatalf("ownerA apply single target = %+v, want ReplicatedCompletion", txResp)
	}
	if server.RowLocks().ActiveCount() != 0 {
		t.Fatalf("expected ownerA lock auto-released after ApplySingleTarget, got ActiveCount=%d", server.RowLocks().ActiveCount())
	}
}
