package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/splitcapture"
	"github.com/thesyncim/vibedb/shardservice"
)

type nativeSessionClient struct {
	state               shardservice.ReplicatedMemberState
	stateAfterUnknown   shardservice.ReplicatedMemberState
	unknownMutationOnce bool
	mutationUnknownSeen bool
	unknownKind         replication.CommandKind
	unknownKindSeen     bool
	preAdmissionRetry   bool
	unknownCommand      []byte
	retriedCommand      []byte
	applied             uint64
	probes              int
	lastMutationCount   int
	proposalMembers     []uint64
}

func TestNativeSessionUsesNewerSharedLeaderWithoutProbing(t *testing.T) {
	route, _, states := testReplicatedRouteCommand(t)
	client := &nativeSessionClient{state: states["m2"]}
	executor, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	session, err := NewNativeSession(NativeSessionOptions{
		Executor: executor, Route: route, Distribution: "orders", Shard: "0000-ffff",
		Tenant: []byte("tenant"), ClientID: replication.ID128{9}, RetryHome: replication.RetryHome{7},
		ProposalCapability: serviceauthz.CapabilityDataWrite, Resolver: BaseRelationResolver{Relation: 1},
		MaxRelationBatches: 4, MaxMutations: 8, InitialCommandBytes: 512, MaxCommandBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = session.Open(t.Context(), 1000); err != nil {
		t.Fatal(err)
	}
	probes := client.probes
	// Another operation has already authenticated the replacement. A dormant
	// session must not spend its next proposal attempt on its former leader.
	replacement := states["m3"]
	replacement.LeaderID = replacement.Fence.MemberID
	replacement.Fence.Term++
	client.state = replacement
	executor.leaderHints.publish(route, route.Replicas[2], replacement)
	if _, err = session.Put(t.Context(), []byte{1}, []byte(`{"id":1}`)); err != nil {
		t.Fatal(err)
	}
	if client.probes != probes || len(client.proposalMembers) != 1 || client.proposalMembers[0] != 3 {
		t.Fatalf("stale session leader won over shared observation: probes=%d (was %d), members=%v", client.probes, probes, client.proposalMembers)
	}
	// Cache eviction followed by a delayed older observation must not move the
	// now-current session backwards. Its private hint still avoids a probe.
	executor.leaderHints.invalidate(route, route.Replicas[2], client.state)
	executor.leaderHints.publish(route, route.Replicas[1], states["m2"])
	if _, err = session.Put(t.Context(), []byte{2}, []byte(`{"id":2}`)); err != nil {
		t.Fatal(err)
	}
	if client.probes != probes || len(client.proposalMembers) != 2 || client.proposalMembers[1] != 3 {
		t.Fatalf("older shared observation replaced the session leader: probes=%d, members=%v", client.probes, client.proposalMembers)
	}
}

func TestExactRelationResolverRejectsUnboundRelationAndEmitsDenseIDs(t *testing.T) {
	resolver := ExactRelationResolver{Base: 1, Relations: []replication.RelationID{3}}
	builder := newRelationBundleBuilder(2, 2)
	if err := resolver.ResolveNative(&builder, NativeMutation{
		Relation: 1, Kind: replication.MutationDeleteDigestEqual, Key: []byte("base"),
		ExpectedValueLength: 4, ExpectedValueDigest: replication.Digest{1},
	}); err != nil {
		t.Fatal(err)
	}
	if err := resolver.ResolveNative(&builder, NativeMutation{
		Relation: 3, Kind: replication.MutationDeleteDigestEqual, Key: []byte("index"),
		ExpectedValueLength: 5, ExpectedValueDigest: replication.Digest{2},
	}); err != nil {
		t.Fatal(err)
	}
	if len(builder.batches) != 2 || builder.batches[0].Relation != 1 || builder.batches[1].Relation != 3 {
		t.Fatalf("relation batches = %+v", builder.batches)
	}
	builder.reset()
	if err := resolver.ResolveNative(&builder, NativeMutation{
		Relation: 2, Kind: replication.MutationDelete, Key: []byte("foreign"),
	}); !errors.Is(err, ErrNativeBundleBound) {
		t.Fatalf("unbound relation error = %v", err)
	}
}

func (client *nativeSessionClient) DoReplicated(
	_ context.Context,
	endpoint ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	if request.Operation == shardservice.ReplicatedProbe {
		client.probes++
		return &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedHandshake, HasState: true, State: client.state,
		}, nil
	}
	command, err := replication.OpenCommand(request.Command)
	if err != nil {
		return nil, err
	}
	if len(client.unknownCommand) != 0 && bytes.Equal(client.unknownCommand, request.Command) {
		client.retriedCommand = append(client.retriedCommand[:0], request.Command...)
	}
	if command.Kind() == client.unknownKind && client.unknownKind != 0 &&
		!client.unknownKindSeen {
		client.unknownKindSeen = true
		client.unknownCommand = append(client.unknownCommand[:0], request.Command...)
		return nil, errors.New("connection disappeared after exact lifecycle frame")
	}
	if command.Kind() == client.unknownKind && client.unknownKindSeen {
		client.retriedCommand = append(client.retriedCommand[:0], request.Command...)
	}
	isMutation := command.Kind() == replication.CommandMutationBatch ||
		command.Kind() == replication.CommandRetainedPrune
	if isMutation {
		client.lastMutationCount = command.MutationCount()
		client.proposalMembers = append(client.proposalMembers, endpoint.Member)
	}
	if isMutation && client.unknownMutationOnce &&
		!client.mutationUnknownSeen {
		client.mutationUnknownSeen = true
		client.unknownCommand = append([]byte(nil), request.Command...)
		if client.stateAfterUnknown != (shardservice.ReplicatedMemberState{}) {
			client.state = client.stateAfterUnknown
		}
		return nil, errors.New("connection disappeared after exact frame")
	}
	if isMutation && client.mutationUnknownSeen &&
		len(client.retriedCommand) == 0 {
		client.retriedCommand = append([]byte(nil), request.Command...)
	}
	if isMutation && client.mutationUnknownSeen &&
		client.preAdmissionRetry {
		return &shardservice.ReplicatedResponse{
			Kind:     shardservice.ReplicatedRefusal,
			Refusal:  shardservice.ReplicatedRefusalAdmissionBound,
			HasState: true, State: client.state,
		}, nil
	}
	if command.Kind() == replication.CommandSessionRelease {
		client.applied++
		appliedIndex := uint64(99) + client.applied
		client.state.Commit = appliedIndex
		client.state.Applied = appliedIndex
		return &shardservice.ReplicatedResponse{
			Kind:     shardservice.ReplicatedRefusal,
			Refusal:  shardservice.ReplicatedRefusalDeterministic,
			HasState: true, State: client.state,
			RequestDigest: replicatedRequestDigest(request.Command),
			Outcome: raftserve.Outcome{
				Code: raftserve.OutcomeSessionReleased, AppliedIndex: appliedIndex,
			},
		}, nil
	}
	client.applied++
	resultCode := uint32(replicatedstate.ResultApplied)
	clientEpoch := command.ClientEpoch
	appliedSequence := uint64(99) + client.applied
	switch command.Kind() {
	case replication.CommandSessionOpen:
		resultCode = replicatedstate.ResultSessionOpened
		clientEpoch = appliedSequence
	case replication.CommandSessionRetire:
		resultCode = replicatedstate.ResultSessionRetired
	case replication.CommandSessionRenew:
		resultCode = replicatedstate.ResultSessionRenewed
	case replication.CommandSessionRevoke:
		resultCode = replicatedstate.ResultSessionRevoked
	}
	completion, err := appendNativeSessionCompletion(
		nil, command, clientEpoch, appliedSequence, resultCode,
	)
	if err != nil {
		return nil, err
	}
	appliedIndex := appliedSequence
	if client.state.Commit < appliedIndex {
		client.state.Commit = appliedIndex
	}
	client.state.Applied = appliedIndex
	return &shardservice.ReplicatedResponse{
		Kind: shardservice.ReplicatedCompletion, HasState: true, State: client.state,
		RequestDigest: replicatedRequestDigest(request.Command),
		Outcome: raftserve.Outcome{
			Code: raftserve.OutcomeCompletion, AppliedIndex: appliedIndex,
			CompletionAppliedSequence: appliedSequence, CompletionBytes: len(completion),
		},
		Completion: completion,
	}, nil
}

func TestNativeSessionPutDeleteExactUnknownRetryAndLifecycle(t *testing.T) {
	route, _, states := testReplicatedRouteCommand(t)
	replacement := states["m3"]
	replacement.LeaderID = replacement.Fence.MemberID
	replacement.Fence.Term++
	client := &nativeSessionClient{
		state: states["m2"], stateAfterUnknown: replacement, unknownMutationOnce: true,
	}
	executor, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	session, err := NewNativeSession(NativeSessionOptions{
		Executor: executor, Route: route, Distribution: "orders", Shard: "0000-ffff",
		Tenant: []byte("tenant"), ClientID: replication.ID128{9},
		ProposalCapability: serviceauthz.CapabilityDataWrite,
		RetryHome:          replication.RetryHome{7},
		Resolver:           BaseRelationResolver{Relation: 1},
		MaxRelationBatches: 4, MaxMutations: 8,
		InitialCommandBytes: 512, MaxCommandBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := session.Open(context.Background(), 1000); err != nil {
		t.Fatal(err)
	}
	initialProbes := client.probes
	if initialProbes == 0 {
		t.Fatal("session Open did not perform the initial live serving handshake")
	}
	status := session.Status()
	if !status.Active || status.Epoch != 100 || status.NextSequence != 2 ||
		status.AckThrough != 1 || status.LeaseDeadline != 1000 {
		t.Fatalf("opened status = %+v", status)
	}
	if _, err := session.Put(context.Background(), []byte{1}, []byte(`{"bad":}`)); !errors.Is(err, ErrNativeDocument) {
		t.Fatalf("invalid Put = %v", err)
	}
	_, err = session.Put(
		context.Background(), []byte{1}, []byte(`{"id":1,"value":"exact"}`),
	)
	var unknown *raftservice.UnknownOutcomeError
	if !errors.As(err, &unknown) || !session.Status().Pending ||
		!bytes.Equal(session.PendingCommand(), client.unknownCommand) {
		t.Fatalf("unknown Put = %T %v status=%+v", err, err, session.Status())
	}
	exposed := session.PendingCommand()
	exposed[0] ^= 0xff
	if bytes.Equal(exposed, session.PendingCommand()) ||
		!bytes.Equal(session.PendingCommand(), client.unknownCommand) {
		t.Fatal("PendingCommand exposed mutable session-owned retry bytes")
	}
	if _, err := session.Delete(context.Background(), []byte{1}); !errors.Is(err, ErrNativeCommandPending) {
		t.Fatalf("operation while pending = %v", err)
	}
	if client.probes != initialProbes {
		t.Fatalf("normal cached-leader proposal added probes: initial=%d current=%d",
			initialProbes, client.probes)
	}
	putResult, err := session.RetryPending(context.Background())
	if err != nil || putResult.Completion.ResultCode != replicatedstate.ResultApplied ||
		session.Status().Pending || !bytes.Equal(client.unknownCommand, client.retriedCommand) {
		t.Fatalf("retry = result %+v error %v", putResult, err)
	}
	if client.probes <= initialProbes || len(client.proposalMembers) != 2 ||
		client.proposalMembers[0] != states["m2"].Fence.MemberID ||
		client.proposalMembers[1] != states["m3"].Fence.MemberID {
		t.Fatalf("unknown retry probes=%d initial=%d proposal members=%v",
			client.probes, initialProbes, client.proposalMembers)
	}
	retryProbes := client.probes
	if _, err := session.Delete(context.Background(), []byte{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := session.Retire(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !session.Status().Retired {
		t.Fatalf("retired status = %+v", session.Status())
	}
	released, err := session.Release(context.Background())
	if err != nil || !released.Released || !session.Status().Released {
		t.Fatalf("release = %+v, %v; status %+v", released, err, session.Status())
	}
	if client.probes != retryProbes {
		t.Fatalf("steady native session added probes: after-retry=%d final=%d", retryProbes, client.probes)
	}
}

func TestNativeSessionSplitCaptureActivationRetainsExactUnknownCommand(t *testing.T) {
	route, _, states := testReplicatedRouteCommand(t)
	client := &nativeSessionClient{
		state: states["m2"], unknownKind: replication.CommandSplitCaptureActivate,
	}
	executor, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	session, err := NewNativeSession(NativeSessionOptions{
		Executor: executor, Route: route, Distribution: "orders", Shard: "0000-ffff",
		Tenant: []byte("split:test"), ClientID: replication.ID128{19},
		ProposalCapability: serviceauthz.CapabilityTopology,
		RetryHome:          replication.RetryHome{7},
		Resolver:           BaseRelationResolver{Relation: 1},
		MaxRelationBatches: 1, MaxMutations: 1,
		InitialCommandBytes: 512, MaxCommandBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = session.Open(t.Context(), time.Now().Add(time.Minute).UnixNano()); err != nil {
		t.Fatal(err)
	}
	body, err := splitcapture.AppendCommand(nil, splitcapture.Command{
		Operation: [32]byte{1}, PlanDigest: [32]byte{2},
		PartitionerDigest: [32]byte{3}, RelationManifestDigest: [32]byte{4},
		LineageDigest: [32]byte{5}, BindingDigest: [32]byte{6},
		PriorEntryDigest: [32]byte{7}, PriorDataChainDigest: [32]byte{8},
		PriorApplied: 9, PriorTerm: 10, SourceGeneration: 11, SchemaGeneration: 12,
		Spec: []byte("portable"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = session.SplitCaptureActivate(t.Context(), body); !errors.Is(err, raftservice.ErrOutcomeUnknown) ||
		!session.Status().Pending {
		t.Fatalf("activation unknown=%v status=%+v", err, session.Status())
	}
	pending := session.PendingCommand()
	view, err := replication.OpenCommand(pending)
	if err != nil || view.Kind() != replication.CommandSplitCaptureActivate ||
		!bytes.Equal(view.SplitCaptureActivationBytes(), body) ||
		nativeCommandViewFingerprint(view) != view.Fingerprint {
		t.Fatalf("pending activation view=%+v err=%v", view, err)
	}
	result, err := session.RetryPending(t.Context())
	if err != nil || result.Completion.ResultCode != replicatedstate.ResultApplied ||
		!bytes.Equal(client.unknownCommand, client.retriedCommand) {
		t.Fatalf("retry result=%+v err=%v exact=%v", result, err,
			bytes.Equal(client.unknownCommand, client.retriedCommand))
	}
}

func TestNativeSessionSplitCaptureRetireRetainsExactUnknownCommand(t *testing.T) {
	route, _, states := testReplicatedRouteCommand(t)
	client := &nativeSessionClient{
		state: states["m2"], unknownKind: replication.CommandSplitCaptureRetire,
	}
	executor, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	session, err := NewNativeSession(NativeSessionOptions{
		Executor: executor, Route: route, Distribution: "orders", Shard: "0000-ffff",
		Tenant: []byte("split:test"), ClientID: replication.ID128{20},
		ProposalCapability: serviceauthz.CapabilityTopology,
		RetryHome:          replication.RetryHome{7},
		Resolver:           BaseRelationResolver{Relation: 1},
		MaxRelationBatches: 1, MaxMutations: 1,
		InitialCommandBytes: 512, MaxCommandBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = session.Open(t.Context(), time.Now().Add(time.Minute).UnixNano()); err != nil {
		t.Fatal(err)
	}
	body, err := splitcapture.AppendRetire(nil, splitcapture.Retire{
		Operation: [32]byte{1}, PlanDigest: [32]byte{2}, PartitionerDigest: [32]byte{3},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = session.SplitCaptureRetire(t.Context(), body); !errors.Is(err, raftservice.ErrOutcomeUnknown) ||
		!session.Status().Pending {
		t.Fatalf("retire unknown=%v status=%+v", err, session.Status())
	}
	view, err := replication.OpenCommand(session.PendingCommand())
	if err != nil || view.Kind() != replication.CommandSplitCaptureRetire ||
		!bytes.Equal(view.SplitCaptureRetireBytes(), body) || len(view.SplitCaptureActivationBytes()) != 0 ||
		nativeCommandViewFingerprint(view) != view.Fingerprint {
		t.Fatalf("pending retire view=%+v err=%v", view, err)
	}
	result, err := session.RetryPending(t.Context())
	if err != nil || result.Completion.ResultCode != replicatedstate.ResultApplied ||
		!bytes.Equal(client.unknownCommand, client.retriedCommand) {
		t.Fatalf("retry result=%+v err=%v exact=%v", result, err,
			bytes.Equal(client.unknownCommand, client.retriedCommand))
	}
}

func TestNativeSessionRetryPreservesUnknownAcrossCalls(t *testing.T) {
	route, _, states := testReplicatedRouteCommand(t)
	client := &nativeSessionClient{
		state: states["m2"], unknownMutationOnce: true, preAdmissionRetry: true,
	}
	executor, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	session, err := NewNativeSession(NativeSessionOptions{
		Executor: executor, Route: route, Distribution: "orders", Shard: "0000-ffff",
		Tenant: []byte("tenant"), ClientID: replication.ID128{0x31},
		ProposalCapability: serviceauthz.CapabilityDataWrite,
		Resolver:           BaseRelationResolver{Relation: 1},
		MaxRelationBatches: 4, MaxMutations: 8,
		InitialCommandBytes: 512, MaxCommandBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := session.Open(context.Background(), 1000); err != nil {
		t.Fatal(err)
	}
	_, err = session.Put(context.Background(), []byte{1}, []byte(`{"id":1}`))
	if !errors.Is(err, raftservice.ErrOutcomeUnknown) || !session.Status().Pending {
		t.Fatalf("initial unknown = %T %v status=%+v", err, err, session.Status())
	}
	want := session.PendingCommand()
	_, err = session.RetryPending(context.Background())
	if !errors.Is(err, raftservice.ErrOutcomeUnknown) || !session.Status().Pending ||
		!bytes.Equal(want, session.PendingCommand()) ||
		!bytes.Equal(want, client.retriedCommand) {
		t.Fatalf("retry refusal = %T %v status=%+v", err, err, session.Status())
	}
}

func TestNativeSessionMutateBatchCarriesOneAtomicOrderedCommand(t *testing.T) {
	route, _, states := testReplicatedRouteCommand(t)
	client := &nativeSessionClient{state: states["m2"]}
	executor, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	session, err := NewNativeSession(NativeSessionOptions{
		Executor: executor, Route: route, Distribution: "orders", Shard: "0000-ffff",
		Tenant: []byte("tenant"), ClientID: replication.ID128{0x51},
		ProposalCapability: serviceauthz.CapabilityDataWrite,
		Resolver:           BaseRelationResolver{Relation: 1}, MaxRelationBatches: 1,
		MaxMutations: 2, InitialCommandBytes: 512, MaxCommandBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = session.Open(context.Background(), 1000); err != nil {
		t.Fatal(err)
	}
	result, err := session.MutateBatch(context.Background(), []NativeMutation{
		{Kind: replication.MutationPutAbsentOrEqual, Key: []byte{1}, Value: []byte(`{"id":1}`)},
		{Kind: replication.MutationPutAbsentOrEqual, Key: []byte{2}, Value: []byte(`{"id":2}`)},
	})
	if err != nil || result.Completion.ResultCode != replicatedstate.ResultApplied ||
		client.lastMutationCount != 2 || client.applied != 2 {
		t.Fatalf("batch result=%+v mutations=%d applied=%d err=%v",
			result, client.lastMutationCount, client.applied, err)
	}
	if _, err = session.MutateBatch(context.Background(), []NativeMutation{
		{Kind: replication.MutationPut, Key: []byte{1}, Value: []byte(`{}`)},
		{Kind: replication.MutationPut, Key: []byte{2}, Value: []byte(`{}`)},
		{Kind: replication.MutationPut, Key: []byte{3}, Value: []byte(`{}`)},
	}); !errors.Is(err, ErrNativeBundleBound) {
		t.Fatalf("oversized logical batch = %v", err)
	}
}

type countingNativeResolver struct {
	calls int
}

func (resolver *countingNativeResolver) ResolveNative(
	builder *RelationBundleBuilder,
	mutation NativeMutation,
) error {
	resolver.calls++
	return builder.Add(1, replication.Mutation{
		Kind: mutation.Kind, Key: mutation.Key, Value: mutation.Value,
	})
}

func TestNativeSessionRejectsIdentityAndMutationBoundsBeforeOwnedWork(t *testing.T) {
	route, _, states := testReplicatedRouteCommand(t)
	client := &nativeSessionClient{state: states["m2"]}
	executor, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	base := NativeSessionOptions{
		Executor: executor, Route: route, Distribution: "orders", Shard: "0000-ffff",
		Tenant: []byte("tenant"), ClientID: replication.ID128{9},
		ProposalCapability: serviceauthz.CapabilityDataWrite,
		Resolver:           BaseRelationResolver{Relation: 1}, MaxRelationBatches: 4,
		MaxMutations: 8, InitialCommandBytes: 512, MaxCommandBytes: 1 << 20,
	}
	tests := []struct {
		name   string
		mutate func(*NativeSessionOptions)
	}{
		{"distribution route mismatch", func(options *NativeSessionOptions) {
			options.Distribution = "other"
		}},
		{"shard route mismatch", func(options *NativeSessionOptions) {
			options.Shard = "other"
		}},
		{"distribution bound", func(options *NativeSessionOptions) {
			options.Distribution = string(bytes.Repeat([]byte{'d'}, replication.MaxIdentityBytes+1))
		}},
		{"distribution utf8", func(options *NativeSessionOptions) { options.Distribution = "\xff" }},
		{"distribution nul", func(options *NativeSessionOptions) { options.Distribution = "bad\x00name" }},
		{"shard bound", func(options *NativeSessionOptions) {
			options.Shard = string(bytes.Repeat([]byte{'s'}, replication.MaxIdentityBytes+1))
		}},
		{"tenant bound", func(options *NativeSessionOptions) {
			options.Tenant = bytes.Repeat([]byte{'t'}, replication.MaxIdentityBytes+1)
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			options := base
			test.mutate(&options)
			if _, err := NewNativeSession(options); !errors.Is(err, ErrNativeSession) {
				t.Fatalf("NewNativeSession = %v", err)
			}
		})
	}

	resolver := &countingNativeResolver{}
	base.Resolver = resolver
	session, err := NewNativeSession(base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := session.Open(context.Background(), 1000); err != nil {
		t.Fatal(err)
	}
	if _, err := session.Delete(
		context.Background(), bytes.Repeat([]byte{'k'}, replication.MaxMutationKeyBytes+1),
	); !errors.Is(err, ErrNativeBundleBound) {
		t.Fatalf("oversized Delete key = %v", err)
	}
	if _, err := session.Put(
		context.Background(), []byte("key"),
		bytes.Repeat([]byte{'{'}, base.MaxCommandBytes+1),
	); !errors.Is(err, ErrNativeBundleBound) {
		t.Fatalf("oversized Put document = %v", err)
	}
	if resolver.calls != 0 {
		t.Fatalf("resolver calls after rejected bounds = %d", resolver.calls)
	}
}

func TestNativeGatewayPinsCatalogRF3RouteAndNeverFallsBackToSQL(t *testing.T) {
	config, endpoints, descriptor := testReplicatedCatalogInput(t)
	snapshot, err := NewSnapshotWithReplicatedMetadata(
		config, endpoints, 7, nil, nil, []ReplicatedShardDescriptor{descriptor},
	)
	if err != nil {
		t.Fatal(err)
	}
	state := shardservice.ReplicatedMemberState{
		Fence: shardservice.ReplicatedFence{
			Group: descriptor.Group, AllocationGeneration: uint64(descriptor.AllocationGeneration),
			Command: descriptor.Command, MemberID: descriptor.Replicas[0].Member,
			StoreID:         descriptor.Replicas[0].StoreID,
			NodeIncarnation: descriptor.Replicas[0].NodeIncarnation, Term: 2,
		},
		LeaderID: descriptor.Replicas[0].Member, Commit: 1, Applied: 1,
		CheckpointApplied: 1,
	}
	client := &nativeSessionClient{state: state}
	native, err := NewNativeGateway(NativeGatewayOptions{
		Catalog: NewCatalogHolder(snapshot), Client: client, MaxAttempts: 2,
		AttemptTimeout:     time.Second,
		Resolver:           BaseRelationResolver{Relation: 1},
		MaxRelationBatches: 4, MaxMutations: 8,
		InitialCommandBytes: 512, MaxCommandBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	session, err := native.NewSession(NativeSessionRequest{
		Distribution: descriptor.Distribution, Shard: descriptor.Shard,
		Tenant: []byte("tenant"), ClientID: replication.ID128{0x51},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := session.Open(context.Background(), 1000); err != nil {
		t.Fatal(err)
	}
	if _, err := session.Put(context.Background(), []byte{1}, []byte(`{"id":1}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := native.NewSession(NativeSessionRequest{
		Distribution: descriptor.Distribution, Shard: "not-replicated",
		Tenant: []byte("tenant"), ClientID: replication.ID128{0x52},
	}); !errors.Is(err, ErrReplicatedRoute) {
		t.Fatalf("missing RF3 route = %v", err)
	}
}

func TestRelationBundleBuilderDenseOrderBoundAndWarmAllocations(t *testing.T) {
	builder := newRelationBundleBuilder(3, 3)
	mutation := replication.Mutation{Kind: replication.MutationDelete, Key: []byte{1}}
	if err := builder.Add(1, mutation); err != nil {
		t.Fatal(err)
	}
	if err := builder.Add(2, mutation); err != nil {
		t.Fatal(err)
	}
	if err := builder.Add(1, mutation); !errors.Is(err, ErrNativeBundleBound) {
		t.Fatalf("reordered relation = %v", err)
	}
	builder.reset()
	allocations := testing.AllocsPerRun(1000, func() {
		builder.reset()
		if err := builder.Add(1, mutation); err != nil {
			panic(err)
		}
		if err := builder.Add(2, mutation); err != nil {
			panic(err)
		}
	})
	if allocations != 0 {
		t.Fatalf("warm bundle allocations = %f", allocations)
	}
}

func TestNativeCommandFingerprintAndCanonicalAssemblyWarmZeroAlloc(t *testing.T) {
	command := replication.Command{
		Kind:      replication.CommandMutationBatch,
		ClusterID: replication.ID128{1}, ClusterIncarnation: replication.ID128{2},
		TopologyRecoveryEpoch: 3, Distribution: "orders", Shard: "0000-ffff",
		AllocationGeneration: 4, ShardIncarnation: replication.ID128{5},
		GroupID: replication.ID128{6}, ReplicaSetVersion: 7,
		ActivePolicyGeneration: 8, ProtectionEpoch: 9, OwnershipEpoch: 10,
		SchemaGeneration: 11, RoutingVersion: 12, RouteGeneration: 13,
		Tenant: []byte("tenant"), ClientID: replication.ID128{14},
		ClientEpoch: 15, ClientSequence: 16, AckThrough: 15,
		Batches: []replication.RelationMutationBatch{{
			Relation: 1,
			Mutations: []replication.Mutation{{
				Kind: replication.MutationPut, Key: []byte{1, 2},
				Value: []byte(`{"id":1}`),
			}},
		}},
	}
	command.Fingerprint = nativeCommandFingerprint(command)
	size, err := replication.CommandSize(command)
	if err != nil {
		t.Fatal(err)
	}
	buffer := make([]byte, 0, size)
	allocations := testing.AllocsPerRun(1000, func() {
		command.Fingerprint = nativeCommandFingerprint(command)
		var appendErr error
		buffer, appendErr = replication.AppendCommand(buffer[:0], command)
		if appendErr != nil || len(buffer) != size {
			panic("canonical command assembly failed")
		}
	})
	if allocations != 0 {
		t.Fatalf("warm command assembly allocations = %f", allocations)
	}
	want := command.Fingerprint
	mutations := []struct {
		name   string
		mutate func(*replication.Command)
	}{
		{"topology", func(value *replication.Command) { value.TopologyRecoveryEpoch++ }},
		{"distribution", func(value *replication.Command) { value.Distribution += "-other" }},
		{"shard", func(value *replication.Command) { value.Shard += "-other" }},
		{"allocation", func(value *replication.Command) { value.AllocationGeneration++ }},
		{"shard-incarnation", func(value *replication.Command) { value.ShardIncarnation[0]++ }},
		{"group", func(value *replication.Command) { value.GroupID[0]++ }},
		{"replica-set", func(value *replication.Command) { value.ReplicaSetVersion++ }},
		{"policy", func(value *replication.Command) { value.ActivePolicyGeneration++ }},
		{"protection", func(value *replication.Command) { value.ProtectionEpoch++ }},
		{"ownership", func(value *replication.Command) { value.OwnershipEpoch++ }},
		{"schema", func(value *replication.Command) { value.SchemaGeneration++ }},
		{"routing", func(value *replication.Command) { value.RoutingVersion++ }},
		{"route", func(value *replication.Command) { value.RouteGeneration++ }},
		{"ack", func(value *replication.Command) { value.AckThrough-- }},
		{"transaction", func(value *replication.Command) { value.Transaction = []byte{1} }},
		{"expected-length", func(value *replication.Command) {
			value.Batches[0].Mutations[0].ExpectedValueLength++
		}},
		{"expected-digest", func(value *replication.Command) {
			value.Batches[0].Mutations[0].ExpectedValueDigest[0]++
		}},
	}
	for _, test := range mutations {
		t.Run(test.name, func(t *testing.T) {
			changed := command
			test.mutate(&changed)
			if nativeCommandFingerprint(changed) == want {
				t.Fatal("semantic command field did not change fingerprint")
			}
		})
	}
}

func TestNativeCompletionResultCodeIsBoundToCommandKind(t *testing.T) {
	allResults := []uint32{
		replicatedstate.ResultApplied,
		replicatedstate.ResultStaleFence,
		replicatedstate.ResultUnknownRelation,
		replicatedstate.ResultInvalidDocument,
		replicatedstate.ResultTargetBound,
		replicatedstate.ResultWrongShard,
		replicatedstate.ResultIndexConflict,
		replicatedstate.ResultIntentBusy,
		replicatedstate.ResultSessionRetired,
		replicatedstate.ResultSessionOpened,
		replicatedstate.ResultSessionRenewed,
		replicatedstate.ResultSessionRevoked,
	}
	allowed := map[replication.CommandKind]map[uint32]bool{
		replication.CommandMutationBatch: {
			replicatedstate.ResultApplied:         true,
			replicatedstate.ResultStaleFence:      true,
			replicatedstate.ResultUnknownRelation: true,
			replicatedstate.ResultInvalidDocument: true,
			replicatedstate.ResultTargetBound:     true,
			replicatedstate.ResultWrongShard:      true,
			replicatedstate.ResultIndexConflict:   true,
			replicatedstate.ResultIntentBusy:      true,
		},
		replication.CommandSessionRetire: {
			replicatedstate.ResultStaleFence:     true,
			replicatedstate.ResultSessionRetired: true,
		},
		replication.CommandSessionOpen: {
			replicatedstate.ResultSessionOpened: true,
		},
		replication.CommandSessionRenew: {
			replicatedstate.ResultStaleFence:     true,
			replicatedstate.ResultSessionRenewed: true,
		},
		replication.CommandSessionRevoke: {
			replicatedstate.ResultStaleFence:     true,
			replicatedstate.ResultSessionRevoked: true,
		},
		replication.CommandSessionRelease: {},
	}
	for kind, results := range allowed {
		for _, result := range allResults {
			if got, want := nativeCompletionResultMatches(kind, result), results[result]; got != want {
				t.Fatalf("kind=%d result=%d match=%t, want %t", kind, result, got, want)
			}
		}
	}
}

func TestNativeMutationCompletionBindsCanonicalAffectedRows(t *testing.T) {
	_, encoded, _ := testReplicatedRouteCommand(t)
	command, err := replication.OpenCommand(encoded)
	if err != nil {
		t.Fatal(err)
	}
	for _, affectedRows := range []int64{0, 1, replicatedstate.MaxDistinctMutations} {
		completionBytes, appendErr := appendNativeMutationCompletion(
			nil, command, command.ClientEpoch, command.ClientEpoch+1,
			replicatedstate.ResultApplied, affectedRows,
		)
		if appendErr != nil {
			t.Fatal(appendErr)
		}
		completion, openErr := replication.OpenCompletion(completionBytes)
		if openErr != nil {
			t.Fatal(openErr)
		}
		if !nativeCompletionMatches(command, completion) {
			t.Fatalf("applied affected rows %d did not match", affectedRows)
		}
		if allocations := testing.AllocsPerRun(1000, func() {
			if !nativeCompletionMatches(command, completion) {
				panic("native mutation completion mismatch")
			}
		}); allocations != 0 {
			t.Fatalf("affected rows %d validation allocations=%v, want 0",
				affectedRows, allocations)
		}

		missing := completion
		missing.ResultLength, missing.InlineResult = 0, nil
		if nativeCompletionMatches(command, missing) {
			t.Fatal("applied completion without its fixed result matched")
		}
		refusalWithResult := completion
		refusalWithResult.ResultCode = replicatedstate.ResultIndexConflict
		if nativeCompletionMatches(command, refusalWithResult) {
			t.Fatal("refusal carrying affected-row bytes matched")
		}
	}

	refusalBytes, err := appendNativeMutationCompletion(
		nil, command, command.ClientEpoch, command.ClientEpoch+1,
		replicatedstate.ResultIndexConflict, 0,
	)
	if err != nil {
		t.Fatal(err)
	}
	refusal, err := replication.OpenCompletion(refusalBytes)
	if err != nil {
		t.Fatal(err)
	}
	if !nativeCompletionMatches(command, refusal) || refusal.ResultLength != 0 ||
		len(refusal.InlineResult) != 0 {
		t.Fatalf("canonical refusal did not match: %+v", refusal)
	}
}

func TestNativeTransactionCompletionBindsValidatedRoleOperationAndFixedResult(t *testing.T) {
	route, _, _ := testReplicatedRouteCommand(t)
	id := distributedtxn.ID{0x71}
	control, err := distributedtxn.AppendReplicatedCommand(nil, distributedtxn.ReplicatedCommand{
		Role:      distributedtxn.ReplicatedRoleCoordinator,
		Operation: distributedtxn.ReplicatedCommitCoordinator,
		ID:        id, ExpectedRevision: 1,
		PayloadKind:     distributedtxn.ReplicatedPayloadNone,
		ControllerEpoch: 1, ExecutionPinDigest: distributedtxn.Digest{1},
	})
	if err != nil {
		t.Fatal(err)
	}
	sequence, err := replication.TransactionClientSequence(control)
	if err != nil {
		t.Fatal(err)
	}
	command := replication.Command{
		Kind:      replication.CommandTransaction,
		ClusterID: route.Group.ClusterID, ClusterIncarnation: route.Group.ClusterIncarnation,
		TopologyRecoveryEpoch: route.Group.TopologyRecoveryEpoch,
		Distribution:          string(route.Distribution), Shard: string(route.Shard),
		AllocationGeneration: route.AllocationGeneration,
		ShardIncarnation:     route.Group.ShardIncarnation, GroupID: route.Group.GroupID,
		ReplicaSetVersion:      route.Command.ReplicaSetVersion,
		ActivePolicyGeneration: route.Command.ActivePolicyGeneration,
		ProtectionEpoch:        route.Command.ProtectionEpoch,
		OwnershipEpoch:         route.Command.OwnershipEpoch,
		SchemaGeneration:       route.Command.SchemaGeneration,
		RoutingVersion:         route.Command.RoutingVersion,
		RouteGeneration:        route.Command.RouteGeneration,
		Tenant:                 []byte("tenant"), ClientID: replication.ID128(id),
		ClientEpoch: 1, ClientSequence: sequence,
		Transaction: control,
	}
	command.Fingerprint = nativeCommandFingerprint(command)
	encoded, err := replication.AppendCommand(nil, command)
	if err != nil {
		t.Fatal(err)
	}
	view, err := replication.OpenCommand(encoded)
	if err != nil {
		t.Fatal(err)
	}
	var result [36]byte
	result[0] = byte(distributedtxn.ReplicatedRoleCoordinator)
	result[1] = byte(distributedtxn.ReplicatedCommitCoordinator)
	result[2] = 2 // control revision is present
	binary.LittleEndian.PutUint64(result[8:16], 2)
	binary.LittleEndian.PutUint64(result[24:32], uint64(testTransactionTimestamp.WallTime))

	completion := appendNativeTransactionCompletion(t, view, replicatedstate.ResultApplied, result[:])
	if !nativeCompletionMatches(view, completion) {
		t.Fatal("valid transaction completion did not match")
	}
	if got := testing.AllocsPerRun(1000, func() {
		if !nativeCompletionMatches(view, completion) {
			panic("transaction completion mismatch")
		}
	}); got != 0 {
		t.Fatalf("transaction completion validation allocations = %v, want 0", got)
	}

	wrongIdentity := result
	wrongIdentity[0] = byte(distributedtxn.ReplicatedRoleTarget)
	wrongIdentity[1] = byte(distributedtxn.ReplicatedStagePrepareTarget)
	if nativeCompletionMatches(view, appendNativeTransactionCompletion(
		t, view, replicatedstate.ResultApplied, wrongIdentity[:],
	)) {
		t.Fatal("completion for a different transaction role/operation matched")
	}
	reserved := result
	reserved[3] = 1
	if nativeCompletionMatches(view, appendNativeTransactionCompletion(
		t, view, replicatedstate.ResultApplied, reserved[:],
	)) {
		t.Fatal("corrupt transaction result matched")
	}
	short := appendNativeTransactionCompletion(
		t, view, replicatedstate.ResultApplied, result[:len(result)-1],
	)
	if nativeCompletionMatches(view, short) {
		t.Fatal("non-fixed transaction result matched")
	}
}

func appendNativeTransactionCompletion(
	t testing.TB,
	command replication.CommandView,
	resultCode uint32,
	result []byte,
) replication.CompletionView {
	t.Helper()
	digest := replication.CompletionResultDigest(
		resultCode, replicatedstate.ResultFormatTransaction, result,
	)
	encoded, err := replication.AppendCompletionBytes(nil, replication.CompletionBytes{
		ClusterID: command.ClusterID, ClusterIncarnation: command.ClusterIncarnation,
		TopologyRecoveryEpoch: command.TopologyRecoveryEpoch,
		Distribution:          command.Distribution, Shard: command.Shard,
		AllocationGeneration: command.AllocationGeneration,
		ShardIncarnation:     command.ShardIncarnation, GroupID: command.GroupID,
		ReplicaSetVersion:      command.ReplicaSetVersion,
		ActivePolicyGeneration: command.ActivePolicyGeneration,
		ProtectionEpoch:        command.ProtectionEpoch,
		RoutingVersion:         command.RoutingVersion, RouteGeneration: command.RouteGeneration,
		Tenant: command.Tenant, ClientID: command.ClientID, ClientEpoch: command.ClientEpoch,
		ClientSequence: command.ClientSequence, Fingerprint: command.Fingerprint,
		RetryHome: command.RetryHome, AppliedSequence: command.ClientEpoch,
		ResultCode: resultCode, ResultFormat: replicatedstate.ResultFormatTransaction,
		Storage: replication.CompletionInline, ResultLength: uint64(len(result)),
		ResultDigest: digest, InlineResult: result,
	})
	if err != nil {
		t.Fatal(err)
	}
	completion, err := replication.OpenCompletion(encoded)
	if err != nil {
		t.Fatal(err)
	}
	return completion
}

func appendNativeSessionCompletion(
	dst []byte,
	command replication.CommandView,
	clientEpoch, appliedSequence uint64,
	resultCode uint32,
) ([]byte, error) {
	affectedRows := int64(0)
	if resultCode == replicatedstate.ResultApplied {
		affectedRows = 1
	}
	return appendNativeMutationCompletion(
		dst, command, clientEpoch, appliedSequence, resultCode, affectedRows,
	)
}

func appendNativeMutationCompletion(
	dst []byte,
	command replication.CommandView,
	clientEpoch, appliedSequence uint64,
	resultCode uint32,
	affectedRows int64,
) ([]byte, error) {
	var result [replicatedstate.MutationCompletionResultBytes]byte
	resultBytes, err := replicatedstate.AppendMutationCompletionResult(
		result[:0], resultCode, affectedRows,
	)
	if err != nil {
		return dst, err
	}
	digest := replication.CompletionResultDigest(
		resultCode, replicatedstate.ResultFormatMutation, resultBytes,
	)
	return replication.AppendCompletionBytes(dst, replication.CompletionBytes{
		ClusterID: command.ClusterID, ClusterIncarnation: command.ClusterIncarnation,
		TopologyRecoveryEpoch: command.TopologyRecoveryEpoch,
		Distribution:          command.Distribution, Shard: command.Shard,
		AllocationGeneration: command.AllocationGeneration,
		ShardIncarnation:     command.ShardIncarnation, GroupID: command.GroupID,
		ReplicaSetVersion:      command.ReplicaSetVersion,
		ActivePolicyGeneration: command.ActivePolicyGeneration,
		ProtectionEpoch:        command.ProtectionEpoch,
		RoutingVersion:         command.RoutingVersion, RouteGeneration: command.RouteGeneration,
		Tenant: command.Tenant, ClientID: command.ClientID, ClientEpoch: clientEpoch,
		ClientSequence: command.ClientSequence, Fingerprint: command.Fingerprint,
		RetryHome: command.RetryHome, AppliedSequence: appliedSequence,
		ResultCode: resultCode, ResultFormat: replicatedstate.ResultFormatMutation,
		Storage: replication.CompletionInline, ResultLength: uint64(len(resultBytes)),
		ResultDigest: digest, InlineResult: resultBytes,
	})
}

// nativeCommandViewFingerprint checks the session fingerprint independently
// using the decoded wire command and its borrowed mutation batches.
func nativeCommandViewFingerprint(command replication.CommandView) replication.Digest {
	hasher := sha256.New()
	_, _ = hasher.Write(nativeFingerprintDomain)
	var scalar [8]byte
	binary.LittleEndian.PutUint64(scalar[:], uint64(command.Kind()))
	_, _ = hasher.Write(scalar[:])
	if command.AuthorityClass == replication.CommandAuthorityTopology {
		_, _ = hasher.Write(nativeTopologyAuthorityMarker)
	}
	if replication.IsScopedSessionAuthority(command.AuthorityClass) {
		scalar[0] = byte(command.AuthorityClass)
		_, _ = hasher.Write(scalar[:1])
	}
	_, _ = hasher.Write(command.ClusterID[:])
	_, _ = hasher.Write(command.ClusterIncarnation[:])
	binary.LittleEndian.PutUint64(scalar[:], command.TopologyRecoveryEpoch)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], uint64(len(command.Distribution)))
	_, _ = hasher.Write(scalar[:])
	_, _ = hasher.Write(command.Distribution)
	binary.LittleEndian.PutUint64(scalar[:], uint64(len(command.Shard)))
	_, _ = hasher.Write(scalar[:])
	_, _ = hasher.Write(command.Shard)
	binary.LittleEndian.PutUint64(scalar[:], command.AllocationGeneration)
	_, _ = hasher.Write(scalar[:])
	_, _ = hasher.Write(command.ShardIncarnation[:])
	_, _ = hasher.Write(command.GroupID[:])
	binary.LittleEndian.PutUint64(scalar[:], command.ReplicaSetVersion)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], command.ActivePolicyGeneration)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], command.ProtectionEpoch)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], command.OwnershipEpoch)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], command.SchemaGeneration)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], command.RoutingVersion)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], command.RouteGeneration)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], uint64(len(command.Tenant)))
	_, _ = hasher.Write(scalar[:])
	_, _ = hasher.Write(command.Tenant)
	_, _ = hasher.Write(command.ClientID[:])
	binary.LittleEndian.PutUint64(scalar[:], command.ClientEpoch)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], command.ClientSequence)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], command.AckThrough)
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], uint64(command.ExpectedDeadlineUnixNano))
	_, _ = hasher.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], uint64(command.NextDeadlineUnixNano))
	_, _ = hasher.Write(scalar[:])
	_, _ = hasher.Write(command.RetryHome[:])
	transaction := command.TransactionBytes()
	binary.LittleEndian.PutUint64(scalar[:], uint64(len(transaction)))
	_, _ = hasher.Write(scalar[:])
	_, _ = hasher.Write(transaction)
	executionPin := command.ExecutionPinBytes()
	binary.LittleEndian.PutUint64(scalar[:], uint64(len(executionPin)))
	_, _ = hasher.Write(scalar[:])
	_, _ = hasher.Write(executionPin)
	if command.Kind() == replication.CommandRouteGate {
		gate := command.RouteGateBytes()
		binary.LittleEndian.PutUint64(scalar[:], uint64(len(gate)))
		_, _ = hasher.Write(scalar[:])
		_, _ = hasher.Write(gate)
	}
	splitCapture := command.SplitCaptureActivationBytes()
	binary.LittleEndian.PutUint64(scalar[:], uint64(len(splitCapture)))
	_, _ = hasher.Write(scalar[:])
	_, _ = hasher.Write(splitCapture)
	if command.Kind() == replication.CommandSplitCaptureRetire {
		retire := command.SplitCaptureRetireBytes()
		binary.LittleEndian.PutUint64(scalar[:], uint64(len(retire)))
		_, _ = hasher.Write(scalar[:])
		_, _ = hasher.Write(retire)
	}
	binary.LittleEndian.PutUint64(scalar[:], uint64(command.RelationCount()))
	_, _ = hasher.Write(scalar[:])
	relations := command.RelationBatches()
	for relations.Next() {
		batch := relations.Batch()
		binary.LittleEndian.PutUint64(scalar[:], uint64(batch.Relation))
		_, _ = hasher.Write(scalar[:])
		binary.LittleEndian.PutUint64(scalar[:], uint64(batch.MutationCount()))
		_, _ = hasher.Write(scalar[:])
		mutations := batch.Mutations()
		for mutations.Next() {
			mutation := mutations.Mutation()
			kind := uint64(mutation.Kind)
			if mutation.Times != nil {
				kind |= 1 << 8
			}
			binary.LittleEndian.PutUint64(scalar[:], kind)
			_, _ = hasher.Write(scalar[:])
			binary.LittleEndian.PutUint64(scalar[:], uint64(len(mutation.Key)))
			_, _ = hasher.Write(scalar[:])
			_, _ = hasher.Write(mutation.Key)
			binary.LittleEndian.PutUint64(scalar[:], uint64(len(mutation.Value)))
			_, _ = hasher.Write(scalar[:])
			_, _ = hasher.Write(mutation.Value)
			binary.LittleEndian.PutUint64(scalar[:], mutation.ExpectedValueLength)
			_, _ = hasher.Write(scalar[:])
			_, _ = hasher.Write(mutation.ExpectedValueDigest[:])
			if mutation.Times != nil {
				_, _ = hasher.Write(mutation.Times[:])
			}
		}
	}
	var result replication.Digest
	_ = hasher.Sum(result[:0])
	return result
}
