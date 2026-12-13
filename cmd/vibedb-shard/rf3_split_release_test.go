package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/splitcapture"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

// rf3SplitReleaseTransport stands in for the gateway's committed-step proxy:
// the factory obtains it only through the transport factory, which refuses a
// context without a step. It bypasses Raft only; admission, apply and
// completion lookup run on a real replicated state machine.
type rf3SplitReleaseTransport struct {
	mu          sync.Mutex
	machine     *replicatedstate.Machine
	applied     uint64
	incarnation uint64
	kinds       []replication.CommandKind
	fences      []uint64
	closes      int
}

func (n *rf3SplitReleaseTransport) state(route gateway.ReplicatedRoute, endpoint gateway.ReplicatedEndpoint) shardservice.ReplicatedMemberState {
	return shardservice.ReplicatedMemberState{Fence: shardservice.ReplicatedFence{Group: route.Group,
		AllocationGeneration: route.AllocationGeneration, Command: route.Command, MemberID: endpoint.Member,
		StoreID: endpoint.StoreID, NodeIncarnation: n.incarnation, Term: 1},
		LeaderID: route.Replicas[0].Member, Commit: n.applied, Applied: n.applied, CheckpointApplied: n.applied}
}

func (n *rf3SplitReleaseTransport) ProbeReplicated(_ context.Context, route gateway.ReplicatedRoute, endpoint gateway.ReplicatedEndpoint, _ serviceauthz.Capability) (*shardservice.ReplicatedResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: n.state(route, endpoint)}, nil
}

func (n *rf3SplitReleaseTransport) DoReplicated(_ context.Context, endpoint gateway.ReplicatedEndpoint, request *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	route := gateway.ReplicatedRoute{Group: request.Fence.Group, AllocationGeneration: request.Fence.AllocationGeneration,
		Command: request.Fence.Command, Replicas: []gateway.ReplicatedEndpoint{endpoint}}
	if request.Operation == shardservice.ReplicatedProbe {
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: n.state(route, endpoint)}, nil
	}
	command, err := replication.OpenCommand(request.Command)
	if err != nil {
		return nil, err
	}
	n.kinds = append(n.kinds, command.Kind())
	n.fences = append(n.fences, request.Fence.NodeIncarnation)
	if request.Fence.NodeIncarnation != n.incarnation {
		return nil, errors.New("proposal carries a stale destination incarnation")
	}
	if err := n.machine.AdmitCommand(request.Command); err != nil {
		return nil, err
	}
	n.applied++
	if _, err := n.machine.ApplyNormal(raftmodel.ApplyMeta{Index: n.applied, Term: 1, Type: pb.EntryNormal}, request.Command); err != nil {
		return nil, err
	}
	lookup, err := n.machine.LookupCompletion(request.Command)
	if errors.Is(err, replicatedstate.ErrSessionReleased) {
		// A release leaves no completion behind; serving reports it as a
		// deterministic refusal naming the released session.
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedRefusal, Refusal: shardservice.ReplicatedRefusalDeterministic,
			HasState: true, State: n.state(route, endpoint), RequestDigest: sha256.Sum256(request.Command),
			Outcome: raftserve.Outcome{Code: raftserve.OutcomeSessionReleased, AppliedIndex: n.applied}}, nil
	}
	if err != nil {
		return nil, err
	}
	return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedCompletion, HasState: true, State: n.state(route, endpoint),
		RequestDigest: sha256.Sum256(request.Command), Completion: lookup.Bytes,
		Outcome: raftserve.Outcome{Code: raftserve.OutcomeCompletion, AppliedIndex: n.applied,
			CompletionAppliedSequence: lookup.AppliedSequence, CompletionBytes: len(lookup.Bytes)}}, nil
}

func (n *rf3SplitReleaseTransport) Close() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.closes++
	return nil
}

type rf3SplitReleaseMachineCut struct{ machine *replicatedstate.Machine }

func (cut rf3SplitReleaseMachineCut) RangeSplitSnapshot() (*replicatedstate.ReadSnapshot, error) {
	return cut.machine.Snapshot()
}

type rf3SplitReleaseValidator struct{}

func (rf3SplitReleaseValidator) ValidatePut(_, _ []byte) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}
func (rf3SplitReleaseValidator) ValidateDelete(_, _ []byte, _ bool) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}

// rf3SplitReleaseSource opens a source machine and a catalog whose route
// names it, with the command fence the machine reports.
func rf3SplitReleaseSource(t *testing.T) (*replicatedstate.Machine, *gateway.Snapshot) {
	t.Helper()
	group := rf3CommandGroup()
	root := t.TempDir()
	open := func(name string, opaque bool) replicatedstate.CollectionTarget {
		file, err := os.OpenFile(filepath.Join(root, name), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		collection, err := durable.Create(file, durable.Options{OpaqueValues: opaque})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = collection.Close() })
		target := replicatedstate.CollectionTarget{Collection: collection, Validation: replicatedstate.ValidationOpaqueBinary,
			Limits: replicatedstate.CollectionLimits{MaxKeyBytes: collection.MaxKeyBytes(), MaxDocumentBytes: collection.MaxDocumentBytes(),
				MaxDistinctMutations: collection.MaxBatchDocuments(), MaxBatchBytes: collection.MaxBatchBytes()}}
		if !opaque {
			target.Validation = replicatedstate.ValidationDeterministicMutation
			target.ValidationDigest = sha256.Sum256([]byte("split-release-fixture"))
			target.Validator = rf3SplitReleaseValidator{}
		}
		return target
	}
	system, user := open("system", true), open("user", false)
	log, err := durable.NewTxnLog(root, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	allocation := rf3CommandStoreIdentity(1).AllocationGeneration
	binding := replicatedstate.Binding{ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation,
		TopologyRecoveryEpoch: group.TopologyRecoveryEpoch, ShardIncarnation: group.ShardIncarnation, GroupID: group.GroupID,
		Distribution: string(gateway.ReplicatedCatalogDistribution), Shard: string(gateway.ReplicatedCatalogShard),
		AllocationGeneration: allocation, ActivePolicyGeneration: 1, ProtectionEpoch: 1,
		OwnershipEpoch: 1, SchemaGeneration: 1, RoutingVersion: 1, RouteGeneration: 1,
		OwnedRange: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}}
	index, term := uint64(1), uint64(1)
	bootstrap := &pb.Snapshot{Data: []byte("split-release"), Metadata: &pb.SnapshotMetadata{
		Index: &index, Term: &term, ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}}}}
	machine, err := replicatedstate.Open(binding, bootstrap, system, replicatedstate.UserCollection{Name: "docs", Target: user}, log,
		replicatedstate.Options{TxnLimits: durable.TxnLimits{MaxCollections: 2, MaxDocuments: user.Limits.MaxDistinctMutations + 4, MaxBytes: 64 << 20}, MaxSessions: 8, RetryWindow: 4})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := machine.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	cut, err := machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	fence := cut.Fence()
	if err := cut.Close(); err != nil {
		t.Fatal(err)
	}
	command := raftservice.CommandFence{ReplicaSetVersion: fence.ReplicaSetVersion, ActivePolicyGeneration: 1, ProtectionEpoch: 1,
		OwnershipEpoch: 1, SchemaGeneration: 1, RoutingVersion: 1, RouteGeneration: 1, RelationManifestDigest: fence.RelationManifestDigest}
	nodes := rf3CommandNodes()
	endpoints := make(map[distribution.EndpointID]string, 9)
	names := make([]distribution.EndpointID, rf3CommandMembers)
	replicas := make([]gateway.ReplicatedReplicaDescriptor, rf3CommandMembers)
	for i := range replicas {
		peer := distribution.EndpointID(fmt.Sprintf("member-%d", i+1))
		native, control := peer+"-native", peer+"-control"
		names[i] = peer
		endpoints[peer] = fmt.Sprintf("127.0.0.1:%d", 19300+i)
		endpoints[native] = fmt.Sprintf("127.0.0.1:%d", 19400+i)
		endpoints[control] = fmt.Sprintf("127.0.0.1:%d", 19500+i)
		replicas[i] = gateway.ReplicatedReplicaDescriptor{Member: uint64(i + 1), Node: nodes[i],
			StoreID: rf3CommandStoreIdentity(uint64(i + 1)).StoreID, NodeIncarnation: 1,
			Endpoint: peer, NativeEndpoint: native, ControlEndpoint: control}
	}
	manifest, err := distribution.NewManifest(gateway.ReplicatedCatalogDistribution, 1, []distribution.Shard{{
		ID: gateway.ReplicatedCatalogShard, AllocationGeneration: distribution.ShardAllocationGeneration(allocation),
		Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}, Leaders: names, Epoch: 1,
	}})
	if err != nil {
		t.Fatal(err)
	}
	logical := replication.Digest{2}
	snapshot, err := gateway.NewSnapshotWithReplicatedTableMetadata(distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{Name: gateway.ReplicatedCatalogDistribution,
			Arity: 1, MapperVersion: distribution.NativeMapperVersion}},
		Placements: []distribution.TablePlacement{{Table: gateway.ReplicatedCatalogTable,
			Distribution: gateway.ReplicatedCatalogDistribution, Columns: []string{gateway.ReplicatedCatalogPrimaryKey}}},
		Manifests: []*distribution.Manifest{manifest},
	}, endpoints, 1, nil, nil, []gateway.ReplicatedShardDescriptor{{
		LogicalSchemaDigest: logical, Distribution: gateway.ReplicatedCatalogDistribution, Shard: gateway.ReplicatedCatalogShard,
		Group: group, AllocationGeneration: distribution.ShardAllocationGeneration(allocation), Command: command,
		RangeIdentity: replication.Digest{0x71}, LineageDigest: replication.Digest{0x72}, ForwardingRuleDigest: replication.Digest{0x73},
		RequestLedgerRanges: []gateway.DurableRequestLedgerRangeDescriptor{{Identity: replication.Digest{0x91}}},
		Replicas:            replicas,
	}}, []gateway.ReplicatedTableProfile{{Table: gateway.ReplicatedCatalogTable, Relation: 1,
		PrimaryKeys: []string{gateway.ReplicatedCatalogPrimaryKey}, SchemaGeneration: 1, LogicalSchemaDigest: logical,
		MaxKeyBytes: 256, MaxDocumentBytes: 4 << 20}})
	if err != nil {
		t.Fatal(err)
	}
	return machine, snapshot
}

func TestRF3ProxiedSplitTopologyReleasesUnderCommittedStep(t *testing.T) {
	machine, catalog := rf3SplitReleaseSource(t)
	// Replicas restarted since the catalog was written: a proposal must carry
	// the incarnation they report now, as the gateway proxy requires.
	transport := &rf3SplitReleaseTransport{machine: machine, applied: 1, incarnation: 9}
	type committedStep struct{}
	opened := 0
	authority := serviceauthz.Authority{Node: rf3CommandNodes()[0], Generation: 1}
	factory := &rf3RetainedPruneFactory{authority: authority, source: rf3SplitReleaseMachineCut{machine},
		transport: func(ctx context.Context) (rf3SplitTopologyTransport, error) {
			if ctx.Value(committedStep{}) == nil {
				return nil, errRF3Serving
			}
			opened++
			return transport, nil
		}}
	operation := splitcontroller.OperationID{0x51}
	ctx, err := serviceauthz.WithAuthority(t.Context(), authority)
	if err != nil {
		t.Fatal(err)
	}
	stepped := context.WithValue(ctx, committedStep{}, true)
	header := func(capture bool) (replicatedstate.SessionView, bool) {
		t.Helper()
		tenant, client := splitcontroller.RetainedPruneTenant(operation), splitcontroller.RetainedPruneClientID(operation)
		if capture {
			tenant, client = splitcontroller.SourceCaptureTenant(operation), splitcontroller.SourceCaptureClientID(operation)
		}
		cut, err := machine.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer cut.Close()
		view, _, found, err := cut.TopologySession(tenant, client)
		if err != nil {
			t.Fatal(err)
		}
		return view, found
	}

	// The retained prune opened its session through the proxy earlier.
	var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	route, ok := catalog.ResolveReplicatedRoute(gateway.ReplicatedCatalogDistribution, gateway.ReplicatedCatalogShard, replicas[:0])
	if !ok {
		t.Fatal("catalog route")
	}
	for i := range route.Replicas {
		route.Replicas[i].NodeIncarnation = transport.incarnation
	}
	executor, err := gateway.NewReplicatedExecutor(transport, 3, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client := splitcontroller.RetainedPruneClientID(operation)
	session, err := gateway.NewNativeSession(gateway.NativeSessionOptions{Executor: executor, Route: route,
		Distribution: string(route.Distribution), Shard: string(route.Shard),
		Tenant: splitcontroller.RetainedPruneTenant(operation), ClientID: client,
		RetryHome: rf3SplitTopologyRetryHome([]byte("vibedb/split-prune/retry-home\x00"), client),
		Resolver:  gateway.BaseRelationResolver{Relation: 1}, ProposalCapability: serviceauthz.CapabilityTopology})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := session.Open(ctx, math.MaxInt64); err != nil {
		t.Fatal(err)
	}
	transport.kinds, transport.fences = nil, nil

	// Without a committed step no transport exists, so nothing is proposed.
	if _, _, err := factory.openOperationCaptureRetireProposer(ctx, operation, catalog); !errors.Is(err, errRF3Serving) {
		t.Fatalf("retirement proposer without a committed step: %v", err)
	}
	if err := factory.settleOperationTopologySessions(ctx, operation, catalog); !errors.Is(err, errRF3Serving) {
		t.Fatalf("settlement without a committed step: %v", err)
	}
	if len(transport.kinds) != 0 || opened != 0 {
		t.Fatalf("proposed without a committed step: %v", transport.kinds)
	}

	// Under the step the retirement rides the prune session's next slot as
	// its replicated header describes it: no Open, no journal replay.
	retire, err := splitcapture.AppendRetire(nil, splitcapture.Retire{Operation: [32]byte(operation), PlanDigest: [32]byte{2}, PartitionerDigest: [32]byte{3}})
	if err != nil {
		t.Fatal(err)
	}
	proposer, release, err := factory.openOperationCaptureRetireProposer(stepped, operation, catalog)
	if err != nil {
		t.Fatal(err)
	}
	stale, staleRelease, err := factory.openOperationCaptureRetireProposer(stepped, operation, catalog)
	if err != nil {
		t.Fatal(err)
	}
	if err := proposer.ProposeSourceCaptureRetire(stepped, operation, retire); err != nil {
		t.Fatalf("retirement under the committed step: %v", err)
	}
	if view, found := header(false); !found || view.Status != replicatedstate.SessionActive || view.HighSequence != 2 {
		t.Fatalf("prune session after retirement=%+v found=%t", view, found)
	}
	// A proposer built from the header before that retirement applied sends
	// the same slot and bytes; it is accepted as the committed retirement.
	if err := stale.ProposeSourceCaptureRetire(stepped, operation, retire); err != nil {
		t.Fatalf("stale-header retirement: %v", err)
	}
	if err := errors.Join(release(), staleRelease()); err != nil {
		t.Fatal(err)
	}
	if view, _ := header(false); view.HighSequence != 2 {
		t.Fatalf("duplicate retirement advanced the session: %+v", view)
	}

	// Settlement retires and releases the prune session; the capture session
	// was already released, so it is a no-op.
	if err := factory.settleOperationTopologySessions(stepped, operation, catalog); err != nil {
		t.Fatalf("settlement under the committed step: %v", err)
	}
	if _, found := header(false); found {
		t.Fatal("prune session survived settlement")
	}
	if _, found := header(true); found {
		t.Fatal("capture session appeared")
	}
	if err := factory.settleOperationTopologySessions(stepped, operation, catalog); err != nil {
		t.Fatalf("settlement replay: %v", err)
	}
	want := []replication.CommandKind{replication.CommandSplitCaptureRetire, replication.CommandSplitCaptureRetire,
		replication.CommandSessionRetire, replication.CommandSessionRelease}
	if fmt.Sprint(transport.kinds) != fmt.Sprint(want) {
		t.Fatalf("proposed %v, want %v", transport.kinds, want)
	}
	for _, incarnation := range transport.fences {
		if incarnation != transport.incarnation {
			t.Fatalf("proposal destination incarnation=%d, want the probed %d", incarnation, transport.incarnation)
		}
	}
	if transport.closes != opened {
		t.Fatalf("transports opened=%d closed=%d", opened, transport.closes)
	}
}
