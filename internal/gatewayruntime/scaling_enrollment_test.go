package gatewayruntime

import (
	"context"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/scaling"
)

type scalingEnrollmentCatalogFixture struct{ snapshot *gateway.Snapshot }

func (fixture scalingEnrollmentCatalogFixture) Read(context.Context) (*gateway.Snapshot, error) {
	return fixture.snapshot, nil
}

func TestScalingEnrollmentKeepsDistinctSnapshotSource(t *testing.T) {
	snapshot := catalogRouteSeedSnapshot(t, 1, "127.0.0.1:7101")
	membership, ok := snapshot.ResolveReplicatedMembershipRoute(
		gateway.ReplicatedCatalogDistribution, gateway.ReplicatedCatalogShard, nil,
	)
	if !ok {
		t.Fatal("catalog self-route is missing")
	}
	target := gateway.NodeRecord{
		NodeID:            rafttransport.NodeID{4},
		Incarnation:       1,
		ServiceKeyDigest:  [32]byte{4},
		DataEndpoint:      "target",
		NativeEndpoint:    "target-native",
		ControlEndpoint:   "target-control",
		DataAddress:       "127.0.0.1:7004",
		NativeAddress:     "127.0.0.1:7104",
		ControlAddress:    "127.0.0.1:7204",
		FailureDomain:     "zone-target",
		Roles:             gateway.NodeRoleStorage,
		Lifecycle:         gateway.NodeActive,
		Revision:          7,
		CatalogGeneration: snapshot.Generation(),
	}
	if !target.Valid() {
		t.Fatal("target fixture is invalid")
	}
	request := gateway.ScalingIntentRequest{
		Kind: gateway.ScalingRebalance, RequestID: [32]byte{1}, MaxMoves: 1,
	}
	parent := gateway.ScalingIntent{
		ID: request.ID(), Request: request, CatalogGeneration: snapshot.Generation(),
		Revision: 1, DirectoryRevision: 1, State: gateway.ScalingRunning,
	}
	source := membership.Serving.Replicas[0]
	move := scaling.ReplicaMove{
		Group: membership.Serving.Group, Distribution: membership.Serving.Distribution,
		Shard: membership.Serving.Shard, AllocationGeneration: distribution.ShardAllocationGeneration(membership.Serving.AllocationGeneration),
		ReplicaOrdinal: 0,
		Source: gateway.ReplicatedReplicaDescriptor{
			Member: source.Member, Node: source.Node, StoreID: source.StoreID,
			NodeIncarnation: source.NodeIncarnation,
			Endpoint:        distribution.EndpointID(source.Endpoint),
			NativeEndpoint:  distribution.EndpointID(source.NativeEndpoint),
			ControlEndpoint: distribution.EndpointID(source.ControlEndpoint),
		},
		SourceNode: gateway.NodeReference{NodeID: source.Node, Incarnation: source.NodeIncarnation},
		TargetNode: gateway.NodeReference{NodeID: target.NodeID, Incarnation: target.Incarnation},
		Target:     target, ExpectedCatalogGeneration: snapshot.Generation(),
		SourceNodeRevision: 1, TargetNodeRevision: target.Revision,
	}
	runtime := &ScalingEnrollmentRuntime{
		catalog: scalingEnrollmentCatalogFixture{snapshot: snapshot},
		source: func(_ context.Context, intent gateway.GroupEnrollmentIntent) ([]byte, error) {
			voters := [3]nodecontrol.PreparationMember{}
			for index, replica := range membership.Serving.Replicas {
				voters[index] = nodecontrol.PreparationMember{
					MemberID: replica.Member, Node: replica.Node,
					PeerEndpoint:    distribution.EndpointID(replica.Endpoint),
					NativeEndpoint:  distribution.EndpointID(replica.NativeEndpoint),
					ControlEndpoint: distribution.EndpointID(replica.ControlEndpoint),
					PeerAddress:     replica.DataAddress, NativeAddress: replica.Address,
					ControlAddress:   replica.ControlAddress,
					ServiceKeyDigest: replication.Digest{byte(replica.Member)},
					NodeIncarnation:  replica.NodeIncarnation,
					NodeRevision:     1,
				}
			}
			slices.SortFunc(voters[:], func(left, right nodecontrol.PreparationMember) int {
				if left.MemberID < right.MemberID {
					return -1
				}
				if left.MemberID > right.MemberID {
					return 1
				}
				return 0
			})
			spec := nodecontrol.PreparationSpec{
				Kind: nodecontrol.PreparationSpecKind, Group: intent.Group,
				Distribution: intent.Distribution, Shard: intent.Shard,
				AllocationGeneration: intent.AllocationGeneration,
				ReplicaOrdinal:       intent.ReplicaOrdinal, SourceCommand: intent.ExpectedCommand,
				LogicalSchemaDigest: intent.ExpectedCommand.RelationManifestDigest,
				InitialVoters:       voters,
				Target: nodecontrol.PreparationMember{
					MemberID: intent.Target.Member, Node: intent.Target.Node,
					PeerEndpoint: intent.Target.Endpoint, NativeEndpoint: intent.Target.NativeEndpoint,
					ControlEndpoint: intent.Target.ControlEndpoint,
					PeerAddress:     target.DataAddress, NativeAddress: target.NativeAddress,
					ControlAddress:   target.ControlAddress,
					ServiceKeyDigest: target.ServiceKeyDigest,
					NodeIncarnation:  target.Incarnation,
					NodeRevision:     target.Revision,
				},
				TargetNodeIncarnation: intent.Target.NodeIncarnation, TargetStoreID: intent.Target.StoreID,
				Table: "catalog", CreateTable: "CREATE TABLE catalog (id TEXT PRIMARY KEY)",
				Apply: nodecontrol.PreparationApplyProfile{MaxSessions: 1, RetryWindow: 1, MaxTables: 1, MaxDocuments: 1, MaxBytes: 1, ShardKeys: []string{"id"}},
				Log:   nodecontrol.PreparationLogProfile{MaxFileBytes: 1, MaxRecordBytes: 1, MaxRecords: 1, MaxEntries: 1, MaxLiveBytes: 1},
			}
			return nodecontrol.AppendPreparationSpec(nil, spec)
		},
	}
	first, err := runtime.BuildEnrollment(t.Context(), parent, move, membership, target, 2)
	if err != nil {
		t.Fatalf("build enrollment: %v", err)
	}
	if first.SnapshotSourceMember == source.Member || first.SnapshotSourceMember != 2 {
		t.Fatalf("snapshot source member=%d, want 2", first.SnapshotSourceMember)
	}
	if !first.Valid() {
		t.Fatal("built enrollment is invalid")
	}

	for _, member := range []uint64{0, source.Member, 99} {
		if _, err = runtime.BuildEnrollment(t.Context(), parent, move, membership, target, member); err == nil {
			t.Fatalf("accepted member %d as snapshot source", member)
		}
	}

	// Catalog adapters may return a valid roster in another order. The choice
	// remains stable because it is based on the member identity, not position.
	reordered := membership
	reordered.Serving.Replicas = slices.Clone(reordered.Serving.Replicas)
	slices.Reverse(reordered.Serving.Replicas)
	second, err := runtime.BuildEnrollment(t.Context(), parent, move, reordered, target, 2)
	if err != nil {
		t.Fatalf("build reordered enrollment: %v", err)
	}
	if second.SnapshotSourceMember != first.SnapshotSourceMember || second.IntentID != first.IntentID {
		t.Fatalf("reordered enrollment changed donor or identity: first=%d/%x second=%d/%x", first.SnapshotSourceMember, first.IntentID, second.SnapshotSourceMember, second.IntentID)
	}
	if first.Digest() != second.Digest() {
		t.Fatalf("reordered enrollment changed immutable digest: %x/%x", first.Digest(), second.Digest())
	}
}

func TestPreparationSnapshotAddressUsesAuthenticatedDirectoryBinding(t *testing.T) {
	record := gateway.NodeRecord{
		NodeID:           rafttransport.NodeID{4},
		Incarnation:      2,
		ServiceKeyDigest: replication.Digest{4},
		DataEndpoint:     "peer-4", NativeEndpoint: "native-4", ControlEndpoint: "control-4",
		DataAddress: "127.0.0.1:7401", NativeAddress: "127.0.0.1:7402",
		ControlAddress: "127.0.0.1:7403", SnapshotAddress: "127.0.0.1:7404",
		FailureDomain: "zone-4", Roles: gateway.NodeRoleStorage,
		Lifecycle: gateway.NodeActive, Revision: 9, CatalogGeneration: 5,
	}
	replica := gateway.ReplicatedEndpoint{Member: 4, Node: record.NodeID, NodeIncarnation: record.Incarnation,
		// Route endpoint IDs are group-scoped aliases. The physical directory
		// retains one canonical endpoint set, so preparation must bind the
		// route by authenticated addresses and identity instead of requiring
		// these unrelated logical IDs to match.
		Endpoint: "table-scale_alpha-member-4", DataAddress: record.DataAddress,
		NativeEndpoint: "table-scale_alpha-member-4-native", Address: record.NativeAddress,
		ControlEndpoint: "table-scale_alpha-member-4-control", ControlAddress: record.ControlAddress}
	if !record.Valid() {
		t.Fatal("dynamic directory record fixture is invalid")
	}
	if got, err := preparationSnapshotAddress(nodeIDTable[scalingSnapshotBinding]{}, replica, record); err != nil || got != record.SnapshotAddress {
		t.Fatalf("authenticated dynamic snapshot endpoint got=%q err=%v", got, err)
	}
	if got, err := certifiedPreparationMember(replica, record, record.SnapshotAddress, false); err != nil ||
		got.PeerEndpoint != distribution.EndpointID(replica.Endpoint) || got.NativeEndpoint != distribution.EndpointID(replica.NativeEndpoint) ||
		got.ControlEndpoint != distribution.EndpointID(replica.ControlEndpoint) {
		t.Fatalf("group-scoped route endpoint aliases were not certified: %+v err=%v", got, err)
	}

	missing := record
	missing.SnapshotAddress = ""
	if got, err := preparationSnapshotAddress(nodeIDTable[scalingSnapshotBinding]{}, replica, missing); err == nil || got != "" {
		t.Fatalf("missing dynamic snapshot endpoint accepted: got=%q err=%v", got, err)
	}
	foreign := record
	foreign.NodeID = rafttransport.NodeID{5}
	if got, err := preparationSnapshotAddress(nodeIDTable[scalingSnapshotBinding]{}, replica, foreign); err == nil || got != "" {
		t.Fatalf("foreign dynamic directory identity accepted: got=%q err=%v", got, err)
	}

	var static nodeIDTable[scalingSnapshotBinding]
	static.put(record.NodeID, scalingSnapshotBinding{controlAddress: record.ControlAddress, snapshotAddress: "127.0.0.1:7504"})
	if got, err := preparationSnapshotAddress(static, replica, missing); err != nil || got != "127.0.0.1:7504" {
		t.Fatalf("valid static fallback got=%q err=%v", got, err)
	}
	var foreignStatic nodeIDTable[scalingSnapshotBinding]
	foreignStatic.put(record.NodeID, scalingSnapshotBinding{controlAddress: "127.0.0.1:7599", snapshotAddress: "127.0.0.1:7504"})
	if got, err := preparationSnapshotAddress(foreignStatic, replica, missing); err == nil || got != "" {
		t.Fatalf("foreign static control binding accepted: got=%q err=%v", got, err)
	}
}

func TestSourcePreparationBindsGroupAliasesToPhysicalDirectory(t *testing.T) {
	snapshot := catalogRouteSeedSnapshot(t, 1, "127.0.0.1:7101")
	membership, ok := snapshot.ResolveReplicatedMembershipRoute(
		gateway.ReplicatedCatalogDistribution, gateway.ReplicatedCatalogShard, nil,
	)
	if !ok || len(membership.Serving.Replicas) != gateway.ServingReplicaCount {
		t.Fatal("catalog route fixture is incomplete")
	}
	intent := gateway.GroupEnrollmentIntent{Source: endpointIdentity(membership.Serving.Replicas[0])}
	records := make(map[rafttransport.NodeID]gateway.NodeRecord, gateway.ServingReplicaCount)
	snapshotAddresses := [...]string{"127.0.0.1:8001", "127.0.0.1:9001", "127.0.0.1:10001"}
	for index, replica := range membership.Serving.Replicas {
		record := gateway.NodeRecord{
			NodeID: replica.Node, Incarnation: replica.NodeIncarnation,
			ServiceKeyDigest: replication.Digest{byte(index + 1)},
			DataEndpoint:     distribution.EndpointID("physical-peer-" + string(rune('a'+index))),
			NativeEndpoint:   distribution.EndpointID("physical-native-" + string(rune('a'+index))),
			ControlEndpoint:  distribution.EndpointID("physical-control-" + string(rune('a'+index))),
			DataAddress:      replica.DataAddress, NativeAddress: replica.Address, ControlAddress: replica.ControlAddress,
			SnapshotAddress: snapshotAddresses[index],
			FailureDomain:   "zone", Roles: gateway.NodeRoleStorage, Lifecycle: gateway.NodeActive,
			Revision: 1, CatalogGeneration: 1,
		}
		if !record.Valid() {
			t.Fatalf("physical directory fixture %d is invalid", index)
		}
		records[replica.Node] = record
	}
	readNode := func(replica gateway.ReplicatedEndpoint) (gateway.NodeRecord, error) {
		return records[replica.Node], nil
	}
	voters, err := certifySourcePreparation(intent, membership.Serving, nodeIDTable[scalingSnapshotBinding]{}, readNode)
	if err != nil {
		t.Fatalf("source preparation with group aliases failed: %v", err)
	}
	for index, voter := range voters {
		replica := membership.Serving.Replicas[index]
		if voter.MemberID != replica.Member || voter.Node != replica.Node ||
			voter.PeerEndpoint != distribution.EndpointID(replica.Endpoint) ||
			voter.NativeEndpoint != distribution.EndpointID(replica.NativeEndpoint) ||
			voter.ControlEndpoint != distribution.EndpointID(replica.ControlEndpoint) ||
			voter.SnapshotAddress != records[replica.Node].SnapshotAddress {
			t.Fatalf("source voter %d lost route alias or physical binding: %+v", index, voter)
		}
	}
	foreign := records[membership.Serving.Replicas[1].Node]
	foreign.DataAddress = "127.0.0.1:7999"
	records[membership.Serving.Replicas[1].Node] = foreign
	if _, err = certifySourcePreparation(intent, membership.Serving, nodeIDTable[scalingSnapshotBinding]{}, readNode); err == nil {
		t.Fatal("source preparation accepted a physical address substitution")
	}
}
