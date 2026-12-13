package splitcontroller

import (
	"errors"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

func TestCertifiedSplitProjectsRF3ChildAndPreservesPeerCoordinates(t *testing.T) {
	plan, current, source := testReplicatedProjectionPlan(t)
	if _, err := plan.buildCertifiedReplicatedCatalogTransition(current, rangesplit.CutoverCertificate{}); err == nil {
		t.Fatal("uncertified publication accepted")
	}
	if _, err := plan.projectReplicatedSplitDescriptors(current, [32]byte{}); err == nil {
		t.Fatal("empty cutover identity accepted")
	}
	// Exercise only the deterministic metadata projection below. The public
	// publication wrapper above refuses this absent cryptographic cutover.
	descriptors, err := plan.projectReplicatedSplitDescriptors(current, [32]byte{9})
	if err != nil {
		t.Fatal(err)
	}
	if len(descriptors) != 3 {
		t.Fatalf("descriptors=%d", len(descriptors))
	}
	retained, child := descriptors[0], descriptors[2]
	if retained.Group != source.Group || !reflect.DeepEqual(retained.Replicas, source.Replicas) ||
		retained.RangeIdentity != source.RangeIdentity || retained.Command.OwnershipEpoch != source.Command.OwnershipEpoch+1 ||
		retained.Command.RoutingVersion != 12 || retained.Command.RouteGeneration != 20 {
		t.Fatalf("retained=%+v", retained)
	}
	target := plan.targets[1]
	if child.Group.GroupID != target.WAL.GroupID || child.Command.RelationManifestDigest != target.RelationManifestDigest ||
		child.RangeIdentity == source.RangeIdentity || child.SplitOrigin == nil || child.SplitOrigin.RootGroup != source.Group ||
		child.SplitOrigin.ParentGroup != source.Group || child.SplitOrigin.Operation != [32]byte(plan.operation) || child.SplitOrigin.Child != 1 {
		t.Fatalf("child=%+v", child)
	}
	creation, err := plan.ReplicatedChildCreation(1)
	if err != nil || child.SplitOrigin.Creation != creation || creation.Fence != child.Command ||
		creation.Range != plan.children[1].Range || creation.Member != target.Replicas[0].Member {
		t.Fatalf("creation=%+v err=%v child=%+v", creation, err, child.SplitOrigin)
	}
	if _, err := plan.ReplicatedChildCreation(plan.retained); err == nil {
		t.Fatal("retained child minted a creation checkpoint")
	}
	if retained.SplitOrigin != nil {
		t.Fatal("retained child gained provenance")
	}
	next, err := gateway.BuildManifestTransitionsWithReplicatedMetadata(current, []*distribution.Manifest{plan.targetManifest}, plan.next, descriptors)
	if err != nil {
		t.Fatal(err)
	}
	// The publishing CAS itself carries the checkpoint; nothing adds it later.
	published := false
	for _, descriptor := range next.ReplicatedShardDescriptors() {
		if descriptor.Group == child.Group {
			published = descriptor.SplitOrigin != nil && descriptor.SplitOrigin.Creation == creation
		}
	}
	if !published {
		t.Fatal("publishing transition lost the creation checkpoint")
	}
	var workspace [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	route, ok := next.ResolveReplicatedRoute(child.Distribution, child.Shard, workspace[:0])
	if !ok || len(route.Replicas) != 3 {
		t.Fatal("new child cannot route")
	}
	for i, replica := range route.Replicas {
		if replica.Endpoint != string(target.Replicas[i].Endpoint) || replica.NativeEndpoint != string(target.Replicas[i].NativeEndpoint) || replica.Endpoint == replica.NativeEndpoint {
			t.Fatal("native leader mistaken for Raft endpoint")
		}
	}
	path := filepath.Join(t.TempDir(), "catalog.vibejson")
	if err = gateway.SaveSnapshot(path, next); err != nil {
		t.Fatal(err)
	}
	reopened, err := gateway.LoadSnapshot(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(next.ReplicatedShardDescriptors(), reopened.ReplicatedShardDescriptors()) {
		t.Fatal("reopen lost child serving coordinates/provenance")
	}
	// Exported descriptors are detached; a caller cannot mutate live authority.
	exported := reopened.ReplicatedShardDescriptors()
	for i := range exported {
		if exported[i].SplitOrigin != nil {
			exported[i].SplitOrigin.Operation[0]++
		}
	}
	if !reflect.DeepEqual(next.ReplicatedShardDescriptors(), reopened.ReplicatedShardDescriptors()) {
		t.Fatal("caller mutated checkpoint")
	}
}

func testReplicatedProjectionPlan(t testing.TB) (*Plan, *gateway.Snapshot, gateway.ReplicatedShardDescriptor) {
	return testReplicatedProjectionPlanWithFence(t, 11, 19)
}

func testReplicatedProjectionPlanWithFence(t testing.TB, routing, generation uint64) (*Plan, *gateway.Snapshot, gateway.ReplicatedShardDescriptor) {
	t.Helper()
	return testReplicatedProjectionPlanWithSource(t, routing, generation, nil)
}

func testReplicatedProjectionPlanWithSource(
	t testing.TB, routing, generation uint64, mutate func(*gateway.ReplicatedShardDescriptor),
) (*Plan, *gateway.Snapshot, gateway.ReplicatedShardDescriptor) {
	t.Helper()
	basePlan, _, target, _ := testPlanWithChildLeaders(t, []distribution.EndpointID{"node-b", "node-c", "node-d"})
	leaders := []distribution.EndpointID{"source-a", "source-b", "source-c"}
	manifest, err := distribution.NewManifest("orders", 11, []distribution.Shard{{ID: "source", AllocationGeneration: 7,
		Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}, Leaders: leaders, Epoch: 5}})
	if err != nil {
		t.Fatal(err)
	}
	source := gateway.ReplicatedShardDescriptor{Distribution: "orders", Shard: "source", AllocationGeneration: 7,
		Group: raftmember.GroupKey{ClusterID: testID(1), ClusterIncarnation: testID(2), TopologyRecoveryEpoch: 1, ShardIncarnation: testID(7), GroupID: testID(8)},
		Command: raftservice.CommandFence{ReplicaSetVersion: 1, ActivePolicyGeneration: 1, ProtectionEpoch: 1, OwnershipEpoch: 5,
			SchemaGeneration: 1, RelationManifestDigest: target.RelationManifestDigest, RoutingVersion: routing, RouteGeneration: generation},
		RangeIdentity: replication.Digest{1}, LineageDigest: replication.Digest{2}, ForwardingRuleDigest: replication.Digest{3}}
	if mutate != nil {
		mutate(&source)
	}
	endpoints := make(map[distribution.EndpointID]string)
	for i, leader := range leaders {
		replica := gateway.ReplicatedReplicaDescriptor{Member: uint64(i + 1), Node: testID(byte(80 + i)), StoreID: testID(byte(90 + i)), NodeIncarnation: 1,
			Endpoint: leader, NativeEndpoint: leader + "-native", ControlEndpoint: leader + "-control"}
		source.Replicas = append(source.Replicas, replica)
		for j, id := range []distribution.EndpointID{replica.Endpoint, replica.NativeEndpoint, replica.ControlEndpoint} {
			endpoints[id] = "127.0.0.1:" + strconv.Itoa(1000+i*3+j)
		}
	}
	for i, replica := range target.Replicas {
		for j, id := range []distribution.EndpointID{replica.Endpoint, replica.NativeEndpoint, replica.ControlEndpoint} {
			endpoints[id] = "127.0.0.1:" + strconv.Itoa(2000+i*3+j)
		}
	}
	schema := bindProjectionSourceAndChildSchemas(t, &source, &target)
	ledger := source
	ledger.Distribution, ledger.Shard = "request-ledger", "ledger"
	ledger.Group.GroupID[0]++
	ledger.Group.ShardIncarnation[0]++
	ledger.RequestLedgerRanges = []gateway.DurableRequestLedgerRangeDescriptor{{Identity: replication.Digest{9}}}
	if len(source.RequestLedgerRanges) != 0 {
		// The sibling ledger group owns the homes above the source's range.
		ledger.RequestLedgerRanges[0].Start = source.RequestLedgerRanges[len(source.RequestLedgerRanges)-1].End
	}
	ledgerManifest, err := distribution.NewManifest(ledger.Distribution, 11, []distribution.Shard{{ID: ledger.Shard,
		AllocationGeneration: ledger.AllocationGeneration, Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}, Leaders: leaders, Epoch: 5}})
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := gateway.NewSnapshotWithReplicatedTableMetadata(distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{Name: "orders", Arity: 1, MapperVersion: distribution.NativeMapperVersion}, {Name: ledger.Distribution, Arity: 1, MapperVersion: distribution.NativeMapperVersion}},
		Placements:    []distribution.TablePlacement{{Table: "docs", Distribution: "orders", Columns: []string{"/tenant"}}}, Manifests: []*distribution.Manifest{manifest, ledgerManifest}},
		endpoints, 19, nil, nil, []gateway.ReplicatedShardDescriptor{source, ledger}, []gateway.ReplicatedTableProfile{{
			Table: "docs", Relation: 1, PrimaryKeys: []string{"/tenant"}, SchemaGeneration: source.Command.SchemaGeneration,
			LogicalSchemaDigest: source.LogicalSchemaDigest, MaxKeyBytes: uint16(schema.SQL.UserLimits.MaxKeyBytes),
			MaxDocumentBytes: uint32(schema.SQL.UserLimits.MaxDocumentBytes),
		}})
	if err != nil {
		t.Fatal(err)
	}
	split, err := autosplit.PlanSplit(manifest, autosplit.SplitRequest{Recommendation: autosplit.Recommendation{
		Source: basePlan.source, Kind: autosplit.RecommendationBinarySplit, Boundaries: [2]distribution.KeyspacePoint{{0x80}}, BoundaryCount: 1, CandidateBin: 32, BenefitPPM: 1},
		RetainChild: 0, NextRoutingVersion: 12, AllocationHighWater: 7, Destinations: []autosplit.Destination{{Shard: "right", AllocationGeneration: 8,
			Leaders: []distribution.EndpointID{"node-b", "node-c", "node-d"}, OwnershipEpoch: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	partitioner, err := rangesplit.NewPartitioner(split, "docs", []string{"/tenant"}, distribution.DefaultVirtualBucketBits)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := NewPlan(catalog, split, partitioner, []ChildTarget{target}, schema)
	if err != nil {
		t.Fatal(err)
	}
	return plan, catalog, source
}

// A request-ledger group is never a split source. Its hidden ledger rows,
// including the open-request index, live only in that group's system state
// and a range split stages user relations alone, so no split carries the
// index between children; the projection refuses the source.
func TestCertifiedSplitRefusesARequestLedgerSource(t *testing.T) {
	plan, current, _ := testReplicatedProjectionPlanWithSource(t, 11, 19, func(source *gateway.ReplicatedShardDescriptor) {
		source.RequestLedgerRanges = []gateway.DurableRequestLedgerRangeDescriptor{{
			End: requestledger.LedgerHome{0x80}, Identity: replication.Digest{0x5a},
		}}
	})
	if descriptors, err := plan.projectReplicatedSplitDescriptors(current, [32]byte{9}); !errors.Is(err, ErrTopologyConflict) || descriptors != nil {
		t.Fatalf("ledger source projection=%+v err=%v", descriptors, err)
	}
}
