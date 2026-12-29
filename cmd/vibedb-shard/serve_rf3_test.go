package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestRunServeRF3ArgumentExitClasses(t *testing.T) {
	directory := t.TempDir()
	manifestPath := filepath.Join(directory, "rf3.json")
	manifestDocument := canonicalRF3Manifest
	if err := os.WriteFile(manifestPath, []byte(manifestDocument), 0o600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		args []string
		want int
	}{
		{"dispatch_missing_manifest", []string{"vibedb-shard", "serve-rf3"}, 2},
		{"unknown_flag", []string{"vibedb-shard", "serve-rf3", "-unknown"}, 2},
		{"missing_flag_value", []string{"vibedb-shard", "serve-rf3", "-manifest"}, 2},
		{"trailing_argument", []string{"vibedb-shard", "serve-rf3", "-manifest", manifestPath, "extra"}, 2},
		{"non_power_of_two_lanes", []string{"vibedb-shard", "serve-rf3", "-manifest", manifestPath, "-execution-lanes", "3"}, 2},
		{"too_many_lanes", []string{"vibedb-shard", "serve-rf3", "-manifest", manifestPath, "-execution-lanes", "128"}, 2},
		{"missing_manifest_file", []string{"vibedb-shard", "serve-rf3", "-manifest", filepath.Join(directory, "missing")}, 2},
		// Loading the manifest succeeds, so a missing retained SQL identity is a
		// serving/preflight failure rather than command grammar failure.
		{"runtime_preflight_failure", []string{"vibedb-shard", "serve-rf3", "-manifest", manifestPath}, 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := run(tc.args); got != tc.want {
				t.Fatalf("run(%q) = %d, want %d", tc.args, got, tc.want)
			}
		})
	}
}

func TestRF3ServiceDirectoryRefreshRequiresNodeIncarnation(t *testing.T) {
	if rf3ServiceDirectoryRefreshConfigured(rf3Manifest{GatewaySeeds: []nodecontrol.BootstrapGatewaySeed{{}}}, false) {
		t.Fatal("seed-only RF3 manifest inferred managed refresh without a physical node log")
	}
	if rf3ServiceDirectoryRefreshConfigured(rf3Manifest{NodeLog: &rf3NodeLogManifest{}}, false) {
		t.Fatal("physical node without source seeds inferred managed refresh")
	}
	if !rf3ServiceDirectoryRefreshConfigured(rf3Manifest{
		NodeLog:              &rf3NodeLogManifest{},
		CanonicalSourceSeeds: []nodecontrol.BootstrapGatewaySeed{{}},
	}, false) {
		t.Fatal("physical node with canonical source seeds did not enable the mandatory refresh")
	}
	if rf3ServiceDirectoryRefreshConfigured(rf3Manifest{NodeIncarnation: 1}, true) {
		t.Fatal("embedded node without source seeds inferred managed refresh")
	}
	if !rf3ServiceDirectoryRefreshConfigured(rf3Manifest{
		NodeIncarnation: 1,
		GatewaySeeds:    []nodecontrol.BootstrapGatewaySeed{{}},
	}, true) {
		t.Fatal("embedded node with gateway seeds did not enable the mandatory refresh")
	}
}

type rf3ControlTestHandler struct{}

func (rf3ControlTestHandler) Serve(context.Context, rafttransport.PeerConnection) error { return nil }

func TestRF3ControlMuxComposesAllFixedServices(t *testing.T) {
	handler := rf3ControlTestHandler{}
	if mux, err := newRF3ControlMux(handler, handler, handler, handler, handler, handler, handler, handler, handler, handler, handler, handler, handler, handler, handler); err != nil || mux == nil {
		t.Fatalf("all-service mux = %v, %v", mux, err)
	}
	if _, err := newRF3ControlMux(nil, handler, handler, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil); err == nil {
		t.Fatal("missing mandatory membership service accepted")
	}
	if mux, err := newRF3SnapshotMux(handler, handler); err != nil || mux == nil {
		t.Fatalf("snapshot mux = %v, %v", mux, err)
	}
	if _, err := newRF3SnapshotMux(nil, nil); err == nil {
		t.Fatal("empty snapshot mux accepted")
	}
}

func TestRestoredRF3PreparingMarkerIsExplicitAndBounded(t *testing.T) {
	root := t.TempDir()
	sqlPath := filepath.Join(root, "member.vdb")
	if restored, err := hasRestoredRF3PreparingMarker(sqlPath); err != nil || restored {
		t.Fatalf("missing marker restored=%t err=%v", restored, err)
	}
	marker := make([]byte, 37)
	marker[0], marker[36] = 1, 2
	if err := os.WriteFile(filepath.Join(root, "restore_preparing"), marker, 0o600); err != nil {
		t.Fatal(err)
	}
	if restored, err := hasRestoredRF3PreparingMarker(sqlPath); err != nil || !restored {
		t.Fatalf("valid marker restored=%t err=%v", restored, err)
	}
	marker[36] = 3
	if err := os.WriteFile(filepath.Join(root, "restore_preparing"), marker, 0o600); err != nil {
		t.Fatal(err)
	}
	if restored, err := hasRestoredRF3PreparingMarker(sqlPath); err == nil || restored {
		t.Fatalf("invalid marker restored=%t err=%v", restored, err)
	}
}

func TestRF3PublishedSchemaIdentityAdvancesOnlySchemaContract(t *testing.T) {
	retained := clusterdriver.ReplicatedShardStoreIdentity{
		LogID: [16]byte{1}, UserTable: "docs",
		Binding: clusterdriver.ReplicatedShardStoreBinding{
			Authority: clusterdriver.ReplicatedAuthorityProfile{SchemaGeneration: 7},
		},
	}
	retainedApply := clusterdriver.ReplicatedApplyIdentity{ValidationDigest: [32]byte{2}}
	published := retained.Clone()
	published.Binding.Authority.SchemaGeneration++
	publishedApply := retainedApply
	publishedApply.ValidationDigest = [32]byte{3}
	if !rf3SchemaSuccessorMatchesRetained(retained, retainedApply, published, publishedApply) {
		t.Fatal("exact schema successor rejected")
	}
	diverged := published.Clone()
	diverged.LogID[0]++
	if rf3SchemaSuccessorMatchesRetained(retained, retainedApply, diverged, publishedApply) {
		t.Fatal("schema activation replaced immutable log identity")
	}
	publishedApply.MaxSessions++
	if rf3SchemaSuccessorMatchesRetained(retained, retainedApply, published, publishedApply) {
		t.Fatal("schema activation replaced apply capacity contract")
	}
}

func TestRF3ExecutionLaneCountIsExplicitPowerOfTwo(t *testing.T) {
	if rf3DefaultExecutionLanes != 8 || !validRF3ExecutionLanes(rf3DefaultExecutionLanes) {
		t.Fatalf("default execution lanes = %d", rf3DefaultExecutionLanes)
	}
	for _, count := range []int{1, 2, 4, 8, 16, 32, 64} {
		if !validRF3ExecutionLanes(count) {
			t.Fatalf("valid lane count %d rejected", count)
		}
	}
	for _, count := range []int{-1, 0, 3, 6, 65, 128} {
		if validRF3ExecutionLanes(count) {
			t.Fatalf("invalid lane count %d accepted", count)
		}
	}
}

func TestRF3MultiGroupServingLimitsCoverManifestBound(t *testing.T) {
	for _, groups := range []int{1, 2, maxRF3ManifestGroups} {
		registry, err := raftserve.NewRegistry(rf3RegistryLimitsForGroups(groups))
		if err != nil {
			t.Fatalf("groups=%d registry limits: %v", groups, err)
		}
		lanes, err := registry.NewExecutionLanes(rf3DefaultExecutionLanes, rf3HostLimitsForGroups(groups))
		if err != nil {
			t.Fatalf("groups=%d lane limits: %v", groups, err)
		}
		if err := lanes.Close(); err != nil {
			t.Fatal(err)
		}
		if err := registry.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestValidateRF3Addresses(t *testing.T) {
	valid := serveRF3TestManifest()
	if err := validateRF3Addresses(valid); err != nil {
		t.Fatalf("valid addresses: %v", err)
	}
	wildcard := valid
	wildcard.Listeners.Peer = ":17400"
	wildcard.Listeners.Native = "[::]:17500"
	wildcard.Listeners.Control = ":17700"
	if err := validateRF3Addresses(wildcard); err != nil {
		t.Fatalf("valid wildcard listeners: %v", err)
	}
	withTarget := valid
	withTarget.EnrolledTarget = &rf3ManifestEnrolledTarget{
		MemberID: 4, NodeID: rafttransport.NodeID{4}, StoreID: [16]byte{5}, NodeIncarnation: 6,
		PeerAddress: "member-4.internal:17400", NativeAddress: "member-4.internal:17500",
		SnapshotAddress: "member-4.internal:17600", ControlAddress: "member-4.internal:17700",
	}
	if err := validateRF3Addresses(withTarget); err != nil {
		t.Fatalf("valid enrolled target addresses: %v", err)
	}

	tests := []struct {
		name   string
		mutate func(*rf3Manifest)
	}{
		{"same_listeners", func(manifest *rf3Manifest) { manifest.Listeners.Native = manifest.Listeners.Peer }},
		{"same_control_listener", func(manifest *rf3Manifest) { manifest.Listeners.Control = manifest.Listeners.Peer }},
		{"peer_listener_missing_port", func(manifest *rf3Manifest) { manifest.Listeners.Peer = "127.0.0.1" }},
		{"native_listener_zero_port", func(manifest *rf3Manifest) { manifest.Listeners.Native = "127.0.0.1:0" }},
		{"control_listener_zero_port", func(manifest *rf3Manifest) { manifest.Listeners.Control = "127.0.0.1:0" }},
		{"listener_port_overflow", func(manifest *rf3Manifest) { manifest.Listeners.Peer = "127.0.0.1:65536" }},
		{"listener_nonnumeric_port", func(manifest *rf3Manifest) { manifest.Listeners.Peer = "127.0.0.1:http" }},
		{"member_missing_host", func(manifest *rf3Manifest) { manifest.Members[1].PeerAddress = ":17401" }},
		{"member_missing_port", func(manifest *rf3Manifest) { manifest.Members[1].PeerAddress = "member-2.internal" }},
		{"member_zero_port", func(manifest *rf3Manifest) { manifest.Members[1].PeerAddress = "member-2.internal:0" }},
		{"target_missing_host", func(manifest *rf3Manifest) {
			manifest.EnrolledTarget = &rf3ManifestEnrolledTarget{
				MemberID: 4, NodeID: rafttransport.NodeID{4}, PeerAddress: ":17400",
				NativeAddress: "member-4.internal:17500", SnapshotAddress: "member-4.internal:17600",
				ControlAddress: "member-4.internal:17700",
			}
		}},
		{"target_control_zero_port", func(manifest *rf3Manifest) {
			manifest.EnrolledTarget = &rf3ManifestEnrolledTarget{
				MemberID: 4, NodeID: rafttransport.NodeID{4}, PeerAddress: "member-4.internal:17400",
				NativeAddress: "member-4.internal:17500", SnapshotAddress: "member-4.internal:17600",
				ControlAddress: "member-4.internal:0",
			}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			manifest := valid
			tc.mutate(&manifest)
			if err := validateRF3Addresses(manifest); !errors.Is(err, errRF3Serving) {
				t.Fatalf("validation error = %v, want errRF3Serving", err)
			}
		})
	}
}

func TestBuildRF3RosterReconstructsEnrolledTransitionCuts(t *testing.T) {
	manifest := serveRF3TestManifest()
	manifest.EnrolledTarget = serveRF3TestEnrolledTarget()
	group := serveRF3TestGroup()
	tests := []struct {
		name        string
		conf        *pb.ConfState
		local       uint64
		roles       []rafttransport.MemberRole
		serveNative bool
	}{
		{"stable", &pb.ConfState{Voters: []uint64{1, 2, 3}}, 2,
			[]rafttransport.MemberRole{rafttransport.MemberVoter, rafttransport.MemberVoter, rafttransport.MemberVoter, rafttransport.MemberEnrolled}, true},
		{"learner", &pb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4}}, 4,
			[]rafttransport.MemberRole{rafttransport.MemberVoter, rafttransport.MemberVoter, rafttransport.MemberVoter, rafttransport.MemberLearner}, true},
		{"promoted_rf4", &pb.ConfState{Voters: []uint64{1, 2, 3, 4}}, 4,
			[]rafttransport.MemberRole{rafttransport.MemberVoter, rafttransport.MemberVoter, rafttransport.MemberVoter, rafttransport.MemberVoter}, true},
		{"promoted_rf4_original", &pb.ConfState{Voters: []uint64{1, 2, 3, 4}}, 2,
			[]rafttransport.MemberRole{rafttransport.MemberVoter, rafttransport.MemberVoter, rafttransport.MemberVoter, rafttransport.MemberVoter}, true},
		{"final_rf3", &pb.ConfState{Voters: []uint64{2, 3, 4}}, 4,
			[]rafttransport.MemberRole{rafttransport.MemberEnrolled, rafttransport.MemberVoter, rafttransport.MemberVoter, rafttransport.MemberVoter}, true},
		{"removed_local", &pb.ConfState{Voters: []uint64{2, 3, 4}}, 1,
			[]rafttransport.MemberRole{rafttransport.MemberEnrolled, rafttransport.MemberVoter, rafttransport.MemberVoter, rafttransport.MemberVoter}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			publication := raftmodel.Publication{ReplicaSetVersion: 9, ConfState: tc.conf}
			members, remote, dial, serveNative, err := buildRF3Roster(manifest, group, tc.local, publication)
			if err != nil {
				t.Fatal(err)
			}
			if len(members) != rf3ManifestMembers+1 || len(remote) != rf3ManifestMembers ||
				dial == nil || serveNative != tc.serveNative {
				t.Fatalf("members=%d remote=%d dial-nil=%t native=%t", len(members), len(remote), dial == nil, serveNative)
			}
			for index, member := range members {
				if member.Group != group || member.ReplicaSetVersion != publication.ReplicaSetVersion ||
					member.MemberID != uint64(index+1) || member.Role != tc.roles[index] {
					t.Fatalf("member %d = %+v, role=%v", index, member, tc.roles[index])
				}
			}
			registry, err := rafttransport.NewStaticRegistry(
				members[tc.local-1].Node, members,
				rafttransport.Limits{MaxGroups: 1, MaxMembers: len(members)},
			)
			if err != nil {
				t.Fatalf("reconstruct registry: %v", err)
			}
			if local, err := registry.LocalMember(group); err != nil || local != tc.local {
				t.Fatalf("local member = %d, err=%v", local, err)
			}
			if _, err := dial(context.Background(), rafttransport.NodeID{0xff}); !errors.Is(err, rafttransport.ErrNodeNotFound) {
				t.Fatalf("unknown-node dial error = %v, want ErrNodeNotFound", err)
			}
		})
	}
}

func TestRF3NativeServingAuthorityActivatesTargetOnlyAtFinalOwnedRF3(t *testing.T) {
	manifest := serveRF3TestManifest()
	for index := range manifest.Members {
		manifest.Members[index].StoreID = [16]byte{byte(index + 1)}
	}
	manifest.EnrolledTarget = serveRF3TestEnrolledTarget()
	group := serveRF3TestGroup()
	grant := rf3MembershipGrantFixture(manifest, group, 9)
	members := rf3GrantTransportMembers(
		manifest, group, 10, rafttransport.MemberLearner,
	)
	registry, err := rafttransport.NewStaticRegistry(
		manifest.EnrolledTarget.NodeID, members,
		rafttransport.Limits{MaxGroups: 1, MaxMembers: len(members)},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err = registry.InstallTransitionGrant(grant); err != nil {
		t.Fatal(err)
	}
	authority := rf3CommandAuthority()
	base := clusterdriver.ReplicatedShardStoreIdentity{Binding: clusterdriver.ReplicatedShardStoreBinding{
		ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation,
		TopologyRecoveryEpoch: group.TopologyRecoveryEpoch,
		Distribution:          string(gateway.ReplicatedCatalogDistribution), Shard: string(gateway.ReplicatedCatalogShard), AllocationGeneration: 23,
		ShardIncarnation: group.ShardIncarnation, GroupID: group.GroupID,
		MemberID: manifest.EnrolledTarget.MemberID, StoreID: manifest.EnrolledTarget.StoreID,
		Authority: authority,
	}}
	base.UserTable = gateway.ReplicatedCatalogTable
	state := raftservice.ServingState{
		Identity: raftmember.RuntimeIdentity{
			Group: group, Distribution: base.Binding.Distribution, Shard: base.Binding.Shard,
			AllocationGeneration: base.Binding.AllocationGeneration,
			MemberID:             base.Binding.MemberID, StoreID: base.Binding.StoreID,
			NodeIncarnation: 1, RelationManifestDigest: [32]byte{1},
		},
		Command: raftservice.CommandFence{
			ReplicaSetVersion: 10, ActivePolicyGeneration: authority.ActivePolicyGeneration,
			ProtectionEpoch: authority.ProtectionEpoch, OwnershipEpoch: authority.OwnershipEpoch,
			SchemaGeneration: authority.SchemaGeneration, RelationManifestDigest: [32]byte{1},
			RoutingVersion: authority.RoutingVersion, RouteGeneration: authority.RouteGeneration,
		},
	}
	serving := rf3NativeServingAuthority(registry, manifest, group, base)
	if serving(state) {
		t.Fatal("learner served native traffic")
	}
	membershipServing := rf3NativeMoveAuthority(registry, manifest, group, base)
	catalogProbe := shardservice.ReplicatedRequest{Operation: shardservice.ReplicatedProbe,
		Capability: serviceauthz.CapabilityTopology, Fence: shardservice.ReplicatedFence{Group: group,
			AllocationGeneration: base.Binding.AllocationGeneration, Command: state.Command}}
	if membershipServing(state, &catalogProbe) {
		t.Fatal("unpromoted learner served catalog control")
	}
	if err = registry.PublishCommittedAuthority(group, 11,
		&pb.ConfState{Voters: []uint64{1, 2, 3, 4}}); err != nil {
		t.Fatal(err)
	}
	state.Command.ReplicaSetVersion = 11
	// The committed RF4 cut must keep every original voter on the ordinary
	// serving path while the promoted replacement remains limited to its move
	// authority. Exercise the exact original identities rather than checking
	// only the target's transitional predicate below.
	for _, member := range manifest.Members {
		originalBase := base
		originalBase.Binding.MemberID = member.MemberID
		originalBase.Binding.StoreID = member.StoreID
		if originalBase.Binding.StoreID == ([16]byte{}) {
			t.Fatalf("original voter %d has zero store identity", member.MemberID)
		}
		originalState := state
		originalState.Identity.MemberID = member.MemberID
		originalState.Identity.StoreID = member.StoreID
		if !rf3NativeServingAuthority(registry, manifest, group, originalBase)(originalState) {
			t.Fatalf("original voter %d lost ordinary serving authority during RF4", member.MemberID)
		}
	}
	request := shardservice.ReplicatedRequest{Operation: shardservice.ReplicatedMembership,
		Capability: serviceauthz.CapabilityMembership,
		Fence: shardservice.ReplicatedFence{Group: group,
			AllocationGeneration: base.Binding.AllocationGeneration},
		Membership: shardservice.ReplicatedMembershipRequest{
			Kind: raftservice.MembershipRemoveVoter, TransitionID: grant.TransitionID,
			MetadataEpoch: grant.MetadataEpoch, CatalogGeneration: grant.CatalogGeneration,
			ExpectedReplicaSetVersion: 11, SourceMember: grant.SourceMember,
			TargetMember: grant.TargetMember,
		}}
	if !membershipServing(state, &request) {
		t.Fatal("exact authenticated RF4 membership request rejected")
	}
	if !membershipServing(state, &catalogProbe) {
		t.Fatal("promoted catalog target cannot discover its own move journal")
	}
	membershipProbe := catalogProbe
	membershipProbe.Capability = serviceauthz.CapabilityMembership
	if !membershipServing(state, &membershipProbe) {
		t.Fatal("promoted target cannot discover its exact membership authority")
	}
	catalogRead := catalogProbe
	catalogRead.Operation, catalogRead.Relation = shardservice.ReplicatedReadLeader, 1
	if !membershipServing(state, &catalogRead) {
		t.Fatal("promoted target cannot read its catalog move journal")
	}
	for name, mutate := range map[string]func(*shardservice.ReplicatedRequest){
		"public read":    func(r *shardservice.ReplicatedRequest) { r.Capability = serviceauthz.CapabilityDataRead },
		"public write":   func(r *shardservice.ReplicatedRequest) { r.Capability = serviceauthz.CapabilityDataWrite },
		"other relation": func(r *shardservice.ReplicatedRequest) { r.Relation = 2 },
		"follower read":  func(r *shardservice.ReplicatedRequest) { r.Operation = shardservice.ReplicatedReadFollower },
		"group":          func(r *shardservice.ReplicatedRequest) { r.Fence.Group.GroupID[0]++ },
		"allocation":     func(r *shardservice.ReplicatedRequest) { r.Fence.AllocationGeneration++ },
		"invalid proposal": func(r *shardservice.ReplicatedRequest) {
			r.Operation, r.Command = shardservice.ReplicatedPropose, []byte("not a catalog command")
		},
	} {
		t.Run("catalog/"+name, func(t *testing.T) {
			candidate := catalogRead
			mutate(&candidate)
			if membershipServing(state, &candidate) {
				t.Fatal("move authority admitted unrelated catalog/data access")
			}
		})
	}
	for name, mutate := range map[string]func(*clusterdriver.ReplicatedShardStoreIdentity){
		"distribution": func(b *clusterdriver.ReplicatedShardStoreIdentity) { b.Binding.Distribution = "data" },
		"shard":        func(b *clusterdriver.ReplicatedShardStoreIdentity) { b.Binding.Shard = "other" },
		"table":        func(b *clusterdriver.ReplicatedShardStoreIdentity) { b.UserTable = "orders" },
	} {
		t.Run("noncatalog/"+name, func(t *testing.T) {
			candidate := base
			mutate(&candidate)
			if rf3NativeMoveAuthority(registry, manifest, group, candidate)(state, &catalogProbe) {
				t.Fatal("catalog exception admitted a different relation identity")
			}
		})
	}
	missingGrant, err := rafttransport.NewStaticRegistry(manifest.EnrolledTarget.NodeID,
		rf3GrantTransportMembers(manifest, group, 11, rafttransport.MemberVoter),
		rafttransport.Limits{MaxGroups: 1, MaxMembers: 4})
	if err != nil {
		t.Fatal(err)
	}
	if rf3NativeMoveAuthority(missingGrant, manifest, group, base)(state, &catalogProbe) {
		t.Fatal("catalog exception admitted a target without its exact move grant")
	}
	for name, mutate := range map[string]func(*shardservice.ReplicatedRequest){
		"data operation":  func(r *shardservice.ReplicatedRequest) { r.Operation = shardservice.ReplicatedProbe },
		"data capability": func(r *shardservice.ReplicatedRequest) { r.Capability = serviceauthz.CapabilityDataWrite },
		"stale rsv": func(r *shardservice.ReplicatedRequest) {
			r.Membership.ExpectedReplicaSetVersion--
		},
		"wrong transition": func(r *shardservice.ReplicatedRequest) { r.Membership.TransitionID[0]++ },
		"wrong metadata":   func(r *shardservice.ReplicatedRequest) { r.Membership.MetadataEpoch++ },
		"wrong catalog":    func(r *shardservice.ReplicatedRequest) { r.Membership.CatalogGeneration++ },
		"wrong source":     func(r *shardservice.ReplicatedRequest) { r.Membership.SourceMember++ },
		"wrong target":     func(r *shardservice.ReplicatedRequest) { r.Membership.TargetMember++ },
	} {
		t.Run(name, func(t *testing.T) {
			candidate := request
			mutate(&candidate)
			if membershipServing(state, &candidate) {
				t.Fatal("mismatched RF4 membership request admitted")
			}
		})
	}
	state.Command.OwnershipEpoch++
	state.Command.RoutingVersion++
	state.Command.RouteGeneration++
	if serving(state) {
		t.Fatal("target served during RF4 despite owned routing cut")
	}
	if err = registry.PublishCommittedAuthority(group, 12,
		&pb.ConfState{Voters: []uint64{2, 3, 4}}); err != nil {
		t.Fatal(err)
	}
	state.Command.ReplicaSetVersion = 12
	if membershipServing(state, &catalogProbe) {
		t.Fatal("move exception remained active after final RF3")
	}
	if !serving(state) {
		t.Fatal("target did not activate at final owned RF3")
	}
	state.Command.ReplicaSetVersion = 11
	if serving(state) {
		t.Fatal("stale pre-remove fence reactivated target")
	}
}

func TestBuildRF3RosterRequiresExactEnrolledTransitionCut(t *testing.T) {
	base := serveRF3TestManifest()
	withTarget := base
	withTarget.EnrolledTarget = serveRF3TestEnrolledTarget()
	group := serveRF3TestGroup()
	stable := serveRF3Publication(1, 2, 3)
	members, remote, _, serveNative, err := buildRF3Roster(base, group, 2, stable)
	if err != nil || len(members) != rf3ManifestMembers || len(remote) != rf3ManifestMembers-1 || !serveNative {
		t.Fatalf("plain stable RF3: members=%d remote=%d native=%t err=%v", len(members), len(remote), serveNative, err)
	}

	tests := []struct {
		name        string
		manifest    rf3Manifest
		publication raftmodel.Publication
		local       uint64
	}{
		{"zero_version", withTarget, raftmodel.Publication{ConfState: stable.ConfState}, 2},
		{"nil_conf_state", withTarget, raftmodel.Publication{ReplicaSetVersion: 9}, 2},
		{"rf2", withTarget, serveRF3Publication(1, 2), 2},
		{"rf4_without_target", base, serveRF3Publication(1, 2, 3, 4), 2},
		{"learner_without_target", base, raftmodel.Publication{ReplicaSetVersion: 9, ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4}}}, 2},
		{"unknown_learner", withTarget, raftmodel.Publication{ReplicaSetVersion: 9, ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{5}}}, 2},
		{"two_learners", withTarget, raftmodel.Publication{ReplicaSetVersion: 9, ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4, 5}}}, 2},
		{"unknown_final_voter", withTarget, serveRF3Publication(2, 4, 5), 2},
		{"joint_outgoing", withTarget, raftmodel.Publication{ReplicaSetVersion: 9, ConfState: &pb.ConfState{Voters: []uint64{1, 2, 4}, VotersOutgoing: []uint64{1, 2, 3}}}, 2},
		{"joint_learner_next", withTarget, raftmodel.Publication{ReplicaSetVersion: 9, ConfState: &pb.ConfState{Voters: []uint64{1, 2, 4}, VotersOutgoing: []uint64{1, 2, 3}, LearnersNext: []uint64{4}}}, 2},
		{"joint_auto_leave", withTarget, raftmodel.Publication{ReplicaSetVersion: 9, ConfState: &pb.ConfState{Voters: []uint64{1, 2, 4}, VotersOutgoing: []uint64{1, 2, 3}, AutoLeave: proto.Bool(true)}}, 2},
		{"unsorted_voters", withTarget, serveRF3Publication(1, 3, 2), 2},
		{"retained_member_absent", withTarget, stable, 5},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, _, _, err := buildRF3Roster(tc.manifest, group, tc.local, tc.publication); !errors.Is(err, errRF3Serving) {
				t.Fatalf("build error = %v, want errRF3Serving", err)
			}
		})
	}

	badManifest := withTarget
	badManifest.Members[2].MemberID = 5
	if _, _, _, _, err := buildRF3Roster(badManifest, group, 2, stable); !errors.Is(err, errRF3Serving) {
		t.Fatalf("manifest mismatch error = %v, want errRF3Serving", err)
	}
}

func TestLoadRF3WALKeyExactBoundAndCallerClearing(t *testing.T) {
	directory := t.TempDir()
	material := make([]byte, 32)
	for index := range material {
		material[index] = byte(index + 1)
	}
	path := filepath.Join(directory, "wal.key")
	if err := os.WriteFile(path, material, 0o600); err != nil {
		t.Fatal(err)
	}
	key, err := loadRF3WALKey("key-1", path)
	if err != nil {
		t.Fatal(err)
	}
	if key.ID != "key-1" || key.Wrapped != nil || string(key.Material[:]) != string(material) {
		t.Fatalf("loaded key ID=%q wrapped=%v material=%x", key.ID, key.Wrapped, key.Material)
	}
	// The returned fixed array owns its copy; changing the source file cannot
	// change live key material. The serving caller is responsible for clearing
	// this final owned copy after raftstore.Open.
	if err := os.WriteFile(path, make([]byte, 32), 0o600); err != nil {
		t.Fatal(err)
	}
	if string(key.Material[:]) != string(material) {
		t.Fatal("loaded key aliases file/read scratch")
	}
	clear(key.Material[:])
	if key.Material != ([32]byte{}) {
		t.Fatalf("caller clear retained material %x", key.Material)
	}

	maximumID := strings.Repeat("k", raftstore.MaxKeyIDBytes)
	if _, err := loadRF3WALKey(maximumID, path); err != nil {
		t.Fatalf("maximum key ID: %v", err)
	}
	for name, id := range map[string]string{
		"empty_id":    "",
		"oversize_id": strings.Repeat("k", raftstore.MaxKeyIDBytes+1),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := loadRF3WALKey(id, path); !errors.Is(err, errRF3Serving) {
				t.Fatalf("load error = %v, want errRF3Serving", err)
			}
		})
	}
	for _, size := range []int{0, 31, 33} {
		t.Run("material_bytes_"+strconv.Itoa(size), func(t *testing.T) {
			candidate := filepath.Join(directory, "key-"+strconv.Itoa(size))
			if err := os.WriteFile(candidate, make([]byte, size), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := loadRF3WALKey("key-1", candidate); !errors.Is(err, errRF3Serving) {
				t.Fatalf("load %d bytes error = %v, want errRF3Serving", size, err)
			}
		})
	}
	if _, err := loadRF3WALKey("key-1", filepath.Join(directory, "missing")); !errors.Is(err, errRF3Serving) {
		t.Fatalf("missing key error = %v, want errRF3Serving", err)
	}
}

func TestRF3DerivedGroupWALAndCommandIdentities(t *testing.T) {
	binding := clusterdriver.ReplicatedShardStoreBinding{
		ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2},
		TopologyRecoveryEpoch: 3, Distribution: "orders", Shard: "0000-ffff",
		AllocationGeneration: 4, ShardIncarnation: [16]byte{5}, GroupID: [16]byte{6},
		MemberID: 2, StoreID: [16]byte{7},
		Authority: clusterdriver.ReplicatedAuthorityProfile{
			ActivePolicyGeneration: 8, ProtectionEpoch: 9, OwnershipEpoch: 10,
			SchemaGeneration: 11, RoutingVersion: 12, RouteGeneration: 13,
		},
	}
	wantGroup := raftmember.GroupKey{
		ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
		ShardIncarnation:      binding.ShardIncarnation, GroupID: binding.GroupID,
	}
	if got := groupFromBinding(binding); got != wantGroup {
		t.Fatalf("group = %+v, want %+v", got, wantGroup)
	}
	wantWAL := raftstore.Identity{
		ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
		Distribution: binding.Distribution, Shard: binding.Shard,
		AllocationGeneration: binding.AllocationGeneration,
		ShardIncarnation:     binding.ShardIncarnation, GroupID: binding.GroupID,
		MemberID: binding.MemberID, StoreID: binding.StoreID,
	}
	if got := walIdentityFromBinding(binding); got != wantWAL {
		t.Fatalf("WAL identity = %+v, want %+v", got, wantWAL)
	}

	runtimeIdentity := raftmember.RuntimeIdentity{RelationManifestDigest: [32]byte{14}}
	wantFence := raftservice.CommandFence{
		ReplicaSetVersion:      15,
		ActivePolicyGeneration: binding.Authority.ActivePolicyGeneration,
		ProtectionEpoch:        binding.Authority.ProtectionEpoch,
		OwnershipEpoch:         binding.Authority.OwnershipEpoch,
		SchemaGeneration:       binding.Authority.SchemaGeneration,
		RelationManifestDigest: runtimeIdentity.RelationManifestDigest,
		RoutingVersion:         binding.Authority.RoutingVersion,
		RouteGeneration:        binding.Authority.RouteGeneration,
	}
	if got := commandFenceFromPublication(binding.Authority, runtimeIdentity, 15); got != wantFence || !got.Valid() {
		t.Fatalf("command fence = %+v, want valid %+v", got, wantFence)
	}
}

func TestRF3TransportCarriesMaximumValidFrameWithoutRetainingItWarm(t *testing.T) {
	peers := []rafttransport.NodeID{{1}, {2}}
	options := rf3TransportOptions(peers, func() time.Time { return time.Now().Add(time.Second) })
	wireMaximum := rafttransport.StreamRecordHeaderBytes + rafttransport.MaxFrameBytes
	if options.Coalesce.MaxBytes < wireMaximum {
		t.Fatalf("coalesce bytes = %d, below maximum wire frame %d", options.Coalesce.MaxBytes, wireMaximum)
	}
	// MaxFrameBytes is just above 16 MiB, so its power-of-two owned capacity is
	// 32 MiB. Both followers must be able to retain one independently.
	if options.Queue.PerPeerBytes < 32<<20 ||
		options.Queue.GlobalBytes < int64(len(peers))*options.Queue.PerPeerBytes {
		t.Fatalf("queue bytes = per-peer %d global %d", options.Queue.PerPeerBytes, options.Queue.GlobalBytes)
	}
	if options.Coalesce.RetainedBytes != rafttransport.DefaultRetainedFrameBytes ||
		options.RetainedFrameBytes != rafttransport.DefaultRetainedFrameBytes {
		t.Fatalf("one-off maximum frame would remain warm: %+v", options.Coalesce)
	}
}

func serveRF3Publication(voters ...uint64) raftmodel.Publication {
	return raftmodel.Publication{
		ReplicaSetVersion: 9,
		ConfState:         &pb.ConfState{Voters: voters},
	}
}

func serveRF3TestManifest() rf3Manifest {
	return rf3Manifest{
		Listeners: rf3ManifestListeners{
			Peer: "127.0.0.1:17400", Native: "127.0.0.1:17500",
			Snapshot: "127.0.0.1:17600", Control: "127.0.0.1:17700",
		},
		Members: [rf3ManifestMembers]rf3ManifestMember{
			{MemberID: 1, NodeID: rafttransport.NodeID{1}, PeerAddress: "member-1.internal:17400"},
			{MemberID: 2, NodeID: rafttransport.NodeID{2}, PeerAddress: "member-2.internal:17400"},
			{MemberID: 3, NodeID: rafttransport.NodeID{3}, PeerAddress: "member-3.internal:17400"},
		},
	}
}

func TestBuildRF1RosterIsExplicitlyDevelopmentOnly(t *testing.T) {
	manifest := serveRF3TestManifest()
	manifest.DevelopmentOnly = true
	manifest.MemberCount = 1
	group := serveRF3TestGroup()
	roster, remote, _, native, err := buildRF3Roster(manifest, group, 1, serveRF3Publication(1))
	if err != nil || len(roster) != 1 || len(remote) != 0 || !native {
		t.Fatalf("RF1 roster=%+v remote=%+v native=%v err=%v", roster, remote, native, err)
	}
	manifest.DevelopmentOnly = false
	if _, _, _, _, err = buildRF3Roster(manifest, group, 1, serveRF3Publication(1)); !errors.Is(err, errRF3Serving) {
		t.Fatalf("unmarked RF1 error = %v", err)
	}
}

func serveRF3TestEnrolledTarget() *rf3ManifestEnrolledTarget {
	return &rf3ManifestEnrolledTarget{
		MemberID: 4, NodeID: rafttransport.NodeID{4}, StoreID: [16]byte{5}, NodeIncarnation: 6,
		PeerAddress:   "member-4.internal:17400",
		NativeAddress: "member-4.internal:17500", SnapshotAddress: "member-4.internal:17600",
		ControlAddress: "member-4.internal:17700",
	}
}

func serveRF3TestGroup() raftmember.GroupKey {
	return raftmember.GroupKey{
		ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2},
		TopologyRecoveryEpoch: 3, ShardIncarnation: [16]byte{4}, GroupID: [16]byte{5},
	}
}
