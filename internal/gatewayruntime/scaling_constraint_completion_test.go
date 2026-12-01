package gatewayruntime

import (
	"context"
	"encoding/hex"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clustercontrol"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicacontrol"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/scaling"
)

// scalingConstraintDirectory is a single-intent directory whose writes are
// checked against the durable intent grammar.
type scalingConstraintDirectory struct {
	gateway.DirectoryReader
	gateway.DirectoryWriter
	t      *testing.T
	nodes  []gateway.NodeRecord
	intent gateway.ScalingIntent
	rows   []gateway.GroupEnrollmentIntent
	writes int
}

func (directory *scalingConstraintDirectory) ListNodes(context.Context) ([]gateway.NodeRecord, error) {
	return slices.Clone(directory.nodes), nil
}

func (directory *scalingConstraintDirectory) ReadNode(_ context.Context, node rafttransport.NodeID, incarnation uint64) (gateway.NodeRecord, error) {
	for _, record := range directory.nodes {
		if record.NodeID == node && record.Incarnation == incarnation {
			return record, nil
		}
	}
	return gateway.NodeRecord{}, gateway.ErrScalingNodeMissing
}

func (directory *scalingConstraintDirectory) ListScalingIntents(context.Context) ([]gateway.ScalingIntent, error) {
	return []gateway.ScalingIntent{directory.intent}, nil
}

func (directory *scalingConstraintDirectory) ListScalingTerminalIntents(context.Context) ([]gateway.ScalingIntent, error) {
	return nil, nil
}

func (directory *scalingConstraintDirectory) ReadScalingIntent(context.Context, [32]byte) (gateway.ScalingIntent, error) {
	return directory.intent, nil
}

func (directory *scalingConstraintDirectory) ListEnrollmentIntents(context.Context, raftmember.GroupKey) ([]gateway.GroupEnrollmentIntent, error) {
	return slices.Clone(directory.rows), nil
}

func (directory *scalingConstraintDirectory) ScanNodeReferences(_ context.Context, node rafttransport.NodeID, incarnation uint64) (gateway.NodeReferenceEvidence, error) {
	// The retiring node still serves its replica: retirement is not proven.
	return gateway.NodeReferenceEvidence{NodeID: node, Incarnation: incarnation,
		CatalogGeneration: directory.intent.CatalogGeneration, DirectoryRevision: 1,
		ServingReplicas: 1, Digest: replication.Digest{1}}, nil
}

func (directory *scalingConstraintDirectory) PutScalingIntent(_ context.Context, next gateway.ScalingIntent, expected uint64) error {
	if directory.intent.Revision != expected || next.Revision != expected+1 {
		return gateway.ErrScalingRevision
	}
	if !next.Valid() {
		directory.t.Fatalf("controller wrote an invalid durable intent: %+v", next)
	}
	directory.intent = next
	directory.writes++
	return nil
}

// scalingConstraintFixture builds one RF3 route on three storage nodes plus a
// fourth Active storage node. domains[i] is the failure-domain label of node
// i (the three replicas, then the fourth node).
func scalingConstraintFixture(t *testing.T, domains [4]string, fourthUsed uint64) (*gateway.Snapshot, []gateway.NodeRecord, gateway.ReplicatedRoute) {
	t.Helper()
	snapshot := catalogRouteSeedSnapshot(t, 2, "127.0.0.1:7101")
	route, ok := snapshot.ReplicatedRouteAt(0, nil)
	if !ok || snapshot.ReplicatedRouteCount() != 1 {
		t.Fatal("fixture must have exactly one route")
	}
	nodes := make([]gateway.NodeRecord, 0, gateway.ServingReplicaCount+1)
	for ordinal, replica := range route.Replicas {
		nodes = append(nodes, gateway.NodeRecord{
			NodeID: replica.Node, Incarnation: replica.NodeIncarnation,
			ServiceKeyDigest: [32]byte{replica.Node[0]},
			DataEndpoint:     distribution.EndpointID(replica.Endpoint), DataAddress: replica.DataAddress,
			NativeEndpoint: distribution.EndpointID(replica.NativeEndpoint), NativeAddress: replica.Address,
			ControlEndpoint: distribution.EndpointID(replica.ControlEndpoint), ControlAddress: replica.ControlAddress,
			FailureDomain: domains[ordinal], Roles: gateway.NodeRoleStorage,
			Capacity:          autosplit.CapacityVector{autosplit.ResourceLiveBytes: 1000},
			Used:              autosplit.CapacityVector{autosplit.ResourceLiveBytes: 500},
			MigrationCapacity: 1000, MaxReceives: 1, Lifecycle: gateway.NodeActive,
			Revision: 1, CatalogGeneration: snapshot.Generation(),
		})
	}
	fourth := nodes[0]
	fourth.NodeID, fourth.Incarnation = rafttransport.NodeID{4}, 24
	fourth.ServiceKeyDigest = [32]byte{4}
	fourth.DataEndpoint, fourth.DataAddress = "four", "127.0.0.1:7004"
	fourth.NativeEndpoint, fourth.NativeAddress = "four-native", "127.0.0.1:7104"
	fourth.ControlEndpoint, fourth.ControlAddress = "four-control", "127.0.0.1:7204"
	fourth.FailureDomain = domains[3]
	fourth.Used = autosplit.CapacityVector{autosplit.ResourceLiveBytes: fourthUsed}
	nodes = append(nodes, fourth)
	return snapshot, nodes, route
}

func scalingConstraintCapacity(t *testing.T, snapshot *gateway.Snapshot, nodes []gateway.NodeRecord, route gateway.ReplicatedRoute) scalingBudgetCapacityFunc {
	return func(_ context.Context, nodeID rafttransport.NodeID, request replicacontrol.CapacityRequest) (replicacontrol.CapacityObservation, error) {
		for ordinal, replica := range route.Replicas {
			if replica.Node != nodeID || replica.Member != request.TargetMember || request.Group != route.Group {
				continue
			}
			node := nodes[ordinal]
			return replicacontrol.CapacityObservation{
				Request: request, CatalogGeneration: snapshot.Generation(), Applied: 1, SourceRevision: 1,
				Identity: raftmember.RuntimeIdentity{Group: route.Group, MemberID: replica.Member,
					AllocationGeneration: route.AllocationGeneration, StoreID: replica.StoreID,
					NodeIncarnation: replica.NodeIncarnation},
				Demand: autosplit.CapacityVector{autosplit.ResourceLiveBytes: 100}, MigrationBytes: 100,
				DemandKind: replicacontrol.CapacityDemandMeasured,
				Node: replicacontrol.NodeCapacity{NodeID: nodeID, NodeIncarnation: node.Incarnation, Revision: node.Revision,
					Capacity: node.Capacity, Used: node.Used, MigrationCapacity: node.MigrationCapacity, MaxReceives: node.MaxReceives},
			}, nil
		}
		t.Fatalf("unexpected capacity request: node=%x request=%+v", nodeID, request)
		return replicacontrol.CapacityObservation{}, replicacontrol.ErrCapacityUnavailable
	}
}

func scalingConstraintIntent(snapshot *gateway.Snapshot, request gateway.ScalingIntentRequest) gateway.ScalingIntent {
	return gateway.ScalingIntent{ID: request.ID(), Request: request, CatalogGeneration: snapshot.Generation(),
		Revision: 1, DirectoryRevision: 1, State: gateway.ScalingRunning}
}

// A scale-out whose target shares a failure domain with existing replicas is
// a normal topology. RunPass must complete it and record which replicas no
// target could legally receive; status must say so as an advisory.
func TestScalingRunPassCompletesScaleOutIntoSharedFailureDomain(t *testing.T) {
	for _, scenario := range []struct {
		name       string
		domains    [4]string
		fourthUsed uint64
		unplaced   uint32
	}{
		// The target shares replica three's rack and is already balanced: the
		// two replicas whose group already uses that rack cannot move; the
		// third would not improve the objective.
		{name: "partial", domains: [4]string{"rack-a", "rack-b", "rack-c", "rack-c"}, fourthUsed: 500, unplaced: 2},
		// Two replicas share a rack with each other and with the empty target:
		// no replica can legally move, so the target receives nothing.
		{name: "target_receives_nothing", domains: [4]string{"rack-a", "rack-a", "rack-c", "rack-a"}, fourthUsed: 0, unplaced: 3},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			snapshot, nodes, route := scalingConstraintFixture(t, scenario.domains, scenario.fourthUsed)
			target := nodes[gateway.ServingReplicaCount]
			request := gateway.ScalingIntentRequest{Kind: gateway.ScalingScaleOut, RequestID: [32]byte{2},
				Targets:  []gateway.NodeReference{{NodeID: target.NodeID, Incarnation: target.Incarnation}},
				MaxMoves: 32, MaxMigrationBytes: 1 << 20}
			directory := &scalingConstraintDirectory{t: t, nodes: nodes, intent: scalingConstraintIntent(snapshot, request)}
			catalog := scalingEnrollmentCatalogFixture{snapshot: snapshot}
			controller := &ScalingController{directory: directory, writer: directory, catalog: catalog,
				capacity: scalingConstraintCapacity(t, snapshot, nodes, route)}
			pass, err := controller.RunPass(t.Context())
			if err != nil || pass.Completed != 1 || pass.Blocked != 0 || pass.Moves != 0 {
				t.Fatalf("pass=%+v err=%v intent=%+v", pass, err, directory.intent)
			}
			want := []gateway.ScalingUnplaced{{Code: scaling.BlockerFailureDomain, Replicas: scenario.unplaced}}
			if directory.intent.State != gateway.ScalingComplete || len(directory.intent.Blockers) != 0 ||
				!slices.Equal(directory.intent.Unplaced, want) {
				t.Fatalf("completed intent=%+v want unplaced %+v", directory.intent, want)
			}

			backend := &ScalingOperatorBackend{directory: directory, writer: directory, catalog: catalog}
			response := backend.observeOnce(t.Context(), clustercontrol.Response{Format: clustercontrol.Format,
				Op: clustercontrol.OpStatus, RequestID: strings.Repeat("ab", 32)}, directory.intent.ID)
			if !response.OK || response.State != "complete" || len(response.Blockers) != 0 || len(response.Advisories) != 1 {
				t.Fatalf("status response=%+v", response)
			}
			advisory := response.Advisories[0]
			if advisory.Code != "unplaced_failure_domain" || advisory.Replicas != scenario.unplaced ||
				!strings.Contains(advisory.Detail, "not movable to the requested target: failure-domain") {
				t.Fatalf("status advisory=%+v", advisory)
			}
			if _, err := clustercontrol.EncodeResponse(response); err != nil {
				t.Fatalf("status response is not encodable: %v", err)
			}
		})
	}
}

// Decommission must evacuate the retiring node. With no admissible target it
// stays running and blocked; the constraint is never an advisory outcome.
func TestScalingRunPassDecommissionWithoutAdmissibleTargetStaysBlocked(t *testing.T) {
	snapshot, nodes, route := scalingConstraintFixture(t, [4]string{"rack-a", "rack-b", "rack-c", "rack-b"}, 0)
	nodes[0].Lifecycle = gateway.NodeDraining
	request := gateway.ScalingIntentRequest{Kind: gateway.ScalingDecommission, RequestID: [32]byte{3},
		Drain:    gateway.NodeReference{NodeID: nodes[0].NodeID, Incarnation: nodes[0].Incarnation},
		MaxMoves: 32, MaxMigrationBytes: 1 << 20}
	directory := &scalingConstraintDirectory{t: t, nodes: nodes, intent: scalingConstraintIntent(snapshot, request)}
	controller := &ScalingController{directory: directory, writer: directory,
		catalog:  scalingEnrollmentCatalogFixture{snapshot: snapshot},
		capacity: scalingConstraintCapacity(t, snapshot, nodes, route)}
	for range 2 {
		pass, err := controller.RunPass(t.Context())
		if err != nil || pass.Completed != 0 || pass.Blocked != 1 || pass.Moves != 0 {
			t.Fatalf("pass=%+v err=%v intent=%+v", pass, err, directory.intent)
		}
	}
	// The retiring node's replica can go to neither a node that already
	// hosts the group nor the fourth node, which shares rack-b with one.
	found := false
	for _, blocker := range directory.intent.Blockers {
		found = found || blocker.Code == scaling.BlockerExistingMember || blocker.Code == scaling.BlockerFailureDomain
	}
	if directory.intent.State != gateway.ScalingRunning || len(directory.intent.Unplaced) != 0 || !found {
		t.Fatalf("impossible decommission did not stay blocked: %+v", directory.intent)
	}
}

func TestSharedFailureDomainJoinAdvisory(t *testing.T) {
	existing := []gateway.NodeRecord{
		{NodeID: rafttransport.NodeID{1}, FailureDomain: "rack-a", Roles: gateway.NodeRoleStorage, Lifecycle: gateway.NodeActive},
		{NodeID: rafttransport.NodeID{2}, FailureDomain: "rack-b", Roles: gateway.NodeRoleStorage, Lifecycle: gateway.NodeActive},
		{NodeID: rafttransport.NodeID{3}, FailureDomain: "rack-a", Roles: gateway.NodeRoleStorage, Lifecycle: gateway.NodeDecommissioned},
	}
	joining := gateway.NodeRecord{NodeID: rafttransport.NodeID{4}, FailureDomain: "rack-a", Roles: gateway.NodeRoleStorage, Lifecycle: gateway.NodeJoining}
	advisory, shared := sharedFailureDomainAdvisory(append(existing, joining), joining)
	if !shared || advisory.Code != "shared_failure_domain" || !strings.Contains(advisory.Detail, `"rack-a" is shared with 1 existing`) {
		t.Fatalf("shared advisory=%+v shared=%v", advisory, shared)
	}
	joining.FailureDomain = "rack-z"
	if advisory, shared := sharedFailureDomainAdvisory(append(existing, joining), joining); shared {
		t.Fatalf("distinct domain produced advisory %+v", advisory)
	}
}

// A status read during an active move names each enrollment row and its move.
// The rendered rows must pass the strict response grammar, or status would
// fail in exactly the phase it is meant to diagnose.
func TestScalingStatusListsActiveEnrollmentsInCanonicalResponse(t *testing.T) {
	snapshot, nodes, route := scalingConstraintFixture(t, [4]string{"rack-a", "rack-b", "rack-c", "rack-d"}, 0)
	target := nodes[gateway.ServingReplicaCount]
	request := gateway.ScalingIntentRequest{Kind: gateway.ScalingScaleOut, RequestID: [32]byte{4},
		Targets:  []gateway.NodeReference{{NodeID: target.NodeID, Incarnation: target.Incarnation}},
		MaxMoves: 32, MaxMigrationBytes: 1 << 20}
	intent := scalingConstraintIntent(snapshot, request)
	row := gateway.GroupEnrollmentIntent{Group: route.Group, ReplicaOrdinal: 2, State: gateway.EnrollmentMoving,
		Target:          gateway.ReplicaIdentity{Node: target.NodeID, NodeIncarnation: target.Incarnation},
		MoveOperationID: [32]byte{0x9a, 0x01}}
	row.IntentID = scalingEnrollmentID(intent.ID, row)
	directory := &scalingConstraintDirectory{t: t, nodes: nodes, intent: intent, rows: []gateway.GroupEnrollmentIntent{row}}
	backend := &ScalingOperatorBackend{directory: directory, writer: directory,
		catalog: scalingEnrollmentCatalogFixture{snapshot: snapshot}}
	response := backend.observeOnce(t.Context(), clustercontrol.Response{Format: clustercontrol.Format,
		Op: clustercontrol.OpStatus, RequestID: strings.Repeat("ab", 32)}, intent.ID)
	if !response.OK || response.Phase != "moving" || len(response.Enrollments) != 1 {
		t.Fatalf("status response=%+v", response)
	}
	enrollment := response.Enrollments[0]
	if enrollment.State != "moving" || enrollment.ReplicaOrdinal != 2 ||
		enrollment.TargetNodeID != nodeIDHex(target.NodeID) ||
		enrollment.Group != hex.EncodeToString(route.Group.GroupID[:]) ||
		enrollment.MoveOperationID != hex.EncodeToString(row.MoveOperationID[:]) {
		t.Fatalf("enrollment status=%+v", enrollment)
	}
	raw, err := clustercontrol.EncodeResponse(response)
	if err != nil {
		t.Fatalf("active-move status is not encodable: %v", err)
	}
	decoded, err := clustercontrol.DecodeResponse(raw)
	if err != nil || len(decoded.Enrollments) != 1 || decoded.Enrollments[0] != enrollment {
		t.Fatalf("decoded=%+v err=%v", decoded.Enrollments, err)
	}
}
