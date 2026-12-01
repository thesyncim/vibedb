package gateway

import (
	"context"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/rafttransport"
)

// A completed scale-out records the replicas it left in place. The record
// must survive the replicated authority's completion check and canonical
// re-encoding, or the controller's completion write would retry forever.
func TestReplicatedScalingCompletionRetainsUnplacedReplicas(t *testing.T) {
	ctx := context.Background()
	authority, _, current := newCatalogAuthorityFixture(t)
	nodeID := rafttransport.NodeID{0xd1}
	joining := scalingTestNodeRecord(nodeID, 1, NodeJoining, 1)
	if err := authority.PutNode(ctx, joining, 0); err != nil {
		t.Fatal(err)
	}
	request := ScalingIntentRequest{Kind: ScalingScaleOut, RequestID: [32]byte{0xd2},
		Targets: []NodeReference{{NodeID: nodeID, Incarnation: 1}}, MaxMoves: 4, MaxMigrationBytes: 1 << 20}
	intent := ScalingIntent{ID: request.ID(), Request: request, CatalogGeneration: current.Generation(),
		Revision: 1, DirectoryRevision: 1, State: ScalingReserved}
	if err := authority.PutScalingIntent(ctx, intent, 0); err != nil {
		t.Fatalf("reserve scale-out intent: %v", err)
	}
	running := intent
	running.State, running.Revision, running.DirectoryRevision = ScalingRunning, 2, 2
	if err := authority.PutScalingIntent(ctx, running, intent.Revision); err != nil {
		t.Fatalf("start scale-out intent: %v", err)
	}
	complete := running
	complete.State, complete.Revision, complete.DirectoryRevision = ScalingComplete, 3, 3
	complete.Unplaced = []ScalingUnplaced{{Code: "existing-member", Replicas: 1}, {Code: "failure-domain", Replicas: 2}}
	if err := authority.PutScalingIntent(ctx, complete, running.Revision); err != nil {
		t.Fatalf("complete scale-out with unplaced replicas: %v", err)
	}
	read, err := authority.ReadScalingIntent(ctx, complete.ID)
	if err != nil || read.State != ScalingComplete || !slices.Equal(read.Unplaced, complete.Unplaced) {
		t.Fatalf("read completed intent=%+v err=%v", read, err)
	}
}

func TestScalingIntentUnplacedValidity(t *testing.T) {
	request := ScalingIntentRequest{Kind: ScalingRebalance, RequestID: [32]byte{0xd3}, MaxMoves: 4}
	base := ScalingIntent{ID: request.ID(), Request: request, CatalogGeneration: 1,
		Revision: 2, DirectoryRevision: 2, State: ScalingComplete,
		Unplaced: []ScalingUnplaced{{Code: "existing-member", Replicas: 3}}}
	if !base.Valid() {
		t.Fatal("completed rebalance with unplaced replicas is invalid")
	}
	drain := ScalingIntentRequest{Kind: ScalingDecommission, RequestID: [32]byte{0xd4}, MaxMoves: 4,
		Drain: NodeReference{NodeID: rafttransport.NodeID{0xd5}, Incarnation: 1}}
	for name, mutate := range map[string]func(*ScalingIntent){
		"running":      func(intent *ScalingIntent) { intent.State = ScalingRunning },
		"decommission": func(intent *ScalingIntent) { intent.Request = drain; intent.ID = drain.ID() },
		"unsorted": func(intent *ScalingIntent) {
			intent.Unplaced = []ScalingUnplaced{{Code: "failure-domain", Replicas: 1}, {Code: "existing-member", Replicas: 1}}
		},
		"duplicate": func(intent *ScalingIntent) {
			intent.Unplaced = []ScalingUnplaced{{Code: "failure-domain", Replicas: 1}, {Code: "failure-domain", Replicas: 1}}
		},
		"zero_replicas": func(intent *ScalingIntent) { intent.Unplaced[0].Replicas = 0 },
		"empty_code":    func(intent *ScalingIntent) { intent.Unplaced[0].Code = "" },
		"unbounded": func(intent *ScalingIntent) {
			intent.Unplaced = make([]ScalingUnplaced, MaxScalingUnplaced+1)
			for index := range intent.Unplaced {
				intent.Unplaced[index] = ScalingUnplaced{Code: string(rune('a' + index)), Replicas: 1}
			}
		},
	} {
		intent := base
		intent.Unplaced = slices.Clone(base.Unplaced)
		mutate(&intent)
		if intent.Valid() {
			t.Fatalf("%s: invalid unplaced outcome accepted: %+v", name, intent)
		}
	}
}
