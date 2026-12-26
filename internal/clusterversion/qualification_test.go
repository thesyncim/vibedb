package clusterversion

import (
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/buildgate"
)

func TestTargetVersionFromImage(t *testing.T) {
	tests := []struct {
		image  string
		want   Version
		wantOK bool
	}{
		{image: "vibedb:v1.0.0", want: V1_0, wantOK: true},
		{image: "ghcr.io/thesyncim/vibedb:v1.1.0", want: V1_1, wantOK: true},
		{image: "ghcr.io/thesyncim/vibedb:1.1", want: V1_1, wantOK: true},
		{image: "localhost:5000/vibedb:v1.1.3-rc1@sha256:abcdef0123", want: V1_1, wantOK: true},
		{image: "registry.internal:8443/team/vibedb:V2.0.0+meta", want: Version{Major: 2, Minor: 0}, wantOK: true},
		{image: "vibedb:kube-qualification", wantOK: false},
		{image: "vibedb:latest", wantOK: false},
		{image: "localhost:5000/vibedb", wantOK: false},
		{image: "", wantOK: false},
		{image: "vibedb:v0.0.0", wantOK: false},
	}
	for _, tc := range tests {
		got, ok := TargetVersionFromImage(tc.image)
		if ok != tc.wantOK || got != tc.want {
			t.Errorf("TargetVersionFromImage(%q) = (%s, %v), want (%s, %v)", tc.image, got, ok, tc.want, tc.wantOK)
		}
	}
}

func TestVerifyMixedVersionInvariantsAndPlanExecution(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	st, err := InitialUpgradeState(V1_0, now)
	if err != nil {
		t.Fatal(err)
	}
	peersV10 := []NodeVersionReport{
		makeNodeReport("n1", V1_0, V1_0, V1_0, NodeStateReady),
		makeNodeReport("n2", V1_0, V1_0, V1_0, NodeStateReady),
		makeNodeReport("n3", V1_0, V1_0, V1_0, NodeStateReady),
	}
	groups := []RaftGroupTopology{
		{GroupID: "g-data-0", LeaderNode: "n1", Replicas: []string{"n1", "n2", "n3"}},
	}

	plan, err := BuildRollingUpgradePlan(RollingPlanInput{
		ActiveVersion: V1_0,
		TargetVersion: V1_1,
		Nodes:         peersV10,
		Groups:        groups,
	})
	if err != nil {
		t.Fatalf("BuildRollingUpgradePlan: %v", err)
	}

	prep, err := st.Prepare(V1_1, "qualify", peersV10, now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	mixed := []NodeVersionReport{
		makeNodeReport("n1", V1_0, V1_0, V1_0, NodeStateReady),
		makeNodeReport("n2", V1_0, V1_1, V1_1, NodeStateUpgraded),
		makeNodeReport("n3", V1_0, V1_0, V1_0, NodeStateReady),
	}
	rolling, err := prep.BeginRolling(mixed, now.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}

	gatesV10 := []NodeGateVersion{
		{NodeID: "n1", Version: V1_0},
		{NodeID: "n2", Version: V1_0},
		{NodeID: "n3", Version: V1_0},
	}
	nPlusOne := []Feature{FeatureRollingUpgradeV1, FeatureMultiColumnUnique}
	if err := VerifyMixedVersionInvariants(rolling, mixed, groups, gatesV10, nPlusOne); err != nil {
		t.Fatalf("valid mixed cluster rejected: %v", err)
	}

	// Premature gate activation on n2 while mixed MUST fail invariant check.
	badGates := []NodeGateVersion{
		{NodeID: "n1", Version: V1_0},
		{NodeID: "n2", Version: V1_1},
		{NodeID: "n3", Version: V1_0},
	}
	if err := VerifyMixedVersionInvariants(rolling, mixed, groups, badGates, nPlusOne); !errors.Is(err, ErrQualificationInvariant) {
		t.Fatalf("premature gate activation = %v, want ErrQualificationInvariant", err)
	}

	// Valid execution trace following plan: n2 -> n3 -> transfer(n1->n2) -> n1 -> finalize.
	validTrace := []PlanExecutionEvent{
		{Action: StepActionDrainNode, NodeID: "n2"},
		{Action: StepActionUpgradeNode, NodeID: "n2"},
		{Action: StepActionVerifyNode, NodeID: "n2"},
		{Action: StepActionDrainNode, NodeID: "n3"},
		{Action: StepActionUpgradeNode, NodeID: "n3"},
		{Action: StepActionVerifyNode, NodeID: "n3"},
		{Action: StepActionTransferLeader, GroupID: "g-data-0", NodeID: "n1", TransferTargetNode: "n2"},
		{Action: StepActionDrainNode, NodeID: "n1"},
		{Action: StepActionUpgradeNode, NodeID: "n1"},
		{Action: StepActionVerifyNode, NodeID: "n1"},
		{Action: StepActionFinalize},
	}
	if err := VerifyPlanExecutionOrder(plan, groups, validTrace); err != nil {
		t.Fatalf("valid trace rejected: %v", err)
	}

	// Draining leader n1 without transfer_leader MUST fail.
	missingTransfer := []PlanExecutionEvent{
		{Action: StepActionDrainNode, NodeID: "n2"},
		{Action: StepActionUpgradeNode, NodeID: "n2"},
		{Action: StepActionVerifyNode, NodeID: "n2"},
		{Action: StepActionDrainNode, NodeID: "n3"},
		{Action: StepActionUpgradeNode, NodeID: "n3"},
		{Action: StepActionVerifyNode, NodeID: "n3"},
		{Action: StepActionDrainNode, NodeID: "n1"},
		{Action: StepActionUpgradeNode, NodeID: "n1"},
		{Action: StepActionVerifyNode, NodeID: "n1"},
		{Action: StepActionFinalize},
	}
	if err := VerifyPlanExecutionOrder(plan, groups, missingTransfer); !errors.Is(err, ErrQualificationInvariant) {
		t.Fatalf("missing transfer trace = %v, want ErrQualificationInvariant", err)
	}

	// Simultaneous drain of two RF3 replicas MUST fail quorum check.
	concurrentDrain := []PlanExecutionEvent{
		{Action: StepActionDrainNode, NodeID: "n2"},
		{Action: StepActionDrainNode, NodeID: "n3"},
	}
	if err := VerifyPlanExecutionOrder(plan, groups, concurrentDrain); !errors.Is(err, ErrQualificationInvariant) {
		t.Fatalf("concurrent drain trace = %v, want ErrQualificationInvariant", err)
	}

	// Downgrade fencing verification after finalize.
	allV11 := []NodeVersionReport{
		makeNodeReport("n1", V1_0, V1_1, V1_1, NodeStateReady),
		makeNodeReport("n2", V1_0, V1_1, V1_1, NodeStateReady),
		makeNodeReport("n3", V1_0, V1_1, V1_1, NodeStateReady),
	}
	finalized, err := rolling.Finalize(allV11, now.Add(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	v11Profile := buildgate.CurrentProfile()
	v10Profile := v11Profile
	v10Profile.WireGrammar[0] ^= 0x10
	v10Profile.DiskGrammar[0] ^= 0x20
	if err := VerifyDowngradeFencing(
		finalized,
		makeNodeReport("stale-10", V1_0, V1_0, V1_0, NodeStateReady),
		PeerPrefaceEndpoint{NodeID: "n1", Profile: v11Profile, Version: NodeVersion{MinSupported: V1_0, MaxSupported: V1_1, BinaryVersion: V1_1}},
		PeerPrefaceEndpoint{NodeID: "stale-10", Profile: v10Profile, Version: NodeVersion{MinSupported: V1_0, MaxSupported: V1_0, BinaryVersion: V1_0}},
	); err != nil {
		t.Fatalf("VerifyDowngradeFencing: %v", err)
	}
}
