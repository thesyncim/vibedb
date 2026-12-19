package clusterversion

import (
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"
)

func makeNodeReport(id string, minV, maxV, binV Version, st NodeUpgradeState) NodeVersionReport {
	return NodeVersionReport{
		NodeID:        id,
		MinVersion:    minV,
		MaxVersion:    maxV,
		BinaryVersion: binV,
		BuildID:       "build-" + binV.String(),
		State:         st,
	}
}

func TestClusterUpgradeStateMachineAndTransitions(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	state, err := InitialUpgradeState(V1_0, now)
	if err != nil {
		t.Fatalf("InitialUpgradeState: %v", err)
	}
	if state.Generation != 1 || state.ActiveVersion != V1_0 || state.Phase != PhaseIdle || state.MinCompatibleVersion != V1_0 {
		t.Fatalf("unexpected initial state: %+v", state)
	}

	// JSON round-trip check.
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatalf("marshal state: %v", err)
	}
	var decoded ClusterUpgradeState
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal state: %v", err)
	}
	if err := decoded.Valid(); err != nil || decoded.Generation != state.Generation || decoded.ActiveVersion != state.ActiveVersion {
		t.Fatalf("round-tripped state invalid: %+v err=%v", decoded, err)
	}

	peersV10 := map[string]NodeVersionReport{
		"n1": makeNodeReport("n1", V1_0, V1_0, V1_0, NodeStateReady),
		"n2": makeNodeReport("n2", V1_0, V1_0, V1_0, NodeStateReady),
		"n3": makeNodeReport("n3", V1_0, V1_0, V1_0, NodeStateReady),
	}

	// Reject version skip (1.0 -> 1.2) and major skip (1.0 -> 2.1).
	if _, err := state.Prepare(Version{1, 2}, "ops", peersV10, now); !errors.Is(err, ErrVersionSkip) {
		t.Fatalf("Prepare(1.0->1.2) = %v, want ErrVersionSkip", err)
	}
	if _, err := state.Prepare(Version{2, 1}, "ops", peersV10, now); !errors.Is(err, ErrVersionSkip) {
		t.Fatalf("Prepare(1.0->2.1) = %v, want ErrVersionSkip", err)
	}
	// Reject same-version no-op prepare.
	if _, err := state.Prepare(V1_0, "ops", peersV10, now); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("Prepare(1.0->1.0) = %v, want ErrInvalidTransition", err)
	}
	// Reject abort when idle.
	if _, err := state.Abort("test", now); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("Abort from idle = %v, want ErrInvalidTransition", err)
	}

	// Valid prepare 1.0 -> 1.1.
	prep, err := state.Prepare(V1_1, "operator-1", peersV10, now.Add(time.Second))
	if err != nil {
		t.Fatalf("Prepare(1.1): %v", err)
	}
	if prep.Generation != 2 || prep.Phase != PhasePreparing || prep.TargetVersion == nil || *prep.TargetVersion != V1_1 {
		t.Fatalf("unexpected prepared state: %+v", prep)
	}

	// Abort from preparing cleanly returns to idle without advancing active version.
	abortedToIdle, err := prep.Abort("maintenance cancelled", now.Add(2*time.Second))
	if err != nil {
		t.Fatalf("Abort from preparing: %v", err)
	}
	if abortedToIdle.Phase != PhaseIdle || abortedToIdle.ActiveVersion != V1_0 || abortedToIdle.TargetVersion != nil || abortedToIdle.AbortReason != "maintenance cancelled" {
		t.Fatalf("unexpected aborted state: %+v", abortedToIdle)
	}

	// Also verify MarkAborted -> ResetToIdle path.
	markedAborted, err := prep.MarkAborted("preflight failed", now.Add(2*time.Second))
	if err != nil || markedAborted.Phase != PhaseAborted {
		t.Fatalf("MarkAborted = (%+v, %v)", markedAborted, err)
	}
	resetIdle, err := markedAborted.ResetToIdle(now.Add(3 * time.Second))
	if err != nil || resetIdle.Phase != PhaseIdle {
		t.Fatalf("ResetToIdle = (%+v, %v)", resetIdle, err)
	}

	// Begin rolling with mixed nodes (n2 upgraded to 1.1, n1 & n3 still 1.0).
	peersMixed := map[string]NodeVersionReport{
		"n1": makeNodeReport("n1", V1_0, V1_0, V1_0, NodeStateReady),
		"n2": makeNodeReport("n2", V1_0, V1_1, V1_1, NodeStateReady),
		"n3": makeNodeReport("n3", V1_0, V1_0, V1_0, NodeStateReady),
	}
	rolling, err := prep.BeginRolling(peersMixed, now.Add(4*time.Second))
	if err != nil {
		t.Fatalf("BeginRolling: %v", err)
	}
	if rolling.Phase != PhaseRolling || rolling.NodeVersions["n2"].State != NodeStateUpgraded {
		t.Fatalf("unexpected rolling state: %+v", rolling)
	}

	// Cannot verify or finalize while any node is still on 1.0.
	if _, err := rolling.MarkVerifying(peersMixed, now.Add(5*time.Second)); !errors.Is(err, ErrTargetNotSupportedByAllNodes) {
		t.Fatalf("MarkVerifying mixed = %v, want ErrTargetNotSupportedByAllNodes", err)
	}
	if _, err := rolling.Finalize(peersMixed, now.Add(5*time.Second)); !errors.Is(err, ErrTargetNotSupportedByAllNodes) {
		t.Fatalf("Finalize mixed = %v, want ErrTargetNotSupportedByAllNodes", err)
	}

	// Upgrade all 3 nodes to [1.0, 1.1].
	peersAllV11 := map[string]NodeVersionReport{
		"n1": makeNodeReport("n1", V1_0, V1_1, V1_1, NodeStateReady),
		"n2": makeNodeReport("n2", V1_0, V1_1, V1_1, NodeStateReady),
		"n3": makeNodeReport("n3", V1_0, V1_1, V1_1, NodeStateReady),
	}
	verifying, err := rolling.MarkVerifying(peersAllV11, now.Add(6*time.Second))
	if err != nil || verifying.Phase != PhaseVerifying {
		t.Fatalf("MarkVerifying all 1.1 = (%+v, %v)", verifying, err)
	}
	// While verifying 1.1, a joining v1.0-only peer must be rejected.
	if err := ValidateJoiningPeer(verifying, makeNodeReport("n4", V1_0, V1_0, V1_0, NodeStateReady)); !errors.Is(err, ErrTargetNotSupportedByAllNodes) {
		t.Fatalf("ValidateJoiningPeer(v1.0 during verifying 1.1) = %v, want ErrTargetNotSupportedByAllNodes", err)
	}

	// Finalize atomically advances ActiveVersion and MinCompatibleVersion to 1.1.
	finalized, err := verifying.Finalize(peersAllV11, now.Add(7*time.Second))
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	if finalized.Phase != PhaseFinalized || finalized.ActiveVersion != V1_1 || finalized.MinCompatibleVersion != V1_1 || finalized.TargetVersion != nil {
		t.Fatalf("unexpected finalized state: %+v", finalized)
	}

	// Abort after finalize MUST be rejected.
	if _, err := finalized.Abort("too late", now.Add(8*time.Second)); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("Abort after finalize = %v, want ErrInvalidTransition", err)
	}

	// Downgrade prepare 1.1 -> 1.0 MUST be rejected.
	if _, err := finalized.Prepare(V1_0, "ops", peersAllV11, now.Add(8*time.Second)); !errors.Is(err, ErrVersionDowngrade) {
		t.Fatalf("Prepare downgrade = %v, want ErrVersionDowngrade", err)
	}

	// Downgrade fencing: stale v1.0 node MUST be rejected on rejoin after finalize!
	staleNode := makeNodeReport("n-stale", V1_0, V1_0, V1_0, NodeStateReady)
	if err := ValidateJoiningPeer(finalized, staleNode); !errors.Is(err, ErrVersionDowngrade) || !errors.Is(err, ErrPeerOutOfWindow) {
		t.Fatalf("ValidateJoiningPeer(stale v1.0) = %v, want ErrVersionDowngrade+ErrPeerOutOfWindow", err)
	}

	// Out-of-window future node (v2.0 only) MUST be rejected.
	futureNode := makeNodeReport("n-future", Version{2, 0}, Version{2, 0}, Version{2, 0}, NodeStateReady)
	if err := ValidateJoiningPeer(finalized, futureNode); !errors.Is(err, ErrPeerOutOfWindow) {
		t.Fatalf("ValidateJoiningPeer(future v2.0) = %v, want ErrPeerOutOfWindow", err)
	}

	// Valid v1.1 node joins cleanly.
	if err := ValidateJoiningPeer(finalized, makeNodeReport("n4", V1_0, V1_1, V1_1, NodeStateReady)); err != nil {
		t.Fatalf("ValidateJoiningPeer(v1.1) = %v, want nil", err)
	}
}

func TestFeatureGateMonotonicAndConcurrent(t *testing.T) {
	gate, err := NewFeatureGate(V1_0)
	if err != nil {
		t.Fatalf("NewFeatureGate: %v", err)
	}
	if !gate.Enabled(FeatureBaseRF3) || !gate.EnabledByName("base_rf3") {
		t.Fatal("FeatureBaseRF3 should be enabled at V1_0")
	}
	for _, f := range []Feature{
		FeatureMultiColumnUnique,
		FeatureBatchedCopy,
		FeatureRollingUpgradeV1,
		FeatureGlobalIndexSplitPrune,
		FeatureTinPersistedSidecar,
	} {
		if gate.Enabled(f) {
			t.Fatalf("feature %s should be gated off at V1_0", FeatureName(f))
		}
	}
	if gate.EnabledByName("nonexistent_feature") {
		t.Fatal("unknown feature must fail closed")
	}
	if err := gate.Register("custom_v1_2_feature", Version{1, 2}); err != nil {
		t.Fatalf("Register custom feature: %v", err)
	}
	if err := gate.Register("custom_v1_2_feature", V1_1); !errors.Is(err, ErrInvalidVersion) {
		t.Fatalf("conflicting re-registration = %v, want ErrInvalidVersion", err)
	}

	// Concurrent readers + monotonic advancers under -race.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var prev Version
			for j := 0; j < 200; j++ {
				cur := gate.ActiveVersion()
				if prev.Valid() && cur.Compare(prev) < 0 {
					t.Errorf("observed non-monotonic version regression %s -> %s", prev, cur)
				}
				prev = cur
				_ = gate.Enabled(FeatureMultiColumnUnique)
				_ = gate.EnabledByName("batched_copy")
				_ = gate.EnabledFeatures()
			}
		}()
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = gate.Advance(V1_1)
		}()
	}
	wg.Wait()

	if gate.ActiveVersion() != V1_1 {
		t.Fatalf("ActiveVersion = %s, want 1.1", gate.ActiveVersion())
	}
	for _, f := range []Feature{
		FeatureMultiColumnUnique,
		FeatureBatchedCopy,
		FeatureRollingUpgradeV1,
	} {
		if !gate.Enabled(f) || !gate.EnabledByName(FeatureName(f)) {
			t.Fatalf("feature %s should be enabled after Advance(1.1)", FeatureName(f))
		}
	}
	if gate.EnabledByName("custom_v1_2_feature") {
		t.Fatal("v1.2 custom feature must remain disabled at 1.1")
	}
	// Downgrade must fail closed.
	if err := gate.Advance(V1_0); !errors.Is(err, ErrVersionDowngrade) {
		t.Fatalf("Advance(1.0) after 1.1 = %v, want ErrVersionDowngrade", err)
	}
}

func TestBuildRollingUpgradePlanQuorumSafetyAndOrdering(t *testing.T) {
	nodesRF3 := map[string]NodeVersionReport{
		"node-1": makeNodeReport("node-1", V1_0, V1_0, V1_0, NodeStateReady),
		"node-2": makeNodeReport("node-2", V1_0, V1_0, V1_0, NodeStateReady),
		"node-3": makeNodeReport("node-3", V1_0, V1_0, V1_0, NodeStateReady),
	}

	t.Run("RF3 non-leaders ordered before leader with explicit leader transfer", func(t *testing.T) {
		plan, err := BuildRollingUpgradePlan(RollingPlanInput{
			ActiveVersion: V1_0,
			TargetVersion: V1_1,
			Nodes:         nodesRF3,
			Groups: []RaftGroupTopology{
				{GroupID: "g-catalog", LeaderNode: "node-1", Replicas: []string{"node-1", "node-2", "node-3"}},
				{GroupID: "g-shard-1", LeaderNode: "node-1", Replicas: []string{"node-1", "node-2", "node-3"}},
			},
		})
		if err != nil {
			t.Fatalf("BuildRollingUpgradePlan: %v", err)
		}
		if !plan.Safe || len(plan.NodeOrder) != 3 {
			t.Fatalf("unexpected plan: %+v", plan)
		}
		// node-2 and node-3 lead 0 groups; node-1 leads 2 groups so it MUST be last.
		if plan.NodeOrder[0] != "node-2" || plan.NodeOrder[1] != "node-3" || plan.NodeOrder[2] != "node-1" {
			t.Fatalf("NodeOrder = %v, want [node-2 node-3 node-1]", plan.NodeOrder)
		}
		transfers := 0
		for _, step := range plan.Steps {
			if step.Action == StepActionDrainNode {
				if step.HealthyDuring < step.QuorumRequired || step.QuorumRequired != 2 || step.HealthyDuring != 2 {
					t.Fatalf("invalid quorum bounds on drain step %+v", step)
				}
			}
			if step.Action == StepActionTransferLeader {
				transfers++
				if step.NodeID != "node-1" || (step.TransferTargetNode != "node-2" && step.TransferTargetNode != "node-3") {
					t.Fatalf("unexpected transfer step: %+v", step)
				}
			}
		}
		if transfers != 2 {
			t.Fatalf("expected 2 leader transfer steps for node-1, got %d", transfers)
		}
		if last := plan.Steps[len(plan.Steps)-1]; last.Action != StepActionFinalize {
			t.Fatalf("last step = %+v, want finalize", last)
		}
	})

	t.Run("RF3 degraded quorum aborts plan", func(t *testing.T) {
		degraded := map[string]NodeVersionReport{
			"node-1": makeNodeReport("node-1", V1_0, V1_0, V1_0, NodeStateReady),
			"node-2": makeNodeReport("node-2", V1_0, V1_0, V1_0, NodeStateReady),
			"node-3": makeNodeReport("node-3", V1_0, V1_0, V1_0, NodeStateUnreachable),
		}
		if _, err := BuildRollingUpgradePlan(RollingPlanInput{
			ActiveVersion: V1_0,
			TargetVersion: V1_1,
			Nodes:         degraded,
		}); !errors.Is(err, ErrQuorumDegraded) {
			t.Fatalf("degraded RF3 plan err = %v, want ErrQuorumDegraded", err)
		}
	})

	t.Run("RF1 cannot drain without losing quorum", func(t *testing.T) {
		rf1 := map[string]NodeVersionReport{
			"node-1": makeNodeReport("node-1", V1_0, V1_0, V1_0, NodeStateReady),
		}
		if _, err := BuildRollingUpgradePlan(RollingPlanInput{
			ActiveVersion: V1_0,
			TargetVersion: V1_1,
			Nodes:         rf1,
		}); !errors.Is(err, ErrQuorumDegraded) {
			t.Fatalf("RF1 plan err = %v, want ErrQuorumDegraded", err)
		}
	})

	t.Run("RF3 partial upgrade skips already upgraded node", func(t *testing.T) {
		partial := map[string]NodeVersionReport{
			"node-1": makeNodeReport("node-1", V1_0, V1_0, V1_0, NodeStateReady),
			"node-2": makeNodeReport("node-2", V1_0, V1_1, V1_1, NodeStateUpgraded),
			"node-3": makeNodeReport("node-3", V1_0, V1_0, V1_0, NodeStateReady),
		}
		plan, err := BuildRollingUpgradePlan(RollingPlanInput{
			ActiveVersion: V1_0,
			TargetVersion: V1_1,
			Nodes:         partial,
			Groups: []RaftGroupTopology{
				{GroupID: "g1", LeaderNode: "node-1", Replicas: []string{"node-1", "node-2", "node-3"}},
			},
		})
		if err != nil {
			t.Fatalf("partial plan: %v", err)
		}
		if len(plan.NodesAlreadyAtTarget) != 1 || plan.NodesAlreadyAtTarget[0] != "node-2" {
			t.Fatalf("NodesAlreadyAtTarget = %v, want [node-2]", plan.NodesAlreadyAtTarget)
		}
		if len(plan.NodeOrder) != 2 || plan.NodeOrder[0] != "node-3" || plan.NodeOrder[1] != "node-1" {
			t.Fatalf("NodeOrder = %v, want [node-3 node-1]", plan.NodeOrder)
		}
	})

	t.Run("RF5 healthy preserves 4 >= 3 quorum margin", func(t *testing.T) {
		nodesRF5 := map[string]NodeVersionReport{
			"n1": makeNodeReport("n1", V1_0, V1_0, V1_0, NodeStateReady),
			"n2": makeNodeReport("n2", V1_0, V1_0, V1_0, NodeStateReady),
			"n3": makeNodeReport("n3", V1_0, V1_0, V1_0, NodeStateReady),
			"n4": makeNodeReport("n4", V1_0, V1_0, V1_0, NodeStateReady),
			"n5": makeNodeReport("n5", V1_0, V1_0, V1_0, NodeStateReady),
		}
		plan, err := BuildRollingUpgradePlan(RollingPlanInput{
			ActiveVersion: V1_0,
			TargetVersion: V1_1,
			Nodes:         nodesRF5,
		})
		if err != nil {
			t.Fatalf("RF5 plan: %v", err)
		}
		for _, s := range plan.Steps {
			if s.Action == StepActionDrainNode && (s.HealthyDuring != 4 || s.QuorumRequired != 3) {
				t.Fatalf("RF5 drain margin = %d/%d, want 4/3", s.HealthyDuring, s.QuorumRequired)
			}
		}
	})
}

func FuzzUpgradeStateAndWindowValidation(f *testing.F) {
	f.Add(uint16(1), uint16(0), uint16(1), uint16(1), uint16(1), uint16(0), uint16(1), uint16(1))
	f.Add(uint16(1), uint16(1), uint16(1), uint16(0), uint16(1), uint16(0), uint16(1), uint16(1))
	f.Add(uint16(1), uint16(0), uint16(1), uint16(3), uint16(1), uint16(0), uint16(1), uint16(3))
	f.Add(uint16(2), uint16(0), uint16(2), uint16(1), uint16(1), uint16(0), uint16(1), uint16(1))

	f.Fuzz(func(t *testing.T, actMaj, actMin, tgtMaj, tgtMin, pMinMaj, pMinMin, pMaxMaj, pMaxMin uint16) {
		active := Version{Major: actMaj, Minor: actMin}
		target := Version{Major: tgtMaj, Minor: tgtMin}
		pMin := Version{Major: pMinMaj, Minor: pMinMin}
		pMax := Version{Major: pMaxMaj, Minor: pMaxMin}

		if !active.Valid() {
			if _, err := InitialUpgradeState(active, time.Unix(1, 0)); err == nil {
				t.Fatal("InitialUpgradeState accepted zero version")
			}
			return
		}
		st, err := InitialUpgradeState(active, time.Unix(1, 0))
		if err != nil {
			t.Fatalf("InitialUpgradeState(%s): %v", active, err)
		}
		peer := NodeVersionReport{
			NodeID:        "n1",
			MinVersion:    pMin,
			MaxVersion:    pMax,
			BinaryVersion: pMax,
			State:         NodeStateReady,
		}
		peers := map[string]NodeVersionReport{"n1": peer}

		// Invariant 1: Prepare must never allow downgrades or version skips.
		next, perr := st.Prepare(target, "fuzz", peers, time.Unix(2, 0))
		if perr == nil {
			if target.Compare(active) <= 0 {
				t.Fatalf("Prepare accepted non-increasing transition %s -> %s", active, target)
			}
			if !IsAdjacentUpgradeStep(active, target) {
				t.Fatalf("Prepare accepted version skip %s -> %s", active, target)
			}
			if !peer.Supports(active) {
				t.Fatalf("Prepare accepted peer [%s, %s] excluding active %s", pMin, pMax, active)
			}
			if err := next.Valid(); err != nil {
				t.Fatalf("Prepare produced invalid state: %v", err)
			}
		}

		// Invariant 2: ValidateMixedVersionCluster must never accept a peer excluding active.
		if _, verr := ValidateMixedVersionCluster(active, []NodeVersionReport{peer}); verr == nil {
			if !peer.Supports(active) {
				t.Fatalf("ValidateMixedVersionCluster accepted peer [%s, %s] excluding active %s", pMin, pMax, active)
			}
		}
	})
}

func BenchmarkUpgradeChecks(b *testing.B) {
	now := time.Unix(100, 0)
	peers := map[string]NodeVersionReport{}
	for _, id := range []string{"a", "b", "c"} {
		r := makeNodeReport(id, V1_0, V1_1, V1_1, NodeStateReady)
		r.Capabilities = []string{"base_rf3", "rolling_upgrade_v1"}
		peers[id] = r
	}
	s, err := InitialUpgradeState(V1_0, now)
	if err != nil {
		b.Fatal(err)
	}
	s, err = s.Prepare(V1_1, "ops", peers, now)
	if err != nil {
		b.Fatal(err)
	}
	reports := sortedPeerSlice(peers)
	b.Run("window", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ValidateMixedVersionCluster(V1_0, reports); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("finalize", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := s.Finalize(peers, now); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestUpgradeRosterSurvivesRestart(t *testing.T) {
	now := time.Unix(100, 0)
	peers := map[string]NodeVersionReport{}
	for _, id := range []string{"a", "b", "c"} {
		peers[id] = makeNodeReport(id, V1_0, V1_1, V1_1, NodeStateReady)
	}
	s, err := InitialUpgradeState(V1_0, now)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := s.Prepare(V1_1, "ops", peers, now)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(prepared)
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(raw, &s); err != nil {
		t.Fatal(err)
	}
	assertBlocked := func(want error) {
		t.Helper()
		for _, transition := range []func(map[string]NodeVersionReport, time.Time) (ClusterUpgradeState, error){s.BeginRolling, s.MarkVerifying, s.Finalize} {
			if _, err := transition(peers, now); !errors.Is(err, want) {
				t.Fatalf("transition got %v, want %v", err, want)
			}
		}
	}
	c := peers["c"]
	delete(peers, "c")
	assertBlocked(ErrUpgradeConflict)
	peers["d"] = makeNodeReport("d", V1_0, V1_1, V1_1, NodeStateReady)
	assertBlocked(ErrUpgradeConflict)
	peers["c"] = peers["d"]
	delete(peers, "d")
	assertBlocked(ErrInvalidVersion)
	for _, change := range []func(*NodeVersionReport){
		func(r *NodeVersionReport) { r.DiskGrammarDigest = "different" },
		func(r *NodeVersionReport) { r.WireGrammarDigest = "different" },
		func(r *NodeVersionReport) { r.BinaryVersion = V1_0 },
	} {
		bad := c
		change(&bad)
		peers["c"] = bad
		if _, err := s.MarkVerifying(peers, now); err == nil {
			t.Fatal("verified incompatible node")
		}
		if _, err := s.Finalize(peers, now); err == nil {
			t.Fatal("finalized incompatible node")
		}
	}
	c.Endpoint = "new-address"
	peers["c"] = c
	if _, err := s.Finalize(peers, now); err != nil {
		t.Fatal(err)
	}
}
