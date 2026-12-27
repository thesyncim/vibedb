package rebalance

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
)

func TestPlannerCapacityBounds(t *testing.T) {
	policy := DefaultPlannerPolicy()
	node := projectedNode{diskUsed: 800, diskCap: 1000, loadUsed: math.MaxUint64}
	r := RangeState{SizeBytes: 50, Load: 1}
	// Load has no configured capacity. Only disk contributes to pressure.
	if ppm, ok := projectedNodePressureAfterAdd(&node, &r, policy); !ok || ppm != policy.MaxTargetDiskPPM {
		t.Fatalf("at limit got %d ppm, eligible=%t", ppm, ok)
	}
	r.SizeBytes++
	if _, ok := projectedNodePressureAfterAdd(&node, &r, policy); ok {
		t.Fatal("accepted disk usage above the limit")
	}
	r.SizeBytes--
	node.loadCap = math.MaxUint64
	if _, ok := projectedNodePressureAfterAdd(&node, &r, policy); ok {
		t.Fatal("accepted load overflow")
	}
}

func TestPlannerPlanIntoZeroAlloc(t *testing.T) {
	policy := DefaultPlannerPolicy()
	policy.AutoRecordCooldowns = false
	planner, err := NewPlanner(policy)
	if err != nil {
		t.Fatal(err)
	}
	state := make500RangeClusterState(15, 500, true)
	buf := make([]PlannedMove, 0, policy.MaxMovesPerTick)
	if allocs := testing.AllocsPerRun(100, func() {
		state.Tick++
		moves, _, err := planner.PlanInto(state, buf)
		if err != nil || len(moves) == 0 || &moves[0] != &buf[:1][0] {
			t.Fatalf("planned %d moves, err=%v, expected output in caller buffer", len(moves), err)
		}
	}); allocs != 0 {
		t.Fatalf("warm planning allocated %.2f times", allocs)
	}
}

func TestPlannerPingPongResistanceAndHysteresis(t *testing.T) {
	policy := DefaultPlannerPolicy()
	policy.MinScoreImprovementPPM = 50_000
	policy.RangeCooldownTicks = 6
	policy.ReverseMoveCooldownTicks = 20
	policy.NodeCooldownTicks = 0
	planner, err := NewPlanner(policy)
	if err != nil {
		t.Fatal(err)
	}

	// Case 1: Two nearly-equal nodes (62% vs 58% -> 40,000 PPM gap < 50,000 PPM hysteresis).
	// Planner must emit ZERO moves to prevent endless ping-pong!
	nearEqual := ClusterState{
		Tick: 1,
		Nodes: []NodeState{
			{ID: "n1", FailureDomain: "z1", Healthy: true, DiskUsedBytes: 620, DiskCapacityBytes: 1000, MaxReceives: 4},
			{ID: "n2", FailureDomain: "z2", Healthy: true, DiskUsedBytes: 580, DiskCapacityBytes: 1000, MaxReceives: 4},
			{ID: "n3", FailureDomain: "z3", Healthy: true, DiskUsedBytes: 580, DiskCapacityBytes: 1000, MaxReceives: 4},
			{ID: "n4", FailureDomain: "z1", Healthy: true, DiskUsedBytes: 580, DiskCapacityBytes: 1000, MaxReceives: 4},
		},
		Ranges: []RangeState{
			{ID: 1, Distribution: "orders", Shard: "s1", Replicas: []int{0, 1, 2}, SizeBytes: 40},
		},
	}
	moves, stats, err := planner.Plan(nearEqual)
	if err != nil {
		t.Fatal(err)
	}
	if len(moves) != 0 {
		t.Fatalf("near-equal nodes triggered oscillation move: %+v (stats=%+v)", moves, stats)
	}

	// Case 2: Clear skew (80% on n1 vs 30% on n4 in same zone z1) moves n1 -> n4.
	skewed := ClusterState{
		Tick: 10,
		Nodes: []NodeState{
			{ID: "n1", FailureDomain: "z1", Healthy: true, DiskUsedBytes: 800, DiskCapacityBytes: 1000, MaxReceives: 4},
			{ID: "n2", FailureDomain: "z2", Healthy: true, DiskUsedBytes: 500, DiskCapacityBytes: 1000, MaxReceives: 4},
			{ID: "n3", FailureDomain: "z3", Healthy: true, DiskUsedBytes: 500, DiskCapacityBytes: 1000, MaxReceives: 4},
			{ID: "n4", FailureDomain: "z1", Healthy: true, DiskUsedBytes: 300, DiskCapacityBytes: 1000, MaxReceives: 4},
		},
		Ranges: []RangeState{
			{ID: 42, Distribution: "orders", Shard: "s42", Replicas: []int{0, 1, 2}, SizeBytes: 100},
		},
	}
	moves, _, err = planner.Plan(skewed)
	if err != nil || len(moves) != 1 || moves[0].SourceEndpoint != "n1" || moves[0].TargetEndpoint != "n4" {
		t.Fatalf("expected skew move n1->n4, got moves=%+v err=%v", moves, err)
	}

	// Immediately flip pressure so n4 is now 80% and n1 is 30% at tick 12 (inside RangeCooldownTicks=6):
	// must be suppressed by range cooldown!
	flipped := ClusterState{
		Tick: 12,
		Nodes: []NodeState{
			{ID: "n1", FailureDomain: "z1", Healthy: true, DiskUsedBytes: 300, DiskCapacityBytes: 1000, MaxReceives: 4},
			{ID: "n2", FailureDomain: "z2", Healthy: true, DiskUsedBytes: 500, DiskCapacityBytes: 1000, MaxReceives: 4},
			{ID: "n3", FailureDomain: "z3", Healthy: true, DiskUsedBytes: 500, DiskCapacityBytes: 1000, MaxReceives: 4},
			{ID: "n4", FailureDomain: "z1", Healthy: true, DiskUsedBytes: 800, DiskCapacityBytes: 1000, MaxReceives: 4},
		},
		Ranges: []RangeState{
			{ID: 42, Distribution: "orders", Shard: "s42", Replicas: []int{3, 1, 2}, SizeBytes: 100},
		},
	}
	moves, stats, err = planner.Plan(flipped)
	if err != nil || len(moves) != 0 || stats.SkippedCooldown == 0 {
		t.Fatalf("range cooldown failed to block rapid reversal: moves=%+v stats=%+v err=%v", moves, stats, err)
	}

	// Advance past RangeCooldownTicks (tick 18) but STILL inside ReverseMoveCooldownTicks (10+20=30):
	// reverse-move guard MUST block moving n4 -> n1!
	flipped.Tick = 18
	moves, stats, err = planner.Plan(flipped)
	if err != nil || len(moves) != 0 || stats.SkippedReverseGuard == 0 {
		t.Fatalf("reverse-move guard failed to block ping-pong n4->n1: moves=%+v stats=%+v err=%v", moves, stats, err)
	}

	// Past ReverseMoveCooldownTicks (tick 31), legitimate reverse move is permitted again.
	flipped.Tick = 31
	moves, _, err = planner.Plan(flipped)
	if err != nil || len(moves) != 1 || moves[0].SourceEndpoint != "n4" || moves[0].TargetEndpoint != "n1" {
		t.Fatalf("expected move n4->n1 after reverse cooldown expiry, got moves=%+v err=%v", moves, err)
	}
}

func TestPlannerDrainingAndOverloadedEvacuationAndCapacityRails(t *testing.T) {
	policy := DefaultPlannerPolicy()
	planner, err := NewPlanner(policy)
	if err != nil {
		t.Fatal(err)
	}

	// Node 0 is draining, Node 1 is disk-overloaded (94%), Node 2 is memory-overloaded (93%),
	// Node 3 is nearly full (84% disk - adding a 5% range would breach 85% rail!),
	// Node 4 is unhealthy, Nodes 5, 6, 7 are healthy with plenty of headroom across zones z1, z2, z3.
	state := ClusterState{
		Tick: 1,
		Nodes: []NodeState{
			{ID: "drain-z1", FailureDomain: "z1", Healthy: true, Draining: true, DiskUsedBytes: 400, DiskCapacityBytes: 1000, MemoryUsedBytes: 400, MemoryCapacityBytes: 1000, MaxReceives: 4},
			{ID: "diskhot-z2", FailureDomain: "z2", Healthy: true, DiskUsedBytes: 940, DiskCapacityBytes: 1000, MemoryUsedBytes: 400, MemoryCapacityBytes: 1000, MaxReceives: 4},
			{ID: "memhot-z3", FailureDomain: "z3", Healthy: true, DiskUsedBytes: 400, DiskCapacityBytes: 1000, MemoryUsedBytes: 930, MemoryCapacityBytes: 1000, MaxReceives: 4},
			{ID: "nearfull-z1", FailureDomain: "z1", Healthy: true, DiskUsedBytes: 840, DiskCapacityBytes: 1000, MemoryUsedBytes: 400, MemoryCapacityBytes: 1000, MaxReceives: 4},
			{ID: "unhealthy-z1", FailureDomain: "z1", Healthy: false, DiskUsedBytes: 100, DiskCapacityBytes: 1000, MemoryUsedBytes: 100, MemoryCapacityBytes: 1000, MaxReceives: 4},
			{ID: "healthy-z1", FailureDomain: "z1", Healthy: true, DiskUsedBytes: 200, DiskCapacityBytes: 1000, MemoryUsedBytes: 200, MemoryCapacityBytes: 1000, MaxReceives: 4},
			{ID: "healthy-z2", FailureDomain: "z2", Healthy: true, DiskUsedBytes: 200, DiskCapacityBytes: 1000, MemoryUsedBytes: 200, MemoryCapacityBytes: 1000, MaxReceives: 4},
			{ID: "healthy-z3", FailureDomain: "z3", Healthy: true, DiskUsedBytes: 200, DiskCapacityBytes: 1000, MemoryUsedBytes: 200, MemoryCapacityBytes: 1000, MaxReceives: 4},
		},
		Ranges: []RangeState{
			{ID: 1, Distribution: "d", Shard: "s1", Replicas: []int{0, 6, 7}, SizeBytes: 50, MemoryBytes: 50},
			{ID: 2, Distribution: "d", Shard: "s2", Replicas: []int{5, 1, 7}, SizeBytes: 60, MemoryBytes: 50},
			{ID: 3, Distribution: "d", Shard: "s3", Replicas: []int{5, 6, 2}, SizeBytes: 50, MemoryBytes: 60},
		},
	}

	moves, stats, err := planner.Plan(state)
	if err != nil {
		t.Fatal(err)
	}
	if len(moves) != 3 || stats.EvacuationMoves != 3 {
		t.Fatalf("expected 3 evacuation moves, got moves=%+v stats=%+v", moves, stats)
	}
	// First move must be drain evacuation (highest priority), landing on healthy-z1 (never nearfull-z1 or unhealthy-z1!).
	if moves[0].Reason != MoveReasonDrainEvacuation || moves[0].SourceEndpoint != "drain-z1" || moves[0].TargetEndpoint != "healthy-z1" {
		t.Fatalf("drain evacuation = %+v, want drain-z1 -> healthy-z1", moves[0])
	}
	for _, m := range moves {
		if m.TargetEndpoint == "drain-z1" || m.TargetEndpoint == "nearfull-z1" || m.TargetEndpoint == "unhealthy-z1" {
			t.Fatalf("safety rail violated: move targeted unsafe node %+v", m)
		}
		if m.TargetPressureAfterPPM > policy.MaxTargetDiskPPM {
			t.Fatalf("target pressure %d exceeded hard rail %d: %+v", m.TargetPressureAfterPPM, policy.MaxTargetDiskPPM, m)
		}
	}

	// Verify hard refusal when ONLY near-full healthy nodes exist (no safe capacity).
	noSafeCapacity := ClusterState{
		Tick: 2,
		Nodes: []NodeState{
			{ID: "drain-z1", FailureDomain: "z1", Healthy: true, Draining: true, DiskUsedBytes: 500, DiskCapacityBytes: 1000},
			{ID: "ok-z2", FailureDomain: "z2", Healthy: true, DiskUsedBytes: 500, DiskCapacityBytes: 1000},
			{ID: "ok-z3", FailureDomain: "z3", Healthy: true, DiskUsedBytes: 500, DiskCapacityBytes: 1000},
			{ID: "full-z1", FailureDomain: "z1", Healthy: true, DiskUsedBytes: 840, DiskCapacityBytes: 1000},
		},
		Ranges: []RangeState{
			{ID: 99, Distribution: "d", Shard: "s99", Replicas: []int{0, 1, 2}, SizeBytes: 50},
		},
	}
	moves, stats, err = planner.Plan(noSafeCapacity)
	if err != nil || len(moves) != 0 || stats.SkippedCapacityRail == 0 {
		t.Fatalf("unsafe capacity move should be refused: moves=%+v stats=%+v err=%v", moves, stats, err)
	}
}

func TestPlannerFailureDomainPreservationAndRepair(t *testing.T) {
	policy := DefaultPlannerPolicy()
	planner, err := NewPlanner(policy)
	if err != nil {
		t.Fatal(err)
	}

	// Range 1 has two replicas co-located in zone z1 ([n0(z1), n1(z1), n2(z2)]).
	// Even though load is identical across all nodes, planner MUST repair failure-domain diversity
	// by moving one z1 replica onto n3(z3), NEVER onto n4(z2)!
	state := ClusterState{
		Tick: 1,
		Nodes: []NodeState{
			{ID: "n0-z1", FailureDomain: "z1", Healthy: true, DiskUsedBytes: 400, DiskCapacityBytes: 1000},
			{ID: "n1-z1", FailureDomain: "z1", Healthy: true, DiskUsedBytes: 400, DiskCapacityBytes: 1000},
			{ID: "n2-z2", FailureDomain: "z2", Healthy: true, DiskUsedBytes: 400, DiskCapacityBytes: 1000},
			{ID: "n3-z3", FailureDomain: "z3", Healthy: true, DiskUsedBytes: 400, DiskCapacityBytes: 1000},
			{ID: "n4-z2", FailureDomain: "z2", Healthy: true, DiskUsedBytes: 100, DiskCapacityBytes: 1000},
		},
		Ranges: []RangeState{
			{ID: 1, Distribution: "d", Shard: "s1", Replicas: []int{0, 1, 2}, SizeBytes: 50},
		},
	}
	moves, stats, err := planner.Plan(state)
	if err != nil || len(moves) != 1 || stats.DomainRepairMoves != 1 {
		t.Fatalf("expected 1 failure-domain repair move, got moves=%+v stats=%+v err=%v", moves, stats, err)
	}
	if moves[0].Reason != MoveReasonFailureDomainRepair || moves[0].TargetEndpoint != "n3-z3" {
		t.Fatalf("repair move = %+v, want MoveReasonFailureDomainRepair -> n3-z3", moves[0])
	}

	// For a balanced 3-zone range where only hot-z1 wants relief, refuse moving
	// hot-z1 onto a cooler node in an already-used zone (z2).
	state2 := ClusterState{
		Tick: 2,
		Nodes: []NodeState{
			{ID: "hot-z1", FailureDomain: "z1", Healthy: true, DiskUsedBytes: 800, DiskCapacityBytes: 1000},
			{ID: "cool-z2a", FailureDomain: "z2", Healthy: true, DiskUsedBytes: 100, DiskCapacityBytes: 1000},
			{ID: "cool-z3", FailureDomain: "z3", Healthy: true, DiskUsedBytes: 100, DiskCapacityBytes: 1000},
			{ID: "cool-z2b", FailureDomain: "z2", Healthy: true, DiskUsedBytes: 100, DiskCapacityBytes: 1000},
		},
		Ranges: []RangeState{
			{ID: 2, Distribution: "d", Shard: "s2", Replicas: []int{0, 1, 2}, SizeBytes: 50},
		},
	}
	moves, stats, err = planner.Plan(state2)
	if err != nil || len(moves) != 0 || stats.SkippedFailureDomain == 0 {
		t.Fatalf("move degraded failure-domain diversity: moves=%+v stats=%+v err=%v", moves, stats, err)
	}

	// When mid-z2 is ALSO hotter than cool-z2b, planner must still block
	// hot-z1 -> cool-z2b (preserving z1/z2/z3 diversity) and instead allow
	// the zone-preserving move mid-z2 -> cool-z2b.
	state3 := ClusterState{
		Tick: 3,
		Nodes: []NodeState{
			{ID: "hot-z1", FailureDomain: "z1", Healthy: true, DiskUsedBytes: 800, DiskCapacityBytes: 1000},
			{ID: "mid-z2", FailureDomain: "z2", Healthy: true, DiskUsedBytes: 400, DiskCapacityBytes: 1000},
			{ID: "mid-z3", FailureDomain: "z3", Healthy: true, DiskUsedBytes: 400, DiskCapacityBytes: 1000},
			{ID: "cool-z2b", FailureDomain: "z2", Healthy: true, DiskUsedBytes: 100, DiskCapacityBytes: 1000},
		},
		Ranges: []RangeState{
			{ID: 3, Distribution: "d", Shard: "s3", Replicas: []int{0, 1, 2}, SizeBytes: 50},
		},
	}
	moves, stats, err = planner.Plan(state3)
	if err != nil || len(moves) != 1 || stats.SkippedFailureDomain == 0 ||
		moves[0].SourceEndpoint != "mid-z2" || moves[0].TargetEndpoint != "cool-z2b" {
		t.Fatalf("expected zone-preserving mid-z2->cool-z2b after blocking hot-z1: moves=%+v stats=%+v err=%v", moves, stats, err)
	}
}

func TestFailedReplicaPlannerEnforcesFailureDomainsAndHeadroom(t *testing.T) {
	cut := failedReplicaTestCut(t, 5)
	// Surviving voters are in failure domains 2 and 3.
	cut.Healthy[0].FailureDomain = 2
	cut.Healthy[1].FailureDomain = 3

	// Candidate 0: lowest load, but draining -> must reject!
	cut.Candidates[0].Load = 1
	cut.Candidates[0].FailureDomain = 1
	cut.Candidates[0].Draining = true
	// Candidate 1: low load, but disk 90% full -> must reject!
	cut.Candidates[1].Load = 2
	cut.Candidates[1].FailureDomain = 1
	cut.Candidates[1].DiskUsedBytes = 900
	cut.Candidates[1].DiskCapacityBytes = 1000
	// Candidate 2: low load, but memory 90% full -> must reject!
	cut.Candidates[2].Load = 3
	cut.Candidates[2].FailureDomain = 1
	cut.Candidates[2].MemoryUsedBytes = 900
	cut.Candidates[2].MemoryCapacityBytes = 1000
	// Candidate 3: low load, but collides with surviving failure domain 2 -> must reject!
	cut.Candidates[3].Load = 4
	cut.Candidates[3].FailureDomain = 2
	// Candidate 4: healthy, domain 1 (distinct!), 40% disk/mem -> MUST be selected!
	cut.Candidates[4].Load = 5
	cut.Candidates[4].FailureDomain = 1
	cut.Candidates[4].DiskUsedBytes = 400
	cut.Candidates[4].DiskCapacityBytes = 1000
	cut.Candidates[4].MemoryUsedBytes = 400
	cut.Candidates[4].MemoryCapacityBytes = 1000

	planned, err := PlanFailedReplicaReplacement(cut)
	if err != nil {
		t.Fatalf("PlanFailedReplicaReplacement failed: %v", err)
	}
	if planned.Plan.TargetMember() != cut.Candidates[4].Member {
		t.Fatalf("selected member %d, want domain-distinct healthy candidate %d",
			planned.Plan.TargetMember(), cut.Candidates[4].Member)
	}

	// If candidate 4 becomes unhealthy, replacement must fail closed.
	cut.Candidates[4].Unhealthy = true
	if _, err := PlanFailedReplicaReplacement(cut); !errors.Is(err, ErrReplacementUnavailable) {
		t.Fatalf("expected ErrReplacementUnavailable when no safe candidate exists, got %v", err)
	}
}

func make500RangeClusterState(nodeCount, rangeCount int, skewed bool) ClusterState {
	nodes := make([]NodeState, nodeCount)
	zones := []string{"zone-a", "zone-b", "zone-c"}
	for i := range nodes {
		nodes[i] = NodeState{
			ID:                  distribution.EndpointID(fmt.Sprintf("node-%02d", i)),
			FailureDomain:       zones[i%3],
			Healthy:             true,
			DiskCapacityBytes:   100_000,
			MemoryCapacityBytes: 100_000,
			LoadCapacity:        100_000,
			MaxReceives:         8,
			MaxSends:            8,
		}
	}
	ranges := make([]RangeState, rangeCount)
	for r := range ranges {
		var reps []int
		if skewed && r < rangeCount/2 {
			// Pack half of all ranges onto nodes 0, 1, 2 to create heavy 3-node skew.
			reps = []int{0, 1, 2}
		} else {
			base := (r % (nodeCount / 3)) * 3
			reps = []int{base % nodeCount, (base + 1) % nodeCount, (base + 2) % nodeCount}
		}
		const sizeBytes = uint64(250)
		const memBytes = uint64(200)
		const loadUnits = uint64(220)
		ranges[r] = RangeState{
			ID:           uint64(r + 1),
			Distribution: distribution.DistributionName(fmt.Sprintf("table-%d", r%10)),
			Shard:        distribution.ShardID(fmt.Sprintf("range-%03d", r)),
			Replicas:     reps,
			SizeBytes:    sizeBytes,
			MemoryBytes:  memBytes,
			Load:         loadUnits,
		}
		for _, n := range reps {
			nodes[n].DiskUsedBytes += sizeBytes
			nodes[n].MemoryUsedBytes += memBytes
			nodes[n].LoadUsed += loadUnits
		}
	}
	return ClusterState{Tick: 1, Nodes: nodes, Ranges: ranges}
}

func TestPlanner500RangeSkewConvergenceAndZeroOscillationRace(t *testing.T) {
	policy := DefaultPlannerPolicy()
	policy.MaxMovesPerTick = 8
	policy.MaxMovesPerSourceNode = 3
	policy.MaxMovesPerTargetNode = 3
	planner, err := NewPlanner(policy)
	if err != nil {
		t.Fatal(err)
	}
	state := make500RangeClusterState(15, 500, true)

	initialMax := uint64(0)
	for _, n := range state.Nodes {
		if p := utilizationPPM(n.DiskUsedBytes, n.DiskCapacityBytes); p > initialMax {
			initialMax = p
		}
	}

	var buf []PlannedMove
	totalMoves := 0
	settledZeroTicks := 0
	for tick := uint64(1); tick <= 220; tick++ {
		state.Tick = tick
		var err error
		buf, _, err = planner.PlanInto(state, buf)
		if err != nil {
			t.Fatalf("tick %d PlanInto failed: %v", tick, err)
		}
		if len(buf) == 0 {
			settledZeroTicks++
			continue
		}
		settledZeroTicks = 0
		for _, m := range buf {
			totalMoves++
			// Apply move to simulated cluster state and verify failure-domain preservation.
			r := &state.Ranges[m.RangeID-1]
			replaced := false
			for i, rep := range r.Replicas {
				if rep == m.SourceNode {
					r.Replicas[i] = m.TargetNode
					replaced = true
					break
				}
			}
			if !replaced {
				t.Fatalf("tick %d move referenced missing replica: %+v", tick, m)
			}
			state.Nodes[m.SourceNode].DiskUsedBytes -= r.SizeBytes
			state.Nodes[m.SourceNode].MemoryUsedBytes -= r.MemoryBytes
			state.Nodes[m.SourceNode].LoadUsed -= r.Load
			state.Nodes[m.TargetNode].DiskUsedBytes += r.SizeBytes
			state.Nodes[m.TargetNode].MemoryUsedBytes += r.MemoryBytes
			state.Nodes[m.TargetNode].LoadUsed += r.Load

			// Verify every range retains 3 distinct failure domains.
			z0 := state.Nodes[r.Replicas[0]].FailureDomain
			z1 := state.Nodes[r.Replicas[1]].FailureDomain
			z2 := state.Nodes[r.Replicas[2]].FailureDomain
			if z0 == z1 || z0 == z2 || z1 == z2 {
				t.Fatalf("tick %d move %+v broke failure domains: %s, %s, %s", tick, m, z0, z1, z2)
			}
		}
	}

	finalMax := uint64(0)
	for _, n := range state.Nodes {
		if p := utilizationPPM(n.DiskUsedBytes, n.DiskCapacityBytes); p > finalMax {
			finalMax = p
		}
	}
	if totalMoves == 0 || finalMax >= initialMax || finalMax > 350_000 {
		t.Fatalf("skew did not converge: moves=%d initialMax=%d finalMax=%d", totalMoves, initialMax, finalMax)
	}
	if settledZeroTicks < 10 {
		t.Fatalf("cluster failed to settle cleanly (possible oscillation): settledZeroTicks=%d totalMoves=%d finalMax=%d",
			settledZeroTicks, totalMoves, finalMax)
	}

	// Exercise concurrent PlanInto / RecordMoveFailure / PruneCooldowns under -race.
	var wg sync.WaitGroup
	for worker := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			localBuf := make([]PlannedMove, 0, 16)
			for iter := range 20 {
				localState := state
				localState.Tick = uint64(100 + id*20 + iter)
				_, _, _ = planner.PlanInto(localState, localBuf)
				if iter%5 == 0 {
					planner.RecordMoveFailure(uint64(id+1), localState.Tick)
					planner.PruneCooldowns(localState.Tick)
				}
			}
		}(worker)
	}
	wg.Wait()
}

func BenchmarkPlanner500RangesSteadyState(b *testing.B) {
	policy := DefaultPlannerPolicy()
	policy.AutoRecordCooldowns = false
	planner, err := NewPlanner(policy)
	if err != nil {
		b.Fatal(err)
	}
	state := make500RangeClusterState(15, 500, false)
	buf := make([]PlannedMove, 0, policy.MaxMovesPerTick)
	// Warm scratch buffers once.
	if _, _, err := planner.PlanInto(state, buf); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		state.Tick++
		buf, _, err = planner.PlanInto(state, buf)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPlanner500RangesSkewedRebalance(b *testing.B) {
	policy := DefaultPlannerPolicy()
	policy.AutoRecordCooldowns = false
	planner, err := NewPlanner(policy)
	if err != nil {
		b.Fatal(err)
	}
	state := make500RangeClusterState(15, 500, true)
	buf := make([]PlannedMove, 0, policy.MaxMovesPerTick)
	if _, _, err := planner.PlanInto(state, buf); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		state.Tick++
		buf, _, err = planner.PlanInto(state, buf)
		if err != nil {
			b.Fatal(err)
		}
		if len(buf) == 0 {
			b.Fatal("expected skewed rebalance moves")
		}
	}
}
