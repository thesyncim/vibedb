package gateway

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/shardservice/shardtest"
)

// hedgeTestTransport answers probes through ProbeReplicated, as production
// clients do, with a per-member delay or a hang until the probe's context
// ends.
type hedgeTestTransport struct {
	*followerReadTestTransport
	probeMu sync.Mutex
	hang    map[uint64]bool
	delay   map[uint64]time.Duration
	probes  map[uint64]int
}

func (c *hedgeTestTransport) ProbeReplicated(ctx context.Context, route ReplicatedRoute, endpoint ReplicatedEndpoint,
	capability serviceauthz.Capability,
) (*shardservice.ReplicatedResponse, error) {
	c.probeMu.Lock()
	c.probes[endpoint.Member]++
	hang, delay := c.hang[endpoint.Member], c.delay[endpoint.Member]
	c.probeMu.Unlock()
	if hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return c.followerReadTestTransport.DoReplicated(ctx, endpoint, &shardservice.ReplicatedRequest{
		Operation: shardservice.ReplicatedProbe, Capability: capability,
		Fence: shardservice.ReplicatedFence{Group: route.Group, AllocationGeneration: route.AllocationGeneration, Command: route.Command},
	})
}

// parallelReplicatedDiscovery opts leader discovery into its hedged sweep,
// as the production authenticated and node clients do.
func (*hedgeTestTransport) parallelReplicatedDiscovery() {}

func (c *hedgeTestTransport) set(member uint64, hang bool, delay time.Duration) {
	c.probeMu.Lock()
	defer c.probeMu.Unlock()
	c.hang[member], c.delay[member] = hang, delay
}

func (c *hedgeTestTransport) probeCount(member uint64) int {
	c.probeMu.Lock()
	defer c.probeMu.Unlock()
	return c.probes[member]
}

// The attempt timeout is far above every bound asserted below, so only
// hedging can explain a fast read.
const hedgeTestAttemptTimeout = 3 * time.Second

func newHedgeTestExecutor(t testing.TB) (*ReplicatedExecutor, *hedgeTestTransport) {
	t.Helper()
	_, inner := newFollowerReadTestExecutor(t, hedgeTestAttemptTimeout)
	client := &hedgeTestTransport{followerReadTestTransport: inner,
		hang: map[uint64]bool{}, delay: map[uint64]time.Duration{}, probes: map[uint64]int{}}
	executor, err := NewReplicatedExecutor(client, 3, hedgeTestAttemptTimeout)
	if err != nil {
		t.Fatal(err)
	}
	return executor, client
}

func hedgeTestStaleRead(t *testing.T, executor *ReplicatedExecutor, client *hedgeTestTransport) (time.Duration, uint64) {
	t.Helper()
	req := followerReadTestRequest(client.route)
	req.ReadPolicy, req.ReadCut = shardservice.ReadStale, hlc.Timestamp{WallTime: 1}
	started := time.Now()
	result, err := executor.QuerySQLDirect(followerReadContext(t), client.route, req, nil)
	elapsed := time.Since(started)
	if err != nil || result == nil || result.Rows.Len() != 1 {
		t.Fatalf("stale read result=%+v err=%v", result, err)
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	return elapsed, client.queries[len(client.queries)-1].member
}

// hedgeTestBound is the ceiling for a read that a hedge must rescue: far
// below the attempt timeout, far above the hedge floor plus scheduling.
const hedgeTestBound = 500 * time.Millisecond

func TestReplicaReadHedgesAHangingFirstMemberAndThenAvoidsIt(t *testing.T) {
	executor, client := newHedgeTestExecutor(t)
	first := client.route.Replicas[0].Member
	if first == client.leader {
		t.Fatal("fixture: the first route member must be a follower")
	}
	client.set(first, true, 0)
	elapsed, served := hedgeTestStaleRead(t, executor, client)
	if elapsed > hedgeTestBound || served == first || served == client.leader {
		t.Fatalf("first read elapsed=%s served=%d, want another follower within %s", elapsed, served, hedgeTestBound)
	}
	if got := executor.ReadServingSnapshot(); got.StaleProbeHedges != 1 || got.StaleProbeHedgeWins != 1 {
		t.Fatalf("hedge counters %+v, want one sent and won", got)
	}
	probes := client.probeCount(first)
	for range 10 {
		if elapsed, served := hedgeTestStaleRead(t, executor, client); elapsed > 100*time.Millisecond || served == first {
			t.Fatalf("later read elapsed=%s served=%d, want no wait on the missed member", elapsed, served)
		}
	}
	if got := client.probeCount(first); got != probes {
		t.Fatalf("missed member probed %d more times while others answered", got-probes)
	}
	if got := executor.ReadServingSnapshot(); got.StaleProbeHedges != 1 {
		t.Fatalf("later reads hedged: %+v", got)
	}
}

func TestReplicaReadMissedMemberRecoversByAnswering(t *testing.T) {
	executor, client := newHedgeTestExecutor(t)
	first := client.route.Replicas[0].Member
	var other uint64
	for _, replica := range client.route.Replicas {
		if replica.Member != first && replica.Member != client.leader {
			other = replica.Member
		}
	}
	client.set(first, true, 0)
	hedgeTestStaleRead(t, executor, client)
	// The member thaws and the follower that replaced it freezes: the
	// missed member is the only follower left and is used again.
	client.set(first, false, 0)
	client.set(other, true, 0)
	elapsed, served := hedgeTestStaleRead(t, executor, client)
	if served != first || elapsed > hedgeTestBound {
		t.Fatalf("recovery read served=%d elapsed=%s, want member %d within %s", served, elapsed, first, hedgeTestBound)
	}
	// Having answered, it is ordered ahead of the frozen one again.
	for range 5 {
		if elapsed, served := hedgeTestStaleRead(t, executor, client); served != first || elapsed > 100*time.Millisecond {
			t.Fatalf("after recovery served=%d elapsed=%s", served, elapsed)
		}
	}
}

func TestReplicaReadAllMembersSlowStillAnswers(t *testing.T) {
	executor, client := newHedgeTestExecutor(t)
	for _, replica := range client.route.Replicas {
		client.set(replica.Member, false, 40*time.Millisecond)
	}
	for range 3 {
		if elapsed, _ := hedgeTestStaleRead(t, executor, client); elapsed > hedgeTestBound {
			t.Fatalf("slow members read elapsed=%s", elapsed)
		}
	}
	// A hedge sent while both are slow finds no winner faster than the
	// primary, or one; either way the read answered.
	if got := executor.ReadServingSnapshot(); got.StaleProbeHedges == 0 {
		t.Fatalf("40 ms probes against a 5 ms cold hedge floor sent no hedge: %+v", got)
	}
}

func TestReplicaReadHedgeKeepsAdmission(t *testing.T) {
	executor, client := newHedgeTestExecutor(t)
	first := client.route.Replicas[0].Member
	client.set(first, true, 0)
	client.mu.Lock()
	client.staleNotClosed = true
	client.mu.Unlock()
	req := followerReadTestRequest(client.route)
	req.ReadPolicy, req.ReadCut = shardservice.ReadStale, hlc.Timestamp{WallTime: 1}
	started := time.Now()
	result, err := executor.QuerySQLDirect(followerReadContext(t), client.route, req, nil)
	elapsed := time.Since(started)
	// The hedged follower refuses the cut; the read falls through to the
	// leader barrier and a follower leg at its floor, never past admission.
	if err != nil || result == nil || elapsed > 2*hedgeTestBound {
		t.Fatalf("result=%+v err=%v elapsed=%s", result, err, elapsed)
	}
	got := executor.ReadServingSnapshot()
	if got.StaleLeaderFallback != 1 || got.StaleFollowerClosed != 0 || got.StaleLeaderClosed != 0 {
		t.Fatalf("not-closed read counters %+v, want one leader fallback", got)
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	for _, query := range client.queries {
		if query.member == first {
			t.Fatalf("hanging member served %+v", query)
		}
		if query.policy == shardservice.ReadFollower && query.floor != client.floor {
			t.Fatalf("follower leg without the barrier floor: %+v", query)
		}
	}
}

func TestReplicaReadFollowerPolicyHedges(t *testing.T) {
	executor, client := newHedgeTestExecutor(t)
	first := client.route.Replicas[0].Member
	client.set(first, true, 0)
	started := time.Now()
	result, err := executor.QuerySQLDirect(followerReadContext(t), client.route, followerReadTestRequest(client.route), nil)
	if err != nil || result == nil || string(shardtest.JSONRow(&result.Rows, 0)[0].Bytes) != `"follower"` || time.Since(started) > hedgeTestBound {
		t.Fatalf("follower read result=%+v err=%v elapsed=%s", result, err, time.Since(started))
	}
	if got := executor.ReadServingSnapshot(); got.FollowerProbeHedges != 1 || got.FollowerProbeHedgeWins != 1 || got.FollowerServedFollower != 1 {
		t.Fatalf("follower hedge counters %+v", got)
	}
}

// TestReplicaReadUnhedgedDiscoveryAllocatesOnlyItsProbes proves the
// hedge machinery adds no allocation when each candidate answers in
// time: discovery costs what the bounded probes it issues do.
func TestReplicaReadUnhedgedDiscoveryAllocatesOnlyItsProbes(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("the race detector allocates and drops sync.Pool entries")
	}
	executor, client := newHedgeTestExecutor(t)
	ctx := followerReadContext(t)
	route := client.route
	// Warm the table and the hedger pool.
	for range 10 {
		if _, _, err := executor.discoverFollowerOrReplica(ctx, route, 0, serviceauthz.CapabilityDataRead, nil, replicaReadStale); err != nil {
			t.Fatal(err)
		}
	}
	var follower ReplicatedEndpoint
	for _, replica := range route.Replicas {
		if replica.Member != client.leader {
			follower = replica
			break
		}
	}
	before := 0
	for _, replica := range route.Replicas {
		before += client.probeCount(replica.Member)
	}
	single := testing.AllocsPerRun(200, func() {
		probeCtx, cancel := context.WithTimeout(ctx, hedgeTestAttemptTimeout)
		_ = executor.probeReplicatedBounded(probeCtx, route, follower, serviceauthz.CapabilityDataRead)
		cancel()
	})
	discovery := testing.AllocsPerRun(200, func() {
		if _, _, err := executor.discoverFollowerOrReplica(ctx, route, 0, serviceauthz.CapabilityDataRead, nil, replicaReadStale); err != nil {
			t.Fatal(err)
		}
	})
	if got := executor.ReadServingSnapshot(); got.StaleProbeHedges != 0 {
		t.Fatalf("instant probes were hedged: %+v", got)
	}
	after := 0
	for _, replica := range route.Replicas {
		after += client.probeCount(replica.Member)
	}
	// AllocsPerRun runs each function once more than its count; the single
	// probe loop above probed too.
	// The average is over 201 discoveries that do not all probe the same
	// number of replicas, so compare against the per-discovery maximum.
	probes := float64(after-before-201) / 201
	if probes < 1 || discovery > single*math.Ceil(probes) {
		t.Fatalf("unhedged discovery allocs=%.1f over %.2f probes, one bounded probe allocs=%.1f", discovery, probes, single)
	}
}

func TestReplicaHealthTable(t *testing.T) {
	var table replicaHealthTable
	key := uint64(12345)
	if ewma, misses := table.health(key); ewma != 0 || misses != 0 {
		t.Fatalf("cold member ewma=%s misses=%d", ewma, misses)
	}
	table.answered(key, 4*time.Millisecond)
	table.answered(key, 8*time.Millisecond)
	if ewma, _ := table.health(key); ewma != 5*time.Millisecond {
		t.Fatalf("ewma=%s want 5ms", ewma)
	}
	table.missed(key)
	table.missed(key)
	if ewma, misses := table.health(key); ewma != 5*time.Millisecond || misses != 2 {
		t.Fatalf("after misses ewma=%s misses=%d", ewma, misses)
	}
	table.answered(key, 5*time.Millisecond)
	if _, misses := table.health(key); misses != 0 {
		t.Fatalf("answer did not clear misses: %d", misses)
	}
	// A colliding key claims the slot; the evicted key reads as cold.
	other := key + replicaHealthSlots
	table.missed(other)
	if ewma, misses := table.health(key); ewma != 0 || misses != 0 {
		t.Fatalf("evicted key ewma=%s misses=%d", ewma, misses)
	}
	if replicaHedgeDelay(0) != replicaHedgeFloor || replicaHedgeDelay(10*time.Millisecond) != 30*time.Millisecond {
		t.Fatal("hedge delay")
	}
}

func TestReplicaReadLoadBalancesHealthyFollowers(t *testing.T) {
	executor, client := newHedgeTestExecutor(t)
	route := client.route
	var followers []ReplicatedEndpoint
	var leader ReplicatedEndpoint
	for _, r := range route.Replicas {
		if r.Member == client.leader {
			leader = r
		} else {
			followers = append(followers, r)
		}
	}
	if len(followers) != 2 {
		t.Fatalf("expected 2 followers, got %d", len(followers))
	}
	// Seed leader hint and nearly identical healthy follower EWMAs (5µs apart).
	executor.leaderHints.publish(route, leader, shardservice.ReplicatedMemberState{
		Fence: shardservice.ReplicatedFence{
			Group: route.Group, AllocationGeneration: route.AllocationGeneration,
			Command: route.Command, MemberID: leader.Member,
			StoreID: leader.StoreID, NodeIncarnation: leader.NodeIncarnation, Term: 1,
		},
		LeaderID: leader.Member,
	})
	executor.replicaHealth.answered(replicaHealthKey(route.Group, followers[0].Member), 200*time.Microsecond)
	executor.replicaHealth.answered(replicaHealthKey(route.Group, followers[1].Member), 205*time.Microsecond)
	executor.replicaHealth.answered(replicaHealthKey(route.Group, leader.Member), 100*time.Microsecond)

	const totalReads = 40
	counts := make(map[uint64]int, 3)
	for range totalReads {
		_, served := hedgeTestStaleRead(t, executor, client)
		counts[served]++
	}
	if counts[leader.Member] != 0 {
		t.Fatalf("hinted leader served %d reads despite healthy followers (counts=%v)", counts[leader.Member], counts)
	}
	if counts[followers[0].Member] != totalReads/2 || counts[followers[1].Member] != totalReads/2 {
		t.Fatalf("unbalanced follower distribution: counts=%v, want %d each", counts, totalReads/2)
	}

	// Slow/degraded follower outside the healthy EWMA band stays ranked strictly lower.
	executor.replicaHealth.answered(replicaHealthKey(route.Group, followers[0].Member), 200*time.Microsecond)
	for range 12 {
		executor.replicaHealth.answered(replicaHealthKey(route.Group, followers[1].Member), 25*time.Millisecond)
	}
	var order [AbsoluteMaxReplicatedRouteMembers]uint8
	var keys [AbsoluteMaxReplicatedRouteMembers]uint64
	for range 10 {
		n := executor.replicaProbeOrder(route, 0, nil, &order, &keys)
		if n != 3 {
			t.Fatalf("replicaProbeOrder count = %d, want 3", n)
		}
		if route.Replicas[order[0]].Member != followers[0].Member {
			t.Fatalf("fast follower not first: got %d, want %d", route.Replicas[order[0]].Member, followers[0].Member)
		}
		if route.Replicas[order[1]].Member != followers[1].Member {
			t.Fatalf("slow follower not second: got %d, want %d", route.Replicas[order[1]].Member, followers[1].Member)
		}
		if route.Replicas[order[2]].Member != leader.Member {
			t.Fatalf("hinted leader not ranked after followers: got %d, want %d", route.Replicas[order[2]].Member, leader.Member)
		}
	}

	// Explicit attempt > 0 rotates deterministically across equivalently healthy followers without consuming replicaRR.
	for range 20 {
		executor.replicaHealth.answered(replicaHealthKey(route.Group, followers[1].Member), 210*time.Microsecond)
	}
	beforeRR := executor.replicaHealth.rr.Load()
	executor.replicaProbeOrder(route, 1, nil, &order, &keys)
	firstAttempt1 := route.Replicas[order[0]].Member
	executor.replicaProbeOrder(route, 1, nil, &order, &keys)
	secondAttempt1 := route.Replicas[order[0]].Member
	executor.replicaProbeOrder(route, 2, nil, &order, &keys)
	attempt2 := route.Replicas[order[0]].Member
	if executor.replicaHealth.rr.Load() != beforeRR {
		t.Fatalf("explicit attempt > 0 modified replicaRR (%d -> %d)", beforeRR, executor.replicaHealth.rr.Load())
	}
	if firstAttempt1 != secondAttempt1 {
		t.Fatalf("attempt=1 not deterministic: %d vs %d", firstAttempt1, secondAttempt1)
	}
	if firstAttempt1 == attempt2 {
		t.Fatalf("attempt=1 and attempt=2 did not rotate healthy followers: both picked %d", firstAttempt1)
	}
}
