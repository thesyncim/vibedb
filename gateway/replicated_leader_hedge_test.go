package gateway

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// leaderHedgeTestTransport also hangs every request (not only probes) to a
// frozen member, as a SIGSTOPped process does.
type leaderHedgeTestTransport struct {
	*hedgeTestTransport
	frozen map[uint64]bool
}

func (c *leaderHedgeTestTransport) DoReplicated(ctx context.Context, endpoint ReplicatedEndpoint, req *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	c.probeMu.Lock()
	frozen := c.frozen[endpoint.Member]
	c.probeMu.Unlock()
	if frozen {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return c.hedgeTestTransport.DoReplicated(ctx, endpoint, req)
}

func (c *leaderHedgeTestTransport) freeze(member uint64) {
	c.probeMu.Lock()
	defer c.probeMu.Unlock()
	c.frozen[member] = true
	c.hang[member] = true
}

func newLeaderHedgeTestExecutor(t testing.TB, attemptTimeout time.Duration) (*ReplicatedExecutor, *leaderHedgeTestTransport) {
	t.Helper()
	_, inner := newFollowerReadTestExecutor(t, attemptTimeout)
	client := &leaderHedgeTestTransport{hedgeTestTransport: &hedgeTestTransport{followerReadTestTransport: inner,
		hang: map[uint64]bool{}, delay: map[uint64]time.Duration{}, probes: map[uint64]int{}}, frozen: map[uint64]bool{}}
	executor, err := NewReplicatedExecutor(client, 3, attemptTimeout)
	if err != nil {
		t.Fatal(err)
	}
	// One follower read publishes the leader hint the tests start from.
	if _, _, err := executor.QuerySQLDirect(followerReadContext(t), inner.route, followerReadTestRequest(inner.route), nil); err != nil {
		t.Fatal(err)
	}
	if endpoint, state, ok := executor.leaderHints.lookup(inner.route); !ok || endpoint.Member != inner.leader || state.Fence.Term != 3 {
		t.Fatalf("fixture hint=%+v %+v %t", endpoint, state.Fence, ok)
	}
	return executor, client
}

// elect makes newLeader lead every live member in a higher term.
func (c *leaderHedgeTestTransport) elect(newLeader uint64, term uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.leader = newLeader
	c.terms = map[uint64]uint64{}
	for _, replica := range c.route.Replicas {
		c.terms[replica.Member] = term
	}
}

func TestLeaderRequestHedgesPastAFrozenHintedLeader(t *testing.T) {
	executor, client := newLeaderHedgeTestExecutor(t, 3*time.Second)
	old := client.leader
	client.freeze(old)
	client.elect(1, 4)
	started := time.Now()
	result, _, err := executor.QuerySQLDirect(followerReadContext(t), client.route, followerReadTestRequest(client.route), nil)
	elapsed := time.Since(started)
	if err != nil || result == nil || elapsed > 500*time.Millisecond {
		t.Fatalf("follower read after the hinted leader froze: result=%+v err=%v elapsed=%s", result, err, elapsed)
	}
	endpoint, state, ok := executor.leaderHints.lookup(client.route)
	if !ok || endpoint.Member != 1 || state.Fence.Term != 4 {
		t.Fatalf("hint after hedge=%d term=%d ok=%t, want member 1 term 4", endpoint.Member, state.Fence.Term, ok)
	}
	if !executor.leaderHintMissed(client.route, old) {
		t.Fatal("the frozen leader is not recorded as missed")
	}
	// A late answer from the frozen leader's term cannot regress the hint.
	oldEndpoint, _ := replicatedCandidateByMember(client.route, old)
	client.mu.Lock()
	lateState := client.state(old, 5)
	client.mu.Unlock()
	lateState.Fence.Term, lateState.LeaderID = 3, old
	executor.leaderHints.publish(client.route, oldEndpoint, lateState)
	if endpoint, state, _ := executor.leaderHints.lookup(client.route); endpoint.Member != 1 || state.Fence.Term != 4 {
		t.Fatalf("late term-3 answer regressed the hint to member %d term %d", endpoint.Member, state.Fence.Term)
	}
	if got := executor.ReadServingSnapshot(); got.LeaderHedges.Barrier != 1 || got.LeaderHedgeWins.Barrier != 1 ||
		got.LeaderAborts.Barrier != 1 || got.LeaderAborts.Proposal != 0 {
		t.Fatalf("leader hedge counters %+v", got)
	}
	// Later leader requests start from the new leader and never wait.
	for range 5 {
		started := time.Now()
		if _, _, err := executor.QuerySQLDirect(followerReadContext(t), client.route, followerReadTestRequest(client.route), nil); err != nil || time.Since(started) > 100*time.Millisecond {
			t.Fatalf("later follower read err=%v elapsed=%s", err, time.Since(started))
		}
	}
	if got := executor.ReadServingSnapshot(); got.LeaderHedges.Barrier != 1 {
		t.Fatalf("later requests hedged again: %+v", got)
	}
}

// TestLeaderRequestMovesOnceTheElectionEnds: the hinted leader froze before
// anyone was elected. The request waits for the election, as documented, and
// moves to the new leader soon after it exists rather than at the attempt
// timeout.
func TestLeaderRequestMovesOnceTheElectionEnds(t *testing.T) {
	executor, client := newLeaderHedgeTestExecutor(t, 3*time.Second)
	client.freeze(client.leader)
	const election = 300 * time.Millisecond
	elected := time.AfterFunc(election, func() { client.elect(1, 4) })
	defer elected.Stop()
	started := time.Now()
	result, _, err := executor.QuerySQLDirect(followerReadContext(t), client.route, followerReadTestRequest(client.route), nil)
	elapsed := time.Since(started)
	// The sweep interval backs off to at most 16 hedge delays (320 ms).
	if err != nil || result == nil || elapsed < election || elapsed > election+time.Second {
		t.Fatalf("read across an election: result=%+v err=%v elapsed=%s", result, err, elapsed)
	}
	if endpoint, state, ok := executor.leaderHints.lookup(client.route); !ok || endpoint.Member != 1 || state.Fence.Term != 4 {
		t.Fatalf("hint after the election=%d term=%d ok=%t", endpoint.Member, state.Fence.Term, ok)
	}
}

// TestLeaderRequestAcrossALeaderlessTermMovesWhenElected: the hinted leader
// froze and the others entered a higher term with no leader yet. The request
// leaves the frozen hint, and fresh discovery does not wait out the frozen
// member's attempt timeout on every sweep: the request completes soon after
// the election.
func TestLeaderRequestAcrossALeaderlessTermMovesWhenElected(t *testing.T) {
	executor, client := newLeaderHedgeTestExecutor(t, 3*time.Second)
	client.freeze(client.leader)
	client.elect(0, 4)
	const election = 300 * time.Millisecond
	elected := time.AfterFunc(election, func() { client.elect(1, 5) })
	defer elected.Stop()
	started := time.Now()
	result, _, err := executor.QuerySQLDirect(followerReadContext(t), client.route, followerReadTestRequest(client.route), nil)
	elapsed := time.Since(started)
	if err != nil || result == nil || elapsed < election || elapsed > election+time.Second {
		t.Fatalf("read across a leaderless term: result=%+v err=%v elapsed=%s", result, err, elapsed)
	}
	if endpoint, state, ok := executor.leaderHints.lookup(client.route); !ok || endpoint.Member != 1 || state.Fence.Term != 5 {
		t.Fatalf("hint after the election=%d term=%d ok=%t", endpoint.Member, state.Fence.Term, ok)
	}
}

func TestLeaderRequestHedgeNeverRegressesTheHint(t *testing.T) {
	executor, client := newLeaderHedgeTestExecutor(t, 3*time.Second)
	// A slow but live leader: the hedge fires, every other member still
	// reports the hinted term, so the request waits for its own answer.
	client.mu.Lock()
	client.barrierDelay = 80 * time.Millisecond
	client.mu.Unlock()
	if _, _, err := executor.QuerySQLDirect(followerReadContext(t), client.route, followerReadTestRequest(client.route), nil); err != nil {
		t.Fatal(err)
	}
	endpoint, state, ok := executor.leaderHints.lookup(client.route)
	if !ok || endpoint.Member != client.leader || state.Fence.Term != 3 {
		t.Fatalf("hint=%d term=%d ok=%t, want the slow leader kept", endpoint.Member, state.Fence.Term, ok)
	}
	if got := executor.ReadServingSnapshot(); got.LeaderHedges.Barrier == 0 || got.LeaderHedgeWins.Barrier != 0 || got.LeaderAborts.Barrier != 0 {
		t.Fatalf("same-term probes superseded a live leader: %+v", got)
	}
	if executor.leaderHintMissed(client.route, client.leader) {
		t.Fatal("a slow live leader was recorded as missed")
	}
}

func TestLeaderRequestWithoutANewLeaderStillWaitsForTheElection(t *testing.T) {
	executor, client := newLeaderHedgeTestExecutor(t, 100*time.Millisecond)
	client.freeze(client.leader)
	// The others moved to a higher term but have elected no one yet.
	client.elect(0, 4)
	_, _, err := executor.QuerySQLDirect(followerReadContext(t), client.route, followerReadTestRequest(client.route), nil)
	if !errors.Is(err, ErrReplicatedLeader) {
		t.Fatalf("leaderless err=%v, want the documented retryable ErrReplicatedLeader", err)
	}
	if _, _, ok := executor.leaderHints.lookup(client.route); ok {
		t.Fatal("a leaderless term left a hint")
	}
}

// TestLeaderWatchAddsNoAllocation proves the watch on a request that answers
// in time costs nothing beyond the attempt context the request created before
// (the request's own attempt fence reuses the watch's).
func TestLeaderWatchAddsNoAllocation(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("the race detector allocates and drops sync.Pool entries")
	}
	executor, client := newLeaderHedgeTestExecutor(t, 3*time.Second)
	_, state, _ := executor.leaderHints.lookup(client.route)
	ctx := followerReadContext(t)
	before := testing.AllocsPerRun(200, func() {
		callCtx, cancel := tightenTimeout(ctx, executor.attemptTimeout)
		cancel()
		_ = callCtx
	})
	after := testing.AllocsPerRun(200, func() {
		callCtx, watch := executor.watchLeaderCall(ctx, client.route, state, 0, leaderCallProposal)
		inner, cancel := tightenTimeout(callCtx, executor.attemptTimeout)
		cancel()
		_ = inner
		watch.finish(true)
	})
	if after > before {
		t.Fatalf("watched request allocs=%.1f, unwatched=%.1f", after, before)
	}
}

// TestLeaderProposalIsNeverAbortedByTheWatch: while a proposal is in flight
// to the hinted leader, another member is seen leading a newer term, as in a
// planned leadership transfer. The watch prepares the next request (the hint
// moves, the old leader is marked missed) but leaves the proposal running: only
// the hinted member's own answer, a transport failure or the attempt timeout
// may end it. An idempotent read in the same position is aborted and retried.
func TestLeaderProposalIsNeverAbortedByTheWatch(t *testing.T) {
	for _, class := range []leaderCallClass{leaderCallProposal, leaderCallRead, leaderCallBarrier} {
		t.Run(class.String(), func(t *testing.T) {
			executor, client := newLeaderHedgeTestExecutor(t, 3*time.Second)
			_, hinted, _ := executor.leaderHints.lookup(client.route)
			old := hinted.Fence.MemberID
			client.elect(1, 4)
			callCtx, watch := executor.watchLeaderCall(followerReadContext(t), client.route, hinted, 0, class)
			deadline := time.Now().Add(2 * time.Second)
			for {
				if endpoint, _, ok := executor.leaderHints.lookup(client.route); ok && endpoint.Member == 1 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("the watch never moved the hint to the newer leader")
				}
				time.Sleep(5 * time.Millisecond)
			}
			// The abort, when there is one, follows the hint move in the same
			// sweep; give it the time a sweep takes.
			time.Sleep(20 * time.Millisecond)
			aborted := callCtx.Err() != nil
			superseded := watch.finish(!aborted)
			got := executor.ReadServingSnapshot()
			if !executor.leaderHintMissed(client.route, old) {
				t.Fatal("the superseded leader is not marked missed")
			}
			if class == leaderCallProposal {
				if aborted || superseded || got.LeaderAborts.Proposal != 0 || got.LeaderHedgeWins.Proposal != 1 {
					t.Fatalf("proposal aborted=%t superseded=%t counters=%+v", aborted, superseded, got)
				}
				return
			}
			aborts := got.LeaderAborts.Read + got.LeaderAborts.Barrier
			if !aborted || !superseded || aborts != 1 {
				t.Fatalf("%s aborted=%t superseded=%t counters=%+v", class, aborted, superseded, got)
			}
		})
	}
}

// TestLeaderDiscoverySweepSkipsOnlyAMissedMemberOfALeaderlessMajority: a
// fresh discovery sweep stops waiting for a member that already missed only
// when a majority answered that it follows no leader. A follower naming the
// silent member as its leader keeps the sweep waiting for it.
func TestLeaderDiscoverySweepSkipsOnlyAMissedMemberOfALeaderlessMajority(t *testing.T) {
	const attempt = 400 * time.Millisecond
	for _, tc := range []struct {
		name       string
		leaderless bool
	}{{"leaderless-majority", true}, {"followers-name-the-silent-member", false}} {
		t.Run(tc.name, func(t *testing.T) {
			executor, client := newLeaderHedgeTestExecutor(t, attempt)
			silent := client.leader
			client.freeze(silent)
			executor.replicaHealth.missed(replicaHealthKey(client.route.Group, silent))
			if tc.leaderless {
				client.elect(0, 4)
			}
			started := time.Now()
			_, _, err := executor.discoverLeaderOnce(followerReadContext(t), client.route, 0, 0)
			elapsed := time.Since(started)
			if !errors.Is(err, errReplicatedLeaderUnobserved) {
				t.Fatalf("err=%v, want the retryable unobserved result", err)
			}
			if tc.leaderless && elapsed > attempt/2 {
				t.Fatalf("leaderless sweep waited %s for a missed member", elapsed)
			}
			if !tc.leaderless && elapsed < attempt*3/4 {
				t.Fatalf("sweep returned after %s although followers name the silent member", elapsed)
			}
		})
	}
}

type blockingLeaderProbe struct {
	*leaderHedgeTestTransport
	started  chan struct{}
	finished chan uint64
}

func (c *blockingLeaderProbe) ProbeReplicated(ctx context.Context, route ReplicatedRoute, _ ReplicatedEndpoint, _ serviceauthz.Capability) (*shardservice.ReplicatedResponse, error) {
	c.started <- struct{}{}
	<-ctx.Done()
	c.finished <- route.Replicas[0].Member
	return nil, ctx.Err()
}

// A direct SQL route can point into storage reused by the next statement.
func TestLeaderWatchDrainsBeforeRouteReuse(t *testing.T) {
	executor, client := newLeaderHedgeTestExecutor(t, 5*time.Second)
	_, hinted, _ := executor.leaderHints.lookup(client.route)
	n := len(client.route.Replicas) - 1
	probe := &blockingLeaderProbe{client, make(chan struct{}, n), make(chan uint64, n)}
	executor.client = probe
	_, watch := executor.watchLeaderCall(followerReadContext(t), client.route, hinted, 0, leaderCallRead)
	deadline := time.After(3 * time.Second)
	for range n {
		select {
		case <-probe.started:
		case <-deadline:
			watch.finish(true)
			t.Fatal("leader probes did not start")
		}
	}
	want := client.route.Replicas[0].Member
	watch.finish(true)
	clear(client.route.Replicas)
	for range n {
		select {
		case got := <-probe.finished:
			if got != want {
				t.Fatalf("probe observed reused route: got %d, want %d", got, want)
			}
		default:
			t.Fatal("probe survived statement completion")
		}
	}
}

func TestLeaderHedgeRespectsShorterCallerDeadline(t *testing.T) {
	executor, client := newLeaderHedgeTestExecutor(t, 5*time.Second)
	client.freeze(client.leader)
	client.elect(1, 4)
	ctx, cancel := context.WithTimeout(followerReadContext(t), 2*time.Second)
	defer cancel()
	result, _, err := executor.QuerySQLDirect(ctx, client.route, followerReadTestRequest(client.route), nil)
	if err != nil || result == nil || ctx.Err() != nil {
		t.Fatalf("read failed after election: %v, caller: %v", err, ctx.Err())
	}
}
