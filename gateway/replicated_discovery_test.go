package gateway

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

type electionWithOfflinePeerClient struct {
	states     map[string]shardservice.ReplicatedMemberState
	probes     atomic.Int64
	leaderless bool
}

func (*electionWithOfflinePeerClient) parallelReplicatedDiscovery() {}

func (client *electionWithOfflinePeerClient) DoReplicated(_ context.Context, endpoint ReplicatedEndpoint,
	_ *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	if endpoint.Member != 2 {
		return nil, io.EOF
	}
	state := client.states[endpoint.Address]
	if client.probes.Add(1) == 1 || client.leaderless {
		state.LeaderID = 0
	}
	return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: state}, nil
}

func TestCatalogDiscoveryRetriesElectionWithOfflinePeer(t *testing.T) {
	route, _, states := testReplicatedRouteCommand(t)
	route.Distribution, route.Shard = ReplicatedCatalogDistribution, ReplicatedCatalogShard
	client := &electionWithOfflinePeerClient{states: states}
	executor, err := NewReplicatedExecutor(client, 2, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	observed, err := executor.catalogOperationalRoute(t.Context(), route, nil)
	if err != nil || observed.Command != route.Command || client.probes.Load() != 2 {
		t.Fatalf("one offline peer suppressed a bounded election retry: route=%+v probes=%d err=%v", observed, client.probes.Load(), err)
	}
	client.probes.Store(0)
	client.leaderless = true
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err = executor.catalogOperationalRoute(ctx, route, nil); !errors.Is(err, errReplicatedLeaderUnobserved) ||
		!errors.Is(err, io.EOF) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("exhausted sweep lost election/transport causes: %v", err)
	}
}

func TestAuthenticatedReplicatedColdDiscoveryCancelsStalledProbe(t *testing.T) {
	route, _, states := testReplicatedRouteCommand(t)
	client, _ := testCapacityClient(t, 8, 1)
	var servers sync.WaitGroup
	client.dial = func(_ context.Context, address string) (net.Conn, error) {
		local, server := net.Pipe()
		servers.Add(1)
		go func() {
			defer servers.Done()
			defer server.Close()
			if address == "m1" {
				_, _ = io.Copy(io.Discard, server) // A stopped voter never replies.
				return
			}
			for {
				streamID, _, err := shardservice.DecodeReplicatedMuxRequest(server)
				if err != nil {
					return
				}
				if err := shardservice.EncodeReplicatedMuxResponse(server, streamID, &shardservice.ReplicatedResponse{
					Kind: shardservice.ReplicatedHandshake, HasState: true, State: states[address],
				}); err != nil {
					return
				}
			}
		}()
		return local, nil
	}
	defer func() { _ = client.Close(); servers.Wait() }()
	ctx, err := serviceauthz.WithAuthority(t.Context(), serviceauthz.Authority{Node: [16]byte{7}, Generation: 5})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	executor, err := NewReplicatedExecutor(client, 1, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	endpoint, _, err := executor.discoverLeaderFresh(ctx, route, 1, serviceauthz.CapabilityDataWrite)
	if err != nil || endpoint.Member != 2 || context.Cause(ctx) != nil {
		t.Fatalf("authenticated cold discovery leader=%d err=%v", endpoint.Member, err)
	}
	if stats := client.Stats(); stats.Connections != stats.Idle || stats.Handshakes != 0 || stats.Waiters != 0 {
		t.Fatalf("losing probe did not release its stalled stream: %+v", stats)
	}
}

type stalledFirstDiscoveryClient struct {
	states  map[string]shardservice.ReplicatedMemberState
	active  atomic.Int64
	started atomic.Int64
}

func (*stalledFirstDiscoveryClient) parallelReplicatedDiscovery() {}

func (client *stalledFirstDiscoveryClient) DoReplicated(ctx context.Context, endpoint ReplicatedEndpoint, request *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	client.active.Add(1)
	defer client.active.Add(-1)
	client.started.Add(1)
	if endpoint.Member == 1 {
		<-ctx.Done()
		return nil, context.Cause(ctx)
	}
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: client.states[endpoint.Address]}, nil
}

func TestReplicatedColdDiscoveryDoesNotWaitForStalledFirstVoter(t *testing.T) {
	for _, catalog := range []bool{false, true} {
		t.Run(map[bool]string{false: "data", true: "catalog"}[catalog], func(t *testing.T) {
			route, _, states := testReplicatedRouteCommand(t)
			client := &stalledFirstDiscoveryClient{states: states}
			executor, err := NewReplicatedExecutor(client, 1, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
			defer cancel()
			if catalog {
				route.Distribution, route.Shard = ReplicatedCatalogDistribution, ReplicatedCatalogShard
				_, err = executor.catalogOperationalRoute(ctx, route, nil)
			} else {
				var endpoint ReplicatedEndpoint
				endpoint, _, err = executor.discoverLeaderFresh(ctx, route, 1, serviceauthz.CapabilityDataWrite)
				if err == nil && endpoint.Member != 2 {
					t.Fatalf("leader=%d", endpoint.Member)
				}
			}
			if err != nil || context.Cause(ctx) != nil {
				t.Fatalf("cold discovery exhausted request deadline behind one stopped voter: %v", err)
			}
			if client.active.Load() != 0 || client.started.Load() > 3 {
				t.Fatalf("discovery leaked/exceeded one bounded RF3 sweep: active=%d started=%d", client.active.Load(), client.started.Load())
			}
		})
	}
}

// The old leader loses its network while both followers still name it.
// Member 2 wins after its first reply. Discovery must observe its new
// authenticated state without canceling a potentially live old leader early.
type changingDiscoveryClient struct {
	states map[string]shardservice.ReplicatedMemberState
	probes [4]atomic.Int64
	active atomic.Int64
}

func (*changingDiscoveryClient) parallelReplicatedDiscovery() {}
func (c *changingDiscoveryClient) DoReplicated(ctx context.Context, ep ReplicatedEndpoint, _ *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	c.active.Add(1)
	defer c.active.Add(-1)
	n := c.probes[ep.Member].Add(1)
	if ep.Member == 1 {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	state := c.states[ep.Address]
	if n == 1 {
		state.LeaderID = 1
	} else {
		state.Fence.Term++
	}
	return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: state}, nil
}

func TestDiscoveryObservesElectionDuringStalledProbe(t *testing.T) {
	for _, catalog := range []bool{false, true} {
		route, _, states := testReplicatedRouteCommand(t)
		client := &changingDiscoveryClient{states: states}
		exec, err := NewReplicatedExecutor(client, 1, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		ep, state, err := exec.discoverResponsiveLeader(ctx, route, route.Replicas, 1, serviceauthz.CapabilityTopology, catalog)
		cancel()
		if err != nil || ep.Member != 2 || state.Fence.Term != 8 || client.active.Load() != 0 || client.probes[1].Load() != 1 {
			t.Fatalf("catalog=%v member=%d probes=%d active=%d err=%v", catalog, ep.Member, client.probes[1].Load(), client.active.Load(), err)
		}
	}
}

func BenchmarkDiscoveryDuringElection(b *testing.B) {
	route, _, states := testReplicatedRouteCommand(b)
	client := &changingDiscoveryClient{states: states}
	exec, err := NewReplicatedExecutor(client, 1, 5*time.Second)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		for i := range client.probes {
			client.probes[i].Store(0)
		}
		ep, _, e := exec.discoverResponsiveLeader(b.Context(), route, route.Replicas, 1, serviceauthz.CapabilityTopology, true)
		if e != nil || ep.Member != 2 {
			b.Fatal(ep.Member, e)
		}
	}
}

type deadlineDiscoveryClient struct {
	states    map[string]shardservice.ReplicatedMemberState
	deadlines chan time.Time
}

func (c *deadlineDiscoveryClient) DoReplicated(ctx context.Context, ep ReplicatedEndpoint, req *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	deadline, _ := ctx.Deadline()
	c.deadlines <- deadline
	if ep.Member == 1 {
		return nil, io.ErrUnexpectedEOF
	}
	state := c.states[ep.Address]
	state.LeaderID = 0
	return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: state}, nil
}

func TestDiscoverySharedDeadlineAndFailureEvidence(t *testing.T) {
	route, _, states := testReplicatedRouteCommand(t)
	client := &deadlineDiscoveryClient{states: states, deadlines: make(chan time.Time, 3)}
	exec, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = exec.discoverResponsiveLeader(t.Context(), route, route.Replicas, 1, serviceauthz.CapabilityTopology, true)
	if !errors.Is(err, io.ErrUnexpectedEOF) || !errors.Is(err, errReplicatedLeaderUnobserved) || !strings.Contains(err.Error(), "term=7") || !strings.Contains(err.Error(), "member=2") || !strings.Contains(err.Error(), "member=3") {
		t.Fatalf("missing diagnostic: %v", err)
	}
	if len(client.deadlines) != 3 {
		t.Fatal(len(client.deadlines))
	}
	first := <-client.deadlines
	if first.IsZero() || first != <-client.deadlines || first != <-client.deadlines {
		t.Fatal("probes did not share deadline")
	}
}
