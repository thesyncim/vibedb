//go:build darwin || linux

package raftservice_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"net"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// Only Raft sockets pass through this gate. A partition leaves the clock,
// owner, native client listener and process control pipe running.
type processPeerLinks struct {
	net.Listener
	mu      sync.Mutex
	blocked bool
	live    map[*processPeerConn]struct{}
}

type processPeerConn struct {
	net.Conn
	links *processPeerLinks
}

func (c *processPeerConn) Close() error {
	c.links.mu.Lock()
	delete(c.links.live, c)
	c.links.mu.Unlock()
	return c.Conn.Close()
}

func (l *processPeerLinks) partition(blocked bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.blocked = blocked
	if blocked {
		for c := range l.live {
			delete(l.live, c)
			_ = c.Conn.Close()
		}
	}
}

func (l *processPeerLinks) track(c net.Conn) net.Conn {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.blocked {
		_ = c.Close()
		return nil
	}
	tracked := &processPeerConn{Conn: c, links: l}
	l.live[tracked] = struct{}{}
	return tracked
}

func (l *processPeerLinks) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if conn := l.track(c); conn != nil {
			return conn, nil
		}
	}
}

func (l *processPeerLinks) dial(ctx context.Context, address string) (net.Conn, error) {
	l.mu.Lock()
	blocked := l.blocked
	l.mu.Unlock()
	if !blocked {
		c, err := (&net.Dialer{}).DialContext(ctx, "tcp", address)
		if err != nil {
			return nil, err
		}
		if conn := l.track(c); conn != nil {
			return conn, nil
		}
	}
	return nil, net.ErrClosed
}

func (cluster *processRF3Cluster) partition(t testing.TB, id uint64, blocked bool) {
	t.Helper()
	// The VM runner filters forwarded packets outside the guests. No in-process
	// disconnect or synthetic Raft notification participates in this case.
	if runner := os.Getenv("VIBEDB_RF3_VM_RUNNER"); runner != "" {
		action := "heal"
		if blocked {
			action = "cut"
		}
		out, err := exec.CommandContext(t.Context(), runner, action, strconv.FormatUint(id, 10)).CombinedOutput()
		if err != nil {
			t.Fatalf("VM %s: %v %s", action, err, out)
		}
		if !blocked {
			t.Logf("bridge counters before healing: %s", out)
		}
		return
	}
	cmd := byte('H')
	if blocked {
		cmd = 'P'
	}
	child := cluster.child(id)
	if _, err := child.control.Write([]byte{cmd}); err != nil {
		t.Fatal(err)
	}
	if line, err := child.readStatus(5 * time.Second); err != nil || line != string(cmd) {
		t.Fatalf("partition member %d: %s %v", id, line, err)
	}
}

func TestRF3PeerPartition(t *testing.T) { runPeerPartition(t) }
func BenchmarkRF3PeerPartition(b *testing.B) {
	var write, catchup, secondWrite time.Duration
	for b.Loop() {
		w, c, second := runPeerPartition(b)
		secondWrite += second
		write += w
		catchup += c
	}
	b.ReportMetric(float64(secondWrite)/float64(b.N)/1e6, "ms/second-failover")
	b.ReportMetric(float64(write)/float64(b.N)/1e6, "ms/failover")
	b.ReportMetric(float64(catchup)/float64(b.N)/1e6, "ms/catchup")
}

func runPeerPartition(t testing.TB) (time.Duration, time.Duration, time.Duration) {
	t.Helper()
	cluster, err := startProcessRF3Cluster(t)
	if errors.Is(err, errProcessStrictAllocation) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() { cluster.close(t); cluster.logDiagnostics(t) }()
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	ctx = processAuthorizedContext(t, ctx)
	leader := cluster.elect(t, ctx, 1)
	client := newFaultProcessClient(t, cluster)
	session := newProcessNativeSession(t, cluster.route(), client, 0x94, serviceauthz.CapabilityDataWrite)
	if _, err := session.Open(ctx, 2_000_000_000_000_000_000); err != nil {
		t.Fatal(err)
	}
	key := processOrderedKey(t, `"partition"`)
	first := []byte(`{"id":"partition","version":1}`)
	second := []byte(`{"id":"partition","version":2}`)
	ack, err := session.Put(ctx, key, first)
	if err != nil || ack.Completion.ResultCode != replicatedstate.ResultApplied {
		t.Fatalf("initial write: %v %v", ack.Completion.ResultCode, err)
	}
	before, err := cluster.probe(ctx, leader)
	if err != nil || before.LeaderID != leader {
		t.Fatalf("initial leader: %d %v", before.LeaderID, err)
	}
	barrier := func(id uint64) *shardservice.ReplicatedResponse {
		t.Helper()
		state, err := cluster.probe(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		call, stop := context.WithTimeout(ctx, 4*time.Second)
		defer stop()
		conn, err := (&net.Dialer{}).DialContext(call, "tcp", cluster.nativeAddresses[id-1])
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		resp, err := shardservice.RoundTripReplicated(call, conn, &shardservice.ReplicatedRequest{Operation: shardservice.ReplicatedReadBarrier, Capability: serviceauthz.CapabilityDataRead, Authority: processRequestAuthority(), Fence: state.Fence})
		if err != nil || resp == nil {
			t.Fatalf("member %d read barrier: %v", id, err)
		}
		return resp
	}
	// Fail if the test silently falls back to ReadIndex for every read.
	requireAuthority := func(id, floor uint64) {
		if os.Getenv(processAuthorityEnv) != "1" {
			return
		}
		child := cluster.child(id)
		hits := func() uint64 {
			if _, err := child.control.Write([]byte{'A'}); err != nil {
				t.Fatal(err)
			}
			line, err := child.readStatus(5 * time.Second)
			if err != nil || len(line) < 3 || line[:2] != "A " {
				t.Fatalf("authority counters: %q %v", line, err)
			}
			n, err := strconv.ParseUint(line[2:], 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return n
		}
		start := hits()
		deadline := time.Now().Add(6 * time.Second)
		for {
			r := barrier(id)
			if r.Kind != shardservice.ReplicatedReadBarrierResult || r.ReadApplied < floor {
				t.Fatalf("authority barrier member %d: %+v", id, r)
			}
			if hits() > start {
				t.Logf("validated authority read member=%d floor=%d", id, r.ReadApplied)
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("member %d never served an authority read", id)
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	requireAuthority(leader, ack.Outcome.AppliedIndex)
	if r := barrier(leader); r.Kind != shardservice.ReplicatedReadBarrierResult || r.ReadApplied < ack.Outcome.AppliedIndex {
		t.Fatalf("pre-cut barrier: kind=%d refusal=%d applied=%d", r.Kind, r.Refusal, r.ReadApplied)
	}
	client.resetAttempts()
	start := time.Now()
	cluster.partition(t, leader, true)
	// Submit immediately through the cached leader. No campaign or route refresh from the test.
	next, err := session.ComparePut(ctx, key, second, uint64(len(first)), sha256.Sum256(first))
	if err != nil || next.Completion.ResultCode != replicatedstate.ResultApplied || next.Outcome.AppliedIndex <= ack.Outcome.AppliedIndex {
		t.Fatalf("majority overwrite: %v %v", next.Completion.ResultCode, err)
	}
	write := time.Since(start)
	replacement := cluster.waitLeaderExcept(t, ctx, leader)
	attempts, _ := client.snapshot()
	if len(attempts) < 2 {
		t.Fatalf("expected a retry after isolation, got %d attempts", len(attempts))
	}
	for _, attempt := range attempts {
		if !bytes.Equal(attempt, attempts[0]) {
			t.Fatal("failover changed command bytes")
		}
	}

	requireAuthority(replacement, next.Outcome.AppliedIndex)
	if r := barrier(replacement); r.Kind != shardservice.ReplicatedReadBarrierResult || r.ReadApplied < next.Outcome.AppliedIndex || r.State.Fence.Term <= before.Fence.Term {
		t.Fatalf("majority read failed: %+v", r)
	}
	if r := barrier(leader); r.Kind != shardservice.ReplicatedNotLeader || r.ReadApplied != 0 || !r.HasState || r.State.Applied >= next.Outcome.AppliedIndex {
		t.Fatalf("isolated voter returned unexpected state: %+v", r)
	}
	heal := time.Now()
	cluster.partition(t, leader, false)
	cluster.waitCommittedApplied(t, ctx, leader, next.Outcome.AppliedIndex, before.CheckpointApplied)
	catchup := time.Since(heal)
	// The healed former leader must now participate in quorum. Isolate
	// its replacement without refreshing the client route or campaigning.
	if current := cluster.waitLeader(t, ctx); current != replacement {
		t.Fatalf("unexpected leader after heal: %d", current)
	}
	prior, err := cluster.probe(ctx, replacement)
	if err != nil {
		t.Fatal(err)
	}
	third := []byte(`{"id":"partition","version":3}`)
	client.resetAttempts()
	start = time.Now()
	cluster.partition(t, replacement, true)
	final, err := session.ComparePut(ctx, key, third, uint64(len(second)), sha256.Sum256(second))
	if err != nil || final.Completion.ResultCode != replicatedstate.ResultApplied || final.Outcome.AppliedIndex <= next.Outcome.AppliedIndex {
		t.Fatalf("second majority overwrite: %v %v", final.Completion.ResultCode, err)
	}
	secondWrite := time.Since(start)
	elected := cluster.waitLeaderExcept(t, ctx, replacement)
	attempts, _ = client.snapshot()
	if len(attempts) < 2 {
		t.Fatalf("second failover attempts=%d", len(attempts))
	}
	for _, attempt := range attempts {
		if !bytes.Equal(attempt, attempts[0]) {
			t.Fatal("second failover changed command bytes")
		}
	}
	requireAuthority(elected, final.Outcome.AppliedIndex)
	if r := barrier(elected); r.Kind != shardservice.ReplicatedReadBarrierResult || r.ReadApplied < final.Outcome.AppliedIndex || r.State.Fence.Term <= prior.Fence.Term {
		t.Fatalf("second majority read failed: %+v", r)
	}
	if r := barrier(replacement); r.Kind != shardservice.ReplicatedNotLeader || r.ReadApplied != 0 || !r.HasState || r.State.Applied >= final.Outcome.AppliedIndex {
		t.Fatalf("second isolated voter returned unexpected state: %+v", r)
	}
	cluster.partition(t, replacement, false)
	for id := uint64(1); id <= processVoters; id++ {
		cluster.waitCommittedApplied(t, ctx, id, final.Outcome.AppliedIndex, 0)
	}
	cluster.waitLeader(t, ctx)
	t.Logf("leaders=%d/%d/%d majority_write=%v catchup=%v second_write=%v", leader, replacement, elected, write, catchup, secondWrite)
	return write, catchup, secondWrite
}

// serveGuestCoordinator is confined to the private CI bridge. The host at
// .1 drives the native client. Voters use their separate mTLS peer listener.
func serveGuestCoordinator(ctx context.Context, server *shardservice.ReplicatedServer, listener net.Listener) error {
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })
	defer stop()
	var workers sync.WaitGroup
	ctx, cancel := context.WithCancel(ctx)
	defer workers.Wait()
	defer cancel()
	slots := make(chan struct{}, 64)
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		remote, ok := conn.RemoteAddr().(*net.TCPAddr)
		if !ok || !remote.IP.Equal(net.IPv4(192, 0, 2, 1)) {
			_ = conn.Close()
			continue
		}
		select {
		case slots <- struct{}{}:
			workers.Go(func() {
				defer func() { <-slots }()
				defer conn.Close()
				_ = server.ServeReplicatedConn(ctx, conn)
			})
		default:
			_ = conn.Close()
		}
	}
}
