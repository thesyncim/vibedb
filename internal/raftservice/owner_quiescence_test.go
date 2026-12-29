package raftservice

import (
	"context"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

type activeTickFakeHost struct {
	ownerHost
	active      atomic.Bool
	activeTicks atomic.Int64
	wakeCalls   atomic.Int64
	wakeAlls    atomic.Int64
	mu          sync.Mutex
	wokenGroup  raftmember.GroupKey
	tickSignal  chan struct{}
}

func (h *activeTickFakeHost) HasActiveGroups() bool {
	return h.active.Load()
}

func (h *activeTickFakeHost) RequestTickActive() (int, int, error) {
	if !h.active.Load() {
		return 0, 1, nil
	}
	h.activeTicks.Add(1)
	select {
	case h.tickSignal <- struct{}{}:
	default:
	}
	return 1, 0, nil
}

func (h *activeTickFakeHost) WakeGroup(group raftmember.GroupKey) error {
	h.mu.Lock()
	h.wokenGroup = group
	h.mu.Unlock()
	h.active.Store(true)
	h.wakeCalls.Add(1)
	return nil
}

func (h *activeTickFakeHost) WakeAll() int {
	h.active.Store(true)
	h.wakeAlls.Add(1)
	return 1
}

func (h *activeTickFakeHost) PopOutbound() (raftmember.OutboundMessage, bool) {
	return raftmember.OutboundMessage{}, false
}

func (h *activeTickFakeHost) RunOne() (multiraft.Progress, bool, error) {
	return multiraft.Progress{}, false, nil
}

func (h *activeTickFakeHost) Close() error { return nil }

func TestOwnerUsesActiveTickHostAndWakeGroup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	group := peerServerTestGroup()
	host := &activeTickFakeHost{tickSignal: make(chan struct{}, 8)}
	host.active.Store(true)
	pulse := make(chan struct{}, 1)
	owner := &Owner{
		host:    host,
		groups:  []raftmember.GroupKey{group},
		pulse:   pulse,
		ingress: make(chan ownerRequest, 4),
		ready:   make(chan struct{}),
		done:    make(chan struct{}),
		limits:  Limits{MaxIngressItems: 4, MaxIngressBytes: 4096, MaxPendingOutboundBytes: 4096},
	}

	done := make(chan error, 1)
	go func() { done <- owner.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	<-owner.ready

	// Active host receives RequestTickActive.
	pulse <- struct{}{}
	select {
	case <-host.tickSignal:
	case <-ctx.Done():
		t.Fatal("active host did not receive RequestTickActive")
	}
	if !owner.hasActiveGroups() {
		t.Fatal("hasActiveGroups()=false while active")
	}

	// Quiesce host -> hasActiveGroups() becomes false and pulses do not tick.
	host.active.Store(false)
	if owner.hasActiveGroups() {
		t.Fatal("hasActiveGroups()=true while quiescent")
	}
	beforeTicks := host.activeTicks.Load()
	for range 5 {
		pulse <- struct{}{}
		time.Sleep(2 * time.Millisecond)
	}
	if got := host.activeTicks.Load(); got != beforeTicks {
		t.Fatalf("quiescent host received %d active ticks, want 0", got-beforeTicks)
	}

	// WakeGroup immediately restores active state and resumes ticking.
	if err := owner.WakeGroup(ctx, group); err != nil {
		t.Fatalf("WakeGroup: %v", err)
	}
	if !owner.hasActiveGroups() || host.wakeCalls.Load() != 1 {
		t.Fatalf("WakeGroup did not wake host: active=%v wakes=%d",
			owner.hasActiveGroups(), host.wakeCalls.Load())
	}
	pulse <- struct{}{}
	select {
	case <-host.tickSignal:
	case <-ctx.Done():
		t.Fatal("woken host did not resume RequestTickActive")
	}
}

func TestExecutionOwnersFanoutTicksSkipsQuiescentLanes(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	activeHost := &activeTickFakeHost{tickSignal: make(chan struct{}, 8)}
	activeHost.active.Store(true)
	quiescentHost := &activeTickFakeHost{tickSignal: make(chan struct{}, 8)}
	quiescentHost.active.Store(false)

	pulse := make(chan struct{}, 1)
	tick0 := make(chan struct{}, 8)
	tick1 := make(chan struct{}, 8)
	owners := &ExecutionOwners{
		owners: []*Owner{
			{host: activeHost},
			{host: quiescentHost},
		},
		pulse: pulse,
		ticks: []chan struct{}{tick0, tick1},
	}

	fanoutDone := make(chan struct{})
	go func() {
		defer close(fanoutDone)
		owners.fanoutTicks(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-fanoutDone
	})

	for range 5 {
		pulse <- struct{}{}
		select {
		case <-tick0:
		case <-ctx.Done():
			t.Fatal("active lane did not receive fanout tick")
		}
	}
	select {
	case <-tick1:
		t.Fatal("quiescent lane unexpectedly received fanout tick")
	default:
	}

	// Un-quiesce lane 1 -> immediately receives the very next pulse.
	quiescentHost.active.Store(true)
	pulse <- struct{}{}
	select {
	case <-tick1:
	case <-ctx.Done():
		t.Fatal("woken lane did not receive next fanout tick")
	}
}

func TestOwnerNotifyPeerDisconnectWakesQuiescentHost(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	group := peerServerTestGroup()
	host := &activeTickFakeHost{tickSignal: make(chan struct{}, 8)}
	host.active.Store(false)
	pulse := make(chan struct{}, 1)
	owner := &Owner{
		host:          host,
		groups:        []raftmember.GroupKey{group},
		pulse:         pulse,
		ingress:       make(chan ownerRequest, 4),
		ready:         make(chan struct{}),
		done:          make(chan struct{}),
		wakeAllNotify: make(chan struct{}, 1),
		limits:        Limits{MaxIngressItems: 4, MaxIngressBytes: 4096, MaxPendingOutboundBytes: 4096},
	}

	done := make(chan error, 1)
	go func() { done <- owner.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	<-owner.ready

	if owner.hasActiveGroups() {
		t.Fatal("expected quiescent owner before NotifyPeerDisconnect")
	}
	owner.NotifyPeerDisconnect()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if owner.hasActiveGroups() && host.wakeAlls.Load() > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !owner.hasActiveGroups() || host.wakeAlls.Load() == 0 {
		t.Fatalf("NotifyPeerDisconnect did not wake owner: active=%v wakeAlls=%d",
			owner.hasActiveGroups(), host.wakeAlls.Load())
	}
	pulse <- struct{}{}
	select {
	case <-host.tickSignal:
	case <-ctx.Done():
		t.Fatal("woken host did not resume RequestTickActive after NotifyPeerDisconnect")
	}
}

func TestThreeNodeRF3QuiescentAutomaticFailoverOnLeaderDisconnect(t *testing.T) {
	const voters = 3
	runtimes := make([]*raftmember.Runtime, voters)
	bases := make([]clusterdriver.ReplicatedShardStoreIdentity, voters)
	readSources := make([]*clusterdriver.ReplicatedApply, voters)
	for index := range voters {
		runtimes[index], bases[index], readSources[index] = newRF3Runtime(t, uint64(index+1))
	}
	group := runtimes[0].Identity().Group

	members := make([]rafttransport.Member, voters)
	nodes := make([]rafttransport.NodeID, voters)
	for index := range voters {
		nodes[index][0] = byte(index + 1)
		members[index] = rafttransport.Member{
			Group: group, ReplicaSetVersion: 1,
			MemberID: uint64(index + 1), Node: nodes[index],
			Role: rafttransport.MemberVoter,
		}
	}

	authority := newPeerServerTestAuthority(t)
	peerTLS := make([]*rafttransport.PeerTLS, voters)
	listeners := make([]net.Listener, voters)
	addresses := make(map[rafttransport.NodeID]string, voters)
	for index := range voters {
		reg, err := rafttransport.NewStaticRegistry(
			nodes[index], members,
			rafttransport.Limits{MaxGroups: 1, MaxMembers: voters},
		)
		if err != nil {
			t.Fatal(err)
		}
		peerTLS[index] = newPeerServerTestTLS(t, authority, rafttransport.PeerIdentity{
			TrustDomain: reg.TrustDomain(), Node: nodes[index],
		})
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[index] = listener
		addresses[nodes[index]] = listener.Addr().String()
	}
	registries := make([]*rafttransport.StaticRegistry, voters)
	for index := range voters {
		registries[index] = pinnedPeerTestRegistry(
			t, nodes[index], members,
			rafttransport.Limits{MaxGroups: 1, MaxMembers: voters}, peerTLS,
		)
	}
	t.Cleanup(func() {
		for _, listener := range listeners {
			_ = listener.Close()
		}
	})
	dial := func(ctx context.Context, node rafttransport.NodeID) (net.Conn, error) {
		address, ok := addresses[node]
		if !ok {
			return nil, rafttransport.ErrNodeNotFound
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", address)
	}
	deadline := func() time.Time { return time.Now().Add(10 * time.Second) }

	lanes := make([]*multiraft.ExecutionLanes, voters)
	peers := make([]*AuthenticatedExecutionPeerRuntime, voters)
	pulses := make([]chan struct{}, voters)
	contexts := make([]context.Context, voters)
	cancels := make([]context.CancelFunc, voters)
	runErrors := make([]chan error, voters)

	for index := range voters {
		serving, err := raftserve.NewRegistry(raftserve.Limits{
			MaxGroups: 1, MaxOutstandingIdentities: 32,
			MaxOutstandingAttempts: 64, MaxWaiters: 64,
			MaxAttemptsPerIdentity:     4,
			MaxRetainedCompletionBytes: 32 * int64(replicatedstate.MaxCompletionEnvelopeBytes),
		})
		if err != nil {
			t.Fatal(err)
		}
		hostLimits := rf3HostLimits()
		hostLimits.IdleQuiescenceTicks = multiraft.DefaultIdleQuiescenceTicks
		laneSet, err := serving.NewExecutionLanes(1, hostLimits)
		if err != nil {
			t.Fatal(err)
		}
		if err := laneSet.Add(runtimes[index]); err != nil {
			t.Fatal(err)
		}
		lanes[index] = laneSet
		pulses[index] = make(chan struct{}, 1)
		remoteNodes := make([]rafttransport.NodeID, 0, voters-1)
		for remote := range voters {
			if remote != index {
				remoteNodes = append(remoteNodes, nodes[remote])
			}
		}
		peer, err := NewAuthenticatedExecutionPeerRuntime(AuthenticatedExecutionPeerOptions{
			Registry: registries[index], TLS: peerTLS[index], Dial: dial,
			Listener: listeners[index], HandshakeDeadline: deadline, MaxInboundStreams: 8,
			TickInterval: 20 * time.Millisecond,
			Execution: ExecutionOptions{
				Registry: serving, Lanes: laneSet,
				Members:       []raftmember.RuntimeIdentity{runtimes[index].Identity()},
				CommandFences: []CommandFence{rf3CommandFence(runtimes[index].Identity(), bases[index])},
				ReadSources:   []ReadSource{readSources[index]},
				Pulse:         pulses[index],
				Limits: Limits{
					MaxIngressItems: 128, MaxIngressBytes: 64 << 20,
					MaxPendingProposalItems: 64, MaxPendingProposalBytes: 64 << 20,
					MaxPendingReadItems: 64, MaxPendingReadBytes: 64 << 20,
					MaxPendingOutboundBytes: 64 << 20,
				},
			},
			Transport: rafttransport.OrdinaryTransportOptions{
				Peers: remoteNodes,
				Queue: rafttransport.QueueLimits{
					PerPeerFrames: 32, PerPeerBytes: 4 << 20,
					GlobalFrames: 64, GlobalBytes: 8 << 20,
				},
				Coalesce: rafttransport.CoalesceLimits{
					MaxFrames: 8, MaxBytes: 1 << 20,
					RetainedBytes: rafttransport.DefaultRetainedFrameBytes,
				},
				Wait: rafttransport.WaitWithTimer,
				Backoff: func(failures uint32) time.Duration {
					return time.Duration(failures) * time.Millisecond
				},
				MaxReconnectDelay: time.Second, WriteDeadline: deadline,
				RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
			},
			Receiver: rafttransport.OrdinaryReceiverOptions{
				ReadDeadline: deadline, RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		peers[index] = peer
		contexts[index], cancels[index] = context.WithCancel(context.Background())
		runErrors[index] = make(chan error, 1)
	}
	for index := range voters {
		go func(index int) { runErrors[index] <- peers[index].Run(contexts[index]) }(index)
	}
	stopped := make([]bool, voters)
	t.Cleanup(func() {
		for index := range voters {
			cancels[index]()
		}
		for index := range voters {
			if !stopped[index] {
				<-runErrors[index]
			}
		}
	})
	for index := range voters {
		<-peers[index].Started()
	}

	// Drive 20ms logical ticks on all nodes.
	pulseStop := make(chan struct{})
	pulseDone := make(chan struct{})
	go func() {
		defer close(pulseDone)
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-pulseStop:
				return
			case <-ticker.C:
				for index := range voters {
					select {
					case pulses[index] <- struct{}{}:
					default:
					}
				}
			}
		}
	}()
	t.Cleanup(func() {
		close(pulseStop)
		<-pulseDone
	})

	// Trigger initial election on member 0 and wait for all 3 nodes to enter idle quiescence.
	if err := peers[0].Owners().Campaign(t.Context(), group); err != nil {
		t.Fatalf("Campaign: %v", err)
	}
	var initialLeader uint64
	quiescentDeadline := time.Now().Add(15 * time.Second)
	allQuiescent := false
	for time.Now().Before(quiescentDeadline) {
		count := 0
		leader := uint64(0)
		consistent := true
		for index := range voters {
			state, err := peers[index].Owners().Probe(t.Context(), group)
			if err != nil || state.Status.LeaderID == 0 || state.Status.Applied == 0 {
				consistent = false
				break
			}
			if leader == 0 {
				leader = state.Status.LeaderID
			} else if state.Status.LeaderID != leader {
				consistent = false
				break
			}
			if lanes[index].IdleQuiescentCount() == 1 {
				count++
			}
		}
		if consistent && count == voters {
			initialLeader = leader
			allQuiescent = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !allQuiescent {
		t.Fatalf("cluster did not reach full 3-node idle quiescence: counts=[%d,%d,%d]",
			lanes[0].IdleQuiescentCount(), lanes[1].IdleQuiescentCount(), lanes[2].IdleQuiescentCount())
	}

	// Kill the leader node WITHOUT calling WakeGroup manually.
	killedIndex := int(initialLeader - 1)
	cancels[killedIndex]()
	_ = listeners[killedIndex].Close()
	<-runErrors[killedIndex]
	stopped[killedIndex] = true

	// Surviving 2 followers must detect peer disconnect via rafttransport, wake
	// from idle quiescence, and elect a new leader excluding initialLeader.
	failoverDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(failoverDeadline) {
		newLeader := uint64(0)
		consistent := true
		for index := range voters {
			if index == killedIndex {
				continue
			}
			state, err := peers[index].Owners().Probe(t.Context(), group)
			if err != nil || state.Status.LeaderID == 0 || state.Status.LeaderID == initialLeader {
				consistent = false
				break
			}
			if newLeader == 0 {
				newLeader = state.Status.LeaderID
			} else if state.Status.LeaderID != newLeader {
				consistent = false
				break
			}
		}
		if consistent && newLeader != 0 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	for index := range voters {
		if index == killedIndex {
			continue
		}
		state, err := peers[index].Owners().Probe(t.Context(), group)
		t.Logf("survivor member=%d state=%+v err=%v quiescent=%d",
			index+1, state, err, lanes[index].IdleQuiescentCount())
	}
	t.Fatalf("surviving quiescent followers did not automatically elect a new leader after leader %d disconnected", initialLeader)
}

type silentBlackholeConn struct {
	net.Conn
	blocked       func() bool
	mu            sync.Mutex
	readDeadline  time.Time
	writeDeadline time.Time
	closed        chan struct{}
	closeOnce     sync.Once
}

func newSilentBlackholeConn(conn net.Conn, blocked func() bool) *silentBlackholeConn {
	return &silentBlackholeConn{
		Conn:    conn,
		blocked: blocked,
		closed:  make(chan struct{}),
	}
}

func (c *silentBlackholeConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	c.readDeadline = t
	c.mu.Unlock()
	return c.Conn.SetReadDeadline(t)
}

func (c *silentBlackholeConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.writeDeadline = t
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func (c *silentBlackholeConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	c.readDeadline = t
	c.writeDeadline = t
	c.mu.Unlock()
	return c.Conn.SetDeadline(t)
}

func (c *silentBlackholeConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func (c *silentBlackholeConn) waitDeadline(getDeadline func() time.Time) error {
	deadline := getDeadline()
	if deadline.IsZero() {
		<-c.closed
		return net.ErrClosed
	}
	wait := time.Until(deadline)
	if wait <= 0 {
		return os.ErrDeadlineExceeded
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-c.closed:
		return net.ErrClosed
	case <-timer.C:
		return os.ErrDeadlineExceeded
	}
}

func (c *silentBlackholeConn) Read(p []byte) (int, error) {
	if c.blocked() {
		return 0, c.waitDeadline(func() time.Time {
			c.mu.Lock()
			defer c.mu.Unlock()
			return c.readDeadline
		})
	}
	return c.Conn.Read(p)
}

func (c *silentBlackholeConn) Write(p []byte) (int, error) {
	if c.blocked() {
		return 0, c.waitDeadline(func() time.Time {
			c.mu.Lock()
			defer c.mu.Unlock()
			return c.writeDeadline
		})
	}
	return c.Conn.Write(p)
}

type silentBlackholeListener struct {
	net.Listener
	blocked func() bool
}

func (l *silentBlackholeListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return newSilentBlackholeConn(conn, l.blocked), nil
}

// TestThreeNodeRF3QuiescentAutomaticFailoverOnSilentBlackhole verifies that
// even on a silent blackhole partition (no TCP FIN/RST sent) while all 3 nodes
// are in idle quiescence, the survivors stop hearing the leader's node, its
// liveness lapses on their own monotonic clocks, the groups it leads wake, and
// the surviving quorum automatically elects a new leader.
func TestThreeNodeRF3QuiescentAutomaticFailoverOnSilentBlackhole(t *testing.T) {
	const voters = 3
	runtimes := make([]*raftmember.Runtime, voters)
	bases := make([]clusterdriver.ReplicatedShardStoreIdentity, voters)
	readSources := make([]*clusterdriver.ReplicatedApply, voters)
	for index := range voters {
		runtimes[index], bases[index], readSources[index] = newRF3Runtime(t, uint64(index+1))
	}
	group := runtimes[0].Identity().Group

	members := make([]rafttransport.Member, voters)
	nodes := make([]rafttransport.NodeID, voters)
	for index := range voters {
		nodes[index][0] = byte(index + 1)
		members[index] = rafttransport.Member{
			Group: group, ReplicaSetVersion: 1,
			MemberID: uint64(index + 1), Node: nodes[index],
			Role: rafttransport.MemberVoter,
		}
	}

	var blackholedNode atomic.Int32
	blackholedNode.Store(-1)
	isNodeBlackholed := func(index int) bool {
		return blackholedNode.Load() == int32(index)
	}

	authority := newPeerServerTestAuthority(t)
	peerTLS := make([]*rafttransport.PeerTLS, voters)
	listeners := make([]net.Listener, voters)
	addresses := make(map[rafttransport.NodeID]string, voters)
	for index := range voters {
		reg, err := rafttransport.NewStaticRegistry(
			nodes[index], members,
			rafttransport.Limits{MaxGroups: 1, MaxMembers: voters},
		)
		if err != nil {
			t.Fatal(err)
		}
		peerTLS[index] = newPeerServerTestTLS(t, authority, rafttransport.PeerIdentity{
			TrustDomain: reg.TrustDomain(), Node: nodes[index],
		})
		rawListener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		idx := index
		listeners[index] = &silentBlackholeListener{
			Listener: rawListener,
			blocked:  func() bool { return isNodeBlackholed(idx) },
		}
		addresses[nodes[index]] = rawListener.Addr().String()
	}
	registries := make([]*rafttransport.StaticRegistry, voters)
	for index := range voters {
		registries[index] = pinnedPeerTestRegistry(
			t, nodes[index], members,
			rafttransport.Limits{MaxGroups: 1, MaxMembers: voters}, peerTLS,
		)
	}
	t.Cleanup(func() {
		for _, listener := range listeners {
			_ = listener.Close()
		}
	})

	// Short ReadDeadline (1200ms) so silent blackhole detection completes quickly
	// in the unit test while leaving ample margin above the 20ms tick / 400ms quiescence window.
	readDeadline := func() time.Time { return time.Now().Add(1200 * time.Millisecond) }
	writeDeadline := func() time.Time { return time.Now().Add(1500 * time.Millisecond) }

	lanes := make([]*multiraft.ExecutionLanes, voters)
	peers := make([]*AuthenticatedExecutionPeerRuntime, voters)
	pulses := make([]chan struct{}, voters)
	contexts := make([]context.Context, voters)
	cancels := make([]context.CancelFunc, voters)
	runErrors := make([]chan error, voters)

	for index := range voters {
		serving, err := raftserve.NewRegistry(raftserve.Limits{
			MaxGroups: 1, MaxOutstandingIdentities: 32,
			MaxOutstandingAttempts: 64, MaxWaiters: 64,
			MaxAttemptsPerIdentity:     4,
			MaxRetainedCompletionBytes: 32 * int64(replicatedstate.MaxCompletionEnvelopeBytes),
		})
		if err != nil {
			t.Fatal(err)
		}
		hostLimits := rf3HostLimits()
		hostLimits.IdleQuiescenceTicks = multiraft.DefaultIdleQuiescenceTicks
		laneSet, err := serving.NewExecutionLanes(1, hostLimits)
		if err != nil {
			t.Fatal(err)
		}
		if err := laneSet.Add(runtimes[index]); err != nil {
			t.Fatal(err)
		}
		lanes[index] = laneSet
		pulses[index] = make(chan struct{}, 1)
		remoteNodes := make([]rafttransport.NodeID, 0, voters-1)
		for remote := range voters {
			if remote != index {
				remoteNodes = append(remoteNodes, nodes[remote])
			}
		}
		localIndex := index
		dial := func(ctx context.Context, node rafttransport.NodeID) (net.Conn, error) {
			remoteIndex := int(node[0]) - 1
			if isNodeBlackholed(localIndex) || isNodeBlackholed(remoteIndex) {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			address, ok := addresses[node]
			if !ok {
				return nil, rafttransport.ErrNodeNotFound
			}
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", address)
			if err != nil {
				return nil, err
			}
			return newSilentBlackholeConn(conn, func() bool {
				return isNodeBlackholed(localIndex) || isNodeBlackholed(remoteIndex)
			}), nil
		}
		peer, err := NewAuthenticatedExecutionPeerRuntime(AuthenticatedExecutionPeerOptions{
			Registry: registries[index], TLS: peerTLS[index], Dial: dial,
			Listener: listeners[index], HandshakeDeadline: writeDeadline, MaxInboundStreams: 8,
			TickInterval: 20 * time.Millisecond,
			Execution: ExecutionOptions{
				Registry: serving, Lanes: laneSet,
				Members:       []raftmember.RuntimeIdentity{runtimes[index].Identity()},
				CommandFences: []CommandFence{rf3CommandFence(runtimes[index].Identity(), bases[index])},
				ReadSources:   []ReadSource{readSources[index]},
				Pulse:         pulses[index],
				Limits: Limits{
					MaxIngressItems: 128, MaxIngressBytes: 64 << 20,
					MaxPendingProposalItems: 64, MaxPendingProposalBytes: 64 << 20,
					MaxPendingReadItems: 64, MaxPendingReadBytes: 64 << 20,
					MaxPendingOutboundBytes: 64 << 20,
				},
			},
			Transport: rafttransport.OrdinaryTransportOptions{
				Peers: remoteNodes,
				Queue: rafttransport.QueueLimits{
					PerPeerFrames: 32, PerPeerBytes: 4 << 20,
					GlobalFrames: 64, GlobalBytes: 8 << 20,
				},
				Coalesce: rafttransport.CoalesceLimits{
					MaxFrames: 8, MaxBytes: 1 << 20,
					RetainedBytes: rafttransport.DefaultRetainedFrameBytes,
				},
				Wait: rafttransport.WaitWithTimer,
				Backoff: func(failures uint32) time.Duration {
					return time.Duration(failures) * time.Millisecond
				},
				MaxReconnectDelay: 100 * time.Millisecond, WriteDeadline: writeDeadline,
				RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
			},
			Receiver: rafttransport.OrdinaryReceiverOptions{
				ReadDeadline: readDeadline, RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		peers[index] = peer
		contexts[index], cancels[index] = context.WithCancel(context.Background())
		runErrors[index] = make(chan error, 1)
	}
	for index := range voters {
		go func(index int) { runErrors[index] <- peers[index].Run(contexts[index]) }(index)
	}
	t.Cleanup(func() {
		blackholedNode.Store(-1)
		for index := range voters {
			cancels[index]()
		}
		for index := range voters {
			<-runErrors[index]
		}
	})
	for index := range voters {
		<-peers[index].Started()
	}

	pulseStop := make(chan struct{})
	pulseDone := make(chan struct{})
	go func() {
		defer close(pulseDone)
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-pulseStop:
				return
			case <-ticker.C:
				for index := range voters {
					select {
					case pulses[index] <- struct{}{}:
					default:
					}
				}
			}
		}
	}()
	t.Cleanup(func() {
		close(pulseStop)
		<-pulseDone
	})

	if err := peers[0].Owners().Campaign(t.Context(), group); err != nil {
		t.Fatalf("Campaign: %v", err)
	}
	var initialLeader uint64
	quiescentDeadline := time.Now().Add(15 * time.Second)
	allQuiescent := false
	for time.Now().Before(quiescentDeadline) {
		count := 0
		leader := uint64(0)
		consistent := true
		for index := range voters {
			state, err := peers[index].Owners().Probe(t.Context(), group)
			if err != nil || state.Status.LeaderID == 0 || state.Status.Applied == 0 {
				consistent = false
				break
			}
			if leader == 0 {
				leader = state.Status.LeaderID
			} else if state.Status.LeaderID != leader {
				consistent = false
				break
			}
			if lanes[index].IdleQuiescentCount() == 1 {
				count++
			}
		}
		if consistent && count == voters {
			initialLeader = leader
			allQuiescent = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !allQuiescent {
		t.Fatalf("cluster did not reach full 3-node idle quiescence: counts=[%d,%d,%d]",
			lanes[0].IdleQuiescentCount(), lanes[1].IdleQuiescentCount(), lanes[2].IdleQuiescentCount())
	}

	// Silently blackhole the leader (NO TCP close, NO WakeGroup).
	isolatedIndex := int(initialLeader - 1)
	blackholedNode.Store(int32(isolatedIndex))

	failoverDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(failoverDeadline) {
		newLeader := uint64(0)
		consistent := true
		for index := range voters {
			if index == isolatedIndex {
				continue
			}
			state, err := peers[index].Owners().Probe(t.Context(), group)
			if err != nil || state.Status.LeaderID == 0 || state.Status.LeaderID == initialLeader {
				consistent = false
				break
			}
			if newLeader == 0 {
				newLeader = state.Status.LeaderID
			} else if state.Status.LeaderID != newLeader {
				consistent = false
				break
			}
		}
		if consistent && newLeader != 0 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("surviving quiescent followers did not elect a new leader on silent blackhole of leader %d", initialLeader)
}
