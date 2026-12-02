package raftservice

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	pb "go.etcd.io/raft/v3/raftpb"
)

type recordedNodeWake struct {
	node rafttransport.NodeID
	kind nodeWakeKind
}

type recordingNodeWakeSink struct {
	mu     sync.Mutex
	events []recordedNodeWake
	// entries stands in for the sink Host's quiescence entry count.
	entries atomic.Uint64
}

func (sink *recordingNodeWakeSink) quiescenceEntries() uint64 { return sink.entries.Load() }

func (sink *recordingNodeWakeSink) notifyNodeWake(node rafttransport.NodeID, kind nodeWakeKind) {
	sink.mu.Lock()
	sink.events = append(sink.events, recordedNodeWake{node: node, kind: kind})
	sink.mu.Unlock()
}

func (sink *recordingNodeWakeSink) take() []recordedNodeWake {
	sink.mu.Lock()
	defer sink.mu.Unlock()
	events := sink.events
	sink.events = nil
	return events
}

func livenessNode(id byte) rafttransport.NodeID {
	var node rafttransport.NodeID
	node[0] = id
	return node
}

func TestLivenessBoundsDeriveFromElectionBound(t *testing.T) {
	const tick = 50 * time.Millisecond
	pingAfter, lapse := LivenessBounds(tick)
	if lapse != time.Duration(raftmodel.ElectionTick)*tick {
		t.Fatalf("lapse = %v, want the election bound %v", lapse, time.Duration(raftmodel.ElectionTick)*tick)
	}
	if pingAfter != lapse/3 {
		t.Fatalf("ping interval = %v, want a third of the lapse bound %v", pingAfter, lapse/3)
	}
	if pingAfter, lapse := LivenessBounds(0); pingAfter != 0 || lapse != 0 {
		t.Fatalf("zero tick interval = %v/%v, want liveness disabled", pingAfter, lapse)
	}
}

// TestPeerLivenessLapseBoundary pins the lapse bound on the receiver's own
// monotonic clock: a peer heard exactly one lapse bound ago is still alive, a
// peer heard one nanosecond longer ago lapses, and only that peer's groups are
// woken. A peer never heard from counts as lapsed.
func TestPeerLivenessLapseBoundary(t *testing.T) {
	const tick = 20 * time.Millisecond
	_, lapse := LivenessBounds(tick)
	local, a, b, never := livenessNode(1), livenessNode(2), livenessNode(3), livenessNode(4)
	sink := &recordingNodeWakeSink{}
	liveness := newPeerLiveness(local, tick, []rafttransport.NodeID{a, b, never}, []nodeWakeSink{sink})
	// Frames are stamped with the latest pulse's coarse time, so the
	// boundary is exact at pulse granularity.
	t0 := liveness.epoch.Add(time.Second)
	liveness.check(t0)
	if events := sink.take(); len(events) != 3 {
		t.Fatalf("first check events = %+v, want every never-heard peer lapsed", events)
	}
	liveness.observe(a, 7)
	liveness.observe(b, 9)
	liveness.observe(never, 5)

	// A ping from a arrives after a pulse half a bound later; b stays silent.
	liveness.check(t0.Add(lapse / 2))
	liveness.observe(a, 7)
	liveness.observe(never, 5)
	liveness.check(t0.Add(lapse))
	if events := sink.take(); len(events) != 0 {
		t.Fatalf("check at exactly one bound after b's last frame = %+v, want nothing", events)
	}
	liveness.check(t0.Add(lapse + time.Nanosecond))
	if events := sink.take(); len(events) != 1 || events[0] != (recordedNodeWake{b, nodeWakeLed}) {
		t.Fatalf("check just past b's bound = %+v, want exactly b's led groups", events)
	}
	// b's standing lapse is not reported again while the sink's quiescence
	// entry count stays put; a and never, newly silent past their bounds, are.
	liveness.check(t0.Add(lapse + lapse/2 + time.Nanosecond))
	if events := sink.take(); len(events) != 2 || !containsWake(events, recordedNodeWake{a, nodeWakeLed}) ||
		!containsWake(events, recordedNodeWake{never, nodeWakeLed}) {
		t.Fatalf("later check = %+v, want a and never, now silent past their bounds", events)
	}
	// Hearing from every peer clears their lapses.
	liveness.observe(a, 7)
	liveness.observe(b, 9)
	liveness.observe(never, 5)
	liveness.check(t0.Add(2*lapse + lapse/2))
	if events := sink.take(); len(events) != 0 {
		t.Fatalf("check after hearing every peer = %+v, want nothing", events)
	}
}

func containsWake(events []recordedNodeWake, want recordedNodeWake) bool {
	for _, event := range events {
		if event == want {
			return true
		}
	}
	return false
}

func TestPeerLivenessRestartAndDisconnect(t *testing.T) {
	local, a := livenessNode(1), livenessNode(2)
	sink := &recordingNodeWakeSink{}
	liveness := newPeerLiveness(local, 20*time.Millisecond, nil, []nodeWakeSink{sink})
	liveness.observe(a, 0)
	liveness.observe(a, 11)
	liveness.observe(a, 11)
	if events := sink.take(); len(events) != 0 {
		t.Fatalf("first boot incarnation woke %+v, want nothing", events)
	}
	liveness.observe(a, 12)
	if events := sink.take(); len(events) != 1 || events[0] != (recordedNodeWake{a, nodeWakeMember}) {
		t.Fatalf("changed boot incarnation = %+v, want a member-scoped wake of a", events)
	}
	liveness.disconnect(a)
	if events := sink.take(); len(events) != 1 || events[0] != (recordedNodeWake{a, nodeWakeLed}) {
		t.Fatalf("disconnect = %+v, want a led-scoped wake of a", events)
	}
	liveness.observe(local, 99)
	liveness.disconnect(local)
	if events := sink.take(); len(events) != 0 {
		t.Fatalf("local node events = %+v, want none", events)
	}
}

type mapResolver map[[2]uint64]rafttransport.NodeID

func (resolver mapResolver) Node(group raftmember.GroupKey, member uint64) (rafttransport.NodeID, error) {
	node, ok := resolver[[2]uint64{uint64(group.GroupID[0]), member}]
	if !ok {
		return rafttransport.NodeID{}, rafttransport.ErrMemberNotFound
	}
	return node, nil
}

// TestNodeWakeMatchSelectsExactGroups checks the selection a node event
// makes: a lapse wakes the groups the node leads plus any group whose leader
// is unmapped; a restart wakes every group with any member on the node plus
// any group with an unmapped member; nothing else wakes.
func TestNodeWakeMatchSelectsExactGroups(t *testing.T) {
	a, b, c := livenessNode(2), livenessNode(3), livenessNode(4)
	group := func(id byte) raftmember.GroupKey {
		var key raftmember.GroupKey
		key.GroupID[0] = id
		return key
	}
	resolver := mapResolver{
		{1, 1}: a, {1, 2}: b, {1, 3}: c, // group 1 led by member 1 on a
		{2, 1}: b, {2, 2}: c, // group 2 led by member 1 on b
		{3, 1}: c, // group 3: member 2 unmapped
	}
	conf := &pb.ConfState{Voters: []uint64{1, 2}}
	conf3 := &pb.ConfState{Voters: []uint64{1}, Learners: []uint64{2}}
	only := func(nodes ...rafttransport.NodeID) map[rafttransport.NodeID]struct{} {
		set := make(map[rafttransport.NodeID]struct{}, len(nodes))
		for _, node := range nodes {
			set[node] = struct{}{}
		}
		return set
	}
	led := nodeWakeMatch(resolver, only(a), nil)
	if !led(group(1), 1, conf) || led(group(2), 1, conf) || led(group(3), 1, conf3) {
		t.Fatal("lapse of a must wake exactly the group a leads")
	}
	if !led(group(3), 2, conf3) {
		t.Fatal("a group whose leader is unmapped must wake")
	}
	member := nodeWakeMatch(resolver, nil, only(c))
	if !member(group(1), 1, &pb.ConfState{Voters: []uint64{1, 2, 3}}) || !member(group(2), 1, conf) {
		t.Fatal("restart of c must wake every group with a member on c")
	}
	if member(group(1), 1, conf) {
		t.Fatal("restart of c woke a group with no member on c")
	}
	if !member(group(3), 1, conf3) {
		t.Fatal("a group with an unmapped member must wake on a restart")
	}
	if !nodeWakeMatch(nil, only(a), nil)(group(9), 1, conf) {
		t.Fatal("without a resolver every group must wake")
	}
}

type quiescentWakeFakeHost struct {
	*activeTickFakeHost
	// matched receives, per call, whether the group led by member 1 and the
	// group led by member 2 were selected. The match is borrowed for the call.
	matched chan [2]bool
}

func (host *quiescentWakeFakeHost) WakeQuiescentGroups(match multiraft.QuiescentMatch) int {
	host.matched <- [2]bool{match(raftmember.GroupKey{}, 1, nil), match(raftmember.GroupKey{}, 2, nil)}
	return 1
}

// TestOwnerAppliesNodeWakesWithoutWakingAll checks that a node-scoped wake
// reaches the Host as a selective match, not WakeAll.
func TestOwnerAppliesNodeWakesWithoutWakingAll(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	base := &activeTickFakeHost{tickSignal: make(chan struct{}, 8)}
	host := &quiescentWakeFakeHost{activeTickFakeHost: base, matched: make(chan [2]bool, 1)}
	a, b := livenessNode(2), livenessNode(3)
	owner := &Owner{
		host:          host,
		groups:        []raftmember.GroupKey{peerServerTestGroup()},
		pulse:         make(chan struct{}, 1),
		ingress:       make(chan ownerRequest, 4),
		ready:         make(chan struct{}),
		done:          make(chan struct{}),
		wakeAllNotify: make(chan struct{}, 1),
		limits:        Limits{MaxIngressItems: 4, MaxIngressBytes: 4096, MaxPendingOutboundBytes: 4096},
	}
	owner.nodeWakes.resolver = mapResolver{{0, 1}: a, {0, 2}: b}
	done := make(chan error, 1)
	go func() { done <- owner.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	<-owner.ready
	owner.notifyNodeWake(a, nodeWakeLed)
	select {
	case selected := <-host.matched:
		if !selected[0] || selected[1] {
			t.Fatalf("selected %v, want only the group led by the lapsed node", selected)
		}
	case <-ctx.Done():
		t.Fatal("owner did not apply the node wake")
	}
	if base.wakeAlls.Load() != 0 {
		t.Fatalf("node wake called WakeAll %d times", base.wakeAlls.Load())
	}
}
