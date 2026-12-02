package raftservice

import (
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	pb "go.etcd.io/raft/v3/raftpb"
)

// LivenessBounds derives the node-pair liveness timing from the election
// bound, ElectionTick logical ticks of tickInterval each. It is the one place
// both values come from. A node pings a peer whose stream has carried nothing
// for pingAfter, a third of the election bound, so a live peer is heard at
// least three times per bound; a receiver that has heard nothing from a peer
// for longer than lapse, the election bound itself, treats that peer as
// lapsed. Both are measured on the receiver's (or sender's) own monotonic
// clock; no wall-clock value crosses the wire.
func LivenessBounds(tickInterval time.Duration) (pingAfter, lapse time.Duration) {
	if tickInterval <= 0 {
		return 0, 0
	}
	election := time.Duration(raftmodel.ElectionTick) * tickInterval
	return election / 3, election
}

// nodeWakeKind selects which quiesced groups a node-scoped event wakes.
type nodeWakeKind uint8

const (
	// nodeWakeLed wakes the groups the node leads (and every group whose
	// leader is not mapped to a node). Disconnect and ping lapse use it.
	nodeWakeLed nodeWakeKind = iota + 1
	// nodeWakeMember wakes every group with a voter or learner on the node. A
	// changed boot incarnation uses it: a restarted follower has no leader
	// knowledge and must be heartbeated and caught up.
	nodeWakeMember
)

// nodeWakeSink receives node-scoped wakes. Delivery is level-triggered: the
// sink records the node in a pending set that its owner drains, so a burst of
// events can coalesce but never be lost.
type nodeWakeSink interface {
	notifyNodeWake(node rafttransport.NodeID, kind nodeWakeKind)
}

// memberNodeResolver maps a group member to the node that hosts it.
type memberNodeResolver interface {
	Node(group raftmember.GroupKey, member uint64) (rafttransport.NodeID, error)
}

type peerSeen struct {
	last   time.Time
	boot   uint64
	lapsed bool
}

// peerLiveness is one node's view of its peers' liveness. Every inbound frame
// from a peer refreshes it; a peer that has sent nothing for longer than the
// lapse bound, or whose stream disconnects, has lapsed, and the groups it
// leads are woken on every lane. A peer never heard from counts as lapsed.
//
// Named limit: a ping, and any frame, proves only that the peer's process and
// transport are alive, not that a given group's lane on it makes progress. A
// live node with one stuck lane keeps its quiesced groups asleep. What still
// catches it: a client request to such a group wakes it locally on whichever
// replica receives it (a proposal or read on a follower is forwarded to the
// leader, waking both); a membership, transfer or schema operation wakes it;
// and the stuck lane's own node stops answering that group, which the
// awakened group's Raft election then handles.
type peerLiveness struct {
	mu        sync.Mutex
	local     rafttransport.NodeID
	pingAfter time.Duration
	lapse     time.Duration
	peers     map[rafttransport.NodeID]*peerSeen
	sinks     []nodeWakeSink
}

func newPeerLiveness(
	local rafttransport.NodeID,
	tickInterval time.Duration,
	peers []rafttransport.NodeID,
	sinks []nodeWakeSink,
) *peerLiveness {
	pingAfter, lapse := LivenessBounds(tickInterval)
	if lapse <= 0 {
		return nil
	}
	liveness := &peerLiveness{
		local: local, pingAfter: pingAfter, lapse: lapse,
		peers: make(map[rafttransport.NodeID]*peerSeen, len(peers)),
		sinks: sinks,
	}
	for _, node := range peers {
		if node != local {
			liveness.peers[node] = &peerSeen{}
		}
	}
	return liveness
}

func (liveness *peerLiveness) seen(node rafttransport.NodeID) *peerSeen {
	peer := liveness.peers[node]
	if peer == nil {
		peer = &peerSeen{}
		liveness.peers[node] = peer
	}
	return peer
}

// observe records one authenticated frame from node at now. A ping also
// carries the sender's boot incarnation; a changed incarnation means the peer
// restarted, so every group it is a member of is woken.
func (liveness *peerLiveness) observe(node rafttransport.NodeID, boot uint64, now time.Time) {
	if liveness == nil || node == liveness.local || node == (rafttransport.NodeID{}) {
		return
	}
	restarted := false
	liveness.mu.Lock()
	peer := liveness.seen(node)
	peer.last = now
	peer.lapsed = false
	if boot != 0 {
		restarted = peer.boot != 0 && peer.boot != boot
		peer.boot = boot
	}
	liveness.mu.Unlock()
	if restarted {
		liveness.notify(node, nodeWakeMember)
	}
}

// disconnect records that node's stream failed. It lapses immediately.
func (liveness *peerLiveness) disconnect(node rafttransport.NodeID) {
	if liveness == nil || node == liveness.local || node == (rafttransport.NodeID{}) {
		return
	}
	liveness.mu.Lock()
	peer := liveness.seen(node)
	peer.lapsed = true
	liveness.mu.Unlock()
	liveness.notify(node, nodeWakeLed)
}

// check lapses every peer not heard from for longer than the lapse bound, by
// now on this node's monotonic clock, and wakes the groups each one leads. The
// wake is level-triggered: it is reported on every check while the peer stays
// lapsed, so a group that agreed to quiesce under that leader after an earlier
// wake (a heartbeat stepped late) is woken again. The next frame from the peer
// clears the lapse.
func (liveness *peerLiveness) check(now time.Time) {
	if liveness == nil {
		return
	}
	var lapsed [8]rafttransport.NodeID
	pending := lapsed[:0]
	liveness.mu.Lock()
	for node, peer := range liveness.peers {
		if peer.lapsed || peer.last.IsZero() || now.Sub(peer.last) > liveness.lapse {
			peer.lapsed = true
			pending = append(pending, node)
		}
	}
	liveness.mu.Unlock()
	for _, node := range pending {
		liveness.notify(node, nodeWakeLed)
	}
}

func (liveness *peerLiveness) notify(node rafttransport.NodeID, kind nodeWakeKind) {
	for _, sink := range liveness.sinks {
		sink.notifyNodeWake(node, kind)
	}
}

// nodeWakeSet is an Owner's pending node-scoped wakes, bounded by the number
// of peer nodes. Producers add under mu and signal the owner; the owner swaps
// the sets out and applies them to its Host.
type nodeWakeSet struct {
	mu       sync.Mutex
	resolver memberNodeResolver
	led      map[rafttransport.NodeID]struct{}
	member   map[rafttransport.NodeID]struct{}
	spareLed map[rafttransport.NodeID]struct{}
	spareMem map[rafttransport.NodeID]struct{}
}

func (set *nodeWakeSet) add(node rafttransport.NodeID, kind nodeWakeKind) {
	set.mu.Lock()
	defer set.mu.Unlock()
	switch kind {
	case nodeWakeLed:
		if set.led == nil {
			set.led = make(map[rafttransport.NodeID]struct{})
		}
		set.led[node] = struct{}{}
	case nodeWakeMember:
		if set.member == nil {
			set.member = make(map[rafttransport.NodeID]struct{})
		}
		set.member[node] = struct{}{}
	}
}

// take detaches the pending sets. The caller returns them with release.
func (set *nodeWakeSet) take() (led, member map[rafttransport.NodeID]struct{}, resolver memberNodeResolver) {
	set.mu.Lock()
	defer set.mu.Unlock()
	led, member = set.led, set.member
	set.led, set.member = set.spareLed, set.spareMem
	set.spareLed, set.spareMem = nil, nil
	return led, member, set.resolver
}

func (set *nodeWakeSet) release(led, member map[rafttransport.NodeID]struct{}) {
	clear(led)
	clear(member)
	set.mu.Lock()
	set.spareLed, set.spareMem = led, member
	set.mu.Unlock()
}

// nodeWakeMatch selects the quiesced groups a set of node events wakes. A
// group led by a lapsed node, or with any member on a restarted node, wakes;
// so does every group whose leader or member cannot be mapped to a node.
func nodeWakeMatch(
	resolver memberNodeResolver,
	led, member map[rafttransport.NodeID]struct{},
) multiraft.QuiescentMatch {
	return func(key raftmember.GroupKey, leader uint64, conf *pb.ConfState) bool {
		if resolver == nil {
			return true
		}
		if len(led) != 0 {
			node, err := resolver.Node(key, leader)
			if err != nil {
				return true
			}
			if _, ok := led[node]; ok {
				return true
			}
		}
		if len(member) != 0 {
			if conf == nil {
				return true
			}
			for _, ids := range [...][]uint64{conf.GetVoters(), conf.GetLearners()} {
				for _, id := range ids {
					node, err := resolver.Node(key, id)
					if err != nil {
						return true
					}
					if _, ok := member[node]; ok {
						return true
					}
				}
			}
		}
		return false
	}
}
