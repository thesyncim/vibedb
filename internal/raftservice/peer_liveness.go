package raftservice

import (
	"bytes"
	"slices"
	"sync"
	"sync/atomic"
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
// events can coalesce but never be lost. quiescenceEntries reports how many
// times any group on the sink entered quiescence; it only grows. A sink that
// cannot count returns a value that differs on every call, which makes every
// pulse re-report a standing lapse to it.
type nodeWakeSink interface {
	notifyNodeWake(node rafttransport.NodeID, kind nodeWakeKind)
	quiescenceEntries() uint64
}

// memberNodeResolver maps a group member to the node that hosts it.
type memberNodeResolver interface {
	Node(group raftmember.GroupKey, member uint64) (rafttransport.NodeID, error)
}

// peerSeen is one peer's liveness. heard is the coarse pulse time of the last
// frame received from the peer (zero means never, or disconnected since);
// boot is the last boot incarnation its hello or pings carried. Both are
// atomics so the receive path takes no lock and reads no clock.
//
// lapsed and reported belong to check, the single pulse caller: whether the
// peer was lapsed at the previous check, and each sink's quiescence entry
// count when the lapse was last reported to it.
type peerSeen struct {
	heard    atomic.Int64
	boot     atomic.Uint64
	lapsed   bool
	reported []uint64
}

const maxFlatPeerEntries = 32

type peerEntry struct {
	node rafttransport.NodeID
	seen *peerSeen
}

// peerTable is an immutable copy-on-write snapshot of known peers. Small
// clusters (<= 32 peers) use a flat slice; larger clusters use a sorted slice
// with binary search, eliminating Go map hashing on every frame.
type peerTable struct {
	flat   []peerEntry
	sorted bool
}

func (t *peerTable) lookup(node rafttransport.NodeID) *peerSeen {
	if t == nil {
		return nil
	}
	if t.sorted {
		lo, hi := 0, len(t.flat)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if bytes.Compare(t.flat[mid].node[:], node[:]) < 0 {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < len(t.flat) && t.flat[lo].node == node {
			return t.flat[lo].seen
		}
		return nil
	}
	for i := range t.flat {
		if t.flat[i].node == node {
			return t.flat[i].seen
		}
	}
	return nil
}

func buildPeerTable(entries []peerEntry) *peerTable {
	if len(entries) <= maxFlatPeerEntries {
		return &peerTable{flat: entries}
	}
	slices.SortFunc(entries, func(a, b peerEntry) int {
		return bytes.Compare(a.node[:], b.node[:])
	})
	return &peerTable{flat: entries, sorted: true}
}

// peerLiveness is one node's view of its peers' liveness. Every inbound frame
// from a peer refreshes it; a peer that has sent nothing for longer than the
// lapse bound, or whose stream disconnects, has lapsed, and the groups it
// leads are woken on every lane. A peer never heard from counts as lapsed.
//
// Time is coarse: the pulse stores its monotonic reading once, and a received
// frame is stamped with that value. A lapse is therefore detected to within
// one pulse, never per frame, and the receive path reads no clock.
//
// Named limit: a ping, and any frame, proves only that the peer's process and
// transport are alive, not that a given group's lane on it makes progress. A
// live node with one stuck lane keeps its quiesced groups asleep. The one
// mitigation: a follower that refuses a client request or read for such a
// group wakes it (Owner.wakeRefusingFollower), at most once per quiescence
// entry; the woken follower's probe goes unanswered and it campaigns after the
// normal election bound. A stuck lane whose groups see no requests at their
// followers stays asleep.
type peerLiveness struct {
	local     rafttransport.NodeID
	pingAfter time.Duration
	lapse     time.Duration
	epoch     time.Time
	// now is the coarse monotonic time of the latest pulse, in nanoseconds
	// since epoch, never zero once a pulse ran.
	now atomic.Int64
	// peers is copy-on-write: readers load it without a lock, and the rare
	// first frame from an unknown node replaces it under addMu.
	peers atomic.Pointer[peerTable]
	addMu sync.Mutex
	sinks []nodeWakeSink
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
		local: local, pingAfter: pingAfter, lapse: lapse, epoch: time.Now(), sinks: sinks,
	}
	entries := make([]peerEntry, 0, len(peers))
	for _, node := range peers {
		if node != local {
			entries = append(entries, peerEntry{node: node, seen: liveness.newPeerSeen()})
		}
	}
	liveness.peers.Store(buildPeerTable(entries))
	return liveness
}

func (liveness *peerLiveness) seen(node rafttransport.NodeID) *peerSeen {
	if peer := liveness.peers.Load().lookup(node); peer != nil {
		return peer
	}
	liveness.addMu.Lock()
	defer liveness.addMu.Unlock()
	current := liveness.peers.Load()
	if peer := current.lookup(node); peer != nil {
		return peer
	}
	var curLen int
	if current != nil {
		curLen = len(current.flat)
	}
	next := make([]peerEntry, curLen, curLen+1)
	if current != nil {
		copy(next, current.flat)
	}
	peer := liveness.newPeerSeen()
	next = append(next, peerEntry{node: node, seen: peer})
	liveness.peers.Store(buildPeerTable(next))
	return peer
}

func (liveness *peerLiveness) newPeerSeen() *peerSeen {
	return &peerSeen{reported: make([]uint64, len(liveness.sinks))}
}

// forget drops a peer the registry retired. A retired node never sends again,
// so keeping it would report it as lapsed forever.
func (liveness *peerLiveness) forget(node rafttransport.NodeID) {
	if liveness == nil {
		return
	}
	liveness.addMu.Lock()
	defer liveness.addMu.Unlock()
	current := liveness.peers.Load()
	if current.lookup(node) == nil {
		return
	}
	next := make([]peerEntry, 0, len(current.flat)-1)
	for i := range current.flat {
		if current.flat[i].node != node {
			next = append(next, current.flat[i])
		}
	}
	liveness.peers.Store(buildPeerTable(next))
}

// observe records one authenticated frame from node at the current coarse
// pulse time. A ping also carries the sender's boot incarnation; a changed
// incarnation means the peer restarted, so every group it is a member of is
// woken.
func (liveness *peerLiveness) observe(node rafttransport.NodeID, boot uint64) {
	if liveness == nil || node == liveness.local || node == (rafttransport.NodeID{}) {
		return
	}
	peer := liveness.seen(node)
	peer.heard.Store(max(liveness.now.Load(), 1))
	if boot != 0 {
		if previous := peer.boot.Swap(boot); previous != 0 && previous != boot {
			liveness.notify(node, nodeWakeMember)
		}
	}
}

// disconnect records that node's stream failed. It lapses immediately and
// stays lapsed until a frame from it arrives.
func (liveness *peerLiveness) disconnect(node rafttransport.NodeID) {
	if liveness == nil || node == liveness.local || node == (rafttransport.NodeID{}) {
		return
	}
	liveness.seen(node).heard.Store(0)
	liveness.notify(node, nodeWakeLed)
}

// pulse records now, the monotonic reading the pulse already took, as the
// coarse time later frames are stamped with, and returns it on the epoch.
func (liveness *peerLiveness) pulse(now time.Time) int64 {
	at := max(int64(now.Sub(liveness.epoch)), 1)
	liveness.now.Store(at)
	return at
}

// check runs once per pulse. It lapses every peer not heard from for longer
// than the lapse bound and wakes the groups each one leads. A lapse is
// reported to every sink on its edge, and again to a sink only once that
// sink's quiescence entry count has moved since it was last told: after one
// scan woke every group the peer leads there, no such group can be quiesced
// again without a new entry. So a standing lapse costs a counter load per
// sink and pulse, and a group that agreed to quiesce under the lapsed leader
// after the earlier wake (a heartbeat stepped late) is still woken. The next
// frame from the peer clears the lapse.
func (liveness *peerLiveness) check(now time.Time) {
	if liveness == nil {
		return
	}
	at := liveness.pulse(now)
	table := liveness.peers.Load()
	if table == nil {
		return
	}
	for i := range table.flat {
		node, peer := table.flat[i].node, table.flat[i].seen
		heard := peer.heard.Load()
		if heard != 0 && at-heard <= int64(liveness.lapse) {
			peer.lapsed = false
			continue
		}
		for index, sink := range liveness.sinks {
			entries := sink.quiescenceEntries()
			if peer.lapsed && peer.reported[index] == entries {
				continue
			}
			peer.reported[index] = entries
			sink.notifyNodeWake(node, nodeWakeLed)
		}
		peer.lapsed = true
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
	led      []rafttransport.NodeID
	member   []rafttransport.NodeID
	spareLed []rafttransport.NodeID
	spareMem []rafttransport.NodeID
}

func addUniqueNodeID(dst []rafttransport.NodeID, node rafttransport.NodeID) []rafttransport.NodeID {
	if slices.Contains(dst, node) {
		return dst
	}
	return append(dst, node)
}

func (set *nodeWakeSet) add(node rafttransport.NodeID, kind nodeWakeKind) {
	set.mu.Lock()
	defer set.mu.Unlock()
	switch kind {
	case nodeWakeLed:
		set.led = addUniqueNodeID(set.led, node)
	case nodeWakeMember:
		set.member = addUniqueNodeID(set.member, node)
	}
}

// take detaches the pending sets. The caller returns them with release.
func (set *nodeWakeSet) take() (led, member []rafttransport.NodeID, resolver memberNodeResolver) {
	set.mu.Lock()
	defer set.mu.Unlock()
	led, member = set.led, set.member
	set.led, set.member = set.spareLed, set.spareMem
	set.spareLed, set.spareMem = nil, nil
	return led, member, set.resolver
}

func (set *nodeWakeSet) release(led, member []rafttransport.NodeID) {
	led = led[:0]
	member = member[:0]
	set.mu.Lock()
	set.spareLed, set.spareMem = led, member
	set.mu.Unlock()
}

// nodeWakeMatch selects the quiesced groups a set of node events wakes. A
// group led by a lapsed node, or with any member on a restarted node, wakes;
// so does every group whose leader or member cannot be mapped to a node.
func nodeWakeMatch(
	resolver memberNodeResolver,
	led, member []rafttransport.NodeID,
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
			if slices.Contains(led, node) {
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
					if slices.Contains(member, node) {
						return true
					}
				}
			}
		}
		return false
	}
}
