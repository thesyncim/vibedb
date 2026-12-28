package rafttransport

import (
	"context"
	"sync"
	"sync/atomic"
)

type ordinaryPeerState uint8

const (
	peerReady ordinaryPeerState = iota
	peerRunning
	peerRetiringUnstarted
	peerRetiringRunning
)

func (s ordinaryPeerState) isRetiring() bool {
	return s >= peerRetiringUnstarted
}

type ordinaryPeer struct {
	node       NodeID
	cacheShard uint8
	ctx        context.Context
	cancel     context.CancelFunc
	done       chan struct{}

	// mu protects all mutable queue, reservation, in-flight, connection, state,
	// and lastFailure fields for this peer. When both OrdinaryTransport.mu and
	// peer.mu are acquired, OrdinaryTransport.mu is always acquired first.
	mu      sync.Mutex
	resCond *sync.Cond
	// state distinguishes a ready queue (whose done channel has no worker
	// owner) from a running worker, and preserves that distinction across
	// retirement so releaseRetiredPeer never deadlocks or double-closes done.
	state ordinaryPeerState

	queue []outboundFrame
	head  int
	count int
	bytes int64
	// Atomic mirrors of queue/reservation totals for lock-free Stats() and
	// worker wake/coalesce checks. Updated under peer.mu.
	queuedCount        atomic.Int32
	queuedBytes        atomic.Int64
	reservedCount      atomic.Int32
	reservedBytesStats atomic.Int64

	reservedFrames int
	reservedBytes  int64
	// inFlightFrames/Bytes cover a batch that has been detached from the
	// ring's head for encoding or network write. Retirement must wait for this
	// writer-owned work as well as queued/reserved frames.
	inFlightFrames int
	inFlightBytes  int64
	wake           chan struct{}

	writeBuffer   []byte
	directFrame   *pooledFrameBuffer
	batchFrames   []*pooledFrameBuffer
	releaseFrames []*pooledFrameBuffer
	connection    PeerConnection

	dialAttempts  atomic.Uint64
	dialFailures  atomic.Uint64
	writeFailures atomic.Uint64
	connections   atomic.Uint64
	sentFrames    atomic.Uint64
	sentBytes     atomic.Uint64
	// pingFrames and pingActive belong to the single PingIdlePeers caller:
	// the sentFrames count it last saw and the epoch time, in nanoseconds,
	// at which it last saw that count change or sent a ping. Zero means
	// never. The send path touches neither; idleness is read from the
	// sentFrames counter it already maintains.
	pingFrames  uint64
	pingActive  int64
	failureMu   sync.Mutex
	lastFailure PeerFailure
	_           [64]byte
}

const transportLinearPeerCap = 16

type peerDirectorySnap struct {
	peers []*ordinaryPeer
	slots []peerHashSlot // nil when len(peers) <= transportLinearPeerCap
	mask  uint64
}

func buildPeerHashSlots(peers []*ordinaryPeer) ([]peerHashSlot, uint64) {
	capSlots := nextPow2(len(peers) * 2)
	slots := make([]peerHashSlot, capSlots)
	mask := uint64(capSlots - 1)
	for i, p := range peers {
		pos := nodeIDHash(p.node) & mask
		for slots[pos].id != (NodeID{}) {
			pos = (pos + 1) & mask
		}
		slots[pos] = peerHashSlot{id: p.node, idx: uint32(i)}
	}
	return slots, mask
}

func lookupPeerHashSlots(peers []*ordinaryPeer, slots []peerHashSlot, mask uint64, node NodeID) *ordinaryPeer {
	pos := nodeIDHash(node) & mask
	for {
		slot := slots[pos]
		if slot.id == (NodeID{}) {
			return nil
		}
		if slot.id == node {
			return peers[slot.idx]
		}
		pos = (pos + 1) & mask
	}
}

func (s *peerDirectorySnap) lookup(node NodeID) *ordinaryPeer {
	if s == nil {
		return nil
	}
	if len(s.slots) > 0 {
		return lookupPeerHashSlots(s.peers, s.slots, s.mask, node)
	}
	for _, peer := range s.peers {
		if peer.node == node {
			return peer
		}
	}
	return nil
}

func peerCacheShard(node NodeID) uint8 {
	var h uint8
	for _, b := range node {
		h ^= b
	}
	return h & (frameCacheShards - 1)
}

func (transport *OrdinaryTransport) peerByNodeLocked(node NodeID) *ordinaryPeer {
	if len(transport.byNode) > 0 {
		return lookupPeerHashSlots(transport.peers, transport.byNode, transport.byMask, node)
	}
	for _, peer := range transport.peers {
		if peer.node == node {
			return peer
		}
	}
	return nil
}

func (transport *OrdinaryTransport) rebuildByNodeLocked() {
	if len(transport.peers) <= transportLinearPeerCap {
		transport.byNode = nil
		transport.byMask = 0
		return
	}
	transport.byNode, transport.byMask = buildPeerHashSlots(transport.peers)
}

func (transport *OrdinaryTransport) addPeerLocked(peer *ordinaryPeer) {
	transport.peers = append(transport.peers, peer)
	transport.rebuildByNodeLocked()
}

func (transport *OrdinaryTransport) removePeerLocked(peer *ordinaryPeer) bool {
	if transport.peerByNodeLocked(peer.node) != peer {
		return false
	}
	for index, candidate := range transport.peers {
		if candidate == peer {
			copy(transport.peers[index:], transport.peers[index+1:])
			transport.peers[len(transport.peers)-1] = nil
			transport.peers = transport.peers[:len(transport.peers)-1]
			break
		}
	}
	transport.rebuildByNodeLocked()
	return true
}

func (transport *OrdinaryTransport) publishByNodeLocked() {
	peers := make([]*ordinaryPeer, len(transport.peers))
	copy(peers, transport.peers)
	snap := &peerDirectorySnap{peers: peers}
	if len(peers) > transportLinearPeerCap {
		snap.slots, snap.mask = buildPeerHashSlots(peers)
	}
	transport.dirSnap.Store(snap)
}

func (transport *OrdinaryTransport) lookupPeer(node NodeID) *ordinaryPeer {
	return transport.dirSnap.Load().lookup(node)
}

func (transport *OrdinaryTransport) newPeer(node NodeID) *ordinaryPeer {
	peerCtx, cancel := context.WithCancel(transport.ctx)
	peer := &ordinaryPeer{
		node: node, cacheShard: peerCacheShard(node),
		ctx: peerCtx, cancel: cancel, done: make(chan struct{}),
		queue:         make([]outboundFrame, transport.queueLimits.PerPeerFrames),
		wake:          make(chan struct{}, 1),
		batchFrames:   make([]*pooledFrameBuffer, transport.coalesce.MaxFrames),
		releaseFrames: make([]*pooledFrameBuffer, transport.coalesce.MaxFrames),
	}
	peer.resCond = sync.NewCond(&peer.mu)
	return peer
}

// AddPeer installs one bounded queue for an already enrolled physical peer.
// It is idempotent for the same live queue and starts its worker immediately
// when Run is already active.  The method performs no network I/O while the
// transport mutex is held.
func (transport *OrdinaryTransport) AddPeer(node NodeID) error {
	if transport == nil || node == (NodeID{}) || node == transport.registry.LocalNode() {
		return ErrInvalidTransport
	}
	if !transport.registry.IsPeerEnrolled(node) {
		return ErrPeerUnauthorized
	}
	transport.reclaimUnusedPeers(node)
	transport.mu.Lock()
	if existing := transport.peerByNodeLocked(node); existing != nil {
		existing.mu.Lock()
		retiring := existing.state.isRetiring()
		existing.mu.Unlock()
		transport.mu.Unlock()
		if retiring {
			return ErrBackpressure
		}
		return nil
	}
	if transport.workersClosed || transport.state.Load() == transportClosed || context.Cause(transport.ctx) != nil {
		transport.mu.Unlock()
		return ErrTransportClosed
	}
	// The first check is intentionally repeated under the transport lock. A
	// retirement may complete between the caller-side directory read and this
	// point; never create a queue for a peer that is no longer enrolled.
	if !transport.registry.IsPeerEnrolled(node) {
		transport.mu.Unlock()
		return ErrPeerUnauthorized
	}
	if !transport.peerCapacityAvailableLocked() {
		transport.mu.Unlock()
		return ErrBackpressure
	}
	peer := transport.newPeer(node)
	transport.addPeerLocked(peer)
	if !transport.enforceGlobalBytes.Load() &&
		int64(len(transport.peers))*transport.queueLimits.PerPeerBytes > transport.queueLimits.GlobalBytes {
		transport.enableGlobalBytesLocked()
	}
	transport.publishByNodeLocked()
	if transport.state.Load() == transportRunning && !transport.workersClosed {
		transport.startPeerLocked(peer)
	}
	transport.mu.Unlock()
	return nil
}

// EnrollPeer atomically publishes a physical enrollment. Outbound queues are
// disposable and allocated by the first authorized send, not enrollment.
func (transport *OrdinaryTransport) EnrollPeer(
	intent EnrollmentIntent,
	verifier EnrollmentVerifier,
) error {
	return transport.EnrollPeerContext(context.Background(), intent, verifier)
}

// EnrollPeerContext carries cancellation into a remote catalog verifier.
func (transport *OrdinaryTransport) EnrollPeerContext(
	ctx context.Context,
	intent EnrollmentIntent,
	verifier EnrollmentVerifier,
) error {
	if transport == nil || transport.registry == nil {
		return ErrInvalidTransport
	}
	return transport.registry.EnrollPeerContextWithCommit(ctx, intent, verifier, nil)
}

// EnrollMember is the atomic physical-peer plus existing-group member
// enrollment used immediately before a certified membership grant.  It does
// not publish MemberVoter or MemberLearner authority.
func (transport *OrdinaryTransport) EnrollMember(
	intent EnrollmentIntent,
	verifier EnrollmentVerifier,
) error {
	return transport.EnrollMemberContext(context.Background(), intent, verifier)
}

// EnrollMemberContext is the cancellation-aware exact-member enrollment path.
// Verifier I/O completes before registry/transport locks are taken.
func (transport *OrdinaryTransport) EnrollMemberContext(
	ctx context.Context,
	intent EnrollmentIntent,
	verifier EnrollmentVerifier,
) error {
	return transport.EnrollMemberContextWithCommit(ctx, intent, verifier, nil)
}

// EnrollMemberContextWithCommit enrolls one existing-group member and runs
// commit before the registry publishes its new directory cut. The hook is
// used by serving processes to persist an authenticated endpoint receipt
// against the pre-enrollment roster before the enrollment becomes visible
// to ordinary traffic.
func (transport *OrdinaryTransport) EnrollMemberContextWithCommit(
	ctx context.Context,
	intent EnrollmentIntent,
	verifier EnrollmentVerifier,
	commit func() error,
) error {
	if transport == nil || transport.registry == nil {
		return ErrInvalidTransport
	}
	return transport.registry.EnrollMemberContextWithCommit(ctx, intent, verifier, commit)
}

// markRetiringLocked preserves whether a worker owns the done channel.
func (peer *ordinaryPeer) markRetiringLocked() {
	if peer.state == peerRunning {
		peer.state = peerRetiringRunning
	} else {
		peer.state = peerRetiringUnstarted
	}
}

// reclaimUnusedPeers drops only transport state. The registry's durable
// physical identity remains available for control traffic and future placement.
// Select against one serialized cross-group authority cut, then cancel/join
// workers without either publication or transport locks held.
func (transport *OrdinaryTransport) reclaimUnusedPeers(keep NodeID) {
	var retired []*ordinaryPeer
	transport.registry.dynamicMu.Lock()
	transport.mu.Lock()
	for _, peer := range transport.peers {
		if peer.node != keep && !transport.registry.peerReplicates(peer.node) {
			peer.mu.Lock()
			if !peer.state.isRetiring() {
				peer.markRetiringLocked()
				retired = append(retired, peer)
			}
			peer.mu.Unlock()
		}
	}
	transport.mu.Unlock()
	transport.registry.dynamicMu.Unlock()
	for _, peer := range retired {
		transport.releaseRetiredPeer(peer)
	}
}

// releaseRetiredPeer owns a peer already marked retiring. The map entry stays
// reserved until its worker and encoders finish, so stale handles cannot publish
// into a successor queue or escape the shared frame/byte accounting.
func (transport *OrdinaryTransport) releaseRetiredPeer(peer *ordinaryPeer) {
	peer.cancel()
	peer.mu.Lock()
	connection, state := peer.connection, peer.state
	peer.mu.Unlock()
	if connection != nil {
		_ = connection.Close()
	}
	peer.notify()
	if state == peerRetiringRunning {
		<-peer.done
	} else {
		close(peer.done)
	}
	peer.mu.Lock()
	for peer.reservedFrames != 0 {
		peer.resCond.Wait()
	}
	buffers, drainedBytes := peer.drainLocked(nil)
	if len(buffers) != 0 && transport.enforceGlobalBytes.Load() {
		transport.globalQueue.release(int64(len(buffers)), drainedBytes)
	}
	peer.mu.Unlock()
	transport.mu.Lock()
	if transport.removePeerLocked(peer) {
		transport.publishByNodeLocked()
	}
	transport.mu.Unlock()
	for _, buffer := range buffers {
		transport.frames.put(buffer)
	}
}

// peerCapacityAvailableLocked accounts for the fixed per-peer ring and
// coalescing scratch allocated by newPeer. The frame/byte queues remain
// separately bounded at send time, but their retained slices must also stay
// within the process-wide arena when churn adds idle peers after Run starts.
// transport.mu must be held by the caller.
func (transport *OrdinaryTransport) peerCapacityAvailableLocked() bool {
	if transport == nil {
		return false
	}
	next := len(transport.peers) + 1
	if next > peerLimit(transport.registry.limits) || next > AbsoluteMaxTransportPeers {
		return false
	}
	if int64(next)*int64(transport.queueLimits.PerPeerFrames) > int64(transport.queueLimits.GlobalFrames) {
		return false
	}
	return int64(next)*int64(transport.coalesce.RetainedBytes) <= AbsoluteMaxRetainedCoalesceBytes
}

func (transport *OrdinaryTransport) startPeerLocked(peer *ordinaryPeer) {
	if peer == nil || transport.workersClosed {
		return
	}
	peer.mu.Lock()
	if peer.state != peerReady {
		peer.mu.Unlock()
		return
	}
	peer.state = peerRunning
	peer.mu.Unlock()
	transport.workerWG.Add(1)
	go func() {
		defer transport.workerWG.Done()
		defer close(peer.done)
		transport.runPeer(peer)
	}()
}

// RetirePeer removes one transport worker only after the registry proves that
// no current authority or transition references the physical identity and the
// queue has no outstanding send.  The worker is joined before its map entry is
// forgotten, which prevents abandoned reconnect goroutines during churn.
func (transport *OrdinaryTransport) RetirePeer(node NodeID) error {
	if transport == nil || node == (NodeID{}) {
		return ErrNodeNotFound
	}
	peerRecord, err := transport.registry.PhysicalPeer(node)
	if err != nil {
		return err
	}
	proof := PeerRetirementProof{
		NodeID: node, Incarnation: peerRecord.Incarnation, Revision: peerRecord.Revision,
		DirectoryRevision: transport.registry.PeerDirectoryRevision(),
		DirectoryDigest:   transport.registry.PeerDirectoryDigest(),
	}
	return transport.RetirePeerWithProof(proof)
}

func (transport *OrdinaryTransport) RetirePeerWithProof(proof PeerRetirementProof) error {
	if transport == nil || proof.NodeID == (NodeID{}) {
		return ErrNodeNotFound
	}
	var peer *ordinaryPeer
	err := transport.registry.RetirePhysicalPeer(proof, func() error {
		transport.mu.Lock()
		defer transport.mu.Unlock()
		peer = transport.peerByNodeLocked(proof.NodeID)
		if peer == nil {
			// A registry may be used without a local queue (for example before
			// an empty node starts its transport).  Retiring its directory entry
			// is still safe; there is no worker or pending frame to join.
			return nil
		}
		peer.mu.Lock()
		defer peer.mu.Unlock()
		if peer.state.isRetiring() {
			return ErrPeerConflict
		}
		if peer.count != 0 || peer.reservedFrames != 0 || peer.bytes != 0 || peer.reservedBytes != 0 ||
			peer.inFlightFrames != 0 || peer.inFlightBytes != 0 {
			return ErrPeerBusy
		}
		peer.markRetiringLocked()
		return nil
	})
	if err != nil {
		return err
	}
	if peer != nil {
		transport.releaseRetiredPeer(peer)
	}
	return nil
}
