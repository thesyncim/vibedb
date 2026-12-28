package rafttransport

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

const (
	AbsoluteMaxTransportPeers              = 4096
	AbsoluteMaxQueuedFrames                = 65536
	AbsoluteMaxQueuedBytes           int64 = 1 << 30
	AbsoluteMaxCoalescedFrames             = 256
	AbsoluteMaxRetainedCoalesceBytes int64 = 256 << 20

	AbsoluteMaxCoalesceDelay  = time.Second
	AbsoluteMaxReconnectDelay = time.Minute
)

// QueueLimits bounds owned encoded frames before any network wait. Byte limits
// charge retained buffer capacity, including any size-class rounding. A frame
// that cannot fit is rejected synchronously with ErrBackpressure.
type QueueLimits struct {
	PerPeerFrames int
	PerPeerBytes  int64
	GlobalFrames  int
	GlobalBytes   int64
}

// CoalesceLimits bounds one ordinary stream write. MaxBytes includes every
// four-byte stream record header. RetainedBytes caps warmed write scratch.
type CoalesceLimits struct {
	MaxFrames     int
	MaxBytes      int
	MaxDelay      time.Duration
	RetainedBytes int
}

// ReconnectBackoff returns the delay after consecutive failures. Core
// clamps the result to [0, MaxReconnectDelay].
type ReconnectBackoff func(failures uint32) time.Duration

// OrdinaryTransportOptions owns one outbound stream and bounded queue per
// configured remote node. The slice may be empty for a node-scoped process
// that enrolls its first physical peer after startup; every supplied peer
// must be nonzero, unique, enrolled, and different from LocalNode.
type OrdinaryTransportOptions struct {
	Registry           *StaticRegistry
	Peers              []NodeID
	Dialer             OrdinaryDialer
	Queue              QueueLimits
	Coalesce           CoalesceLimits
	Wait               DelayWaitFunc
	Backoff            ReconnectBackoff
	MaxReconnectDelay  time.Duration
	WriteDeadline      DeadlineFunc
	RetainedFrameBytes int
	// BootIncarnation is this process's nonzero boot incarnation. Every new
	// outbound stream opens with a hello: one ping frame carrying it, so the
	// receiver knows the sender's incarnation from first contact on every
	// (re)connection, however busy the stream is afterwards.
	BootIncarnation uint64
	// OnPeerDisconnect is an optional nonblocking callback invoked when an
	// active peer stream drops or an outbound dial/write fails while the peer
	// worker is still live.
	OnPeerDisconnect func(NodeID)
}

const (
	transportReady uint32 = iota
	transportRunning
	transportClosed
)

// OrdinaryTransport is a bounded, fail-fast outbound ordinary-message lane.
// One worker and one persistent authenticated stream belong to each peer, so a
// stalled peer cannot block another peer's queue or writer.
type OrdinaryTransport struct {
	registry         *StaticRegistry
	dialer           OrdinaryDialer
	queueLimits      QueueLimits
	coalesce         CoalesceLimits
	wait             DelayWaitFunc
	backoff          ReconnectBackoff
	maxBackoff       time.Duration
	writeDeadline    DeadlineFunc
	onPeerDisconnect func(NodeID)
	boot             uint64
	frames           boundedFrameBufferCache

	// peers and byNode are mutated only under mu. Hot-path lookups read the
	// immutable COW snapshot published in dirSnap without acquiring mu.
	// byNode stays nil while len(peers) <= transportLinearPeerCap.
	peers    []*ordinaryPeer
	byNode   []peerHashSlot
	byMask   uint64
	dirSnap  atomic.Pointer[peerDirectorySnap]
	workerWG sync.WaitGroup

	// mu serializes cold control-plane peer membership changes and workerWG
	// admission shutdown (workersClosed).
	mu            sync.Mutex
	workersClosed bool
	// epoch anchors PingIdlePeers' times on the monotonic clock of the pulse
	// that calls it.
	epoch time.Time
	// enforceGlobalBytes is a monotonic latch enabled only when the sum of
	// configured per-peer byte limits exceeds queueLimits.GlobalBytes. While
	// false, per-peer limits mathematically bound global frames and bytes, so
	// hot-path Send/commitPeerBatch touch zero shared cache lines.
	enforceGlobalBytes atomic.Bool
	globalQueue        frameBudget

	// beforeEncode is a test-only scheduling seam. Production leaves it nil.
	beforeEncode func()
	// beforeFrameReturn is a test-only scheduling seam after queue unlock.
	beforeFrameReturn func()

	state   atomic.Uint32
	started chan struct{}
	ctx     context.Context
	cancel  context.CancelCauseFunc
}

// NewOrdinaryTransport allocates only bounded peer rings and control channels.
// Run starts the network workers.
func NewOrdinaryTransport(options OrdinaryTransportOptions) (*OrdinaryTransport, error) {
	retain := options.RetainedFrameBytes
	if retain == 0 {
		retain = DefaultRetainedFrameBytes
	}
	if err := validateOrdinaryTransportOptions(options, retain); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	transport := &OrdinaryTransport{
		registry: options.Registry, dialer: options.Dialer,
		queueLimits: options.Queue, coalesce: options.Coalesce,
		wait: options.Wait, backoff: options.Backoff,
		maxBackoff: options.MaxReconnectDelay, writeDeadline: options.WriteDeadline,
		onPeerDisconnect: options.OnPeerDisconnect, boot: options.BootIncarnation,
		frames: newBoundedFrameBufferCache(
			options.Queue.GlobalFrames, options.Queue.GlobalBytes, retain,
		),
		peers:   make([]*ordinaryPeer, 0, len(options.Peers)),
		started: make(chan struct{}), ctx: ctx, cancel: cancel,
		epoch: time.Now(),
	}
	for _, node := range options.Peers {
		peer := transport.newPeer(node)
		transport.addPeerLocked(peer)
	}
	if int64(len(transport.peers))*options.Queue.PerPeerBytes > options.Queue.GlobalBytes {
		transport.enforceGlobalBytes.Store(true)
	}
	transport.publishByNodeLocked()
	return transport, nil
}

func validateOrdinaryTransportOptions(options OrdinaryTransportOptions, retain int) error {
	peers := len(options.Peers)
	queue := options.Queue
	coalesce := options.Coalesce
	minimumOwnedBytes, _, _ := framedFrameCapacity(FrameHeaderBytes, retain)
	if options.Registry == nil || options.Dialer == nil || options.Wait == nil ||
		options.Backoff == nil || options.WriteDeadline == nil || options.BootIncarnation == 0 ||
		peers > AbsoluteMaxTransportPeers ||
		queue.PerPeerFrames <= 0 || queue.PerPeerFrames > AbsoluteMaxQueuedFrames ||
		queue.GlobalFrames < queue.PerPeerFrames || queue.GlobalFrames > AbsoluteMaxQueuedFrames ||
		int64(peers)*int64(queue.PerPeerFrames) > int64(queue.GlobalFrames) ||
		queue.PerPeerBytes < int64(minimumOwnedBytes) || queue.PerPeerBytes > AbsoluteMaxQueuedBytes ||
		queue.GlobalBytes < queue.PerPeerBytes || queue.GlobalBytes > AbsoluteMaxQueuedBytes ||
		coalesce.MaxFrames <= 0 || coalesce.MaxFrames > queue.PerPeerFrames ||
		coalesce.MaxFrames > AbsoluteMaxCoalescedFrames ||
		coalesce.MaxBytes < StreamRecordHeaderBytes+FrameHeaderBytes ||
		int64(coalesce.MaxBytes) > queue.PerPeerBytes+int64(StreamRecordHeaderBytes*coalesce.MaxFrames) ||
		coalesce.MaxDelay < 0 || coalesce.MaxDelay > AbsoluteMaxCoalesceDelay ||
		coalesce.RetainedBytes < StreamRecordHeaderBytes+FrameHeaderBytes ||
		coalesce.RetainedBytes > coalesce.MaxBytes ||
		int64(peers)*int64(coalesce.RetainedBytes) > AbsoluteMaxRetainedCoalesceBytes ||
		retain < FrameHeaderBytes || retain > MaxFrameBytes ||
		options.MaxReconnectDelay < 0 || options.MaxReconnectDelay > AbsoluteMaxReconnectDelay {
		return ErrInvalidTransport
	}
	var seen []NodeID
	var seenMask uint64
	if peers > transportLinearPeerCap {
		capSlots := nextPow2(peers * 2)
		seen = make([]NodeID, capSlots)
		seenMask = uint64(capSlots - 1)
	}
	local := options.Registry.LocalNode()
	for i, node := range options.Peers {
		if node == (NodeID{}) || node == local {
			return ErrInvalidTransport
		}
		if !options.Registry.IsPeerEnrolled(node) {
			return ErrInvalidTransport
		}
		if seen != nil {
			pos := nodeIDHash(node) & seenMask
			for seen[pos] != (NodeID{}) {
				if seen[pos] == node {
					return ErrInvalidTransport
				}
				pos = (pos + 1) & seenMask
			}
			seen[pos] = node
		} else {
			for j := range i {
				if options.Peers[j] == node {
					return ErrInvalidTransport
				}
			}
		}
	}
	return nil
}

// Run serves every peer until parent is canceled or Close is called. It may be
// called once. Every dial and wait hook must honor the derived context.
func (transport *OrdinaryTransport) Run(parent context.Context) error {
	if transport == nil || parent == nil {
		return ErrTransportClosed
	}
	// Serialize the state transition and initial worker launch with AddPeer.
	// Without this lock an AddPeer arriving after the CAS but before the
	// initial clone could start a worker that Run then starts a second time.
	transport.mu.Lock()
	if !transport.state.CompareAndSwap(transportReady, transportRunning) {
		transport.mu.Unlock()
		return ErrTransportClosed
	}
	close(transport.started)
	stopParent := context.AfterFunc(parent, func() {
		cause := context.Cause(parent)
		if cause == nil {
			cause = context.Canceled
		}
		transport.cancel(cause)
	})
	defer stopParent()
	if cause := context.Cause(parent); cause != nil {
		transport.cancel(cause)
	}

	// Keep one supervisor counted while the transport is running. It seals
	// workersClosed under transport.mu before decrementing workerWG so AddPeer
	// can never call workerWG.Add concurrently with workerWG.Wait returning,
	// including when parent cancels directly or on a genuinely empty node whose
	// first peer arrives later.
	transport.workerWG.Add(1)
	go func() {
		<-transport.ctx.Done()
		transport.mu.Lock()
		transport.workersClosed = true
		transport.state.Store(transportClosed)
		transport.mu.Unlock()
		transport.workerWG.Done()
	}()
	for _, peer := range transport.peers {
		transport.startPeerLocked(peer)
	}
	transport.mu.Unlock()
	transport.workerWG.Wait()
	transport.state.Store(transportClosed)
	transport.waitForActiveSends()
	transport.drainQueues()
	transport.frames.close()
	cause := context.Cause(transport.ctx)
	if cause == nil {
		return ErrTransportClosed
	}
	return cause
}

// Close stops every worker and closes every active stream. It is idempotent.
func (transport *OrdinaryTransport) Close() error {
	if transport == nil {
		return nil
	}
	for {
		state := transport.state.Load()
		switch state {
		case transportReady:
			if !transport.state.CompareAndSwap(transportReady, transportClosed) {
				continue
			}
			transport.cancel(ErrTransportClosed)
			close(transport.started)
			transport.mu.Lock()
			transport.workersClosed = true
			for _, peer := range transport.peers {
				peer.cancel()
			}
			transport.mu.Unlock()
			transport.drainQueues()
			transport.frames.close()
			return nil
		case transportRunning:
			if !transport.state.CompareAndSwap(transportRunning, transportClosed) {
				continue
			}
			transport.cancel(ErrTransportClosed)
			return nil
		default:
			return nil
		}
	}
}

// Started closes exactly once when Run acquires the transport or Close retires
// it before start. After receiving, Running distinguishes those two states.
func (transport *OrdinaryTransport) Started() <-chan struct{} {
	if transport == nil {
		return nil
	}
	return transport.started
}

// Running reports whether Run owns the outbound workers.
func (transport *OrdinaryTransport) Running() bool {
	return transport != nil && transport.state.Load() == transportRunning &&
		context.Cause(transport.ctx) == nil
}

// PeerStats is a point-in-time transport snapshot. Queue byte fields charge
// buffer capacity. SentFrames and SentBytes count successful local writes, not
// receiver acknowledgement. SentBytes excludes stream record headers.
type PeerStats struct {
	QueuedFrames   int
	QueuedBytes    int64
	ReservedFrames int
	ReservedBytes  int64
	DialAttempts   uint64
	DialFailures   uint64
	WriteFailures  uint64
	Connections    uint64
	SentFrames     uint64
	SentBytes      uint64
	LastFailure    PeerFailure
}

// Stats reports one configured peer without allocating or contending with the
// peer's outbound send/worker queue mutex.
func (transport *OrdinaryTransport) Stats(node NodeID) (PeerStats, error) {
	if transport == nil {
		return PeerStats{}, ErrNodeNotFound
	}
	peer := transport.lookupPeer(node)
	if peer == nil {
		return PeerStats{}, ErrNodeNotFound
	}
	peer.failureMu.Lock()
	lastFailure := peer.lastFailure
	peer.failureMu.Unlock()
	return PeerStats{
		QueuedFrames:   int(peer.queuedCount.Load()),
		QueuedBytes:    peer.queuedBytes.Load(),
		ReservedFrames: int(peer.reservedCount.Load()),
		ReservedBytes:  peer.reservedBytesStats.Load(),
		DialAttempts:   peer.dialAttempts.Load(),
		DialFailures:   peer.dialFailures.Load(),
		WriteFailures:  peer.writeFailures.Load(),
		Connections:    peer.connections.Load(),
		SentFrames:     peer.sentFrames.Load(),
		SentBytes:      peer.sentBytes.Load(),
		LastFailure:    lastFailure,
	}, nil
}

// GlobalQueueStats reports the exact current queued and reserved frame budget.
func (transport *OrdinaryTransport) GlobalQueueStats() (frames int, bytes int64) {
	if transport == nil {
		return 0, 0
	}
	if transport.enforceGlobalBytes.Load() {
		return transport.globalQueue.totals()
	}
	if snap := transport.dirSnap.Load(); snap != nil {
		for _, peer := range snap.peers {
			frames += int(peer.queuedCount.Load()) + int(peer.reservedCount.Load())
			bytes += peer.queuedBytes.Load() + peer.reservedBytesStats.Load()
		}
	}
	return frames, bytes
}
