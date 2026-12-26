package rafttransport

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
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

type outboundFrame struct {
	buffer *pooledFrameBuffer
}

const frameCacheShards = 16

type frameBufferShard struct {
	mu         sync.Mutex
	free       [bits.UintSize]*pooledFrameBuffer
	freeFramed [bits.UintSize]*pooledFrameBuffer
	freeCount  atomic.Int32
	_          [64]byte
}

type boundedFrameBufferCache struct {
	maxFrames int
	maxBytes  int64
	retain    int

	closed atomic.Bool
	// owned packs ownedFrames (upper 24 bits) and ownedBytes (lower 40 bits)
	// into one atomic.Uint64 so frame+byte reservation is a single CAS and
	// never transiently starves concurrent callers on bytes exhaustion.
	owned     atomic.Uint64
	nextShard atomic.Uint64

	shards [frameCacheShards]frameBufferShard
}

func newBoundedFrameBufferCache(maxFrames int, maxBytes int64, retain int) boundedFrameBufferCache {
	return boundedFrameBufferCache{
		maxFrames: maxFrames,
		maxBytes:  maxBytes,
		retain:    retain,
	}
}

// frameBufferCapacity rounds retained buffers into a fixed power-of-two class.
// The final class is capped at retain when retain is not a power of two.
func frameBufferCapacity(size, retain int) (capacity int, class int, cacheable bool) {
	if size <= 0 || retain <= 0 {
		return 0, 0, false
	}
	if size > retain {
		return size, 0, false
	}
	class = bits.Len(uint(size - 1))
	capacity = 1 << class
	if capacity > retain {
		capacity = retain
	}
	return capacity, class, true
}

// framedFrameCapacity reserves the stream record header in the owned buffer.
// The prefix is charged to the same bounded cache as the frame body. A frame
// whose prefix would exceed the retained size is still valid, but is released
// after use instead of being warmed in the cache.
func framedFrameCapacity(frameSize, retain int) (capacity, class int, cacheable bool) {
	if frameSize <= 0 || retain <= 0 ||
		frameSize > int(^uint(0)>>1)-StreamRecordHeaderBytes {
		return 0, 0, false
	}
	storageSize := frameSize + StreamRecordHeaderBytes
	if storageSize > retain {
		return storageSize, 0, false
	}
	return frameBufferCapacity(storageSize, retain)
}

func (cache *boundedFrameBufferCache) get(size int) (*pooledFrameBuffer, error) {
	if cache == nil || size <= 0 || int64(size) > cache.maxBytes {
		return nil, ErrInvalidTransport
	}
	capacity, class, cacheable := frameBufferCapacity(size, cache.retain)
	return cache.getStorage(size, capacity, class, cacheable, false, -1)
}

func (cache *boundedFrameBufferCache) getFramed(frameSize int) (*pooledFrameBuffer, error) {
	return cache.getFramedShard(frameSize, -1)
}

func (cache *boundedFrameBufferCache) getFramedShard(frameSize int, shard int) (*pooledFrameBuffer, error) {
	if cache == nil || frameSize <= 0 ||
		frameSize > int(^uint(0)>>1)-StreamRecordHeaderBytes {
		return nil, ErrInvalidTransport
	}
	storageSize := frameSize + StreamRecordHeaderBytes
	if int64(storageSize) > cache.maxBytes {
		return nil, ErrInvalidTransport
	}
	capacity, class, cacheable := framedFrameCapacity(frameSize, cache.retain)
	return cache.getStorage(storageSize, capacity, class, cacheable, true, shard)
}

func (cache *boundedFrameBufferCache) popFromShard(
	shard *frameBufferShard,
	class int,
	framed bool,
) *pooledFrameBuffer {
	var buffer *pooledFrameBuffer
	if framed {
		buffer = shard.freeFramed[class]
		if buffer != nil {
			shard.freeFramed[class] = buffer.next
		}
	} else {
		buffer = shard.free[class]
		if buffer != nil {
			shard.free[class] = buffer.next
		}
	}
	if buffer != nil {
		buffer.next = nil
		shard.freeCount.Add(-1)
	}
	return buffer
}

func (cache *boundedFrameBufferCache) tryPopCached(
	class int,
	framed bool,
	hint int,
) *pooledFrameBuffer {
	if hint >= 0 {
		start := hint & (frameCacheShards - 1)
		shard := &cache.shards[start]
		if shard.freeCount.Load() > 0 {
			if shard.mu.TryLock() {
				buffer := cache.popFromShard(shard, class, framed)
				shard.mu.Unlock()
				if buffer != nil {
					return buffer
				}
			}
		}
		for offset := 1; offset < frameCacheShards; offset++ {
			s := &cache.shards[(start+offset)&(frameCacheShards-1)]
			if s.freeCount.Load() <= 0 {
				continue
			}
			if s.mu.TryLock() {
				buffer := cache.popFromShard(s, class, framed)
				s.mu.Unlock()
				if buffer != nil {
					return buffer
				}
			}
		}
		for offset := 0; offset < frameCacheShards; offset++ {
			s := &cache.shards[(start+offset)&(frameCacheShards-1)]
			if s.freeCount.Load() <= 0 {
				continue
			}
			s.mu.Lock()
			buffer := cache.popFromShard(s, class, framed)
			s.mu.Unlock()
			if buffer != nil {
				return buffer
			}
		}
		return nil
	}
	// Unhinted lookup: try uncontended shards first, then blocking scan.
	for i := range cache.shards {
		s := &cache.shards[i]
		if s.freeCount.Load() <= 0 {
			continue
		}
		if s.mu.TryLock() {
			buffer := cache.popFromShard(s, class, framed)
			s.mu.Unlock()
			if buffer != nil {
				return buffer
			}
		}
	}
	for i := range cache.shards {
		s := &cache.shards[i]
		if s.freeCount.Load() <= 0 {
			continue
		}
		s.mu.Lock()
		buffer := cache.popFromShard(s, class, framed)
		s.mu.Unlock()
		if buffer != nil {
			return buffer
		}
	}
	return nil
}

func (cache *boundedFrameBufferCache) reserveOwned(capacity int64) bool {
	delta := (uint64(1) << globalQueueFrameShift) | uint64(capacity)
	maxFrames := uint64(cache.maxFrames)
	maxBytes := uint64(cache.maxBytes)
	for {
		cur := cache.owned.Load()
		curFrames := cur >> globalQueueFrameShift
		curBytes := cur & globalQueueBytesMask
		if curFrames >= maxFrames || uint64(capacity) > maxBytes-curBytes {
			return false
		}
		if cache.owned.CompareAndSwap(cur, cur+delta) {
			return true
		}
	}
}

func (cache *boundedFrameBufferCache) releaseOwned(frames, capacity int64) {
	delta := (uint64(frames) << globalQueueFrameShift) | uint64(capacity)
	cache.owned.Add(^delta + 1)
}

func (cache *boundedFrameBufferCache) evictOneFree() bool {
	for class := bits.UintSize - 1; class >= 0; class-- {
		for i := range cache.shards {
			s := &cache.shards[i]
			if s.freeCount.Load() <= 0 {
				continue
			}
			s.mu.Lock()
			var buffer *pooledFrameBuffer
			if b := s.free[class]; b != nil {
				s.free[class] = b.next
				buffer = b
			} else if b := s.freeFramed[class]; b != nil {
				s.freeFramed[class] = b.next
				buffer = b
			}
			if buffer != nil {
				buffer.next = nil
				capBytes := int64(buffer.ownedCapacity())
				s.freeCount.Add(-1)
				cache.releaseOwned(1, capBytes)
				buffer.bytes = nil
				buffer.record = nil
				s.mu.Unlock()
				return true
			}
			s.mu.Unlock()
		}
	}
	return false
}

func (cache *boundedFrameBufferCache) getStorage(
	size, capacity, class int,
	cacheable, framed bool,
	hint int,
) (*pooledFrameBuffer, error) {
	if cache == nil || size <= 0 || capacity < size {
		return nil, ErrInvalidTransport
	}
	if int64(capacity) > cache.maxBytes {
		return nil, ErrBackpressure
	}
	if cache.closed.Load() {
		return nil, ErrTransportClosed
	}
	if cacheable {
		if buffer := cache.tryPopCached(class, framed, hint); buffer != nil {
			if cache.closed.Load() {
				cache.put(buffer)
				return nil, ErrTransportClosed
			}
			if framed {
				buffer.record = buffer.record[:size]
				buffer.bytes = buffer.record[StreamRecordHeaderBytes:size]
			} else {
				buffer.bytes = buffer.bytes[:size]
			}
			return buffer, nil
		}
	}
	for {
		if cache.closed.Load() {
			return nil, ErrTransportClosed
		}
		if cache.reserveOwned(int64(capacity)) {
			if cache.closed.Load() {
				cache.releaseOwned(1, int64(capacity))
				return nil, ErrTransportClosed
			}
			var shardIdx uint8
			if hint >= 0 {
				shardIdx = uint8(hint & (frameCacheShards - 1))
			} else {
				shardIdx = uint8(cache.nextShard.Add(1) & (frameCacheShards - 1))
			}
			buffer := &pooledFrameBuffer{framed: framed, shard: shardIdx}
			if framed {
				buffer.record = make([]byte, size, capacity)
				buffer.bytes = buffer.record[StreamRecordHeaderBytes:size]
			} else {
				buffer.bytes = make([]byte, size, capacity)
			}
			return buffer, nil
		}
		if !cache.evictOneFree() {
			return nil, ErrBackpressure
		}
	}
}

func (cache *boundedFrameBufferCache) put(buffer *pooledFrameBuffer) {
	if cache == nil || buffer == nil {
		return
	}
	capacity := buffer.ownedCapacity()
	cacheable := capacity <= cache.retain
	if cacheable {
		// Frame payloads are pure non-pointer []byte buffers overwritten in
		// full on reuse (appendOutbound + record length header / AppendPing),
		// so reslicing to [:0] avoids redundant full-payload memsets.
		if buffer.framed {
			buffer.record = buffer.record[:0]
			buffer.bytes = nil
		} else {
			buffer.bytes = buffer.bytes[:0]
		}
	}
	if !cacheable || cache.closed.Load() {
		cache.releaseOwned(1, int64(capacity))
		buffer.bytes = nil
		buffer.record = nil
		return
	}
	_, class, validClass := frameBufferCapacity(capacity, cache.retain)
	if !validClass {
		cache.releaseOwned(1, int64(capacity))
		buffer.bytes = nil
		buffer.record = nil
		return
	}
	shard := &cache.shards[buffer.shard&(frameCacheShards-1)]
	shard.mu.Lock()
	if cache.closed.Load() {
		shard.mu.Unlock()
		cache.releaseOwned(1, int64(capacity))
		buffer.bytes = nil
		buffer.record = nil
		return
	}
	if buffer.framed {
		buffer.next = shard.freeFramed[class]
		shard.freeFramed[class] = buffer
	} else {
		buffer.next = shard.free[class]
		shard.free[class] = buffer
	}
	shard.freeCount.Add(1)
	shard.mu.Unlock()
}

func (cache *boundedFrameBufferCache) close() {
	if cache == nil {
		return
	}
	cache.closed.Store(true)
	for i := range cache.shards {
		s := &cache.shards[i]
		s.mu.Lock()
		var freedFrames, freedBytes int64
		for class := range s.free {
			for b := s.free[class]; b != nil; {
				next := b.next
				b.next = nil
				freedFrames++
				freedBytes += int64(b.ownedCapacity())
				b.bytes = nil
				b.record = nil
				b = next
			}
			s.free[class] = nil
			for b := s.freeFramed[class]; b != nil; {
				next := b.next
				b.next = nil
				freedFrames++
				freedBytes += int64(b.ownedCapacity())
				b.bytes = nil
				b.record = nil
				b = next
			}
			s.freeFramed[class] = nil
		}
		if freedFrames != 0 {
			s.freeCount.Add(-int32(freedFrames))
			cache.releaseOwned(freedFrames, freedBytes)
		}
		s.mu.Unlock()
	}
}

func (cache *boundedFrameBufferCache) stats() (
	ownedFrames int,
	ownedBytes int64,
	freeFrames int,
	closed bool,
) {
	if cache == nil {
		return 0, 0, 0, true
	}
	for i := range cache.shards {
		freeFrames += int(cache.shards[i].freeCount.Load())
	}
	packed := cache.owned.Load()
	ownedFrames = int(packed >> globalQueueFrameShift)
	ownedBytes = int64(packed & globalQueueBytesMask)
	if freeFrames > ownedFrames {
		freeFrames = ownedFrames
	}
	return ownedFrames,
		ownedBytes,
		freeFrames,
		cache.closed.Load()
}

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

const (
	transportReady uint32 = iota
	transportRunning
	transportClosed

	// globalQueue packs globalFrames (upper 24 bits, max 16M >> 65536) and
	// globalBytes (lower 40 bits, max 1 TiB >> 1 GiB) into one atomic.Uint64
	// so reserving and releasing both counters is a single atomic operation.
	globalQueueFrameShift = 40
	globalQueueBytesMask  = (uint64(1) << globalQueueFrameShift) - 1
)

const transportLinearPeerCap = 16

type peerDirectorySnap struct {
	peers []*ordinaryPeer
	byKey map[NodeID]*ordinaryPeer // nil when len(peers) <= transportLinearPeerCap
}

func (s *peerDirectorySnap) lookup(node NodeID) *ordinaryPeer {
	if s == nil {
		return nil
	}
	if s.byKey != nil {
		return s.byKey[node]
	}
	for _, peer := range s.peers {
		if peer.node == node {
			return peer
		}
	}
	return nil
}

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
	byNode   map[NodeID]*ordinaryPeer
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
	globalQueue        atomic.Uint64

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

func peerCacheShard(node NodeID) uint8 {
	var h uint8
	for _, b := range node {
		h ^= b
	}
	return h & (frameCacheShards - 1)
}

func (transport *OrdinaryTransport) peerByNodeLocked(node NodeID) *ordinaryPeer {
	if transport.byNode != nil {
		return transport.byNode[node]
	}
	for _, peer := range transport.peers {
		if peer.node == node {
			return peer
		}
	}
	return nil
}

func (transport *OrdinaryTransport) addPeerLocked(peer *ordinaryPeer) {
	transport.peers = append(transport.peers, peer)
	if transport.byNode != nil {
		transport.byNode[peer.node] = peer
	} else if len(transport.peers) > transportLinearPeerCap {
		byNode := make(map[NodeID]*ordinaryPeer, len(transport.peers)*2)
		for _, p := range transport.peers {
			byNode[p.node] = p
		}
		transport.byNode = byNode
	}
}

func (transport *OrdinaryTransport) removePeerLocked(peer *ordinaryPeer) bool {
	if transport.peerByNodeLocked(peer.node) != peer {
		return false
	}
	if transport.byNode != nil {
		delete(transport.byNode, peer.node)
	}
	for index, candidate := range transport.peers {
		if candidate == peer {
			copy(transport.peers[index:], transport.peers[index+1:])
			transport.peers[len(transport.peers)-1] = nil
			transport.peers = transport.peers[:len(transport.peers)-1]
			break
		}
	}
	if len(transport.peers) <= transportLinearPeerCap {
		transport.byNode = nil
	}
	return true
}

func (transport *OrdinaryTransport) publishByNodeLocked() {
	peers := make([]*ordinaryPeer, len(transport.peers))
	copy(peers, transport.peers)
	snap := &peerDirectorySnap{peers: peers}
	if len(peers) > transportLinearPeerCap {
		byKey := make(map[NodeID]*ordinaryPeer, len(peers))
		for _, p := range peers {
			byKey[p.node] = p
		}
		snap.byKey = byKey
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
	var seen map[NodeID]struct{}
	if peers > transportLinearPeerCap {
		seen = make(map[NodeID]struct{}, peers)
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
			if _, duplicate := seen[node]; duplicate {
				return ErrInvalidTransport
			}
			seen[node] = struct{}{}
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

// enableGlobalBytesLocked atomically snapshots all existing peer queues into
// globalQueue and latches enforceGlobalBytes=true while holding every peer.mu.
// Caller must hold transport.mu.
func (transport *OrdinaryTransport) enableGlobalBytesLocked() {
	for _, p := range transport.peers {
		p.mu.Lock()
	}
	var frames, bytes int64
	for _, p := range transport.peers {
		frames += int64(p.count + p.reservedFrames)
		bytes += p.bytes + p.reservedBytes
	}
	packed := (uint64(frames) << globalQueueFrameShift) | uint64(bytes)
	transport.globalQueue.Store(packed)
	transport.enforceGlobalBytes.Store(true)
	for _, p := range transport.peers {
		p.mu.Unlock()
	}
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
// used by serving processes to
// persist an authenticated endpoint receipt against the pre-enrollment roster
// before the enrollment becomes visible to ordinary traffic.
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
				if peer.state == peerRunning {
					peer.state = peerRetiringRunning
				} else {
					peer.state = peerRetiringUnstarted
				}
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
	var buffers []*pooledFrameBuffer
	var drainedFrames int64
	var drainedBytes int64
	for peer.count != 0 {
		frame := peer.queue[peer.head].buffer
		peer.queue[peer.head] = outboundFrame{}
		peer.head = (peer.head + 1) % len(peer.queue)
		peer.count--
		frameBytes := int64(frame.ownedCapacity())
		peer.bytes -= frameBytes
		drainedFrames++
		drainedBytes += frameBytes
		buffers = append(buffers, frame)
	}
	peer.queuedCount.Store(0)
	peer.queuedBytes.Store(0)
	if drainedFrames != 0 && transport.enforceGlobalBytes.Load() {
		transport.releaseGlobal(drainedFrames, drainedBytes)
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
		if peer.state == peerRunning {
			peer.state = peerRetiringRunning
		} else {
			peer.state = peerRetiringUnstarted
		}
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

// RemovePeer is a lifecycle spelling retained for transport owners that call
// the operation remove step rather than retirement.
func (transport *OrdinaryTransport) RemovePeer(node NodeID) error {
	return transport.RetirePeer(node)
}

// Send encodes and takes ownership of one ordinary frame during the call. The
// outbound message and its nested bytes remain borrowed and are not retained.
func (transport *OrdinaryTransport) Send(outbound raftmember.OutboundMessage) error {
	if transport == nil || transport.state.Load() != transportRunning ||
		context.Cause(transport.ctx) != nil {
		return ErrTransportClosed
	}
	plan, err := transport.registry.preflightOutbound(outbound)
	if err != nil {
		if errors.Is(err, errRetiredOutboundDestination) || errors.Is(err, errRetiredOutboundSource) {
			return nil // Committed removal canceled this queued ordinary packet.
		}
		return outboundFailure(outbound, err)
	}
	wireBytes := plan.frameSize + StreamRecordHeaderBytes
	if wireBytes > transport.coalesce.MaxBytes {
		return outboundFailure(outbound, ErrFrameTooLarge)
	}
	ownedSize, _, _ := framedFrameCapacity(plan.frameSize, transport.frames.retain)
	peer, err := transport.reserveOutbound(plan, ownedSize)
	if err != nil {
		return outboundFailure(outbound, err)
	}
	storage, err := transport.frames.getFramedShard(
		plan.frameSize, int(peer.cacheShard^outbound.Group.GroupID[len(outbound.Group.GroupID)-1]),
	)
	if err != nil {
		transport.unwindReservation(peer, ownedSize)
		if !errors.Is(err, ErrTransportClosed) && !errors.Is(err, ErrBackpressure) {
			transport.cancel(outboundFailure(outbound, err))
		}
		return outboundFailure(outbound, err)
	}
	if transport.beforeEncode != nil {
		transport.beforeEncode()
	}
	frame, err := transport.registry.appendOutbound(storage.bytes[:0], outbound, plan)
	if err != nil {
		transport.unwindReservation(peer, ownedSize)
		transport.frames.put(storage)
		return outboundFailure(outbound, err)
	}
	storage.bytes = frame
	if len(storage.record) < StreamRecordHeaderBytes+plan.frameSize {
		transport.unwindReservation(peer, ownedSize)
		transport.frames.put(storage)
		err := outboundFailure(outbound, ErrInvalidTransport)
		transport.cancel(err)
		return err
	}
	binary.BigEndian.PutUint32(
		storage.record[:StreamRecordHeaderBytes], uint32(plan.frameSize),
	)
	if err := transport.publishReservation(peer, storage, plan.frameSize, ownedSize); err != nil {
		transport.frames.put(storage)
		return outboundFailure(outbound, err)
	}
	peer.notify()
	return nil
}

func (transport *OrdinaryTransport) reserveGlobal(frameBytes int64) bool {
	delta := (uint64(1) << globalQueueFrameShift) | uint64(frameBytes)
	maxFrames := uint64(transport.queueLimits.GlobalFrames)
	maxBytes := uint64(transport.queueLimits.GlobalBytes)
	for {
		cur := transport.globalQueue.Load()
		curFrames := cur >> globalQueueFrameShift
		curBytes := cur & globalQueueBytesMask
		if curFrames >= maxFrames || uint64(frameBytes) > maxBytes-curBytes {
			return false
		}
		if transport.globalQueue.CompareAndSwap(cur, cur+delta) {
			return true
		}
	}
}

func (transport *OrdinaryTransport) releaseGlobal(frames, frameBytes int64) {
	delta := (uint64(frames) << globalQueueFrameShift) | uint64(frameBytes)
	transport.globalQueue.Add(^delta + 1)
}

func (transport *OrdinaryTransport) reserveOutbound(
	plan outboundFramePlan,
	ownedSize int,
) (*ordinaryPeer, error) {
	frameBytes := int64(ownedSize)
	peer := transport.lookupPeer(plan.destination)
	if peer == nil {
		if err := transport.AddPeer(plan.destination); err != nil {
			return nil, err
		}
		peer = transport.lookupPeer(plan.destination)
		if peer == nil {
			return nil, ErrBackpressure
		}
	}
	peer.mu.Lock()
	closed := transport.state.Load() != transportRunning || context.Cause(transport.ctx) != nil
	if closed || peer.state.isRetiring() ||
		peer.count+peer.reservedFrames >= len(peer.queue) ||
		frameBytes > transport.queueLimits.PerPeerBytes-peer.bytes-peer.reservedBytes {
		peer.mu.Unlock()
		if closed {
			return nil, ErrTransportClosed
		}
		return nil, ErrBackpressure
	}
	if transport.enforceGlobalBytes.Load() && !transport.reserveGlobal(frameBytes) {
		peer.mu.Unlock()
		return nil, ErrBackpressure
	}
	peer.reservedFrames++
	peer.reservedBytes += frameBytes
	peer.reservedCount.Store(int32(peer.reservedFrames))
	peer.reservedBytesStats.Store(peer.reservedBytes)
	peer.mu.Unlock()
	return peer, nil
}

func (transport *OrdinaryTransport) publishReservation(
	peer *ordinaryPeer,
	storage *pooledFrameBuffer,
	frameSize int,
	ownedSize int,
) error {
	if storage == nil || len(storage.bytes) != frameSize ||
		storage.ownedCapacity() != ownedSize || !storage.framed ||
		len(storage.record) != frameSize+StreamRecordHeaderBytes {
		transport.unwindReservation(peer, ownedSize)
		transport.cancel(ErrInvalidTransport)
		return ErrInvalidTransport
	}
	frameBytes := int64(ownedSize)
	peer.mu.Lock()
	if peer.reservedFrames <= 0 || peer.reservedBytes < frameBytes {
		peer.mu.Unlock()
		transport.cancel(ErrInvalidTransport)
		return ErrInvalidTransport
	}
	peer.reservedFrames--
	peer.reservedBytes -= frameBytes
	peer.reservedCount.Store(int32(peer.reservedFrames))
	peer.reservedBytesStats.Store(peer.reservedBytes)
	if peer.reservedFrames == 0 {
		peer.resCond.Broadcast()
	}
	closed := transport.state.Load() != transportRunning || context.Cause(transport.ctx) != nil
	if closed || peer.state.isRetiring() {
		if transport.enforceGlobalBytes.Load() {
			transport.releaseGlobal(1, frameBytes)
		}
		peer.mu.Unlock()
		if closed {
			return ErrTransportClosed
		}
		return ErrBackpressure
	}
	tail := (peer.head + peer.count) % len(peer.queue)
	peer.queue[tail] = outboundFrame{buffer: storage}
	peer.count++
	peer.bytes += frameBytes
	peer.queuedCount.Store(int32(peer.count))
	peer.queuedBytes.Store(peer.bytes)
	peer.mu.Unlock()
	return nil
}

// sinceEpoch returns now on the transport's monotonic epoch, never zero.
func (transport *OrdinaryTransport) sinceEpoch(now time.Time) int64 {
	return max(int64(now.Sub(transport.epoch)), 1)
}

// PingIdlePeers queues one node-pair ping, carrying bootIncarnation, to every
// running peer that has written no frame, and been sent no ping, for at least
// idle by now. Idleness is read from the peer's written-frame counter between
// calls, so it is exact to one call (one pulse) and the send path does no
// extra work. It returns how many pings were queued. A peer whose queue is
// full is skipped: it is already carrying traffic. Only one goroutine calls it. A ping proves to the receiver only that
// this process and its transport are alive, never that a group makes
// progress.
func (transport *OrdinaryTransport) PingIdlePeers(now time.Time, bootIncarnation uint64, idle time.Duration) int {
	if transport == nil || transport.state.Load() != transportRunning ||
		context.Cause(transport.ctx) != nil || bootIncarnation == 0 || idle <= 0 {
		return 0
	}
	snap := transport.dirSnap.Load()
	if snap == nil {
		return 0
	}
	peers := snap.peers
	at := transport.sinceEpoch(now)
	sent := 0
	for _, peer := range peers {
		if peer == nil {
			continue
		}
		if frames := peer.sentFrames.Load(); frames != peer.pingFrames {
			peer.pingFrames, peer.pingActive = frames, at
		}
		if peer.pingActive != 0 && at-peer.pingActive < int64(idle) {
			continue
		}
		if transport.sendPing(peer.node, bootIncarnation) == nil {
			peer.pingActive = at
			sent++
		}
	}
	return sent
}

func (transport *OrdinaryTransport) sendPing(node NodeID, bootIncarnation uint64) error {
	plan := outboundFramePlan{
		kind: frameKindPing, destination: node,
		payloadSize: PingPayloadBytes, frameSize: FrameHeaderBytes + PingPayloadBytes,
	}
	if transport.lookupPeer(node) == nil {
		// Never re-add a peer that was removed while this ping was pending.
		return ErrBackpressure
	}
	ownedSize, _, _ := framedFrameCapacity(plan.frameSize, transport.frames.retain)
	peer, err := transport.reserveOutbound(plan, ownedSize)
	if err != nil {
		return err
	}
	storage, err := transport.frames.getFramedShard(plan.frameSize, int(peer.cacheShard))
	if err != nil {
		transport.unwindReservation(peer, ownedSize)
		return err
	}
	frame, err := AppendPing(storage.bytes[:0], bootIncarnation)
	if err != nil || len(frame) != plan.frameSize ||
		len(storage.record) < StreamRecordHeaderBytes+plan.frameSize {
		transport.unwindReservation(peer, ownedSize)
		transport.frames.put(storage)
		return ErrInvalidTransport
	}
	storage.bytes = frame
	binary.BigEndian.PutUint32(storage.record[:StreamRecordHeaderBytes], uint32(plan.frameSize))
	if err := transport.publishReservation(peer, storage, plan.frameSize, ownedSize); err != nil {
		transport.frames.put(storage)
		return err
	}
	peer.notify()
	return nil
}

func (transport *OrdinaryTransport) unwindReservation(peer *ordinaryPeer, ownedSize int) {
	frameBytes := int64(ownedSize)
	peer.mu.Lock()
	if peer.reservedFrames <= 0 || peer.reservedBytes < frameBytes {
		peer.mu.Unlock()
		transport.cancel(ErrInvalidTransport)
		return
	}
	peer.reservedFrames--
	peer.reservedBytes -= frameBytes
	peer.reservedCount.Store(int32(peer.reservedFrames))
	peer.reservedBytesStats.Store(peer.reservedBytes)
	if peer.reservedFrames == 0 {
		peer.resCond.Broadcast()
	}
	if transport.enforceGlobalBytes.Load() {
		transport.releaseGlobal(1, frameBytes)
	}
	peer.mu.Unlock()
}

func (transport *OrdinaryTransport) waitForActiveSends() {
	transport.mu.Lock()
	peers := append([]*ordinaryPeer(nil), transport.peers...)
	transport.mu.Unlock()
	for _, peer := range peers {
		peer.mu.Lock()
		for peer.reservedFrames != 0 {
			peer.resCond.Wait()
		}
		peer.mu.Unlock()
	}
}

func (peer *ordinaryPeer) notify() {
	select {
	case peer.wake <- struct{}{}:
	default:
	}
}

type peerConnectionReader struct {
	mu      sync.Mutex
	writing bool
	closed  bool
	err     error
	done    chan struct{}
}

func (transport *OrdinaryTransport) runPeer(peer *ordinaryPeer) {
	var connection PeerConnection
	var stopConnection func() bool
	var connectionReader *peerConnectionReader
	failures := uint32(0)
	closeConnection := func() {
		if stopConnection != nil {
			stopConnection()
			stopConnection = nil
		}
		if connection != nil {
			_ = connection.Close()
			// Close interrupts the reader. Join it before replacing the stream,
			// keeping at most one reader and one writer per peer.
			<-connectionReader.done
			transport.clearConnection(peer)
			connection, connectionReader = nil, nil
		}
	}
	handleReadClose := func() {
		<-connectionReader.done
		readErr := connectionReader.err
		readFailed := context.Cause(peer.ctx) == nil
		if readFailed {
			transport.recordPeerFailure(peer, peerFailurePhaseRead, nil, readErr)
		}
		closeConnection()
		if readFailed {
			transport.notifyPeerDisconnect(peer)
		}
		failures = saturatingIncrement(failures)
	}
	defer closeConnection()

	for {
		if context.Cause(peer.ctx) != nil {
			return
		}
		if connectionReader != nil {
			select {
			case <-connectionReader.done:
				handleReadClose()
			default:
			}
		}
		if !transport.peerHasFrames(peer) {
			var connectionDone <-chan struct{}
			if connectionReader != nil {
				connectionDone = connectionReader.done
			}
			select {
			case <-peer.ctx.Done():
				return
			case <-connectionDone:
				continue
			case <-peer.wake:
			}
		}
		if context.Cause(peer.ctx) != nil {
			return
		}
		if connection == nil {
			if failures != 0 {
				delay := transport.reconnectDelay(failures)
				if err := transport.wait(peer.ctx, delay, nil); err != nil {
					if context.Cause(peer.ctx) == nil {
						transport.cancel(err)
					}
					return
				}
			}
			peer.dialAttempts.Add(1)
			physical, physicalErr := transport.registry.PhysicalPeer(peer.node)
			if physicalErr != nil || physical.State != PeerEnrolled {
				if physicalErr == nil {
					physicalErr = ErrPeerRetired
				}
				transport.recordPeerFailure(peer, peerFailurePhaseDirectory, nil, physicalErr)
				return
			}
			candidate, err := transport.dialOrdinary(peer.ctx, peer.node, physical.Endpoint)
			identity := PeerIdentity{}
			if candidate != nil {
				identity = candidate.PeerIdentity()
			}
			bindingErr := error(nil)
			if candidate != nil {
				bindingErr = transport.registry.VerifyPeerConnectionBinding(candidate)
			}
			invalidCandidate := err != nil || candidate == nil || !validPeerIdentity(identity) ||
				identity.Node != peer.node ||
				identity.TrustDomain != transport.registry.TrustDomain() ||
				!transport.registry.IsPeerEnrolled(identity.Node) ||
				candidate.TrafficClass() != TrafficOrdinary ||
				bindingErr != nil
			if invalidCandidate {
				failureErr := err
				if failureErr == nil {
					switch {
					case candidate == nil:
						failureErr = ErrInvalidTransport
					case bindingErr != nil:
						failureErr = bindingErr
					default:
						failureErr = ErrPeerUnauthorized
					}
				}
				transport.recordPeerFailure(peer, peerFailurePhaseDial, nil, failureErr)
				if candidate != nil {
					_ = candidate.Close()
				}
				peer.dialFailures.Add(1)
				if context.Cause(peer.ctx) == nil {
					transport.notifyPeerDisconnect(peer)
				}
				failures = saturatingIncrement(failures)
				continue
			}
			if helloErr := transport.writeHello(candidate); helloErr != nil {
				transport.recordPeerFailure(peer, peerFailurePhaseWrite, nil, helloErr)
				_ = candidate.Close()
				peer.writeFailures.Add(1)
				if context.Cause(peer.ctx) == nil {
					transport.notifyPeerDisconnect(peer)
				}
				failures = saturatingIncrement(failures)
				continue
			}
			connection = candidate
			transport.setConnection(peer, connection)
			peer.connections.Add(1)
			active := connection
			stopConnection = context.AfterFunc(
				peer.ctx, func() { _ = active.Close() },
			)
			reader := &peerConnectionReader{done: make(chan struct{})}
			connectionReader = reader
			go func() {
				defer close(reader.done)
				// Ordinary streams are unidirectional. Read the unused return
				// lane to observe TLS close_notify/EOF even when buffered TCP
				// writes still succeed. Any return data is also invalid here.
				var unexpected [1]byte
				for {
					n, err := active.Read(unexpected[:])
					if n != 0 || err != nil {
						if err == nil {
							err = io.ErrUnexpectedEOF
						}
						reader.mu.Lock()
						reader.err = err
						reader.closed = true
						interruptWrite := reader.writing
						reader.mu.Unlock()
						// Only close from the reader goroutine while a write is
						// actively in flight to interrupt it; when idle, runPeer
						// records the read failure before closing the stream so
						// close/disconnect observers always see Stats().LastFailure.
						if interruptWrite {
							_ = active.Close()
						}
						return
					}
				}
			}()
		}

		if transport.shouldDelayCoalesce(peer) && transport.coalesce.MaxDelay != 0 {
			if err := transport.wait(
				peer.ctx, transport.coalesce.MaxDelay, peer.wake,
			); err != nil {
				if context.Cause(peer.ctx) == nil {
					transport.cancel(err)
				}
				return
			}
		}
		batch, frames := transport.buildPeerBatch(peer)
		if frames == 0 {
			continue
		}
		// The directory may rotate a node's service key while this pooled
		// stream is alive. Recheck immediately before writing each batch; the
		// receiver performs the same per-frame check on the other side.
		physical, physicalErr := transport.registry.PhysicalPeer(peer.node)
		if physicalErr != nil || physical.State != PeerEnrolled ||
			transport.registry.VerifyPeerConnectionBinding(connection) != nil ||
			physical.ServiceKeyDigest != ([sha256.Size]byte{}) &&
				connection.PeerKeyDigest() != physical.ServiceKeyDigest {
			failureErr := physicalErr
			if failureErr == nil {
				failureErr = ErrPeerUnauthorized
			}
			transport.recordPeerFailure(peer, peerFailurePhaseWrite, batch, failureErr)
			transport.releasePeerBatch(peer)
			closeConnection()
			failures = saturatingIncrement(failures)
			continue
		}
		deadline := transport.writeDeadline()
		if deadline.IsZero() {
			transport.releasePeerBatch(peer)
			transport.cancel(ErrInvalidTransport)
			return
		}
		connectionReader.mu.Lock()
		readClosed := connectionReader.closed
		if !readClosed {
			connectionReader.writing = true
		}
		connectionReader.mu.Unlock()
		if readClosed {
			transport.releasePeerBatch(peer)
			handleReadClose()
			continue
		}
		writeErr := connection.SetWriteDeadline(deadline)
		if writeErr == nil {
			writeErr = writeFull(connection, batch)
		}
		connectionReader.mu.Lock()
		connectionReader.writing = false
		connectionReader.mu.Unlock()
		if writeErr != nil {
			transport.recordPeerFailure(peer, peerFailurePhaseWrite, batch, writeErr)
		}
		transport.releasePeerBatch(peer)
		if writeErr != nil {
			peer.writeFailures.Add(1)
			closeConnection()
			if context.Cause(peer.ctx) == nil {
				transport.notifyPeerDisconnect(peer)
			}
			failures = saturatingIncrement(failures)
			continue
		}
		transport.commitPeerBatch(peer, frames)
		failures = 0
	}
}

// writeHello opens a new stream with one ping frame carrying this process's
// boot incarnation. The receiver requires it as the stream's first frame.
func (transport *OrdinaryTransport) writeHello(connection PeerConnection) error {
	var record [StreamRecordHeaderBytes + FrameHeaderBytes + PingPayloadBytes]byte
	binary.BigEndian.PutUint32(record[:StreamRecordHeaderBytes], FrameHeaderBytes+PingPayloadBytes)
	frame, err := AppendPing(record[StreamRecordHeaderBytes:StreamRecordHeaderBytes], transport.boot)
	if err != nil || len(frame) != FrameHeaderBytes+PingPayloadBytes {
		return ErrInvalidTransport
	}
	deadline := transport.writeDeadline()
	if deadline.IsZero() {
		return ErrInvalidTransport
	}
	if err := connection.SetWriteDeadline(deadline); err != nil {
		return err
	}
	return writeFull(connection, record[:])
}

func (transport *OrdinaryTransport) notifyPeerDisconnect(peer *ordinaryPeer) {
	if transport == nil || peer == nil || transport.onPeerDisconnect == nil {
		return
	}
	transport.onPeerDisconnect(peer.node)
}

func saturatingIncrement(value uint32) uint32 {
	if value == math.MaxUint32 {
		return value
	}
	return value + 1
}

func (transport *OrdinaryTransport) dialOrdinary(
	ctx context.Context,
	node NodeID,
	endpoint string,
) (PeerConnection, error) {
	if endpoint != "" {
		if endpointDialer, ok := transport.dialer.(OrdinaryEndpointDialer); ok {
			return endpointDialer.DialOrdinaryEndpoint(ctx, node, endpoint)
		}
	}
	return transport.dialer.DialOrdinary(ctx, node)
}

func (transport *OrdinaryTransport) reconnectDelay(failures uint32) time.Duration {
	delay := transport.backoff(failures)
	if delay < 0 {
		return 0
	}
	if delay > transport.maxBackoff {
		return transport.maxBackoff
	}
	return delay
}

func (transport *OrdinaryTransport) peerHasFrames(peer *ordinaryPeer) bool {
	return peer.queuedCount.Load() != 0
}

func (transport *OrdinaryTransport) shouldDelayCoalesce(peer *ordinaryPeer) bool {
	return peer.queuedCount.Load() == 1 && transport.coalesce.MaxFrames > 1
}

func (transport *OrdinaryTransport) buildPeerBatch(peer *ordinaryPeer) ([]byte, int) {
	peer.mu.Lock()
	frames := 0
	wireBytes := 0
	ownedBytes := int64(0)
	for frames < peer.count && frames < transport.coalesce.MaxFrames {
		index := (peer.head + frames) % len(peer.queue)
		buffer := peer.queue[index].buffer
		frame := buffer.bytes
		if wireBytes+StreamRecordHeaderBytes+len(frame) > transport.coalesce.MaxBytes {
			break
		}
		peer.batchFrames[frames] = peer.queue[index].buffer
		wireBytes += StreamRecordHeaderBytes + len(frame)
		ownedBytes += int64(buffer.ownedCapacity())
		frames++
	}
	peer.inFlightFrames = frames
	peer.inFlightBytes = ownedBytes
	peer.mu.Unlock()
	if frames == 1 {
		frame := peer.batchFrames[0]
		if frame != nil && frame.framed &&
			len(frame.record) == StreamRecordHeaderBytes+len(frame.bytes) {
			peer.batchFrames[0] = nil
			peer.directFrame = frame
			return frame.record, 1
		}
	}

	if cap(peer.writeBuffer) < wireBytes {
		peer.writeBuffer = make([]byte, wireBytes)
	} else {
		peer.writeBuffer = peer.writeBuffer[:wireBytes]
	}
	off := 0
	for index := range frames {
		frame := peer.batchFrames[index].bytes
		peer.batchFrames[index] = nil
		if len(frame) < FrameHeaderBytes || len(frame) > MaxFrameBytes {
			clear(peer.batchFrames[index+1 : frames])
			transport.releasePeerBatch(peer)
			transport.cancel(ErrFrameTooLarge)
			return nil, 0
		}
		binary.BigEndian.PutUint32(peer.writeBuffer[off:off+StreamRecordHeaderBytes], uint32(len(frame)))
		off += StreamRecordHeaderBytes
		off += copy(peer.writeBuffer[off:], frame)
	}
	return peer.writeBuffer[:off], frames
}

func (transport *OrdinaryTransport) releasePeerBatch(peer *ordinaryPeer) {
	if peer.directFrame != nil {
		peer.directFrame = nil
	} else {
		if cap(peer.writeBuffer) > transport.coalesce.RetainedBytes {
			peer.writeBuffer = nil
		} else {
			peer.writeBuffer = peer.writeBuffer[:0]
		}
	}
	peer.mu.Lock()
	peer.inFlightFrames = 0
	peer.inFlightBytes = 0
	peer.mu.Unlock()
}

func (transport *OrdinaryTransport) commitPeerBatch(peer *ordinaryPeer, frames int) {
	peer.mu.Lock()
	if frames > peer.count || frames > len(peer.releaseFrames) {
		peer.mu.Unlock()
		transport.cancel(ErrInvalidTransport)
		return
	}
	var sentBytes uint64
	var freedBytes int64
	for index := range frames {
		frame := peer.queue[peer.head].buffer
		peer.queue[peer.head] = outboundFrame{}
		peer.head = (peer.head + 1) % len(peer.queue)
		peer.count--
		frameBytes := int64(frame.ownedCapacity())
		peer.bytes -= frameBytes
		freedBytes += frameBytes
		sentBytes += uint64(len(frame.bytes))
		peer.releaseFrames[index] = frame
	}
	peer.queuedCount.Store(int32(peer.count))
	peer.queuedBytes.Store(peer.bytes)
	remaining := peer.count != 0
	if transport.enforceGlobalBytes.Load() {
		transport.releaseGlobal(int64(frames), freedBytes)
	}
	peer.mu.Unlock()
	if transport.beforeFrameReturn != nil {
		transport.beforeFrameReturn()
	}
	for index := range frames {
		transport.frames.put(peer.releaseFrames[index])
		peer.releaseFrames[index] = nil
	}
	peer.sentFrames.Add(uint64(frames))
	peer.sentBytes.Add(sentBytes)
	if remaining {
		peer.notify()
	}
}

func (transport *OrdinaryTransport) setConnection(
	peer *ordinaryPeer,
	connection PeerConnection,
) {
	peer.mu.Lock()
	peer.connection = connection
	peer.mu.Unlock()
}

func (transport *OrdinaryTransport) clearConnection(peer *ordinaryPeer) {
	peer.mu.Lock()
	peer.connection = nil
	peer.mu.Unlock()
}

func (transport *OrdinaryTransport) drainQueues() {
	var connections []PeerConnection
	var buffers []*pooledFrameBuffer
	var drainedFrames int64
	var drainedBytes int64
	transport.mu.Lock()
	queuedFrames, _ := transport.GlobalQueueStats()
	buffers = make([]*pooledFrameBuffer, 0, max(0, queuedFrames))
	for _, peer := range transport.peers {
		peer.mu.Lock()
		if peer.connection != nil {
			connections = append(connections, peer.connection)
			peer.connection = nil
		}
		for peer.count != 0 {
			frame := peer.queue[peer.head].buffer
			peer.queue[peer.head] = outboundFrame{}
			peer.head = (peer.head + 1) % len(peer.queue)
			peer.count--
			frameBytes := int64(frame.ownedCapacity())
			peer.bytes -= frameBytes
			drainedFrames++
			drainedBytes += frameBytes
			buffers = append(buffers, frame)
		}
		peer.queuedCount.Store(0)
		peer.queuedBytes.Store(0)
		clear(peer.writeBuffer)
		peer.writeBuffer = nil
		peer.directFrame = nil
		peer.mu.Unlock()
	}
	if drainedFrames != 0 && transport.enforceGlobalBytes.Load() {
		transport.releaseGlobal(drainedFrames, drainedBytes)
	}
	transport.mu.Unlock()
	for _, connection := range connections {
		_ = connection.Close()
	}
	for _, buffer := range buffers {
		transport.frames.put(buffer)
	}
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
		packed := transport.globalQueue.Load()
		return int(packed >> globalQueueFrameShift), int64(packed & globalQueueBytesMask)
	}
	if snap := transport.dirSnap.Load(); snap != nil {
		for _, peer := range snap.peers {
			frames += int(peer.queuedCount.Load()) + int(peer.reservedCount.Load())
			bytes += peer.queuedBytes.Load() + peer.reservedBytesStats.Load()
		}
	}
	return frames, bytes
}
