package shardservice

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/cpu"

	"github.com/thesyncim/vibedb/internal/bufpoison"
	"github.com/thesyncim/vibedb/internal/netpoll"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/routegate"
)

// ReplicatedMuxOptions configures a multiplexed persistent replicated RPC
// connection.
type ReplicatedMuxOptions struct {
	// MaxInFlight bounds concurrent in-flight RPCs on this connection.
	// Zero selects DefaultReplicatedMuxMaxInFlight (256).
	MaxInFlight int
	// DisableRouteHandle disables session-bound RouteHandle compression.
	DisableRouteHandle bool
	// MaxRouteHandles bounds the per-connection RouteHandle table size.
	// Zero selects DefaultReplicatedMuxMaxRouteHandles (256).
	MaxRouteHandles int
	// ReadBufferBytes sets the bufio.Reader size for the dedicated reader.
	// Zero selects replicatedServerReadBufferBytes (32 KiB).
	ReadBufferBytes int
	// WriteTimeout bounds each coalesced write flush on the underlying
	// connection when no shorter caller context deadline applies.
	// Zero selects DefaultReplicatedMuxWriteTimeout (30s).
	WriteTimeout time.Duration
	// MaxPendingWriteBytes caps the bytes queued in the coalesced writer's
	// pending buffer while a flush is already in flight. Zero selects
	// DefaultReplicatedMuxMaxPendingWriteBytes.
	MaxPendingWriteBytes int
}

// ReplicatedMuxStats is a detached snapshot of multiplexed connection counters.
type ReplicatedMuxStats struct {
	Requests           uint64
	CompactRequests    uint64
	CompactResponses   uint64
	RouteRegistrations uint64
	RouteEvictions     uint64
	RouteRetries       uint64
	InFlight           int64
	ActiveRoutes       int
	Closed             bool
}

type clientRouteEntry struct {
	handle uint32
	active bool
}

type clientRouteTable struct {
	activeSnap atomic.Pointer[map[replicatedRouteKey]uint32]
	mu         sync.Mutex
	capacity   int
	nextHandle uint32
	byKey      map[replicatedRouteKey]clientRouteEntry
	order      []replicatedRouteKey
}

func newClientRouteTable(capacity int) *clientRouteTable {
	if capacity <= 0 {
		capacity = DefaultReplicatedMuxMaxRouteHandles
	}
	if capacity > MaxReplicatedMuxRouteHandles {
		capacity = MaxReplicatedMuxRouteHandles
	}
	t := &clientRouteTable{
		capacity:   capacity,
		nextHandle: 1,
		byKey:      make(map[replicatedRouteKey]clientRouteEntry, min(capacity, 64)),
		order:      make([]replicatedRouteKey, 0, min(capacity, 64)),
	}
	empty := make(map[replicatedRouteKey]uint32)
	t.activeSnap.Store(&empty)
	return t
}

func (t *clientRouteTable) publishActiveLocked() {
	cp := make(map[replicatedRouteKey]uint32, len(t.byKey))
	for k, v := range t.byKey {
		if v.active {
			cp[k] = v.handle
		}
	}
	t.activeSnap.Store(&cp)
}

func (t *clientRouteTable) lookupActive(key replicatedRouteKey) uint32 {
	m := t.activeSnap.Load()
	if m == nil {
		return 0
	}
	return (*m)[key]
}

// resolve returns either an active compact handle (useHandle != 0) or a newly
// allocated registration handle (regHandle != 0) or (0, 0) if registration for
// key is already in flight.
func (t *clientRouteTable) resolve(key replicatedRouteKey) (useHandle uint32, regHandle uint32) {
	if h := t.lookupActive(key); h != 0 {
		return h, 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if entry, ok := t.byKey[key]; ok {
		if entry.active {
			return entry.handle, 0
		}
		// Registration already in flight on another stream.
		return 0, 0
	}
	evicted := false
	for len(t.byKey) >= t.capacity && len(t.order) > 0 {
		oldest := t.order[0]
		copy(t.order, t.order[1:])
		t.order = t.order[:len(t.order)-1]
		delete(t.byKey, oldest)
		evicted = true
	}
	h := t.nextHandle
	t.nextHandle++
	if t.nextHandle == 0 {
		t.nextHandle = 1
	}
	t.byKey[key] = clientRouteEntry{handle: h, active: false}
	t.order = append(t.order, key)
	if evicted {
		t.publishActiveLocked()
	}
	return 0, h
}

func (t *clientRouteTable) activate(key replicatedRouteKey, handle uint32) {
	if handle == 0 {
		return
	}
	t.mu.Lock()
	if entry, ok := t.byKey[key]; ok && entry.handle == handle && !entry.active {
		entry.active = true
		t.byKey[key] = entry
		t.publishActiveLocked()
	}
	t.mu.Unlock()
}

func (t *clientRouteTable) evict(key replicatedRouteKey, handle uint32) {
	if handle == 0 {
		return
	}
	t.mu.Lock()
	if entry, ok := t.byKey[key]; ok && entry.handle == handle {
		wasActive := entry.active
		delete(t.byKey, key)
		for i, k := range t.order {
			if k == key {
				copy(t.order[i:], t.order[i+1:])
				t.order = t.order[:len(t.order)-1]
				break
			}
		}
		if wasActive {
			t.publishActiveLocked()
		}
	}
	t.mu.Unlock()
}

func (t *clientRouteTable) clearAll() {
	t.mu.Lock()
	clear(t.byKey)
	t.order = t.order[:0]
	t.publishActiveLocked()
	t.mu.Unlock()
}

func (t *clientRouteTable) activeCount() int {
	m := t.activeSnap.Load()
	if m == nil {
		return 0
	}
	return len(*m)
}

const (
	muxFreeEmpty  uint32 = ^uint32(0)
	muxFreeShards        = 16
	muxFreeMask          = muxFreeShards - 1
)

type muxFreeShard struct {
	head atomic.Uint64 // (tag << 32) | uint64(slotIdx)
	idx  uint32
	_    cpu.CacheLinePad
}

type muxStreamSlot struct {
	mu            sync.Mutex
	inUse         bool
	wantsBuf      bool
	gen           uint32
	streamID      uint32
	maxResp       int
	maxValueBytes int
	hasFence      bool
	fence         ReplicatedFence
	hasResp       bool
	respVal       ReplicatedResponse
	payloadBuf    []byte
	txBuf         muxSliceWriter
	muxStatus     uint8
	muxFlags      uint8
	done          chan struct{}
	nextFree      atomic.Uint32
	_             cpu.CacheLinePad
}

// ReplicatedMuxConn multiplexes concurrent replicated RPCs over a single
// persistent net.Conn using StreamID framing and optional session-bound
// RouteHandle header compression.
type ReplicatedMuxConn struct {
	// 64-bit atomics first for 32-bit (GOARCH=386) alignment safety.
	requests           atomic.Uint64
	compactRequests    atomic.Uint64
	compactResponses   atomic.Uint64
	routeRegistrations atomic.Uint64
	routeEvictions     atomic.Uint64
	routeRetries       atomic.Uint64
	inFlight           atomic.Int64
	// Cache-line-padded sharded tagged-index lock-free freelist.
	freeShards  [muxFreeShards]muxFreeShard
	freeNext    atomic.Uint32
	freePool    sync.Pool
	_           cpu.CacheLinePad
	freeWaiters atomic.Int32
	_           cpu.CacheLinePad

	conn               net.Conn
	reader             *bufio.Reader
	maxInFlight        int
	slotBits           uint32
	slotMask           uint32
	genMask            uint32
	slots              []muxStreamSlot
	slotWake           chan struct{}
	disableRouteHandle bool
	routes             *clientRouteTable

	writer muxCoalescedWriter

	readHeader  [5]byte
	readPrefix  [5]byte
	readDecoded ReplicatedResponse

	closed     atomic.Bool
	closeOnce  sync.Once
	closeErr   error
	closedCh   chan struct{}
	readerDone chan struct{}
}

// NewReplicatedMuxConn wraps conn in a multiplexed RPC session and starts its
// dedicated response demuxer goroutine. Close must be called when done.
func NewReplicatedMuxConn(conn net.Conn, opts ReplicatedMuxOptions) (*ReplicatedMuxConn, error) {
	if conn == nil {
		return nil, ErrReplicatedWire
	}
	conn = netpoll.WrapAdaptivePollConn(conn)
	maxInFlight := opts.MaxInFlight
	if maxInFlight <= 0 {
		maxInFlight = DefaultReplicatedMuxMaxInFlight
	}
	if maxInFlight > MaxReplicatedMuxInFlight {
		maxInFlight = MaxReplicatedMuxInFlight
	}
	slotCount := uint32(1)
	slotBits := uint32(0)
	for int(slotCount) < maxInFlight {
		slotCount <<= 1
		slotBits++
	}
	readBufBytes := opts.ReadBufferBytes
	if readBufBytes <= 0 {
		readBufBytes = replicatedServerReadBufferBytes
	}
	writeTimeout := opts.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = DefaultReplicatedMuxWriteTimeout
	}
	if writeTimeout > AbsoluteMaxReplicatedRequestTimeout {
		writeTimeout = AbsoluteMaxReplicatedRequestTimeout
	}
	maxPendingWriteBytes := opts.MaxPendingWriteBytes
	if maxPendingWriteBytes <= 0 {
		maxPendingWriteBytes = DefaultReplicatedMuxMaxPendingWriteBytes
	}
	if int64(maxPendingWriteBytes) > AbsoluteMaxReplicatedInFlightFrameBytes {
		maxPendingWriteBytes = int(AbsoluteMaxReplicatedInFlightFrameBytes)
	}
	slots := make([]muxStreamSlot, slotCount)
	for i := range slots {
		slots[i].gen = 1
		slots[i].done = make(chan struct{}, 1)
		slots[i].nextFree.Store(muxFreeEmpty)
	}
	c := &ReplicatedMuxConn{
		conn:               conn,
		reader:             bufio.NewReaderSize(conn, readBufBytes),
		maxInFlight:        maxInFlight,
		slotBits:           slotBits,
		slotMask:           slotCount - 1,
		genMask:            ^uint32(0) >> slotBits,
		slots:              slots,
		slotWake:           make(chan struct{}, 1),
		disableRouteHandle: opts.DisableRouteHandle,
		closedCh:           make(chan struct{}),
		readerDone:         make(chan struct{}),
	}
	for s := range c.freeShards {
		c.freeShards[s].idx = uint32(s)
		c.freeShards[s].head.Store(uint64(muxFreeEmpty))
	}
	for i := maxInFlight - 1; i >= 0; i-- {
		c.pushFreeShard(&c.freeShards[i&muxFreeMask], uint32(i))
	}
	c.writer.init(conn, writeTimeout, maxPendingWriteBytes, time.Time{}, c.fail)
	if !opts.DisableRouteHandle {
		c.routes = newClientRouteTable(opts.MaxRouteHandles)
	}
	go c.readLoop()
	return c, nil
}

// Closed reports whether the underlying connection has been closed or failed.
func (c *ReplicatedMuxConn) Closed() bool {
	if c == nil {
		return true
	}
	return c.closed.Load()
}

// InvalidateRouteHandles clears all locally cached session-bound RouteHandles.
func (c *ReplicatedMuxConn) InvalidateRouteHandles() {
	if c == nil || c.routes == nil {
		return
	}
	c.routes.clearAll()
}

// Close shuts down the multiplexed connection, fails any pending streams, and
// waits for the dedicated reader goroutine to exit.
func (c *ReplicatedMuxConn) Close() error {
	if c == nil {
		return nil
	}
	c.fail(net.ErrClosed)
	c.writer.stopTimers()
	c.writer.waitBackground()
	<-c.readerDone
	return nil
}

// Stats returns a detached snapshot of multiplexed connection metrics.
func (c *ReplicatedMuxConn) Stats() ReplicatedMuxStats {
	if c == nil {
		return ReplicatedMuxStats{Closed: true}
	}
	activeRoutes := 0
	if c.routes != nil {
		activeRoutes = c.routes.activeCount()
	}
	return ReplicatedMuxStats{
		Requests:           c.requests.Load(),
		CompactRequests:    c.compactRequests.Load(),
		CompactResponses:   c.compactResponses.Load(),
		RouteRegistrations: c.routeRegistrations.Load(),
		RouteEvictions:     c.routeEvictions.Load(),
		RouteRetries:       c.routeRetries.Load(),
		InFlight:           c.inFlight.Load(),
		ActiveRoutes:       activeRoutes,
		Closed:             c.closed.Load(),
	}
}

func (c *ReplicatedMuxConn) fail(err error) {
	if err == nil {
		err = io.EOF
	}
	c.closeOnce.Do(func() {
		c.closeErr = err
		c.closed.Store(true)
		_ = c.conn.Close()
		c.writer.markFailed(err)
		close(c.closedCh)
	})
}

func (c *ReplicatedMuxConn) closedErr() error {
	if c.closeErr != nil {
		return c.closeErr
	}
	return net.ErrClosed
}

// RoundTrip sends request over the multiplexed connection and waits for its
// matched StreamID response. Multiple goroutines may call RoundTrip
// concurrently with zero head-of-line blocking.
func (c *ReplicatedMuxConn) RoundTrip(
	ctx context.Context,
	request *ReplicatedRequest,
) (*ReplicatedResponse, error) {
	dst := new(ReplicatedResponse)
	if err := c.RoundTripInto(ctx, request, dst, nil); err != nil {
		return nil, err
	}
	return dst, nil
}

// RoundTripInto sends request over the multiplexed connection and populates dst
// in place. When payloadBuf is non-nil, response payload slices (Completion and
// Value) are copied into (*payloadBuf)[:0] with zero heap allocations once
// warmed; the caller owns *payloadBuf and must not alias it across concurrent
// calls. When payloadBuf is nil, non-empty payload slices are detached onto the
// heap.
func (c *ReplicatedMuxConn) RoundTripInto(
	ctx context.Context,
	request *ReplicatedRequest,
	dst *ReplicatedResponse,
	payloadBuf *[]byte,
) error {
	if c == nil || ctx == nil || request == nil || dst == nil {
		return ErrReplicatedWire
	}
	if !validReplicatedRequest(request) {
		return ErrReplicatedWire
	}
	maxResp, err := maximumReplicatedResponseBodyValidated(request)
	if err != nil {
		return err
	}

	canRoute := !c.disableRouteHandle && c.routes != nil && canUseReplicatedRouteHandle(request)
	var routeKey replicatedRouteKey
	if canRoute {
		routeKey = routeKeyFromRequest(request)
	}

	for attempt := 0; attempt < 2; attempt++ {
		var useHandle, regHandle uint32
		if canRoute {
			if attempt == 0 {
				useHandle, regHandle = c.routes.resolve(routeKey)
			} else {
				// Retry after unknown/evicted handle: re-register with a fresh full frame.
				_, regHandle = c.routes.resolve(routeKey)
			}
		}

		hasResp, status, flags, err := c.roundTripOnceInto(ctx, request, maxResp, useHandle, regHandle, dst, payloadBuf)
		if err != nil {
			if regHandle != 0 && c.routes != nil {
				c.routes.evict(routeKey, regHandle)
			}
			return err
		}

		if status == muxStatusUnknownRouteHandle {
			if useHandle != 0 && c.routes != nil {
				c.routes.evict(routeKey, useHandle)
				c.routeEvictions.Add(1)
			}
			if attempt == 0 && useHandle != 0 {
				c.routeRetries.Add(1)
				continue
			}
			return ErrReplicatedUnknownRouteHandle
		}

		if c.routes != nil && canRoute {
			if regHandle != 0 {
				if flags&muxFlagRouteRegistered != 0 {
					c.routes.activate(routeKey, regHandle)
					c.routeRegistrations.Add(1)
				} else {
					c.routes.evict(routeKey, regHandle)
				}
			}
			if useHandle != 0 && (flags&muxFlagRouteEvicted != 0 ||
				(hasResp && dst.HasState && dst.State.Fence != request.Fence)) {
				c.routes.evict(routeKey, useHandle)
				c.routeEvictions.Add(1)
			}
		}
		return nil
	}
	return ErrReplicatedUnknownRouteHandle
}

// RoundTripCompactHandle sends a single compact request referencing an explicit
// routeHandle without automatic retry. If the server does not recognize the
// handle, it fails closed and returns ErrReplicatedUnknownRouteHandle.
func (c *ReplicatedMuxConn) RoundTripCompactHandle(
	ctx context.Context,
	routeHandle uint32,
	request *ReplicatedRequest,
) (*ReplicatedResponse, error) {
	if c == nil || ctx == nil || request == nil || routeHandle == 0 {
		return nil, ErrReplicatedWire
	}
	if !validReplicatedRequest(request) || !canUseReplicatedRouteHandle(request) {
		return nil, ErrReplicatedWire
	}
	maxResp, err := maximumReplicatedResponseBodyValidated(request)
	if err != nil {
		return nil, err
	}
	dst := new(ReplicatedResponse)
	_, status, _, err := c.roundTripOnceInto(ctx, request, maxResp, routeHandle, 0, dst, nil)
	if err != nil {
		return nil, err
	}
	if status == muxStatusUnknownRouteHandle {
		return nil, ErrReplicatedUnknownRouteHandle
	}
	return dst, nil
}

func (c *ReplicatedMuxConn) roundTripOnceInto(
	ctx context.Context,
	request *ReplicatedRequest,
	maxResp int,
	useHandle uint32,
	regHandle uint32,
	dst *ReplicatedResponse,
	payloadBuf *[]byte,
) (bool, uint8, uint8, error) {
	if c.closed.Load() {
		return false, 0, 0, c.closedErr()
	}

	// Acquire a preallocated stream slot with backpressure + ctx cancellation.
	slotIdx, slotErr := c.acquireSlotIdx(ctx)
	if slotErr != nil {
		return false, 0, 0, slotErr
	}

	slot := &c.slots[slotIdx]
	slot.mu.Lock()
	// Drain any stale notification (defensive; slot.inUse was false before release).
	select {
	case <-slot.done:
	default:
	}
	gen := slot.gen
	slot.gen = (slot.gen + 1) & c.genMask
	if slot.gen == 0 {
		slot.gen = 1
	}
	streamID := (gen << c.slotBits) | slotIdx
	slot.inUse = true
	slot.wantsBuf = payloadBuf != nil
	slot.streamID = streamID
	slot.maxResp = maxResp
	slot.maxValueBytes = maxCompactResponseValueBytes(request)
	slot.hasFence = useHandle != 0 || regHandle != 0
	if slot.hasFence {
		slot.fence = request.Fence
	} else {
		slot.fence = ReplicatedFence{}
	}
	slot.hasResp = false
	slot.respVal = ReplicatedResponse{}
	slot.muxStatus = 0
	slot.muxFlags = 0
	slot.mu.Unlock()

	c.inFlight.Add(1)
	c.requests.Add(1)

	// Encode into slot-owned txBuf completely outside c.writer.mu so
	// concurrent callers encode in parallel without serializing on writer.mu.
	slot.txBuf.limit = 0
	slot.txBuf.buf = slot.txBuf.buf[:0]
	var encErr error
	if useHandle != 0 {
		encErr = c.writer.enc.EncodeReplicatedMuxCompactRequest(&slot.txBuf, streamID, useHandle, request)
	} else {
		encErr = c.writer.enc.EncodeReplicatedMuxRequest(&slot.txBuf, streamID, regHandle, request)
	}
	frame := slot.txBuf.buf
	if cap(slot.txBuf.buf) > replicatedReadScratchMaxPoolCap && encErr != nil {
		slot.txBuf.buf = nil
	}

	var (
		writeErr  error
		neverSent bool
	)
	if encErr == nil {
		// Append the pre-encoded frame under writer.mu (~10ns copy) and flush
		// without holding writer.mu across conn.Write.
		c.writer.mu.Lock()
		if c.closed.Load() {
			neverSent = true
			writeErr = c.closedErr()
			c.writer.mu.Unlock()
		} else if c.writer.failed {
			neverSent = true
			writeErr = c.writer.failErr
			c.writer.mu.Unlock()
		} else if ctx.Err() != nil {
			neverSent = true
			writeErr = context.Cause(ctx)
			c.writer.mu.Unlock()
		} else if c.writer.flushing && c.writer.maxPendingBytes > 0 &&
			(len(c.writer.pending.buf) >= c.writer.maxPendingBytes ||
				len(frame) > c.writer.maxPendingBytes-len(c.writer.pending.buf)) {
			neverSent = true
			writeErr = c.writer.failBackpressureLocked()
		} else {
			if useHandle != 0 {
				c.compactRequests.Add(1)
			}
			c.writer.pending.buf = append(c.writer.pending.buf, frame...)
			if dl, ok := ctx.Deadline(); ok {
				if c.writer.pendingDeadline.IsZero() || dl.Before(c.writer.pendingDeadline) {
					c.writer.pendingDeadline = dl
				}
			}
			writeErr = c.writer.flushAfterAppendLocked(ctx)
		}
	}
	if cap(slot.txBuf.buf) > replicatedReadScratchMaxPoolCap {
		slot.txBuf.buf = nil
	}

	if encErr != nil || writeErr != nil {
		slot.mu.Lock()
		slot.inUse = false
		slot.hasResp = false
		slot.respVal = ReplicatedResponse{}
		slot.mu.Unlock()
		c.inFlight.Add(-1)
		c.releaseSlotIdx(slotIdx)
		if encErr != nil {
			return false, 0, 0, encErr
		}
		if neverSent {
			return false, 0, 0, writeErr
		}
		// A failed write may have left partial bytes on the TCP stream.
		c.fail(writeErr)
		if isMuxWriteTimeoutError(writeErr) {
			if cause := muxCallerExpiry(ctx); cause != nil {
				return false, 0, 0, wrapMuxTransportError(request, errors.Join(cause, writeErr))
			}
		}
		return false, 0, 0, wrapMuxTransportError(request, writeErr)
	}

	// Wait for matched response, context cancellation, or connection failure.
	select {
	case <-slot.done:
		slot.mu.Lock()
		hasResp := slot.hasResp
		status := slot.muxStatus
		flags := slot.muxFlags
		if hasResp {
			*dst = slot.respVal
			if payloadBuf != nil {
				// Zero-copy swap: readLoop populated slot.payloadBuf and pointed
				// dst.Completion / dst.Value into it; hand that backing array to
				// the caller and retain the caller's previous buffer (if within
				// the bounded pool cap) for the next RPC on this slot.
				callerPrev := *payloadBuf
				bufpoison.Fill(callerPrev)
				*payloadBuf = slot.payloadBuf
				if cap(callerPrev) <= replicatedReadScratchMaxPoolCap {
					slot.payloadBuf = callerPrev[:0]
				} else {
					slot.payloadBuf = nil
				}
			}
		} else {
			*dst = ReplicatedResponse{}
		}
		slot.hasResp = false
		slot.respVal = ReplicatedResponse{}
		slot.wantsBuf = false
		if cap(slot.payloadBuf) > replicatedReadScratchMaxPoolCap {
			slot.payloadBuf = nil
		}
		slot.inUse = false
		slot.mu.Unlock()
		c.inFlight.Add(-1)
		c.releaseSlotIdx(slotIdx)
		return hasResp, status, flags, nil

	case <-ctx.Done():
		slot.mu.Lock()
		if !slot.inUse {
			// Reader completed concurrently right as ctx cancelled; drain done.
			select {
			case <-slot.done:
			default:
			}
		}
		slot.inUse = false
		slot.hasResp = false
		slot.respVal = ReplicatedResponse{}
		if cap(slot.payloadBuf) > replicatedReadScratchMaxPoolCap {
			slot.payloadBuf = nil
		}
		slot.mu.Unlock()
		c.inFlight.Add(-1)
		c.releaseSlotIdx(slotIdx)
		return false, 0, 0, wrapMuxTransportError(request, context.Cause(ctx))

	case <-c.closedCh:
		slot.mu.Lock()
		if !slot.inUse {
			select {
			case <-slot.done:
			default:
			}
		}
		slot.inUse = false
		slot.hasResp = false
		slot.respVal = ReplicatedResponse{}
		if cap(slot.payloadBuf) > replicatedReadScratchMaxPoolCap {
			slot.payloadBuf = nil
		}
		slot.mu.Unlock()
		c.inFlight.Add(-1)
		c.releaseSlotIdx(slotIdx)
		return false, 0, 0, wrapMuxTransportError(request, c.closedErr())
	}
}

func (c *ReplicatedMuxConn) getFreeShard() *muxFreeShard {
	if s, ok := c.freePool.Get().(*muxFreeShard); ok && s != nil {
		return s
	}
	return &c.freeShards[c.freeNext.Add(1)&muxFreeMask]
}

func (c *ReplicatedMuxConn) popFreeShard(s *muxFreeShard) (uint32, bool) {
	for {
		head := s.head.Load()
		idx := uint32(head)
		if idx == muxFreeEmpty {
			return 0, false
		}
		tag := uint32(head >> 32)
		next := c.slots[idx].nextFree.Load()
		newHead := (uint64(tag+1) << 32) | uint64(next)
		if s.head.CompareAndSwap(head, newHead) {
			return idx, true
		}
	}
}

func (c *ReplicatedMuxConn) pushFreeShard(s *muxFreeShard, idx uint32) {
	for {
		head := s.head.Load()
		tag := uint32(head >> 32)
		c.slots[idx].nextFree.Store(uint32(head))
		newHead := (uint64(tag+1) << 32) | uint64(idx)
		if s.head.CompareAndSwap(head, newHead) {
			return
		}
	}
}

func (c *ReplicatedMuxConn) popFreeSlot() (uint32, bool) {
	s := c.getFreeShard()
	if idx, ok := c.popFreeShard(s); ok {
		c.freePool.Put(s)
		return idx, true
	}
	start := s.idx
	c.freePool.Put(s)
	for off := uint32(1); off < muxFreeShards; off++ {
		if idx, ok := c.popFreeShard(&c.freeShards[(start+off)&muxFreeMask]); ok {
			return idx, true
		}
	}
	return 0, false
}

func (c *ReplicatedMuxConn) hasFreeSlot() bool {
	for i := range c.freeShards {
		if uint32(c.freeShards[i].head.Load()) != muxFreeEmpty {
			return true
		}
	}
	return false
}

func (c *ReplicatedMuxConn) wakeNextWaiter() {
	if c.freeWaiters.Load() > 1 && c.hasFreeSlot() {
		select {
		case c.slotWake <- struct{}{}:
		default:
		}
	}
}

func (c *ReplicatedMuxConn) freeSlotCount() int {
	n := 0
	for i := range c.freeShards {
		for idx := uint32(c.freeShards[i].head.Load()); idx != muxFreeEmpty && n <= len(c.slots); {
			n++
			idx = c.slots[idx].nextFree.Load()
		}
	}
	return n
}

func (c *ReplicatedMuxConn) acquireSlotIdx(ctx context.Context) (uint32, error) {
	if c.closed.Load() {
		return 0, c.closedErr()
	}
	if ctx.Err() != nil {
		return 0, context.Cause(ctx)
	}
	if idx, ok := c.popFreeSlot(); ok {
		return idx, nil
	}
	c.freeWaiters.Add(1)
	defer c.freeWaiters.Add(-1)

	for {
		if idx, ok := c.popFreeSlot(); ok {
			c.wakeNextWaiter()
			return idx, nil
		}
		if c.closed.Load() {
			return 0, c.closedErr()
		}
		if ctx.Err() != nil {
			c.wakeNextWaiter()
			return 0, context.Cause(ctx)
		}
		select {
		case <-c.slotWake:
		case <-ctx.Done():
			c.wakeNextWaiter()
			return 0, context.Cause(ctx)
		case <-c.closedCh:
			return 0, c.closedErr()
		}
	}
}

func (c *ReplicatedMuxConn) releaseSlotIdx(slotIdx uint32) {
	s := c.getFreeShard()
	c.pushFreeShard(s, slotIdx)
	c.freePool.Put(s)
	if c.freeWaiters.Load() > 0 {
		select {
		case c.slotWake <- struct{}{}:
		default:
		}
	}
}

func wrapMuxTransportError(request *ReplicatedRequest, err error) error {
	if err == nil || request == nil {
		return err
	}
	if request.Operation == ReplicatedPropose {
		return &raftservice.UnknownOutcomeError{
			Command: append([]byte(nil), request.Command...), Cause: err,
		}
	}
	if request.Operation == ReplicatedMembership {
		return errors.Join(raftservice.ErrOutcomeUnknown, err)
	}
	return err
}

func maxCompactResponseValueBytes(request *ReplicatedRequest) int {
	switch request.Operation {
	case ReplicatedReadLeader, ReplicatedReadFollower,
		ReplicatedReadBatchLeader, ReplicatedQueryLeader:
		return int(request.MaxValueBytes)
	case ReplicatedRouteGateRead:
		return routegate.StatusBytes
	default:
		return 0
	}
}

func (c *ReplicatedMuxConn) readLoop() {
	defer close(c.readerDone)

	readBuf := make([]byte, 0, replicatedReadScratchInitialCap)

	for {
		if _, err := io.ReadFull(c.reader, c.readHeader[:]); err != nil {
			c.fail(err)
			return
		}
		tag := c.readHeader[0]
		length := int32(binary.BigEndian.Uint32(c.readHeader[1:]))
		if length < 4 {
			c.fail(errBadLength)
			return
		}
		size := int(length) - 4
		if tag != tagReplicatedMuxResponse && tag != tagReplicatedMuxCompactResp {
			c.fail(errBadTag)
			return
		}
		if size < 7 || size > maxFrameBody {
			c.fail(ErrReplicatedWire)
			return
		}
		if _, err := io.ReadFull(c.reader, c.readPrefix[:]); err != nil {
			c.fail(err)
			return
		}
		if c.readPrefix[0] != replicatedWireVersion {
			c.fail(errBadVersion)
			return
		}
		streamID := binary.BigEndian.Uint32(c.readPrefix[1:5])
		if streamID == 0 {
			c.fail(ErrReplicatedWire)
			return
		}

		slot := &c.slots[streamID&c.slotMask]
		slot.mu.Lock()
		active := slot.inUse && slot.streamID == streamID
		maxResp := slot.maxResp
		maxVal := slot.maxValueBytes
		hasFence := slot.hasFence
		fence := slot.fence
		slot.mu.Unlock()

		rem := size - 5
		if !active {
			// Stream was already cancelled/timed out; drain remaining bytes to
			// keep the persistent connection framed for all other streams.
			if _, err := io.CopyN(io.Discard, c.reader, int64(rem)); err != nil {
				c.fail(err)
				return
			}
			continue
		}

		// Bound frame payload before reading into memory.
		maxAllowed := maxResp + muxResponseHeaderBytes
		if tag == tagReplicatedMuxCompactResp {
			if !hasFence {
				c.fail(ErrReplicatedWire)
				return
			}
			maxAllowed = maxVal + 64
		}
		if rem > maxAllowed {
			c.fail(errFrameTooLarge)
			return
		}

		var (
			body   []byte
			peeked bool
		)
		if c.reader.Buffered() >= rem {
			var peekErr error
			body, peekErr = c.reader.Peek(rem)
			if peekErr != nil {
				c.fail(peekErr)
				return
			}
			peeked = true
		} else {
			var fromScratch bool
			body, fromScratch = allocReplicatedReadBody(readBuf, rem, true)
			if _, err := io.ReadFull(c.reader, body); err != nil {
				c.fail(err)
				return
			}
			if !fromScratch && cap(body) <= replicatedReadScratchMaxPoolCap {
				readBuf = body[:0]
			}
		}

		var (
			status  uint8
			flags   uint8
			hasResp bool
			decErr  error
		)
		c.readDecoded = ReplicatedResponse{}
		if tag == tagReplicatedMuxCompactResp {
			c.compactResponses.Add(1)
			status = muxStatusOK
			hasResp = true
			flags, decErr = decodeReplicatedMuxCompactResponsePayloadInto(body, fence, maxVal, &c.readDecoded, false)
		} else {
			status, flags, hasResp, decErr = decodeReplicatedMuxResponsePayloadInto(body, &c.readDecoded, false)
		}
		if decErr != nil {
			c.fail(decErr)
			return
		}

		slot.mu.Lock()
		if slot.inUse && slot.streamID == streamID {
			slot.hasResp = hasResp
			if hasResp {
				slot.respVal = c.readDecoded
				if slot.wantsBuf {
					buf := slot.payloadBuf[:0]
					total := len(c.readDecoded.Completion) + len(c.readDecoded.Value) +
						len(c.readDecoded.MutationRefusal) + len(c.readDecoded.ReturnDocs)
					if cap(buf) < total {
						buf = make([]byte, 0, total)
					}
					if len(c.readDecoded.Completion) != 0 {
						start := len(buf)
						buf = append(buf, c.readDecoded.Completion...)
						slot.respVal.Completion = buf[start:len(buf):len(buf)]
					}
					if len(c.readDecoded.Value) != 0 {
						start := len(buf)
						buf = append(buf, c.readDecoded.Value...)
						slot.respVal.Value = buf[start:len(buf):len(buf)]
					}
					if len(c.readDecoded.MutationRefusal) != 0 {
						start := len(buf)
						buf = append(buf, c.readDecoded.MutationRefusal...)
						slot.respVal.MutationRefusal = buf[start:len(buf):len(buf)]
					}
					if len(c.readDecoded.ReturnDocs) != 0 {
						start := len(buf)
						buf = append(buf, c.readDecoded.ReturnDocs...)
						slot.respVal.ReturnDocs = buf[start:len(buf):len(buf)]
					}
					slot.payloadBuf = buf
				} else {
					if len(c.readDecoded.Completion) != 0 {
						slot.respVal.Completion = detachReplicatedPayload(c.readDecoded.Completion)
					}
					if len(c.readDecoded.Value) != 0 {
						slot.respVal.Value = detachReplicatedPayload(c.readDecoded.Value)
					}
					if len(c.readDecoded.MutationRefusal) != 0 {
						slot.respVal.MutationRefusal = detachReplicatedPayload(c.readDecoded.MutationRefusal)
					}
					if len(c.readDecoded.ReturnDocs) != 0 {
						slot.respVal.ReturnDocs = detachReplicatedPayload(c.readDecoded.ReturnDocs)
					}
				}
			} else {
				slot.respVal = ReplicatedResponse{}
			}
			slot.muxStatus = status
			slot.muxFlags = flags
			slot.inUse = false
			slot.done <- struct{}{}
		}
		slot.mu.Unlock()
		c.readDecoded = ReplicatedResponse{}
		bufpoison.Fill(body[:len(body):len(body)])
		if peeked {
			if _, err := c.reader.Discard(rem); err != nil {
				c.fail(err)
				return
			}
		}
	}
}
