package shardservice

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/cpu"

	"github.com/thesyncim/vibedb/internal/bufpoison"
	"github.com/thesyncim/vibedb/internal/netpoll"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

const (
	slotCtxActiveBit    uint32 = 1 << 0
	slotCtxCancelingBit uint32 = 1 << 1
	slotCtxEpochShift   uint32 = 2

	muxServerWarmWorkers            = 4
	muxServerBurstWorkerIdleTimeout = 5 * time.Second
)

// muxSlotContext is a reusable per-slot deadline context bound to a single
// multiplexed connection's connCtx and lazy connection-wide deadline watchdog.
// On the non-canceled steady path arm/disarm perform zero mutex acquisitions,
// zero time.Timer resets/stops, and zero heap allocations per RPC.
type muxSlotContext struct {
	// 64-bit atomic first for 32-bit alignment safety.
	deadlineMono atomic.Int64 // monotonic ns offset from mc.deadlineEpoch (>0 when active)
	state        atomic.Uint32
	canceled     atomic.Bool

	mc     *muxServerConn
	parent context.Context

	mu   sync.Mutex
	err  error
	done chan struct{}
}

func (c *muxSlotContext) init(mc *muxServerConn, parent context.Context) {
	c.mc = mc
	c.parent = parent
	c.done = make(chan struct{})
}

func (c *muxSlotContext) arm(timeout time.Duration) {
	if c.mc.parentCanceled.Load() || c.parent.Err() != nil {
		c.armCanceledSlow(context.Cause(c.parent), 0)
		return
	}
	if timeout <= 0 {
		c.armCanceledSlow(context.DeadlineExceeded, c.mc.monoNow())
		return
	}
	nowMono := c.mc.monoNow()
	dlMono := nowMono + int64(timeout)
	if connDL := c.mc.connDeadlineMono; connDL > 0 && connDL < dlMono {
		dlMono = connDL
		if dlMono <= nowMono {
			c.armCanceledSlow(context.DeadlineExceeded, dlMono)
			return
		}
	}
	c.deadlineMono.Store(dlMono)
	epoch := c.state.Load() >> slotCtxEpochShift
	activeState := (epoch << slotCtxEpochShift) | slotCtxActiveBit
	c.state.Store(activeState)
	// Close the race window if connCtx canceled concurrently before activeBit
	// became visible to cancelAllSlots.
	if c.mc.parentCanceled.Load() {
		c.tryCancel(activeState, context.Cause(c.parent))
		return
	}
	c.mc.ensureDeadlineWatchdog(dlMono)
}

func (c *muxSlotContext) armCanceledSlow(err error, dlMono int64) {
	if err == nil {
		err = context.Canceled
	}
	c.mu.Lock()
	if c.done == nil {
		c.done = make(chan struct{})
	}
	c.deadlineMono.Store(dlMono)
	epoch := c.state.Load() >> slotCtxEpochShift
	c.state.Store((epoch << slotCtxEpochShift) | slotCtxActiveBit | slotCtxCancelingBit)
	c.err = err
	c.canceled.Store(true)
	close(c.done)
	c.mu.Unlock()
}

func (c *muxSlotContext) disarm() {
	cur := c.state.Load()
	epoch := cur >> slotCtxEpochShift
	nextState := (epoch + 1) << slotCtxEpochShift
	if cur&slotCtxCancelingBit == 0 && c.state.CompareAndSwap(cur, nextState) {
		return
	}
	c.mu.Lock()
	c.done = make(chan struct{})
	c.err = nil
	c.canceled.Store(false)
	c.deadlineMono.Store(0)
	c.state.Store(nextState)
	c.mu.Unlock()
}

func (c *muxSlotContext) tryCancel(expectedState uint32, err error) {
	if err == nil {
		err = context.Canceled
	}
	if expectedState&slotCtxActiveBit == 0 || expectedState&slotCtxCancelingBit != 0 {
		return
	}
	cancelingState := expectedState | slotCtxCancelingBit
	if !c.state.CompareAndSwap(expectedState, cancelingState) {
		return
	}
	c.mu.Lock()
	if c.state.Load() == cancelingState {
		c.err = err
		c.canceled.Store(true)
		if c.done != nil {
			close(c.done)
		}
	}
	c.mu.Unlock()
}

func (c *muxSlotContext) cancelFromParent(err error) {
	c.tryCancel(c.state.Load(), err)
}

func (c *muxSlotContext) Deadline() (time.Time, bool) {
	if c.state.Load()&slotCtxActiveBit == 0 {
		return time.Time{}, false
	}
	dlMono := c.deadlineMono.Load()
	if dlMono <= 0 {
		return time.Time{}, false
	}
	return c.mc.deadlineEpoch.Add(time.Duration(dlMono)), true
}

func (c *muxSlotContext) Done() <-chan struct{} {
	c.mu.Lock()
	ch := c.done
	c.mu.Unlock()
	return ch
}

func (c *muxSlotContext) Err() error {
	if !c.canceled.Load() {
		return nil
	}
	c.mu.Lock()
	err := c.err
	c.mu.Unlock()
	return err
}

func (c *muxSlotContext) Value(key any) any {
	return c.parent.Value(key)
}

type muxServerSlot struct {
	reqCtx      muxSlotContext
	req         ReplicatedRequest
	resp        ReplicatedResponse
	scratch     []byte
	txBuf       muxSliceWriter
	decoded     decodedMuxRequest
	body        []byte
	fromScratch bool
	charged     int64
	idx         uint32
	nextFree    atomic.Uint32
	_           cpu.CacheLinePad
}

const (
	muxServerFreeShards = 8
	muxServerFreeMask   = muxServerFreeShards - 1
)

type muxServerConn struct {
	// 64-bit atomics first for 32-bit alignment safety.
	deadlineNext atomic.Int64 // next armed mono fire time (ns), 0 = dormant
	// Cache-line-padded sharded tagged-index lock-free freelist.
	freeShards  [muxServerFreeShards]muxFreeShard
	freeCursor  uint32 // owned solely by reader goroutine
	_           cpu.CacheLinePad
	freeWaiters atomic.Int32
	_           cpu.CacheLinePad

	server        *ReplicatedServer
	conn          net.Conn
	peer          rafttransport.NodeID
	authenticated bool
	directoryPeer serviceauthz.AuthenticatedPeer
	connCtx       context.Context
	cancelConn    context.CancelFunc
	routes        *serverRouteTable

	deadlineEpoch    time.Time
	connDeadlineMono int64
	parentCanceled   atomic.Bool
	deadlineMu       sync.Mutex
	deadlineTimer    *time.Timer
	deadlineStopped  bool
	deadlineWatchFn  func()

	header [5]byte

	slots    []muxServerSlot
	slotWake chan struct{}
	jobs     chan *muxServerSlot

	warmWorkers    int
	spawnedWorkers atomic.Int32
	maxWorkers     int

	writer       muxCoalescedWriter
	writeErrOnce sync.Once
	writeErr     error
	wg           sync.WaitGroup
}

func (mc *muxServerConn) monoNow() int64 {
	d := int64(time.Since(mc.deadlineEpoch))
	if d < 1 {
		return 1
	}
	return d
}

func (mc *muxServerConn) ensureDeadlineWatchdog(dlMono int64) {
	if next := mc.deadlineNext.Load(); next != 0 && next <= dlMono {
		return
	}
	mc.armDeadlineWatchdogSlow(dlMono)
}

func (mc *muxServerConn) armDeadlineWatchdogSlow(dlMono int64) {
	mc.deadlineMu.Lock()
	if mc.deadlineStopped {
		mc.deadlineMu.Unlock()
		return
	}
	if cur := mc.deadlineNext.Load(); cur != 0 && cur <= dlMono {
		mc.deadlineMu.Unlock()
		return
	}
	wait := time.Duration(dlMono - mc.monoNow())
	if wait < time.Millisecond {
		wait = time.Millisecond
	}
	mc.deadlineNext.Store(dlMono)
	if mc.deadlineTimer == nil {
		mc.deadlineTimer = time.AfterFunc(wait, mc.deadlineWatchFn)
	} else {
		mc.deadlineTimer.Reset(wait)
	}
	mc.deadlineMu.Unlock()
}

func (mc *muxServerConn) onDeadlineWatchdog() {
	now := mc.monoNow()
	var minNext int64
	for i := range mc.slots {
		c := &mc.slots[i].reqCtx
		s := c.state.Load()
		if s&slotCtxActiveBit == 0 || s&slotCtxCancelingBit != 0 {
			continue
		}
		dl := c.deadlineMono.Load()
		if dl > 0 && dl <= now {
			c.tryCancel(s, context.DeadlineExceeded)
			continue
		}
		if dl > 0 && (minNext == 0 || dl < minNext) {
			minNext = dl
		}
	}
	mc.deadlineMu.Lock()
	if mc.deadlineStopped {
		mc.deadlineNext.Store(0)
		mc.deadlineMu.Unlock()
		return
	}
	if minNext == 0 {
		// Store-load fence: clear deadlineNext before re-scanning so any
		// concurrent arm() either observes deadlineNext==0 or is observed here.
		mc.deadlineNext.Store(0)
		now = mc.monoNow()
		for i := range mc.slots {
			c := &mc.slots[i].reqCtx
			s := c.state.Load()
			if s&slotCtxActiveBit == 0 || s&slotCtxCancelingBit != 0 {
				continue
			}
			dl := c.deadlineMono.Load()
			if dl > 0 && dl <= now {
				c.tryCancel(s, context.DeadlineExceeded)
				continue
			}
			if dl > 0 && (minNext == 0 || dl < minNext) {
				minNext = dl
			}
		}
		if minNext == 0 {
			mc.deadlineMu.Unlock()
			return
		}
	}
	wait := time.Duration(minNext - mc.monoNow())
	if wait < time.Millisecond {
		wait = time.Millisecond
	}
	mc.deadlineNext.Store(minNext)
	mc.deadlineTimer.Reset(wait)
	mc.deadlineMu.Unlock()
}

func (mc *muxServerConn) stopDeadlineWatchdog() {
	mc.deadlineMu.Lock()
	mc.deadlineStopped = true
	mc.deadlineNext.Store(0)
	if mc.deadlineTimer != nil {
		mc.deadlineTimer.Stop()
		mc.deadlineTimer = nil
	}
	mc.deadlineMu.Unlock()
}

func (mc *muxServerConn) writeMuxResponse(
	slot *muxServerSlot,
	streamID uint32,
	status uint8,
	flags uint8,
	useCompact bool,
	fence ReplicatedFence,
	response *ReplicatedResponse,
) error {
	// Encode into slot-owned txBuf completely outside mc.writer.mu so workers
	// encode responses in parallel without serializing on writer.mu.
	slot.txBuf.limit = 0
	slot.txBuf.buf = slot.txBuf.buf[:0]
	var encErr error
	if useCompact {
		encErr = mc.writer.enc.EncodeReplicatedMuxCompactResponse(
			&slot.txBuf, streamID, flags, fence, response,
		)
	} else {
		encErr = mc.writer.enc.EncodeReplicatedMuxResponse(
			&slot.txBuf, streamID, status, flags, response,
		)
	}
	if encErr != nil {
		if cap(slot.txBuf.buf) > replicatedReadScratchMaxPoolCap {
			slot.txBuf.buf = nil
		}
		return encErr
	}
	frame := slot.txBuf.buf

	mc.writer.mu.Lock()
	if mc.writer.failed {
		err := mc.writer.failErr
		mc.writer.mu.Unlock()
		return err
	}
	if mc.writer.flushing && mc.writer.maxPendingBytes > 0 &&
		(len(mc.writer.pending.buf) >= mc.writer.maxPendingBytes ||
			len(frame) > mc.writer.maxPendingBytes-len(mc.writer.pending.buf)) {
		return mc.writer.failBackpressureLocked()
	}
	mc.writer.pending.buf = append(mc.writer.pending.buf, frame...)
	return mc.writer.flushAfterAppendLocked(nil)
}

func (mc *muxServerConn) recordWriteErr(err error) {
	if err == nil {
		return
	}
	mc.writeErrOnce.Do(func() {
		mc.writeErr = err
		mc.cancelConn()
		_ = mc.conn.Close()
		mc.writer.markFailed(err)
	})
}

func (mc *muxServerConn) cancelAllSlots() {
	mc.parentCanceled.Store(true)
	err := context.Cause(mc.connCtx)
	for i := range mc.slots {
		mc.slots[i].reqCtx.cancelFromParent(err)
	}
}

func (mc *muxServerConn) popFreeShard(s *muxFreeShard) (*muxServerSlot, bool) {
	for {
		head := s.head.Load()
		idx := uint32(head)
		if idx == muxFreeEmpty {
			return nil, false
		}
		tag := uint32(head >> 32)
		next := mc.slots[idx].nextFree.Load()
		newHead := (uint64(tag+1) << 32) | uint64(next)
		if s.head.CompareAndSwap(head, newHead) {
			return &mc.slots[idx], true
		}
	}
}

func (mc *muxServerConn) pushFreeShard(s *muxFreeShard, idx uint32) {
	for {
		head := s.head.Load()
		tag := uint32(head >> 32)
		mc.slots[idx].nextFree.Store(uint32(head))
		newHead := (uint64(tag+1) << 32) | uint64(idx)
		if s.head.CompareAndSwap(head, newHead) {
			return
		}
	}
}

func (mc *muxServerConn) popFreeSlot() (*muxServerSlot, bool) {
	start := mc.freeCursor
	for off := uint32(0); off < muxServerFreeShards; off++ {
		idx := (start + off) & muxServerFreeMask
		if slot, ok := mc.popFreeShard(&mc.freeShards[idx]); ok {
			mc.freeCursor = idx
			return slot, true
		}
	}
	return nil, false
}

func (mc *muxServerConn) hasFreeSlot() bool {
	for i := range mc.freeShards {
		if uint32(mc.freeShards[i].head.Load()) != muxFreeEmpty {
			return true
		}
	}
	return false
}

func (mc *muxServerConn) wakeNextWaiter() {
	if mc.freeWaiters.Load() > 1 && mc.hasFreeSlot() {
		select {
		case mc.slotWake <- struct{}{}:
		default:
		}
	}
}

func (mc *muxServerConn) releaseSlot(slot *muxServerSlot) {
	if slot.fromScratch {
		clear(slot.body)
	} else if len(slot.body) > 0 && cap(slot.body) <= replicatedReadScratchMaxPoolCap {
		clear(slot.body)
		slot.scratch = slot.body[:0]
	}
	if cap(slot.scratch) > replicatedReadScratchMaxPoolCap {
		slot.scratch = nil
	} else if len(slot.scratch) > 0 {
		clear(slot.scratch)
		slot.scratch = slot.scratch[:0]
	}
	if cap(slot.txBuf.buf) > replicatedReadScratchMaxPoolCap {
		slot.txBuf.buf = nil
	} else {
		slot.txBuf.buf = slot.txBuf.buf[:0]
	}
	bufpoison.Fill(slot.body[:len(slot.body):len(slot.body)])
	slot.body = nil
	slot.fromScratch = false
	slot.charged = 0
	slot.decoded = decodedMuxRequest{}
	slot.req = ReplicatedRequest{}
	slot.resp = ReplicatedResponse{}
	mc.pushFreeShard(&mc.freeShards[slot.idx&muxServerFreeMask], slot.idx)
	if mc.freeWaiters.Load() > 0 {
		select {
		case mc.slotWake <- struct{}{}:
		default:
		}
	}
}

func (mc *muxServerConn) acquireSlot() (*muxServerSlot, error) {
	if mc.connCtx.Err() != nil {
		return nil, context.Cause(mc.connCtx)
	}
	if slot, ok := mc.popFreeSlot(); ok {
		return slot, nil
	}
	mc.freeWaiters.Add(1)
	defer mc.freeWaiters.Add(-1)

	for {
		if slot, ok := mc.popFreeSlot(); ok {
			mc.wakeNextWaiter()
			return slot, nil
		}
		if mc.connCtx.Err() != nil {
			mc.wakeNextWaiter()
			return nil, context.Cause(mc.connCtx)
		}
		select {
		case <-mc.slotWake:
		case <-mc.connCtx.Done():
			mc.wakeNextWaiter()
			return nil, context.Cause(mc.connCtx)
		}
	}
}

func (mc *muxServerConn) handleSlot(slot *muxServerSlot) {
	defer mc.releaseSlot(slot)
	defer mc.server.frames.release(slot.charged)

	decoded := slot.decoded
	if decoded.frameBudget {
		mc.server.frameRejected.Add(1)
		slot.resp = ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalFrameBudget}
		if wErr := mc.writeMuxResponse(
			slot, decoded.streamID, muxStatusOK, 0, false, ReplicatedFence{}, &slot.resp,
		); wErr != nil {
			mc.recordWriteErr(wErr)
		}
		return
	}
	if decoded.unknownHandle {
		if wErr := mc.writeMuxResponse(
			slot, decoded.streamID, muxStatusUnknownRouteHandle, 0, false, ReplicatedFence{}, nil,
		); wErr != nil {
			mc.recordWriteErr(wErr)
		}
		return
	}

	slot.reqCtx.arm(mc.server.requestTimeout)
	defer slot.reqCtx.disarm()
	requestCtx := &slot.reqCtx

	request := decoded.request
	if mc.authenticated {
		directory := mc.server.directory.Load()
		if mc.server.serviceDirectoryRequired.Load() && directory == nil {
			slot.resp = ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable}
			if wErr := mc.writeMuxResponse(
				slot, decoded.streamID, muxStatusOK, 0, false, ReplicatedFence{}, &slot.resp,
			); wErr != nil {
				mc.recordWriteErr(wErr)
			}
			return
		}
		authorized := false
		if directory != nil {
			authorized = mc.server.authorizeReplicatedPeerWithDirectoryRefresh(requestCtx, mc.directoryPeer, request)
		} else {
			authorized = mc.server.authorizeReplicated(mc.peer, request)
		}
		if !authorized {
			var flags uint8
			if decoded.routeHandle != 0 {
				mc.routes.evict(decoded.routeHandle)
				flags |= muxFlagRouteEvicted
			}
			slot.resp = ReplicatedResponse{Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnauthorized}
			if wErr := mc.writeMuxResponse(
				slot, decoded.streamID, muxStatusOK, flags, false, ReplicatedFence{}, &slot.resp,
			); wErr != nil {
				mc.recordWriteErr(wErr)
			}
			return
		}
	}

	response := mc.server.executeReplicatedAuthenticatedInto(requestCtx, request, mc.authenticated, &slot.resp)
	if response.readLease != nil {
		defer response.readLease.Release()
	}

	var flags uint8
	useCompactResp := false
	if decoded.routeHandle != 0 {
		if response.HasState && response.State.Fence == request.Fence {
			useCompactResp = canEncodeReplicatedMuxCompactResponse(response, request.Fence)
		} else if response.HasState && response.State.Fence != request.Fence {
			// Serving fence changed (e.g. term/epoch/split): evict stale handle.
			mc.routes.evict(decoded.routeHandle)
			flags |= muxFlagRouteEvicted
		}
	} else if decoded.registerHandle != 0 && canUseReplicatedRouteHandle(request) &&
		response.HasState && response.State.Fence == request.Fence {
		if mc.routes.register(decoded.registerHandle, routeKeyFromRequest(request)) {
			flags |= muxFlagRouteRegistered
			useCompactResp = canEncodeReplicatedMuxCompactResponse(response, request.Fence)
		}
	}

	if wErr := mc.writeMuxResponse(
		slot, decoded.streamID, muxStatusOK, flags, useCompactResp, request.Fence, response,
	); wErr != nil {
		mc.recordWriteErr(wErr)
	}
}

func (mc *muxServerConn) worker(initial *muxServerSlot, warm bool) {
	defer mc.wg.Done()
	defer mc.spawnedWorkers.Add(-1)
	mc.handleSlot(initial)
	if warm {
		for slot := range mc.jobs {
			mc.handleSlot(slot)
		}
		return
	}
	// Burst workers above the warm core retire cleanly after an idle interval
	// so transient concurrency spikes never pin hundreds of idle goroutines on
	// long-lived keepalive connections.
	idle := time.NewTimer(muxServerBurstWorkerIdleTimeout)
	defer idle.Stop()
	for {
		select {
		case slot, ok := <-mc.jobs:
			if !ok {
				return
			}
			if !idle.Stop() {
				select {
				case <-idle.C:
				default:
				}
			}
			mc.handleSlot(slot)
			idle.Reset(muxServerBurstWorkerIdleTimeout)
		case <-idle.C:
			return
		}
	}
}

func (mc *muxServerConn) dispatch(slot *muxServerSlot) {
	select {
	case mc.jobs <- slot:
		return
	default:
	}
	if int(mc.spawnedWorkers.Load()) < mc.maxWorkers {
		warm := mc.warmWorkers < muxServerWarmWorkers
		if warm {
			mc.warmWorkers++
		}
		mc.spawnedWorkers.Add(1)
		mc.wg.Add(1)
		go mc.worker(slot, warm)
		return
	}
	mc.jobs <- slot
}

func (server *ReplicatedServer) serveReplicatedMuxConn(
	ctx context.Context,
	conn net.Conn,
	reader *bufio.Reader,
	peer rafttransport.NodeID,
	authenticated bool,
	directoryPeer serviceauthz.AuthenticatedPeer,
) error {
	// Clear any per-request deadline inherited from initial frame peek;
	// multiplexed streams enforce server.requestTimeout per-RPC via context.
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return err
	}
	wrapped := netpoll.WrapAdaptivePollConn(conn)
	readerWrapped := wrapped == conn
	conn = wrapped
	if !readerWrapped && reader != nil && reader.Buffered() == 0 {
		reader.Reset(conn)
		readerWrapped = true
	}

	connCtx, cancelConn := context.WithCancel(ctx)
	defer cancelConn()

	maxInFlight := DefaultReplicatedMuxMaxInFlight
	deadlineEpoch := time.Now()
	connDeadline, hasConnDeadline := connCtx.Deadline()
	var connDeadlineMono int64
	if hasConnDeadline {
		connDeadlineMono = max(int64(connDeadline.Sub(deadlineEpoch)), 1)
	}
	mc := &muxServerConn{
		server:           server,
		conn:             conn,
		peer:             peer,
		authenticated:    authenticated,
		directoryPeer:    directoryPeer,
		connCtx:          connCtx,
		cancelConn:       cancelConn,
		routes:           newServerRouteTable(DefaultReplicatedMuxMaxRouteHandles),
		deadlineEpoch:    deadlineEpoch,
		connDeadlineMono: connDeadlineMono,
		slots:            make([]muxServerSlot, maxInFlight),
		slotWake:         make(chan struct{}, 1),
		jobs:             make(chan *muxServerSlot),
		maxWorkers:       maxInFlight,
	}
	mc.deadlineWatchFn = mc.onDeadlineWatchdog
	writeTimeout := server.requestTimeout
	if writeTimeout <= 0 {
		writeTimeout = DefaultReplicatedMuxWriteTimeout
	}
	maxPendingBytes := DefaultReplicatedMuxMaxPendingWriteBytes
	if server.frames.limit > 0 && server.frames.limit < int64(maxPendingBytes) {
		maxPendingBytes = int(server.frames.limit)
	}
	mc.writer.init(conn, writeTimeout, maxPendingBytes, connDeadline, mc.recordWriteErr)
	for s := range mc.freeShards {
		mc.freeShards[s].idx = uint32(s)
		mc.freeShards[s].head.Store(uint64(muxFreeEmpty))
	}
	for i := range mc.slots {
		mc.slots[i].reqCtx.init(mc, connCtx)
		mc.slots[i].idx = uint32(i)
		mc.slots[i].nextFree.Store(muxFreeEmpty)
	}
	for i := len(mc.slots) - 1; i >= 0; i-- {
		mc.pushFreeShard(&mc.freeShards[i&muxServerFreeMask], uint32(i))
	}

	stopParentWatch := context.AfterFunc(connCtx, mc.cancelAllSlots)
	defer func() {
		stopParentWatch()
		mc.stopDeadlineWatchdog()
		mc.writer.stopTimers()
		mc.writer.waitBackground()
	}()

	for {
		// Acquire concurrency slot BEFORE reading the next frame so TCP flow
		// control applies natural backpressure when MaxInFlight is reached.
		slot, slotErr := mc.acquireSlot()
		if slotErr != nil {
			close(mc.jobs)
			mc.wg.Wait()
			if mc.writeErr != nil {
				return mc.writeErr
			}
			return slotErr
		}

		if !readerWrapped && reader != nil && reader.Buffered() == 0 {
			reader.Reset(conn)
			readerWrapped = true
		}
		decoded, body, fromScratch, charged, err := decodeReplicatedMuxRequestIntoReuse(
			reader, &server.frames, mc.routes, slot.scratch[:0], true, &mc.header, &slot.req,
		)
		if err != nil {
			slot.body = body
			slot.fromScratch = fromScratch
			mc.releaseSlot(slot)
			if errors.Is(err, errFrameBudget) {
				server.frameRejected.Add(1)
			}
			if errors.Is(err, io.EOF) {
				// Graceful client EOF: let already-admitted in-flight RPCs
				// finish flushing their responses before closing.
				close(mc.jobs)
				mc.wg.Wait()
				return mc.writeErr
			}
			cancelConn()
			_ = conn.Close()
			close(mc.jobs)
			mc.wg.Wait()
			if mc.writeErr != nil {
				return mc.writeErr
			}
			return err
		}

		slot.decoded = decoded
		slot.body = body
		slot.fromScratch = fromScratch
		slot.charged = charged
		mc.dispatch(slot)
	}
}
