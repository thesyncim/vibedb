package shardservice

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// muxSlotContext is a reusable per-slot deadline context bound to a single
// multiplexed connection's connCtx. On the non-canceled steady path it reuses
// both its done channel and its time.Timer with zero allocations per RPC.
type muxSlotContext struct {
	parent context.Context

	mu          sync.Mutex
	active      bool
	canceled    bool
	err         error
	deadline    time.Time
	hasDeadline bool
	done        chan struct{}
	timer       *time.Timer
	onTimeoutFn func()
}

func (c *muxSlotContext) init(parent context.Context) {
	c.parent = parent
	c.done = make(chan struct{})
	c.onTimeoutFn = c.onTimeout
}

func (c *muxSlotContext) arm(timeout time.Duration) {
	c.mu.Lock()
	if c.done == nil {
		c.done = make(chan struct{})
	}
	c.active = true
	c.canceled = false
	c.err = nil
	if pErr := c.parent.Err(); pErr != nil {
		c.hasDeadline = false
		c.cancelLocked(context.Cause(c.parent))
		c.mu.Unlock()
		return
	}
	if timeout <= 0 {
		c.deadline = time.Now()
		c.hasDeadline = true
		c.cancelLocked(context.DeadlineExceeded)
		c.mu.Unlock()
		return
	}
	deadline := time.Now().Add(timeout)
	if pd, ok := c.parent.Deadline(); ok && pd.Before(deadline) {
		deadline = pd
		timeout = time.Until(deadline)
		if timeout <= 0 {
			c.deadline = deadline
			c.hasDeadline = true
			c.cancelLocked(context.DeadlineExceeded)
			c.mu.Unlock()
			return
		}
	}
	c.deadline = deadline
	c.hasDeadline = true
	if c.timer == nil {
		c.timer = time.AfterFunc(timeout, c.onTimeoutFn)
	} else {
		c.timer.Reset(timeout)
	}
	c.mu.Unlock()
}

func (c *muxSlotContext) disarm() {
	c.mu.Lock()
	c.active = false
	if c.timer != nil {
		c.timer.Stop()
	}
	if c.canceled {
		// Channel was closed; next arm() will allocate a fresh one.
		c.done = nil
		c.canceled = false
		c.err = nil
	}
	c.hasDeadline = false
	c.mu.Unlock()
}

func (c *muxSlotContext) stopTimer() {
	c.mu.Lock()
	c.active = false
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	c.mu.Unlock()
}

func (c *muxSlotContext) cancelFromParent(err error) {
	if err == nil {
		err = context.Canceled
	}
	c.mu.Lock()
	if c.active {
		c.cancelLocked(err)
	}
	c.mu.Unlock()
}

func (c *muxSlotContext) onTimeout() {
	c.mu.Lock()
	if c.active && !c.canceled && c.hasDeadline && !time.Now().Before(c.deadline) {
		c.cancelLocked(context.DeadlineExceeded)
	}
	c.mu.Unlock()
}

func (c *muxSlotContext) cancelLocked(err error) {
	if c.canceled {
		return
	}
	c.canceled = true
	c.err = err
	if c.done != nil {
		close(c.done)
	}
}

func (c *muxSlotContext) Deadline() (time.Time, bool) {
	c.mu.Lock()
	d, ok := c.deadline, c.hasDeadline
	c.mu.Unlock()
	return d, ok
}

func (c *muxSlotContext) Done() <-chan struct{} {
	c.mu.Lock()
	ch := c.done
	c.mu.Unlock()
	return ch
}

func (c *muxSlotContext) Err() error {
	c.mu.Lock()
	err := c.err
	c.mu.Unlock()
	return err
}

func (c *muxSlotContext) Value(key any) any {
	return c.parent.Value(key)
}

type muxServerSlot struct {
	req         ReplicatedRequest
	resp        ReplicatedResponse
	scratch     []byte
	decoded     decodedMuxRequest
	body        []byte
	fromScratch bool
	charged     int64
	reqCtx      muxSlotContext
}

type muxServerConn struct {
	server        *ReplicatedServer
	conn          net.Conn
	peer          rafttransport.NodeID
	authenticated bool
	directoryPeer serviceauthz.AuthenticatedPeer
	connCtx       context.Context
	cancelConn    context.CancelFunc
	routes        *serverRouteTable

	header [5]byte

	slots       []muxServerSlot
	freeMu      sync.Mutex
	freeStack   []*muxServerSlot
	freeWaiters int
	slotWake    chan struct{}
	jobs        chan *muxServerSlot

	spawnedWorkers int
	maxWorkers     int

	writer       muxCoalescedWriter
	writeErrOnce sync.Once
	writeErr     error
	wg           sync.WaitGroup
}

func (mc *muxServerConn) writeMuxResponse(
	streamID uint32,
	status uint8,
	flags uint8,
	useCompact bool,
	fence ReplicatedFence,
	response *ReplicatedResponse,
) error {
	mc.writer.mu.Lock()
	if mc.writer.failed {
		err := mc.writer.failErr
		mc.writer.mu.Unlock()
		return err
	}
	if mc.writer.flushing && mc.writer.maxPendingBytes > 0 &&
		len(mc.writer.pending.buf) >= mc.writer.maxPendingBytes {
		return mc.writer.failBackpressureLocked()
	}
	prevLen := len(mc.writer.pending.buf)
	var encErr error
	if useCompact {
		encErr = mc.writer.enc.EncodeReplicatedMuxCompactResponse(
			&mc.writer.pending, streamID, flags, fence, response,
		)
	} else {
		encErr = mc.writer.enc.EncodeReplicatedMuxResponse(
			&mc.writer.pending, streamID, status, flags, response,
		)
	}
	if encErr != nil {
		clear(mc.writer.pending.buf[prevLen:])
		mc.writer.pending.buf = mc.writer.pending.buf[:prevLen]
		if errors.Is(encErr, ErrReplicatedMuxWriteBackpressure) {
			return mc.writer.failBackpressureLocked()
		}
		mc.writer.mu.Unlock()
		return encErr
	}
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
	err := context.Cause(mc.connCtx)
	for i := range mc.slots {
		mc.slots[i].reqCtx.cancelFromParent(err)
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
	slot.body = nil
	slot.fromScratch = false
	slot.charged = 0
	slot.decoded = decodedMuxRequest{}
	slot.req = ReplicatedRequest{}
	slot.resp = ReplicatedResponse{}
	mc.freeMu.Lock()
	mc.freeStack = append(mc.freeStack, slot)
	if mc.freeWaiters > 0 {
		select {
		case mc.slotWake <- struct{}{}:
		default:
		}
	}
	mc.freeMu.Unlock()
}

func (mc *muxServerConn) acquireSlot() (*muxServerSlot, error) {
	if mc.connCtx.Err() != nil {
		return nil, context.Cause(mc.connCtx)
	}
	mc.freeMu.Lock()
	if n := len(mc.freeStack); n > 0 {
		slot := mc.freeStack[n-1]
		mc.freeStack[n-1] = nil
		mc.freeStack = mc.freeStack[:n-1]
		mc.freeMu.Unlock()
		return slot, nil
	}
	mc.freeWaiters++
	mc.freeMu.Unlock()

	for {
		select {
		case <-mc.slotWake:
			mc.freeMu.Lock()
			if mc.connCtx.Err() != nil {
				mc.freeWaiters--
				mc.freeMu.Unlock()
				return nil, context.Cause(mc.connCtx)
			}
			if n := len(mc.freeStack); n > 0 {
				slot := mc.freeStack[n-1]
				mc.freeStack[n-1] = nil
				mc.freeStack = mc.freeStack[:n-1]
				mc.freeWaiters--
				mc.freeMu.Unlock()
				return slot, nil
			}
			mc.freeMu.Unlock()
		case <-mc.connCtx.Done():
			mc.freeMu.Lock()
			mc.freeWaiters--
			mc.freeMu.Unlock()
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
			decoded.streamID, muxStatusOK, 0, false, ReplicatedFence{}, &slot.resp,
		); wErr != nil {
			mc.recordWriteErr(wErr)
		}
		return
	}
	if decoded.unknownHandle {
		if wErr := mc.writeMuxResponse(
			decoded.streamID, muxStatusUnknownRouteHandle, 0, false, ReplicatedFence{}, nil,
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
				decoded.streamID, muxStatusOK, 0, false, ReplicatedFence{}, &slot.resp,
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
				decoded.streamID, muxStatusOK, flags, false, ReplicatedFence{}, &slot.resp,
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
		decoded.streamID, muxStatusOK, flags, useCompactResp, request.Fence, response,
	); wErr != nil {
		mc.recordWriteErr(wErr)
	}
}

func (mc *muxServerConn) worker(initial *muxServerSlot) {
	defer mc.wg.Done()
	mc.handleSlot(initial)
	for slot := range mc.jobs {
		mc.handleSlot(slot)
	}
}

func (mc *muxServerConn) dispatch(slot *muxServerSlot) {
	select {
	case mc.jobs <- slot:
		return
	default:
	}
	if mc.spawnedWorkers < mc.maxWorkers {
		mc.spawnedWorkers++
		mc.wg.Add(1)
		go mc.worker(slot)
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

	connCtx, cancelConn := context.WithCancel(ctx)
	defer cancelConn()

	maxInFlight := DefaultReplicatedMuxMaxInFlight
	mc := &muxServerConn{
		server:        server,
		conn:          conn,
		peer:          peer,
		authenticated: authenticated,
		directoryPeer: directoryPeer,
		connCtx:       connCtx,
		cancelConn:    cancelConn,
		routes:        newServerRouteTable(DefaultReplicatedMuxMaxRouteHandles),
		slots:         make([]muxServerSlot, maxInFlight),
		freeStack:     make([]*muxServerSlot, 0, maxInFlight),
		slotWake:      make(chan struct{}, 1),
		jobs:          make(chan *muxServerSlot),
		maxWorkers:    maxInFlight,
	}
	writeTimeout := server.requestTimeout
	if writeTimeout <= 0 {
		writeTimeout = DefaultReplicatedMuxWriteTimeout
	}
	maxPendingBytes := DefaultReplicatedMuxMaxPendingWriteBytes
	if server.frames.limit > 0 && server.frames.limit < int64(maxPendingBytes) {
		maxPendingBytes = int(server.frames.limit)
	}
	connDeadline, _ := connCtx.Deadline()
	mc.writer.init(conn, writeTimeout, maxPendingBytes, connDeadline, mc.recordWriteErr)
	for i := range mc.slots {
		mc.slots[i].reqCtx.init(connCtx)
		mc.freeStack = append(mc.freeStack, &mc.slots[i])
	}

	stopParentWatch := context.AfterFunc(connCtx, mc.cancelAllSlots)
	defer func() {
		stopParentWatch()
		for i := range mc.slots {
			mc.slots[i].reqCtx.stopTimer()
		}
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
