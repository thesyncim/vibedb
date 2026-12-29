package rafttransport

import (
	"context"
	"encoding/binary"
	"errors"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
)

// frameBudget updates a frame count (upper 24 bits) and its retained
// capacity (lower 40 bits) in one CAS. The buffer cache and global queue
// each own an independent budget.
type frameBudget struct {
	packed atomic.Uint64
}

const (
	frameCountShift = 40
	frameBytesMask  = (uint64(1) << frameCountShift) - 1
)

func packFrameBudget(frames, bytes int64) uint64 {
	return uint64(frames)<<frameCountShift | uint64(bytes)
}

func (b *frameBudget) reserve(frameBytes int64, maxFrames int, maxBytes int64) bool {
	delta := packFrameBudget(1, frameBytes)
	for {
		cur := b.packed.Load()
		if cur>>frameCountShift >= uint64(maxFrames) || uint64(frameBytes) > uint64(maxBytes)-(cur&frameBytesMask) {
			return false
		}
		if b.packed.CompareAndSwap(cur, cur+delta) {
			return true
		}
	}
}

func (b *frameBudget) release(frames, bytes int64) {
	b.packed.Add(-packFrameBudget(frames, bytes))
}

func (b *frameBudget) totals() (int, int64) {
	packed := b.packed.Load()
	return int(packed >> frameCountShift), int64(packed & frameBytesMask)
}

type outboundFrame struct {
	buffer *pooledFrameBuffer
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
	transport.globalQueue.packed.Store(packFrameBudget(frames, bytes))
	transport.enforceGlobalBytes.Store(true)
	for _, p := range transport.peers {
		p.mu.Unlock()
	}
}

func (transport *OrdinaryTransport) finishFramedPublish(
	peer *ordinaryPeer, storage *pooledFrameBuffer, frame []byte, frameSize, ownedSize int,
) error {
	storage.bytes = frame
	binary.BigEndian.PutUint32(storage.record[:StreamRecordHeaderBytes], uint32(frameSize))
	if err := transport.publishReservation(peer, storage, frameSize, ownedSize); err != nil {
		transport.frames.put(storage)
		return err
	}
	peer.notify()
	return nil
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
	if plan.frameSize+StreamRecordHeaderBytes > transport.coalesce.MaxBytes {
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
	if len(storage.record) < StreamRecordHeaderBytes+plan.frameSize {
		transport.unwindReservation(peer, ownedSize)
		transport.frames.put(storage)
		err := outboundFailure(outbound, ErrInvalidTransport)
		transport.cancel(err)
		return err
	}
	if err := transport.finishFramedPublish(peer, storage, frame, plan.frameSize, ownedSize); err != nil {
		return outboundFailure(outbound, err)
	}
	return nil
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
	if transport.enforceGlobalBytes.Load() &&
		!transport.globalQueue.reserve(frameBytes, transport.queueLimits.GlobalFrames, transport.queueLimits.GlobalBytes) {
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

// finishReservationLocked consumes a reservation on either publish or
// rollback. The caller transfers or releases the global charge under peer.mu.
func (peer *ordinaryPeer) finishReservationLocked(frameBytes int64) bool {
	if peer.reservedFrames <= 0 || peer.reservedBytes < frameBytes {
		return false
	}
	peer.reservedFrames--
	peer.reservedBytes -= frameBytes
	peer.reservedCount.Store(int32(peer.reservedFrames))
	peer.reservedBytesStats.Store(peer.reservedBytes)
	if peer.reservedFrames == 0 {
		peer.resCond.Broadcast()
	}
	return true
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
	if !peer.finishReservationLocked(frameBytes) {
		peer.mu.Unlock()
		transport.cancel(ErrInvalidTransport)
		return ErrInvalidTransport
	}
	closed := transport.state.Load() != transportRunning || context.Cause(transport.ctx) != nil
	if closed || peer.state.isRetiring() {
		if transport.enforceGlobalBytes.Load() {
			transport.globalQueue.release(1, frameBytes)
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
// full is already carrying traffic and is skipped. Only one goroutine calls
// PingIdlePeers. A ping proves process and transport liveness to the receiver.
// It makes no claim about progress of any group.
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
	return transport.finishFramedPublish(peer, storage, frame, plan.frameSize, ownedSize)
}

func (transport *OrdinaryTransport) unwindReservation(peer *ordinaryPeer, ownedSize int) {
	frameBytes := int64(ownedSize)
	peer.mu.Lock()
	if !peer.finishReservationLocked(frameBytes) {
		peer.mu.Unlock()
		transport.cancel(ErrInvalidTransport)
		return
	}
	if transport.enforceGlobalBytes.Load() {
		transport.globalQueue.release(1, frameBytes)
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
		peer.batchFrames[frames] = buffer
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

func (peer *ordinaryPeer) popFrameLocked() (*pooledFrameBuffer, int64) {
	frame := peer.queue[peer.head].buffer
	peer.queue[peer.head] = outboundFrame{}
	peer.head = (peer.head + 1) % len(peer.queue)
	peer.count--
	frameBytes := int64(frame.ownedCapacity())
	peer.bytes -= frameBytes
	return frame, frameBytes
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
		frame, frameBytes := peer.popFrameLocked()
		freedBytes += frameBytes
		sentBytes += uint64(len(frame.bytes))
		peer.releaseFrames[index] = frame
	}
	peer.queuedCount.Store(int32(peer.count))
	peer.queuedBytes.Store(peer.bytes)
	remaining := peer.count != 0
	if transport.enforceGlobalBytes.Load() {
		transport.globalQueue.release(int64(frames), freedBytes)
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

// drainLocked detaches the queue for shutdown or retirement. Buffers
// return to the cache only after the caller drops the peer lock.
func (peer *ordinaryPeer) drainLocked(dst []*pooledFrameBuffer) ([]*pooledFrameBuffer, int64) {
	var freedBytes int64
	for peer.count != 0 {
		frame, frameBytes := peer.popFrameLocked()
		dst = append(dst, frame)
		freedBytes += frameBytes
	}
	peer.queuedCount.Store(0)
	peer.queuedBytes.Store(0)
	return dst, freedBytes
}

func (transport *OrdinaryTransport) drainQueues() {
	var connections []PeerConnection
	var drainedBytes int64
	transport.mu.Lock()
	queuedFrames, _ := transport.GlobalQueueStats()
	buffers := make([]*pooledFrameBuffer, 0, max(0, queuedFrames))
	for _, peer := range transport.peers {
		peer.mu.Lock()
		if peer.connection != nil {
			connections = append(connections, peer.connection)
			peer.connection = nil
		}
		var freedBytes int64
		buffers, freedBytes = peer.drainLocked(buffers)
		drainedBytes += freedBytes
		clear(peer.writeBuffer)
		peer.writeBuffer = nil
		peer.directFrame = nil
		peer.mu.Unlock()
	}
	if len(buffers) != 0 && transport.enforceGlobalBytes.Load() {
		transport.globalQueue.release(int64(len(buffers)), drainedBytes)
	}
	transport.mu.Unlock()
	for _, connection := range connections {
		_ = connection.Close()
	}
	for _, buffer := range buffers {
		transport.frames.put(buffer)
	}
}
