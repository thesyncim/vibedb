package rafttransport

import (
	"sync/atomic"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Keep the idle cache bounded independently of peer count. Outstanding
// messages are still charged to the normal ingress and Host queue budgets.
type heartbeatPool struct {
	idle    chan *heartbeatSlot
	senders [64]atomic.Pointer[uint64]
}

func newHeartbeatPool() *heartbeatPool { return &heartbeatPool{idle: make(chan *heartbeatSlot, 256)} }

type heartbeatSlot struct {
	box     decodedMessageSlab
	pool    *heartbeatPool
	release func()
	sender  *uint64
	ack     [8]byte
}

func (pool *heartbeatPool) take(from uint64) *heartbeatSlot {
	var slot *heartbeatSlot
	select {
	case slot = <-pool.idle:
	default:
		slot = &heartbeatSlot{pool: pool}
		slot.release = slot.put
	}
	// etcd/raft may forward m.From as the destination of a queued response.
	// Never overwrite that scalar when this slot changes peers.
	if slot.sender == nil || *slot.sender != from {
		entry := &pool.senders[from%uint64(len(pool.senders))]
		slot.sender = entry.Load()
		if slot.sender == nil || *slot.sender != from {
			slot.sender = new(from)
			entry.Store(slot.sender)
		}
	}
	return slot
}

func (slot *heartbeatSlot) put() {
	slot.box.msg = pb.Message{}
	select {
	case slot.pool.idle <- slot:
	default:
	}
}

// HeartbeatRelease applies to opted-in streams with empty or eight-byte
// heartbeat contexts. The final owner calls it once after Step or discard.
// A caller retaining the message may omit the release.
func (in Inbound) HeartbeatRelease() func() {
	if in.heartbeat == nil {
		return nil
	}
	return in.heartbeat.release
}

// ControlRelease transfers a single release for the received heartbeat or
// authority message. Authority admission copies the message synchronously.
func (in Inbound) ControlRelease() func() {
	if in.control != nil {
		return in.control.Release
	}
	return in.HeartbeatRelease()
}
