package multiraft

import (
	"errors"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
)

type queuedMessage struct {
	release         func()
	message         *pb.Message
	authority       *raftauthority.Message
	authoritySource uint64
	size            int64
	quiescence      raftmember.QuiescenceMarker
}

type messageQueue struct {
	items []queuedMessage
	head  int
}

func (queue *messageQueue) len() int { return len(queue.items) - queue.head }

func (queue *messageQueue) push(item queuedMessage) {
	queue.compactForPush()
	queue.items = append(queue.items, item)
}

func (queue *messageQueue) pop() (queuedMessage, bool) {
	if queue.head == len(queue.items) {
		return queuedMessage{}, false
	}
	result := queue.items[queue.head]
	queue.items[queue.head] = queuedMessage{}
	queue.head++
	queue.compactAfterPop()
	return result, true
}

func (queue *messageQueue) compactForPush() {
	if queue.head == 0 || len(queue.items) < cap(queue.items) {
		return
	}
	queue.compact()
}

// maxRetainedHostQueueCap bounds the backing slice capacity retained by warm
// message, proposal, and outbound queues across empty transitions. Oversized
// bursts drop back to nil on drain so a one-off spike never pins memory.
const maxRetainedHostQueueCap = 128

func (queue *messageQueue) compactAfterPop() {
	if queue.head == len(queue.items) {
		if cap(queue.items) <= maxRetainedHostQueueCap {
			queue.items = queue.items[:0]
		} else {
			queue.items = nil
		}
		queue.head = 0
		return
	}
	if queue.head >= 64 && queue.head >= len(queue.items)/2 {
		queue.compact()
	}
}

func (queue *messageQueue) compact() {
	copy(queue.items, queue.items[queue.head:])
	live := len(queue.items) - queue.head
	clear(queue.items[live:])
	queue.items = queue.items[:live]
	queue.head = 0
}

func (queue *messageQueue) clear() {
	for _, m := range queue.items[queue.head:] {
		if m.release != nil {
			m.release()
		}
	}
	clear(queue.items)
	queue.items = nil
	queue.head = 0
}

type queuedProposal struct {
	data    []byte
	token   ProposalToken
	tracked bool
}

type proposalQueue struct {
	items []queuedProposal
	head  int
}

func (queue *proposalQueue) len() int { return len(queue.items) - queue.head }

func (queue *proposalQueue) push(item queuedProposal) {
	if queue.head != 0 && len(queue.items) == cap(queue.items) {
		queue.compact()
	}
	queue.items = append(queue.items, item)
}

func (queue *proposalQueue) pop() (queuedProposal, bool) {
	if queue.head == len(queue.items) {
		return queuedProposal{}, false
	}
	result := queue.items[queue.head]
	queue.items[queue.head] = queuedProposal{}
	queue.head++
	if queue.head == len(queue.items) {
		if cap(queue.items) <= maxRetainedHostQueueCap {
			queue.items = queue.items[:0]
		} else {
			queue.items = nil
		}
		queue.head = 0
	} else if queue.head >= 64 && queue.head >= len(queue.items)/2 {
		queue.compact()
	}
	return result, true
}

func (queue *proposalQueue) clear() {
	clear(queue.items)
	queue.items = nil
	queue.head = 0
}

func (queue *proposalQueue) peek() (queuedProposal, bool) {
	if queue.head == len(queue.items) {
		return queuedProposal{}, false
	}
	return queue.items[queue.head], true
}

func (queue *proposalQueue) compact() {
	copy(queue.items, queue.items[queue.head:])
	live := len(queue.items) - queue.head
	clear(queue.items[live:])
	queue.items = queue.items[:live]
	queue.head = 0
}

type inputClass uint8

const (
	inputMessage inputClass = iota
	inputProposal
	inputTick
	inputCampaign
	inputClassCount
)

type outboundItem struct {
	message raftmember.OutboundMessage
	size    int64
}

type outboundQueue struct {
	items []outboundItem
	head  int
}

func (queue *outboundQueue) len() int { return len(queue.items) - queue.head }

func (queue *outboundQueue) push(item outboundItem) {
	if queue.head != 0 && len(queue.items) == cap(queue.items) {
		queue.compact()
	}
	queue.items = append(queue.items, item)
}

func (queue *outboundQueue) pop() (outboundItem, bool) {
	if queue.head == len(queue.items) {
		return outboundItem{}, false
	}
	result := queue.items[queue.head]
	queue.items[queue.head] = outboundItem{}
	queue.head++
	if queue.head == len(queue.items) {
		if cap(queue.items) <= maxRetainedHostQueueCap {
			queue.items = queue.items[:0]
		} else {
			queue.items = nil
		}
		queue.head = 0
	} else if queue.head >= 64 && queue.head >= len(queue.items)/2 {
		queue.compact()
	}
	return result, true
}

func (queue *outboundQueue) compact() {
	copy(queue.items, queue.items[queue.head:])
	live := len(queue.items) - queue.head
	clear(queue.items[live:])
	queue.items = queue.items[:live]
	queue.head = 0
}

func (queue *outboundQueue) clear() {
	clear(queue.items)
	queue.items = nil
	queue.head = 0
}

// signalAsync is the sole worker-side entry point. Each Runtime coalesces onto
// at most one entry in the lock-free coremesh MPSC queue (falling back to the
// intrusive overflow list only if retired group entries temporarily saturate
// the bounded ring) without allocating on completion. It never reads
// scheduler-owned group state, including retirement/close state.
func (host *Host) signalAsync(group *groupState) {
	if !group.asyncQueued.CompareAndSwap(false, true) {
		return
	}
	if !host.asyncQueue.TryPush(group) {
		for {
			head := host.asyncOverflow.Load()
			group.asyncNext = head
			if host.asyncOverflow.CompareAndSwap(head, group) {
				break
			}
		}
	}
	select {
	case host.asyncNotify <- struct{}{}:
	default:
	}
}

// AsyncNotify wakes the serialized scheduler when a local append lane finishes.
// The edge is coalesced; WakePipelined drains the exact completed-group set.
func (host *Host) AsyncNotify() <-chan struct{} {
	if host == nil {
		return nil
	}
	return host.asyncNotify
}

// WakePipelined makes only signalled groups runnable. Draining one finite ring
// window bounds each owner turn even while append workers keep completing work.
func (host *Host) WakePipelined() {
	if host == nil || host.closed {
		return
	}
	wakeGroup := func(group *groupState) {
		// Release producer ownership only after reading the entry from the
		// queue. A completion before this release is covered by the wake
		// below; one after it queues a new edge, so a racing completion cannot
		// be lost.
		group.asyncQueued.Store(false)
		if group.runtime != nil && group.failure == nil && !group.retiring {
			host.recordActivity(group)
			host.wake(group)
		}
	}
	host.asyncQueue.Drain(0, wakeGroup)
	if host.asyncOverflow.Load() != nil {
		for group := host.asyncOverflow.Swap(nil); group != nil; {
			next := group.asyncNext
			group.asyncNext = nil
			wakeGroup(group)
			group = next
		}
	}
}

func (host *Host) admitInput(group *groupState, size int64) error {
	if group.schemaQuiescing || group.schemaQuiesced {
		return ErrGroupBusy
	}
	if size < 0 || group.items >= host.limits.MaxGroupItems || host.queueItems >= host.limits.MaxQueueItems ||
		size > host.limits.MaxGroupBytes-group.bytes || size > host.limits.MaxQueueBytes-host.queueBytes {
		return ErrQueueFull
	}
	return nil
}

func (host *Host) chargeInput(group *groupState, size int64) {
	group.items++
	group.bytes += size
	host.queueItems++
	host.queueBytes += size
}

func (host *Host) releaseInput(group *groupState, size int64) {
	group.items--
	group.bytes -= size
	host.queueItems--
	host.queueBytes -= size
}

func (host *Host) runnableLen() int { return len(host.runnable) - host.runnableHead }

func (host *Host) wake(group *groupState) {
	if group == nil || group.runnable || group.runtime == nil || group.failure != nil || group.retiring {
		return
	}
	if host.runnableHead != 0 && len(host.runnable) == cap(host.runnable) {
		copy(host.runnable, host.runnable[host.runnableHead:])
		live := len(host.runnable) - host.runnableHead
		clear(host.runnable[live:])
		host.runnable = host.runnable[:live]
		host.runnableHead = 0
	}
	group.runnable = true
	host.runnable = append(host.runnable, group)
}

func (host *Host) popRunnable() *groupState {
	if host.runnableHead == len(host.runnable) {
		return nil
	}
	group := host.runnable[host.runnableHead]
	host.runnable[host.runnableHead] = nil
	host.runnableHead++
	if host.runnableHead == len(host.runnable) {
		// Retain the bounded backing array. A hot group is normally woken again
		// after this pop; dropping the slice here would allocate a new runnable
		// queue on every Ready/input micro-step.
		host.runnable = host.runnable[:0]
		host.runnableHead = 0
	} else if host.runnableHead >= 64 && host.runnableHead >= len(host.runnable)/2 {
		copy(host.runnable, host.runnable[host.runnableHead:])
		live := len(host.runnable) - host.runnableHead
		clear(host.runnable[live:])
		host.runnable = host.runnable[:live]
		host.runnableHead = 0
	}
	if group != nil {
		group.runnable = false
	}
	return group
}

func (host *Host) nextInputClass(group *groupState) (inputClass, bool) {
	if group == nil {
		return 0, false
	}
	for checked := inputClass(0); checked < inputClassCount; checked++ {
		class := (group.nextClass + checked) % inputClassCount
		switch class {
		case inputMessage:
			if group.messages.len() != 0 {
				return class, true
			}
		case inputProposal:
			if group.proposals.len() != 0 {
				return class, true
			}
		case inputTick:
			if group.ticks != 0 {
				return class, true
			}
		case inputCampaign:
			if group.campaigns != 0 {
				return class, true
			}
		}
	}
	return 0, false
}

func (host *Host) enqueueReadyOutbound(outbound raftmember.OutboundMessage) error {
	if host == nil || host.readyGroup == nil {
		return errors.New("multiraft: outbound message outside Ready ownership")
	}
	return host.enqueueOutbound(host.readyGroup, outbound)
}

func (host *Host) drainAuthorityOutbound(group *groupState) error {
	producer, ok := group.runtime.(authorityOutboundRuntime)
	if !ok {
		return nil
	}
	if pending, ok := group.runtime.(authorityOutboundPendingRuntime); ok && !pending.AuthorityOutboundPending() {
		return nil
	}
	const authorityBytes = raftauthority.CanonicalMessageBytes
	if host.outbox.len() >= host.limits.MaxOutboxItems ||
		int64(authorityBytes) > host.limits.MaxOutboxBytes-host.outboxBytes {
		return ErrOutboxFull
	}
	outbound, ok := producer.DrainAuthorityOutbound()
	if !ok {
		return nil
	}
	if err := host.enqueueOutbound(group, outbound); err != nil {
		return err
	}
	host.wake(group)
	return nil
}

func (host *Host) enqueueOutbound(group *groupState, outbound raftmember.OutboundMessage) error {
	if outbound.Group != group.key || outbound.From != group.memberID ||
		outbound.To == 0 || outbound.To == group.memberID ||
		(outbound.Message == nil && outbound.Authority == nil) ||
		(outbound.Message != nil && outbound.Authority != nil) || outbound.Quiescence.Present() {
		// Quiescence markers are stamped below by the Host, which owns the
		// agreement, never by a Runtime Ready.
		return errors.New("multiraft: runtime returned a mismatched outbound message")
	}
	var (
		size  int
		owned raftmember.OutboundMessage
	)
	if outbound.Authority != nil {
		if outbound.Authority.Request.Group != raftauthorityGroup(group.key) {
			return errors.New("multiraft: runtime returned an authority group mismatch")
		}
		size = raftauthority.CanonicalMessageBytes
	} else {
		if outbound.From != outbound.Message.GetFrom() || outbound.To != outbound.Message.GetTo() {
			return errors.New("multiraft: runtime returned a mismatched outbound message")
		}
		var err error
		size, err = raftmember.MeasureOrdinaryMessage(outbound.Message)
		if err != nil {
			return err
		}
	}
	messageBytes := int64(size)
	if messageBytes > host.limits.MaxOutboxBytes {
		return ErrOutboundBound
	}
	if host.outbox.len() >= host.limits.MaxOutboxItems ||
		messageBytes > host.limits.MaxOutboxBytes-host.outboxBytes {
		return ErrOutboxFull
	}
	if outbound.Authority != nil {
		slot := outbound.AuthoritySlot
		if slot == nil || &slot.Message != outbound.Authority {
			slot = raftauthority.TakeMessage(*outbound.Authority)
		}
		owned = raftmember.OutboundMessage{
			Group: group.key, From: outbound.From, To: outbound.To,
			Authority: &slot.Message, AuthoritySlot: slot,
		}
	} else {
		// MeasureOrdinaryMessage validated the graph above. Limit recycling
		// to the common heartbeat shapes. Bursts use detached clones.
		m := outbound.Message
		var slot *raftmodel.HeartbeatSlot
		var cloned *pb.Message
		if (m.GetType() == pb.MsgHeartbeat || m.GetType() == pb.MsgHeartbeatResp) && (len(m.Context) == 0 || len(m.Context) == 8) {
			for i := range host.beats {
				if host.beats[i] == nil {
					host.beats[i] = new(raftmodel.HeartbeatSlot)
				}
				if cloned = host.beats[i].TryClone(m); cloned != nil {
					slot = host.beats[i]
					break
				}
			}
		}
		if cloned == nil {
			cloned = raftmodel.CloneMessage(m)
		}
		owned = raftmember.OutboundMessage{
			Group: group.key, From: outbound.From, To: outbound.To, Message: cloned,
			Quiescence: host.outboundQuiescence(group, cloned), HeartbeatSlot: slot,
		}
	}
	host.outbox.push(outboundItem{
		message: owned,
		size:    messageBytes,
	})
	host.outboxBytes += messageBytes
	return nil
}

// PopOutbound transfers ownership of the next detached ordinary message to the
// caller. A caller may release a heartbeat slot after its final use.
func (host *Host) PopOutbound() (raftmember.OutboundMessage, bool) {
	if host == nil || host.closed {
		return raftmember.OutboundMessage{}, false
	}
	item, ok := host.outbox.pop()
	if !ok {
		return raftmember.OutboundMessage{}, false
	}
	host.outboxBytes -= item.size
	return item.message, true
}
