package gateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/pgwire"
)

const (
	// DefaultNotifyRingCapacity bounds recent notifications retained in a
	// ClusterNotificationBus ring buffer for inspection and diagnostics.
	DefaultNotifyRingCapacity = 4096
	// DefaultNotifySubscriberBuffer bounds unread notifications queued per local
	// Server subscriber so a slow subscriber never blocks Publish or leaks memory.
	DefaultNotifySubscriberBuffer = 2048
	// DefaultNotifyPeerQueueBuffer bounds outbound notifications queued per peer
	// gateway so an unreachable or stalled peer never blocks other peers or
	// local SQL sessions.
	DefaultNotifyPeerQueueBuffer = 2048
	// DefaultNotifyPeerSendTimeout bounds one remote peer notification batch RPC.
	DefaultNotifyPeerSendTimeout = 2 * time.Second
	// DefaultNotifyMaxBatchEvents caps how many queued notifications are
	// coalesced into a single peer RPC batch while preserving FIFO order.
	DefaultNotifyMaxBatchEvents = 64

	maxNotifyBatchEvents  = DefaultNotifyMaxBatchEvents
	maxNotifyOriginBytes  = 128
	maxNotifyChannelBytes = 1024
	// Header: 8-byte discriminator + 4-byte body length.
	notifyWireHeaderBytes = 12
	// Body per-event fixed overhead: 4-byte PID + 2-byte originLen + 2-byte
	// channelLen + 2-byte payloadLen = 10 bytes.
	maxNotifyBatchBodyBytes = 2 + maxNotifyBatchEvents*(10+maxNotifyOriginBytes+maxNotifyChannelBytes+pgwire.MaxNotifyPayloadBytes)
)

// ClusterNotifyWireDiscriminator is the 8-byte binary protocol discriminator
// for cross-gateway NOTIFY batch fanout over authenticated gateway-control
// connections.
var ClusterNotifyWireDiscriminator = [8]byte{'V', 'B', 'D', 'N', 'O', 'T', 'I', 1}

var clusterNotifyAckFrame = [8]byte{'V', 'B', 'D', 'N', 'A', 'C', 'K', 1}

var (
	// ErrNotificationBusClosed is returned when publishing or delivering to a
	// closed ClusterNotificationBus.
	ErrNotificationBusClosed = errors.New("gateway: cluster notification bus closed")
	// ErrInvalidNotification is returned when a notification event violates
	// PostgreSQL channel/payload bounds or UTF-8 / NUL invariants.
	ErrInvalidNotification = errors.New("gateway: invalid cluster notification")
	// ErrNotificationWireCorrupt is returned when a peer notification wire frame
	// or acknowledgement is malformed, truncated, or exceeds protocol bounds.
	ErrNotificationWireCorrupt = errors.New("gateway: invalid cluster notification wire frame")
)

// NotificationPeerTransport delivers committed notification batches from one
// gateway's ClusterNotificationBus to remote peer gateways over an
// authenticated transport (such as mTLS TrafficGatewayControl).
type NotificationPeerTransport interface {
	// PeerIDs returns the identifiers of remote peer gateways (excluding the
	// local gateway) that should receive forwarded notifications.
	PeerIDs() []string
	// SendBatch delivers one non-empty FIFO batch of notifications to peerID.
	SendBatch(ctx context.Context, peerID string, batch []pgwire.NotificationEvent) error
}

// ClusterNotificationBusOptions configures a ClusterNotificationBus.
type ClusterNotificationBusOptions struct {
	// MaxRingEntries bounds recent notifications retained in the in-memory ring.
	// Zero selects DefaultNotifyRingCapacity.
	MaxRingEntries int
	// SubscriberBuffer bounds pending events per local subscriber.
	// Zero selects DefaultNotifySubscriberBuffer.
	SubscriberBuffer int
	// PeerQueueBuffer bounds outbound pending events per remote peer gateway.
	// Zero selects DefaultNotifyPeerQueueBuffer.
	PeerQueueBuffer int
	// PeerSendTimeout bounds each remote peer SendBatch call.
	// Zero selects DefaultNotifyPeerSendTimeout.
	PeerSendTimeout time.Duration
	// MaxBatchEvents bounds events coalesced per SendBatch call (at most 64).
	// Zero selects DefaultNotifyMaxBatchEvents.
	MaxBatchEvents int
	// PeerTransport optionally fans out locally published notifications to
	// remote peer gateways. When nil, the bus delivers to local subscribers
	// only (for example, multiple PostgreSQLBackend instances sharing one bus
	// in-process).
	PeerTransport NotificationPeerTransport
	// OnPeerError optionally observes asynchronous remote peer delivery errors.
	OnPeerError func(peerID string, err error)
}

// ClusterNotificationRecord pairs a monotonic bus sequence number with one
// validated notification event retained in the bounded ring.
type ClusterNotificationRecord struct {
	Seq   uint64
	Event pgwire.NotificationEvent
}

// ClusterNotificationStats is a point-in-time snapshot of ClusterNotificationBus
// counters and live worker counts.
type ClusterNotificationStats struct {
	PublishedLocal    uint64
	DeliveredRemote   uint64
	DispatchedLocal   uint64
	DroppedLocal      uint64
	ForwardedPeer     uint64
	DroppedPeer       uint64
	PeerSendErrors    uint64
	ActiveSubscribers int
	ActivePeerWorkers int
	RingLen           int
}

type busSubscriber struct {
	id      uint64
	handler func(pgwire.NotificationEvent)
	ch      chan pgwire.NotificationEvent
	stop    chan struct{}
	done    chan struct{}
	once    sync.Once
}

type peerRelay struct {
	peerID    string
	lastEpoch uint32
	ch        chan pgwire.NotificationEvent
	stop      chan struct{}
	done      chan struct{}
	once      sync.Once
}

// ClusterNotificationBus is a bounded, race-free pgwire.NotificationBroker that
// distributes committed LISTEN/NOTIFY and pg_notify() events across multiple
// gateways in a cluster.
//
// It supports both:
//   - Shared in-process multi-gateway deployments (multiple pgwire.Server /
//     gateway.PostgreSQLBackend instances sharing one ClusterNotificationBus),
//   - Multi-process RF3 clusters where each gateway owns a ClusterNotificationBus
//     configured with a NotificationPeerTransport over authenticated peer
//     connections, receiving remote batches via DeliverRemote / DeliverRemoteBatch.
//
// Call Close to stop all background relay goroutines cleanly with zero leaks.
type ClusterNotificationBus struct {
	maxRing         int
	subBuf          int
	peerBuf         int
	peerSendTimeout time.Duration
	maxBatch        int
	peerTransport   NotificationPeerTransport
	onPeerError     func(peerID string, err error)

	ctx       context.Context
	cancel    context.CancelFunc
	closeOnce sync.Once
	wg        sync.WaitGroup

	mu              sync.Mutex
	closed          bool
	nextSubID       uint64
	subs            []*busSubscriber
	peerIdx         bytemap.Table[uint32]
	peers           []*peerRelay
	peerEpoch       uint32
	ring            []ClusterNotificationRecord
	ringHead        int
	ringLen         int
	nextSeq         uint64
	publishedLocal  uint64
	deliveredRemote uint64
	dispatchedLocal uint64
	droppedLocal    uint64
	forwardedPeer   uint64
	droppedPeer     uint64
	peerSendErrors  uint64
}

var _ pgwire.NotificationBroker = (*ClusterNotificationBus)(nil)

// NewClusterNotificationBus constructs a bounded ClusterNotificationBus.
func NewClusterNotificationBus(opts ClusterNotificationBusOptions) *ClusterNotificationBus {
	maxRing := opts.MaxRingEntries
	if maxRing <= 0 {
		maxRing = DefaultNotifyRingCapacity
	}
	subBuf := opts.SubscriberBuffer
	if subBuf <= 0 {
		subBuf = DefaultNotifySubscriberBuffer
	}
	peerBuf := opts.PeerQueueBuffer
	if peerBuf <= 0 {
		peerBuf = DefaultNotifyPeerQueueBuffer
	}
	sendTimeout := opts.PeerSendTimeout
	if sendTimeout <= 0 {
		sendTimeout = DefaultNotifyPeerSendTimeout
	}
	maxBatch := opts.MaxBatchEvents
	if maxBatch <= 0 {
		maxBatch = DefaultNotifyMaxBatchEvents
	} else if maxBatch > maxNotifyBatchEvents {
		maxBatch = maxNotifyBatchEvents
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &ClusterNotificationBus{
		maxRing:         maxRing,
		subBuf:          subBuf,
		peerBuf:         peerBuf,
		peerSendTimeout: sendTimeout,
		maxBatch:        maxBatch,
		peerTransport:   opts.PeerTransport,
		onPeerError:     opts.OnPeerError,
		ctx:             ctx,
		cancel:          cancel,
		ring:            make([]ClusterNotificationRecord, maxRing),
	}
}

func validateNotificationEvent(ev pgwire.NotificationEvent) error {
	if len(ev.Origin) > maxNotifyOriginBytes {
		return fmt.Errorf("%w: origin exceeds %d bytes", ErrInvalidNotification, maxNotifyOriginBytes)
	}
	if strings.IndexByte(ev.Origin, 0) >= 0 || !utf8.ValidString(ev.Origin) {
		return fmt.Errorf("%w: origin must be valid UTF-8 without NUL", ErrInvalidNotification)
	}
	if ev.Channel == "" {
		return fmt.Errorf("%w: channel name cannot be empty", ErrInvalidNotification)
	}
	if len(ev.Channel) > maxNotifyChannelBytes {
		return fmt.Errorf("%w: channel name exceeds %d bytes", ErrInvalidNotification, maxNotifyChannelBytes)
	}
	if !utf8.ValidString(ev.Channel) || strings.IndexByte(ev.Channel, 0) >= 0 {
		return fmt.Errorf("%w: channel name must be valid UTF-8 without NUL", ErrInvalidNotification)
	}
	if len(ev.Payload) > pgwire.MaxNotifyPayloadBytes {
		return fmt.Errorf("%w: payload string too long (%d > %d)", ErrInvalidNotification, len(ev.Payload), pgwire.MaxNotifyPayloadBytes)
	}
	if !utf8.ValidString(ev.Payload) || strings.IndexByte(ev.Payload, 0) >= 0 {
		return fmt.Errorf("%w: payload must be valid UTF-8 without NUL", ErrInvalidNotification)
	}
	return nil
}

func cloneNotificationEvent(ev pgwire.NotificationEvent) pgwire.NotificationEvent {
	return pgwire.NotificationEvent{
		Origin:  strings.Clone(ev.Origin),
		PID:     ev.PID,
		Channel: strings.Clone(ev.Channel),
		Payload: strings.Clone(ev.Payload),
	}
}

// Publish implements pgwire.NotificationBroker. It validates event, records it
// in the bounded ring, dispatches to local subscribers (non-blocking), and
// enqueues it for asynchronous FIFO fanout to remote peers when a PeerTransport
// is configured.
func (b *ClusterNotificationBus) Publish(ctx context.Context, event pgwire.NotificationEvent) error {
	if b == nil {
		return ErrNotificationBusClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if err := validateNotificationEvent(event); err != nil {
		return err
	}
	ev := cloneNotificationEvent(event)

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrNotificationBusClosed
	}
	b.publishedLocal++
	b.appendRingLocked(ev)
	b.dispatchLocalLocked(ev)
	transport := b.peerTransport
	b.mu.Unlock()

	if transport != nil {
		b.enqueuePeers(transport.PeerIDs(), ev)
	}
	return nil
}

// DeliverRemote ingests one notification received from a remote peer gateway
// and dispatches it to local subscribers only (never re-forwarding to peers).
func (b *ClusterNotificationBus) DeliverRemote(event pgwire.NotificationEvent) error {
	return b.DeliverRemoteBatch([]pgwire.NotificationEvent{event})
}

// DeliverRemoteBatch validates and ingests a FIFO batch of notifications
// received from a remote peer gateway, dispatching them only to local
// subscribers (never re-forwarding to remote peers).
func (b *ClusterNotificationBus) DeliverRemoteBatch(events []pgwire.NotificationEvent) error {
	if b == nil {
		return ErrNotificationBusClosed
	}
	if len(events) == 0 {
		return nil
	}
	cloned := make([]pgwire.NotificationEvent, len(events))
	for i, ev := range events {
		if err := validateNotificationEvent(ev); err != nil {
			return err
		}
		cloned[i] = cloneNotificationEvent(ev)
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrNotificationBusClosed
	}
	for _, ev := range cloned {
		b.deliveredRemote++
		b.appendRingLocked(ev)
		b.dispatchLocalLocked(ev)
	}
	b.mu.Unlock()
	return nil
}

// Subscribe implements pgwire.NotificationBroker. The returned unsubscribe
// function is idempotent and waits for the subscriber's relay goroutine to exit.
func (b *ClusterNotificationBus) Subscribe(handler func(pgwire.NotificationEvent)) (unsubscribe func()) {
	if b == nil || handler == nil {
		return func() {}
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return func() {}
	}
	b.nextSubID++
	sub := &busSubscriber{
		id:      b.nextSubID,
		handler: handler,
		ch:      make(chan pgwire.NotificationEvent, b.subBuf),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	b.subs = append(b.subs, sub)
	b.wg.Add(1)
	go b.runSubscriber(sub)
	b.mu.Unlock()

	return func() {
		b.unsubscribe(sub)
	}
}

func (b *ClusterNotificationBus) unsubscribe(sub *busSubscriber) {
	b.mu.Lock()
	for i, existing := range b.subs {
		if existing == sub {
			last := len(b.subs) - 1
			b.subs[i] = b.subs[last]
			b.subs[last] = nil
			b.subs = b.subs[:last]
			break
		}
	}
	b.mu.Unlock()
	sub.once.Do(func() { close(sub.stop) })
	<-sub.done
}

func (b *ClusterNotificationBus) runSubscriber(sub *busSubscriber) {
	defer b.wg.Done()
	defer close(sub.done)
	for {
		select {
		case <-sub.stop:
			return
		case ev := <-sub.ch:
			select {
			case <-sub.stop:
				return
			default:
			}
			sub.handler(ev)
		}
	}
}

func (b *ClusterNotificationBus) appendRingLocked(ev pgwire.NotificationEvent) {
	b.nextSeq++
	idx := (b.ringHead + b.ringLen) % b.maxRing
	if b.ringLen == b.maxRing {
		b.ringHead = (b.ringHead + 1) % b.maxRing
	} else {
		b.ringLen++
	}
	b.ring[idx] = ClusterNotificationRecord{
		Seq:   b.nextSeq,
		Event: ev,
	}
}

func (b *ClusterNotificationBus) dispatchLocalLocked(ev pgwire.NotificationEvent) {
	for _, sub := range b.subs {
		select {
		case sub.ch <- ev:
			b.dispatchedLocal++
		default:
			b.droppedLocal++
		}
	}
}

func (b *ClusterNotificationBus) enqueuePeers(peerIDs []string, ev pgwire.NotificationEvent) {
	var removed []*peerRelay
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.peerEpoch++
	if b.peerEpoch == 0 {
		for _, pr := range b.peers {
			pr.lastEpoch = 0
		}
		b.peerEpoch = 1
	}
	epoch := b.peerEpoch
	for _, peerID := range peerIDs {
		if peerID == "" {
			continue
		}
		var pr *peerRelay
		if idx, ok := b.peerIdx.GetString(peerID); ok {
			pr = b.peers[idx]
			if pr.lastEpoch == epoch {
				continue
			}
		} else {
			pr = &peerRelay{
				peerID: peerID,
				ch:     make(chan pgwire.NotificationEvent, b.peerBuf),
				stop:   make(chan struct{}),
				done:   make(chan struct{}),
			}
			idx = uint32(len(b.peers))
			b.peers = append(b.peers, pr)
			b.peerIdx.PutString(peerID, idx)
			b.wg.Add(1)
			go b.runPeerRelay(pr)
		}
		pr.lastEpoch = epoch
		select {
		case pr.ch <- ev:
			b.forwardedPeer++
		default:
			b.droppedPeer++
		}
	}
	for i := len(b.peers) - 1; i >= 0; i-- {
		pr := b.peers[i]
		if pr.lastEpoch == epoch {
			continue
		}
		b.peerIdx.DeleteString(pr.peerID)
		last := len(b.peers) - 1
		if i != last {
			moved := b.peers[last]
			b.peers[i] = moved
			b.peerIdx.PutString(moved.peerID, uint32(i))
		}
		b.peers[last] = nil
		b.peers = b.peers[:last]
		removed = append(removed, pr)
	}
	b.mu.Unlock()

	for _, pr := range removed {
		pr.once.Do(func() { close(pr.stop) })
	}
}

func (b *ClusterNotificationBus) runPeerRelay(pr *peerRelay) {
	defer b.wg.Done()
	defer close(pr.done)
	batch := make([]pgwire.NotificationEvent, 0, b.maxBatch)
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-pr.stop:
			return
		case first := <-pr.ch:
			if b.ctx.Err() != nil {
				return
			}
			select {
			case <-pr.stop:
				return
			default:
			}
			batch = append(batch[:0], first)
		drain:
			for len(batch) < b.maxBatch {
				select {
				case ev := <-pr.ch:
					batch = append(batch, ev)
				default:
					break drain
				}
			}
			sendCtx, cancel := context.WithTimeout(b.ctx, b.peerSendTimeout)
			err := b.peerTransport.SendBatch(sendCtx, pr.peerID, batch)
			cancel()
			if err != nil && b.ctx.Err() == nil {
				b.mu.Lock()
				b.peerSendErrors++
				b.mu.Unlock()
				if b.onPeerError != nil {
					b.onPeerError(pr.peerID, err)
				}
			}
			clear(batch)
			batch = batch[:0]
		}
	}
}

// Recent returns up to limit most recent notification records retained in the
// bounded ring in chronological (oldest-to-newest) order. If limit <= 0, all
// retained records are returned.
func (b *ClusterNotificationBus) Recent(limit int) []ClusterNotificationRecord {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ringLen == 0 {
		return nil
	}
	count := b.ringLen
	if limit > 0 && limit < count {
		count = limit
	}
	start := (b.ringHead + (b.ringLen - count)) % b.maxRing
	out := make([]ClusterNotificationRecord, count)
	for i := range count {
		out[i] = b.ring[(start+i)%b.maxRing]
	}
	return out
}

// Stats returns a point-in-time snapshot of bus counters and active workers.
func (b *ClusterNotificationBus) Stats() ClusterNotificationStats {
	if b == nil {
		return ClusterNotificationStats{}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return ClusterNotificationStats{
		PublishedLocal:    b.publishedLocal,
		DeliveredRemote:   b.deliveredRemote,
		DispatchedLocal:   b.dispatchedLocal,
		DroppedLocal:      b.droppedLocal,
		ForwardedPeer:     b.forwardedPeer,
		DroppedPeer:       b.droppedPeer,
		PeerSendErrors:    b.peerSendErrors,
		ActiveSubscribers: len(b.subs),
		ActivePeerWorkers: len(b.peers),
		RingLen:           b.ringLen,
	}
}

// Close stops all subscriber and peer relay goroutines and waits for them to
// exit. It is safe to call Close multiple times or concurrently.
func (b *ClusterNotificationBus) Close() error {
	if b == nil {
		return nil
	}
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.closed = true
		subs := make([]*busSubscriber, len(b.subs))
		copy(subs, b.subs)
		clear(b.subs)
		b.subs = b.subs[:0]
		peers := make([]*peerRelay, len(b.peers))
		copy(peers, b.peers)
		clear(b.peers)
		b.peers = b.peers[:0]
		b.peerIdx.Reset()
		b.mu.Unlock()

		b.cancel()
		for _, sub := range subs {
			sub.once.Do(func() { close(sub.stop) })
		}
		for _, pr := range peers {
			pr.once.Do(func() { close(pr.stop) })
		}
		b.wg.Wait()
	})
	return nil
}

// EncodeNotificationBatch encodes 1..64 validated notification events into a
// canonical byte-native wire frame prefixed by ClusterNotifyWireDiscriminator.
func EncodeNotificationBatch(events []pgwire.NotificationEvent) ([]byte, error) {
	if len(events) == 0 || len(events) > maxNotifyBatchEvents {
		return nil, fmt.Errorf("%w: batch event count %d out of range [1,%d]", ErrNotificationWireCorrupt, len(events), maxNotifyBatchEvents)
	}
	bodyLen := 2
	for _, ev := range events {
		if err := validateNotificationEvent(ev); err != nil {
			return nil, err
		}
		bodyLen += 10 + len(ev.Origin) + len(ev.Channel) + len(ev.Payload)
	}
	if bodyLen > maxNotifyBatchBodyBytes {
		return nil, fmt.Errorf("%w: batch body size %d exceeds bound", ErrNotificationWireCorrupt, bodyLen)
	}
	frame := make([]byte, 0, notifyWireHeaderBytes+bodyLen)
	frame = append(frame, ClusterNotifyWireDiscriminator[:]...)
	frame = binary.BigEndian.AppendUint32(frame, uint32(bodyLen))
	frame = binary.BigEndian.AppendUint16(frame, uint16(len(events)))
	for _, ev := range events {
		frame = binary.BigEndian.AppendUint32(frame, uint32(ev.PID))
		frame = binary.BigEndian.AppendUint16(frame, uint16(len(ev.Origin)))
		frame = append(frame, ev.Origin...)
		frame = binary.BigEndian.AppendUint16(frame, uint16(len(ev.Channel)))
		frame = append(frame, ev.Channel...)
		frame = binary.BigEndian.AppendUint16(frame, uint16(len(ev.Payload)))
		frame = append(frame, ev.Payload...)
	}
	return frame, nil
}

// DecodeNotificationBatch decodes and strictly validates a canonical wire frame
// produced by EncodeNotificationBatch.
func DecodeNotificationBatch(frame []byte) ([]pgwire.NotificationEvent, error) {
	if len(frame) < notifyWireHeaderBytes {
		return nil, fmt.Errorf("%w: truncated header", ErrNotificationWireCorrupt)
	}
	if !bytes.Equal(frame[:8], ClusterNotifyWireDiscriminator[:]) {
		return nil, fmt.Errorf("%w: invalid discriminator", ErrNotificationWireCorrupt)
	}
	bodyLen := binary.BigEndian.Uint32(frame[8:12])
	if bodyLen < 2 || bodyLen > maxNotifyBatchBodyBytes {
		return nil, fmt.Errorf("%w: invalid body length %d", ErrNotificationWireCorrupt, bodyLen)
	}
	if uint64(len(frame)) != uint64(notifyWireHeaderBytes)+uint64(bodyLen) {
		return nil, fmt.Errorf("%w: frame length mismatch", ErrNotificationWireCorrupt)
	}
	return decodeNotificationBatchBody(frame[notifyWireHeaderBytes:])
}

func decodeNotificationBatchBody(body []byte) ([]pgwire.NotificationEvent, error) {
	if len(body) < 2 {
		return nil, fmt.Errorf("%w: truncated body", ErrNotificationWireCorrupt)
	}
	count := int(binary.BigEndian.Uint16(body[0:2]))
	if count == 0 || count > maxNotifyBatchEvents {
		return nil, fmt.Errorf("%w: invalid batch count %d", ErrNotificationWireCorrupt, count)
	}
	pos := 2
	events := make([]pgwire.NotificationEvent, count)
	for i := range count {
		if pos+4 > len(body) {
			return nil, fmt.Errorf("%w: truncated event PID", ErrNotificationWireCorrupt)
		}
		pid := int32(binary.BigEndian.Uint32(body[pos : pos+4]))
		pos += 4

		readStr := func(maxLen int) (string, error) {
			if pos+2 > len(body) {
				return "", fmt.Errorf("%w: truncated string length", ErrNotificationWireCorrupt)
			}
			n := int(binary.BigEndian.Uint16(body[pos : pos+2]))
			pos += 2
			if n > maxLen || pos+n > len(body) {
				return "", fmt.Errorf("%w: string length %d out of bounds", ErrNotificationWireCorrupt, n)
			}
			s := string(body[pos : pos+n])
			pos += n
			return s, nil
		}
		origin, err := readStr(maxNotifyOriginBytes)
		if err != nil {
			return nil, err
		}
		channel, err := readStr(maxNotifyChannelBytes)
		if err != nil {
			return nil, err
		}
		payload, err := readStr(pgwire.MaxNotifyPayloadBytes)
		if err != nil {
			return nil, err
		}
		ev := pgwire.NotificationEvent{
			Origin:  origin,
			PID:     pid,
			Channel: channel,
			Payload: payload,
		}
		if err := validateNotificationEvent(ev); err != nil {
			return nil, err
		}
		events[i] = ev
	}
	if pos != len(body) {
		return nil, fmt.Errorf("%w: trailing bytes in notification batch", ErrNotificationWireCorrupt)
	}
	return events, nil
}

// WriteNotificationBatch writes a canonical binary notification batch frame to w.
func WriteNotificationBatch(w io.Writer, events []pgwire.NotificationEvent) error {
	if w == nil {
		return ErrNotificationWireCorrupt
	}
	frame, err := EncodeNotificationBatch(events)
	if err != nil {
		return err
	}
	n, err := w.Write(frame)
	if err != nil {
		return err
	}
	if n != len(frame) {
		return io.ErrShortWrite
	}
	return nil
}

// ReadNotificationBatch reads and strictly validates one canonical binary
// notification batch frame from r.
func ReadNotificationBatch(r io.Reader) ([]pgwire.NotificationEvent, error) {
	if r == nil {
		return nil, ErrNotificationWireCorrupt
	}
	var hdr [notifyWireHeaderBytes]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	if !bytes.Equal(hdr[:8], ClusterNotifyWireDiscriminator[:]) {
		return nil, fmt.Errorf("%w: invalid discriminator", ErrNotificationWireCorrupt)
	}
	bodyLen := binary.BigEndian.Uint32(hdr[8:12])
	if bodyLen < 2 || bodyLen > maxNotifyBatchBodyBytes {
		return nil, fmt.Errorf("%w: invalid body length %d", ErrNotificationWireCorrupt, bodyLen)
	}
	body := make([]byte, bodyLen)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	return decodeNotificationBatchBody(body)
}

// WriteNotificationAck writes the canonical 8-byte notification batch ACK frame.
func WriteNotificationAck(w io.Writer) error {
	if w == nil {
		return ErrNotificationWireCorrupt
	}
	n, err := w.Write(clusterNotifyAckFrame[:])
	if err != nil {
		return err
	}
	if n != len(clusterNotifyAckFrame) {
		return io.ErrShortWrite
	}
	return nil
}

// ReadNotificationAck reads and verifies the canonical 8-byte notification batch ACK.
func ReadNotificationAck(r io.Reader) error {
	if r == nil {
		return ErrNotificationWireCorrupt
	}
	var ack [len(clusterNotifyAckFrame)]byte
	if _, err := io.ReadFull(r, ack[:]); err != nil {
		return err
	}
	if !bytes.Equal(ack[:], clusterNotifyAckFrame[:]) {
		return fmt.Errorf("%w: invalid notification ACK", ErrNotificationWireCorrupt)
	}
	return nil
}
