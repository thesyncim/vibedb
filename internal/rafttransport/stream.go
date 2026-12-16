package rafttransport

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

var (
	ErrInvalidTransport = errors.New("rafttransport: invalid peer transport configuration")
	ErrBackpressure     = errors.New("rafttransport: ordinary peer queue is full")
	ErrTransportClosed  = errors.New("rafttransport: peer transport is closed")
)

const (
	// StreamRecordHeaderBytes is the fixed unsigned frame-length prefix on one
	// authenticated peer stream.
	StreamRecordHeaderBytes = 4
	// DefaultRetainedFrameBytes keeps ordinary control frames warm without
	// retaining a one-off maximum proposal in every peer or receiver.
	DefaultRetainedFrameBytes = 64 << 10
)

// DelayWaitFunc is the only delay capability used by reconnect and coalescing.
// wake is nil for reconnect delay. A coalescing wait may return early when wake
// becomes readable. Implementations must return when ctx is canceled.
type DelayWaitFunc func(ctx context.Context, delay time.Duration, wake <-chan struct{}) error

// WaitWithTimer is the ordinary production timer implementation. Transport
// core receives it explicitly and never reads wall-clock time by itself.
func WaitWithTimer(ctx context.Context, delay time.Duration, wake <-chan struct{}) error {
	if ctx == nil {
		return ErrInvalidTransport
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-timer.C:
		return nil
	case <-wake:
		return nil
	}
}

// RawPeerDialFunc opens one owned raw stream for node. It must honor ctx. The
// TLS dialer closes every returned connection that fails authentication.
type RawPeerDialFunc func(ctx context.Context, node NodeID) (net.Conn, error)

// RawPeerEndpointDialFunc opens one raw stream using an address from the
// authenticated physical-peer directory.  The node identity is still passed
// separately and must match the TLS leaf certificate.
type RawPeerEndpointDialFunc func(ctx context.Context, node NodeID, endpoint string) (net.Conn, error)

// OrdinaryDialer opens only the ordinary Raft traffic class.
type OrdinaryDialer interface {
	DialOrdinary(ctx context.Context, node NodeID) (PeerConnection, error)
}

// OrdinaryEndpointDialer is optional.  When implemented, transport resolves
// the address from its current physical-peer directory on each reconnect;
// callers that already resolve NodeID externally may keep OrdinaryDialer.
type OrdinaryEndpointDialer interface {
	DialOrdinaryEndpoint(ctx context.Context, node NodeID, endpoint string) (PeerConnection, error)
}

// SnapshotStreamOpener is the separate capability reserved for snapshot data.
// OrdinaryTransport does not accept or call this interface. Deployments can
// give it a separate connector, listener, queue budget, and concurrency limit.
type SnapshotStreamOpener interface {
	OpenSnapshot(ctx context.Context, node NodeID) (PeerConnection, error)
}

// TLSOrdinaryDialer authenticates a raw connector as ordinary Raft traffic.
type TLSOrdinaryDialer struct {
	TLS               *PeerTLS
	Dial              RawPeerDialFunc
	DialEndpoint      RawPeerEndpointDialFunc
	HandshakeDeadline DeadlineFunc
}

func (dialer TLSOrdinaryDialer) DialOrdinary(
	ctx context.Context,
	node NodeID,
) (PeerConnection, error) {
	if ctx == nil || dialer.TLS == nil || dialer.Dial == nil || node == (NodeID{}) {
		return nil, ErrInvalidTransport
	}
	raw, err := dialer.Dial(ctx, node)
	if err != nil {
		if raw != nil {
			_ = raw.Close()
		}
		return nil, err
	}
	if raw == nil {
		return nil, ErrInvalidTransport
	}
	return dialer.TLS.Client(
		ctx, raw, node, TrafficOrdinary, dialer.HandshakeDeadline,
	)
}

// DialOrdinaryEndpoint implements OrdinaryEndpointDialer when the caller
// supplied an address-aware raw connector.  It falls back to the existing
// NodeID resolver so adding a directory does not force a deployment change.
func (dialer TLSOrdinaryDialer) DialOrdinaryEndpoint(
	ctx context.Context,
	node NodeID,
	endpoint string,
) (PeerConnection, error) {
	if dialer.DialEndpoint == nil {
		return dialer.DialOrdinary(ctx, node)
	}
	if ctx == nil || dialer.TLS == nil || node == (NodeID{}) || endpoint == "" {
		return nil, ErrInvalidTransport
	}
	raw, err := dialer.DialEndpoint(ctx, node, endpoint)
	if err != nil {
		if raw != nil {
			_ = raw.Close()
		}
		return nil, err
	}
	if raw == nil {
		return nil, ErrInvalidTransport
	}
	return dialer.TLS.Client(ctx, raw, node, TrafficOrdinary, dialer.HandshakeDeadline)
}

// TLSSnapshotStreamOpener authenticates a distinct raw connector as snapshot
// traffic. It is intentionally not accepted by OrdinaryTransport.
type TLSSnapshotStreamOpener struct {
	TLS               *PeerTLS
	Open              RawPeerDialFunc
	HandshakeDeadline DeadlineFunc
}

func (opener TLSSnapshotStreamOpener) OpenSnapshot(
	ctx context.Context,
	node NodeID,
) (PeerConnection, error) {
	if ctx == nil || opener.TLS == nil || opener.Open == nil || node == (NodeID{}) {
		return nil, ErrInvalidTransport
	}
	raw, err := opener.Open(ctx, node)
	if err != nil {
		if raw != nil {
			_ = raw.Close()
		}
		return nil, err
	}
	if raw == nil {
		return nil, ErrInvalidTransport
	}
	return opener.TLS.Client(
		ctx, raw, node, TrafficSnapshot, opener.HandshakeDeadline,
	)
}

// InboundHandler receives one owned, fully authenticated, and statically
// admitted ordinary frame. The handler may retain Inbound and its Message.
// Storage is reused only after explicit HeartbeatRelease. A nonnil error stops the stream.
type InboundHandler func(ctx context.Context, inbound Inbound) error

// OrdinaryReceiverOptions bounds one long-lived ordinary peer reader.
type OrdinaryReceiverOptions struct {
	Registry           *StaticRegistry
	ReadDeadline       DeadlineFunc
	Handle             InboundHandler
	RetainedFrameBytes int
	// RecycleHeartbeats enables explicit final-owner release via Inbound.HeartbeatRelease.
	RecycleHeartbeats bool
	// OnPeerDisconnect is an optional nonblocking callback invoked when an
	// authenticated inbound peer stream terminates while the local receiver
	// context is still live (EOF, reset, or read deadline timeout).
	OnPeerDisconnect func(NodeID)
}

// OrdinaryReceiver reads current stream records and invokes StaticRegistry
// admission before delivery.
type OrdinaryReceiver struct {
	registry         *StaticRegistry
	readDeadline     DeadlineFunc
	handle           InboundHandler
	heartbeats       *heartbeatPool
	onPeerDisconnect func(NodeID)
	frames           frameBufferPool
	readers          sync.Pool
}

// NewOrdinaryReceiver validates and detaches a receiver profile.
func NewOrdinaryReceiver(options OrdinaryReceiverOptions) (*OrdinaryReceiver, error) {
	retain := options.RetainedFrameBytes
	if retain == 0 {
		retain = DefaultRetainedFrameBytes
	}
	if options.Registry == nil || options.ReadDeadline == nil || options.Handle == nil ||
		retain < FrameHeaderBytes || retain > MaxFrameBytes {
		return nil, ErrInvalidTransport
	}
	var heartbeats *heartbeatPool
	if options.RecycleHeartbeats {
		heartbeats = newHeartbeatPool()
	}
	return &OrdinaryReceiver{heartbeats: heartbeats,
		registry: options.Registry, readDeadline: options.ReadDeadline,
		handle: options.Handle, onPeerDisconnect: options.OnPeerDisconnect,
		frames: frameBufferPool{retain: retain},
	}, nil
}

// ServeTLS authenticates raw as ordinary traffic and serves it until EOF,
// cancellation, or the first invalid frame. It takes ownership of raw.
func (receiver *OrdinaryReceiver) ServeTLS(
	ctx context.Context,
	raw net.Conn,
	peerTLS *PeerTLS,
	handshakeDeadline DeadlineFunc,
) error {
	if receiver == nil || ctx == nil || raw == nil || peerTLS == nil {
		if raw != nil {
			_ = raw.Close()
		}
		return ErrInvalidTransport
	}
	connection, err := peerTLS.Server(
		ctx, raw, TrafficOrdinary, handshakeDeadline,
	)
	if err != nil {
		return err
	}
	return receiver.Serve(ctx, connection)
}

// Serve reads one owned, already authenticated ordinary connection. A clean
// record-boundary EOF returns nil. Every partial record fails closed.
func (receiver *OrdinaryReceiver) Serve(
	ctx context.Context,
	connection PeerConnection,
) error {
	if receiver == nil || ctx == nil || connection == nil {
		if connection != nil {
			_ = connection.Close()
		}
		return ErrInvalidTransport
	}
	identity := connection.PeerIdentity()
	if !validPeerIdentity(identity) || identity.TrustDomain != receiver.registry.TrustDomain() ||
		connection.TrafficClass() != TrafficOrdinary {
		_ = connection.Close()
		return ErrInvalidTransport
	}
	if err := receiver.registry.VerifyPeerConnectionBinding(connection); err != nil &&
		!errors.Is(err, ErrPeerUnauthorized) {
		_ = connection.Close()
		return err
	}
	defer connection.Close()
	if receiver.onPeerDisconnect != nil {
		defer func() {
			if ctx.Err() == nil {
				receiver.onPeerDisconnect(identity.Node)
			}
		}()
	}
	stopCancellation := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stopCancellation()

	reader, ok := receiver.readers.Get().(*bufio.Reader)
	if !ok || reader == nil {
		reader = bufio.NewReaderSize(connection, 4096)
	} else {
		reader.Reset(connection)
	}
	defer func() {
		reader.Reset(nil)
		receiver.readers.Put(reader)
	}()

	var header [StreamRecordHeaderBytes]byte
	// The first frame of every stream is the sender's hello: a ping carrying
	// its boot incarnation.
	hello := true
	for {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		deadline := receiver.readDeadline()
		if deadline.IsZero() {
			return ErrInvalidTransport
		}
		deadlineSet := false
		if reader.Buffered() < StreamRecordHeaderBytes {
			if err := connection.SetReadDeadline(deadline); err != nil {
				return err
			}
			deadlineSet = true
		}
		// A PeerConnection may be held by a pooled service adapter while the
		// control directory rotates a node's certificate. Revalidate the leaf
		// binding for every frame so an already-open stream cannot outlive the
		// committed physical incarnation.
		if err := receiver.registry.VerifyPeerConnectionBinding(connection); err != nil &&
			!errors.Is(err, ErrPeerUnauthorized) {
			return err
		}
		read, err := io.ReadFull(reader, header[:])
		if err != nil {
			if contextErr := context.Cause(ctx); contextErr != nil {
				return contextErr
			}
			if errors.Is(err, io.EOF) && read == 0 {
				return nil
			}
			return fmt.Errorf("%w: stream record header: %w", ErrInvalidFrame, err)
		}
		frameBytes := uint64(binary.BigEndian.Uint32(header[:]))
		if frameBytes < FrameHeaderBytes || frameBytes > MaxFrameBytes {
			return ErrFrameTooLarge
		}
		frameLen := int(frameBytes)
		var (
			inbound   Inbound
			decodeErr error
		)
		if reader.Buffered() >= frameLen {
			// Frame is already resident in bufio.Reader: decode directly without
			// pool checkout or an extra byte copy (DecodeInbound detaches all
			// retained slices before returning).
			frame, peekErr := reader.Peek(frameLen)
			if peekErr != nil {
				if contextErr := context.Cause(ctx); contextErr != nil {
					return contextErr
				}
				return fmt.Errorf("%w: stream record body: %w", ErrInvalidFrame, peekErr)
			}
			if err := receiver.registry.VerifyPeerConnectionBinding(connection); err != nil &&
				!errors.Is(err, ErrPeerUnauthorized) {
				return err
			}
			inbound, decodeErr = receiver.registry.decodeInbound(identity, frame, nil, receiver.heartbeats)
			if _, discardErr := reader.Discard(frameLen); discardErr != nil {
				if contextErr := context.Cause(ctx); contextErr != nil {
					return contextErr
				}
				return fmt.Errorf("%w: stream record body: %w", ErrInvalidFrame, discardErr)
			}
		} else {
			ownedFrame := receiver.frames.get(frameLen)
			frame := ownedFrame.bytes
			if !deadlineSet {
				if err := connection.SetReadDeadline(deadline); err != nil {
					receiver.frames.put(ownedFrame)
					return err
				}
			}
			_, err = io.ReadFull(reader, frame)
			if err != nil {
				receiver.frames.put(ownedFrame)
				if contextErr := context.Cause(ctx); contextErr != nil {
					return contextErr
				}
				return fmt.Errorf("%w: stream record body: %w", ErrInvalidFrame, err)
			}
			// The directory may rotate while a complete frame is arriving. Keep
			// the pre-read binding check so stale peers fail before consuming more
			// traffic, and verify again at the frame boundary before decoding or
			// delivering bytes received during that transition.
			if err := receiver.registry.VerifyPeerConnectionBinding(connection); err != nil &&
				!errors.Is(err, ErrPeerUnauthorized) {
				receiver.frames.put(ownedFrame)
				return err
			}
			inbound, decodeErr = receiver.registry.decodeInbound(identity, frame, nil, receiver.heartbeats)
			receiver.frames.put(ownedFrame)
		}
		if errors.Is(decodeErr, ErrRetiredSourceResponse) {
			continue
		}
		if decodeErr != nil {
			return decodeErr
		}
		if hello {
			if inbound.Ping == 0 {
				return fmt.Errorf("%w: stream does not open with a hello", ErrInvalidFrame)
			}
			hello = false
		}
		if err := receiver.handle(ctx, inbound); err != nil {
			return err
		}
	}
}

type frameBufferPool struct {
	retain int
	pool   sync.Pool
}

type pooledFrameBuffer struct {
	bytes  []byte
	record []byte
	framed bool
	shard  uint8
	next   *pooledFrameBuffer
}

func (buffer *pooledFrameBuffer) ownedCapacity() int {
	if buffer == nil {
		return 0
	}
	if buffer.framed {
		return cap(buffer.record)
	}
	return cap(buffer.bytes)
}

func (pool *frameBufferPool) get(size int) *pooledFrameBuffer {
	if size <= 0 {
		return nil
	}
	var buffer *pooledFrameBuffer
	if pooled := pool.pool.Get(); pooled != nil {
		buffer = pooled.(*pooledFrameBuffer)
	} else {
		buffer = new(pooledFrameBuffer)
	}
	if cap(buffer.bytes) < size {
		allocCap := size
		if pool.retain > 0 && size <= pool.retain {
			allocCap, _, _ = frameBufferCapacity(max(size, 256), pool.retain)
			if allocCap < size {
				allocCap = size
			}
		}
		buffer.bytes = make([]byte, size, allocCap)
	} else {
		buffer.bytes = buffer.bytes[:size]
	}
	return buffer
}

func (pool *frameBufferPool) put(buffer *pooledFrameBuffer) {
	if pool == nil || buffer == nil {
		return
	}
	if cap(buffer.bytes) > pool.retain {
		buffer.bytes = nil
	} else {
		// Frame buffers are pure non-pointer []byte slices overwritten in full
		// by io.ReadFull before decoding, so reslicing to [:0] avoids redundant
		// full-payload memsets.
		buffer.bytes = buffer.bytes[:0]
	}
	pool.pool.Put(buffer)
}

func appendStreamRecord(dst, frame []byte) ([]byte, error) {
	if len(frame) < FrameHeaderBytes || len(frame) > MaxFrameBytes {
		return dst, ErrFrameTooLarge
	}
	if len(dst) > int(^uint(0)>>1)-StreamRecordHeaderBytes-len(frame) {
		return dst, ErrFrameTooLarge
	}
	start := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	binary.BigEndian.PutUint32(dst[start:start+StreamRecordHeaderBytes], uint32(len(frame)))
	dst = append(dst, frame...)
	return dst, nil
}

func writeFull(writer io.Writer, buffer []byte) error {
	for len(buffer) != 0 {
		written, err := writer.Write(buffer)
		if written < 0 || written > len(buffer) {
			return io.ErrShortWrite
		}
		buffer = buffer[written:]
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrNoProgress
		}
	}
	return nil
}
