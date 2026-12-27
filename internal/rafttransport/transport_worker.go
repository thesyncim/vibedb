package rafttransport

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"math"
	"sync"
	"time"
)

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
