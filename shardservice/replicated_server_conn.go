package shardservice

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/bufpoison"
	"github.com/thesyncim/vibedb/internal/netpoll"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func (server *ReplicatedServer) ServeLoopbackDevelopment(
	ctx context.Context,
	listener net.Listener,
	maxConnections int,
) error {
	if server == nil || server.owner == nil || ctx == nil || listener == nil ||
		maxConnections <= 0 || maxConnections > AbsoluteMaxReplicatedConnections ||
		!replicatedLoopbackListener(listener) ||
		!server.state.CompareAndSwap(replicatedServerReady, replicatedServerRunning) {
		return ErrReplicatedWire
	}
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })
	defer stop()
	defer server.state.Store(replicatedServerClosed)
	defer server.CloseSQLCursors()
	if context.Cause(ctx) != nil {
		_ = listener.Close()
	}

	slots := make(chan struct{}, maxConnections)
	var connections sync.WaitGroup
	defer func() {
		_ = listener.Close()
		connections.Wait()
	}()
	for {
		connection, err := listener.Accept()
		if err != nil {
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			return err
		}
		select {
		case slots <- struct{}{}:
			server.accepted.Add(1)
			server.active.Add(1)
			connections.Add(1)
			go func(connection net.Conn) {
				defer connections.Done()
				defer func() {
					<-slots
					server.active.Add(^uint64(0))
				}()
				defer connection.Close()
				if err := server.ServeReplicatedConn(ctx, connection); err != nil &&
					context.Cause(ctx) == nil {
					server.failed.Add(1)
				}
			}(connection)
		default:
			server.rejected.Add(1)
			_ = connection.Close()
		}
	}
}

func replicatedLoopbackListener(listener net.Listener) bool {
	address, ok := listener.Addr().(*net.TCPAddr)
	return ok && address.IP != nil && address.IP.IsLoopback()
}

// Stats returns listener counters without touching the Owner lane.

func (server *ReplicatedServer) ServeReplicatedConn(
	ctx context.Context,
	conn net.Conn,
) error {
	return server.serveReplicatedConn(ctx, conn, rafttransport.NodeID{}, false, serviceauthz.AuthenticatedPeer{})
}

const replicatedServerReadBufferBytes = 32 << 10

func (server *ReplicatedServer) serveReplicatedConn(
	ctx context.Context,
	conn net.Conn,
	peer rafttransport.NodeID,
	authenticated bool,
	directoryPeer serviceauthz.AuthenticatedPeer,
) error {
	if server == nil || server.owner == nil || ctx == nil || conn == nil ||
		server.requestTimeout <= 0 || server.frames.limit <= 0 {
		return ErrReplicatedWire
	}
	// Wrap only plain TCP/Unix connections; TLS and net.Pipe pass through unchanged.
	conn = netpoll.WrapAdaptivePollConn(conn)
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	// One encoder, one reusable read buffer, and one buffered reader serve the
	// whole stream: every request coalesces header+body TLS reads into the
	// connection's read buffer (detaching ownership-transferred proposal
	// commands) and every response reuses one arena.
	var enc FrameEncoder
	readBufPtr := replicatedReadScratchPool.Get().(*[]byte)
	readBuf := (*readBufPtr)[:0]
	defer func() {
		if cap(readBuf) > 0 && cap(readBuf) <= replicatedReadScratchMaxPoolCap {
			clear(readBuf[:cap(readBuf)])
			*readBufPtr = readBuf[:0]
			replicatedReadScratchPool.Put(readBufPtr)
		} else if orig := *readBufPtr; cap(orig) > 0 && cap(orig) <= replicatedReadScratchMaxPoolCap {
			clear(orig[:cap(orig)])
			*readBufPtr = orig[:0]
			replicatedReadScratchPool.Put(readBufPtr)
		}
	}()
	reader := bufio.NewReaderSize(conn, replicatedServerReadBufferBytes)
	if err := conn.SetReadDeadline(time.Now().Add(server.requestTimeout)); err != nil {
		return err
	}
	peeked, peekErr := reader.Peek(1)
	if peekErr != nil {
		if errors.Is(peekErr, io.EOF) {
			return nil
		}
		return peekErr
	}
	if isReplicatedMuxRequestTag(peeked[0]) {
		return server.serveReplicatedMuxConn(ctx, conn, reader, peer, authenticated, directoryPeer)
	}
	for {
		err := server.serveReplicatedRequestAuthorizedReader(ctx, conn, reader, peer, authenticated, directoryPeer, &enc, &readBuf)
		if err != nil {
			if errors.Is(err, errFrameBudget) {
				server.frameRejected.Add(1)
			}
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

func (server *ReplicatedServer) serveReplicatedRequest(
	ctx context.Context,
	conn net.Conn,

) error {
	var enc FrameEncoder
	return server.serveReplicatedRequestAuthorizedReader(ctx, conn, conn, rafttransport.NodeID{}, false,
		serviceauthz.AuthenticatedPeer{}, &enc, nil)
}

func (server *ReplicatedServer) serveReplicatedRequestAuthorized(
	ctx context.Context,
	conn net.Conn,
	peer rafttransport.NodeID,
	authenticated bool,
	directoryPeer serviceauthz.AuthenticatedPeer,
	enc *FrameEncoder,
) error {
	return server.serveReplicatedRequestAuthorizedReader(ctx, conn, conn, peer, authenticated, directoryPeer, enc, nil)
}

func (server *ReplicatedServer) serveReplicatedRequestAuthorizedReader(
	ctx context.Context,
	conn net.Conn,
	reader io.Reader,
	peer rafttransport.NodeID,
	authenticated bool,
	directoryPeer serviceauthz.AuthenticatedPeer,
	enc *FrameEncoder,
	readBuf *[]byte,
) error {
	requestCtx, cancel := context.WithTimeout(ctx, server.requestTimeout)
	defer cancel()
	deadline, _ := requestCtx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return err
	}
	var scratch []byte
	if readBuf != nil {
		scratch = *readBuf
	}
	var request ReplicatedRequest
	body, _, charged, err := decodeReplicatedRequestIntoValue(reader, &server.frames, scratch, readBuf != nil, &request)
	if errors.Is(err, errFrameBudget) {
		// The refused body was discarded unparsed; answer it and keep serving.
		server.frameRejected.Add(1)
		return enc.EncodeReplicatedResponse(conn, &ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalFrameBudget,
		})
	}
	if err != nil {
		if readBuf != nil && len(body) > 0 {
			clear(body)
			if cap(body) <= maxFrameArenaBytes {
				*readBuf = body[:0]
			}
		}
		return err
	}
	defer server.frames.release(charged)
	if readBuf != nil {
		defer func() {
			clear(body)
			bufpoison.Fill(body[:len(body):len(body)])
			if cap(body) <= maxFrameArenaBytes {
				*readBuf = body[:0]
			}
		}()
	}
	if authenticated {
		directory := server.directory.Load()
		if server.serviceDirectoryRequired.Load() && directory == nil {
			// A mandatory committed gate may still be installing during startup.
			// This is an authenticated, no-state availability response: callers may
			// probe another physical source, while an installed gate that rejects the
			// peer remains an explicit Unauthorized response below.
			return enc.EncodeReplicatedResponse(conn, &ReplicatedResponse{
				Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
			})
		}
		if directory != nil {
			if !server.authorizeReplicatedPeerWithDirectoryRefresh(requestCtx, directoryPeer, &request) {
				return enc.EncodeReplicatedResponse(conn, &ReplicatedResponse{
					Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnauthorized,
				})
			}
		} else if !server.authorizeReplicated(peer, &request) {
			return enc.EncodeReplicatedResponse(conn, &ReplicatedResponse{
				Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnauthorized,
			})
		}
	}
	response := server.executeReplicatedAuthenticated(requestCtx, &request, authenticated)
	if response.readLease != nil {
		defer response.readLease.Release()
	}
	return enc.EncodeReplicatedResponse(conn, response)
}

func (server *ReplicatedServer) authorizeReplicated(
	peer rafttransport.NodeID,
	request *ReplicatedRequest,
) bool {
	if server == nil || server.authorization == nil || request == nil ||
		peer == (rafttransport.NodeID{}) {
		return false
	}
	generation := request.Authority.Generation
	if serviceauthz.CheckAndAudit(server.authorization, server.audit, peer, generation,
		serviceauthz.CapabilityDelegate) != serviceauthz.DecisionAllow {
		return false
	}
	if request.Capability == serviceauthz.CapabilityRequestLedger &&
		request.Authority.Node != peer {
		// Internal ledger control is never a twice-forwarded capability. The
		// authenticated gateway service exercises its own narrow authority while
		// the end-user issuer remains sealed inside the inner Head.
		return false
	}
	return serviceauthz.CheckAndAudit(server.authorization, server.audit,
		request.Authority.Node, generation, request.Capability) == serviceauthz.DecisionAllow
}

// authorizeReplicatedPeer consumes the verified TLS leaf binding when a
// committed service directory is installed. The dynamic gate replaces only
// the authenticated service Delegate lookup; forwarded user authority still
// goes through the unchanged static Policy gate below.

func (server *ReplicatedServer) authorizeReplicatedPeerWithDirectory(
	directory *serviceauthz.ServiceDirectoryGate,
	peer serviceauthz.AuthenticatedPeer,
	request *ReplicatedRequest,
) bool {
	if server == nil || request == nil || !peer.Valid() || server.authorization == nil {
		return false
	}
	if directory == nil {
		return server.authorizeReplicated(peer.Identity.Node, request)
	}
	scope, scoped := FrontendContinuationScopeForReplicatedRequest(request)
	if scoped && request.Continuation != nil {
		var scopeOK bool
		scope, scopeOK = FrontendContinuationScopeForReplicatedRequestWithProtocol(request,
			request.Continuation.Scope.Protocol)
		if !scopeOK {
			return false
		}
	}
	if request.Continuation != nil {
		if !scoped || directory.CheckFrontendContinuation(peer, request.Authority.Generation,
			*request.Continuation, scope) != serviceauthz.DecisionAllow {
			return false
		}
		if scope.Action != serviceauthz.FrontendActionForwardedData {
			return directory.CheckInternalFrontendContinuation(peer, request.Authority,
				*request.Continuation, scope) == serviceauthz.DecisionAllow
		}
	} else if scoped && scope.Action != serviceauthz.FrontendActionForwardedData &&
		request.Authority.Node == peer.Identity.Node {
		// A draining gateway must finish its own catalog, ledger, pin, and
		// recovery work under the exact committed internal resource fence. This
		// is not frontend delegation: it has no connection token and cannot
		// authorize forwarded user data. Check it before CheckDelegate, whose
		// empty legacy service fence intentionally denies a Draining principal.
		if directory.CheckInternalScope(peer, request.Authority, scope) != serviceauthz.DecisionAllow {
			return false
		}
		return true
	} else if directory.CheckDelegate(peer, request.Authority.Generation,
		serviceFenceForReplicatedRequest(request)) != serviceauthz.DecisionAllow {
		return false
	}
	if scoped && scope.Action != serviceauthz.FrontendActionForwardedData {
		return false
	}
	if !scoped && replicatedRequestRequiresServiceScope(request) {
		return false
	}
	if request.Authority.Node != peer.Identity.Node && directory.ManagedPrincipal(request.Authority.Node) {
		// A directory-managed service authority must be admitted by its own
		// current authenticated binding. The legacy Policy remains the user and
		// operator authority, but cannot resurrect a retired service principal.
		return false
	}
	if request.Capability == serviceauthz.CapabilityRequestLedger && request.Authority.Node != peer.Identity.Node {
		return false
	}
	return serviceauthz.CheckAndAudit(server.authorization, server.audit,
		request.Authority.Node, request.Authority.Generation, request.Capability) == serviceauthz.DecisionAllow
}
