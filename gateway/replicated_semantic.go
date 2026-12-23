package gateway

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/frontenddrain"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// ReplicatedCallRoundTripper is the semantic transport extension used by a
// fused node. Implementations own the single SQL encode/decode boundary when
// a call crosses the authenticated native transport.
type ReplicatedCallRoundTripper interface {
	DoReplicatedCall(context.Context, ReplicatedEndpoint, *shardservice.ReplicatedCall) (*shardservice.ReplicatedReply, error)
}

// ReplicatedNodeClient composes one embedded shard service with the existing
// authenticated remote transport. Local selection is by the exact physical
// NodeID bound to the PeerTLS profile; endpoint addresses are never treated as
// authentication. Local calls use the server's semantic dispatcher; production
// typed SQL calls avoid both sockets and nested request/result frames.
type ReplicatedNodeClient struct {
	localServer                                 *shardservice.ReplicatedServer
	localNode                                   rafttransport.NodeID
	remote                                      ReplicatedRoundTripper
	localCalls, remoteCalls                     atomic.Uint64
	semanticSQLCalls, legacyCalls               atomic.Uint64
	sqlRequestEncodings, sqlRequestEncodedBytes atomic.Uint64
}

// ReplicatedNodeClientStats has bounded counters and no request-specific labels.
// SQLRequestEncodedBytes counts actual inner frames produced by this adapter;
// local calls and custom semantic transports contribute no encoded bytes.
// LegacyCalls counts DoReplicated invocations, including native writes and
// point reads. SemanticSQLCalls counts typed SQL invocations via DoReplicatedCall.
type ReplicatedNodeClientStats struct {
	LocalCalls, RemoteCalls                     uint64
	SemanticSQLCalls, LegacyCalls               uint64
	SQLRequestEncodings, SQLRequestEncodedBytes uint64
}

func (client *ReplicatedNodeClient) Stats() ReplicatedNodeClientStats {
	if client == nil {
		return ReplicatedNodeClientStats{}
	}
	return ReplicatedNodeClientStats{
		LocalCalls: client.localCalls.Load(), RemoteCalls: client.remoteCalls.Load(),
		SemanticSQLCalls: client.semanticSQLCalls.Load(), LegacyCalls: client.legacyCalls.Load(),
		SQLRequestEncodings: client.sqlRequestEncodings.Load(), SQLRequestEncodedBytes: client.sqlRequestEncodedBytes.Load(),
	}
}

// LocalNodeID returns the physical storage identity selected by the native
// client. Gateway runtimes use it to route a local prepared-drain gate install
// directly to the embedded ReplicatedServer instead of opening a loopback
// shard-control connection.
func (client *ReplicatedNodeClient) LocalNodeID() rafttransport.NodeID {
	if client == nil {
		return rafttransport.NodeID{}
	}
	return client.localNode
}

// NewReplicatedNodeClient binds the storage destination and distinct gateway
// principal to one ReplicatedServer and installs the remote transport. The
// server must have BindAuthorization called first. A nil remote is valid for
// a single-node local fixture; remote destinations then fail closed.
func NewReplicatedNodeClient(
	storageTLS *shardservice.ReplicatedServerTLS,
	gatewayProfile *rafttransport.PeerTLS,
	localServer *shardservice.ReplicatedServer,
	remote ReplicatedRoundTripper,
) (*ReplicatedNodeClient, error) {
	if storageTLS == nil || gatewayProfile == nil || localServer == nil ||
		storageTLS.LocalIdentity().Node == (rafttransport.NodeID{}) {
		return nil, ErrReplicatedRoute
	}
	if err := localServer.BindLocalGatewayPeerTLS(storageTLS, gatewayProfile); err != nil {
		return nil, err
	}
	return &ReplicatedNodeClient{
		localServer: localServer,
		localNode:   storageTLS.LocalIdentity().Node,
		remote:      remote,
	}, nil
}

// BindServiceDirectoryGate installs the same committed service-identity
// fence used by authenticated native receives on the embedded local server.
// The client does not copy the cut: every local call resolves the server's
// atomic gate at dispatch time, while remote calls are checked by their
// destination receiver.
func (client *ReplicatedNodeClient) BindServiceDirectoryGate(
	directory *serviceauthz.ServiceDirectoryGate,
) error {
	if client == nil || client.localServer == nil || directory == nil {
		return ErrReplicatedRoute
	}
	return client.localServer.BindServiceDirectoryGate(directory)
}

// InstallFrontendDrainServiceCut installs a complete source proof on the
// fused native receiver. The server retains one gate pointer and applies the
// full directory/catalog/service coordinates monotonically.
func (client *ReplicatedNodeClient) InstallFrontendDrainServiceCut(
	ctx context.Context, cut frontenddrain.PreparedAckCut,
) (uint64, error) {
	if client == nil || client.localServer == nil || ctx == nil {
		return 0, ErrReplicatedRoute
	}
	return client.localServer.InstallFrontendDrainServiceCut(ctx, cut)
}

// ServiceDirectoryGate exposes the retained native receiver gate for the
// local semantic path. The pointer is stable after first bind and its cut is
// read only to verify the complete coordinate installed before ACK.
func (client *ReplicatedNodeClient) ServiceDirectoryGate() *serviceauthz.ServiceDirectoryGate {
	if client == nil || client.localServer == nil {
		return nil
	}
	return client.localServer.ServiceDirectoryGate()
}

// ServiceCutCoordinates exposes the complete source epoch retained by the
// fused native receiver after a service-cut install.
func (client *ReplicatedNodeClient) ServiceCutCoordinates() (frontenddrain.PreparedAckCutReadFloor, bool) {
	if client == nil || client.localServer == nil {
		return frontenddrain.PreparedAckCutReadFloor{}, false
	}
	return client.localServer.ServiceCutCoordinates()
}

// DoReplicated routes legacy native calls for compatibility. Query calls are
// admitted before the server decodes their SQL frame at the compatibility
// boundary; production QuerySQL calls DoReplicatedCall directly and never
// builds the inner frame.
func (client *ReplicatedNodeClient) DoReplicated(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	if client == nil || ctx == nil || request == nil || !validAuthenticatedEndpoint(endpoint) {
		return nil, ErrReplicatedRoute
	}
	client.legacyCalls.Add(1)
	if endpoint.Node == client.localNode {
		// The semantic local path attaches the envelope once in
		// ReplicatedExecutor.doReplicatedCall. Keeping the source request
		// unchanged here avoids a duplicate setter on retries.
		call := &shardservice.ReplicatedCall{Request: *request}

		reply, err := client.doReplicatedCall(ctx, endpoint, call)
		if err != nil {
			return nil, err
		}
		if reply == nil {
			return nil, ErrReplicatedRoute
		}
		if reply.SQL != nil {
			// Legacy callers explicitly requested a wire envelope. QuerySQL
			// uses DoReplicatedCall and never enters this boundary.
			return shardservice.WireReplicatedReply(reply)
		}
		return &reply.Response, nil
	}
	if client.remote == nil {
		return nil, ErrReplicatedDial
	}
	forwarded := *request
	if err := attachFrontendContinuation(ctx, &forwarded); err != nil {
		return nil, err
	}
	client.remoteCalls.Add(1)
	return client.remote.DoReplicated(ctx, endpoint, &forwarded)
}

// DoReplicatedCall sends a semantic call through the local dispatcher or the
// authenticated remote adapter. It never routes a nonlocal endpoint to the
// local owner even when its address happens to match.
func (client *ReplicatedNodeClient) DoReplicatedCall(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	call *shardservice.ReplicatedCall,
) (*shardservice.ReplicatedReply, error) {
	if client == nil || ctx == nil || call == nil || !validAuthenticatedEndpoint(endpoint) {
		return nil, ErrReplicatedRoute
	}
	if call.SQL != nil {
		client.semanticSQLCalls.Add(1)
	}
	return client.doReplicatedCall(ctx, endpoint, call)
}

func (client *ReplicatedNodeClient) doLocalReplicatedCallPreStamped(ctx context.Context, endpoint ReplicatedEndpoint, call *shardservice.ReplicatedCall) (*shardservice.ReplicatedReply, error) {
	if client == nil || ctx == nil || call == nil || !validAuthenticatedEndpoint(endpoint) {
		return nil, ErrReplicatedRoute
	}
	if call.SQL != nil {
		client.semanticSQLCalls.Add(1)
	}
	client.localCalls.Add(1)
	lease, err := client.localServer.DispatchReplicated(ctx, *call)
	if err != nil {
		return nil, err
	}
	return shardservice.DetachReplicatedReply(lease)
}

func (client *ReplicatedNodeClient) doReplicatedCall(ctx context.Context, endpoint ReplicatedEndpoint, call *shardservice.ReplicatedCall) (*shardservice.ReplicatedReply, error) {
	forwarded := *call
	forwarded.Request = call.Request
	if call.SQL != nil {
		inner := *call.SQL
		forwarded.SQL = &inner
	}
	if authority, ok := serviceauthz.FromContext(ctx); ok {
		forwarded.Request.Authority = authority
		if forwarded.SQL != nil {
			forwarded.SQL.Authority = authority
		}
	}
	if err := attachFrontendContinuation(ctx, &forwarded.Request); err != nil {
		return nil, err
	}
	if endpoint.Node == client.localNode {
		client.localCalls.Add(1)
		lease, err := client.localServer.DispatchReplicated(ctx, forwarded)
		if err != nil {
			return nil, err
		}
		reply := lease.Reply()
		if err := shardservice.ValidateReplicatedReply(reply); err != nil {
			lease.Release()
			return nil, err
		}
		if reply.Response.HasState &&
			(reply.Response.State.Fence.MemberID != endpoint.Member ||
				reply.Response.State.Fence.StoreID != endpoint.StoreID ||
				reply.Response.State.Fence.NodeIncarnation != endpoint.NodeIncarnation) {
			lease.Release()
			return nil, ErrReplicatedRoute
		}
		return shardservice.DetachReplicatedReply(lease)
	}
	if client.remote == nil {
		return nil, ErrReplicatedDial
	}
	client.remoteCalls.Add(1)
	switch client.remote.(type) {
	case *AuthenticatedReplicatedClient, TCPReplicatedClient:
		return doRemoteReplicatedCallMeasured(ctx, client.remote, endpoint, &forwarded, client)
	}
	if semantic, ok := client.remote.(ReplicatedCallRoundTripper); ok {
		return semantic.DoReplicatedCall(ctx, endpoint, &forwarded)
	}
	return doRemoteReplicatedCallMeasured(ctx, client.remote, endpoint, &forwarded, client)
}

// DoReplicatedCall implements the semantic boundary for the simple TCP
// client. Authentication remains the caller's responsibility, exactly as it
// is for its legacy DoReplicated method.
func (client TCPReplicatedClient) DoReplicatedCall(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	call *shardservice.ReplicatedCall,
) (*shardservice.ReplicatedReply, error) {
	return doRemoteReplicatedCall(ctx, client, endpoint, call)
}

// DoReplicatedCall implements the semantic boundary for the authenticated
// pooled transport. SQL is encoded only after endpoint selection and only for
// this remote hop; connection authentication, bounded admission, response
// identity checks and poisoning remain owned by DoReplicated.
func (client *AuthenticatedReplicatedClient) DoReplicatedCall(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	call *shardservice.ReplicatedCall,
) (*shardservice.ReplicatedReply, error) {
	return doRemoteReplicatedCall(ctx, client, endpoint, call)
}

func doRemoteReplicatedCall(
	ctx context.Context,
	client ReplicatedRoundTripper,
	endpoint ReplicatedEndpoint,
	call *shardservice.ReplicatedCall,
) (*shardservice.ReplicatedReply, error) {
	return doRemoteReplicatedCallMeasured(ctx, client, endpoint, call, nil)
}

var replicatedRequestPool = sync.Pool{
	New: func() any {
		return &shardservice.ReplicatedRequest{}
	},
}

func doRemoteReplicatedCallMeasured(ctx context.Context, client ReplicatedRoundTripper, endpoint ReplicatedEndpoint, call *shardservice.ReplicatedCall, stats *ReplicatedNodeClient) (*shardservice.ReplicatedReply, error) {
	if client == nil || ctx == nil || call == nil {
		return nil, ErrReplicatedRoute
	}
	sc, hasStmtCtx := statementContextOf(ctx)
	if hasStmtCtx && (!sc.isExclusive() || !sc.rpcBusy.CompareAndSwap(false, true)) {
		hasStmtCtx = false
	}
	if hasStmtCtx {
		defer sc.rpcBusy.Store(false)
	}
	authClient, isAuthClient := client.(*AuthenticatedReplicatedClient)
	var request *shardservice.ReplicatedRequest
	if hasStmtCtx {
		request = &sc.ws.rpcReq
		if err := semanticCallToWireIntoBuf(call, request, &sc.ws.rpcEncodeBuf); err != nil {
			*request = shardservice.ReplicatedRequest{}
			return nil, err
		}
	} else if isAuthClient {
		request = replicatedRequestPool.Get().(*shardservice.ReplicatedRequest)
		if err := semanticCallToWireInto(call, request); err != nil {
			*request = shardservice.ReplicatedRequest{}
			replicatedRequestPool.Put(request)
			return nil, err
		}
	} else {
		var err error
		request, err = semanticCallToWire(call)
		if err != nil {
			return nil, err
		}
	}
	if stats != nil && call.SQL != nil {
		stats.sqlRequestEncodings.Add(1)
		stats.sqlRequestEncodedBytes.Add(uint64(len(request.Query)))
	}
	var (
		response *shardservice.ReplicatedResponse
		err      error
	)
	if hasStmtCtx && isAuthClient {
		sc.ws.rpcResp = shardservice.ReplicatedResponse{}
		err = authClient.DoReplicatedInto(ctx, endpoint, request, &sc.ws.rpcResp, &sc.ws.rpcPayload)
		response = &sc.ws.rpcResp
	} else {
		response, err = client.DoReplicated(ctx, endpoint, request)
	}
	if hasStmtCtx {
		*request = shardservice.ReplicatedRequest{}
	} else if isAuthClient {
		*request = shardservice.ReplicatedRequest{}
		replicatedRequestPool.Put(request)
	}
	if err != nil {
		return nil, err
	}
	var maxRows uint64
	if call.SQL != nil {
		maxRows = call.SQL.MaxRows
	}
	if hasStmtCtx {
		return semanticReplyFromWireTarget(response, maxRows, &sc.ws.rpcReply, &sc.ws.sqlDecode, call.DirectSQL)
	}
	if call.DirectSQL != nil && call.DirectSQL.RawColwire != nil {
		var ws shardservice.ResponseDecodeWorkspace
		return semanticReplyFromWireTarget(response, maxRows, nil, &ws, call.DirectSQL)
	}
	return semanticReplyFromWireInto(response, maxRows, nil, nil)
}

func semanticCallToWire(call *shardservice.ReplicatedCall) (*shardservice.ReplicatedRequest, error) {
	request := &shardservice.ReplicatedRequest{}
	if err := semanticCallToWireInto(call, request); err != nil {
		return nil, err
	}
	return request, nil
}

func semanticCallToWireInto(call *shardservice.ReplicatedCall, dst *shardservice.ReplicatedRequest) error {
	return semanticCallToWireIntoBuf(call, dst, nil)
}

func semanticCallToWireIntoBuf(call *shardservice.ReplicatedCall, dst *shardservice.ReplicatedRequest, encodeBuf *[]byte) error {
	if err := shardservice.ValidateReplicatedCall(call); err != nil {
		return err
	}
	// The copy is load-bearing: callers retain (and the fused path lends)
	// the envelope, and a pinned test rejects any mutation of it, so the
	// encoded query stamps a private copy even though attempts are
	// sequential.
	*dst = call.Request
	if call.SQL == nil {
		return nil
	}
	var (
		query []byte
		err   error
	)
	if encodeBuf != nil {
		query, err = shardservice.AppendRequestBytes((*encodeBuf)[:0], call.SQL)
		if err == nil && cap(query) <= 64<<10 {
			*encodeBuf = query
		}
	} else {
		query, err = shardservice.EncodeRequestBytes(call.SQL)
	}
	if err != nil {
		return err
	}
	if len(query) > shardservice.MaxReplicatedSQLRequestBytes {
		return ErrResultLimit
	}
	dst.Query = query
	return nil
}

// semanticReplyFromWireInto decodes the reply to a request that asked for at
// most maxRows rows, any number when zero.
func semanticReplyFromWireInto(
	response *shardservice.ReplicatedResponse,
	maxRows uint64,
	dstReply *shardservice.ReplicatedReply,
	decodeWS *shardservice.ResponseDecodeWorkspace,
) (*shardservice.ReplicatedReply, error) {
	return semanticReplyFromWireTarget(response, maxRows, dstReply, decodeWS, nil)
}

func semanticReplyFromWireTarget(
	response *shardservice.ReplicatedResponse,
	maxRows uint64,
	dstReply *shardservice.ReplicatedReply,
	decodeWS *shardservice.ResponseDecodeWorkspace,
	directTarget *shardservice.DirectSQLTarget,
) (*shardservice.ReplicatedReply, error) {
	if err := shardservice.ValidateReplicatedResponse(response); err != nil {
		return nil, err
	}
	var reply *shardservice.ReplicatedReply
	if dstReply != nil {
		*dstReply = shardservice.ReplicatedReply{Response: *response}
		reply = dstReply
	} else {
		reply = &shardservice.ReplicatedReply{Response: *response}
	}
	if response.Kind != shardservice.ReplicatedQueryResult {
		return reply, nil
	}
	wantRaw := directTarget != nil && directTarget.RawColwire != nil && decodeWS != nil
	if wantRaw {
		directTarget.RawColwire.Populated = false
		directTarget.RawColwire.IsCWPT = false
		decodeWS.RawColwire = true
		decodeWS.RawIsCWPT = false
		defer func() {
			decodeWS.RawColwire = false
			decodeWS.RawIsCWPT = false
			decodeWS.RawStream = nil
		}()
	}
	result, err := shardservice.DecodeReplicatedSQLResponseUpTo(response.Value, maxRows, decodeWS)
	if err != nil ||
		!result.Kind.AnswersRead() {
		return nil, ErrReplicatedRoute
	}
	if wantRaw && result.Kind == shardservice.ResponseRows && result.CursorID != 0 {
		// Multi-page shard cursor opens need resp.Rows populated for cursorStream.
		decodeWS.RawColwire = false
		decodeWS.RawStream = nil
		result, err = shardservice.DecodeReplicatedSQLResponseUpTo(response.Value, maxRows, decodeWS)
		if err != nil || !result.Kind.AnswersRead() {
			return nil, ErrReplicatedRoute
		}
		wantRaw = false
	}
	if wantRaw && result.Kind == shardservice.ResponseRows && decodeWS.RawColumns > 0 {
		raw := directTarget.RawColwire
		raw.Buf = append(raw.Buf[:0], decodeWS.RawStream...)
		raw.RowCount = decodeWS.RawRows
		raw.Columns = decodeWS.RawColumns
		raw.Limits = decodeWS.RawLimits
		raw.WireBytes = uint64(len(decodeWS.RawStream))
		raw.IsCWPT = decodeWS.RawIsCWPT
		raw.Populated = true
	}
	reply.SQL = result
	reply.Response.Value = nil
	if err := shardservice.ValidateReplicatedReply(reply); err != nil {
		if wantRaw {
			directTarget.RawColwire.Populated = false
			directTarget.RawColwire.IsCWPT = false
			directTarget.RawColwire.Buf = directTarget.RawColwire.Buf[:0]
		}
		return nil, err
	}
	return reply, nil
}

// sqlAttemptTimeout bounds one attempt of a leader SQL read. The attempt
// timeout bounds transport and admission. A read that carries its own
// execution deadline (statement_timeout, or the unbounded sentinel) is
// bounded by the shard against that deadline, so the attempt adds it:
// cutting the read at the transport timeout would cancel a statement still
// making progress on a loaded shard and retry it from the start.
func (executor *ReplicatedExecutor) sqlAttemptTimeout(req *shardservice.ShardRequest) time.Duration {
	timeout := executor.attemptTimeout
	if req != nil && req.Deadline > 0 && timeout > 0 {
		timeout += req.Deadline
	}
	return timeout
}

// doReplicatedCall is the retry executor's semantic counterpart to
// doReplicated. It applies the authenticated authority from context to both
// envelopes and preserves the per-attempt timeout.
func (executor *ReplicatedExecutor) doReplicatedCall(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	call *shardservice.ReplicatedCall,
) (*shardservice.ReplicatedReply, error) {
	nodeClient, isLocalNodeClient := executor.client.(*ReplicatedNodeClient)
	isLocalSyncSQLRead := isLocalNodeClient && endpoint.Node == nodeClient.localNode &&
		call.SQL != nil && call.Request.Operation == shardservice.ReplicatedQueryLeader
	attemptCtx := ctx
	timeout := executor.attemptTimeout
	if call.Request.Operation == shardservice.ReplicatedQueryLeader {
		timeout = executor.sqlAttemptTimeout(call.SQL)
	}
	if !isLocalSyncSQLRead || executor.attemptTimeout <= 0 {
		var cancel context.CancelFunc
		attemptCtx, cancel = tightenTimeout(ctx, timeout)
		defer cancel()
	} else if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		attemptCtx, cancel = tightenTimeout(ctx, timeout)
		defer cancel()
	}
	// Attempts are sequential and no transport mutates the call (the server
	// only borrows the request for synchronous SQL reads and clones
	// everything else before executing, the wire path copies the envelope
	// to attach the encoded body), so stamping the same authority in place
	// is exact and saves two struct copies per attempt.
	if authority, ok := serviceauthz.FromContext(ctx); ok {
		call.Request.Authority = authority
		if call.SQL != nil {
			call.SQL.Authority = authority
		}
	}
	// Unlike authority, attachFrontendContinuation is not a plain overwrite:
	// it errors if the request already carries a different envelope. Clear
	// any envelope a prior attempt on this same in-place call left behind so
	// each attempt is judged only against its own freshly derived envelope.
	call.Request.Continuation = nil
	if err := attachFrontendContinuation(attemptCtx, &call.Request); err != nil {
		return nil, err
	}
	var (
		reply *shardservice.ReplicatedReply
		err   error
	)
	if nodeClient, ok := executor.client.(*ReplicatedNodeClient); ok && endpoint.Node == nodeClient.localNode {
		reply, err = nodeClient.doLocalReplicatedCallPreStamped(attemptCtx, endpoint, call)
	} else if semantic, ok := executor.client.(ReplicatedCallRoundTripper); ok {
		reply, err = semantic.DoReplicatedCall(attemptCtx, endpoint, call)
	} else {
		reply, err = doRemoteReplicatedCall(attemptCtx, executor.client, endpoint, call)
	}
	if err == nil {
		err = shardservice.ValidateReplicatedReply(reply)
	}
	if err == nil && reply.Response.HasState &&
		(reply.Response.State.Fence.MemberID != endpoint.Member ||
			reply.Response.State.Fence.StoreID != endpoint.StoreID ||
			reply.Response.State.Fence.NodeIncarnation != endpoint.NodeIncarnation) {
		return nil, ErrReplicatedRoute
	}
	return reply, err
}
