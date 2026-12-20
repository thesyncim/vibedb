package shardservice

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/distribution"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
)

// DirectSQLTarget allows an in-process local fused SQL read to materialize
// owned query.Cell values directly into the caller's reusable query.Result
// and byte arena, skipping intermediate ShardResponse row/cell slices,
// TypedCells transpose buffers, and unused JSON encodings.
type DirectSQLTarget struct {
	// Graph receives a packed read directly when the owner is in process.
	Graph     *GraphReadResult
	Result    *query.Result
	Arena     *[]byte
	Populated bool
	RowCount  int
	WireBytes uint64
	// PayloadBytes is the sum of the non-null cells' wire payload lengths:
	// the cell bytes the same result would carry over a socket. Callers that
	// bound a retained result use it so both delivery paths reach the same
	// verdict for the same rows.
	PayloadBytes uint64
}

// ReplicatedCall is the transport-neutral operation envelope. SQL remains a
// typed request for the local path; the authenticated remote adapter is the
// only layer that turns it into the legacy Query bytes field.
type ReplicatedCall struct {
	Request       ReplicatedRequest
	SQL           *ShardRequest
	SQLFrameBytes int
	DirectSQL     *DirectSQLTarget
}

// ReplicatedReply is the transport-neutral result envelope. SQL is populated
// for a query result and is detached from the native response frame before a
// local reply lease is released. TypedCells carries parallel owned query.Cell
// values when materialized directly on the fused local path.
type ReplicatedReply struct {
	Response   ReplicatedResponse
	SQL        *ShardResponse
	TypedCells []query.Cell
}

// ReplicatedReplyLease keeps read buffers and the shared admission charge
// alive until the consumer has detached or transferred the result. Reply
// returns nil after Release; callers must not retain the returned pointer past
// release unless they used DetachReplicatedReply first.
type ReplicatedReplyLease interface {
	Reply() *ReplicatedReply
	Release()
}

type replicatedReplyLease struct {
	replyBuf    ReplicatedReply
	reply       *ReplicatedReply
	readLease   interface{ Release() }
	frameBudget *replicatedFrameByteBudget
	frameBytes  int64
	sqlOwned    bool
	released    bool
	detached    bool
	pooled      bool
}

var replicatedReplyLeasePool = sync.Pool{
	New: func() any {
		return &replicatedReplyLease{pooled: true}
	},
}

func acquireReplicatedReplyLease() *replicatedReplyLease {
	lease := replicatedReplyLeasePool.Get().(*replicatedReplyLease)
	lease.released = false
	lease.detached = false
	lease.sqlOwned = false
	lease.pooled = true
	return lease
}

func (lease *replicatedReplyLease) Reply() *ReplicatedReply {
	if lease == nil || lease.released {
		return nil
	}
	return lease.reply
}

func (lease *replicatedReplyLease) Release() {
	if lease == nil || lease.released {
		return
	}
	lease.released = true
	lease.reply = nil
	if lease.readLease != nil {
		lease.readLease.Release()
		lease.readLease = nil
	}
	if lease.frameBudget != nil {
		lease.frameBudget.release(lease.frameBytes)
		lease.frameBudget = nil
		lease.frameBytes = 0
	}
	if lease.pooled && !lease.detached {
		lease.replyBuf = ReplicatedReply{}
		lease.sqlOwned = false
		replicatedReplyLeasePool.Put(lease)
	}
}

// DetachReplicatedReply copies all borrowed response and SQL buffers and then
// releases lease-owned read memory. The returned reply has no lease attached;
// it is safe to retain after the dispatcher's snapshot and admission state are
// recycled.
func DetachReplicatedReply(lease ReplicatedReplyLease) (*ReplicatedReply, error) {
	if lease == nil {
		return nil, ErrReplicatedWire
	}
	reply := lease.Reply()
	if reply == nil {
		lease.Release()
		return nil, ErrReplicatedWire
	}
	if ownedLease, ok := lease.(*replicatedReplyLease); ok && ownedLease.sqlOwned &&
		len(reply.Response.Completion) == 0 && len(reply.Response.Value) == 0 {
		reply.Response.readLease = nil
		reply.Response.sqlOwned = false
		ownedLease.reply = nil
		ownedLease.detached = true
		ownedLease.Release()
		return reply, nil
	}
	detached := cloneReplicatedReply(reply)
	lease.Release()
	return detached, nil
}

// replicatedLocalBinding is an immutable certificate capability. The proofs
// check the full verified chain interval without cryptography on every call.
// Rotation replaces the binding and cancels its admitted requests.
type replicatedLocalBinding struct {
	principal                  rafttransport.PeerIdentity
	servicePeer                serviceauthz.AuthenticatedPeer
	node                       rafttransport.NodeID
	storage                    *ReplicatedServerTLS
	generation                 uint64
	gatewayProof, storageProof *rafttransport.PeerProfileAuthorization
	ctx                        context.Context
	cancel                     context.CancelFunc
}

// DispatchReplicated applies the same service authorization, owner admission,
// SQL quotas and complete serving fences as the authenticated socket path.
// Only BindLocalGatewayPeerTLS can install its certificate-bound capability.
func (server *ReplicatedServer) DispatchReplicated(ctx context.Context, call ReplicatedCall) (ReplicatedReplyLease, error) {
	if server == nil || ctx == nil || server.state.Load() == replicatedServerClosed {
		return nil, ErrReplicatedWire
	}
	binding := server.local.Load()
	if binding == nil || !binding.gatewayProof.Valid() || !binding.storageProof.Valid() {
		return nil, ErrReplicatedAuthentication
	}
	if server.serviceDirectoryRequired.Load() && server.directory.Load() == nil {
		// Match the authenticated socket path: the mandatory committed gate is
		// not installed yet, so the caller receives a bounded no-state
		// availability reply and may retry discovery. A present gate continues
		// through the normal identity and capability checks below.
		lease := acquireReplicatedReplyLease()
		lease.replyBuf = ReplicatedReply{Response: ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnavailable,
		}}
		lease.reply = &lease.replyBuf
		return lease, nil
	}
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	frameBytes, err := ReplicatedCallFrameBytes(&call)
	if err != nil {
		return nil, err
	}
	charge := int64(frameBytes - 5)
	if !server.frames.reserve(charge) {
		server.frameRejected.Add(1)
		// Match a socket's refused request frame: nothing was admitted and no
		// serving-state witness exists, so the answer is the state-free
		// typed refusal the caller can retry later.
		lease := acquireReplicatedReplyLease()
		lease.replyBuf = ReplicatedReply{Response: ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalFrameBudget,
		}}
		lease.reply = &lease.replyBuf
		return lease, nil
	}
	retained := false
	defer func() {
		if !retained {
			server.frames.release(charge)
		}
	}()
	requestCtx := ctx
	var cancel context.CancelFunc
	fastSyncSQLRead := call.SQL != nil && call.Request.Operation == ReplicatedQueryLeader
	if deadline, ok := ctx.Deadline(); ok && !deadline.After(time.Now().Add(server.requestTimeout)) {
		if !fastSyncSQLRead {
			requestCtx, cancel = context.WithCancel(ctx)
			defer cancel()
			if binding.ctx.Done() != nil {
				stop := context.AfterFunc(binding.ctx, cancel)
				defer stop()
			}
		}
	} else {
		requestCtx, cancel = context.WithTimeout(ctx, server.requestTimeout)
		defer cancel()
		if binding.ctx.Done() != nil {
			stop := context.AfterFunc(binding.ctx, cancel)
			defer stop()
		}
	}
	// Lock-free generation + binding liveness check: ReplicatedServerTLS.Rotate
	// and closeActive atomically bump generationAtomic and cancel binding.ctx
	// for every registered local binding, canceling all in-flight calls without
	// per-call mutex or map contention.
	if binding.generation != binding.storage.generationAtomic.Load() ||
		server.local.Load() != binding || binding.ctx.Err() != nil ||
		server.state.Load() == replicatedServerClosed {
		return nil, ErrReplicatedAuthentication
	}
	if call.Request.Fence.Group.ClusterID != binding.principal.TrustDomain.ClusterID ||
		call.Request.Fence.Group.ClusterIncarnation != binding.principal.TrustDomain.ClusterIncarnation ||
		!server.authorizeReplicatedPeerWithDirectoryRefresh(requestCtx, binding.servicePeer, &call.Request) {
		lease := acquireReplicatedReplyLease()
		lease.replyBuf = ReplicatedReply{Response: ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: ReplicatedRefusalUnauthorized,
		}}
		lease.reply = &lease.replyBuf
		return lease, nil
	}
	// The resource watermark applies to in-process dispatch exactly as to a
	// socket: the embedded gateway reaches this server from paths (catalog,
	// distributed transactions, recovery) that do not all pass a gateway-side
	// gate, so admission is enforced here, at the one shared entry.
	if code := server.admitReplicatedCall(&call.Request, call.SQL); code != ReplicatedRefusalNone {
		lease := acquireReplicatedReplyLease()
		lease.replyBuf = ReplicatedReply{Response: ReplicatedResponse{
			Kind: ReplicatedRefusal, Refusal: code,
		}}
		lease.reply = &lease.replyBuf
		return lease, nil
	}
	// SubmitOwned may outlive a canceled call. Its bytes become private only
	// after grammar, size, authentication and shared admission have succeeded.
	// A semantic SQL read is different: executeReplicatedAuthenticatedCall runs
	// synchronously and the result does not retain the request. Keep its caller
	// owned SQL plan and parameter slices borrowed for this call instead of
	// cloning the complete ShardRequest on every point read. Retention-sensitive
	// legacy calls and all proposals keep the defensive deep clone.
	request := &call.Request
	semanticSQL := call.SQL
	if semanticSQL == nil || call.Request.Operation != ReplicatedQueryLeader {
		owned := cloneReplicatedCall(call)
		request, semanticSQL = &owned.Request, owned.SQL
	}
	server.semanticDispatch.Add(1)
	lease := acquireReplicatedReplyLease()
	response := server.executeReplicatedAuthenticatedCallDirectInto(requestCtx, request, true, semanticSQL, true, call.DirectSQL, &lease.replyBuf.Response)
	if fastSyncSQLRead && (binding.generation != binding.storage.generationAtomic.Load() ||
		server.local.Load() != binding || binding.ctx.Err() != nil ||
		server.state.Load() == replicatedServerClosed) {
		if response != nil && response.readLease != nil {
			response.readLease.Release()
		}
		lease.Release()
		return nil, ErrReplicatedAuthentication
	}
	if err := fillSemanticReplyFromExecutedResponse(&lease.replyBuf, response); err != nil {
		if response != nil && response.readLease != nil {
			response.readLease.Release()
		}
		lease.Release()
		return nil, err
	}
	retained = true
	lease.reply = &lease.replyBuf
	lease.readLease = response.readLease
	lease.frameBudget = &server.frames
	lease.frameBytes = charge
	lease.sqlOwned = response.sqlOwned
	return lease, nil
}

func fillSemanticReplyFromExecutedResponse(dst *ReplicatedReply, response *ReplicatedResponse) error {
	if response == nil || !validReplicatedResponse(response) {
		return ErrReplicatedWire
	}
	if response != &dst.Response {
		dst.Response = *response
	}
	dst.SQL = response.sqlResult
	dst.TypedCells = response.typedCells
	if response.Kind != ReplicatedQueryResult || dst.SQL != nil {
		return nil
	}
	// The shared query executor emits the bounded SQL response frame directly.
	// Remote calls decode that frame at the gateway boundary; do the same for an
	// in-process semantic call while its read lease still owns the frame, then
	// restore the transport-neutral typed reply shape.
	result, err := DecodeReplicatedSQLResponse(response.Value)
	if err != nil || result.Kind != ResponseRows && result.Kind != ResponseError {
		return ErrReplicatedWire
	}
	dst.Response.Value = nil
	dst.Response.sqlResult = result
	dst.SQL = result
	return nil
}

func semanticReplyFromExecutedResponse(response *ReplicatedResponse) (*ReplicatedReply, error) {
	reply := new(ReplicatedReply)
	if err := fillSemanticReplyFromExecutedResponse(reply, response); err != nil {
		return nil, err
	}
	return reply, nil
}

// ValidateReplicatedReply validates the common semantic result grammar used by
// local consumers and by the remote adapter after decoding its SQL frame.
func ValidateReplicatedReply(reply *ReplicatedReply) error {
	if reply == nil {
		return ErrReplicatedWire
	}
	response := reply.Response
	if response.Kind == ReplicatedQueryResult {
		if reply.SQL == nil || len(response.Value) != 0 ||
			(response.sqlResult != nil && response.sqlResult != reply.SQL) {
			return ErrReplicatedWire
		}
		response.sqlResult = reply.SQL
	} else if reply.SQL != nil || response.sqlResult != nil {
		return ErrReplicatedWire
	}
	if !validReplicatedResponse(&response) {
		return ErrReplicatedWire
	}
	return nil
}

func validReplicatedPeerIdentity(identity rafttransport.PeerIdentity) bool {
	return identity.Node != (rafttransport.NodeID{}) &&
		identity.TrustDomain.ClusterID != ([16]byte{}) &&
		identity.TrustDomain.ClusterIncarnation != ([16]byte{})
}

// ValidateReplicatedCall validates the transport-neutral semantic envelope
// without taking a local admission reservation or retaining caller buffers.
func ValidateReplicatedCall(call *ReplicatedCall) error {
	_, err := ReplicatedCallFrameBytes(call)
	return err
}

// ReplicatedCallFrameBytes returns the exact native frame footprint that a
// remote adapter would emit for call. SQL includes its one inner SQL frame;
// local dispatch uses this same value for the shared byte budget without
// actually encoding the inner frame.
var replicatedCallFrameMarker = [1]byte{1}

func ReplicatedCallFrameBytes(call *ReplicatedCall) (int, error) {
	if call == nil {
		return 0, ErrReplicatedWire
	}
	if call.SQL == nil {
		return ReplicatedRequestFrameBytes(&call.Request)
	}
	if call.Request.Operation != ReplicatedQueryLeader || len(call.Request.Query) != 0 ||
		call.SQL.Authority != call.Request.Authority {
		return 0, ErrReplicatedWire
	}
	inner := call.SQLFrameBytes
	if inner <= 0 {
		var err error
		inner, err = RequestFrameBytes(call.SQL)
		if err != nil {
			return 0, err
		}
	}
	if inner > MaxReplicatedSQLRequestBytes {
		return 0, ErrReplicatedWire
	}
	wireRequest := call.Request
	wireRequest.Query = replicatedCallFrameMarker[:]
	if !validReplicatedRequest(&wireRequest) {
		return 0, ErrReplicatedWire
	}
	// QueryLeader contributes max-value bytes, the four-byte payload length,
	// the complete inner SQL frame, and any outer continuation proof to the
	// common 242-byte native prefix.
	const replicatedRequestPrefixBytes = 242
	total := replicatedRequestPrefixBytes + 4 + 4 + inner + frontendContinuationTailBytes(&call.Request) + 5
	if total-5 > maxFrameBody {
		return 0, ErrReplicatedWire
	}
	return total, nil
}

// WireReplicatedReply materializes the legacy SQL envelope at an explicit
// transport compatibility boundary. The reply must remain leased or detached
// throughout this call.
func WireReplicatedReply(reply *ReplicatedReply) (*ReplicatedResponse, error) {
	if err := ValidateReplicatedReply(reply); err != nil {
		return nil, err
	}
	response := reply.Response
	response.sqlResult = nil
	if reply.SQL != nil {
		var body bytes.Buffer
		if err := EncodeResponse(&body, reply.SQL); err != nil {
			return nil, err
		}
		response.Value = body.Bytes()
	}
	return &response, nil
}

func cloneReplicatedCall(call ReplicatedCall) ReplicatedCall {
	return ReplicatedCall{
		Request: cloneReplicatedRequest(call.Request),
		SQL:     cloneShardRequest(call.SQL),
	}
}

func cloneReplicatedRequest(request ReplicatedRequest) ReplicatedRequest {
	request.Command = slices.Clone(request.Command)
	request.Command = request.Command[:len(request.Command):len(request.Command)]
	request.Key = slices.Clone(request.Key)
	request.BatchRead = slices.Clone(request.BatchRead)
	request.Query = slices.Clone(request.Query)
	request.RowLock = slices.Clone(request.RowLock)
	if request.Continuation != nil {
		copy := *request.Continuation
		request.Continuation = &copy
	}
	return request
}

func cloneShardRequest(request *ShardRequest) *ShardRequest {
	if request == nil {
		return nil
	}
	clone := *request
	clone.SQL = strings.Clone(request.SQL)
	clone.GraphRead.IDs = slices.Clone(request.GraphRead.IDs)
	clone.GraphRead.Predicate = slices.Clone(request.GraphRead.Predicate)
	clone.GraphRead.Value = slices.Clone(request.GraphRead.Value)
	clone.GraphRead.Start = slices.Clone(request.GraphRead.Start)
	clone.Distribution = distribution.DistributionName(strings.Clone(string(request.Distribution)))
	clone.Shard = distribution.ShardID(strings.Clone(string(request.Shard)))
	clone.MinPosition.Distribution = distribution.DistributionName(strings.Clone(string(request.MinPosition.Distribution)))
	clone.MinPosition.Shard = distribution.ShardID(strings.Clone(string(request.MinPosition.Shard)))
	clone.Params = make([]Param, len(request.Params))
	for index, parameter := range request.Params {
		clone.Params[index] = parameter
		clone.Params[index].Bytes = slices.Clone(parameter.Bytes)
	}
	clone.ParamTypes = slices.Clone(request.ParamTypes)
	clone.AccessScopes = slices.Clone(request.AccessScopes)
	clone.GlobalIndexLookup.Relation = slices.Clone(request.GlobalIndexLookup.Relation)
	clone.GlobalIndexLookup.KeyTuples = cloneByteMatrix(request.GlobalIndexLookup.KeyTuples)
	clone.PrimaryKeyRead.PrimaryPaths = cloneByteMatrix(request.PrimaryKeyRead.PrimaryPaths)
	clone.PrimaryKeyRead.Keys = cloneByteMatrix(request.PrimaryKeyRead.Keys)
	clone.DocumentScan.Relation = slices.Clone(request.DocumentScan.Relation)
	clone.DocumentScan.After = slices.Clone(request.DocumentScan.After)
	clone.Repartition.KeyColumns = slices.Clone(request.Repartition.KeyColumns)
	clone.Repartition.Targets = make([]RepartitionTarget, len(request.Repartition.Targets))
	for index, target := range request.Repartition.Targets {
		clone.Repartition.Targets[index] = target
		clone.Repartition.Targets[index].Address = slices.Clone(target.Address)
		clone.Repartition.Targets[index].Distribution = distribution.DistributionName(strings.Clone(string(target.Distribution)))
		clone.Repartition.Targets[index].Shard = distribution.ShardID(strings.Clone(string(target.Shard)))
	}
	clone.Exchange.Batch.Data = slices.Clone(request.Exchange.Batch.Data)
	clone.Exchange.Kinds = slices.Clone(request.Exchange.Kinds)
	clone.Exchange.GroupKeys = slices.Clone(request.Exchange.GroupKeys)
	clone.Transaction.Record = slices.Clone(request.Transaction.Record)
	clone.Transaction.ManifestSegment = slices.Clone(request.Transaction.ManifestSegment)
	if request.Transaction.manifestMeta != nil {
		meta := *request.Transaction.manifestMeta
		clone.Transaction.manifestMeta = &meta
	}
	return &clone
}

func cloneByteMatrix(values [][]byte) [][]byte {
	if values == nil {
		return nil
	}
	clone := make([][]byte, len(values))
	for index := range values {
		clone[index] = slices.Clone(values[index])
	}
	return clone
}

func cloneReplicatedReply(reply *ReplicatedReply) *ReplicatedReply {
	if reply == nil {
		return nil
	}
	clone := *reply
	clone.Response.Completion = slices.Clone(reply.Response.Completion)
	clone.Response.Value = slices.Clone(reply.Response.Value)
	clone.Response.readLease = nil
	clone.Response.sqlResult = nil
	clone.Response.typedCells = nil
	clone.Response.sqlOwned = false
	clone.SQL = cloneShardResponse(reply.SQL)
	clone.Response.sqlResult = clone.SQL
	if len(reply.TypedCells) != 0 {
		var arenaBytes int64
		for _, cell := range reply.TypedCells {
			arenaBytes += query.OwnedCellBytes(cell)
		}
		var arena []byte
		if arenaBytes > 0 {
			arena = make([]byte, 0, arenaBytes)
		}
		typed := make([]query.Cell, len(reply.TypedCells))
		for i, cell := range reply.TypedCells {
			typed[i], arena = query.OwnCellInto(arena, cell)
		}
		clone.TypedCells = typed
		clone.Response.typedCells = typed
	}
	return &clone
}

func cloneShardResponse(response *ShardResponse) *ShardResponse {
	if response == nil {
		return nil
	}
	clone := *response
	clone.Columns = slices.Clone(response.Columns)
	for index := range clone.Columns {
		clone.Columns[index].Name = strings.Clone(response.Columns[index].Name)
	}
	clone.ErrorMessage = strings.Clone(response.ErrorMessage)
	clone.ReadPosition.Distribution = distribution.DistributionName(strings.Clone(string(response.ReadPosition.Distribution)))
	clone.ReadPosition.Shard = distribution.ShardID(strings.Clone(string(response.ReadPosition.Shard)))
	if response.Rows != nil {
		clone.Rows = make([][]Cell, len(response.Rows))
	}
	for rowIndex, row := range response.Rows {
		clone.Rows[rowIndex] = make([]Cell, len(row))
		for cellIndex, cell := range row {
			clone.Rows[rowIndex][cellIndex] = cell
			clone.Rows[rowIndex][cellIndex].Bytes = slices.Clone(cell.Bytes)
		}
	}
	clone.DocumentScan.Next = slices.Clone(response.DocumentScan.Next)
	clone.Transaction.Record = slices.Clone(response.Transaction.Record)
	clone.Exchange.Batch.Data = slices.Clone(response.Exchange.Batch.Data)
	return &clone
}

var _ ReplicatedReplyLease = (*replicatedReplyLease)(nil)
