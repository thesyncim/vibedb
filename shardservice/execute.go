package shardservice

import (
	"context"
	"errors"
	"io"
	"math"
	"net"
	"time"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// shardConn is one served connection: the socket and the single Session it owns.
type shardConn struct {
	server *Server
	nc     net.Conn
	sess   *sqldriver.Session
	// stmtCache reuses lowered preparations across requests on this
	// connection; see stmt_cache.go. Entries die with the session.
	stmtCache map[shardStmtKey]*cachedStmt
	stmtOrder []shardStmtKey
	// enc owns the connection's wire-frame arena: every response encodes
	// into it and dies in the socket Write, so steady-state responses
	// allocate no frame memory.
	enc FrameEncoder
	// reqShell owns the connection's request descriptor shell. The loop
	// below serves strictly sequentially and the handler uses each
	// request synchronously, so one shell scrubbed per iteration replaces
	// the pool with zero borrow/return traffic.
	reqShell        ShardRequest
	fts             ftsConnScratch
	writeCancel     context.CancelFunc
	writeToken      uint64
	responseBatched bool
	writeActive     bool
	peer            rafttransport.NodeID
	servicePeer     serviceauthz.AuthenticatedPeer
	directory       *serviceauthz.ServiceDirectoryGate
	authorization   *serviceauthz.Gate
	audit           serviceauthz.AuditSink
}

func terminalResponse(resp *ShardResponse) bool {
	return resp == nil || resp.Kind != ResponseRowBatch || resp.RowBatch.Final
}

func (c *shardConn) releaseWriteAdmission() {
	if c == nil || !c.writeActive {
		return
	}
	token := c.writeToken
	cancel := c.writeCancel
	c.writeToken = 0
	c.writeCancel = nil
	c.writeActive = false
	c.server.readFences.leaveWrite(token)
	cancel()
}

// loop serves requests until the peer disconnects or the framing desynchronizes.
// A body-level malformation keeps the stream aligned, so it is answered with a
// typed error frame and serving continues; a framing-level failure or a vanished
// peer ends the connection.
func (c *shardConn) loop() error {
	for {
		setDeadline(c.nc.SetReadDeadline, c.server.opts.IdleTimeout)
		// The owned shell is scrubbed before every fill; the handler
		// below uses it strictly synchronously, so no borrow, no
		// release, and no residue can ever cross iterations.
		req := &c.reqShell
		*req = ShardRequest{}
		if derr := decodeBorrowedRequest(c.nc, req); derr != nil {
			if errors.Is(derr, io.EOF) {
				return nil
			}
			if isFramingError(derr) {
				return derr
			}
			if werr := c.writeResponse(
				NewErrorResponse(ErrorMalformedRequest, derr.Error())); werr != nil {
				return werr
			}
			continue
		}
		if c.authorization != nil && !c.authorize(req) {
			if werr := c.writeResponse(NewErrorResponse(ErrorUnauthorized, "authorization denied")); werr != nil {
				return werr
			}
			continue
		}
		c.responseBatched = req.RowBatch.present()
		werr := c.handle(req, c.writeRequestResponse)
		c.responseBatched = false
		if werr != nil {
			if errors.Is(werr, errRowBatchTerminated) {
				continue
			}
			return werr
		}
	}
}

func (c *shardConn) authorize(request *ShardRequest) bool {
	if c == nil || c.authorization == nil || request == nil || c.peer == (rafttransport.NodeID{}) ||
		!request.Authority.Valid() {
		return false
	}
	generation := request.Authority.Generation
	if c.directory != nil {
		if c.directory.CheckDelegate(c.servicePeer, generation, serviceauthz.ServiceFence{}) != serviceauthz.DecisionAllow {
			return false
		}
		if request.Authority.Node != c.peer && c.directory.ManagedPrincipal(request.Authority.Node) {
			return false
		}
	} else if serviceauthz.CheckAndAudit(c.authorization, c.audit, c.peer, generation,
		serviceauthz.CapabilityDelegate) != serviceauthz.DecisionAllow {
		return false
	}
	capability, ok := sealedRequestCapability(request)
	if !ok {
		return false
	}
	return serviceauthz.CheckAndAudit(c.authorization, c.audit, request.Authority.Node,
		generation, capability) == serviceauthz.DecisionAllow
}

// sealedRequestCapability derives authority exclusively from the decoded
// operation union. ExecutionMode is an execution fence, never an authorization
// assertion controlled by a trusted principal.
func sealedRequestCapability(request *ShardRequest) (serviceauthz.Capability, bool) {
	if request == nil {
		return 0, false
	}
	if operation := request.Transaction.Operation; operation != TransactionNone {
		switch operation {
		case TransactionLookupCoordinator, TransactionLookupTarget,
			TransactionScanCoordinator, TransactionReadTarget,
			TransactionReadManifestSegment, TransactionRecoveryLeaseCoordinator:
			return serviceauthz.CapabilityDataRead, true
		case TransactionStageCoordinator, TransactionStageTarget,
			TransactionStageManifestCoordinator, TransactionStageManifestSegment,
			TransactionCommitCoordinator, TransactionApplyTarget,
			TransactionAbortCoordinator, TransactionAbortTarget,
			TransactionRetireCoordinator, TransactionReleaseTarget,
			TransactionPrepareTarget, TransactionAcquireReadFence,
			TransactionReleaseReadFence:
			return serviceauthz.CapabilityDataWrite, true
		default:
			return 0, false
		}
	}
	if request.mutationCapturePresent() {
		return serviceauthz.CapabilityDataRead | serviceauthz.CapabilityDataWrite, true
	}
	if request.GraphRead.Present() || request.Exchange.present() || request.GlobalIndexLookup.present() || request.DocumentScan.present() || request.FTSStats.present() {
		return serviceauthz.CapabilityDataRead, true
	}
	if request.SQL != "" {
		capability := serviceauthz.SQLCapability(request.SQL)
		if request.Repartition.present() || request.PrimaryKeyRead.present() ||
			request.PartialAggregate || request.RowBatch.present() ||
			request.FTSGlobalScore.present() {
			capability |= serviceauthz.CapabilityDataRead
		}
		return capability, true
	}
	return 0, false
}

// isFramingError reports whether a decode failure left the byte stream in an
// unknown position, which is unrecoverable and must end the connection. Every
// other decode failure consumed exactly one framed body and left the stream
// aligned on the next frame.
func isFramingError(err error) bool {
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	return errors.Is(err, errBadTag) ||
		errors.Is(err, errBadLength) ||
		errors.Is(err, errFrameTooLarge) ||
		errors.Is(err, io.ErrUnexpectedEOF)
}

// writeResponse frames resp to the connection. A response the codec refuses for
// size — a result too large for one frame — is downgraded to a typed
// resource-limit frame rather than dropped, because that refusal happens before
// any bytes are written.
func (c *shardConn) writeResponse(resp *ShardResponse) error {
	return c.writeResponseFrame(resp, false)
}

func (c *shardConn) writeRequestResponse(resp *ShardResponse) error {
	return c.writeResponseFrame(resp, c.responseBatched)
}

var errRowBatchTerminated = errors.New("shardservice: row batch stream terminated by a typed error")

// write publishes one response frame. A terminal frame releases any ordinary
// write admission first, so a completed write cannot remain transiently busy
// after its result is observable. A rejected batch is replaced with a terminal
// error frame and the private sentinel stops the stream without closing the
// healthy connection.
func (c *shardConn) writeResponseFrame(resp *ShardResponse, batched bool) error {
	if c == nil {
		return errors.New("shardservice: nil response writer")
	}
	if terminalResponse(resp) {
		c.releaseWriteAdmission()
	}
	setDeadline(c.nc.SetWriteDeadline, c.server.opts.WriteTimeout)
	err := c.enc.EncodeResponse(c.nc, resp)
	if err == nil {
		return nil
	}
	if !isEncodeRejection(err) {
		return err
	}
	// A codec rejection is converted into a terminal error frame. Release an
	// admitted writer before that substitute response can become observable,
	// including when the rejected row batch itself was nonterminal.
	c.releaseWriteAdmission()
	setDeadline(c.nc.SetWriteDeadline, c.server.opts.WriteTimeout)
	if writeErr := c.enc.EncodeResponse(c.nc, NewErrorResponse(ErrorResourceLimit, err.Error())); writeErr != nil {
		return writeErr
	}
	if batched {
		return errRowBatchTerminated
	}
	return nil
}

// isEncodeRejection reports whether EncodeResponse rejected a response before
// writing any bytes, which means a substitute frame can be sent safely.
func isEncodeRejection(err error) bool {
	return errors.Is(err, errFrameTooLarge) ||
		errors.Is(err, errFieldTooLarge) ||
		errors.Is(err, errRowArity) ||
		errors.Is(err, errBadRowBatch) ||
		errors.Is(err, errBadEnum)
}

// handle admits req and writes its single response or bounded row stream.
func (c *shardConn) handle(req *ShardRequest, write func(*ShardResponse) error) error {
	if err := c.server.ownership.Admit(req); err != nil {
		var ae *AdmissionError
		if errors.As(err, &ae) {
			return write(ae.Response())
		}
		return write(NewErrorResponse(ErrorMalformedRequest, err.Error()))
	}
	var observedTS hlc.Timestamp
	switch req.ReadPolicy {
	case ReadFollower:
		// The single-copy server has no replicated apply log in which a
		// leader-barrier floor names anything; serving it locally would be an
		// unfenced read presented as linearizable.
		return write(NewErrorResponse(ErrorUnsupportedReadPolicy,
			"shardservice: ReadFollower requires a replicated shard"))
	case ReadStale:
		cut, err := admitFollowerReadCut(c.server.closedTimestamps, c.server.closedGroupID, req.ReadCut)
		if err != nil {
			var ae *AdmissionError
			if errors.As(err, &ae) {
				return write(ae.Response())
			}
			return write(NewErrorResponse(ErrorReadCutNotClosed, err.Error()))
		}
		observedTS = cut.ReadTS
	case ReadSession:
		obs, err := admitSessionReadCut(c.server.clock, req.ReadCut)
		if err != nil {
			var ae *AdmissionError
			if errors.As(err, &ae) {
				return write(ae.Response())
			}
			return write(NewErrorResponse(ErrorReadCutNotClosed, err.Error()))
		}
		observedTS = obs
	case ReadStrong:
		if !req.ReadCut.IsEmpty() {
			obs, err := admitSessionReadCut(c.server.clock, req.ReadCut)
			if err != nil {
				var ae *AdmissionError
				if errors.As(err, &ae) {
					return write(ae.Response())
				}
				return write(NewErrorResponse(ErrorReadCutNotClosed, err.Error()))
			}
			observedTS = obs
		}
	}
	if !observedTS.IsEmpty() {
		baseWrite := write
		write = func(resp *ShardResponse) error {
			if resp != nil && resp.Kind != ResponseError &&
				(resp.Kind != ResponseRowBatch || resp.RowBatch.Final) &&
				resp.ObservedTimestamp().IsEmpty() {
				resp.SetObservedTimestamp(observedTS)
			}
			return baseWrite(resp)
		}
	}
	if req.Exchange.present() {
		return write(c.executeExchange(req))
	}
	if c.server.hotRecorder == nil {
		return c.handleAdmitted(req, write)
	}
	started := time.Now()
	var payloadBytes uint64
	observed := false
	observe := func() {
		if observed {
			return
		}
		observed = true
		c.server.observeHotRequest(req, time.Since(started), payloadBytes)
	}
	observedWrite := func(resp *ShardResponse) error {
		payloadBytes = saturatingPayloadAdd(payloadBytes, responsePayloadBytes(resp))
		// Publish telemetry before the terminal frame becomes visible to the
		// caller. A controller can therefore rotate after observing completion
		// without moving this request into the following evidence window.
		if resp == nil || resp.Kind != ResponseRowBatch || resp.RowBatch.Final {
			observe()
		}
		return write(resp)
	}
	defer observe()
	return c.handleAdmitted(req, observedWrite)
}

// handleAdmitted executes a non-exchange request after the static ownership
// fence has accepted it. Keeping telemetry outside this function preserves the
// original path for servers that do not opt into a recorder.
func (c *shardConn) handleAdmitted(req *ShardRequest, write func(*ShardResponse) error) error {
	if err := c.ensureSession(); err != nil {
		return write(classifyError(err))
	}
	// The session evaluates the request's SQL with the gateway statement's
	// clock. A request without one leaves the session stamping its own.
	c.sess.SetClock(req.SQLClock)
	if req.Transaction.Operation != TransactionNone {
		if req.GlobalIndexLookup.present() || req.PrimaryKeyRead.present() || req.mutationCapturePresent() ||
			req.DocumentScan.present() || req.FTSStats.present() || req.FTSGlobalScore.present() {
			return write(NewErrorResponse(ErrorMalformedRequest,
				"shardservice: a transaction command cannot carry an index read envelope"))
		}
		return write(c.transaction(req))
	}
	if req.ExecutionMode == ExecutionReadWrite {
		writeCtx, writeCancel := c.server.requestContext(req)
		for {
			if err := c.server.journal.WaitNoTargetBarrier(
				writeCtx, req.BucketBits, req.AccessScopes,
			); err != nil {
				writeCancel()
				return write(classifyError(err))
			}
			writeToken, err := c.server.readFences.enterWrite(
				writeCtx, req.BucketBits, req.AccessScopes,
			)
			if err != nil {
				writeCancel()
				return write(classifyError(err))
			}
			conflict, barrierErr := c.server.journal.TargetBarrierConflict(
				req.BucketBits, req.AccessScopes,
			)
			if barrierErr != nil {
				c.server.readFences.leaveWrite(writeToken)
				writeCancel()
				return write(classifyError(barrierErr))
			}
			if conflict {
				c.server.readFences.leaveWrite(writeToken)
				continue
			}
			c.writeCancel = writeCancel
			c.writeToken = writeToken
			c.writeActive = true
			defer c.releaseWriteAdmission()
			break
		}
	} else {
		barrierCtx, barrierCancel := c.server.requestContext(req)
		err := c.server.journal.WaitNoTargetBarrier(
			barrierCtx, req.BucketBits, req.AccessScopes,
		)
		barrierCancel()
		if err != nil {
			return write(classifyError(err))
		}
	}
	if !req.ReadFenceID.IsZero() {
		if req.ExecutionMode != ExecutionReadOnly || !c.server.readFences.validate(
			req.ReadFenceID, req.BucketBits, req.AccessScopes,
		) {
			return write(transactionError(distributedtxn.ErrJournalConflict))
		}
	}
	if req.Repartition.present() {
		return write(c.executeRepartition(req))
	}
	if req.GraphRead.Present() {
		return write(NewErrorResponse(ErrorMalformedRequest, "graph reads require a replicated data cut"))
	}
	if req.GlobalIndexLookup.present() {
		return write(c.executeGlobalIndexLookup(req))
	}
	if req.mutationCapturePresent() {
		return write(c.executeMutationCapture(req))
	}
	if req.DocumentScan.present() {
		return write(c.executeDocumentScan(req))
	}
	if req.FTSStats.present() {
		return write(c.executeFTSStats(req))
	}
	return c.execute(req, write)
}

// ensureSession keeps exchange-only peer connections out of the SQL/session
// allocator entirely. A direct repartition can therefore hold one backpressured
// connection per destination without also pinning a database session there.
func (c *shardConn) ensureSession() error {
	if c.sess != nil {
		return nil
	}
	sess, err := c.server.db.NewSession(c.server.baseCtx)
	if err != nil {
		return err
	}
	c.sess = sess
	return nil
}

// observeHotRequest attributes exact one-bucket work directly and distributes
// work with unknown point locality across the fixed sketch. Resource totals
// remain exact either way; bounded scopes independently retain split fan-out
// evidence. The path allocates no maps, strings, or JSON values.
func (s *Server) observeHotRequest(req *ShardRequest, elapsed time.Duration, payloadBytes uint64) {
	recorder := s.hotRecorder
	if recorder == nil || req == nil {
		return
	}
	latency := clippedUint32(elapsed.Microseconds())
	if latency == 0 {
		latency = 1
	}
	load := autosplit.LoadVector{
		autosplit.ResourceIO:          clippedUint32FromUint64(payloadBytes),
		autosplit.ResourceRequests:    1,
		autosplit.ResourceLatencyDebt: latency,
	}
	source := recorder.Source()
	exact := len(req.AccessScopes) == 1 && req.BucketBits == source.BucketBits &&
		req.AccessScopes[0].End == req.AccessScopes[0].Start+1
	if exact {
		bucketRange, ok := distribution.VirtualBucketRange(
			distribution.VirtualBucket(req.AccessScopes[0].Start), req.BucketBits,
		)
		if ok && recorder.ObserveBucket(bucketRange.Start, load, latency, 1) {
			return
		}
	}
	if req.BucketBits != source.BucketBits || len(req.AccessScopes) == 0 {
		recorder.ObserveUnknown(load, 1)
		return
	}
	recorder.ObserveUniform(load)
	for i := range req.AccessScopes {
		start, end, ok := virtualBucketSpan(req.AccessScopes[i], req.BucketBits)
		if !ok || !recorder.ObserveSpan(start, end, 1) {
			recorder.ObserveUnbounded(1)
		}
	}
}

func virtualBucketSpan(
	scope distributedtxn.IntentScope,
	bits uint8,
) (distribution.KeyspacePoint, distribution.KeyspaceEnd, bool) {
	count := distribution.VirtualBucketCount(bits)
	if scope.Start >= scope.End || scope.End > count {
		return distribution.KeyspacePoint{}, distribution.KeyspaceEnd{}, false
	}
	first, ok := distribution.VirtualBucketRange(distribution.VirtualBucket(scope.Start), bits)
	if !ok {
		return distribution.KeyspacePoint{}, distribution.KeyspaceEnd{}, false
	}
	if scope.End == count {
		return first.Start, distribution.KeyspaceEnd{Max: true}, true
	}
	after, ok := distribution.VirtualBucketRange(distribution.VirtualBucket(scope.End), bits)
	if !ok {
		return distribution.KeyspacePoint{}, distribution.KeyspaceEnd{}, false
	}
	return first.Start, distribution.KeyspaceEnd{Point: after.Start}, true
}

func responsePayloadBytes(resp *ShardResponse) uint64 {
	if resp == nil {
		return 0
	}
	var total uint64
	for i := range resp.Columns {
		total = saturatingPayloadAdd(total, uint64(len(resp.Columns[i].Name)))
	}
	total = saturatingPayloadAdd(total, resp.Rows.PayloadBytes())
	for _, record := range resp.Records {
		for _, field := range record {
			total = saturatingPayloadAdd(total, uint64(len(field.Bytes)))
		}
	}
	total = saturatingPayloadAdd(total, uint64(len(resp.ErrorMessage)))
	total = saturatingPayloadAdd(total, uint64(len(resp.DocumentScan.Next)))
	total = saturatingPayloadAdd(total, uint64(len(resp.Transaction.Record)))
	return total
}

func saturatingPayloadAdd(left, right uint64) uint64 {
	if ^uint64(0)-left < right {
		return ^uint64(0)
	}
	return left + right
}

func clippedUint32(value int64) uint32 {
	if value <= 0 {
		return 0
	}
	if value > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(value)
}

func clippedUint32FromUint64(value uint64) uint32 {
	if value > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(value)
}

// requestContext derives the execution context for one request from the server's
// base context, applying the request's deadline budget or the configured default.
// Deriving from the base context lets Close cancel an in-flight execution.
func (s *Server) requestContext(req *ShardRequest) (context.Context, context.CancelFunc) {
	budget := req.Deadline
	if budget <= 0 {
		budget = s.opts.DefaultRequestDeadline
	}
	if budget <= 0 {
		return context.WithCancel(s.baseCtx)
	}
	return context.WithTimeout(s.baseCtx, budget)
}
