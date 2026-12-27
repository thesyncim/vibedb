package gatewayruntime

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/servicetls"
	vibejson "github.com/thesyncim/vibejson"
)

func dialGatewayTCP(ctx context.Context, address string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, "tcp", address)
}

func newGatewayWithDial(catalogPath string, dial gateway.DialFunc,
	internalAuthority serviceauthz.Authority, guard gateway.ResourceAdmissionGuard,
	slowThreshold time.Duration, slowObserver gateway.SlowQueryObserver) (*gateway.Executor, *gateway.CatalogHolder, error) {
	snap, err := gateway.LoadSnapshot(catalogPath)
	if err != nil {
		return nil, nil, err
	}
	holder := gateway.NewCatalogHolder(snap)
	refresher := gateway.NewFileCatalogRefresher(catalogPath, holder)
	exec := gateway.NewExecutor(gateway.NewClient(dial), holder, gateway.Options{
		Refresh: refresher.Refresh, InternalAuthority: internalAuthority,
		ResourceGuard: guard, SlowQueryThreshold: slowThreshold, SlowQueryObserver: slowObserver,
	})
	return exec, holder, nil
}

func newReplicatedCatalogGateway(
	ctx context.Context,
	bootstrapPath string,
	routeSeedPath string,
	tlsProfile *rafttransport.PeerTLS,
	devPlaintext bool,
	internalAuthority serviceauthz.Authority,
	bootstrapIfMissing bool,
	relation replication.RelationID,
	attempts int,
	attemptTimeout time.Duration,
	handshakeTimeout time.Duration,
	maxConnections int,
	maxHandshakes int,
	journalPath string,
	clientID replication.ID128,
	retryHome replication.RetryHome,
	lease time.Duration,
	participants gateway.GatewayParticipantScanner,
	guard gateway.ResourceAdmissionGuard,
	slowThreshold time.Duration,
	slowObserver gateway.SlowQueryObserver,
	clock *hlc.Clock,
	injected gateway.ReplicatedRoundTripper,
) (*gateway.Executor, *gateway.CatalogHolder, *gateway.ReplicatedCatalogAuthority,
	*gateway.ReplicatedExecutor, *gateway.AuthenticatedReplicatedClient, error) {
	if !devPlaintext && (maxConnections < 2 || maxHandshakes < 2) {
		// Catalog/topology traffic must retain one slot while public data is
		// saturated. A one-slot secure pool cannot provide that liveness fence.
		return nil, nil, nil, nil, nil, gateway.ErrReplicatedTLSProfile
	}
	distributionName := gateway.ReplicatedCatalogDistribution
	shardID := gateway.ReplicatedCatalogShard
	bootstrap, routeSeed, routeSeedState, err := loadReplicatedCatalogSeeds(
		bootstrapPath, routeSeedPath,
	)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	route, ok := routeSeed.ResolveReplicatedRoute(distributionName, shardID, replicas[:0])
	if !ok {
		return nil, nil, nil, nil, nil, gateway.ErrReplicatedCatalogMissing
	}
	var nativeClient gateway.ReplicatedRoundTripper
	var replicatedPool *gateway.AuthenticatedReplicatedClient
	var poolTransferred bool
	if injected != nil {
		// Embedded frontends inject the semantic transport owned by the physical
		// node. Catalog NativeSession proposals use this exact boundary too, so
		// they cannot accidentally bypass local authorization with a socket.
		nativeClient = injected
	} else if devPlaintext {
		nativeClient = gateway.TCPReplicatedClient{Dial: dialGatewayTCP}
	} else {
		replicatedPool, err = gateway.NewAuthenticatedReplicatedClient(
			gateway.AuthenticatedReplicatedClientOptions{
				TLS:               tlsProfile,
				Dial:              dialGatewayTCP,
				HandshakeDeadline: servicetls.FixedDeadline(handshakeTimeout),
				MaxConnections:    maxConnections, MaxPerEndpoint: maxConnections,
				MaxIdlePerEndpoint: min(maxConnections, 8), MaxHandshakes: maxHandshakes,
				MaxWaiters: maxConnections, MaxIdleAge: 30 * time.Second,
				MaxLifetime: 15 * time.Minute,
			},
		)
		if err != nil {
			return nil, nil, nil, nil, nil, err
		}
		// Startup owns the pool until it returns a live executor. A completed
		// handoff also releases the pool, even when it returns a nil error.
		defer func() {
			if !poolTransferred {
				_ = replicatedPool.Close()
			}
		}()
		nativeClient = replicatedPool
	}
	replicated, err := gateway.NewReplicatedExecutor(nativeClient, attempts, attemptTimeout)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	holder := gateway.NewCatalogHolder(nil)
	currentJournalPath := journalPath
	handoffPath := catalogSessionHandoffPath(journalPath)
	handoff, handoffFound, handoffErr := loadCatalogSessionHandoff(handoffPath)
	if handoffErr != nil {
		return nil, nil, nil, nil, nil, handoffErr
	}
	if handoffFound && !catalogSessionHandoffPathsValid(handoff, journalPath) {
		return nil, nil, nil, nil, nil, gateway.ErrReplicatedCatalogConflict
	}
	if handoffFound {
		var resumeErr error
		currentJournalPath, resumeErr = catalogSessionResumeJournalPath(handoff, journalPath)
		if resumeErr != nil {
			return nil, nil, nil, nil, nil, resumeErr
		}
	}
	newSession := func(sessionRoute gateway.ReplicatedRoute, sessionJournalPath string,
		bootstrapSnapshot *gateway.Snapshot) (*gateway.NativeSession, error) {
		binding, bindingErr := gateway.NativeSessionJournalBinding(
			sessionRoute, string(distributionName), string(shardID),
			[]byte{replicatedCatalogControllerTenant}, relation,
			serviceauthz.CapabilityTopology,
		)
		if bindingErr != nil {
			return nil, bindingErr
		}
		journal, journalErr := gateway.OpenNativeSessionJournal(
			gateway.NativeSessionJournalOptions{
				Path: sessionJournalPath, ClientID: clientID, RetryHome: retryHome,
				MaxCommandBytes: replication.MaxCommandBytes, Binding: binding,
			},
		)
		if journalErr != nil {
			return nil, journalErr
		}
		return gateway.NewNativeSession(gateway.NativeSessionOptions{
			Executor: replicated, Route: sessionRoute,
			CatalogBootstrap: bootstrapSnapshot,
			Distribution:     string(distributionName), Shard: string(shardID),
			Tenant: []byte{replicatedCatalogControllerTenant}, ClientID: clientID,
			RetryHome: retryHome, Resolver: gateway.BaseRelationResolver{Relation: relation},
			Journal: journal, ProposalCapability: serviceauthz.CapabilityTopology,
			MaxRelationBatches: 1, MaxMutations: gateway.MaxReplicatedCatalogBatchMutations,
			InitialCommandBytes: 4 << 10, MaxCommandBytes: replication.MaxCommandBytes,
		})
	}
	authorizedContext, err := serviceauthz.WithAuthority(ctx, internalAuthority)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	openAndSettle := func(targetRoute gateway.ReplicatedRoute, path string, snapshot *gateway.Snapshot) (*gateway.NativeSession, error) {
		nextSession, openErr := newSession(targetRoute, path, snapshot)
		if openErr != nil {
			return nil, openErr
		}
		if openErr = settleReplicatedCatalogSessionStartup(authorizedContext, nextSession, attempts, lease); openErr != nil {
			return nil, openErr
		}
		return nextSession, nil
	}
	handoffState := &replicatedCatalogHandoff{
		journalPath:        journalPath,
		currentJournalPath: currentJournalPath,
		handoffPath:        handoffPath,
		handoff:            handoff,
		handoffFound:       handoffFound,
		routeSeedState:     routeSeedState,
		routeSeed:          routeSeed,
		route:              route,
		relation:           relation,
		holder:             holder,
		authorizedContext:  authorizedContext,
		attempts:           attempts,
		lease:              lease,
		newSession:         newSession,
		openAndSettle:      openAndSettle,
	}
	if err = handoffState.resume(); err != nil {
		return nil, nil, nil, nil, nil, err
	}
	routeSeedState, routeSeed, route = handoffState.routeSeedState, handoffState.routeSeed, handoffState.route
	currentJournalPath = handoffState.currentJournalPath
	_, routeSeedExists := routeSeedState.Active()
	session := handoffState.resumedSession
	if session == nil {
		session, err = newSession(route, currentJournalPath, routeSeed)
	}
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	err = settleReplicatedCatalogSessionStartup(
		authorizedContext, session, attempts, lease,
	)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	handoffState.currentSession = session
	authority, err := gateway.NewReplicatedCatalogAuthority(gateway.ReplicatedCatalogAuthorityOptions{
		Executor: replicated, Route: route, Relation: relation, Holder: holder, Session: session,
		Authority: internalAuthority, SessionRollover: handoffState.rollover, GatewayParticipants: participants,
	})
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	if !bootstrapIfMissing && !routeSeedExists {
		_, err = waitReplicatedCatalogBootstrap(ctx, authority, attempts, attemptTimeout)
	} else {
		_, err = authority.Read(ctx)
	}
	if err != nil && (!bootstrapIfMissing ||
		!errors.Is(err, gateway.ErrReplicatedCatalogMissing)) {
		return nil, nil, nil, nil, nil, err
	} else if err != nil {
		if routeSeedExists {
			return nil, nil, nil, nil, nil, gateway.ErrReplicatedCatalogConflict
		}
		publishErr := authority.Publish(ctx, 0, bootstrap)
		for retry := 0; retry < attempts && errors.Is(publishErr, gateway.ErrReplicatedCatalogPending); retry++ {
			publishErr = authority.RetryPending(ctx)
		}
		if publishErr != nil &&
			!errors.Is(publishErr, gateway.ErrCatalogGenerationMismatch) &&
			!errors.Is(publishErr, gateway.ErrReplicatedCatalogConflict) {
			return nil, nil, nil, nil, nil, publishErr
		}
		_, err = authority.Read(ctx)
		if err != nil {
			return nil, nil, nil, nil, nil, err
		}
	}
	control, err := authority.InstallReplicatedCatalogRouteSeed(
		ctx, routeSeedPath, bootstrap,
	)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	select {
	case <-control.ShutdownRequired():
		handoffCtx, cancel := context.WithTimeout(
			context.Background(), replicatedCatalogRouteHandoffTimeout(attempts, attemptTimeout),
		)
		err = control.CompleteQuiescedHandoff(handoffCtx)
		cancel()
		return nil, nil, nil, nil, nil, err
	default:
	}
	executor := gateway.NewExecutor(
		&gateway.ReplicatedSQLTransport{Executor: replicated}, holder, gateway.Options{
			Refresh: authority.Refresh, InternalAuthority: internalAuthority,
			ResourceGuard: guard, SlowQueryThreshold: slowThreshold, SlowQueryObserver: slowObserver,
			Clock: clock,
		},
	)
	poolTransferred = true
	return executor, holder, authority, replicated, replicatedPool, nil
}

type replicatedCatalogRouteSeedStartupHooks struct {
	journalPresent   func(string) (bool, error)
	settleOldSession func(context.Context, gateway.ReplicatedRoute) error
}

func recoverReplicatedCatalogRouteSeedStartup(
	ctx context.Context,
	journalPath string,
	active *gateway.Snapshot,
	activeRoute gateway.ReplicatedRoute,
	state gateway.ReplicatedCatalogRouteSeedState,
	hooks replicatedCatalogRouteSeedStartupHooks,
) (*gateway.Snapshot, gateway.ReplicatedRoute,
	gateway.ReplicatedCatalogRouteSeedState, error) {
	if ctx == nil {
		return nil, gateway.ReplicatedRoute{}, gateway.ReplicatedCatalogRouteSeedState{},
			gateway.ErrReplicatedCatalog
	}
	pending, pendingExists := state.Pending()
	if !pendingExists {
		return active, activeRoute, state, nil
	}
	var pendingReplicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	pendingRoute, ok := pending.ResolveReplicatedRoute(
		gateway.ReplicatedCatalogDistribution,
		gateway.ReplicatedCatalogShard,
		pendingReplicas[:0],
	)
	if !ok {
		return nil, gateway.ReplicatedRoute{}, gateway.ReplicatedCatalogRouteSeedState{},
			gateway.ErrReplicatedCatalogMissing
	}
	changed := !sameReplicatedCatalogRoute(activeRoute, pendingRoute)
	if changed {
		if hooks.journalPresent == nil || hooks.settleOldSession == nil {
			return nil, gateway.ReplicatedRoute{}, gateway.ReplicatedCatalogRouteSeedState{},
				gateway.ErrReplicatedCatalog
		}
		present, err := hooks.journalPresent(journalPath)
		if err != nil {
			return nil, gateway.ReplicatedRoute{}, gateway.ReplicatedCatalogRouteSeedState{}, err
		}
		if present {
			// The callback must reopen the journal under activeRoute—not the
			// candidate binding—and settle Retire→Release→destroy exactly.
			if err = hooks.settleOldSession(ctx, activeRoute); err != nil {
				return nil, gateway.ReplicatedRoute{}, gateway.ReplicatedCatalogRouteSeedState{}, err
			}
		}
	}
	refreshed, err := state.PromotePendingAndReload()
	if err != nil {
		return nil, gateway.ReplicatedRoute{}, gateway.ReplicatedCatalogRouteSeedState{}, err
	}
	// The predecessor has been durably settled before the candidate is
	// promoted. Returning the new route lets startup continue on the live
	// binding; a process restart is no longer the normal route-change path.
	return pending, pendingRoute, refreshed, nil
}

func handleConnPolicy(ctx context.Context, conn net.Conn, exec *gateway.Executor,
	data nativeDataReader, logf func(string, ...any), authorize func(serviceauthz.Capability) bool) {
	handleConnPolicyDurable(ctx, conn, exec, data, nil, logf, authorize)
}

// handleConnPolicyDurable borrows request bytes from the connection scanner
// for one iteration. Cancellation closes the connection to unblock reads.
func handleConnPolicyDurable(ctx context.Context, conn net.Conn, exec *gateway.Executor,
	data nativeDataReader, durable durableRequestService, logf func(string, ...any),
	authorize func(serviceauthz.Capability) bool,
) {
	ctx = serviceauthz.FrontendConnectionContextFromConn(ctx, conn)
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	scanner := bufio.NewScanner(conn)
	// The buffer grows on demand; only a catalog forwarding command
	// may use the larger bound, checked below.
	scanner.Buffer(make([]byte, 4096), max(maxServeRequestBytes, maxGatewayCatalogForwardRequest))
	writer := vibejson.NewWriter(conn)
	var nativeRequest nativeDataWireRequest
	var nativeResponseScratch nativeDataResponseScratch
	var req serveRequest
	var requestScratch serveRequestDecodeScratch
	for scanner.Scan() {
		line := scanner.Bytes()
		kind := classifyServeEnvelope(line)
		if len(line) > maxServeRequestBytes && kind != serveCatalogForward {
			return // as bufio.ErrTooLong at the request bound
		}
		switch kind {
		case serveCatalogForward, serveDDLForward:
			owner, _ := ctx.Value(gatewayDDLForwardContextKey{}).(*gatewayDDLForwardOwner)
			serveGatewayDDLForward(ctx, conn, owner, line)
			return
		case serveStandard:
			// Cluster control starts with "format" and shares the authenticated
			// listener. Dispatch it before falling back to SQL.
			if clusterControlRequestCandidate(line) {
				if server := clusterControlServerFromContext(ctx); server != nil {
					if err := server.ServeLine(ctx, conn, line); err != nil && ctx.Err() == nil {
						logf("gateway: cluster control: %v", err)
					}
					return
				}
			}
		case serveIssuerOpen:
			var request issuerOpenWireRequest
			authority, authenticated := serviceauthz.FromContext(ctx)
			if decodeIssuerOpenRequest(line, &request) != nil || !authenticated {
				if writeServeResponse(writer, &serveResponse{Error: errInvalidIssuerOpen.Error()}) != nil {
					return
				}
				continue
			}
			if authorize != nil && !authorize(serviceauthz.CapabilityDataWrite) {
				if writeServeResponse(writer, &serveResponse{Error: "authorization denied"}) != nil {
					return
				}
				continue
			}
			if durable == nil {
				if writeServeResponse(writer, &serveResponse{Error: errDurableExecBatchUnavailable.Error()}) != nil {
					return
				}
				continue
			}
			result, openErr := durable.OpenIssuer(ctx, authority, request.Open)
			if openErr != nil || result.Installation != request.Open.Installation ||
				result.Epoch != request.Open.Epoch || result.LaneOrdinal != request.Open.LaneOrdinal ||
				result.GrantDigest == (replication.Digest{}) {
				message := errDurableExecBatchUnavailable.Error()
				if openErr != nil {
					message = openErr.Error()
				}
				if writeServeResponse(writer, &serveResponse{Error: message}) != nil {
					return
				}
				continue
			}
			if writeIssuerOpenResponse(writer, result) != nil {
				return
			}
			continue
		case serveBatchAck:
			var request durableExecBatchAckWireRequest
			authority, authenticated := serviceauthz.FromContext(ctx)
			if decodeDurableExecBatchAckRequest(line, &request) != nil || !authenticated {
				if writeServeResponse(writer, &serveResponse{Error: errInvalidDurableExecBatchAckRequest.Error()}) != nil {
					return
				}
				continue
			}
			if authorize != nil && !authorize(serviceauthz.CapabilityDataWrite) {
				if writeServeResponse(writer, &serveResponse{Error: "authorization denied"}) != nil {
					return
				}
				continue
			}
			if durable == nil {
				if writeServeResponse(writer, &serveResponse{Error: errDurableExecBatchUnavailable.Error()}) != nil {
					return
				}
				continue
			}
			response, ackErr := durable.AckExecBatch(ctx, authority, request)
			if ackErr != nil {
				if writeServeResponse(writer, &serveResponse{Error: ackErr.Error()}) != nil {
					return
				}
				continue
			}
			if writeDurableExecBatchAckResponse(writer, &response) != nil {
				return
			}
			continue
		case serveNativeData:
			if err := decodeNativeDataRequest(line, &nativeRequest); err != nil {
				response := nativeDataError(nativeDataResponseInvalidRequest, false)
				if writeNativeDataConnResponse(conn, &response, &nativeResponseScratch, defaultNativeResponseWriteTimeout) != nil {
					return
				}
				continue
			}
			required := serviceauthz.CapabilityDataRead
			if nativeRequest.Operation != nativeDataOperationGet {
				required = serviceauthz.CapabilityDataWrite
			}
			if authorize != nil && !authorize(required) {
				response := nativeDataError(nativeDataResponseUnauthorized, false)
				if err := writeNativeDataConnResponse(conn, &response, &nativeResponseScratch, defaultNativeResponseWriteTimeout); err != nil {
					return
				}
				continue
			}
			var response nativeDataWireResponse
			if data == nil {
				response = nativeDataError(nativeDataResponseUnavailable, true)
			} else {
				response = executeNativeDataRead(ctx, data, &nativeRequest)
			}
			writeErr := writeNativeDataConnResponse(conn, &response, &nativeResponseScratch, defaultNativeResponseWriteTimeout)
			response.release()
			if writeErr != nil {
				if ctx.Err() == nil {
					logf("gateway: encode native response: %v", writeErr)
				}
				return
			}
			continue
		}
		backupValid := kind == serveBackup && validateGatewayBackupEnvelope(line) == nil
		var decodeErr error
		if kind == serveExecBatch {
			decodeErr = decodeDurableExecBatchRequest(line, &req, &requestScratch)
		}
		if kind != serveExecBatch || decodeErr != nil {
			// Preserve the public error response for malformed structured
			// input. A valid exec_batch takes only one decode pass.
			decodeErr = decodeServeRequest(line, &req, &requestScratch)
		}
		if decodeErr != nil {
			if ctx.Err() == nil {
				logf("gateway: decode request: %v", decodeErr)
			}
			return
		}
		// get/put/delete belong exclusively to the canonical native namespace.
		// Reordered or escaped spellings may never fall through to legacy SQL
		// execution or its string error schema.
		if req.Op == "get" || req.Op == "put" || req.Op == "delete" {
			response := nativeDataError(nativeDataResponseInvalidRequest, false)
			if writeNativeDataConnResponse(conn, &response, &nativeResponseScratch, defaultNativeResponseWriteTimeout) != nil {
				return
			}
			continue
		}
		if req.Op == "read_batch" {
			batchRequest, buildErr := buildNativeSQLBatchReadRequest(req)
			if buildErr != nil {
				response := nativeDataError(nativeDataResponseInvalidRequest, false)
				if writeNativeDataConnResponse(conn, &response, &nativeResponseScratch, defaultNativeResponseWriteTimeout) != nil {
					return
				}
				continue
			}
			if authorize != nil && !authorize(serviceauthz.CapabilityDataRead) {
				response := nativeDataError(nativeDataResponseUnauthorized, false)
				if writeNativeDataConnResponse(conn, &response, &nativeResponseScratch, defaultNativeResponseWriteTimeout) != nil {
					return
				}
				continue
			}
			batchReader, available := data.(nativeSQLBatchReader)
			if !available {
				response := nativeDataError(nativeDataResponseUnavailable, true)
				if writeNativeDataConnResponse(conn, &response, &nativeResponseScratch, defaultNativeResponseWriteTimeout) != nil {
					return
				}
				continue
			}
			result, readErr := batchReader.ReadSQLBatch(ctx, batchRequest)
			if readErr != nil {
				response := nativeDataResponseForError(readErr)
				if writeNativeDataConnResponse(conn, &response, &nativeResponseScratch, defaultNativeResponseWriteTimeout) != nil {
					return
				}
				continue
			}
			response := nativeSQLBatchWireResponse{
				Result: &result, Expected: len(batchRequest.Queries), Maximum: batchRequest.MaxResultBytes,
			}
			validationErr := validateNativeSQLBatchResponse(&response)
			if validationErr != nil {
				result.Release()
				encoded := nativeDataResponseForError(validationErr)
				if writeNativeDataConnResponse(conn, &encoded, &nativeResponseScratch, defaultNativeResponseWriteTimeout) != nil {
					return
				}
				continue
			}
			writeErr := writeNativeSQLBatchConnResponse(
				conn, writer, &response, defaultNativeResponseWriteTimeout,
			)
			result.Release()
			if writeErr != nil {
				if ctx.Err() == nil {
					logf("gateway: encode replicated SQL batch response: %v", writeErr)
				}
				return
			}
			continue
		}
		if authorize != nil && !authorize(serveRequestCapability(&req)) {
			if err := writeServeResponse(writer, &serveResponse{Error: "authorization denied"}); err != nil {
				return
			}
			continue
		}
		if req.Op == "metrics" {
			if !validGatewayMetricsRequest(req) {
				if writeServeResponse(writer, &serveResponse{Error: "invalid metrics request"}) != nil {
					return
				}
				continue
			}
			metrics := exec.Metrics()
			if writeServeResponse(writer, &serveResponse{Metrics: &metrics,
				DistributedMetrics: gatewayDistributedMetricsFromContext(ctx),
				ControllerMetrics:  gatewayControllerMetricsFromContext(ctx)}) != nil {
				return
			}
			continue
		}
		if gatewayBackupOperation(req.Op) {
			if !backupValid {
				if writeServeResponse(writer, &serveResponse{Error: errInvalidGatewayBackupRequest.Error()}) != nil {
					return
				}
				continue
			}
			if writeServeResponse(writer, executeGatewayBackup(
				ctx, gatewayBackupOperatorFromContext(ctx), req,
			)) != nil {
				return
			}
			continue
		}
		if req.Op == "exec_batch" {
			// The public RF3 batch endpoint is durable-only. Raw identity-field
			// presence must never be inferred from decoded nonzero values: an
			// explicit zero/empty field is malformed structured input, not a
			// downgrade to the legacy unsequenced executor.
			if kind != serveExecBatch || !req.wireIdentitySet {
				if writeServeResponse(writer, &serveResponse{Error: errInvalidDurableExecBatch.Error()}) != nil {
					return
				}
				continue
			}
			authority, authenticated := serviceauthz.FromContext(ctx)
			if !authenticated {
				if writeServeResponse(writer, &serveResponse{Error: errDurableExecBatchUnavailable.Error()}) != nil {
					return
				}
				continue
			}
			if err := writeServeResponse(writer, executeDurableExecBatch(ctx, durable, authority, req)); err != nil {
				return
			}
			continue
		}
		if err := writeServeResponse(writer, execRequest(ctx, exec, req)); err != nil {
			if ctx.Err() == nil {
				logf("gateway: encode response: %v", err)
			}
			return
		}
	}
	if err := scanner.Err(); err != nil && ctx.Err() == nil {
		logf("gateway: decode request: %v", err)
	}
}

func execRequest(ctx context.Context, exec *gateway.Executor, req serveRequest) *serveResponse {
	switch req.Op {
	case "exec_batch":
		// Public exec_batch is admitted only by handleConnPolicyDurable after
		// strict raw GrantReference validation. No decoded request can enter an
		// unsequenced fallback through this helper.
		return &serveResponse{Error: errDurableExecBatchUnavailable.Error()}
	case "exec", "", "query":
	default:
		return &serveResponse{Error: fmt.Sprintf("unknown operation %q", req.Op)}
	}
	q, err := buildQuery(req)
	if err != nil {
		return &serveResponse{Error: err.Error()}
	}
	var res *gateway.Result
	if req.Op == "exec" {
		res, err = exec.Exec(ctx, q)
	} else {
		res, err = exec.Query(ctx, q)
	}
	if err != nil {
		return &serveResponse{Error: err.Error()}
	}
	return encodeResult(res)
}
