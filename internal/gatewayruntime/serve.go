package gatewayruntime

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/serviceerrors"
	"github.com/thesyncim/vibedb/internal/servicetls"
	vibejson "github.com/thesyncim/vibejson"
)

// maxServeRequestBytes bounds one newline-delimited JSON envelope before JSON
// decoding or SQL parsing. Scanner grows only for an actually large request and
// releases the buffer with the connection.
const (
	maxServeRequestBytes              = 1 << 20
	defaultNativeResponseWriteTimeout = 5 * time.Second
)

// The serve subcommand is a routing front-end. It loads an immutable
// catalog generation, refreshes the atomically replaced catalog file after a
// shard reports stale routing metadata, and accepts newline-delimited JSON
// requests over a connection. Each request routes and dispatches against the
// pinned generation: a bounded distributed read by default or one
// single-base-owner write for exec. Independently placed index maintenance may
// add transaction participants behind that exec. Authenticated RF3 serving can
// additionally install an atomic fixed-participant exec_batch service. The
// reply is the merged result. The wire form is a minimal JSON envelope; a request
// carries SQL, typed parameters, and an operational class. The static command
// exposes only single-base-owner statements through exec. Authenticated RF3
// mode also installs the durable exec_batch service; static serving never
// routes public exec_batch into the general library batch API. The pinned
// catalog and shared SQL planner derive placement, shard constraints, merge
// order, and the global limit. The envelope itself is decoded and emitted with
// vibejson.

// serveRequest is one query envelope a client sends. SQL and its typed
// parameters are the only semantic inputs; clients cannot override routing or
// merge metadata independently of the statement.
type serveRequest struct {
	// Op selects the gateway operation: the empty value and "query" are the
	// read path; "read_batch" is the RF3 exact-point SQL vector; "exec" is the
	// single-base-owner write path; authenticated durable RF3 "exec_batch" uses
	// Statements and applies one Class to the complete atomic batch.
	Op string `json:"op,omitempty"`
	// RequestID is the caller's fixed 128-bit hexadecimal idempotency key for
	// an RF3 exec_batch. It remains ingress metadata and never enters Raft as a
	// table or SQL string.
	RequestID      string `json:"request_id,omitempty"`
	InstallationID string `json:"installation_id,omitempty"`
	IssuerEpoch    uint64 `json:"issuer_epoch,omitempty"`
	LaneOrdinal    uint16 `json:"lane_ordinal,omitempty"`
	GrantDigest    string `json:"grant_digest,omitempty"`
	IssuerSequence uint64 `json:"issuer_sequence,omitempty"`
	// Legacy fields remain decode-only; the strict raw exec_batch decoder rejects
	// them and public dispatch has no unsequenced fallback.
	IssuerLane          string `json:"issuer_lane,omitempty"`
	IssuerAuthenticator string `json:"issuer_authenticator,omitempty"`
	SQL                 string `json:"sql"`
	Class               string `json:"class,omitempty"`
	// MaxResultBytes is required by read_batch and bounds its complete JSON
	// success response, including documents and the per-group observation vector.
	MaxResultBytes uint32 `json:"max_result_bytes,omitempty"`
	BackupID       string `json:"backup_id,omitempty"`
	// AllowPartialTransactions opts a backup out of the default consistent
	// cut: each group exports its own latest state, so a transaction across
	// groups can be captured in only some of them.
	AllowPartialTransactions bool             `json:"allow_partial_transactions,omitempty"`
	SnapshotTimestamp        uint64           `json:"snapshot_timestamp,omitempty"`
	SnapshotLogical          int32            `json:"snapshot_logical,omitempty"`
	Params                   []serveParam     `json:"params,omitempty"`
	Statements               []serveStatement `json:"statements,omitempty"`

	// wireIdentity is populated directly into fixed storage by the compiled
	// ingress decoder. It avoids materializing three hexadecimal identities as
	// strings and avoids decoding a structured exec_batch twice.
	wireIdentity    durableExecBatchIdentity
	wireIdentitySet bool
	wireSQL         []byte
}

type serveStatement struct {
	SQL     string       `json:"sql"`
	Params  []serveParam `json:"params,omitempty"`
	wireSQL []byte
}

// serveParam is one typed bound parameter in placeholder order.
type serveParam struct {
	Kind     string `json:"kind"`
	Bool     bool   `json:"bool,omitempty"`
	Text     string `json:"text,omitempty"`
	wireKind serveParamKind
	wireText []byte
}

// serveResponse is the merged reply plus the routing metadata a client reads for
// observability. Rows carries each cell as raw JSON (a null cell is the JSON
// literal null); Error is set instead when the operation failed.
type serveResponse struct {
	Kind                    string                          `json:"kind,omitempty"`
	Columns                 []string                        `json:"columns,omitempty"`
	Rows                    [][]serveRawValue               `json:"rows,omitempty"`
	RowsAffected            int64                           `json:"rows_affected,omitempty"`
	Route                   string                          `json:"route,omitempty"`
	Generation              uint64                          `json:"generation,omitempty"`
	ShardsFanned            int                             `json:"shards_fanned,omitempty"`
	Retries                 int                             `json:"retries,omitempty"`
	TransactionID           replication.ID128               `json:"-"`
	Committed               bool                            `json:"committed,omitempty"`
	OutcomeUnknown          bool                            `json:"outcome_unknown,omitempty"`
	DurableAck              *durableExecBatchAckWireRequest `json:"-"`
	Metrics                 *gateway.MetricsSnapshot        `json:"metrics,omitempty"`
	DistributedMetrics      *gateway.DistributedMetrics     `json:"-"`
	ControllerMetrics       *gatewayControllerMetrics       `json:"-"`
	BackupID                [32]byte                        `json:"-"`
	BackupStage             uint64                          `json:"backup_stage,omitempty"`
	BackupProof             [32]byte                        `json:"-"`
	BackupConsistent        bool                            `json:"-"`
	BackupSnapshotTimestamp hlc.Timestamp                   `json:"-"`
	BackupReleased          bool                            `json:"-"`
	BackupList              []clusterbackup.BackupSummary   `json:"-"`
	BackupListed            bool                            `json:"-"`
	Error                   string                          `json:"error,omitempty"`
}

var errServeResponseTransactionState = errors.New(
	"vibedb-gateway: invalid transaction response state",
)

// serveRawValue is one already-encoded JSON cell. The methods preserve test and
// client interoperability with encoding/json without using it in the server;
// production output writes the bytes directly through vibejson.Writer.
type serveRawValue []byte

func (r serveRawValue) MarshalJSON() ([]byte, error) { return r, nil }

func (r *serveRawValue) UnmarshalJSON(src []byte) error {
	*r = append((*r)[:0], src...)
	return nil
}

type repeatedFlag []string

func (values *repeatedFlag) String() string { return strings.Join(*values, ",") }
func (values *repeatedFlag) Set(value string) error {
	if value == "" || len(*values) >= servicetls.AbsoluteMaxIdentities {
		return servicetls.ErrInvalidProfile
	}
	*values = append(*values, value)
	return nil
}

func nonCanceledError(err error, shutdownCause ...error) error {
	return serviceerrors.Without(err, append(shutdownCause, context.Canceled)...)
}

// requireLoopbackListen keeps the explicitly selected unauthenticated
// development protocol from becoming a remotely reachable query endpoint.
func requireLoopbackListen(address string) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("listen address %q is invalid: %w", address, err)
	}
	if host == "localhost" {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("listen address %q must be loopback; remote unauthenticated serving is refused", address)
	}
	return nil
}

// newGateway loads the initial catalog generation and returns an executor that
// dispatches leader-only strong reads over the default TCP client. A stale
// shard refusal reloads the same crash-safe catalog path, publishing only a
// strictly newer valid generation.
func newGateway(catalogPath string) (*gateway.Executor, *gateway.CatalogHolder, error) {
	return newGatewayWithDial(catalogPath, nil, serviceauthz.Authority{}, nil, 0, nil)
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
	shardDial gateway.DialFunc,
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
	injected ...gateway.ReplicatedRoundTripper,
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
	if len(injected) > 1 {
		return nil, nil, nil, nil, nil, gateway.ErrReplicatedRoute
	} else if len(injected) == 1 && injected[0] != nil {
		// Embedded frontends inject the semantic transport owned by the physical
		// node. Catalog NativeSession proposals use this exact boundary too, so
		// they cannot accidentally bypass local authorization with a socket.
		nativeClient = injected[0]
	} else if devPlaintext {
		nativeClient = gateway.TCPReplicatedClient{Dial: func(ctx context.Context, address string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", address)
		}}
	} else {
		perEndpoint := maxConnections
		replicatedPool, err = gateway.NewAuthenticatedReplicatedClient(
			gateway.AuthenticatedReplicatedClientOptions{
				TLS: tlsProfile,
				Dial: func(ctx context.Context, address string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, "tcp", address)
				},
				HandshakeDeadline: servicetls.FixedDeadline(handshakeTimeout),
				MaxConnections:    maxConnections, MaxPerEndpoint: perEndpoint,
				MaxIdlePerEndpoint: min(perEndpoint, 8), MaxHandshakes: maxHandshakes,
				MaxWaiters: maxConnections, MaxIdleAge: 30 * time.Second,
				MaxLifetime: 15 * time.Minute,
			},
		)
		if err != nil {
			return nil, nil, nil, nil, nil, err
		}
		nativeClient = replicatedPool
	}
	replicated, err := gateway.NewReplicatedExecutor(nativeClient, attempts, attemptTimeout)
	if err != nil {
		if replicatedPool != nil {
			_ = replicatedPool.Close()
		}
		return nil, nil, nil, nil, nil, err
	}
	holder := gateway.NewCatalogHolder(nil)
	currentJournalPath := journalPath
	handoffPath := catalogSessionHandoffPath(journalPath)
	handoff, handoffFound, handoffErr := loadCatalogSessionHandoff(handoffPath)
	if handoffErr != nil {
		if replicatedPool != nil {
			_ = replicatedPool.Close()
		}
		return nil, nil, nil, nil, nil, handoffErr
	}
	if handoffFound && !catalogSessionHandoffPathsValid(handoff, journalPath) {
		if replicatedPool != nil {
			_ = replicatedPool.Close()
		}
		return nil, nil, nil, nil, nil, gateway.ErrReplicatedCatalogConflict
	}
	if handoffFound {
		var resumeErr error
		currentJournalPath, resumeErr = catalogSessionResumeJournalPath(handoff, journalPath)
		if resumeErr != nil {
			if replicatedPool != nil {
				_ = replicatedPool.Close()
			}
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
		if replicatedPool != nil {
			_ = replicatedPool.Close()
		}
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
		if replicatedPool != nil {
			_ = replicatedPool.Close()
		}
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
		if replicatedPool != nil {
			_ = replicatedPool.Close()
		}
		return nil, nil, nil, nil, nil, err
	}
	err = settleReplicatedCatalogSessionStartup(
		authorizedContext, session, attempts, lease,
	)
	if err != nil {
		if replicatedPool != nil {
			_ = replicatedPool.Close()
		}
		return nil, nil, nil, nil, nil, err
	}
	handoffState.currentSession = session
	rollover := handoffState.rollover
	authority, err := gateway.NewReplicatedCatalogAuthority(gateway.ReplicatedCatalogAuthorityOptions{
		Executor: replicated, Route: route, Relation: relation, Holder: holder, Session: session,
		Authority: internalAuthority, SessionRollover: rollover, GatewayParticipants: participants,
	})
	if err != nil {
		if replicatedPool != nil {
			_ = replicatedPool.Close()
		}
		return nil, nil, nil, nil, nil, err
	}
	if !bootstrapIfMissing && !routeSeedExists {
		_, err = waitReplicatedCatalogBootstrap(ctx, authority, attempts, attemptTimeout)
	} else {
		_, err = authority.Read(ctx)
	}
	if err != nil && (!bootstrapIfMissing ||
		!errors.Is(err, gateway.ErrReplicatedCatalogMissing)) {
		if replicatedPool != nil {
			_ = replicatedPool.Close()
		}
		return nil, nil, nil, nil, nil, err
	} else if err != nil {
		if routeSeedExists {
			if replicatedPool != nil {
				_ = replicatedPool.Close()
			}
			return nil, nil, nil, nil, nil, gateway.ErrReplicatedCatalogConflict
		}
		publishErr := authority.Publish(ctx, 0, bootstrap)
		for retry := 0; retry < attempts && errors.Is(publishErr, gateway.ErrReplicatedCatalogPending); retry++ {
			publishErr = authority.RetryPending(ctx)
		}
		if publishErr != nil &&
			!errors.Is(publishErr, gateway.ErrCatalogGenerationMismatch) &&
			!errors.Is(publishErr, gateway.ErrReplicatedCatalogConflict) {
			if replicatedPool != nil {
				_ = replicatedPool.Close()
			}
			return nil, nil, nil, nil, nil, publishErr
		}
		_, err = authority.Read(ctx)
		if err != nil {
			if replicatedPool != nil {
				_ = replicatedPool.Close()
			}
			return nil, nil, nil, nil, nil, err
		}
	}
	control, err := authority.InstallReplicatedCatalogRouteSeed(
		ctx, routeSeedPath, bootstrap,
	)
	if err != nil {
		if replicatedPool != nil {
			_ = replicatedPool.Close()
		}
		return nil, nil, nil, nil, nil, err
	}
	select {
	case <-control.ShutdownRequired():
		handoffCtx, cancel := context.WithTimeout(
			context.Background(), replicatedCatalogRouteHandoffTimeout(attempts, attemptTimeout),
		)
		err = control.CompleteQuiescedHandoff(handoffCtx)
		cancel()
		if replicatedPool != nil {
			_ = replicatedPool.Close()
		}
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
	return executor, holder, authority, replicated, replicatedPool, nil
}

// settleReplicatedCatalogSessionStartup spans the normal election window while
// preserving the native session's exact durable command. A pending journal is
// never replaced: only RetryPending is allowed until it returns a terminal
// proof. A fresh open or renewal may be retried only while it has not been
// admitted; once admission is ambiguous the loop switches permanently to the
// retained bytes. Deterministic validation/authentication errors fail at once.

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

// serveGateway accepts connections until ctx is canceled, then closes the
// listener and drains in-flight connections. It returns nil on a signaled
// shutdown and the accept error otherwise.
func serveGateway(ctx context.Context, listener net.Listener, exec *gateway.Executor, logf func(string, ...any)) error {
	return serveGatewayData(ctx, listener, exec, nil, logf)
}

func serveGatewayData(
	ctx context.Context,
	listener net.Listener,
	exec *gateway.Executor,
	data nativeDataReader,
	logf func(string, ...any),
) error {
	return serveGatewayDurableData(ctx, listener, exec, data, nil, logf)
}

func serveGatewayDurableData(
	ctx context.Context,
	listener net.Listener,
	exec *gateway.Executor,
	data nativeDataReader,
	durable durableRequestService,
	logf func(string, ...any),
) error {
	ctx, cancel := context.WithCancel(ctx)
	recoverGatewayAtStart(ctx, exec, logf)
	// Closing the listener when ctx is done unblocks a blocked Accept, so a
	// signal shuts the loop down without a poll.
	stopListener := context.AfterFunc(ctx, func() { _ = listener.Close() })

	var wg sync.WaitGroup
	defer func() {
		cancel()
		_ = listener.Close()
		wg.Wait()
		stopListener()
	}()
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, errFrontendAdmissionDrained) {
				// Frontend drain closes admission but deliberately leaves the
				// serving context alive. Keep existing native sessions running;
				// the normal runtime drain will cancel this context and join them.
				<-ctx.Done()
				return nil
			}
			return err
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			handleConnPolicyDurable(ctx, conn, exec, data, durable, logf, nil)
		}()
	}
}

// recoverGatewayAtStart runs the one startup recovery pass of the legacy
// journal path in the foreground, before the gateway serves. Later
// recovery is driven by conflicts (gateway.Executor.noteLegacyConflict);
// there is no recovery loop.
func recoverGatewayAtStart(
	ctx context.Context,
	exec *gateway.Executor,
	logf func(string, ...any),
) {
	exec.RecoverAtStart(ctx, func(results []gateway.RecoveryResult, err error) {
		if err != nil {
			logf("gateway: transaction recovery: %v", err)
		}
		if len(results) != 0 {
			logf("gateway: transaction recovery resolved %d coordinator(s)", len(results))
		}
	})
}

func serveAuthenticatedGatewayDurableData(
	ctx context.Context,
	listener net.Listener,
	exec *gateway.Executor,
	data nativeDataReader,
	durable durableRequestService,
	capability *gateway.ClientTLS,
	limits gateway.ClientTLSLimits,
	logf func(string, ...any),
) error {
	ctx, cancel := context.WithCancel(ctx)
	recoverGatewayAtStart(ctx, exec, logf)
	defer cancel()
	servingListener := &gatewayCancellationListener{Listener: listener, ctx: ctx, cancel: cancel}
	err := capability.ServeAuthorizedClients(ctx, servingListener, limits,
		func(ctx context.Context, connection net.Conn) {
			handleConnPolicyDurable(ctx, connection, exec, data, durable, logf,
				func(required serviceauthz.Capability) bool {
					return capability.Authorize(ctx, required, nil) == serviceauthz.DecisionAllow
				})
		})
	if errors.Is(err, errFrontendAdmissionDrained) {
		// servicetls waits its accepted workers before returning the sentinel.
		// Do not cancel their context here: an admitted frontend session remains
		// valid until it finishes or the owning Runtime.Drain is requested.
		<-ctx.Done()
		err = nil
	}
	return errors.Join(servingListener.acceptErr, nonCanceledError(err, context.Cause(ctx)))
}

// The TLS server joins accepted streams when Accept returns. A failed
// listener must first cancel those streams so an idle or stalled client cannot
// keep shutdown waiting forever. Preserve the original listener failure even
// though the resulting cancellation is an expected drain signal.
type gatewayCancellationListener struct {
	net.Listener
	ctx       context.Context
	cancel    context.CancelFunc
	acceptErr error
}

func (listener *gatewayCancellationListener) Accept() (net.Conn, error) {
	conn, err := listener.Listener.Accept()
	if errors.Is(err, errFrontendAdmissionDrained) {
		return conn, err
	}
	if err != nil && listener.ctx.Err() == nil {
		listener.acceptErr = err
		listener.cancel()
	}
	return conn, err
}

// handleConn serves newline-delimited JSON requests on one connection until the
// peer disconnects or the server shuts down. Closing the connection when ctx is
// done unblocks a blocked decode so a signaled shutdown drains promptly.

func handleConnPolicy(ctx context.Context, conn net.Conn, exec *gateway.Executor,
	data nativeDataReader, logf func(string, ...any), authorize func(serviceauthz.Capability) bool) {
	handleConnPolicyDurable(ctx, conn, exec, data, nil, logf, authorize)
}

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
		if exactOperationCandidate(line, []byte(`"rbac_forward"`)) || exactOperationCandidate(line, []byte(`"object_forward"`)) {
			owner, _ := ctx.Value(gatewayDDLForwardContextKey{}).(*gatewayDDLForwardOwner)
			serveGatewayDDLForward(ctx, conn, owner, line)
			return
		}
		if len(line) > maxServeRequestBytes {
			return // as bufio.ErrTooLong at the request bound
		}
		if exactOperationCandidate(line, []byte(`"ddl_forward"`)) || exactOperationCandidate(line, []byte(`"ddl_batch_forward"`)) ||
			exactOperationCandidate(line, []byte(`"schema_settle"`)) {
			owner, _ := ctx.Value(gatewayDDLForwardContextKey{}).(*gatewayDDLForwardOwner)
			serveGatewayDDLForward(ctx, conn, owner, line)
			return
		}
		// Cluster-control envelopes use the same authenticated gateway-client
		// listener and canonical NDJSON framing as query traffic.  Dispatch them
		// before the SQL/native grammars so an operator request cannot be
		// interpreted as a user operation with a coincidentally similar field.
		if clusterControlRequestCandidate(line) {
			if server := clusterControlServerFromContext(ctx); server != nil {
				if err := server.ServeLine(ctx, conn, line); err != nil && ctx.Err() == nil {
					logf("gateway: cluster control: %v", err)
				}
				return
			}
		}
		structuredExecCandidate := durableExecBatchRequestCandidate(line)
		backupCandidate := gatewayBackupRequestCandidate(line)
		backupValid := backupCandidate && validateGatewayBackupEnvelope(line) == nil
		if issuerOpenRequestCandidate(line) {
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
		}
		if durableExecBatchAckRequestCandidate(line) {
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
		}
		if nativeDataRequestCandidate(line) {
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
		var decodeErr error
		if structuredExecCandidate {
			decodeErr = decodeDurableExecBatchRequest(line, &req, &requestScratch)
			if decodeErr != nil {
				// Preserve the public error-response contract for malformed
				// structured input. Valid exec_batch requests take exactly one
				// decode pass; only rejected input pays this diagnostic fallback.
				decodeErr = decodeServeRequest(line, &req, &requestScratch)
			}
		} else {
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
			if !backupCandidate || !backupValid {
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
			if !structuredExecCandidate || !req.wireIdentitySet {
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
	var res *gateway.Result
	var err error
	switch req.Op {
	case "exec_batch":
		// Public exec_batch is admitted only by handleConnPolicyDurable after
		// strict raw GrantReference validation. No decoded request can enter an
		// unsequenced fallback through this helper.
		return &serveResponse{Error: errDurableExecBatchUnavailable.Error()}
	case "exec":
		// The write path routes the statement to its single owning shard and
		// refuses every scatter before any dispatch.
		q, buildErr := buildQuery(req)
		if buildErr != nil {
			return &serveResponse{Error: buildErr.Error()}
		}
		res, err = exec.Exec(ctx, q)
	case "", "query":
		q, buildErr := buildQuery(req)
		if buildErr != nil {
			return &serveResponse{Error: buildErr.Error()}
		}
		res, err = exec.Query(ctx, q)
	default:
		return &serveResponse{Error: fmt.Sprintf("unknown operation %q", req.Op)}
	}
	if err != nil {
		return &serveResponse{Error: err.Error()}
	}
	return encodeResult(res)
}
