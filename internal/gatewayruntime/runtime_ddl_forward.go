package gatewayruntime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/servicetls"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

const (
	gatewayDDLForwardTimeout = 2 * time.Minute
	// SQL can expand sixfold when JSON escaped. Bound the complete envelope
	// independently, before decoding, as well as the decoded schema statement.
	maxGatewayDDLForwardRequest         = 6*sqldriver.ReplicatedChildSchemaMaxBytes + 1024
	maxGatewayDDLForwardBatchStatements = 64
	maxGatewayDDLForwardBatchRequest    = maxServeRequestBytes
	maxGatewayDDLForwardResponse        = 32 << 10
	// A role catalog change carries the complete next role catalog, and a
	// catalog object change its documents, base64 in the envelope.
	maxGatewayCatalogForwardRequest = (gateway.MaxRBACCatalogPayloadBytes+2)/3*4 + 1024
)

type gatewayDDLForwardContextKey struct{}

type gatewayDDLForwardRequest struct {
	// Op must be first for exactOperationCandidate.
	Op                 string                 `json:"op"`
	JobID              uint64                 `json:"job_id,omitempty"`
	Actor              string                 `json:"actor"`
	Generation         uint64                 `json:"generation"`
	Deadline           int64                  `json:"deadline_unix_nano"`
	SQL                string                 `json:"sql,omitempty"`
	SQLBatch           []string               `json:"sql_batch,omitempty"`
	ExpectedCatalogGen uint64                 `json:"expected_catalog_gen,omitempty"`
	ExpectedRBACGen    uint64                 `json:"expected_rbac_gen,omitempty"`
	RBAC               []byte                 `json:"rbac,omitempty"`
	Object             string                 `json:"object,omitempty"`
	Objects            []gatewayForwardObject `json:"objects,omitempty"`
}

// gatewayForwardObject is one catalog object change: the hex digest of the
// document it replaces ("" when absent), and the new document or Delete.
type gatewayForwardObject struct {
	Name     string `json:"name"`
	Expected string `json:"expected,omitempty"`
	Payload  []byte `json:"payload,omitempty"`
	Delete   bool   `json:"delete,omitempty"`
}

// The closed completion class controls retry safety. An uncertain write or
// reply is always unknown, even when cancellation is also present. There is no
// automatic reconnect/replay and no invented per-frontend schema gate ID.
type gatewayDDLForwardResponse struct {
	Op      string `json:"op"`
	Status  string `json:"status"`
	State   string `json:"sqlstate"`
	Message string `json:"message"`
	Hint    string `json:"hint"`
}

type gatewayDDLForwardError struct{ response gatewayDDLForwardResponse }

func (e *gatewayDDLForwardError) Error() string    { return e.response.Message }
func (e *gatewayDDLForwardError) SQLState() string { return e.response.State }
func (e *gatewayDDLForwardError) SQLHint() string  { return e.response.Hint }
func (e *gatewayDDLForwardError) Is(target error) bool {
	return (target == durable.ErrCommitOutcomeUnknown && e.response.Status == "unknown") ||
		(target == gateway.ErrReplicatedUnauthorized && e.response.State == "42501") ||
		(target == sqldriver.ErrTransactionConflict && e.response.State == "40001")
}

type gatewayDDLForwardOwner struct {
	jobs       dbjob.Registry
	capability *gateway.ClientTLS
	roster     map[rafttransport.NodeID]struct{}
	run        func(context.Context, serviceauthz.Authority, string) error
	runBatch   func(context.Context, serviceauthz.Authority, uint64, []string) error
	runRBAC    func(context.Context, serviceauthz.Authority, uint64, []byte) error
	runObjects func(context.Context, serviceauthz.Authority, string, []gateway.CatalogObjectChange) error
	// settle starts to finish the open schema changes and returns at once.
	settle    func()
	admission chan struct{}
}

func (runtime *Runtime) openDDL() error {
	config := runtime.config
	if runtime.authority != nil && config.PGListenAddress != "" {
		jobs := dbjob.Registry{Store: runtime.authority, Coordinator: hex.EncodeToString(config.InternalAuthority.Node[:])}
		if err := jobs.Recover(runtime.ctx); err != nil {
			return fmt.Errorf("recover schema jobs: %w", err)
		}
	}
	if config.ControlParticipantOnly {
		if config.PGListenAddress == "" {
			return nil
		}
		if runtime.clientTLS == nil || runtime.replicaControlManifest == nil ||
			config.DDLOwnerNode == config.InternalAuthority.Node {
			return fmt.Errorf("%w: participant DDL requires a distinct authenticated owner", ErrInvalidConfig)
		}
		found := false
		for _, endpoint := range runtime.replicaControlManifest.Gateways {
			found = found || endpoint.Member.Node == config.DDLOwnerNode
		}
		if !found || config.Authorization.Check(config.DDLOwnerNode,
			serviceauthz.CapabilitySchema|serviceauthz.CapabilityTopology) != serviceauthz.DecisionAllow {
			return fmt.Errorf("%w: DDL owner must have schema authority and belong to the complete gateway roster", ErrInvalidConfig)
		}
		client, err := servicetls.NewClient(servicetls.ClientOptions{
			TLS: config.TLSProfile, Class: rafttransport.TrafficGatewayClient,
			Endpoints: []servicetls.Endpoint{{Address: config.DDLOwnerAddress, Node: config.DDLOwnerNode}},
			Dial: func(ctx context.Context, address string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "tcp", address)
			}, HandshakeDeadline: servicetls.FixedDeadline(config.TLSHandshakeTimeout),
			MaxConnections: 16, MaxHandshakes: 16,
		})
		if err != nil {
			return fmt.Errorf("open authenticated DDL forwarding: %w", err)
		}
		runtime.ddlForwardTLS = client
		runtime.settleSchema = func(ctx context.Context) error { return runtime.askOwnerToSettle(ctx, client.Dial) }
		runtime.pgDDL = func(ctx context.Context, actor serviceauthz.Authority, text string) error {
			return forwardGatewayDDL(ctx, runtime.clientTLS, client.Dial, config.DDLOwnerAddress, actor, text)
		}
		runtime.pgDDLBatch = func(ctx context.Context, actor serviceauthz.Authority, expectedCatalogGen uint64, statements []string) error {
			return forwardGatewayDDLBatch(ctx, runtime.clientTLS, client.Dial, config.DDLOwnerAddress, actor, expectedCatalogGen, statements)
		}
		runtime.pgRBACPublish = func(ctx context.Context, actor serviceauthz.Authority, expected uint64, payload []byte) error {
			return forwardGatewayRBAC(ctx, runtime.clientTLS, client.Dial, config.DDLOwnerAddress, actor, expected, payload)
		}
		runtime.pgObjectPublish = func(ctx context.Context, actor serviceauthz.Authority, kind string, changes []gateway.CatalogObjectChange) error {
			return forwardGatewayCatalogObjects(ctx, runtime.clientTLS, client.Dial, config.DDLOwnerAddress, actor, kind, changes)
		}
		return nil
	}
	if config.PGDDLSocket == "" {
		return nil
	}
	var registerSource func(*gateway.Snapshot, gatewaySplitSource) error
	if runtime.hotSplitFactory != nil {
		registerSource = runtime.hotSplitFactory.RegisterProvisionedSource
	}
	run, runBatch, runRBAC, runObjects := newGatewayDevDDLWithBatch(config.PGDDLSocket, runtime.authority, runtime.schemaDDL, registerSource,
		runtime.refreshLiveControlDirectory, config.Logf)
	// Check the original actor at the common local/forwarded DDL boundary.
	// Schema recovery itself keeps its persisted owner principal unchanged.
	runtime.pgDDL = func(ctx context.Context, actor serviceauthz.Authority, text string) error {
		actorCtx, err := serviceauthz.WithAuthority(ctx, actor)
		if err != nil {
			return err
		}
		if runtime.clientTLS != nil && runtime.clientTLS.Authorize(actorCtx, serviceauthz.CapabilitySchema, nil) != serviceauthz.DecisionAllow {
			return gateway.ErrReplicatedUnauthorized
		}
		return run(actorCtx, actor, text)
	}
	runtime.pgDDLBatch = func(ctx context.Context, actor serviceauthz.Authority, expectedCatalogGen uint64, statements []string) error {
		actorCtx, err := serviceauthz.WithAuthority(ctx, actor)
		if err != nil {
			return err
		}
		if runtime.clientTLS != nil && runtime.clientTLS.Authorize(actorCtx, serviceauthz.CapabilitySchema, nil) != serviceauthz.DecisionAllow {
			return gateway.ErrReplicatedUnauthorized
		}
		return runBatch(actorCtx, actor, expectedCatalogGen, statements)
	}
	runtime.pgRBACPublish = func(ctx context.Context, actor serviceauthz.Authority, expected uint64, payload []byte) error {
		actorCtx, err := serviceauthz.WithAuthority(ctx, actor)
		if err != nil {
			return err
		}
		if runtime.clientTLS != nil && runtime.clientTLS.Authorize(actorCtx, serviceauthz.CapabilitySchema, nil) != serviceauthz.DecisionAllow {
			return gateway.ErrReplicatedUnauthorized
		}
		return runRBAC(actorCtx, actor, expected, payload)
	}
	runtime.pgObjectPublish = func(ctx context.Context, actor serviceauthz.Authority, kind string, changes []gateway.CatalogObjectChange) error {
		actorCtx, err := serviceauthz.WithAuthority(ctx, actor)
		if err != nil {
			return err
		}
		if runtime.clientTLS != nil && runtime.clientTLS.Authorize(actorCtx, serviceauthz.CapabilitySchema, nil) != serviceauthz.DecisionAllow {
			return gateway.ErrReplicatedUnauthorized
		}
		return runObjects(actorCtx, actor, kind, changes)
	}
	if runtime.clientTLS != nil && runtime.replicaControlManifest != nil {
		roster := make(map[rafttransport.NodeID]struct{}, len(runtime.replicaControlManifest.Gateways))
		for _, endpoint := range runtime.replicaControlManifest.Gateways {
			roster[endpoint.Member.Node] = struct{}{}
		}
		runtime.ddlForwardOwner = &gatewayDDLForwardOwner{jobs: dbjob.Registry{Store: runtime.authority, Coordinator: hex.EncodeToString(runtime.config.InternalAuthority.Node[:]), Settle: runtime.discardJob}, capability: runtime.clientTLS,
			roster: roster, run: runtime.pgDDL, runBatch: runtime.pgDDLBatch, runRBAC: runtime.pgRBACPublish, runObjects: runtime.pgObjectPublish,
			settle: func() { runtime.schemaRecovery.Load().start() }, admission: make(chan struct{}, 16)}
	}
	return nil
}

func validateGatewayForwardDDL(text string) error {
	if len(text) == 0 || len(text) > sqldriver.ReplicatedChildSchemaMaxBytes {
		return sqlast.NewFeatureNotSupportedError(text, 0, "distributed DDL exceeds its statement bound")
	}
	tree, err := sqlast.ParseStatement(text)
	if err != nil {
		return err
	}
	if (tree.Kind == sqlast.KindCreateExtension && tree.CreateExtension != nil) ||
		(tree.Kind == sqlast.KindDropExtension && tree.DropExtension != nil) {
		return nil
	}
	if err := gateway.ValidateClusterDDL(text, tree); err != nil {
		return err
	}
	switch tree.Kind {
	case sqlast.KindCreatePropertyGraph:
		if tree.CreatePropertyGraph != nil && !tree.CreatePropertyGraph.Temporary {
			return nil
		}
	case sqlast.KindDropPropertyGraph:
		if tree.DropPropertyGraph != nil {
			return nil
		}
	case sqlast.KindCreateTable, sqlast.KindDropTable, sqlast.KindCreateIndex,
		sqlast.KindAlterTable, sqlast.KindDropIndex, sqlast.KindTruncate:
		if tree.Params() == 0 {
			return nil
		}
	}
	return sqlast.NewFeatureNotSupportedError(text, 0, "forwarded schema commands require one bounded DDL statement without parameters")
}

func (owner *gatewayDDLForwardOwner) execute(ctx context.Context, raw []byte) gatewayDDLForwardResponse {
	if owner == nil || owner.capability == nil || (owner.run == nil && owner.runBatch == nil && owner.runRBAC == nil && owner.runObjects == nil) || owner.admission == nil {
		return gatewayDDLForwardFailure("error", "0A000", "coordinated DDL is unavailable on this gateway")
	}
	peer, authenticated := serviceauthz.FromContext(ctx)
	_, member := owner.roster[peer.Node]
	if !authenticated || !member || owner.capability.Authorize(ctx,
		serviceauthz.CapabilityDelegate|serviceauthz.CapabilitySchema, nil) != serviceauthz.DecisionAllow {
		return gatewayDDLForwardFailure("error", "42501", "DDL forwarding authorization denied")
	}
	var request gatewayDDLForwardRequest
	if len(raw) == 0 || len(raw) > max(maxGatewayDDLForwardBatchRequest, maxGatewayCatalogForwardRequest) ||
		vibejson.Unmarshal(raw, &request) != nil {
		return gatewayDDLForwardFailure("error", "08P01", "invalid DDL forwarding envelope")
	}
	canonical, err := vibejson.Marshal(&request)
	var node rafttransport.NodeID
	isSingle := request.Op == "ddl_forward"
	isBatch := request.Op == "ddl_batch_forward"
	isRBAC := request.Op == "rbac_forward"
	isObjects := request.Op == "object_forward"
	isSettle := request.Op == "schema_settle"
	if err != nil || !bytes.Equal(raw, canonical) || (!isSingle && !isBatch && !isRBAC && !isObjects && !isSettle) ||
		len(request.Actor) != hex.EncodedLen(len(node)) {
		return gatewayDDLForwardFailure("error", "08P01", "noncanonical DDL forwarding envelope")
	}
	if !isRBAC && (len(request.RBAC) != 0 || request.ExpectedRBACGen != 0) ||
		!isObjects && (request.Object != "" || len(request.Objects) != 0) {
		return gatewayDDLForwardFailure("error", "08P01", "noncanonical DDL forwarding envelope")
	}
	if isSettle && (request.SQL != "" || len(request.SQLBatch) != 0 || request.ExpectedCatalogGen != 0 || request.JobID != 0) {
		return gatewayDDLForwardFailure("error", "08P01", "noncanonical DDL forwarding envelope")
	}
	var objectChanges []gateway.CatalogObjectChange
	if isObjects {
		if request.SQL != "" || len(request.SQLBatch) != 0 || request.ExpectedCatalogGen != 0 || request.JobID != 0 ||
			request.Object == "" || len(request.Objects) == 0 {
			return gatewayDDLForwardFailure("error", "08P01", "invalid catalog object forwarding envelope")
		}
		if objectChanges, err = openGatewayForwardObjects(request.Objects); err != nil {
			return gatewayDDLForwardFailure("error", "08P01", "invalid catalog object forwarding envelope")
		}
	}
	if isSingle && (len(raw) > maxGatewayDDLForwardRequest || len(request.SQLBatch) != 0 || request.ExpectedCatalogGen != 0) {
		return gatewayDDLForwardFailure("error", "08P01", "noncanonical DDL forwarding envelope")
	}
	if isBatch && (len(raw) > maxGatewayDDLForwardBatchRequest || request.SQL != "" || len(request.SQLBatch) == 0 ||
		len(request.SQLBatch) > maxGatewayDDLForwardBatchStatements) {
		return gatewayDDLForwardFailure("error", "08P01", "invalid DDL batch forwarding envelope")
	}
	if isRBAC && (request.SQL != "" || len(request.SQLBatch) != 0 || request.ExpectedCatalogGen != 0 ||
		request.JobID != 0 || len(request.RBAC) == 0 || len(request.RBAC) > gateway.MaxRBACCatalogPayloadBytes) {
		return gatewayDDLForwardFailure("error", "08P01", "invalid role catalog forwarding envelope")
	}
	if _, err = hex.Decode(node[:], []byte(request.Actor)); err != nil || hex.EncodeToString(node[:]) != request.Actor {
		return gatewayDDLForwardFailure("error", "08P01", "invalid forwarded DDL actor")
	}
	actor := serviceauthz.Authority{Node: node, Generation: request.Generation}
	actorCtx, err := serviceauthz.WithAuthority(ctx, actor)
	if err != nil || owner.capability.Authorize(actorCtx, serviceauthz.CapabilitySchema, nil) != serviceauthz.DecisionAllow {
		return gatewayDDLForwardFailure("error", "42501", "forwarded DDL actor authorization denied")
	}
	if isSettle {
		if owner.settle != nil {
			owner.settle()
		}
		return gatewayDDLForwardResult(nil)
	}
	if request.Deadline <= time.Now().UnixNano() {
		return gatewayDDLForwardFailure("error", "57014", "forwarded DDL deadline expired before execution")
	}
	deadline := min(request.Deadline, time.Now().Add(gatewayDDLForwardTimeout).UnixNano())
	actorCtx, cancel := context.WithDeadline(actorCtx, time.Unix(0, deadline))
	defer cancel()
	if isSingle {
		if err := validateGatewayForwardDDL(request.SQL); err != nil {
			return gatewayDDLForwardResult(err)
		}
	} else if isBatch {
		for _, stmtSQL := range request.SQLBatch {
			if err := validateGatewayForwardDDL(stmtSQL); err != nil {
				return gatewayDDLForwardResult(err)
			}
		}
	}
	select {
	case owner.admission <- struct{}{}:
		defer func() { <-owner.admission }()
	default:
		return gatewayDDLForwardFailure("error", "53300", "DDL owner admission bound reached")
	}
	if actorCtx.Err() != nil {
		return gatewayDDLForwardFailure("error", "57014", "forwarded DDL canceled before execution")
	}
	if isObjects {
		if owner.runObjects == nil {
			return gatewayDDLForwardFailure("error", "0A000", "coordinated catalog object changes are unavailable on this gateway")
		}
		return gatewayDDLForwardResult(owner.runObjects(actorCtx, actor, request.Object, objectChanges))
	}
	if isRBAC {
		if owner.runRBAC == nil {
			return gatewayDDLForwardFailure("error", "0A000", "coordinated role catalog changes are unavailable on this gateway")
		}
		return gatewayDDLForwardResult(owner.runRBAC(actorCtx, actor, request.ExpectedRBACGen, request.RBAC))
	}
	if isBatch {
		if owner.runBatch != nil {
			return gatewayDDLForwardResult(owner.runBatch(actorCtx, actor, request.ExpectedCatalogGen, request.SQLBatch))
		}
		if owner.run != nil && len(request.SQLBatch) == 1 && request.ExpectedCatalogGen == 0 {
			return gatewayDDLForwardResult(owner.run(actorCtx, actor, request.SQLBatch[0]))
		}
		return gatewayDDLForwardFailure("error", "0A000", "coordinated DDL batch execution is unavailable on this gateway")
	}
	if owner.run == nil {
		return gatewayDDLForwardFailure("error", "0A000", "coordinated DDL is unavailable on this gateway")
	}
	if request.JobID != 0 {
		actorCtx, err = owner.jobs.Attach(actorCtx, request.JobID, hex.EncodeToString(peer.Node[:]))
		if err != nil {
			return gatewayDDLForwardResult(err)
		}
	}
	return gatewayDDLForwardResult(owner.run(actorCtx, actor, request.SQL))
}

func serveGatewayDDLForward(ctx context.Context, connection net.Conn, owner *gatewayDDLForwardOwner, raw []byte) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// The stream carries exactly one command. A peer disconnect (including PG
	// cancellation on the forwarding frontend) cancels the owner operation;
	// reconnecting would have unknown completion and is never attempted here.
	peerDone := make(chan struct{})
	go func() {
		defer close(peerDone)
		var extra [1]byte
		_, _ = connection.Read(extra[:])
		cancel()
	}()
	response := owner.execute(ctx, raw)
	_ = writeGatewayDDLForwardResponse(connection, response)
	_ = connection.Close()
	<-peerDone
}

func forwardGatewayDDL(ctx context.Context, capability *gateway.ClientTLS, dial gateway.DialFunc,
	address string, actor serviceauthz.Authority, text string,
) error {
	actorCtx, err := serviceauthz.WithAuthority(ctx, actor)
	if err != nil || capability == nil || capability.Authorize(actorCtx, serviceauthz.CapabilitySchema, nil) != serviceauthz.DecisionAllow {
		return gateway.ErrReplicatedUnauthorized
	}
	if err := validateGatewayForwardDDL(text); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(actorCtx, gatewayDDLForwardTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	request := gatewayDDLForwardRequest{JobID: dbjob.ID(ctx), Op: "ddl_forward", Actor: hex.EncodeToString(actor.Node[:]),
		Generation: actor.Generation, Deadline: deadline.UnixNano(), SQL: text}
	raw, err := vibejson.Marshal(&request)
	if err != nil || len(raw) > maxGatewayDDLForwardRequest {
		return errors.Join(err, ErrInvalidConfig)
	}
	connection, err := dial(ctx, address)
	if err != nil {
		return err
	} // No command bytes have been sent.
	defer connection.Close()
	stop := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stop()
	if err := connection.SetDeadline(deadline); err != nil {
		return err
	}
	if request.JobID == 0 {
		if err := gateway.SealSchemaJob(ctx); err != nil {
			return err
		}
	}
	// Any short/failed write may have delivered a complete command. Never
	// replace unknown completion with a cancellation or retryable network error.
	raw = append(raw, '\n')
	if n, err := connection.Write(raw); err != nil || n != len(raw) {
		if n != len(raw) {
			err = errors.Join(err, io.ErrShortWrite)
		}
		return errors.Join(durable.ErrCommitOutcomeUnknown, err, ctx.Err())
	}
	scanner := bufio.NewScanner(connection)
	scanner.Buffer(make([]byte, 4096), maxGatewayDDLForwardResponse)
	if !scanner.Scan() {
		return errors.Join(durable.ErrCommitOutcomeUnknown, scanner.Err(), io.ErrUnexpectedEOF, ctx.Err())
	}
	var response gatewayDDLForwardResponse
	if vibejson.Unmarshal(scanner.Bytes(), &response) != nil {
		return durable.ErrCommitOutcomeUnknown
	}
	canonical, err := vibejson.Marshal(&response)
	if err != nil || !bytes.Equal(canonical, scanner.Bytes()) || response.Op != "ddl_result" ||
		len(response.Message) > 4096 || len(response.Hint) > 1024 {
		return durable.ErrCommitOutcomeUnknown
	}
	if response.Status == "ok" && response.State == "" && response.Message == "" && response.Hint == "" {
		return nil
	}
	if (response.Status != "error" && response.Status != "unknown") || !validGatewayDDLSQLState(response.State) ||
		response.Message == "" || (response.Status == "unknown") != (response.State == "40003") {
		return durable.ErrCommitOutcomeUnknown
	}
	return &gatewayDDLForwardError{response: response}
}

// forwardGatewayRBAC asks the DDL owner to replace the role catalog at
// generation expected with payload. Like any forwarded DDL, a lost reply
// has unknown completion and is never replayed.
func forwardGatewayRBAC(ctx context.Context, capability *gateway.ClientTLS, dial gateway.DialFunc,
	address string, actor serviceauthz.Authority, expected uint64, payload []byte,
) error {
	actorCtx, err := serviceauthz.WithAuthority(ctx, actor)
	if err != nil || capability == nil || capability.Authorize(actorCtx, serviceauthz.CapabilitySchema, nil) != serviceauthz.DecisionAllow {
		return gateway.ErrReplicatedUnauthorized
	}
	if len(payload) == 0 || len(payload) > gateway.MaxRBACCatalogPayloadBytes {
		return errors.Join(ErrInvalidConfig, errors.New("role catalog payload is out of bounds"))
	}
	ctx, cancel := context.WithTimeout(actorCtx, gatewayDDLForwardTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	request := gatewayDDLForwardRequest{Op: "rbac_forward", Actor: hex.EncodeToString(actor.Node[:]),
		Generation: actor.Generation, Deadline: deadline.UnixNano(), ExpectedRBACGen: expected, RBAC: payload}
	raw, err := vibejson.Marshal(&request)
	if err != nil || len(raw) > maxGatewayCatalogForwardRequest {
		return errors.Join(err, ErrInvalidConfig)
	}
	if err := gateway.SealSchemaJob(ctx); err != nil {
		return err
	}
	return exchangeGatewayDDLForward(ctx, dial, address, deadline, raw)
}

// forwardGatewayCatalogObjects asks the DDL owner to apply catalog object
// changes as one publication.
func forwardGatewayCatalogObjects(ctx context.Context, capability *gateway.ClientTLS, dial gateway.DialFunc,
	address string, actor serviceauthz.Authority, kind string, changes []gateway.CatalogObjectChange,
) error {
	actorCtx, err := serviceauthz.WithAuthority(ctx, actor)
	if err != nil || capability == nil || capability.Authorize(actorCtx, serviceauthz.CapabilitySchema, nil) != serviceauthz.DecisionAllow {
		return gateway.ErrReplicatedUnauthorized
	}
	ctx, cancel := context.WithTimeout(actorCtx, gatewayDDLForwardTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	request := gatewayDDLForwardRequest{Op: "object_forward", Actor: hex.EncodeToString(actor.Node[:]),
		Generation: actor.Generation, Deadline: deadline.UnixNano(), Object: kind,
		Objects: make([]gatewayForwardObject, len(changes))}
	for i, change := range changes {
		request.Objects[i] = gatewayForwardObject{Name: change.Name, Payload: change.Payload, Delete: change.Payload == nil}
		if change.Expected != ([32]byte{}) {
			request.Objects[i].Expected = hex.EncodeToString(change.Expected[:])
		}
	}
	raw, err := vibejson.Marshal(&request)
	if err != nil {
		return err
	}
	if len(raw) > maxGatewayCatalogForwardRequest {
		return sqlast.NewFeatureNotSupportedError("", 0, "catalog object change exceeds one forwarded command; change fewer objects at once")
	}
	return exchangeGatewayDDLForward(ctx, dial, address, deadline, raw)
}

func openGatewayForwardObjects(objects []gatewayForwardObject) ([]gateway.CatalogObjectChange, error) {
	out := make([]gateway.CatalogObjectChange, len(objects))
	for i, object := range objects {
		if object.Name == "" || object.Delete == (len(object.Payload) != 0) {
			return nil, ErrInvalidConfig
		}
		out[i] = gateway.CatalogObjectChange{Name: object.Name, Payload: object.Payload}
		if object.Expected != "" {
			if n, err := hex.Decode(out[i].Expected[:], []byte(object.Expected)); err != nil || n != 32 ||
				hex.EncodeToString(out[i].Expected[:]) != object.Expected {
				return nil, ErrInvalidConfig
			}
		}
	}
	return out, nil
}

// exchangeGatewayDDLForward sends one forwarding command and reads its one
// reply. Any short or failed write may have delivered a complete command,
// so it reports unknown completion rather than a retryable error.
func exchangeGatewayDDLForward(ctx context.Context, dial gateway.DialFunc, address string, deadline time.Time, raw []byte) error {
	connection, err := dial(ctx, address)
	if err != nil {
		return err
	} // No command bytes have been sent.
	defer connection.Close()
	stop := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stop()
	if err := connection.SetDeadline(deadline); err != nil {
		return err
	}
	raw = append(raw, '\n')
	if n, err := connection.Write(raw); err != nil || n != len(raw) {
		if n != len(raw) {
			err = errors.Join(err, io.ErrShortWrite)
		}
		return errors.Join(durable.ErrCommitOutcomeUnknown, err, ctx.Err())
	}
	return readGatewayDDLForwardResponse(ctx, connection)
}

func readGatewayDDLForwardResponse(ctx context.Context, connection net.Conn) error {
	scanner := bufio.NewScanner(connection)
	scanner.Buffer(make([]byte, 4096), maxGatewayDDLForwardResponse)
	if !scanner.Scan() {
		return errors.Join(durable.ErrCommitOutcomeUnknown, scanner.Err(), io.ErrUnexpectedEOF, ctx.Err())
	}
	var response gatewayDDLForwardResponse
	if vibejson.Unmarshal(scanner.Bytes(), &response) != nil {
		return durable.ErrCommitOutcomeUnknown
	}
	canonical, err := vibejson.Marshal(&response)
	if err != nil || !bytes.Equal(canonical, scanner.Bytes()) || response.Op != "ddl_result" ||
		len(response.Message) > 4096 || len(response.Hint) > 1024 {
		return durable.ErrCommitOutcomeUnknown
	}
	if response.Status == "ok" && response.State == "" && response.Message == "" && response.Hint == "" {
		return nil
	}
	if (response.Status != "error" && response.Status != "unknown") || !validGatewayDDLSQLState(response.State) ||
		response.Message == "" || (response.Status == "unknown") != (response.State == "40003") {
		return durable.ErrCommitOutcomeUnknown
	}
	return &gatewayDDLForwardError{response: response}
}

func forwardGatewayDDLBatch(ctx context.Context, capability *gateway.ClientTLS, dial gateway.DialFunc,
	address string, actor serviceauthz.Authority, expectedCatalogGen uint64, statements []string,
) error {
	actorCtx, err := serviceauthz.WithAuthority(ctx, actor)
	if err != nil || capability == nil || capability.Authorize(actorCtx, serviceauthz.CapabilitySchema, nil) != serviceauthz.DecisionAllow {
		return gateway.ErrReplicatedUnauthorized
	}
	if len(statements) == 0 {
		return nil
	}
	if len(statements) > maxGatewayDDLForwardBatchStatements {
		return sqlast.NewFeatureNotSupportedError("", 0, "forwarded DDL batch exceeds statement bound")
	}
	for _, stmtSQL := range statements {
		if err := validateGatewayForwardDDL(stmtSQL); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(actorCtx, gatewayDDLForwardTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	request := gatewayDDLForwardRequest{
		Op:                 "ddl_batch_forward",
		Actor:              hex.EncodeToString(actor.Node[:]),
		Generation:         actor.Generation,
		Deadline:           deadline.UnixNano(),
		SQLBatch:           statements,
		ExpectedCatalogGen: expectedCatalogGen,
	}
	raw, err := vibejson.Marshal(&request)
	if err != nil || len(raw) > maxGatewayDDLForwardBatchRequest {
		return errors.Join(err, ErrInvalidConfig)
	}
	connection, err := dial(ctx, address)
	if err != nil {
		return err
	}
	defer connection.Close()
	stop := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stop()
	if err := connection.SetDeadline(deadline); err != nil {
		return err
	}
	raw = append(raw, '\n')
	if n, err := connection.Write(raw); err != nil || n != len(raw) {
		if n != len(raw) {
			err = errors.Join(err, io.ErrShortWrite)
		}
		return errors.Join(durable.ErrCommitOutcomeUnknown, err, ctx.Err())
	}
	scanner := bufio.NewScanner(connection)
	scanner.Buffer(make([]byte, 4096), maxGatewayDDLForwardResponse)
	if !scanner.Scan() {
		return errors.Join(durable.ErrCommitOutcomeUnknown, scanner.Err(), io.ErrUnexpectedEOF, ctx.Err())
	}
	var response gatewayDDLForwardResponse
	if vibejson.Unmarshal(scanner.Bytes(), &response) != nil {
		return durable.ErrCommitOutcomeUnknown
	}
	canonical, err := vibejson.Marshal(&response)
	if err != nil || !bytes.Equal(canonical, scanner.Bytes()) || response.Op != "ddl_result" ||
		len(response.Message) > 4096 || len(response.Hint) > 1024 {
		return durable.ErrCommitOutcomeUnknown
	}
	if response.Status == "ok" && response.State == "" && response.Message == "" && response.Hint == "" {
		return nil
	}
	if (response.Status != "error" && response.Status != "unknown") || !validGatewayDDLSQLState(response.State) ||
		response.Message == "" || (response.Status == "unknown") != (response.State == "40003") {
		return durable.ErrCommitOutcomeUnknown
	}
	return &gatewayDDLForwardError{response: response}
}

func writeGatewayDDLForwardResponse(connection net.Conn, response gatewayDDLForwardResponse) error {
	raw, err := vibejson.Marshal(&response)
	if err != nil {
		return err
	}
	if err := connection.SetWriteDeadline(time.Now().Add(defaultNativeResponseWriteTimeout)); err != nil {
		return err
	}
	raw = append(raw, '\n')
	n, err := connection.Write(raw)
	if err == nil && n != len(raw) {
		return io.ErrShortWrite
	}
	return err
}

func gatewayDDLForwardFailure(status, state, message string) gatewayDDLForwardResponse {
	return gatewayDDLForwardResponse{Op: "ddl_result", Status: status, State: state, Message: message}
}

func gatewayDDLForwardResult(err error) gatewayDDLForwardResponse {
	if err == nil {
		return gatewayDDLForwardResponse{Op: "ddl_result", Status: "ok"}
	}
	response := gatewayDDLForwardFailure("error", "", err.Error())
	if len(response.Message) > 4096 {
		response.Message = response.Message[:4096]
	}
	var unsupported *sqlast.FeatureNotSupportedError
	var parse *sqlast.ParseError
	var schemaViolation *store.SchemaViolationError
	var diagnostic interface{ SQLState() string }
	switch {
	case errors.Is(err, durable.ErrCommitOutcomeUnknown):
		response.Status, response.State = "unknown", "40003"
	case errors.As(err, &diagnostic) && validGatewayDDLSQLState(diagnostic.SQLState()):
		response.State = diagnostic.SQLState()
		if response.State == "40003" {
			response.Status = "unknown"
		}
	case errors.As(err, &schemaViolation) && schemaViolation != nil:
		if schemaViolation.NotNull() {
			response.State = "23502"
		} else {
			response.State = "22P02"
		}
	case errors.Is(err, sqldriver.ErrTransactionConflict):
		response.State = "40001"
	case errors.Is(err, sqldriver.ErrCheckViolation):
		response.State = "23514"
	case errors.Is(err, query.ErrUndefinedColumn):
		response.State = "42703"
	case errors.Is(err, sqldriver.ErrConstraintNotFound):
		response.State = "42704"
	case errors.Is(err, gateway.ErrReplicatedUnauthorized):
		response.State = "42501"
	case errors.Is(err, sqldriver.ErrTableExists):
		response.State = "42P07"
	case errors.Is(err, sqldriver.ErrTableNotFound):
		response.State = "42P01"
	case errors.Is(err, sqldriver.ErrColumnExists):
		response.State = "42701"
	case errors.Is(err, sqldriver.ErrIndexExists):
		response.State = "42710"
	case errors.Is(err, sqldriver.ErrIndexNotFound):
		response.State = "42704"
	case errors.Is(err, sqldriver.ErrWrongObjectType):
		response.State = "42809"
	case errors.Is(err, sqldriver.ErrPropertyGraphExists):
		response.State = "42P07"
	case errors.Is(err, sqldriver.ErrPropertyGraphNotFound):
		response.State = "42704"
	case errors.Is(err, sqldriver.ErrTooManyPropertyGraphs):
		response.State = "54000"
	case errors.Is(err, sqldriver.ErrDependentObjects):
		response.State = "2BP01"
	case errors.As(err, &unsupported):
		response.State = "0A000"
	case errors.As(err, &parse):
		response.State = "42601"
	default:
		// Unclassified runtime failures can occur after a durable schema step;
		// the single owner's existing journal/recovery settles those steps.
		response.Status, response.State = "unknown", "40003"
	}
	var hinted interface{ SQLHint() string }
	if errors.As(err, &hinted) {
		response.Hint = hinted.SQLHint()
	}
	if len(response.Hint) > 1024 {
		response.Hint = response.Hint[:1024]
	}
	return response
}

func validGatewayDDLSQLState(state string) bool {
	if len(state) != 5 || state[:2] == "00" {
		return false
	}
	for _, value := range state {
		if (value < '0' || value > '9') && (value < 'A' || value > 'Z') {
			return false
		}
	}
	return true
}

func (runtime *Runtime) jobDDL() (*gatewaySchemaDDLRuntime, error) {
	ddl := runtime.schemaDDL
	if ddl == nil && runtime.controlOpener != nil && runtime.config.CatalogSessionJournal != "" {
		// A participant can clean up an abandoned private generation without
		// starting the schema rollout controller or accepting user DDL locally.
		deadline := servicetls.FixedDeadline(2 * time.Minute)
		var err error
		ddl, err = newGatewaySchemaDDLRuntime(runtime.authority, runtime.replicated, runtime.controlOpener, deadline, deadline, runtime.config.CatalogSessionJournal+".job-cleanup", runtime.config.InternalAuthority, runtime.refreshLiveControlDirectory)
		if err != nil {
			return nil, err
		}
	}
	if ddl == nil {
		return nil, gateway.ErrSchemaRollout
	}
	return ddl, nil
}

// discardJob settles an abandoned job's private state under its checkpoint
// token. A sealed job's change may already be past its point of no return; it
// is then completed rather than discarded, and committed reports that.
func (runtime *Runtime) discardJob(ctx context.Context, rec dbjob.Record) (committed bool, err error) {
	ddl, err := runtime.jobDDL()
	if err != nil {
		return false, err
	}
	if backing, ok := strings.CutPrefix(rec.Checkpoint, "view:"); ok {
		if rec.Operation != "REFRESH MATERIALIZED VIEW" || !gateway.IsRefreshBacking(rec.Table, backing) {
			return false, gateway.ErrSchemaRollout
		}
		return false, ddl.DropTable(ctx, backing, true)
	}
	if rec.State == "recovering_commit" {
		return ddl.settleSealedShadow(ctx, rec.Checkpoint, rec.Plan)
	}
	return false, ddl.discardShadows(ctx, rec.Checkpoint)
}

// One catalog heartbeat per gateway with active work. Keep slow RF3
// cleanup off the renewal path and bound concurrent cleanup to one job.
func (runtime *Runtime) monitorJobs(ctx context.Context) {
	r := dbjob.Registry{Store: runtime.authority, Coordinator: hex.EncodeToString(runtime.config.InternalAuthority.Node[:])}
	m := dbjob.Monitor{Registry: &r}
	tick := time.NewTicker(dbjob.JobInterval)
	defer tick.Stop()
	var work chan error
	defer func() {
		if work != nil {
			<-work
		}
	}()
	offer := func(rec dbjob.Record) bool {
		if work != nil {
			return false
		}
		done := make(chan error, 1)
		work = done
		m.Recovering = rec.ID
		go func() {
			c, cancel := context.WithTimeout(ctx, 2*time.Minute)
			defer cancel()
			if rec.Resumable() {
				ddl, err := runtime.jobDDL()
				if err != nil {
					done <- err
					return
				}
				done <- r.ResumeBuild(c, rec, ddl.resumeSchemaJob)
			} else {
				done <- r.RecoverOne(c, rec, runtime.discardJob)
			}
		}()
		return true
	}
	for {
		var err error
		select {
		case <-ctx.Done():
			return
		case err = <-work:
			work = nil
			m.Recovering = 0
		case <-tick.C:
			now := time.Now()
			c, cancel := context.WithTimeout(ctx, dbjob.JobInterval)
			err = m.Tick(c, now, offer)
			cancel()
		}
		if err != nil && ctx.Err() == nil && runtime.config.Logf != nil {
			runtime.config.Logf("gateway job recovery: %v", err)
		}
	}
}
