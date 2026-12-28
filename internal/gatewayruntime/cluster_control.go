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
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clustercontrol"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

var (
	errClusterControlUnavailable = errors.New("gatewayruntime: cluster control is unavailable")
	errClusterControlAuth        = errors.New("gatewayruntime: cluster control authorization denied")
)

// ScalingOperatorBackend is the concrete operator API backed by the
// replicated catalog.  It owns no process-local operation map: a request is
// either represented by a durable ScalingIntent or returns an error before
// the operation ID is exposed.
type ScalingOperatorBackend struct {
	directory          gateway.DirectoryReader
	writer             gateway.DirectoryWriter
	catalog            scalingCatalogReader
	distributedMetrics *gateway.DistributedMetrics
	moveFailure        func([32]byte) string
}

func (controller *ScalingController) newOperatorBackend() (*ScalingOperatorBackend, error) {
	if controller == nil {
		return nil, errClusterControlUnavailable
	}
	backend, err := newScalingOperatorBackend(controller.directory, controller.writer, controller.catalog)
	if err != nil {
		return nil, err
	}
	if controller.moves != nil {
		backend.moveFailure = controller.moves.LastFailure
	}
	return backend, nil
}

// Participants expose the same durable operator API without starting another
// autonomous reconciliation loop. The active controller discovers these intents.
func newScalingOperatorBackend(directory gateway.DirectoryReader, writer gateway.DirectoryWriter, catalog scalingCatalogReader) (*ScalingOperatorBackend, error) {
	if directory == nil || writer == nil || catalog == nil {
		return nil, errClusterControlUnavailable
	}
	return &ScalingOperatorBackend{directory: directory, writer: writer, catalog: catalog}, nil
}

// ExecuteClusterControl implements the wire operation contract.  Mutating
// submission is detached from the client connection so a lost response does
// not strand a durable intent; read-only requests and the optional observation
// pass retain the caller's cancellation and deadline.  Cancelling --wait
// therefore ends only that wait and never rolls back the submitted intent.
func (backend *ScalingOperatorBackend) ExecuteClusterControl(ctx context.Context, request clustercontrol.Request) clustercontrol.Response {
	response := clustercontrol.Response{Format: clustercontrol.Format, Op: request.Op,
		RequestID: request.RequestID, OK: false}
	if backend == nil || ctx == nil || !request.Valid() {
		response.Error = "invalid cluster control request"
		return response
	}
	var operation [32]byte
	var err error
	var notices []clustercontrol.Advisory
	switch request.Op {
	case clustercontrol.OpNodes:
		return backend.nodesResponse(ctx, response)
	case clustercontrol.OpStatus:
		if operation, err = decodeClusterRequestID(request.OperationID); err == nil {
			return backend.observeResponse(ctx, response, operation, request.WaitMillis)
		}
	case clustercontrol.OpJoin:
		operation, notices, err = backend.submitJoin(context.WithoutCancel(ctx), request)
	case clustercontrol.OpRebalance:
		operation, err = backend.submitRebalance(context.WithoutCancel(ctx), request)
	case clustercontrol.OpDecommission:
		operation, err = backend.submitDecommission(context.WithoutCancel(ctx), request)
	default:
		err = errors.New("unsupported cluster control operation")
	}
	if err != nil {
		response.Error = boundedClusterControlError(err)
		return response
	}
	response.OK = true
	response.Advisories = notices
	if request.WaitMillis != 0 {
		return backend.observeResponse(ctx, response, operation, request.WaitMillis)
	}
	response.OperationID = hex.EncodeToString(operation[:])
	response.State = "reserved"
	return response
}

func (backend *ScalingOperatorBackend) submitJoin(ctx context.Context, request clustercontrol.Request) ([32]byte, []clustercontrol.Advisory, error) {
	if request.NodeDescriptor == nil {
		return [32]byte{}, nil, clustercontrol.ErrInvalidNodeDescriptor
	}
	descriptor := *request.NodeDescriptor
	node, err := scalingNodeRecordFromDescriptor(descriptor, currentCatalogGeneration(ctx, backend.catalog))
	if err != nil {
		return [32]byte{}, nil, err
	}
	if existing, readErr := backend.directory.ReadNode(ctx, node.NodeID, node.Incarnation); readErr == nil {
		if !samePublicNodeRecord(existing, node) {
			return [32]byte{}, nil, fmt.Errorf("node %s incarnation %d is already registered with a different public identity", nodeIDHex(node.NodeID), node.Incarnation)
		}
	} else if !errors.Is(readErr, gateway.ErrScalingNodeMissing) {
		return [32]byte{}, nil, readErr
	} else if err = backend.writer.PutNode(ctx, node, 0); err != nil {
		return [32]byte{}, nil, err
	}
	target := gateway.NodeReference{NodeID: node.NodeID, Incarnation: node.Incarnation}
	operation, err := backend.submitIntent(ctx, request.RequestID, gateway.ScalingIntentRequest{
		Kind: gateway.ScalingScaleOut, Targets: []gateway.NodeReference{target},
		MaxMoves: 4096, MaxMigrationBytes: 1 << 62,
	})
	if err != nil {
		return [32]byte{}, nil, err
	}
	// The notice is advisory: a directory read failure must not turn an
	// admitted join into a reported failure.
	var notices []clustercontrol.Advisory
	if nodes, listErr := backend.directory.ListNodes(ctx); listErr == nil {
		if notice, shared := sharedFailureDomainAdvisory(nodes, node); shared {
			notices = append(notices, notice)
		}
	}
	return operation, notices, nil
}

func (backend *ScalingOperatorBackend) submitRebalance(ctx context.Context, request clustercontrol.Request) ([32]byte, error) {
	return backend.submitIntent(ctx, request.RequestID, gateway.ScalingIntentRequest{
		Kind: gateway.ScalingRebalance, DesiredNodeCount: request.DesiredNodeCount,
		MaxMoves: request.MaxMoves, MaxMigrationBytes: request.MaxMigrationBytes, HysteresisPPM: request.HysteresisPPM,
	})
}

func (backend *ScalingOperatorBackend) submitDecommission(ctx context.Context, request clustercontrol.Request) ([32]byte, error) {
	nodeID, err := decodeClusterNodeID(request.NodeID)
	if err != nil {
		return [32]byte{}, err
	}
	node, err := backend.directory.ReadNode(ctx, nodeID, request.NodeIncarnation)
	if err != nil {
		return [32]byte{}, err
	}
	if node.Lifecycle != gateway.NodeActive && node.Lifecycle != gateway.NodeDraining && node.Lifecycle != gateway.NodeDecommissioned {
		return [32]byte{}, fmt.Errorf("node %s is not active or draining", request.NodeID)
	}
	// Submission only owns durable intent admission. The controller owns
	// frontend drain, lifecycle CAS and retirement, including retries after
	// crashes. Running that same workflow here races its first reconcile and
	// can report failure after the operation is already durably admitted.
	return backend.submitIntent(ctx, request.RequestID, gateway.ScalingIntentRequest{
		Kind:     gateway.ScalingDecommission,
		Drain:    gateway.NodeReference{NodeID: nodeID, Incarnation: request.NodeIncarnation},
		MaxMoves: 4096, MaxMigrationBytes: 1 << 62,
	})
}

func (backend *ScalingOperatorBackend) submitIntent(ctx context.Context, requestID string, request gateway.ScalingIntentRequest) ([32]byte, error) {
	id, err := decodeClusterRequestID(requestID)
	if err != nil {
		return [32]byte{}, err
	}
	request.RequestID = id
	if !request.Valid() {
		return [32]byte{}, gateway.ErrInvalidScalingMetadata
	}
	snapshot, err := backend.catalog.Read(ctx)
	if err != nil || snapshot == nil {
		return [32]byte{}, errors.Join(err, errClusterControlUnavailable)
	}
	intent := gateway.ScalingIntent{ID: request.ID(), Request: request, CatalogGeneration: snapshot.Generation(),
		Revision: 1, DirectoryRevision: 1, State: gateway.ScalingReserved}
	intents, err := backend.directory.ListScalingIntents(ctx)
	if err != nil {
		return [32]byte{}, err
	}
	for _, prior := range intents {
		if prior.Request.RequestID != intent.Request.RequestID {
			continue
		}
		if prior.ID != intent.ID {
			return [32]byte{}, errors.New("request ID was already used for a different scaling intent")
		}
		return prior.ID, nil
	}
	if err = backend.writer.PutScalingIntent(ctx, intent, 0); err != nil {
		// A concurrent gateway may have committed the same immutable intent.
		if _, retryErr := backend.directory.ReadScalingIntent(ctx, intent.ID); retryErr == nil {
			return intent.ID, nil
		}
		return [32]byte{}, err
	}
	return intent.ID, nil
}

// sharedFailureDomainAdvisory warns, without rejecting, that a joining node
// shares its operator-assigned failure domain with existing storage nodes.
// Placement never puts two replicas of one group in one failure domain, so
// such a node cannot receive a replica of a group already served there.
func sharedFailureDomainAdvisory(nodes []gateway.NodeRecord, joining gateway.NodeRecord) (clustercontrol.Advisory, bool) {
	if joining.Roles&gateway.NodeRoleStorage == 0 {
		return clustercontrol.Advisory{}, false
	}
	shared := 0
	for _, node := range nodes {
		if node.NodeID == joining.NodeID || node.Roles&gateway.NodeRoleStorage == 0 ||
			node.Lifecycle == gateway.NodeDecommissioned || node.FailureDomain != joining.FailureDomain {
			continue
		}
		shared++
	}
	if shared == 0 {
		return clustercontrol.Advisory{}, false
	}
	return clustercontrol.Advisory{Code: "shared_failure_domain",
		Detail: "failure domain " + strconv.Quote(joining.FailureDomain) + " is shared with " +
			strconv.Itoa(shared) + " existing storage node(s); groups already served in that domain keep their replica there and are not moved to this node"}, true
}

// Capacity and receive limits are refreshed from authenticated readiness;
// retries compare the stable public identity, not the initial capacity hints.
func samePublicNodeRecord(left, right gateway.NodeRecord) bool {
	return left.NodeID == right.NodeID && left.Incarnation == right.Incarnation &&
		left.ServiceKeyDigest == right.ServiceKeyDigest &&
		left.DataEndpoint == right.DataEndpoint && left.NativeEndpoint == right.NativeEndpoint &&
		left.ControlEndpoint == right.ControlEndpoint && left.GatewayEndpoint == right.GatewayEndpoint &&
		left.DataAddress == right.DataAddress && left.NativeAddress == right.NativeAddress &&
		left.ControlAddress == right.ControlAddress && left.GatewayAddress == right.GatewayAddress &&
		left.FailureDomain == right.FailureDomain && left.Roles == right.Roles
}

func scalingNodeRecordFromDescriptor(descriptor clustercontrol.NodeDescriptor, generation uint64) (gateway.NodeRecord, error) {
	if !descriptor.Valid() {
		return gateway.NodeRecord{}, clustercontrol.ErrInvalidNodeDescriptor
	}
	var node rafttransport.NodeID
	if _, err := hex.Decode(node[:], []byte(descriptor.NodeID)); err != nil {
		return gateway.NodeRecord{}, err
	}
	var serviceKeyDigest replication.Digest
	if _, err := hex.Decode(serviceKeyDigest[:], []byte(descriptor.ServiceKeyDigest)); err != nil || serviceKeyDigest == (replication.Digest{}) {
		return gateway.NodeRecord{}, clustercontrol.ErrInvalidNodeDescriptor
	}
	roles := gateway.NodeRole(0)
	for _, role := range descriptor.Roles {
		switch role {
		case "storage":
			roles |= gateway.NodeRoleStorage
		case "catalog":
			roles |= gateway.NodeRoleCatalog
		case "gateway":
			// A public descriptor cannot certify an active gateway session. A
			// gateway role is therefore rejected until the control participant
			// enrollment supplies GatewayIdentity through a trusted local path.
			return gateway.NodeRecord{}, errors.New("gateway role requires a certified participant identity")
		case "control":
			roles |= gateway.NodeRoleControl
		}
	}
	endpoint := func(value, suffix string) distribution.EndpointID {
		if value != "" {
			return distribution.EndpointID(value)
		}
		return distribution.EndpointID(descriptor.NodeID + "/" + suffix)
	}
	if generation == 0 {
		generation = 1
	}
	return gateway.NodeRecord{NodeID: node, Incarnation: descriptor.Incarnation, ServiceKeyDigest: serviceKeyDigest,
		DataEndpoint: endpoint(descriptor.DataEndpoint, "data"), NativeEndpoint: endpoint(descriptor.NativeEndpoint, "native"),
		ControlEndpoint: endpoint(descriptor.ControlEndpoint, "control"),
		DataAddress:     descriptor.DataAddress, NativeAddress: descriptor.NativeAddress, ControlAddress: descriptor.ControlAddress,
		FailureDomain: descriptor.FailureDomain, Roles: roles,
		Capacity: autosplit.CapacityVector(descriptor.Capacity), MigrationCapacity: descriptor.MigrationCapacity,
		MaxReceives: descriptor.MaxReceives, Lifecycle: gateway.NodeJoining, Revision: 1, CatalogGeneration: generation}, nil
}

func currentCatalogGeneration(ctx context.Context, catalog scalingCatalogReader) uint64 {
	if catalog == nil {
		return 1
	}
	snapshot, err := catalog.Read(ctx)
	if err != nil || snapshot == nil || snapshot.Generation() == 0 {
		return 1
	}
	return snapshot.Generation()
}

func decodeClusterRequestID(value string) ([32]byte, error) {
	var id [32]byte
	if len(value) != 64 || strings.ToLower(value) != value {
		return id, clustercontrol.ErrInvalidRequest
	}
	if _, err := hex.Decode(id[:], []byte(value)); err != nil || id == ([32]byte{}) {
		return [32]byte{}, clustercontrol.ErrInvalidRequest
	}
	return id, nil
}

func decodeClusterNodeID(value string) (rafttransport.NodeID, error) {
	var id rafttransport.NodeID
	if len(value) != 32 || strings.ToLower(value) != value {
		return id, clustercontrol.ErrInvalidRequest
	}
	if _, err := hex.Decode(id[:], []byte(value)); err != nil || id == (rafttransport.NodeID{}) {
		return id, clustercontrol.ErrInvalidRequest
	}
	return id, nil
}

func boundedClusterControlError(err error) string {
	if err == nil {
		return ""
	}
	return boundedClusterControlMessage(err.Error())
}

func boundedClusterControlMessage(message string) string {
	message = strings.ReplaceAll(message, "\x00", "")
	message = strings.ReplaceAll(message, "\r", " ")
	message = strings.ReplaceAll(message, "\n", " ")
	if len(message) > clustercontrol.MaxErrorBytes {
		message = message[:clustercontrol.MaxErrorBytes]
	}
	return message
}

type clusterControlBackend interface {
	ExecuteClusterControl(context.Context, clustercontrol.Request) clustercontrol.Response
}

// clusterControlServer is the NDJSON adapter installed on the authenticated
// gateway-client listener. It handles one request per connection, matching
// clustercontrol.Client's bounded transport lifetime.
type clusterControlServer struct {
	backend   clusterControlBackend
	authorize func(context.Context, serviceauthz.Capability) bool
}

func (server *clusterControlServer) Serve(ctx context.Context, connection net.Conn) error {
	if server == nil || server.backend == nil || ctx == nil || connection == nil {
		return errClusterControlUnavailable
	}
	defer connection.Close()
	reader := bufio.NewReaderSize(connection, clustercontrol.MaxRequestBytes+1)
	line, err := reader.ReadBytes('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return server.ServeLine(ctx, connection, line)
}

// ServeLine is used by the shared gateway scanner after it has already read
// the first NDJSON line.  It avoids putting bytes back into a net.Conn (which
// would be racy with TLS shutdown) while preserving the same bounded decoder.
func (server *clusterControlServer) ServeLine(ctx context.Context, connection net.Conn, line []byte) error {
	if server == nil || server.backend == nil || ctx == nil || connection == nil {
		return errClusterControlUnavailable
	}
	defer connection.Close()
	if len(line) > clustercontrol.MaxRequestBytes {
		return clustercontrol.ErrFrameBound
	}
	writeResponse := func(response clustercontrol.Response) error {
		encoded, encodeErr := clustercontrol.EncodeResponse(response)
		if encodeErr != nil {
			return encodeErr
		}
		_, writeErr := connection.Write(encoded)
		return writeErr
	}
	request, decodeErr := clustercontrol.DecodeRequest(line)
	if decodeErr != nil {
		requestID, _ := clustercontrol.NewRequestID()
		return writeResponse(clustercontrol.Response{
			Format: clustercontrol.Format, Op: clustercontrol.OpNodes, OK: false,
			RequestID: requestID, Error: boundedClusterControlError(decodeErr),
		})
	}
	required := serviceauthz.CapabilityTopology
	if request.Op == clustercontrol.OpJoin || request.Op == clustercontrol.OpRebalance || request.Op == clustercontrol.OpDecommission {
		required |= serviceauthz.CapabilityMembership
	}
	if server.authorize != nil && !server.authorize(ctx, required) {
		return writeResponse(clustercontrol.Response{
			Format: clustercontrol.Format, Op: request.Op, RequestID: request.RequestID,
			OK: false, Error: errClusterControlAuth.Error(),
		})
	}
	return writeResponse(server.backend.ExecuteClusterControl(ctx, request))
}

type clusterControlContextKey struct{}

func withClusterControlServer(ctx context.Context, server *clusterControlServer) context.Context {
	if ctx == nil || server == nil {
		return ctx
	}
	return context.WithValue(ctx, clusterControlContextKey{}, server)
}

func clusterControlServerFromContext(ctx context.Context) *clusterControlServer {
	if ctx == nil {
		return nil
	}
	server, _ := ctx.Value(clusterControlContextKey{}).(*clusterControlServer)
	return server
}

func clusterControlRequestCandidate(line []byte) bool {
	trimmed := bytes.TrimSpace(line)
	return bytes.HasPrefix(trimmed, []byte(`{"format":`)) && bytes.Contains(trimmed, []byte(`"op":"cluster_`))
}
