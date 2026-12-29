package gatewayruntime

import (
	"context"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// frontendParticipantDiscriminator selects the authenticated gateway-control
// participant RPC. It is deliberately separate from catalog-drain envelopes:
// the latter carry only a catalog fence and cannot attest to live frontend
// sessions.
var frontendParticipantDiscriminator = [...]byte{'V', 'B', 'D', 'P', 'A', 'R', 'T', 1}

// frontendDrainPrepareDiscriminator selects the authenticated request that
// asks the gateway owning a remote participant to close its own admission and
// persist the Prepared drain child. It is a separate frame from the read-only
// participant scan so a caller cannot accidentally turn an evidence request
// into a lifecycle side effect.
var frontendDrainPrepareDiscriminator = [...]byte{'V', 'B', 'D', 'D', 'R', 'A', 'I', 1}

const (
	frontendParticipantRequestWireSize  = 225
	frontendParticipantResponseWireSize = 297
	frontendDrainPrepareRequestWireSize = frontendParticipantRequestWireSize + 32
	frontendParticipantNonceSize        = 16
	frontendParticipantReadTimeout      = 5 * time.Second
)

var (
	errFrontendParticipantWire = errors.New("gatewayruntime: invalid frontend participant wire")
	errFrontendParticipantAuth = errors.New("gatewayruntime: frontend participant authorization failed")
)

type frontendParticipantScanRequest struct {
	Nonce                   [frontendParticipantNonceSize]byte
	NodeID                  rafttransport.NodeID
	Incarnation             uint64
	ServiceKeyDigest        replication.Digest
	NodeRevision            uint64
	CatalogGeneration       uint64
	Lifecycle               gateway.NodeLifecycle
	GatewayNodeID           rafttransport.NodeID
	GatewayIncarnation      uint64
	GatewayServiceKeyDigest replication.Digest
	ServiceID               [16]byte
	SessionID               [16]byte
	SessionRevision         uint64
	ParticipantDigest       replication.Digest
}

func newFrontendParticipantScanRequest(record gateway.NodeRecord) (frontendParticipantScanRequest, error) {
	if !record.Valid() {
		return frontendParticipantScanRequest{}, gateway.ErrInvalidScalingMetadata
	}
	var request frontendParticipantScanRequest
	if _, err := io.ReadFull(cryptorand.Reader, request.Nonce[:]); err != nil {
		return frontendParticipantScanRequest{}, err
	}
	request.NodeID = record.NodeID
	request.Incarnation = record.Incarnation
	request.ServiceKeyDigest = record.ServiceKeyDigest
	request.NodeRevision = record.Revision
	request.CatalogGeneration = record.CatalogGeneration
	request.Lifecycle = record.Lifecycle
	request.GatewayNodeID = record.Gateway.NodeID
	request.GatewayIncarnation = record.Gateway.Incarnation
	request.GatewayServiceKeyDigest = record.Gateway.ServiceKeyDigest
	request.ServiceID = record.Gateway.ServiceID
	request.SessionID = record.Gateway.SessionID
	request.SessionRevision = record.Gateway.SessionRevision
	request.ParticipantDigest = record.Gateway.ParticipantDigest
	return request, nil
}

func (request frontendParticipantScanRequest) valid() bool {
	return request.NodeID != (rafttransport.NodeID{}) && request.Incarnation != 0 &&
		request.ServiceKeyDigest != (replication.Digest{}) && request.NodeRevision != 0 &&
		request.CatalogGeneration != 0 && request.Lifecycle.Valid() &&
		request.GatewayNodeID != (rafttransport.NodeID{}) && request.GatewayIncarnation != 0 &&
		request.GatewayServiceKeyDigest != (replication.Digest{}) && request.ServiceID != ([16]byte{}) &&
		request.SessionID != ([16]byte{}) && request.SessionRevision != 0 &&
		request.ParticipantDigest != (replication.Digest{})
}

func (request frontendParticipantScanRequest) matches(record gateway.NodeRecord) bool {
	return record.Valid() && request.valid() && request.NodeID == record.NodeID &&
		request.Incarnation == record.Incarnation && request.ServiceKeyDigest == record.ServiceKeyDigest &&
		request.NodeRevision == record.Revision && request.CatalogGeneration == record.CatalogGeneration &&
		request.Lifecycle == record.Lifecycle && request.GatewayNodeID == record.Gateway.NodeID &&
		request.GatewayIncarnation == record.Gateway.Incarnation &&
		request.GatewayServiceKeyDigest == record.Gateway.ServiceKeyDigest &&
		request.ServiceID == record.Gateway.ServiceID && request.SessionID == record.Gateway.SessionID &&
		request.SessionRevision == record.Gateway.SessionRevision &&
		request.ParticipantDigest == record.Gateway.ParticipantDigest
}

func (request frontendParticipantScanRequest) marshalWithDiscriminator(discriminator [8]byte) []byte {
	encoded := make([]byte, frontendParticipantRequestWireSize)
	copy(encoded[:8], discriminator[:])
	copy(encoded[8:24], request.Nonce[:])
	copy(encoded[24:40], request.NodeID[:])
	binary.LittleEndian.PutUint64(encoded[40:48], request.Incarnation)
	copy(encoded[48:80], request.ServiceKeyDigest[:])
	binary.LittleEndian.PutUint64(encoded[80:88], request.NodeRevision)
	binary.LittleEndian.PutUint64(encoded[88:96], request.CatalogGeneration)
	encoded[96] = byte(request.Lifecycle)
	copy(encoded[97:113], request.GatewayNodeID[:])
	binary.LittleEndian.PutUint64(encoded[113:121], request.GatewayIncarnation)
	copy(encoded[121:153], request.GatewayServiceKeyDigest[:])
	copy(encoded[153:169], request.ServiceID[:])
	copy(encoded[169:185], request.SessionID[:])
	binary.LittleEndian.PutUint64(encoded[185:193], request.SessionRevision)
	copy(encoded[193:225], request.ParticipantDigest[:])
	return encoded
}

func (request frontendParticipantScanRequest) marshal() []byte {
	return request.marshalWithDiscriminator(frontendParticipantDiscriminator)
}

func unmarshalFrontendParticipantScanRequestWithDiscriminator(
	encoded []byte, discriminator [8]byte,
) (frontendParticipantScanRequest, error) {
	if len(encoded) != frontendParticipantRequestWireSize {
		return frontendParticipantScanRequest{}, errFrontendParticipantWire
	}
	if string(encoded[:8]) != string(discriminator[:]) {
		return frontendParticipantScanRequest{}, errFrontendParticipantWire
	}
	var request frontendParticipantScanRequest
	copy(request.Nonce[:], encoded[8:24])
	copy(request.NodeID[:], encoded[24:40])
	request.Incarnation = binary.LittleEndian.Uint64(encoded[40:48])
	copy(request.ServiceKeyDigest[:], encoded[48:80])
	request.NodeRevision = binary.LittleEndian.Uint64(encoded[80:88])
	request.CatalogGeneration = binary.LittleEndian.Uint64(encoded[88:96])
	request.Lifecycle = gateway.NodeLifecycle(encoded[96])
	copy(request.GatewayNodeID[:], encoded[97:113])
	request.GatewayIncarnation = binary.LittleEndian.Uint64(encoded[113:121])
	copy(request.GatewayServiceKeyDigest[:], encoded[121:153])
	copy(request.ServiceID[:], encoded[153:169])
	copy(request.SessionID[:], encoded[169:185])
	request.SessionRevision = binary.LittleEndian.Uint64(encoded[185:193])
	copy(request.ParticipantDigest[:], encoded[193:225])
	if !request.valid() {
		return frontendParticipantScanRequest{}, errFrontendParticipantWire
	}
	return request, nil
}

func unmarshalFrontendParticipantScanRequest(encoded []byte) (frontendParticipantScanRequest, error) {
	return unmarshalFrontendParticipantScanRequestWithDiscriminator(encoded, frontendParticipantDiscriminator)
}

type frontendDrainPrepareRequest struct {
	frontendParticipantScanRequest
	IntentID [32]byte
}

func newFrontendDrainPrepareRequest(record gateway.NodeRecord, intentID [32]byte) (frontendDrainPrepareRequest, error) {
	request, err := newFrontendParticipantScanRequest(record)
	if err != nil {
		return frontendDrainPrepareRequest{}, err
	}
	if intentID == ([32]byte{}) {
		return frontendDrainPrepareRequest{}, gateway.ErrScalingIntentMissing
	}
	return frontendDrainPrepareRequest{frontendParticipantScanRequest: request, IntentID: intentID}, nil
}

func (request frontendDrainPrepareRequest) valid() bool {
	return request.frontendParticipantScanRequest.valid() && request.IntentID != ([32]byte{}) &&
		request.Lifecycle == gateway.NodeActive
}

func (request frontendDrainPrepareRequest) marshal() []byte {
	encoded := make([]byte, frontendDrainPrepareRequestWireSize)
	copy(encoded[:frontendParticipantRequestWireSize],
		request.frontendParticipantScanRequest.marshalWithDiscriminator(frontendDrainPrepareDiscriminator))
	copy(encoded[frontendParticipantRequestWireSize:], request.IntentID[:])
	return encoded
}

func unmarshalFrontendDrainPrepareRequest(encoded []byte) (frontendDrainPrepareRequest, error) {
	if len(encoded) != frontendDrainPrepareRequestWireSize {
		return frontendDrainPrepareRequest{}, errFrontendParticipantWire
	}
	base, err := unmarshalFrontendParticipantScanRequestWithDiscriminator(
		encoded[:frontendParticipantRequestWireSize], frontendDrainPrepareDiscriminator)
	if err != nil {
		return frontendDrainPrepareRequest{}, err
	}
	var request frontendDrainPrepareRequest
	request.frontendParticipantScanRequest = base
	copy(request.IntentID[:], encoded[frontendParticipantRequestWireSize:])
	if !request.valid() {
		return frontendDrainPrepareRequest{}, errFrontendParticipantWire
	}
	return request, nil
}

type frontendParticipantScanResponse struct {
	Nonce    [frontendParticipantNonceSize]byte
	Evidence gateway.GatewayParticipantEvidence
}

type frontendParticipantMemberOpener interface {
	OpenGatewayControlMember(context.Context, gateway.ClusterCatalogDrainMember) (rafttransport.PeerConnection, error)
}

type frontendParticipantMemberAddress func(gateway.ClusterCatalogDrainMember) (string, bool)

func (response frontendParticipantScanResponse) valid() bool {
	evidence := response.Evidence
	return evidence.NodeID != (rafttransport.NodeID{}) && evidence.Incarnation != 0 &&
		evidence.ServiceKeyDigest != (replication.Digest{}) && evidence.NodeRevision != 0 &&
		evidence.CatalogGeneration != 0 && evidence.GatewayNodeID != (rafttransport.NodeID{}) &&
		evidence.GatewayIncarnation != 0 && evidence.GatewayServiceKeyDigest != (replication.Digest{}) &&
		evidence.ServiceID != ([16]byte{}) && evidence.SessionID != ([16]byte{}) &&
		evidence.SessionRevision != 0 && evidence.ParticipantDigest != (replication.Digest{}) &&
		evidence.DirectoryRevision != 0 && evidence.Digest != (replication.Digest{})
}

func (response frontendParticipantScanResponse) marshalWithDiscriminator(discriminator [8]byte) []byte {
	encoded := make([]byte, frontendParticipantResponseWireSize)
	copy(encoded[:8], discriminator[:])
	copy(encoded[8:24], response.Nonce[:])
	evidence := response.Evidence
	copy(encoded[24:40], evidence.NodeID[:])
	binary.LittleEndian.PutUint64(encoded[40:48], evidence.Incarnation)
	copy(encoded[48:80], evidence.ServiceKeyDigest[:])
	binary.LittleEndian.PutUint64(encoded[80:88], evidence.NodeRevision)
	binary.LittleEndian.PutUint64(encoded[88:96], evidence.CatalogGeneration)
	copy(encoded[96:112], evidence.GatewayNodeID[:])
	binary.LittleEndian.PutUint64(encoded[112:120], evidence.GatewayIncarnation)
	copy(encoded[120:152], evidence.GatewayServiceKeyDigest[:])
	copy(encoded[152:168], evidence.ServiceID[:])
	copy(encoded[168:184], evidence.SessionID[:])
	binary.LittleEndian.PutUint64(encoded[184:192], evidence.SessionRevision)
	copy(encoded[192:224], evidence.ParticipantDigest[:])
	binary.LittleEndian.PutUint64(encoded[224:232], evidence.DirectoryRevision)
	if evidence.Active {
		encoded[232] = 1
	}
	copy(encoded[233:265], evidence.Digest[:])
	digest := sha256.Sum256(encoded[:265])
	copy(encoded[265:], digest[:])
	return encoded
}

func (response frontendParticipantScanResponse) marshal() []byte {
	return response.marshalWithDiscriminator(frontendParticipantDiscriminator)
}

func unmarshalFrontendParticipantScanResponseWithDiscriminator(
	encoded []byte, discriminator [8]byte,
) (frontendParticipantScanResponse, error) {
	if len(encoded) != frontendParticipantResponseWireSize ||
		string(encoded[:8]) != string(discriminator[:]) {
		return frontendParticipantScanResponse{}, errFrontendParticipantWire
	}
	expected := sha256.Sum256(encoded[:265])
	if string(expected[:]) != string(encoded[265:]) || encoded[232] > 1 {
		return frontendParticipantScanResponse{}, errFrontendParticipantWire
	}
	var response frontendParticipantScanResponse
	copy(response.Nonce[:], encoded[8:24])
	copy(response.Evidence.NodeID[:], encoded[24:40])
	response.Evidence.Incarnation = binary.LittleEndian.Uint64(encoded[40:48])
	copy(response.Evidence.ServiceKeyDigest[:], encoded[48:80])
	response.Evidence.NodeRevision = binary.LittleEndian.Uint64(encoded[80:88])
	response.Evidence.CatalogGeneration = binary.LittleEndian.Uint64(encoded[88:96])
	copy(response.Evidence.GatewayNodeID[:], encoded[96:112])
	response.Evidence.GatewayIncarnation = binary.LittleEndian.Uint64(encoded[112:120])
	copy(response.Evidence.GatewayServiceKeyDigest[:], encoded[120:152])
	copy(response.Evidence.ServiceID[:], encoded[152:168])
	copy(response.Evidence.SessionID[:], encoded[168:184])
	response.Evidence.SessionRevision = binary.LittleEndian.Uint64(encoded[184:192])
	copy(response.Evidence.ParticipantDigest[:], encoded[192:224])
	response.Evidence.DirectoryRevision = binary.LittleEndian.Uint64(encoded[224:232])
	response.Evidence.Active = encoded[232] != 0
	copy(response.Evidence.Digest[:], encoded[233:265])
	if response.Evidence.NodeID == (rafttransport.NodeID{}) || response.Evidence.Incarnation == 0 ||
		response.Evidence.ServiceKeyDigest == (replication.Digest{}) || response.Evidence.NodeRevision == 0 ||
		response.Evidence.CatalogGeneration == 0 || response.Evidence.GatewayNodeID == (rafttransport.NodeID{}) ||
		response.Evidence.GatewayIncarnation == 0 || response.Evidence.GatewayServiceKeyDigest == (replication.Digest{}) ||
		response.Evidence.ServiceID == ([16]byte{}) || response.Evidence.SessionID == ([16]byte{}) ||
		response.Evidence.SessionRevision == 0 || response.Evidence.ParticipantDigest == (replication.Digest{}) ||
		response.Evidence.DirectoryRevision == 0 || response.Evidence.Digest == (replication.Digest{}) {
		return frontendParticipantScanResponse{}, errFrontendParticipantWire
	}
	return response, nil
}

func unmarshalFrontendParticipantScanResponse(encoded []byte) (frontendParticipantScanResponse, error) {
	return unmarshalFrontendParticipantScanResponseWithDiscriminator(encoded, frontendParticipantDiscriminator)
}

func frontendParticipantDeadline(ctx context.Context, configured time.Time) time.Time {
	if configured.IsZero() {
		configured = time.Now().Add(frontendParticipantReadTimeout)
	}
	if deadline, found := ctx.Deadline(); found && deadline.Before(configured) {
		return deadline
	}
	return configured
}

func writeFrontendParticipantFrame(connection rafttransport.PeerConnection, frame []byte) error {
	for len(frame) != 0 {
		written, err := connection.Write(frame)
		if written > 0 {
			frame = frame[written:]
		}
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func frontendParticipantRemoteError(ctx context.Context, err error) error {
	if ctx != nil && ctx.Err() != nil {
		return errors.Join(ctx.Err(), gateway.ErrControlPeerUnreachable, err)
	}
	return errors.Join(gateway.ErrControlPeerUnreachable, err)
}

// controlRoundRetryable reports a control round that a fresh read of the
// directory may let succeed: the metadata moved, or a peer did not answer.
func controlRoundRetryable(err error) bool {
	return (errors.Is(err, gateway.ErrScalingRevision) || errors.Is(err, gateway.ErrControlPeerUnreachable)) &&
		!errors.Is(err, gateway.ErrScalingIdentity)
}

func (runtime *Runtime) clusterControlAddressOf(member gateway.ClusterCatalogDrainMember) (string, bool) {
	runtime.clusterControlOpener.mu.RLock()
	address, found := runtime.clusterControlOpener.findMemberLocked(member)
	runtime.clusterControlOpener.mu.RUnlock()
	return address, found
}

func (runtime *Runtime) scanRemoteGatewayParticipant(
	ctx context.Context, record gateway.NodeRecord,
) (gateway.GatewayParticipantEvidence, error) {
	profile := runtime.config.TLSProfile
	if profile == nil || runtime.clusterControlOpener == nil {
		return gateway.GatewayParticipantEvidence{}, fmt.Errorf(
			"%w: remote gateway participant control is unavailable", gateway.ErrScalingRevision,
		)
	}
	return scanRemoteGatewayParticipantOverControl(ctx, record, profile, runtime.clusterControlOpener,
		runtime.clusterControlAddressOf, runtime.controlReadDeadline, runtime.controlWriteDeadline)
}

// prepareRemoteFrontendDrain asks the gateway that owns record.Gateway to
// close its own admission and persist the exact Prepared child. The request
// carries the immutable decommission intent ID so a target with duplicate or
// stale local intent rows fails closed instead of choosing a different drain.
func (runtime *Runtime) prepareRemoteFrontendDrain(
	ctx context.Context, record gateway.NodeRecord, intentID [32]byte,
) error {
	profile := runtime.config.TLSProfile
	if profile == nil || runtime.clusterControlOpener == nil {
		return fmt.Errorf("%w: remote gateway frontend drain control is unavailable", ErrScalingControllerBlocked)
	}
	request, err := newFrontendDrainPrepareRequest(record, intentID)
	if err != nil {
		return err
	}
	response, err := roundTripRemoteFrontendParticipant(
		ctx, record, profile, runtime.clusterControlOpener, runtime.clusterControlAddressOf,
		request.marshal(), frontendDrainPrepareDiscriminator,
		runtime.controlReadDeadline, runtime.controlWriteDeadline,
	)
	if err != nil {
		return err
	}
	if response.Nonce != request.Nonce || !response.Evidence.ValidFor(record) {
		return errors.Join(gateway.ErrScalingRevision, errFrontendParticipantWire)
	}
	return nil
}

func roundTripFixedControlFrame(
	ctx context.Context, connection rafttransport.PeerConnection,
	readDeadline, writeDeadline rafttransport.DeadlineFunc,
	request []byte, responseSize int,
) ([]byte, error) {
	if err := setFrontendParticipantDeadline(ctx, connection, writeDeadline, true); err != nil {
		return nil, frontendParticipantRemoteError(ctx, err)
	}
	if err := writeFrontendParticipantFrame(connection, request); err != nil {
		return nil, frontendParticipantRemoteError(ctx, err)
	}
	if err := setFrontendParticipantDeadline(ctx, connection, readDeadline, false); err != nil {
		return nil, frontendParticipantRemoteError(ctx, err)
	}
	encoded := make([]byte, responseSize)
	if _, err := io.ReadFull(connection, encoded); err != nil {
		return nil, frontendParticipantRemoteError(ctx, err)
	}
	return encoded, nil
}

func verifyControlPeer(
	connection rafttransport.PeerConnection,
	traffic rafttransport.TrafficClass,
	trust rafttransport.TrustDomain,
	node rafttransport.NodeID,
	keyDigest replication.Digest,
) bool {
	peer := connection.PeerIdentity()
	return connection.TrafficClass() == traffic &&
		peer.TrustDomain == trust && peer.Node == node &&
		replication.Digest(connection.PeerKeyDigest()) == keyDigest
}

// roundTripRemoteFrontendParticipant performs the common authenticated
// endpoint, peer-identity, and bounded-frame checks for participant RPCs.
func roundTripRemoteFrontendParticipant(
	ctx context.Context, record gateway.NodeRecord, profile *rafttransport.PeerTLS,
	opener frontendParticipantMemberOpener, addressOf frontendParticipantMemberAddress,
	request []byte, responseDiscriminator [8]byte,
	readDeadline, writeDeadline rafttransport.DeadlineFunc,
) (frontendParticipantScanResponse, error) {
	if ctx == nil || !record.Valid() || profile == nil || opener == nil || addressOf == nil || len(request) == 0 {
		return frontendParticipantScanResponse{}, fmt.Errorf(
			"%w: remote gateway participant control is unavailable", gateway.ErrScalingRevision,
		)
	}
	member := gateway.ClusterCatalogDrainMember{Node: record.Gateway.NodeID, Incarnation: record.Gateway.Incarnation}
	if address, found := addressOf(member); !found || address != record.GatewayAddress {
		return frontendParticipantScanResponse{}, fmt.Errorf(
			"%w: gateway participant endpoint is not the authenticated directory endpoint", gateway.ErrScalingRevision,
		)
	}
	connection, err := opener.OpenGatewayControlMember(ctx, member)
	if err != nil {
		return frontendParticipantScanResponse{}, frontendParticipantRemoteError(ctx, err)
	}
	if connection == nil {
		return frontendParticipantScanResponse{}, fmt.Errorf("%w: nil gateway participant connection", gateway.ErrScalingRevision)
	}
	defer connection.Close()
	stop := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stop()
	if !verifyControlPeer(connection, rafttransport.TrafficGatewayControl, profile.LocalIdentity().TrustDomain, member.Node, record.Gateway.ServiceKeyDigest) {
		return frontendParticipantScanResponse{}, fmt.Errorf("%w: gateway participant peer binding differs from the directory", gateway.ErrScalingIdentity)
	}
	encoded, err := roundTripFixedControlFrame(ctx, connection, readDeadline, writeDeadline, request, frontendParticipantResponseWireSize)
	if err != nil {
		return frontendParticipantScanResponse{}, err
	}
	response, err := unmarshalFrontendParticipantScanResponseWithDiscriminator(encoded, responseDiscriminator)
	if err != nil {
		return frontendParticipantScanResponse{}, errors.Join(gateway.ErrScalingRevision, errFrontendParticipantWire)
	}
	return response, nil
}

func scanRemoteGatewayParticipantOverControl(
	ctx context.Context, record gateway.NodeRecord, profile *rafttransport.PeerTLS,
	opener frontendParticipantMemberOpener, addressOf frontendParticipantMemberAddress,
	readDeadline, writeDeadline rafttransport.DeadlineFunc,
) (gateway.GatewayParticipantEvidence, error) {
	request, err := newFrontendParticipantScanRequest(record)
	if err != nil {
		return gateway.GatewayParticipantEvidence{}, err
	}
	response, err := roundTripRemoteFrontendParticipant(
		ctx, record, profile, opener, addressOf,
		request.marshal(), frontendParticipantDiscriminator,
		readDeadline, writeDeadline,
	)
	if err != nil {
		return gateway.GatewayParticipantEvidence{}, err
	}
	if response.Nonce != request.Nonce || !response.Evidence.ValidFor(record) {
		return gateway.GatewayParticipantEvidence{}, errors.Join(gateway.ErrScalingRevision, errFrontendParticipantWire)
	}
	return response.Evidence, nil
}

func (runtime *Runtime) serveFrontendParticipantConnection(
	ctx context.Context, connection rafttransport.PeerConnection,
) error {
	if runtime == nil || ctx == nil || connection == nil {
		return errFrontendParticipantAuth
	}
	return serveFrontendParticipantConnectionWith(ctx, connection,
		runtime.authorizeFrontendParticipantPeer,
		func(readContext context.Context, node rafttransport.NodeID, incarnation uint64) (gateway.NodeRecord, error) {
			if runtime.authority == nil {
				return gateway.NodeRecord{}, errFrontendParticipantAuth
			}
			return runtime.authority.ReadNode(readContext, node, incarnation)
		}, runtime.scanLocalGatewayParticipant, runtime.controlReadDeadline, runtime.controlWriteDeadline)
}

func (runtime *Runtime) serveFrontendDrainPrepareConnection(
	ctx context.Context, connection rafttransport.PeerConnection,
) error {
	if runtime == nil || ctx == nil || connection == nil {
		return errFrontendParticipantAuth
	}
	return serveFrontendDrainPrepareConnectionWith(ctx, connection,
		runtime.authorizeFrontendDrainPreparePeer,
		func(readContext context.Context, node rafttransport.NodeID, incarnation uint64) (gateway.NodeRecord, error) {
			if runtime.authority == nil {
				return gateway.NodeRecord{}, errFrontendParticipantAuth
			}
			return runtime.authority.ReadNode(readContext, node, incarnation)
		},
		func(readContext context.Context, record gateway.NodeRecord, intentID [32]byte) error {
			intent, err := runtime.decommissionIntentForNode(readContext, record)
			if err != nil {
				return err
			}
			if intent.ID != intentID {
				return errors.Join(gateway.ErrScalingIdentity, errFrontendParticipantAuth)
			}
			return runtime.PrepareFrontendDrain(readContext, record)
		}, runtime.scanLocalGatewayParticipant, runtime.controlReadDeadline, runtime.controlWriteDeadline)
}

// authorizeFrontendDrainPreparePeer is stricter than the read-only
// participant scan. Preparing a remote drain closes a public listener and
// persists a catalog proof, so only an authenticated controller-capable
// gateway may request it; the target still verifies the exact durable intent.
func (runtime *Runtime) authorizeFrontendDrainPreparePeer(
	connection rafttransport.PeerConnection,
) bool {
	if runtime == nil || !runtime.authorizeFrontendParticipantPeer(connection) ||
		runtime.config.Authorization == nil || connection == nil {
		return false
	}
	return runtime.config.Authorization.Check(
		connection.PeerIdentity().Node, serviceauthz.CapabilityMembership,
	) == serviceauthz.DecisionAllow
}

func serveFrontendParticipantRPC(
	ctx context.Context, connection rafttransport.PeerConnection,
	authorize func(rafttransport.PeerConnection) bool,
	readDeadline, writeDeadline rafttransport.DeadlineFunc,
	requestSize int,
	handle func(context.Context, []byte) ([]byte, error),
) error {
	if ctx == nil || connection == nil || authorize == nil {
		return errFrontendParticipantAuth
	}
	stop := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stop()
	if !authorize(connection) {
		return errFrontendParticipantAuth
	}
	if err := setFrontendParticipantDeadline(ctx, connection, readDeadline, false); err != nil {
		return err
	}
	requestBytes := make([]byte, requestSize)
	if _, err := io.ReadFull(connection, requestBytes); err != nil {
		return err
	}
	reply, err := handle(ctx, requestBytes)
	if err != nil {
		return err
	}
	if err := setFrontendParticipantDeadline(ctx, connection, writeDeadline, true); err != nil {
		return err
	}
	return writeFrontendParticipantFrame(connection, reply)
}

func serveFrontendDrainPrepareConnectionWith(
	ctx context.Context, connection rafttransport.PeerConnection,
	authorize func(rafttransport.PeerConnection) bool,
	readRecord func(context.Context, rafttransport.NodeID, uint64) (gateway.NodeRecord, error),
	prepare func(context.Context, gateway.NodeRecord, [32]byte) error,
	scanLocal func(context.Context, gateway.NodeRecord) (gateway.GatewayParticipantEvidence, error),
	readDeadline, writeDeadline rafttransport.DeadlineFunc,
) error {
	if readRecord == nil || prepare == nil || scanLocal == nil {
		return errFrontendParticipantAuth
	}
	return serveFrontendParticipantRPC(ctx, connection, authorize, readDeadline, writeDeadline,
		frontendDrainPrepareRequestWireSize, func(ctx context.Context, requestBytes []byte) ([]byte, error) {
			request, err := unmarshalFrontendDrainPrepareRequest(requestBytes)
			if err != nil {
				return nil, err
			}
			record, err := readRecord(ctx, request.NodeID, request.Incarnation)
			if err != nil {
				return nil, errors.Join(gateway.ErrScalingRevision, err)
			}
			if !request.frontendParticipantScanRequest.matches(record) {
				return nil, errors.Join(gateway.ErrScalingIdentity, errFrontendParticipantAuth)
			}
			if err := prepare(ctx, record, request.IntentID); err != nil {
				return nil, fmt.Errorf("prepare remote frontend drain: %w", err)
			}
			evidence, err := scanLocal(ctx, record)
			if err != nil {
				return nil, fmt.Errorf("scan prepared frontend drain: %w", err)
			}
			response := frontendParticipantScanResponse{Nonce: request.Nonce, Evidence: evidence}
			if !response.valid() || !evidence.ValidFor(record) {
				return nil, errors.Join(gateway.ErrScalingRevision, errFrontendParticipantWire)
			}
			return response.marshalWithDiscriminator(frontendDrainPrepareDiscriminator), nil
		})
}

func serveFrontendParticipantConnectionWith(
	ctx context.Context, connection rafttransport.PeerConnection,
	authorize func(rafttransport.PeerConnection) bool,
	readRecord func(context.Context, rafttransport.NodeID, uint64) (gateway.NodeRecord, error),
	scanLocal func(context.Context, gateway.NodeRecord) (gateway.GatewayParticipantEvidence, error),
	readDeadline, writeDeadline rafttransport.DeadlineFunc,
) error {
	if readRecord == nil || scanLocal == nil {
		return errFrontendParticipantAuth
	}
	return serveFrontendParticipantRPC(ctx, connection, authorize, readDeadline, writeDeadline,
		frontendParticipantRequestWireSize, func(ctx context.Context, requestBytes []byte) ([]byte, error) {
			request, err := unmarshalFrontendParticipantScanRequest(requestBytes)
			if err != nil {
				return nil, err
			}
			record, err := readRecord(ctx, request.NodeID, request.Incarnation)
			if err != nil {
				return nil, errors.Join(gateway.ErrScalingRevision, err)
			}
			if !request.matches(record) {
				return nil, errors.Join(gateway.ErrScalingIdentity, errFrontendParticipantAuth)
			}
			evidence, err := scanLocal(ctx, record)
			if err != nil {
				return nil, err
			}
			response := frontendParticipantScanResponse{Nonce: request.Nonce, Evidence: evidence}
			if !response.valid() || !evidence.ValidFor(record) {
				return nil, errors.Join(gateway.ErrScalingRevision, errFrontendParticipantWire)
			}
			return response.marshal(), nil
		})
}

func (runtime *Runtime) authorizeFrontendParticipantPeer(connection rafttransport.PeerConnection) bool {
	if runtime == nil || connection == nil || connection.TrafficClass() != rafttransport.TrafficGatewayControl ||
		runtime.config.TLSProfile == nil || connection.PeerIdentity().TrustDomain != runtime.config.TLSProfile.LocalIdentity().TrustDomain {
		return false
	}
	peer := connection.PeerIdentity()
	rostered := runtime.hasControlRosterNode(peer.Node)
	if !rostered || runtime.config.Authorization == nil ||
		runtime.config.Authorization.Check(peer.Node, serviceauthz.CapabilityTopology) != serviceauthz.DecisionAllow {
		return false
	}
	if runtime.serviceDirectory != nil {
		binding := rafttransport.Binding(connection)
		if runtime.serviceDirectory.CheckGatewayPeer(serviceauthz.AuthenticatedPeer{
			Identity: binding.Identity, KeyDigest: binding.ServiceKeyDigest,
		}) != serviceauthz.DecisionAllow {
			return false
		}
	}
	return true
}
