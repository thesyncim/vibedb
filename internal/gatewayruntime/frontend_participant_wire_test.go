package gatewayruntime

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

type frontendParticipantWirePeer struct {
	net.Conn
	peer  rafttransport.PeerIdentity
	key   [32]byte
	class rafttransport.TrafficClass
}

func (peer *frontendParticipantWirePeer) PeerIdentity() rafttransport.PeerIdentity { return peer.peer }
func (peer *frontendParticipantWirePeer) PeerKeyDigest() [32]byte                  { return peer.key }
func (peer *frontendParticipantWirePeer) TrafficClass() rafttransport.TrafficClass { return peer.class }

type frontendParticipantWireOpener struct {
	connection rafttransport.PeerConnection
}

func (opener frontendParticipantWireOpener) OpenGatewayControlMember(
	context.Context, gateway.ClusterCatalogDrainMember,
) (rafttransport.PeerConnection, error) {
	return opener.connection, nil
}

type frontendParticipantCancelOpener struct {
	connection rafttransport.PeerConnection
	opened     chan struct{}
}

func (opener frontendParticipantCancelOpener) OpenGatewayControlMember(
	context.Context, gateway.ClusterCatalogDrainMember,
) (rafttransport.PeerConnection, error) {
	close(opener.opened)
	return opener.connection, nil
}

func frontendParticipantWireRecord(target *rafttransport.PeerTLS) gateway.NodeRecord {
	return gateway.NodeRecord{
		NodeID: target.LocalIdentity().Node, Incarnation: 3,
		ServiceKeyDigest: replication.Digest{1},
		DataEndpoint:     "data", NativeEndpoint: "native", ControlEndpoint: "control",
		GatewayEndpoint: "gateway", DataAddress: "data-address", NativeAddress: "native-address",
		ControlAddress: "control-address", GatewayAddress: "gateway-control",
		FailureDomain: "worker", Roles: gateway.NodeRoleStorage | gateway.NodeRoleGateway,
		Lifecycle: gateway.NodeDraining, Revision: 2, CatalogGeneration: 7,
		Gateway: gateway.GatewayIdentity{
			NodeID: target.LocalIdentity().Node, Incarnation: 9,
			ServiceKeyDigest: replication.Digest(target.LocalServiceKeyDigest()),
			ServiceID:        [16]byte{2}, SessionID: [16]byte{3}, SessionRevision: 4,
			ParticipantDigest: replication.Digest{5},
		},
	}
}

func frontendParticipantWireEvidence(record gateway.NodeRecord, active bool) gateway.GatewayParticipantEvidence {
	return gateway.GatewayParticipantEvidence{
		NodeID: record.NodeID, Incarnation: record.Incarnation, ServiceKeyDigest: record.ServiceKeyDigest,
		NodeRevision: record.Revision, CatalogGeneration: record.CatalogGeneration,
		GatewayNodeID: record.Gateway.NodeID, GatewayIncarnation: record.Gateway.Incarnation,
		GatewayServiceKeyDigest: record.Gateway.ServiceKeyDigest, ServiceID: record.Gateway.ServiceID,
		SessionID: record.Gateway.SessionID, SessionRevision: record.Gateway.SessionRevision,
		ParticipantDigest: record.Gateway.ParticipantDigest, DirectoryRevision: 8,
		Active: active, Digest: replication.Digest{6},
	}
}

func runFrontendParticipantWireRPC(
	t *testing.T, caller, target *rafttransport.PeerTLS, record gateway.NodeRecord,
	opener func(rafttransport.PeerConnection) frontendParticipantMemberOpener,
	addressOf frontendParticipantMemberAddress,
	scan func(context.Context, gateway.NodeRecord) (gateway.GatewayParticipantEvidence, error),
) (gateway.GatewayParticipantEvidence, error) {
	t.Helper()
	clientRaw, serverRaw := net.Pipe()
	client := &frontendParticipantWirePeer{Conn: clientRaw,
		peer: target.LocalIdentity(), key: target.LocalServiceKeyDigest(), class: rafttransport.TrafficGatewayControl}
	server := &frontendParticipantWirePeer{Conn: serverRaw,
		peer: caller.LocalIdentity(), key: caller.LocalServiceKeyDigest(), class: rafttransport.TrafficGatewayControl}
	serverErr := make(chan error, 1)
	deadline := func() time.Time { return time.Now().Add(time.Second) }
	go func() {
		serverErr <- serveFrontendParticipantConnectionWith(t.Context(), server,
			func(rafttransport.PeerConnection) bool { return true },
			func(context.Context, rafttransport.NodeID, uint64) (gateway.NodeRecord, error) { return record, nil },
			scan, deadline, deadline)
	}()
	evidence, err := scanRemoteGatewayParticipantOverControl(t.Context(), record, caller, opener(client), addressOf, deadline, deadline)
	_ = client.Close()
	_ = server.Close()
	if serverErr := <-serverErr; err == nil && serverErr != nil {
		t.Fatalf("participant server: %v", serverErr)
	}
	return evidence, err
}

func TestRemoteGatewayParticipantScanUsesTargetControlIdentity(t *testing.T) {
	profiles, _ := runtimeControlTLSFixture(t, []serviceauthz.Entry{
		{Node: rafttransport.NodeID{11}, Capabilities: serviceauthz.AllCapabilities},
		{Node: rafttransport.NodeID{12}, Capabilities: serviceauthz.AllCapabilities},
	})
	caller, target := profiles[0], profiles[1]
	record := frontendParticipantWireRecord(target)
	if !record.Valid() {
		t.Fatal("invalid participant wire record")
	}
	active := true
	addressOf := func(member gateway.ClusterCatalogDrainMember) (string, bool) {
		return record.GatewayAddress, member.Node == record.Gateway.NodeID && member.Incarnation == record.Gateway.Incarnation
	}
	firstClientRaw, firstServerRaw := net.Pipe()
	firstClient := &frontendParticipantWirePeer{Conn: firstClientRaw,
		peer: target.LocalIdentity(), key: target.LocalServiceKeyDigest(), class: rafttransport.TrafficGatewayControl}
	firstServer := &frontendParticipantWirePeer{Conn: firstServerRaw,
		peer: caller.LocalIdentity(), key: caller.LocalServiceKeyDigest(), class: rafttransport.TrafficGatewayControl}
	firstServerErr := make(chan error, 1)
	deadline := func() time.Time { return time.Now().Add(time.Second) }
	go func() {
		firstServerErr <- serveFrontendParticipantConnectionWith(t.Context(), firstServer,
			func(rafttransport.PeerConnection) bool { return true },
			func(context.Context, rafttransport.NodeID, uint64) (gateway.NodeRecord, error) { return record, nil },
			func(ctx context.Context, got gateway.NodeRecord) (gateway.GatewayParticipantEvidence, error) {
				if !got.Valid() {
					return gateway.GatewayParticipantEvidence{}, gateway.ErrInvalidScalingMetadata
				}
				return frontendParticipantWireEvidence(record, active), nil
			}, deadline, deadline)
	}()
	first, err := scanRemoteGatewayParticipantOverControl(t.Context(), record, caller,
		frontendParticipantWireOpener{connection: firstClient}, addressOf, deadline, deadline)
	_ = firstClient.Close()
	_ = firstServer.Close()
	if err != nil || !first.Active || !first.ValidFor(record) {
		t.Fatalf("active participant scan = %+v, err=%v", first, err)
	}
	if serverErr := <-firstServerErr; serverErr != nil {
		t.Fatalf("active participant server: %v", serverErr)
	}

	active = false
	second, err := runFrontendParticipantWireRPC(t, caller, target, record,
		func(connection rafttransport.PeerConnection) frontendParticipantMemberOpener {
			return frontendParticipantWireOpener{connection: connection}
		}, addressOf,
		func(context.Context, gateway.NodeRecord) (gateway.GatewayParticipantEvidence, error) {
			return frontendParticipantWireEvidence(record, active), nil
		})
	if err != nil || second.Active || !second.ValidFor(record) {
		t.Fatalf("released participant scan = %+v, err=%v", second, err)
	}
}

func TestRemoteGatewayFrontendDrainPrepareBindsExactIntent(t *testing.T) {
	profiles, _ := runtimeControlTLSFixture(t, []serviceauthz.Entry{
		{Node: rafttransport.NodeID{51}, Capabilities: serviceauthz.AllCapabilities},
		{Node: rafttransport.NodeID{52}, Capabilities: serviceauthz.AllCapabilities},
	})
	caller, target := profiles[0], profiles[1]
	record := frontendParticipantWireRecord(target)
	record.Lifecycle = gateway.NodeActive
	record.Revision = 1
	if !record.Valid() {
		t.Fatal("invalid active participant wire record")
	}
	var intentID [32]byte
	intentID[0] = 0xa1
	request, err := newFrontendDrainPrepareRequest(record, intentID)
	if err != nil {
		t.Fatal(err)
	}
	clientRaw, serverRaw := net.Pipe()
	client := &frontendParticipantWirePeer{Conn: clientRaw,
		peer: target.LocalIdentity(), key: target.LocalServiceKeyDigest(), class: rafttransport.TrafficGatewayControl}
	server := &frontendParticipantWirePeer{Conn: serverRaw,
		peer: caller.LocalIdentity(), key: caller.LocalServiceKeyDigest(), class: rafttransport.TrafficGatewayControl}
	addressOf := func(member gateway.ClusterCatalogDrainMember) (string, bool) {
		return record.GatewayAddress, member.Node == record.Gateway.NodeID && member.Incarnation == record.Gateway.Incarnation
	}
	deadline := func() time.Time { return time.Now().Add(time.Second) }
	prepared := make(chan [32]byte, 1)
	serverErr := make(chan error, 1)
	go func() {
		serverErr <- serveFrontendDrainPrepareConnectionWith(t.Context(), server,
			func(rafttransport.PeerConnection) bool { return true },
			func(context.Context, rafttransport.NodeID, uint64) (gateway.NodeRecord, error) { return record, nil },
			func(_ context.Context, got gateway.NodeRecord, gotIntent [32]byte) error {
				if !got.Valid() {
					return gateway.ErrInvalidScalingMetadata
				}
				prepared <- gotIntent
				return nil
			},
			func(context.Context, gateway.NodeRecord) (gateway.GatewayParticipantEvidence, error) {
				return frontendParticipantWireEvidence(record, false), nil
			}, deadline, deadline)
	}()
	response, err := roundTripRemoteFrontendParticipant(t.Context(), record, caller,
		frontendParticipantWireOpener{connection: client}, addressOf, request.marshal(),
		frontendDrainPrepareDiscriminator, deadline, deadline)
	_ = client.Close()
	_ = server.Close()
	if err != nil || response.Nonce != request.Nonce || !response.Evidence.ValidFor(record) {
		t.Fatalf("prepared participant response = %+v, err=%v", response, err)
	}
	select {
	case got := <-prepared:
		if got != intentID {
			t.Fatalf("prepared intent = %x, want %x", got, intentID)
		}
	case <-time.After(time.Second):
		t.Fatal("target did not receive drain intent")
	}
	if err := <-serverErr; err != nil {
		t.Fatalf("prepare participant server: %v", err)
	}
}

func TestRemoteGatewayParticipantScanRejectsForeignEndpointAndPeer(t *testing.T) {
	profiles, _ := runtimeControlTLSFixture(t, []serviceauthz.Entry{
		{Node: rafttransport.NodeID{21}, Capabilities: serviceauthz.AllCapabilities},
		{Node: rafttransport.NodeID{22}, Capabilities: serviceauthz.AllCapabilities},
	})
	record := frontendParticipantWireRecord(profiles[1])
	deadline := func() time.Time { return time.Now().Add(time.Second) }
	foreignAddress := func(gateway.ClusterCatalogDrainMember) (string, bool) { return "foreign-control", true }
	if _, err := scanRemoteGatewayParticipantOverControl(t.Context(), record, profiles[0],
		frontendParticipantWireOpener{}, foreignAddress, deadline, deadline); !errors.Is(err, gateway.ErrScalingRevision) {
		t.Fatalf("foreign endpoint error = %v, want scaling revision", err)
	}

	clientRaw, serverRaw := net.Pipe()
	wrongKey := [32]byte{99}
	client := &frontendParticipantWirePeer{Conn: clientRaw,
		peer: profiles[1].LocalIdentity(), key: wrongKey, class: rafttransport.TrafficGatewayControl}
	server := &frontendParticipantWirePeer{Conn: serverRaw,
		peer: profiles[0].LocalIdentity(), key: profiles[0].LocalServiceKeyDigest(), class: rafttransport.TrafficGatewayControl}
	if _, err := scanRemoteGatewayParticipantOverControl(t.Context(), record, profiles[0],
		frontendParticipantWireOpener{connection: client}, func(gateway.ClusterCatalogDrainMember) (string, bool) {
			return record.GatewayAddress, true
		}, deadline, deadline); !errors.Is(err, gateway.ErrScalingIdentity) {
		t.Fatalf("foreign peer error = %v, want scaling identity", err)
	}
	_ = client.Close()
	_ = server.Close()
}

func TestFrontendParticipantWireRejectsRecordRevisionChange(t *testing.T) {
	profiles, _ := runtimeControlTLSFixture(t, []serviceauthz.Entry{
		{Node: rafttransport.NodeID{31}, Capabilities: serviceauthz.AllCapabilities},
		{Node: rafttransport.NodeID{32}, Capabilities: serviceauthz.AllCapabilities},
	})
	record := frontendParticipantWireRecord(profiles[1])
	mutated := record
	mutated.Revision++
	clientRaw, serverRaw := net.Pipe()
	client := &frontendParticipantWirePeer{Conn: clientRaw,
		peer: profiles[1].LocalIdentity(), key: profiles[1].LocalServiceKeyDigest(), class: rafttransport.TrafficGatewayControl}
	server := &frontendParticipantWirePeer{Conn: serverRaw,
		peer: profiles[0].LocalIdentity(), key: profiles[0].LocalServiceKeyDigest(), class: rafttransport.TrafficGatewayControl}
	serverErr := make(chan error, 1)
	deadline := func() time.Time { return time.Now().Add(time.Second) }
	go func() {
		serverErr <- serveFrontendParticipantConnectionWith(t.Context(), server,
			func(rafttransport.PeerConnection) bool { return true },
			func(context.Context, rafttransport.NodeID, uint64) (gateway.NodeRecord, error) { return record, nil },
			func(context.Context, gateway.NodeRecord) (gateway.GatewayParticipantEvidence, error) {
				return frontendParticipantWireEvidence(record, false), nil
			}, deadline, deadline)
	}()
	if _, err := scanRemoteGatewayParticipantOverControl(t.Context(), mutated, profiles[0],
		frontendParticipantWireOpener{connection: client}, func(gateway.ClusterCatalogDrainMember) (string, bool) {
			return record.GatewayAddress, true
		}, deadline, deadline); !errors.Is(err, gateway.ErrControlPeerUnreachable) {
		t.Fatalf("revision mismatch error = %v, want unanswered control peer", err)
	}
	_ = client.Close()
	_ = server.Close()
	if serverErr := <-serverErr; !errors.Is(serverErr, gateway.ErrScalingIdentity) {
		t.Fatalf("server revision mismatch = %v, want scaling identity", serverErr)
	}
}

func TestRemoteGatewayParticipantScanCancellationClosesConnection(t *testing.T) {
	profiles, _ := runtimeControlTLSFixture(t, []serviceauthz.Entry{
		{Node: rafttransport.NodeID{41}, Capabilities: serviceauthz.AllCapabilities},
		{Node: rafttransport.NodeID{42}, Capabilities: serviceauthz.AllCapabilities},
	})
	record := frontendParticipantWireRecord(profiles[1])
	clientRaw, serverRaw := net.Pipe()
	client := &frontendParticipantWirePeer{Conn: clientRaw,
		peer: profiles[1].LocalIdentity(), key: profiles[1].LocalServiceKeyDigest(), class: rafttransport.TrafficGatewayControl}
	server := &frontendParticipantWirePeer{Conn: serverRaw,
		peer: profiles[0].LocalIdentity(), key: profiles[0].LocalServiceKeyDigest(), class: rafttransport.TrafficGatewayControl}
	opened := make(chan struct{})
	opener := frontendParticipantCancelOpener{connection: client, opened: opened}
	addressOf := func(gateway.ClusterCatalogDrainMember) (string, bool) { return record.GatewayAddress, true }
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	deadline := func() time.Time { return time.Now().Add(time.Second) }
	go func() {
		_, err := scanRemoteGatewayParticipantOverControl(ctx, record, profiles[0], opener, addressOf, deadline, deadline)
		result <- err
	}()
	select {
	case <-opened:
	case <-time.After(time.Second):
		t.Fatal("participant opener was not called")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled participant scan = %v, want context cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled participant scan retained the connection")
	}
	_ = server.Close()
}

func TestFrontendDrainPreparedAckWireBindsExactPreparedGrant(t *testing.T) {
	profiles, _ := runtimeControlTLSFixture(t, []serviceauthz.Entry{
		{Node: rafttransport.NodeID{51}, Capabilities: serviceauthz.AllCapabilities},
	})
	record := frontendParticipantWireRecord(profiles[0])
	record.Lifecycle = gateway.NodeActive
	base, err := newFrontendParticipantScanRequest(record)
	if err != nil {
		t.Fatal(err)
	}
	request := frontendDrainPreparedAckRequest{frontendParticipantScanRequest: base,
		DrainID: [32]byte{0x91}, GrantDigest: [32]byte{0x92}}
	opened, err := openFrontendDrainPreparedAckRequest(request.marshal())
	if err != nil || opened != request {
		t.Fatalf("prepared ACK request = %+v, %v", opened, err)
	}
	response := frontendDrainPreparedAckResponse{Nonce: request.Nonce, DrainID: request.DrainID,
		GrantDigest: request.GrantDigest, Revision: 7}
	if openedResponse, err := openFrontendDrainPreparedAckResponse(response.marshal(), request); err != nil || openedResponse != response {
		t.Fatalf("prepared ACK response = %+v, %v", openedResponse, err)
	}
	wrong := response
	wrong.GrantDigest[0]++
	if _, err := openFrontendDrainPreparedAckResponse(wrong.marshal(), request); !errors.Is(err, errFrontendParticipantWire) {
		t.Fatalf("wrong prepared grant acknowledgement = %v", err)
	}
}

// frontendParticipantDeadlinePeer cancels the scan at one deadline call and
// then fails that call the way a connection closed by the cancellation does.
type frontendParticipantDeadlinePeer struct {
	*frontendParticipantWirePeer
	cancel      context.CancelFunc
	onWriteCall bool
}

func (peer *frontendParticipantDeadlinePeer) SetWriteDeadline(deadline time.Time) error {
	if !peer.onWriteCall {
		return peer.frontendParticipantWirePeer.SetWriteDeadline(deadline)
	}
	peer.cancel()
	return io.ErrClosedPipe
}

func (peer *frontendParticipantDeadlinePeer) SetReadDeadline(deadline time.Time) error {
	if peer.onWriteCall {
		return peer.frontendParticipantWirePeer.SetReadDeadline(deadline)
	}
	peer.cancel()
	return io.ErrClosedPipe
}

// A scan cancelled while it arms a deadline reports the cancellation. The
// cancellation closes the connection, so the deadline call itself fails with
// a closed-connection error; that error must not hide the cause.
func TestRemoteGatewayParticipantScanCancelledAtDeadlineReportsCancellation(t *testing.T) {
	for _, onWriteCall := range []bool{true, false} {
		profiles, _ := runtimeControlTLSFixture(t, []serviceauthz.Entry{
			{Node: rafttransport.NodeID{41}, Capabilities: serviceauthz.AllCapabilities},
			{Node: rafttransport.NodeID{42}, Capabilities: serviceauthz.AllCapabilities},
		})
		record := frontendParticipantWireRecord(profiles[1])
		clientRaw, serverRaw := net.Pipe()
		ctx, cancel := context.WithCancel(t.Context())
		client := &frontendParticipantDeadlinePeer{
			frontendParticipantWirePeer: &frontendParticipantWirePeer{Conn: clientRaw,
				peer: profiles[1].LocalIdentity(), key: profiles[1].LocalServiceKeyDigest(), class: rafttransport.TrafficGatewayControl},
			cancel: cancel, onWriteCall: onWriteCall,
		}
		// Drain what the scan writes so the read-deadline case reaches its call.
		go func() { _, _ = io.Copy(io.Discard, serverRaw) }()
		opener := frontendParticipantCancelOpener{connection: client, opened: make(chan struct{})}
		addressOf := func(gateway.ClusterCatalogDrainMember) (string, bool) { return record.GatewayAddress, true }
		deadline := func() time.Time { return time.Now().Add(time.Minute) }
		_, err := scanRemoteGatewayParticipantOverControl(ctx, record, profiles[0], opener, addressOf, deadline, deadline)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("write deadline case=%t: cancelled scan = %v, want context cancellation", onWriteCall, err)
		}
		cancel()
		_ = serverRaw.Close()
	}
}
