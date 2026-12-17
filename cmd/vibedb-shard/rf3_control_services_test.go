package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/asn1"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/frontenddrain"
	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicaaction"
	"github.com/thesyncim/vibedb/internal/replicacontrol"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	"github.com/thesyncim/vibedb/internal/servicemetrics"
	"github.com/thesyncim/vibedb/internal/servicetls"
	"github.com/thesyncim/vibedb/internal/shardcontrol"
	"github.com/thesyncim/vibedb/internal/snapshottransfer"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
	publicshardcontrol "github.com/thesyncim/vibedb/shardcontrol"
	"github.com/thesyncim/vibedb/shardservice"
)

type rf3ControlBufferConnection struct {
	net.Conn
	input    *bytes.Reader
	output   bytes.Buffer
	identity rafttransport.PeerIdentity
}

func (c *rf3ControlBufferConnection) Read(p []byte) (int, error)               { return c.input.Read(p) }
func (c *rf3ControlBufferConnection) Write(p []byte) (int, error)              { return c.output.Write(p) }
func (*rf3ControlBufferConnection) Close() error                               { return nil }
func (*rf3ControlBufferConnection) SetReadDeadline(time.Time) error            { return nil }
func (*rf3ControlBufferConnection) SetWriteDeadline(time.Time) error           { return nil }
func (c *rf3ControlBufferConnection) PeerIdentity() rafttransport.PeerIdentity { return c.identity }
func (*rf3ControlBufferConnection) PeerKeyDigest() [32]byte                    { return [32]byte{} }
func (*rf3ControlBufferConnection) TrafficClass() rafttransport.TrafficClass {
	return rafttransport.TrafficShardControl
}

type rf3ControlRouteProbe struct {
	calls int
	seen  [8]byte
}

func (handler *rf3ControlRouteProbe) Serve(_ context.Context, conn rafttransport.PeerConnection) error {
	handler.calls++
	_, err := io.ReadFull(conn, handler.seen[:])
	return err
}

// The literal protocol list is the supported physical-node grammar, including
// services needed only after an initially empty node becomes a donor. Every
// route must reach its handler with the original discriminator still present.
func TestRF3ControlServicesShareCompleteNodeGrammar(t *testing.T) {
	var probes [24]rf3ControlRouteProbe
	services := rf3ControlServices{
		membership: &probes[0], observation: &probes[1], metrics: &probes[2], capacity: &probes[3],
		preparation: &probes[4], enrollment: &probes[5], backup: &probes[6], source: &probes[7],
		action: &probes[8], split: &probes[9], schema: &probes[10], schemaBuild: &probes[11],
		planObservation: &probes[12], admission: &probes[13], tail: &probes[14], terminal: &probes[15],
		childPrepare: &probes[16], restoreServing: &probes[17], nodeInfo: &probes[18], nodeControl: &probes[19], bootstrap: &probes[20], preparedAck: &probes[21], canonicalSource: &probes[22],
		sourceOwner: &probes[23],
	}
	mux, err := services.mux()
	if err != nil {
		t.Fatal(err)
	}
	protocols := []struct {
		name          string
		discriminator [8]byte
		handler       int
	}{
		{"membership", shardservice.MembershipGrantRequestDiscriminator(), 0},
		{"replica-observation-and-health", replicacontrol.RequestDiscriminator(), 1},
		{"metrics", servicemetrics.RequestDiscriminator(), 2},
		{"capacity", replicacontrol.CapacityRequestDiscriminator(), 3},
		{"donor-preparation", nodecontrol.PreparationSourceRequestDiscriminator(), 4},
		{"peer-enrollment", rafttransport.EnrollmentRequestDiscriminator(), 5},
		{"backup", clusterbackup.LiveRequestDiscriminator(), 6},
		{"backup-consistent", clusterbackup.ConsistentLiveRequestDiscriminator(), 6},
		{"backup-clock-probe", clusterbackup.ClockProbeRequestDiscriminator(), 6},
		{"snapshot-source", snapshottransfer.SourceControlRequestDiscriminator(), 7},
		{"ownership-and-source-retirement", replicaaction.RequestDiscriminator(), 8},
		{"split-action", publicshardcontrol.RequestDiscriminator(), 9},
		{"schema-install", schemainstall.RequestDiscriminator(), 10},
		{"schema-build", schemainstall.BuildRequestDiscriminator(), 11},
		{"schema-resume", schemainstall.BuildResumeRequestDiscriminator(), 11},
		{"schema-shadow", schemainstall.BuildShadowRequestDiscriminator(), 11},
		{"discard-shadow", schemainstall.DiscardShadowRequestDiscriminator(), 11},
		{"split-observation", splitcontroller.PlanObservationRequestDiscriminator(), 12},
		{"split-admission", splitcontroller.PlanAdmissionRequestDiscriminator(), 13},
		{"split-tail", splitcontroller.TailStreamRequestDiscriminator(), 14},
		{"split-retirement", splitcontroller.TerminalRetirementRequestDiscriminator(), 15},
		{"split-child-prepare", splitcontroller.ChildPrepareRequestDiscriminator(), 16},
		{"restore-serving", shardservice.RestoreServingRequestDiscriminator(), 17},
		{"joining-node-info", nodecontrol.NodeInfoRequestDiscriminator(), 18},
		{"node-enrollment", nodecontrol.RequestDiscriminator(), 19},
		{"snapshot-bootstrap", snapshottransfer.BootstrapRequestDiscriminator(), 20},
		{"frontend-drain-prepared-ack", frontenddrain.PreparedAckDiscriminator, 21},
		{"frontend-drain-canonical-source", frontenddrain.PreparedAckCutReadDiscriminator, 22},
		{"split-source-owner-restore", splitcontroller.SourceOwnerRestoreRequestDiscriminator(), 23},
	}
	if len(protocols) > shardcontrol.MaxRoutes {
		t.Fatal("physical grammar exceeds mux bound")
	}
	for _, test := range protocols {
		t.Run(test.name, func(t *testing.T) {
			handler := &probes[test.handler]
			before := handler.calls
			conn := &rf3ControlBufferConnection{input: bytes.NewReader(test.discriminator[:])}
			if err := mux.Serve(context.Background(), conn); err != nil {
				t.Fatal(err)
			}
			if handler.calls != before+1 || handler.seen != test.discriminator {
				t.Fatalf("wrong handler or lost discriminator: %+v", handler)
			}
		})
	}
	unknown := &rf3ControlBufferConnection{input: bytes.NewReader([]byte("unknown!"))}
	if err := mux.Serve(context.Background(), unknown); !errors.Is(err, shardcontrol.ErrMux) {
		t.Fatalf("unknown service=%v", err)
	}
}

type testRF3StreamMetricsProvider struct {
	calls atomic.Uint64
}

func (p *testRF3StreamMetricsProvider) ProgressMetrics() raftservice.ProgressMetricsSnapshot {
	return raftservice.ProgressMetricsSnapshot{ProposalCommands: p.calls.Add(1)}
}

type testRF3StreamHealthObserver struct {
	group raftmember.GroupKey
	calls atomic.Uint64
}

func (o *testRF3StreamHealthObserver) ObserveReplica(context.Context, raftmember.GroupKey, uint64) (raftservice.ReplicaObservation, error) {
	return raftservice.ReplicaObservation{}, replicacontrol.ErrControl
}

func (o *testRF3StreamHealthObserver) ObserveReplicaHealth(context.Context, raftmember.GroupKey, uint64) (raftservice.ReplicaHealthObservation, error) {
	n := o.calls.Add(1)
	return raftservice.ReplicaHealthObservation{
		Identity: raftmember.RuntimeIdentity{Group: o.group, MemberID: 1},
		Status: raftmember.RuntimeStatus{
			MemberID: 1, LeaderID: 1, Term: 2, Commit: 10 + n, Applied: 10 + n,
		},
		Publication: raftmodel.Publication{ReplicaSetVersion: 3},
	}, nil
}

func TestServeRF3ControlStreamReusesSingleMTLSConnectionAcrossMixedRPCs(t *testing.T) {
	domain := rafttransport.TrustDomain{ClusterID: [16]byte{5}, ClusterIncarnation: [16]byte{6}}
	clientNode := rafttransport.NodeID{1}
	serverNode := rafttransport.NodeID{2}
	oid := asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1, 1}
	credentials, roots, err := rf3testfixture.WriteCredentials(
		t.TempDir(), oid, domain, []rafttransport.NodeID{clientNode, serverNode},
	)
	if err != nil {
		t.Fatal(err)
	}
	clientProfile, err := servicetls.LoadProfile(credentials[0].Certificate, credentials[0].Key, roots, oid.String(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	serverProfile, err := servicetls.LoadProfile(credentials[1].Certificate, credentials[1].Key, roots, oid.String(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	authorizer, err := servicetls.NewNodeAuthorizer([]rafttransport.NodeID{clientNode})
	if err != nil {
		t.Fatal(err)
	}
	tlsServer, err := servicetls.NewServer(serverProfile, rafttransport.TrafficShardControl, authorizer)
	if err != nil {
		t.Fatal(err)
	}

	group := raftmember.GroupKey{
		ClusterID:             domain.ClusterID,
		ClusterIncarnation:    domain.ClusterIncarnation,
		TopologyRecoveryEpoch: 1,
		ShardIncarnation:      [16]byte{3},
		GroupID:               [16]byte{9},
	}
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	metricsProvider := &testRF3StreamMetricsProvider{}
	metricsSvc, err := servicemetrics.NewService(servicemetrics.ServiceOptions{
		Provider:      metricsProvider,
		Authorize:     func(rafttransport.PeerIdentity) bool { return true },
		ReadDeadline:  deadline,
		WriteDeadline: deadline,
	})
	if err != nil {
		t.Fatal(err)
	}
	healthObserver := &testRF3StreamHealthObserver{group: group}
	obsSvc, err := replicacontrol.NewService(replicacontrol.ServiceOptions{
		Observer:      healthObserver,
		Authorize:     func(rafttransport.PeerIdentity, replicacontrol.Request) bool { return true },
		ReadDeadline:  deadline,
		WriteDeadline: deadline,
		MaxConcurrent: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	var membershipProbe rf3ControlRouteProbe
	mux, err := (rf3ControlServices{
		membership:  &membershipProbe,
		observation: obsSvc,
		metrics:     metricsSvc,
	}).mux()
	if err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	var serverHandshakes atomic.Uint64
	streamErrCh := make(chan error, 4)
	done := make(chan error, 1)
	go func() {
		done <- tlsServer.Serve(ctx, listener, servicetls.Limits{
			MaxConnections: 16, MaxHandshakes: 8, HandshakeDeadline: deadline,
		}, func(connCtx context.Context, conn rafttransport.PeerConnection) {
			serverHandshakes.Add(1)
			streamErrCh <- serveRF3ControlStream(connCtx, mux, conn, 5*time.Second)
		})
	}()
	defer func() {
		cancel()
		_ = listener.Close()
		<-done
	}()

	raw, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	peerConn, err := clientProfile.Client(t.Context(), raw, serverNode, rafttransport.TrafficShardControl, deadline)
	if err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}

	// Interleave HealthOnly observations and servicemetrics requests on ONE mTLS stream.
	noCloseConn := &rf3KeepAliveControlConn{PeerConnection: peerConn}
	metricsClient := servicemetrics.Client{
		Open: func(context.Context) (rafttransport.PeerConnection, error) { return noCloseConn, nil },
	}
	for i := 1; i <= 10; i++ {
		req := replicacontrol.Request{
			Operation:                 [32]byte{byte(i)},
			Step:                      [32]byte{byte(i)},
			Group:                     group,
			TargetMember:              1,
			ExpectedReplicaSetVersion: 3,
			HealthOnly:                true,
		}
		if err := peerConn.SetWriteDeadline(deadline()); err != nil {
			t.Fatal(err)
		}
		if err := replicacontrol.WriteRequest(peerConn, req); err != nil {
			t.Fatalf("health write %d: %v", i, err)
		}
		if err := peerConn.SetReadDeadline(deadline()); err != nil {
			t.Fatal(err)
		}
		healthObs, err := replicacontrol.ReadHealthObservation(peerConn)
		if err != nil {
			t.Fatalf("health read %d: %v", i, err)
		}
		if healthObs.Applied != 10+uint64(i) {
			t.Fatalf("health %d applied=%d want=%d", i, healthObs.Applied, 10+uint64(i))
		}

		snap, err := metricsClient.ReadNode(t.Context())
		if err != nil {
			t.Fatalf("metrics read %d: %v", i, err)
		}
		if snap.Metrics.ProposalCommands != uint64(i) {
			t.Fatalf("metrics %d proposals=%d want=%d", i, snap.Metrics.ProposalCommands, i)
		}
	}

	// Clean client close must terminate serveRF3ControlStream with nil error.
	_ = peerConn.Close()
	if streamErr := <-streamErrCh; streamErr != nil {
		t.Fatalf("serveRF3ControlStream returned error on clean EOF: %v", streamErr)
	}
	if got := serverHandshakes.Load(); got != 1 {
		t.Fatalf("server mTLS handshakes=%d want=1", got)
	}
}

func TestServeRF3ControlStreamIdleTimeoutCleanExit(t *testing.T) {
	domain := rafttransport.TrustDomain{ClusterID: [16]byte{7}, ClusterIncarnation: [16]byte{8}}
	clientNode := rafttransport.NodeID{1}
	serverNode := rafttransport.NodeID{2}
	oid := asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1, 1}
	credentials, roots, err := rf3testfixture.WriteCredentials(
		t.TempDir(), oid, domain, []rafttransport.NodeID{clientNode, serverNode},
	)
	if err != nil {
		t.Fatal(err)
	}
	clientProfile, err := servicetls.LoadProfile(credentials[0].Certificate, credentials[0].Key, roots, oid.String(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	serverProfile, err := servicetls.LoadProfile(credentials[1].Certificate, credentials[1].Key, roots, oid.String(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	metricsSvc, err := servicemetrics.NewService(servicemetrics.ServiceOptions{
		Provider:      &testRF3StreamMetricsProvider{},
		Authorize:     func(rafttransport.PeerIdentity) bool { return true },
		ReadDeadline:  deadline,
		WriteDeadline: deadline,
	})
	if err != nil {
		t.Fatal(err)
	}
	mux, err := shardcontrol.New(shardcontrol.Route{
		Discriminator: servicemetrics.RequestDiscriminator(),
		Handler:       metricsSvc,
	})
	if err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	serverErrCh := make(chan error, 1)
	go func() {
		serverRaw, acceptErr := listener.Accept()
		if acceptErr != nil {
			serverErrCh <- acceptErr
			return
		}
		serverConn, serveErr := serverProfile.Server(t.Context(), serverRaw, rafttransport.TrafficShardControl, deadline)
		if serveErr != nil {
			_ = serverRaw.Close()
			serverErrCh <- serveErr
			return
		}
		serverErrCh <- serveRF3ControlStream(t.Context(), mux, serverConn, 50*time.Millisecond)
	}()

	clientRaw, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	clientConn, err := clientProfile.Client(t.Context(), clientRaw, serverNode, rafttransport.TrafficShardControl, deadline)
	if err != nil {
		_ = clientRaw.Close()
		t.Fatal(err)
	}
	defer clientConn.Close()

	// Complete 1 request, then stay idle past 50ms idle timeout.
	client := servicemetrics.Client{
		Open: func(context.Context) (rafttransport.PeerConnection, error) {
			return &rf3KeepAliveControlConn{PeerConnection: clientConn}, nil
		},
	}
	if _, err := client.ReadNode(t.Context()); err != nil {
		t.Fatalf("first poll failed: %v", err)
	}
	select {
	case serveErr := <-serverErrCh:
		if serveErr != nil {
			t.Fatalf("idle timeout returned error=%v want nil", serveErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("serveRF3ControlStream did not exit on idle timeout")
	}
}

type testRF3LiveBackupHandler struct {
	payload []byte
	cut     clusterbackup.GroupCut
}

func (h testRF3LiveBackupHandler) Serve(_ context.Context, conn rafttransport.PeerConnection) error {
	defer conn.Close()
	var raw [clusterbackup.LiveRequestBytes]byte
	if _, err := io.ReadFull(conn, raw[:]); err != nil {
		return err
	}
	req, err := clusterbackup.OpenLiveRequest(raw[:])
	if err != nil {
		return err
	}
	resp := clusterbackup.AppendLiveResponse(req.Operation, h.cut)
	if _, err := conn.Write(resp[:]); err != nil {
		return err
	}
	_, err = conn.Write(h.payload)
	return err
}

func TestServeRF3ControlStreamClosesAfterLiveBackupExport(t *testing.T) {
	domain := rafttransport.TrustDomain{ClusterID: [16]byte{11}, ClusterIncarnation: [16]byte{12}}
	clientNode := rafttransport.NodeID{1}
	serverNode := rafttransport.NodeID{2}
	oid := asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1, 1}
	credentials, roots, err := rf3testfixture.WriteCredentials(
		t.TempDir(), oid, domain, []rafttransport.NodeID{clientNode, serverNode},
	)
	if err != nil {
		t.Fatal(err)
	}
	clientProfile, err := servicetls.LoadProfile(credentials[0].Certificate, credentials[0].Key, roots, oid.String(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	serverProfile, err := servicetls.LoadProfile(credentials[1].Certificate, credentials[1].Key, roots, oid.String(), time.Now)
	if err != nil {
		t.Fatal(err)
	}

	group := raftmember.GroupKey{
		ClusterID:             domain.ClusterID,
		ClusterIncarnation:    domain.ClusterIncarnation,
		TopologyRecoveryEpoch: 1,
		ShardIncarnation:      [16]byte{4},
		GroupID:               [16]byte{5},
	}
	payload := []byte("backup-artifact-payload")
	var artifactHash [32]byte
	artifactHash = sha256Sum(payload)
	cut := clusterbackup.GroupCut{
		Group:                  group,
		SourceMember:           1,
		OwnershipEpoch:         1,
		OwnedRange:             distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
		SchemaGeneration:       1,
		ReplicaSetVersion:      2,
		SnapshotIndex:          10,
		SnapshotTerm:           3,
		Lineage:                [32]byte{1},
		RelationManifestDigest: [32]byte{2},
		ArtifactHash:           artifactHash,
		ArtifactBytes:          uint64(len(payload)),
		ArtifactManifestDigest: [32]byte{3},
	}

	var probe rf3ControlRouteProbe
	mux, err := (rf3ControlServices{
		membership:  &probe,
		observation: &probe,
		metrics:     &probe,
		backup:      testRF3LiveBackupHandler{payload: payload, cut: cut},
	}).mux()
	if err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	handshakeDeadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	serverErrCh := make(chan error, 1)
	go func() {
		raw, acceptErr := listener.Accept()
		if acceptErr != nil {
			serverErrCh <- acceptErr
			return
		}
		serverConn, serveErr := serverProfile.Server(t.Context(), raw, rafttransport.TrafficShardControl, handshakeDeadline)
		if serveErr != nil {
			_ = raw.Close()
			serverErrCh <- serveErr
			return
		}
		// Long idle timeout (30s) vs short client read deadline (1s): if the server
		// fails to close the stream after backup export, LiveClient.Export times out.
		serverErrCh <- serveRF3ControlStream(t.Context(), mux, serverConn, 30*time.Second)
	}()

	shortDeadline := func() time.Time { return time.Now().Add(1 * time.Second) }
	liveClient := clusterbackup.LiveClient{
		Open: func(ctx context.Context) (rafttransport.PeerConnection, error) {
			raw, dialErr := (&net.Dialer{}).DialContext(ctx, "tcp", listener.Addr().String())
			if dialErr != nil {
				return nil, dialErr
			}
			conn, tlsErr := clientProfile.Client(ctx, raw, serverNode, rafttransport.TrafficShardControl, handshakeDeadline)
			if tlsErr != nil {
				_ = raw.Close()
				return nil, tlsErr
			}
			return conn, nil
		},
		ReadDeadline:  shortDeadline,
		WriteDeadline: shortDeadline,
	}

	var dst bytes.Buffer
	gotCut, err := liveClient.Export(t.Context(), clusterbackup.LiveRequest{
		Operation:    [32]byte{9},
		Group:        group,
		SourceMember: 1,
	}, &dst)
	if err != nil {
		t.Fatalf("LiveClient.Export failed over serveRF3ControlStream: %v", err)
	}
	if !bytes.Equal(dst.Bytes(), payload) {
		t.Fatalf("exported payload=%q want=%q", dst.Bytes(), payload)
	}
	if gotCut != cut {
		t.Fatalf("exported cut=%+v want=%+v", gotCut, cut)
	}
	select {
	case serveErr := <-serverErrCh:
		if serveErr != nil {
			t.Fatalf("serveRF3ControlStream returned error=%v want nil", serveErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("serveRF3ControlStream did not exit after backup export")
	}
}

func TestServeRF3ControlStreamInitialEOFAndCorruptDiscriminator(t *testing.T) {
	domain := rafttransport.TrustDomain{ClusterID: [16]byte{15}, ClusterIncarnation: [16]byte{16}}
	clientNode := rafttransport.NodeID{1}
	serverNode := rafttransport.NodeID{2}
	oid := asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1, 1}
	credentials, roots, err := rf3testfixture.WriteCredentials(
		t.TempDir(), oid, domain, []rafttransport.NodeID{clientNode, serverNode},
	)
	if err != nil {
		t.Fatal(err)
	}
	clientProfile, err := servicetls.LoadProfile(credentials[0].Certificate, credentials[0].Key, roots, oid.String(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	serverProfile, err := servicetls.LoadProfile(credentials[1].Certificate, credentials[1].Key, roots, oid.String(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	metricsSvc, err := servicemetrics.NewService(servicemetrics.ServiceOptions{
		Provider:      &testRF3StreamMetricsProvider{},
		Authorize:     func(rafttransport.PeerIdentity) bool { return true },
		ReadDeadline:  deadline,
		WriteDeadline: deadline,
	})
	if err != nil {
		t.Fatal(err)
	}
	mux, err := shardcontrol.New(shardcontrol.Route{
		Discriminator: servicemetrics.RequestDiscriminator(),
		Handler:       metricsSvc,
	})
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name    string
		payload []byte
		wantErr error
	}{
		{name: "clean EOF before first byte", payload: nil, wantErr: nil},
		{name: "partial discriminator then EOF", payload: []byte{'V', 'B', 'M'}, wantErr: shardcontrol.ErrMux},
		{name: "corrupt 8-byte discriminator", payload: []byte{'B', 'A', 'D', 'D', 'I', 'S', 'C', '0'}, wantErr: shardcontrol.ErrMux},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()

			serverErrCh := make(chan error, 1)
			go func() {
				raw, acceptErr := listener.Accept()
				if acceptErr != nil {
					serverErrCh <- acceptErr
					return
				}
				serverConn, serveErr := serverProfile.Server(t.Context(), raw, rafttransport.TrafficShardControl, deadline)
				if serveErr != nil {
					_ = raw.Close()
					serverErrCh <- serveErr
					return
				}
				serverErrCh <- serveRF3ControlStream(t.Context(), mux, serverConn, 5*time.Second)
			}()

			clientRaw, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			clientConn, err := clientProfile.Client(t.Context(), clientRaw, serverNode, rafttransport.TrafficShardControl, deadline)
			if err != nil {
				_ = clientRaw.Close()
				t.Fatal(err)
			}
			if len(tc.payload) > 0 {
				if _, err := clientConn.Write(tc.payload); err != nil {
					_ = clientConn.Close()
					t.Fatalf("write payload: %v", err)
				}
			}
			_ = clientConn.Close()

			select {
			case gotErr := <-serverErrCh:
				if tc.wantErr == nil {
					if gotErr != nil {
						t.Fatalf("serveRF3ControlStream err=%v want nil", gotErr)
					}
				} else if !errors.Is(gotErr, tc.wantErr) {
					t.Fatalf("serveRF3ControlStream err=%v want %v", gotErr, tc.wantErr)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("serveRF3ControlStream did not return")
			}
		})
	}
}

func sha256Sum(data []byte) [32]byte {
	return sha256.Sum256(data)
}
