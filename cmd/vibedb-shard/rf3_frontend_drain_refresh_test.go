//go:build darwin || linux

package main

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/frontenddrain"
	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/servicetls"
)

type blockingRF3ServiceCutReader struct {
	entered chan struct{}
}

func (reader *blockingRF3ServiceCutReader) ReadLatestServiceCut(
	ctx context.Context, _ frontenddrain.ServiceCutReadLatestRequest,
) (frontenddrain.ServiceCut, error) {
	select {
	case reader.entered <- struct{}{}:
	case <-ctx.Done():
		return frontenddrain.ServiceCut{}, context.Cause(ctx)
	}
	<-ctx.Done()
	return frontenddrain.ServiceCut{}, context.Cause(ctx)
}

func TestRF3FrontendDrainServiceCutRefreshCancellationKeepsReadinessClosed(t *testing.T) {
	owner := &rf3FaultWaveTestOwner{}
	fixture, server, _, _ := newRF3FaultWaveTestServer(t, 1, 1, owner)
	reader := &blockingRF3ServiceCutReader{entered: make(chan struct{}, 1)}
	ready := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runRF3FrontendDrainServiceCutRefresh(ctx, reader, fixture.profiles[0], 1, server, time.Hour, ready)
	}()
	select {
	case <-reader.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("refresh did not issue its canonical source read")
	}
	cancel()
	select {
	case err := <-done:
		if err == nil || err != context.Canceled {
			t.Fatalf("refresh cancellation error=%v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("refresh did not stop after cancellation")
	}
	select {
	case <-ready:
		t.Fatal("readiness opened before a canonical service cut was installed")
	default:
	}
}

func TestRF3PreferLocalServiceCutReaderFallsBackToRemote(t *testing.T) {
	query := frontenddrain.ServiceCutReadLatestRequest{
		Operation: frontenddrain.ReadLatest, Nonce: [16]byte{1},
		ReceiverNode: rafttransport.NodeID{1}, ReceiverIncarnation: 1,
		ReceiverServiceKeyDigest: [32]byte{2},
	}
	if !query.Valid() {
		t.Fatal("read-latest query must be valid")
	}
	want := frontenddrain.ServiceCut{DirectoryRevision: 7}
	local := &countingRF3ServiceCutReader{err: errRF3FrontendDrainCutRefreshUnavailable}
	remote := &countingRF3ServiceCutReader{cut: want}
	got, err := (rf3PreferLocalServiceCutReader{local: local, remote: remote}).ReadLatestServiceCut(context.Background(), query)
	if err != nil || got.DirectoryRevision != want.DirectoryRevision || local.calls != 1 || remote.calls != 1 {
		t.Fatalf("fallback cut=%+v err=%v local=%d remote=%d", got, err, local.calls, remote.calls)
	}
	localSuccess := &countingRF3ServiceCutReader{cut: frontenddrain.ServiceCut{DirectoryRevision: 9}}
	remoteUnused := &countingRF3ServiceCutReader{cut: want}
	got, err = (rf3PreferLocalServiceCutReader{local: localSuccess, remote: remoteUnused}).ReadLatestServiceCut(context.Background(), query)
	if err != nil || got.DirectoryRevision != 9 || localSuccess.calls != 1 || remoteUnused.calls != 0 {
		t.Fatalf("local cut=%+v err=%v local=%d remote=%d", got, err, localSuccess.calls, remoteUnused.calls)
	}
}

func TestWaitRF3FrontendDrainServiceCutReadyHonorsCallerContext(t *testing.T) {
	ready := make(chan struct{})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := waitRF3FrontendDrainServiceCutReady(ctx, ready)
	elapsed := time.Since(start)
	if err == nil || elapsed > time.Second {
		t.Fatalf("wait error=%v elapsed=%s, want caller context to expire quickly", err, elapsed)
	}
	close(ready)
	if err := waitRF3FrontendDrainServiceCutReady(context.Background(), ready); err != nil {
		t.Fatalf("ready channel wait: %v", err)
	}
}

type countingRF3ServiceCutReader struct {
	cut   frontenddrain.ServiceCut
	err   error
	calls int
}

func (reader *countingRF3ServiceCutReader) ReadLatestServiceCut(
	context.Context, frontenddrain.ServiceCutReadLatestRequest,
) (frontenddrain.ServiceCut, error) {
	reader.calls++
	return reader.cut, reader.err
}

func TestRF3FrontendDrainServiceCutRefreshStopsWhenDecommissioned(t *testing.T) {
	owner := &rf3FaultWaveTestOwner{}
	fixture, server, _, _ := newRF3FaultWaveTestServer(t, 1, 1, owner)
	profile := fixture.profiles[0]
	local := profile.LocalIdentity()
	serviceCut := serviceauthz.ServiceDirectoryCut{
		Revision: 3, CatalogGeneration: 1, TrustDomain: local.TrustDomain, PolicyGeneration: 1,
		Bindings: []serviceauthz.ServiceBinding{{
			Principal: local.Node, PhysicalNode: local.Node, PhysicalIncarnation: 1,
			KeyDigest: profile.LocalServiceKeyDigest(), Roles: serviceauthz.ServiceRoleStorage,
			Lifecycle: serviceauthz.ServiceDecommissioned,
		}},
	}
	cut := frontenddrain.ServiceCut{
		DirectoryRevision: 3, DirectoryDigest: replication.Digest{1},
		CatalogGeneration: 1, CatalogHeadDigest: replication.Digest{2},
		ServiceDirectoryRevision: serviceCut.Revision, ServiceDirectory: serviceCut,
	}
	if !cut.Valid() {
		t.Fatal("decommissioned service cut fixture is invalid")
	}
	reader := &countingRF3ServiceCutReader{cut: cut}
	ready := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- runRF3FrontendDrainServiceCutRefresh(t.Context(), reader, profile, 1, server, 10*time.Millisecond, ready)
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("refresh after observing decommissioned cut returned err=%v want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("refresh did not stop after observing local ServiceDecommissioned state")
	}
	select {
	case <-ready:
	default:
		t.Fatal("ready channel was not closed before exiting")
	}
	if reader.calls != 1 {
		t.Fatalf("reader calls=%d want=1 (must stop polling after observing ServiceDecommissioned)", reader.calls)
	}
}

func TestRF3StartupStalledSourceLeavesTimeForNextPin(t *testing.T) {
	fixture, _, _, _ := newRF3FaultWaveTestServer(t, 1, 1, &rf3FaultWaveTestOwner{})
	seeds := map[rafttransport.NodeID]nodecontrol.BootstrapGatewaySeed{
		fixture.nodes[1]: {NodeID: fixture.nodes[1], ControlAddress: "stalled"},
		fixture.nodes[2]: {NodeID: fixture.nodes[2], ControlAddress: "next"},
	}
	var calls []string
	sentinel := errors.New("second source reached")
	transport, e := servicetls.NewClient(servicetls.ClientOptions{
		TLS: fixture.profiles[0].WithLocalServiceConnections(), Class: rafttransport.TrafficShardControl,
		Endpoints:      []servicetls.Endpoint{{Address: "stalled", Node: fixture.nodes[1]}, {Address: "next", Node: fixture.nodes[2]}},
		MaxConnections: 1, MaxHandshakes: 1, HandshakeDeadline: servicetls.FixedDeadline(time.Second),
		Dial: func(ctx context.Context, address string) (net.Conn, error) {
			calls = append(calls, address)
			if address == "stalled" && len(calls) == 1 {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, sentinel
		},
	})
	if e != nil {
		t.Fatal(e)
	}
	defer transport.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	reader := new(rf3FrontendDrainPreparedAckCutReader)
	_, err := reader.readLatestFrontendDrainCutFrom(ctx, frontenddrain.PreparedAckCutReadRequest{}, transport, seeds, rafttransport.TrafficShardControl, true, true)
	if !errors.Is(err, sentinel) || ctx.Err() != nil || len(calls) != 2 || calls[0] != "stalled" || calls[1] != "next" {
		t.Fatal(calls, err)
	}
	cancel()
	_, err = reader.readLatestFrontendDrainCutFrom(ctx, frontenddrain.PreparedAckCutReadRequest{}, transport, seeds, rafttransport.TrafficShardControl, true, true)
	if !errors.Is(err, context.Canceled) || len(calls) != 2 {
		t.Fatal(calls, err)
	}
	reader.physicalHint.node = fixture.nodes[2]
	_, err = reader.readLatestFrontendDrainCutFrom(t.Context(), frontenddrain.PreparedAckCutReadRequest{}, transport, seeds, rafttransport.TrafficShardControl, true, false)
	if !errors.Is(err, sentinel) || len(calls) != 4 || calls[2] != "next" || calls[3] != "stalled" {
		t.Fatal("hint bypassed pins or reordered fallback", calls, err)
	}
	if rf3StartupSourceTimeout(7*time.Second) != 200*time.Millisecond {
		t.Fatal("backoff before restart quarantine expired")
	}
	if rf3StartupSourceTimeout(14*time.Second) != rf3NetworkTimeout {
		t.Fatal("slow networks never receive the full attempt budget")
	}
}
