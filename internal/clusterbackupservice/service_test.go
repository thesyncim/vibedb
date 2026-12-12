package clusterbackupservice

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

type stubOwner struct{}

func (stubOwner) Probe(context.Context, raftmember.GroupKey) (raftservice.ServingState, error) {
	return raftservice.ServingState{}, errors.New("not implemented")
}

func (stubOwner) ReadLinearizableSnapshot(context.Context, raftservice.LinearizableSnapshotRequest) (*raftservice.LinearizableSnapshotCut, error) {
	return nil, errors.New("not implemented")
}

type stubPeerConn struct {
	net.Conn
}

func (stubPeerConn) PeerIdentity() rafttransport.PeerIdentity { return rafttransport.PeerIdentity{} }
func (stubPeerConn) PeerKeyDigest() [32]byte                  { return [32]byte{} }
func (stubPeerConn) TrafficClass() rafttransport.TrafficClass {
	return rafttransport.TrafficShardControl
}

func TestServiceRateLimitConfigAndContextCancellation(t *testing.T) {
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	svc, err := New(Options{
		Owner:          stubOwner{},
		Authorize:      func(rafttransport.PeerIdentity, clusterbackup.LiveRequest) bool { return true },
		ReadDeadline:   deadline,
		WriteDeadline:  deadline,
		ChunkBytes:     64 << 10,
		MaxConcurrent:  2,
		BytesPerSecond: 1 << 20,
		BurstBytes:     64 << 10,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if svc.limiter == nil || svc.limiter.Limit() != 1<<20 {
		t.Fatalf("expected limiter at 1 MiB/s, got %v", svc.limiter)
	}

	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()

	start := time.Now()
	if err := svc.Serve(ctx, stubPeerConn{serverConn}); err == nil {
		t.Fatal("expected Serve to fail when context cancels")
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("Serve did not abort promptly on context cancel: elapsed=%v", time.Since(start))
	}
	if svc.Metrics().Requests != 1 || svc.Metrics().Faults != 1 {
		t.Fatalf("unexpected metrics: %+v", svc.Metrics())
	}
}
