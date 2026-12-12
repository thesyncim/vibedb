package clusterbackupservice

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

type serviceTestConn struct {
	net.Conn
	identity rafttransport.PeerIdentity
}

func (c serviceTestConn) PeerIdentity() rafttransport.PeerIdentity     { return c.identity }
func (c serviceTestConn) PeerKeyDigest() [32]byte                      { return [32]byte{} }
func (c serviceTestConn) TrafficClass() rafttransport.TrafficClass     { return rafttransport.TrafficShardControl }

type serviceTestSnapshotCut struct {
	snap *replicatedstate.ReadSnapshot
}

func (c serviceTestSnapshotCut) Snapshot() *replicatedstate.ReadSnapshot { return c.snap }
func (c serviceTestSnapshotCut) Close() error                            { return c.snap.Close() }

type serviceTestOwner struct {
	state            raftservice.ServingState
	probeErr         error
	probeCalls       atomic.Int64
	linearCalls      atomic.Int64
	asOfOwnerHandler func(context.Context, AsOfSnapshotRequest) (*AsOfSnapshotCut, error)
}

func (o *serviceTestOwner) Probe(_ context.Context, _ raftmember.GroupKey) (raftservice.ServingState, error) {
	o.probeCalls.Add(1)
	return o.state, o.probeErr
}

func (o *serviceTestOwner) ReadLinearizableSnapshot(_ context.Context, _ raftservice.LinearizableSnapshotRequest) (*raftservice.LinearizableSnapshotCut, error) {
	o.linearCalls.Add(1)
	return nil, errors.New("unexpected direct ReadLinearizableSnapshot call")
}

type serviceTestAsOfOwner struct {
	*serviceTestOwner
}

func (o *serviceTestAsOfOwner) ReadSnapshotAsOf(ctx context.Context, req AsOfSnapshotRequest) (*AsOfSnapshotCut, error) {
	return o.asOfOwnerHandler(ctx, req)
}

type testMachineFixture struct {
	dir     string
	machine *replicatedstate.Machine
	binding replicatedstate.Binding
	group   raftmember.GroupKey
}

type acceptAllValidator struct{}

func (acceptAllValidator) ValidatePut(_, _ []byte) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}
func (acceptAllValidator) ValidateDelete(_, _ []byte, _ bool) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}

func openTestMachineFixture(t *testing.T, groupSeed byte, commitClock hlc.Timestamp) *testMachineFixture {
	t.Helper()
	dir := t.TempDir()
	makeID := func(seed byte) replication.ID128 {
		var id replication.ID128
		for i := range id {
			id[i] = seed + byte(i)
		}
		return id
	}
	binding := replicatedstate.Binding{
		ClusterID:             makeID(1),
		ClusterIncarnation:    makeID(2),
		TopologyRecoveryEpoch: 3,
		Distribution:          "dist",
		Shard:                 "shard",
		AllocationGeneration:  4,
		ShardIncarnation:      makeID(groupSeed),
		GroupID:               makeID(groupSeed + 10),
		ActivePolicyGeneration: 1,
		ProtectionEpoch:       1,
		OwnershipEpoch:        5,
		SchemaGeneration:      1,
		RoutingVersion:        1,
		RouteGeneration:       1,
		OwnedRange:            distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
	}
	index, term := uint64(1), uint64(1)
	bootstrap := &pb.Snapshot{
		Data: []byte("static-bootstrap"),
		Metadata: &pb.SnapshotMetadata{
			Index:     &index,
			Term:      &term,
			ConfState: &pb.ConfState{Voters: []uint64{1}},
		},
	}

	sysFile, err := os.OpenFile(filepath.Join(dir, "system.vdb"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	userFile, err := os.OpenFile(filepath.Join(dir, "user.vdb"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	sysCol, err := durable.Create(sysFile, durable.Options{OpaqueValues: true, MaxBatchDocuments: 64})
	if err != nil {
		t.Fatal(err)
	}
	userCol, err := durable.Create(userFile, durable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	txnLog, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = txnLog.Close()
		_ = sysCol.Close()
		_ = userCol.Close()
		_ = sysFile.Close()
		_ = userFile.Close()
	})
	colLimits := func(col *durable.Collection) replicatedstate.CollectionLimits {
		return replicatedstate.CollectionLimits{
			MaxDocumentBytes:     col.MaxDocumentBytes(),
			MaxKeyBytes:          col.MaxKeyBytes(),
			MaxBatchBytes:        col.MaxBatchBytes(),
			MaxDistinctMutations: col.MaxBatchDocuments(),
		}
	}
	txnLimits := durable.TxnLimits{
		MaxCollections: 4,
		MaxDocuments:   replicatedstate.MaxDistinctMutations + 16,
		MaxBytes:       64 << 20,
	}
	machine, err := replicatedstate.Open(
		binding,
		bootstrap,
		replicatedstate.CollectionTarget{
			Collection: sysCol,
			Limits:     colLimits(sysCol),
			Validation: replicatedstate.ValidationOpaqueBinary,
		},
		replicatedstate.UserCollection{
			Name: "docs",
			Target: replicatedstate.CollectionTarget{
				Collection:       userCol,
				Limits:           colLimits(userCol),
				Validation:       replicatedstate.ValidationDeterministicMutation,
				ValidationDigest: [32]byte{1, 3, 3, 7},
				Validator:        acceptAllValidator{},
			},
		},
		txnLog,
		replicatedstate.Options{
			MaxSessions: 4,
			RetryWindow: 4,
			TxnLimits:   txnLimits,
		},
	)
	if err != nil {
		t.Fatalf("replicatedstate.Open: %v", err)
	}
	if _, err := machine.InstallSnapshot(bootstrap); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	// Apply one stamped clock-tick entry to advance CommitClock and ClosedTimestamp to commitClock.
	if _, err := machine.ApplyNormal(raftmodel.ApplyMeta{
		Index: 2,
		Term:  2,
		Type:  pb.EntryNormal,
		Stamp: raftmodel.EntryStamp{Wall: commitClock.WallTime, Logical: commitClock.Logical, Form: raftmodel.EntryStampAbsolute},
	}, nil); err != nil {
		t.Fatalf("ApplyNormal clock tick: %v", err)
	}

	group := raftmember.GroupKey{
		ClusterID:             [16]byte(binding.ClusterID),
		ClusterIncarnation:    [16]byte(binding.ClusterIncarnation),
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
		ShardIncarnation:      [16]byte(binding.ShardIncarnation),
		GroupID:               [16]byte(binding.GroupID),
	}
	return &testMachineFixture{dir: dir, machine: machine, binding: binding, group: group}
}

func (f *testMachineFixture) servingState(memberID uint64) raftservice.ServingState {
	pub := f.machine.CommitClock()
	closed := f.machine.ClosedTimestamp()
	return raftservice.ServingState{
		Identity: raftmember.RuntimeIdentity{
			Group:                f.group,
			MemberID:             memberID,
			AllocationGeneration: f.binding.AllocationGeneration,
		},
		Status: raftmember.RuntimeStatus{
			MemberID:        memberID,
			LeaderID:        memberID,
			Term:            2,
			Commit:          2,
			Applied:         2,
			CommitClock:     pub,
			ClosedTimestamp: closed,
		},
	}
}

func makePipedLiveClient(t *testing.T, svc *Service, peer rafttransport.PeerIdentity) (clusterbackup.LiveClient, chan error) {
	t.Helper()
	errCh := make(chan error, 8)
	deadline := func() time.Time { return time.Now().Add(2 * time.Second) }
	client := clusterbackup.LiveClient{
		Open: func(ctx context.Context) (rafttransport.PeerConnection, error) {
			srv, cli := net.Pipe()
			go func() {
				errCh <- svc.Serve(ctx, serviceTestConn{Conn: srv, identity: peer})
			}()
			return serviceTestConn{Conn: cli, identity: peer}, nil
		},
		ReadDeadline:  deadline,
		WriteDeadline: deadline,
	}
	return client, errCh
}

func TestServiceV1BackwardCompatibilityAndV2ConsistentAndClockProbe(t *testing.T) {
	commitTS := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 3}
	fixture := openTestMachineFixture(t, 20, commitTS)
	state := fixture.servingState(1)

	owner := &serviceTestOwner{state: state}
	var linearCalls atomic.Int64
	var asOfCalls atomic.Int64
	var asOfCaptured hlc.Timestamp

	asOfFloor := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 1}
	svc, err := New(Options{
		Owner: owner,
		ReadClock: func(_ context.Context, _ raftmember.GroupKey, st raftservice.ServingState) (clusterbackup.ClockProbeResult, error) {
			return clusterbackup.ClockProbeResult{
				CommitClock:     st.Status.CommitClock,
				ClosedTimestamp: st.Status.ClosedTimestamp,
				AsOfFloor:       asOfFloor,
				AsOfArmed:       true,
			}, nil
		},
		ReadSnapshotAsOf: func(_ context.Context, req AsOfSnapshotRequest) (*AsOfSnapshotCut, error) {
			asOfCalls.Add(1)
			asOfCaptured = req.SnapshotTimestamp
			snap, snapErr := fixture.machine.Snapshot("docs")
			if snapErr != nil {
				return nil, snapErr
			}
			return &AsOfSnapshotCut{
				Snapshot:     snap,
				CutTimestamp: snap.Publication().CommitClock,
				CloseFunc:    snap.Close,
			}, nil
		},
		Authorize: func(id rafttransport.PeerIdentity, req clusterbackup.LiveRequest) bool {
			return id.Node == rafttransport.NodeID{7} && req.SourceMember == 1
		},
		ReadDeadline:  func() time.Time { return time.Now().Add(2 * time.Second) },
		WriteDeadline: func() time.Time { return time.Now().Add(2 * time.Second) },
		ChunkBytes:    replicatedstate.MinSnapshotArtifactChunkBytes,
		MaxConcurrent: 4,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	svc.readLinearizableHook = func(_ context.Context, _ raftservice.LinearizableSnapshotRequest) (linearizableSnapshotCut, error) {
		linearCalls.Add(1)
		snap, snapErr := fixture.machine.Snapshot("docs")
		if snapErr != nil {
			return nil, snapErr
		}
		return serviceTestSnapshotCut{snap: snap}, nil
	}

	authorizedPeer := rafttransport.PeerIdentity{Node: rafttransport.NodeID{7}}
	client, errCh := makePipedLiveClient(t, svc, authorizedPeer)
	op := sha256.Sum256([]byte("service-test-op"))
	baseReq := clusterbackup.LiveRequest{Operation: op, Group: fixture.group, SourceMember: 1}

	// 1. v1 VBBACKUP/VBBACKOK remains 100% backward compatible and produces a valid SnapshotArtifact.
	var v1Buf bytes.Buffer
	v1Cut, err := client.Export(t.Context(), baseReq, &v1Buf)
	if err != nil {
		t.Fatalf("v1 Export: %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("v1 server err: %v", err)
	}
	if linearCalls.Load() != 1 || asOfCalls.Load() != 0 {
		t.Fatalf("v1 calls: linear=%d asOf=%d", linearCalls.Load(), asOfCalls.Load())
	}
	manifest, err := replicatedstate.VerifySnapshotArtifact(bytes.NewReader(v1Buf.Bytes()), replicatedstate.SnapshotArtifactCallbacks{})
	if err != nil || manifest.EncodedBytes != v1Cut.ArtifactBytes {
		t.Fatalf("v1 VerifySnapshotArtifact: manifest=%+v err=%v", manifest, err)
	}

	// 2. Clock probe returns CommitClock, ClosedTimestamp, AsOfFloor, AsOfArmed.
	probeRes, err := client.ProbeClock(t.Context(), baseReq)
	if err != nil {
		t.Fatalf("ProbeClock: %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("ProbeClock server err: %v", err)
	}
	if probeRes.CommitClock != commitTS || !probeRes.AsOfArmed || probeRes.AsOfFloor != asOfFloor {
		t.Fatalf("ProbeClock=%+v, want CommitClock=%v AsOfFloor=%v", probeRes, commitTS, asOfFloor)
	}

	// 3. v2 with SnapshotTimestamp == 0 uses linearizable path and reports CutTimestamp.
	var v2ZeroBuf bytes.Buffer
	v2ZeroCut, err := client.ExportAt(t.Context(), clusterbackup.ConsistentLiveRequest{
		LiveRequest:       baseReq,
		SnapshotTimestamp: hlc.Timestamp{},
	}, &v2ZeroBuf)
	if err != nil {
		t.Fatalf("v2 zero ExportAt: %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("v2 zero server err: %v", err)
	}
	if linearCalls.Load() != 2 || asOfCalls.Load() != 0 || v2ZeroCut.CutTimestamp != commitTS || !v2ZeroCut.SnapshotTimestamp.IsEmpty() {
		t.Fatalf("v2 zero: linear=%d asOf=%d cut=%+v", linearCalls.Load(), asOfCalls.Load(), v2ZeroCut)
	}

	// 4. v2 with SnapshotTimestamp != 0 uses ReadSnapshotAsOf (NEVER ReadLinearizableSnapshot).
	reqTS := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 2}
	var v2AsOfBuf bytes.Buffer
	v2AsOfCut, err := client.ExportAt(t.Context(), clusterbackup.ConsistentLiveRequest{
		LiveRequest:       baseReq,
		SnapshotTimestamp: reqTS,
	}, &v2AsOfBuf)
	if err != nil {
		t.Fatalf("v2 AsOf ExportAt: %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("v2 AsOf server err: %v", err)
	}
	if linearCalls.Load() != 2 || asOfCalls.Load() != 1 || asOfCaptured != reqTS ||
		v2AsOfCut.SnapshotTimestamp != reqTS || v2AsOfCut.CutTimestamp != commitTS {
		t.Fatalf("v2 AsOf: linear=%d asOf=%d captured=%v cut=%+v", linearCalls.Load(), asOfCalls.Load(), asOfCaptured, v2AsOfCut)
	}
	if _, err := replicatedstate.VerifySnapshotArtifact(bytes.NewReader(v2AsOfBuf.Bytes()), replicatedstate.SnapshotArtifactCallbacks{}); err != nil {
		t.Fatalf("v2 AsOf VerifySnapshotArtifact: %v", err)
	}

	// 5. Unauthorized peer fails closed before touching Owner.
	probesBefore := owner.probeCalls.Load()
	unauthClient, unauthErrCh := makePipedLiveClient(t, svc, rafttransport.PeerIdentity{Node: rafttransport.NodeID{99}})
	if _, err := unauthClient.ProbeClock(t.Context(), baseReq); !errors.Is(err, clusterbackup.ErrLiveBackup) {
		t.Fatalf("unauthorized ProbeClock err=%v, want ErrLiveBackup", err)
	}
	if srvErr := <-unauthErrCh; !errors.Is(srvErr, clusterbackup.ErrLiveBackup) {
		t.Fatalf("unauthorized server err=%v", srvErr)
	}
	if owner.probeCalls.Load() != probesBefore {
		t.Fatalf("unauthorized request reached Owner.Probe")
	}
}

func TestServiceAsOfFailsClosedOnPrunedHistoryMissingHookAndLaggingCut(t *testing.T) {
	commitTS := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 5}
	fixture := openTestMachineFixture(t, 40, commitTS)
	state := fixture.servingState(1)
	peer := rafttransport.PeerIdentity{Node: rafttransport.NodeID{7}}
	op := sha256.Sum256([]byte("fail-closed-op"))
	baseReq := clusterbackup.LiveRequest{Operation: op, Group: fixture.group, SourceMember: 1}
	reqTS := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 2}
	prunedFloor := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 4}

	t.Run("pruned history fails closed with floor and never falls back to latest", func(t *testing.T) {
		var linearCalls atomic.Int64
		owner := &serviceTestAsOfOwner{
			serviceTestOwner: &serviceTestOwner{
				state: state,
				asOfOwnerHandler: func(_ context.Context, req AsOfSnapshotRequest) (*AsOfSnapshotCut, error) {
					return nil, &replicatedstate.AsOfHistoryUnavailableError{Requested: req.SnapshotTimestamp, Floor: prunedFloor}
				},
			},
		}
		svc, err := New(Options{
			Owner:         owner,
			Authorize:     func(rafttransport.PeerIdentity, clusterbackup.LiveRequest) bool { return true },
			ReadDeadline:  func() time.Time { return time.Now().Add(2 * time.Second) },
			WriteDeadline: func() time.Time { return time.Now().Add(2 * time.Second) },
			ChunkBytes:    replicatedstate.MinSnapshotArtifactChunkBytes,
			MaxConcurrent: 2,
		})
		if err != nil {
			t.Fatal(err)
		}
		svc.readLinearizableHook = func(_ context.Context, _ raftservice.LinearizableSnapshotRequest) (linearizableSnapshotCut, error) {
			linearCalls.Add(1)
			return nil, errors.New("must never be called on non-zero SnapshotTimestamp")
		}
		client, errCh := makePipedLiveClient(t, svc, peer)
		_, err = client.ExportAt(t.Context(), clusterbackup.ConsistentLiveRequest{LiveRequest: baseReq, SnapshotTimestamp: reqTS}, io.Discard)
		var remoteErr *clusterbackup.ConsistentRemoteError
		if !errors.As(err, &remoteErr) || !errors.Is(err, clusterbackup.ErrConsistentHistoryUnavailable) || remoteErr.AvailableFloor != prunedFloor {
			t.Fatalf("pruned err=%v remote=%+v", err, remoteErr)
		}
		if srvErr := <-errCh; !errors.Is(srvErr, replicatedstate.ErrAsOfHistoryUnavailable) {
			t.Fatalf("server err=%v, want ErrAsOfHistoryUnavailable", srvErr)
		}
		if linearCalls.Load() != 0 || owner.linearCalls.Load() != 0 {
			t.Fatalf("pruned history fell back to ReadLinearizableSnapshot!")
		}
	})

	t.Run("missing AsOf reader fails closed and never falls back to latest", func(t *testing.T) {
		owner := &serviceTestOwner{state: state}
		svc, err := New(Options{
			Owner:         owner,
			Authorize:     func(rafttransport.PeerIdentity, clusterbackup.LiveRequest) bool { return true },
			ReadDeadline:  func() time.Time { return time.Now().Add(2 * time.Second) },
			WriteDeadline: func() time.Time { return time.Now().Add(2 * time.Second) },
			ChunkBytes:    replicatedstate.MinSnapshotArtifactChunkBytes,
			MaxConcurrent: 2,
		})
		if err != nil {
			t.Fatal(err)
		}
		client, errCh := makePipedLiveClient(t, svc, peer)
		_, err = client.ExportAt(t.Context(), clusterbackup.ConsistentLiveRequest{LiveRequest: baseReq, SnapshotTimestamp: reqTS}, io.Discard)
		if !errors.Is(err, clusterbackup.ErrConsistentHistoryUnavailable) {
			t.Fatalf("missing hook err=%v, want ErrConsistentHistoryUnavailable", err)
		}
		if srvErr := <-errCh; !errors.Is(srvErr, clusterbackup.ErrConsistentHistoryUnavailable) {
			t.Fatalf("server err=%v", srvErr)
		}
		if owner.linearCalls.Load() != 0 {
			t.Fatalf("missing hook fell back to ReadLinearizableSnapshot")
		}
	})

	t.Run("timestamp not closed fails closed", func(t *testing.T) {
		owner := &serviceTestOwner{state: state}
		svc, err := New(Options{
			Owner: owner,
			ReadSnapshotAsOf: func(context.Context, AsOfSnapshotRequest) (*AsOfSnapshotCut, error) {
				return nil, replicatedstate.ErrAsOfNotClosed
			},
			Authorize:     func(rafttransport.PeerIdentity, clusterbackup.LiveRequest) bool { return true },
			ReadDeadline:  func() time.Time { return time.Now().Add(2 * time.Second) },
			WriteDeadline: func() time.Time { return time.Now().Add(2 * time.Second) },
			ChunkBytes:    replicatedstate.MinSnapshotArtifactChunkBytes,
			MaxConcurrent: 2,
		})
		if err != nil {
			t.Fatal(err)
		}
		client, errCh := makePipedLiveClient(t, svc, peer)
		_, err = client.ExportAt(t.Context(), clusterbackup.ConsistentLiveRequest{LiveRequest: baseReq, SnapshotTimestamp: reqTS}, io.Discard)
		if !errors.Is(err, clusterbackup.ErrConsistentTimestampNotClosed) {
			t.Fatalf("not closed err=%v, want ErrConsistentTimestampNotClosed", err)
		}
		<-errCh
	})

	t.Run("lagging CutTimestamp below SnapshotTimestamp fails closed", func(t *testing.T) {
		owner := &serviceTestOwner{state: state}
		svc, err := New(Options{
			Owner: owner,
			ReadSnapshotAsOf: func(context.Context, AsOfSnapshotRequest) (*AsOfSnapshotCut, error) {
				snap, snapErr := fixture.machine.Snapshot("docs")
				if snapErr != nil {
					return nil, snapErr
				}
				return &AsOfSnapshotCut{
					Snapshot:     snap,
					CutTimestamp: reqTS.Prev(),
					CloseFunc:    snap.Close,
				}, nil
			},
			Authorize:     func(rafttransport.PeerIdentity, clusterbackup.LiveRequest) bool { return true },
			ReadDeadline:  func() time.Time { return time.Now().Add(2 * time.Second) },
			WriteDeadline: func() time.Time { return time.Now().Add(2 * time.Second) },
			ChunkBytes:    replicatedstate.MinSnapshotArtifactChunkBytes,
			MaxConcurrent: 2,
		})
		if err != nil {
			t.Fatal(err)
		}
		client, errCh := makePipedLiveClient(t, svc, peer)
		_, err = client.ExportAt(t.Context(), clusterbackup.ConsistentLiveRequest{LiveRequest: baseReq, SnapshotTimestamp: reqTS}, io.Discard)
		if !errors.Is(err, clusterbackup.ErrConsistentTimestamp) {
			t.Fatalf("lagging cut err=%v, want ErrConsistentTimestamp", err)
		}
		<-errCh
	})
}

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
