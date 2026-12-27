package gatewayruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/clusterbackupservice"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	pb "go.etcd.io/raft/v3/raftpb"
)

type consistentPipeConn struct {
	net.Conn
	identity rafttransport.PeerIdentity
}

func (c consistentPipeConn) PeerIdentity() rafttransport.PeerIdentity { return c.identity }
func (c consistentPipeConn) PeerKeyDigest() [32]byte                  { return [32]byte{} }
func (c consistentPipeConn) TrafficClass() rafttransport.TrafficClass {
	return rafttransport.TrafficShardControl
}

type consistentShardFixture struct {
	group   raftmember.GroupKey
	member  uint64
	clock   hlc.Timestamp
	machine *replicatedstate.Machine
	service *clusterbackupservice.Service
	owner   *consistentFixtureOwner
}

type consistentFixtureOwner struct {
	state raftservice.ServingState
}

func (o *consistentFixtureOwner) Probe(_ context.Context, _ raftmember.GroupKey) (raftservice.ServingState, error) {
	return o.state, nil
}

func (o *consistentFixtureOwner) ReadLinearizableSnapshot(_ context.Context, _ raftservice.LinearizableSnapshotRequest) (*raftservice.LinearizableSnapshotCut, error) {
	return nil, errors.New("unexpected direct ReadLinearizableSnapshot")
}

type consistentRuntimeValidator struct{}

func (consistentRuntimeValidator) ValidatePut(_, _ []byte) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}
func (consistentRuntimeValidator) ValidateDelete(_, _ []byte, _ bool) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}

func newConsistentShardFixture(t *testing.T, shardName string, seed byte, member uint64, allocGen uint64, owned distribution.KeyRange, clock hlc.Timestamp) *consistentShardFixture {
	t.Helper()
	dir := t.TempDir()
	makeID := func(s byte) replication.ID128 {
		var id replication.ID128
		for i := range id {
			id[i] = s + byte(i)
		}
		return id
	}
	binding := replicatedstate.Binding{
		ClusterID:              makeID(1),
		ClusterIncarnation:     makeID(2),
		TopologyRecoveryEpoch:  3,
		Distribution:           "data",
		Shard:                  shardName,
		AllocationGeneration:   allocGen,
		ShardIncarnation:       makeID(seed),
		GroupID:                makeID(seed + 10),
		ActivePolicyGeneration: 1,
		ProtectionEpoch:        1,
		OwnershipEpoch:         13,
		SchemaGeneration:       1,
		RoutingVersion:         9,
		RouteGeneration:        9,
		OwnedRange:             owned,
	}
	index, term := uint64(1), uint64(1)
	bootstrap := &pb.Snapshot{
		Data: []byte("static-bootstrap"),
		Metadata: &pb.SnapshotMetadata{
			Index:     &index,
			Term:      &term,
			ConfState: &pb.ConfState{Voters: []uint64{member}},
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
	colLimits := func(col *durable.Table) replicatedstate.TableLimits {
		return replicatedstate.TableLimits{
			MaxDocumentBytes:     col.MaxDocumentBytes(),
			MaxKeyBytes:          col.MaxKeyBytes(),
			MaxBatchBytes:        col.MaxBatchBytes(),
			MaxDistinctMutations: col.MaxBatchDocuments(),
		}
	}
	machine, err := replicatedstate.Open(
		binding,
		bootstrap,
		replicatedstate.TableTarget{
			Table:      sysCol,
			Limits:     colLimits(sysCol),
			Validation: replicatedstate.ValidationOpaqueBinary,
		},
		replicatedstate.UserTable{
			Name: "docs",
			Target: replicatedstate.TableTarget{
				Table:            userCol,
				Limits:           colLimits(userCol),
				Validation:       replicatedstate.ValidationDeterministicMutation,
				ValidationDigest: [32]byte{1, 3, 3, 7},
				Validator:        consistentRuntimeValidator{},
			},
		},
		txnLog,
		replicatedstate.Options{
			MaxSessions: 4,
			RetryWindow: 4,
			TxnLimits: durable.TxnLimits{
				MaxTables:    4,
				MaxDocuments: replicatedstate.MaxDistinctMutations + 16,
				MaxBytes:     64 << 20,
			},
		},
	)
	if err != nil {
		t.Fatalf("replicatedstate.Open: %v", err)
	}
	if _, err := machine.InstallSnapshot(bootstrap); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	if _, err := machine.ApplyNormal(raftmodel.ApplyMeta{
		Index: 2,
		Term:  2,
		Type:  pb.EntryNormal,
		Stamp: raftmodel.EntryStamp{Wall: clock.WallTime, Logical: clock.Logical, Form: raftmodel.EntryStampAbsolute},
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
	owner := &consistentFixtureOwner{
		state: raftservice.ServingState{
			Identity: raftmember.RuntimeIdentity{
				Group:                group,
				MemberID:             member,
				AllocationGeneration: binding.AllocationGeneration,
			},
			Status: raftmember.RuntimeStatus{
				MemberID:        member,
				LeaderID:        member,
				Term:            2,
				Commit:          2,
				Applied:         2,
				CommitClock:     machine.CommitClock(),
				ClosedTimestamp: machine.ClosedTimestamp(),
			},
		},
	}
	deadline := func() time.Time { return time.Now().Add(2 * time.Second) }
	svc, err := clusterbackupservice.New(clusterbackupservice.Options{
		Owner: owner,
		ReadSnapshotAsOf: func(_ context.Context, req clusterbackupservice.AsOfSnapshotRequest) (*clusterbackupservice.AsOfSnapshotCut, error) {
			snap, snapErr := machine.Snapshot("docs")
			if snapErr != nil {
				return nil, snapErr
			}
			cutTS := snap.Publication().CommitClock
			if cutTS.Less(req.SnapshotTimestamp) {
				cutTS = req.SnapshotTimestamp
			}
			return &clusterbackupservice.AsOfSnapshotCut{
				Snapshot:     snap,
				CutTimestamp: cutTS,
				CloseFunc:    snap.Close,
			}, nil
		},
		Authorize:     func(rafttransport.PeerIdentity, clusterbackup.LiveRequest) bool { return true },
		ReadDeadline:  deadline,
		WriteDeadline: deadline,
		ChunkBytes:    replicatedstate.MinSnapshotArtifactChunkBytes,
		MaxConcurrent: 4,
	})
	if err != nil {
		t.Fatalf("clusterbackupservice.New: %v", err)
	}
	return &consistentShardFixture{
		group:   group,
		member:  member,
		clock:   clock,
		machine: machine,
		service: svc,
		owner:   owner,
	}
}

type twoGroupConsistentCatalog struct {
	snapshot *gateway.Snapshot
	record   *gateway.ReplicatedOperationRecord
	shards   map[raftmember.GroupKey]*consistentShardFixture
	opID     [sha256.Size]byte
}

func newTwoGroupConsistentCatalog(t *testing.T, s1, s2 *consistentShardFixture, opID [sha256.Size]byte) *twoGroupConsistentCatalog {
	t.Helper()
	mid := distribution.KeyspacePoint{0x80}
	r1 := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid}}
	r2 := distribution.KeyRange{Start: mid, End: distribution.KeyspaceEnd{Max: true}}
	manifest, err := distribution.NewManifest("data", distribution.RoutingVersion(9), []distribution.Shard{
		{ID: "left", AllocationGeneration: 11, Range: r1, Leaders: []distribution.EndpointID{"l1", "l2", "l3"}, Epoch: 13},
		{ID: "right", AllocationGeneration: 12, Range: r2, Leaders: []distribution.EndpointID{"r1", "r2", "r3"}, Epoch: 13},
	})
	if err != nil {
		t.Fatal(err)
	}
	endpoints := map[distribution.EndpointID]string{}
	buildReplicas := func(prefix string, basePort int) []gateway.ReplicatedReplicaDescriptor {
		reps := make([]gateway.ReplicatedReplicaDescriptor, gateway.ServingReplicaCount)
		for i := range gateway.ServingReplicaCount {
			name := fmt.Sprintf("%s%d", prefix, i+1)
			for off, suf := range []string{"", "-native", "-control"} {
				endpoints[distribution.EndpointID(name+suf)] = fmt.Sprintf("127.0.0.1:%d", basePort+i+off*10)
			}
			member := uint64(i + 1)
			reps[i] = gateway.ReplicatedReplicaDescriptor{
				Member: member, Node: [16]byte{byte(basePort + i)},
				StoreID: [16]byte{byte(basePort + i + 50)}, NodeIncarnation: member + 20,
				Endpoint: distribution.EndpointID(name), NativeEndpoint: distribution.EndpointID(name + "-native"),
				ControlEndpoint: distribution.EndpointID(name + "-control"),
			}
		}
		return reps
	}
	manifestDigest1, _ := s1.machine.RelationManifestDigest()
	manifestDigest2, _ := s2.machine.RelationManifestDigest()
	snap, err := gateway.NewSnapshotWithReplicatedMetadata(
		distribution.ClusterConfig{
			Distributions: []distribution.DistributionSpec{{Name: "data", Arity: 1, MapperVersion: 1}},
			Manifests:     []*distribution.Manifest{manifest},
		},
		endpoints, 9, nil, nil,
		[]gateway.ReplicatedShardDescriptor{
			{
				Distribution: "data", Shard: "left", Group: s1.group, AllocationGeneration: 11,
				Command: raftservice.CommandFence{
					ReplicaSetVersion: 1, OwnershipEpoch: 13, RoutingVersion: 9, RouteGeneration: 9,
					ActivePolicyGeneration: 1, ProtectionEpoch: 1, SchemaGeneration: 1,
					RelationManifestDigest: manifestDigest1,
				},
				LogicalSchemaDigest: [32]byte{5}, RangeIdentity: [32]byte{2}, LineageDigest: [32]byte{3},
				ForwardingRuleDigest: [32]byte{4}, Replicas: buildReplicas("l", 100),
				RequestLedgerRanges: []gateway.DurableRequestLedgerRangeDescriptor{{Identity: [32]byte{6}}},
			},
			{
				Distribution: "data", Shard: "right", Group: s2.group, AllocationGeneration: 12,
				Command: raftservice.CommandFence{
					ReplicaSetVersion: 1, OwnershipEpoch: 13, RoutingVersion: 9, RouteGeneration: 9,
					ActivePolicyGeneration: 1, ProtectionEpoch: 1, SchemaGeneration: 1,
					RelationManifestDigest: manifestDigest2,
				},
				LogicalSchemaDigest: [32]byte{5}, RangeIdentity: [32]byte{12}, LineageDigest: [32]byte{13},
				ForwardingRuleDigest: [32]byte{14}, Replicas: buildReplicas("r", 200),
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	return &twoGroupConsistentCatalog{
		snapshot: snap,
		shards:   map[raftmember.GroupKey]*consistentShardFixture{s1.group: s1, s2.group: s2},
		opID:     opID,
	}
}

func (c *twoGroupConsistentCatalog) Read(context.Context) (*gateway.Snapshot, error) {
	return c.snapshot, nil
}
func (c *twoGroupConsistentCatalog) ReadOperation(context.Context, [32]byte) (gateway.ReplicatedOperationRecord, error) {
	if c.record == nil {
		return gateway.ReplicatedOperationRecord{}, gateway.ErrReplicatedOperationMissing
	}
	return *c.record, nil
}
func (c *twoGroupConsistentCatalog) SubmitOperation(_ context.Context, record gateway.ReplicatedOperationRecord) error {
	if c.record != nil {
		return gateway.ErrReplicatedCatalogConflict
	}
	c.record = &record
	return nil
}
func (c *twoGroupConsistentCatalog) AdvanceOperation(_ context.Context, expected uint64, record gateway.ReplicatedOperationRecord) error {
	if c.record == nil || c.record.Revision != expected {
		return gateway.ErrReplicatedCatalogConflict
	}
	c.record = &record
	return nil
}

func (c *twoGroupConsistentCatalog) ResolveConsistentBackupLeader(
	_ context.Context, group raftmember.GroupKey,
) (uint64, clusterbackup.ConsistentArtifactExporter, func(context.Context) (clusterbackup.ClockProbeResult, error), error) {
	shard, ok := c.shards[group]
	if !ok {
		return 0, nil, nil, gateway.ErrBackupOperation
	}
	deadline := func() time.Time { return time.Now().Add(2 * time.Second) }
	client := clusterbackup.LiveClient{
		Open: func(ctx context.Context) (rafttransport.PeerConnection, error) {
			srv, cli := net.Pipe()
			go func() {
				_ = shard.service.Serve(ctx, consistentPipeConn{Conn: srv, identity: rafttransport.PeerIdentity{Node: rafttransport.NodeID{7}}})
			}()
			return consistentPipeConn{Conn: cli, identity: rafttransport.PeerIdentity{Node: rafttransport.NodeID{7}}}, nil
		},
		ReadDeadline:  deadline,
		WriteDeadline: deadline,
	}
	probeClock := func(ctx context.Context) (clusterbackup.ClockProbeResult, error) {
		return client.ProbeClock(ctx, clusterbackup.LiveRequest{
			Operation:    c.opID,
			Group:        group,
			SourceMember: shard.member,
		})
	}
	return shard.member, client, probeClock, nil
}

func TestGatewayBackupConsistentEnvelopeValidationAndDecode(t *testing.T) {
	op := sha256.Sum256([]byte("consistent-envelope"))
	id := hex.EncodeToString(op[:])

	validLines := []string{
		`{"op":"backup","backup_id":"` + id + `"}`,
		`{"op":"backup","backup_id":"` + id + `","allow_partial_transactions":true}`,
		`{"op":"backup","backup_id":"` + id + `","snapshot_timestamp":1700000000000000000}`,
		`{"op":"backup","backup_id":"` + id + `","snapshot_timestamp":1700000000000000000,"snapshot_logical":3}`,
	}
	for _, line := range validLines {
		raw := []byte(line)
		if classifyServeEnvelope(raw) != serveBackup || validateGatewayBackupEnvelope(raw) != nil {
			t.Fatalf("valid canonical envelope rejected: %s", line)
		}
		var req serveRequest
		var scratch serveRequestDecodeScratch
		if err := decodeServeRequest(raw, &req, &scratch); err != nil {
			t.Fatalf("decodeServeRequest(%s): %v", line, err)
		}
		if !validGatewayBackupRequest(req) {
			t.Fatalf("validGatewayBackupRequest rejected decoded %s: %+v", line, req)
		}
	}

	invalidLines := []string{
		// The removed opt-in and the non-canonical spellings of the opt-out.
		`{"op":"backup","backup_id":"` + id + `","consistent":true}`,
		`{"op":"backup","backup_id":"` + id + `","consistent":false}`,
		`{"op":"backup","backup_id":"` + id + `","allow_partial_transactions":false}`,
		`{"op":"backup","backup_id":"` + id + `","allow_partial_transactions":"true"}`,
		`{"op":"backup","backup_id":"` + id + `", "allow_partial_transactions":true}`,
		// A snapshot timestamp names a consistent cut.
		`{"op":"backup","backup_id":"` + id + `","allow_partial_transactions":true,"snapshot_timestamp":1700000000000000000}`,
		`{"op":"backup","backup_id":"` + id + `","snapshot_timestamp":1700000000000000000,"allow_partial_transactions":true}`,
		`{"op":"backup","backup_id":"` + id + `","snapshot_timestamp":0}`,
		`{"op":"backup","backup_id":"` + id + `","snapshot_logical":1}`,
		`{"op":"backup_list","allow_partial_transactions":true}`,
		`{"op":"backup_status","backup_id":"` + id + `","allow_partial_transactions":true}`,
		`{"op":"backup_release","backup_id":"` + id + `","snapshot_timestamp":1700000000000000000}`,
	}
	for _, line := range invalidLines {
		if validateGatewayBackupEnvelope([]byte(line)) == nil {
			t.Fatalf("invalid envelope accepted: %s", line)
		}
	}
}

type endToEndConsistentOperator struct {
	catalog     *twoGroupConsistentCatalog
	lifecycle   *gateway.BackupOperationController
	coordinator *gateway.BackupRepositoryCoordinator
	runtime     *gatewayBackupOperatorRuntime
}

func (o *endToEndConsistentOperator) Run(ctx context.Context, op [sha256.Size]byte) (gateway.ReplicatedOperationRecord, clusterbackup.Certificate, error) {
	return gateway.ReplicatedOperationRecord{}, clusterbackup.Certificate{}, errGatewayBackupOperator
}
func (o *endToEndConsistentOperator) RunConsistent(ctx context.Context, op [sha256.Size]byte, snapTS hlc.Timestamp) (gateway.ReplicatedOperationRecord, clusterbackup.ConsistentCertificate, error) {
	return runGatewayConsistentBackupAttempts(ctx, op, snapTS, o.catalog, o.runtime.repository, o.lifecycle, o.coordinator,
		func([]gateway.ReplicatedRoute) (gateway.ConsistentBackupLeaderResolver, error) {
			return o.catalog, nil
		})
}
func (o *endToEndConsistentOperator) Status(ctx context.Context, op [sha256.Size]byte) (gateway.ReplicatedOperationRecord, error) {
	return o.catalog.ReadOperation(ctx, op)
}
func (o *endToEndConsistentOperator) ConsistentMetadata(ctx context.Context, rec gateway.ReplicatedOperationRecord) (clusterbackup.ConsistentCertificate, bool, error) {
	return o.runtime.ConsistentMetadata(ctx, rec)
}
func (o *endToEndConsistentOperator) List(ctx context.Context) ([]clusterbackup.BackupSummary, error) {
	return o.runtime.List(ctx)
}
func (o *endToEndConsistentOperator) Release(ctx context.Context, op [sha256.Size]byte) ([sha256.Size]byte, error) {
	return o.runtime.Release(ctx, op)
}

func TestGatewayMultiGroupConsistentBackupListReopenRestoreAndTamperRefusal(t *testing.T) {
	mid := distribution.KeyspacePoint{0x80}
	t1 := hlc.Timestamp{WallTime: 1_700_000_000_010_000_000, Logical: 1}
	t2 := hlc.Timestamp{WallTime: 1_700_000_000_090_000_000, Logical: 4}
	s1 := newConsistentShardFixture(t, "left", 20, 1, 11, distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid}}, t1)
	s2 := newConsistentShardFixture(t, "right", 40, 1, 12, distribution.KeyRange{Start: mid, End: distribution.KeyspaceEnd{Max: true}}, t2)

	opID := sha256.Sum256([]byte("multi-group-consistent-e2e"))
	opHex := hex.EncodeToString(opID[:])
	catalog := newTwoGroupConsistentCatalog(t, s1, s2, opID)

	repoDir := filepath.Join(t.TempDir(), "repository")
	limits := clusterbackup.RepositoryLimits{MaxBackups: 4, MaxArtifacts: 8, MaxArtifactBytes: 4 << 20, MaxDiskBytes: 16 << 20}
	repo, err := clusterbackup.OpenBackupRepository(repoDir, limits)
	if err != nil {
		t.Fatal(err)
	}
	runtime := testBackupRuntime(t, repo, serviceauthz.CapabilityBackup)
	lifecycle, err := gateway.NewBackupOperationController(catalog, runtime.gate, runtime.principal)
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := gateway.NewBackupRepositoryCoordinator(lifecycle, repo)
	if err != nil {
		t.Fatal(err)
	}
	op := &endToEndConsistentOperator{
		catalog:     catalog,
		lifecycle:   lifecycle,
		coordinator: coordinator,
		runtime:     runtime,
	}

	// 1. Trigger multi-group consistent backup via the canonical gateway JSON request.
	createLine := `{"op":"backup","backup_id":"` + opHex + `"}`
	created := serveBackupLine(t, op, createLine)
	wantTS := fmt.Sprintf(`"consistent":true,"snapshot_timestamp":%d,"snapshot_logical":%d`, t2.WallTime, t2.Logical)
	if !strings.Contains(created, wantTS) || !strings.Contains(created, `"backup_stage":3`) {
		t.Fatalf("create response=%q lacks %q", created, wantTS)
	}

	// 2. backup_list and backup_status surface consistent=true & snapshot_timestamp!
	listed := serveBackupLine(t, op, `{"op":"backup_list"}`)
	if !strings.Contains(listed, opHex) || !strings.Contains(listed, wantTS) || !strings.Contains(listed, `"groups":2`) {
		t.Fatalf("backup_list=%q lacks expected consistent metadata %q", listed, wantTS)
	}
	status := serveBackupLine(t, op, `{"op":"backup_status","backup_id":"`+opHex+`"}`)
	if !strings.Contains(status, opHex) || !strings.Contains(status, wantTS) {
		t.Fatalf("backup_status=%q lacks expected consistent metadata %q", status, wantTS)
	}

	// 3. Close repository, run offline backup-repository list & verify, and reopen!
	if err := repo.Close(); err != nil {
		t.Fatal(err)
	}
	limitArgs := []string{"-max-backups", "4", "-max-artifacts", "8", "-max-artifact-bytes", "4194304", "-max-disk-bytes", "16777216"}
	for _, action := range []string{"list", "verify"} {
		var stdout, stderr bytes.Buffer
		args := append([]string{action, "-repository", repoDir}, limitArgs...)
		if code := runBackupRepository(args, &stdout, &stderr); code != 0 || !strings.Contains(stdout.String(), wantTS) {
			t.Fatalf("offline %s code=%d stdout=%q stderr=%q", action, code, stdout.String(), stderr.String())
		}
	}

	reopened, err := clusterbackup.OpenBackupRepository(repoDir, limits)
	if err != nil {
		t.Fatalf("reopen repository: %v", err)
	}
	defer reopened.Close()
	runtime2 := testBackupRuntime(t, reopened, serviceauthz.CapabilityBackup)
	coordinator2, err := gateway.NewBackupRepositoryCoordinator(lifecycle, reopened)
	if err != nil {
		t.Fatal(err)
	}
	op2 := &endToEndConsistentOperator{catalog: catalog, lifecycle: lifecycle, coordinator: coordinator2, runtime: runtime2}
	listedAfterReopen := serveBackupLine(t, op2, `{"op":"backup_list"}`)
	if !strings.Contains(listedAfterReopen, wantTS) {
		t.Fatalf("backup_list after reopen=%q lacks %q", listedAfterReopen, wantTS)
	}

	// 4. Verify & stage restore from reopened repository succeeds!
	cert, cc, err := runtime2.VerifyOperation(t.Context(), opID)
	if err != nil || cc == nil || cc.SnapshotTimestamp != t2 {
		t.Fatalf("VerifyOperation=(%v, %+v, %v)", cert.Digest, cc, err)
	}
	exportedRecord, err := catalog.ReadOperation(t.Context(), opID)
	if err != nil {
		t.Fatal(err)
	}
	staged, _, err := coordinator2.StageRestore(t.Context(), exportedRecord, cert, gateway.RestoreStagingOptions{
		Path:                     filepath.Join(t.TempDir(), "restore-ok"),
		RepositoryLimits:         limits,
		Restore:                  sha256.Sum256([]byte("restore-ok")),
		TargetClusterID:          [16]byte{0xaa},
		TargetClusterIncarnation: [16]byte{0xbb},
		MaxArtifactBytes:         4 << 20,
		MaxTotalBytes:            16 << 20,
		PayloadBuffer:            make([]byte, 64<<10),
	})
	if err != nil {
		t.Fatalf("StageRestore valid consistent backup: %v", err)
	}
	_ = staged.Close()

	// 5. Tamper with consistent-<hex>.cert -> backup_list, backup_status, VerifyOperation, AND StageRestore ALL fail closed!
	sidecarPath := filepath.Join(repoDir, "consistent-"+hex.EncodeToString(cert.Digest[:])+".cert")
	rawSidecar, err := os.ReadFile(sidecarPath)
	if err != nil {
		t.Fatal(err)
	}
	rawSidecar[len(rawSidecar)-1] ^= 0xff
	if err := os.WriteFile(sidecarPath, rawSidecar, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runtime2.VerifyOperation(t.Context(), opID); !errors.Is(err, clusterbackup.ErrConsistentTimestamp) {
		t.Fatalf("tampered VerifyOperation err=%v, want ErrConsistentTimestamp", err)
	}
	if badList := serveBackupLine(t, op2, `{"op":"backup_list"}`); !strings.Contains(badList, `"error"`) {
		t.Fatalf("tampered backup_list succeeded: %q", badList)
	}
	if badStatus := serveBackupLine(t, op2, `{"op":"backup_status","backup_id":"`+opHex+`"}`); !strings.Contains(badStatus, `"error"`) {
		t.Fatalf("tampered backup_status succeeded: %q", badStatus)
	}
	// StageRestore against tampered sidecar fails closed!
	freshCatalog := &twoGroupConsistentCatalog{snapshot: catalog.snapshot, record: &exportedRecord}
	freshLifecycle, err := gateway.NewBackupOperationController(freshCatalog, runtime2.gate, runtime2.principal)
	if err != nil {
		t.Fatal(err)
	}
	freshCoord, err := gateway.NewBackupRepositoryCoordinator(freshLifecycle, reopened)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := freshCoord.StageRestore(t.Context(), exportedRecord, cert, gateway.RestoreStagingOptions{
		Path:                     filepath.Join(t.TempDir(), "restore-tampered"),
		RepositoryLimits:         limits,
		Restore:                  sha256.Sum256([]byte("restore-tampered")),
		TargetClusterID:          [16]byte{0xac},
		TargetClusterIncarnation: [16]byte{0xad},
		MaxArtifactBytes:         4 << 20,
		MaxTotalBytes:            16 << 20,
		PayloadBuffer:            make([]byte, 64<<10),
	}); !errors.Is(err, clusterbackup.ErrRestoreVerify) || !errors.Is(err, clusterbackup.ErrConsistentTimestamp) {
		t.Fatalf("tampered StageRestore err=%v, want ErrRestoreVerify + ErrConsistentTimestamp", err)
	}

	// Ensure writeServeResponse encodes consistent fields directly too.
	var encoded bytes.Buffer
	if err := writeServeResponse(vibejson.NewWriter(&encoded), &serveResponse{
		BackupID: opID, BackupStage: 3, BackupProof: cert.Digest,
		BackupConsistent: true, BackupSnapshotTimestamp: t2,
	}); err != nil || !strings.Contains(encoded.String(), wantTS) {
		t.Fatalf("writeServeResponse=%q err=%v", encoded.String(), err)
	}
}

// refusingConsistentResolver refuses the first refusals exports of one group
// with a transient remote refusal, then delegates to the real shard service.
type refusingConsistentResolver struct {
	*twoGroupConsistentCatalog
	group     raftmember.GroupKey
	code      clusterbackup.ConsistentErrorCode
	refusals  int
	exports   int
	requested []hlc.Timestamp
}

type refusingConsistentExporter struct {
	resolver *refusingConsistentResolver
	exporter clusterbackup.ConsistentArtifactExporter
}

func (e refusingConsistentExporter) ExportAt(ctx context.Context, request clusterbackup.ConsistentLiveRequest, dst io.Writer) (clusterbackup.ConsistentGroupCut, error) {
	r := e.resolver
	r.exports++
	r.requested = append(r.requested, request.SnapshotTimestamp)
	if r.exports <= r.refusals {
		return clusterbackup.ConsistentGroupCut{}, &clusterbackup.ConsistentRemoteError{Code: r.code}
	}
	return e.exporter.ExportAt(ctx, request, dst)
}

func (r *refusingConsistentResolver) ResolveConsistentBackupLeader(
	ctx context.Context, group raftmember.GroupKey,
) (uint64, clusterbackup.ConsistentArtifactExporter, func(context.Context) (clusterbackup.ClockProbeResult, error), error) {
	member, exporter, clock, err := r.twoGroupConsistentCatalog.ResolveConsistentBackupLeader(ctx, group)
	if err != nil || group != r.group {
		return member, exporter, clock, err
	}
	return member, refusingConsistentExporter{resolver: r, exporter: exporter}, clock, nil
}

// TestGatewayConsistentBackupRetriesTransientRefusalsAtAFreshTimestamp checks
// the default backup survives a group refusing the coordinator's timestamp as
// not closed: it discards the attempt before submitting anything and probes
// again, within a bound. An explicit timestamp is never retried.
func TestGatewayConsistentBackupRetriesTransientRefusalsAtAFreshTimestamp(t *testing.T) {
	mid := distribution.KeyspacePoint{0x80}
	t1 := hlc.Timestamp{WallTime: 1_700_000_000_010_000_000, Logical: 1}
	t2 := hlc.Timestamp{WallTime: 1_700_000_000_090_000_000, Logical: 4}
	run := func(t *testing.T, label string, refusals int, explicit hlc.Timestamp) (*refusingConsistentResolver, *twoGroupConsistentCatalog, error) {
		s1 := newConsistentShardFixture(t, "left", 20, 1, 11, distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid}}, t1)
		s2 := newConsistentShardFixture(t, "right", 40, 1, 12, distribution.KeyRange{Start: mid, End: distribution.KeyspaceEnd{Max: true}}, t2)
		opID := sha256.Sum256([]byte(label))
		catalog := newTwoGroupConsistentCatalog(t, s1, s2, opID)
		repo, err := clusterbackup.OpenBackupRepository(filepath.Join(t.TempDir(), "repository"),
			clusterbackup.RepositoryLimits{MaxBackups: 4, MaxArtifacts: 8, MaxArtifactBytes: 4 << 20, MaxDiskBytes: 16 << 20})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = repo.Close() })
		runtime := testBackupRuntime(t, repo, serviceauthz.CapabilityBackup)
		lifecycle, err := gateway.NewBackupOperationController(catalog, runtime.gate, runtime.principal)
		if err != nil {
			t.Fatal(err)
		}
		coordinator, err := gateway.NewBackupRepositoryCoordinator(lifecycle, repo)
		if err != nil {
			t.Fatal(err)
		}
		resolver := &refusingConsistentResolver{twoGroupConsistentCatalog: catalog, group: s2.group,
			code: clusterbackup.ConsistentErrorTimestampNotClosed, refusals: refusals}
		_, cc, err := runGatewayConsistentBackupAttempts(t.Context(), opID, explicit, catalog, repo, lifecycle, coordinator,
			func([]gateway.ReplicatedRoute) (gateway.ConsistentBackupLeaderResolver, error) { return resolver, nil })
		if err == nil && cc.SnapshotTimestamp != t2 {
			t.Fatalf("snapshot timestamp %v, want %v", cc.SnapshotTimestamp, t2)
		}
		return resolver, catalog, err
	}
	t.Run("recovers", func(t *testing.T) {
		resolver, catalog, err := run(t, "refusal-recovers", gatewayConsistentRefusalAttempts-1, hlc.Timestamp{})
		if err != nil || resolver.exports != gatewayConsistentRefusalAttempts || catalog.record == nil {
			t.Fatalf("err=%v exports=%d submitted=%v", err, resolver.exports, catalog.record != nil)
		}
	})
	t.Run("bounded", func(t *testing.T) {
		resolver, catalog, err := run(t, "refusal-bounded", gatewayConsistentRefusalAttempts, hlc.Timestamp{})
		requireSingleLineReasonFirst(t, err, clusterbackup.ErrConsistentTimestampNotClosed)
		if !errors.Is(err, clusterbackup.ErrConsistentTimestampNotClosed) ||
			resolver.exports != gatewayConsistentRefusalAttempts || catalog.record != nil {
			t.Fatalf("err=%v exports=%d submitted=%v", err, resolver.exports, catalog.record != nil)
		}
	})
	t.Run("explicit timestamp is not moved", func(t *testing.T) {
		resolver, catalog, err := run(t, "refusal-explicit", 1, t2)
		requireSingleLineReasonFirst(t, err, clusterbackup.ErrConsistentTimestampNotClosed)
		if !errors.Is(err, clusterbackup.ErrConsistentTimestampNotClosed) || resolver.exports != 1 || catalog.record != nil {
			t.Fatalf("err=%v exports=%d submitted=%v", err, resolver.exports, catalog.record != nil)
		}
	})
}

// requireSingleLineReasonFirst pins that a backup refusal reads as one line
// that starts with its cause, the way the CLI prints it.
func requireSingleLineReasonFirst(t *testing.T, err, reason error) {
	t.Helper()
	if err == nil || strings.Contains(err.Error(), "\n") || !strings.HasPrefix(err.Error(), reason.Error()) {
		t.Fatalf("refusal %q, want one line starting with %q", err, reason)
	}
}
