package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

type consistentTestShard struct {
	group    raftmember.GroupKey
	member   uint64
	clock    hlc.Timestamp
	artifact []byte
	cut      clusterbackup.GroupCut
}

type consistentTestValidator struct{}

func (consistentTestValidator) ValidatePut(_, _ []byte) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}
func (consistentTestValidator) ValidateDelete(_, _ []byte, _ bool) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}

func makeConsistentTestShard(t *testing.T, seed byte, member uint64, clock hlc.Timestamp) consistentTestShard {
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
		Shard:                  "s",
		AllocationGeneration:   4,
		ShardIncarnation:       makeID(seed),
		GroupID:                makeID(seed + 10),
		ActivePolicyGeneration: 1,
		ProtectionEpoch:        1,
		OwnershipEpoch:         11,
		SchemaGeneration:       1,
		RoutingVersion:         1,
		RouteGeneration:        1,
		OwnedRange:             distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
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
				Validator:        consistentTestValidator{},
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
	snap, err := machine.Snapshot("docs")
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer snap.Close()

	group := raftmember.GroupKey{
		ClusterID:             [16]byte(binding.ClusterID),
		ClusterIncarnation:    [16]byte(binding.ClusterIncarnation),
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
		ShardIncarnation:      [16]byte(binding.ShardIncarnation),
		GroupID:               [16]byte(binding.GroupID),
	}
	var artifact bytes.Buffer
	cut, _, err := clusterbackup.ExportLinearizableGroupCut(
		&artifact, snap, group, member, replicatedstate.MinSnapshotArtifactChunkBytes, nil,
	)
	if err != nil {
		t.Fatalf("ExportLinearizableGroupCut: %v", err)
	}
	return consistentTestShard{
		group:    group,
		member:   member,
		clock:    clock,
		artifact: artifact.Bytes(),
		cut:      cut,
	}
}

type consistentLeaderResolverStub struct {
	shards map[raftmember.GroupKey]consistentTestShard
}

func (r consistentLeaderResolverStub) ResolveConsistentBackupLeader(
	_ context.Context, group raftmember.GroupKey,
) (uint64, clusterbackup.ConsistentArtifactExporter, func(context.Context) (clusterbackup.ClockProbeResult, error), error) {
	shard, ok := r.shards[group]
	if !ok {
		return 0, nil, nil, ErrBackupOperation
	}
	exporter := consistentShardStubExporter{shard: shard}
	clockFn := func(context.Context) (clusterbackup.ClockProbeResult, error) {
		return clusterbackup.ClockProbeResult{CommitClock: shard.clock}, nil
	}
	return shard.member, exporter, clockFn, nil
}

type consistentShardStubExporter struct {
	shard consistentTestShard
}

func (e consistentShardStubExporter) ExportAt(
	_ context.Context, req clusterbackup.ConsistentLiveRequest, dst io.Writer,
) (clusterbackup.ConsistentGroupCut, error) {
	if _, err := dst.Write(e.shard.artifact); err != nil {
		return clusterbackup.ConsistentGroupCut{}, err
	}
	cutTS := e.shard.clock
	if cutTS.Less(req.SnapshotTimestamp) {
		cutTS = req.SnapshotTimestamp
	}
	return clusterbackup.ConsistentGroupCut{
		Cut:               e.shard.cut,
		SnapshotTimestamp: req.SnapshotTimestamp,
		CutTimestamp:      cutTS,
	}, nil
}

func TestBackupRepositoryCoordinatorConsistentLifecycleReopenStageAndTamperRefusal(t *testing.T) {
	t1 := hlc.Timestamp{WallTime: 1_700_000_000_010_000_000, Logical: 1}
	t2 := hlc.Timestamp{WallTime: 1_700_000_000_050_000_000, Logical: 5}
	s1 := makeConsistentTestShard(t, 10, 1, t1)
	s2 := makeConsistentTestShard(t, 20, 2, t2)
	groups := []raftmember.GroupKey{s1.group, s2.group}
	cut := clusterbackup.CatalogCut{
		Generation:       7,
		Digest:           backupTest32(8),
		PolicyGeneration: 9,
		Groups:           groups,
	}
	record, err := NewBackupOperation(backupTest32(42), cut)
	if err != nil {
		t.Fatal(err)
	}

	repoDir := filepath.Join(t.TempDir(), "backup-repo")
	limits := clusterbackup.RepositoryLimits{
		MaxBackups: 4, MaxArtifacts: 8, MaxArtifactBytes: 4 << 20, MaxDiskBytes: 16 << 20,
	}
	repository, err := clusterbackup.OpenBackupRepository(repoDir, limits)
	if err != nil {
		t.Fatal(err)
	}

	authority := new(backupAuthorityStub)
	lifecycle := backupTestController(t, authority)
	if err := lifecycle.Submit(t.Context(), record); err != nil {
		t.Fatal(err)
	}
	coordinator, err := NewBackupRepositoryCoordinator(lifecycle, repository)
	if err != nil {
		t.Fatal(err)
	}

	resolver := consistentLeaderResolverStub{shards: map[raftmember.GroupKey]consistentTestShard{
		s1.group: s1,
		s2.group: s2,
	}}
	exported, cc, err := coordinator.CollectConsistentFromLeaders(
		t.Context(), record, cut, hlc.Timestamp{}, resolver,
		func(context.Context, []clusterbackup.GroupCut) error { return nil },
	)
	if err != nil {
		t.Fatalf("CollectConsistentFromLeaders: %v", err)
	}
	if exported.Cursor[0] != backupStageExported || cc.SnapshotTimestamp != t2 {
		t.Fatalf("exported=%+v cc.SnapshotTimestamp=%v want=%v", exported, cc.SnapshotTimestamp, t2)
	}

	// Repository List() surfaces Consistent=true and SnapshotTimestamp=t2.
	summaries, err := repository.List()
	if err != nil || len(summaries) != 1 || !summaries[0].Consistent || summaries[0].SnapshotTimestamp != t2 {
		t.Fatalf("List()=%+v err=%v", summaries, err)
	}

	// Close and reopen repository -> consistent metadata survives durably.
	if err := repository.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := clusterbackup.OpenBackupRepository(repoDir, limits)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	reopenedList, err := reopened.List()
	if err != nil || len(reopenedList) != 1 || !reopenedList[0].Consistent || reopenedList[0].SnapshotTimestamp != t2 {
		t.Fatalf("reopened List()=%+v err=%v", reopenedList, err)
	}

	// StageRestore succeeds on intact consistent backup.
	coordinator2, err := NewBackupRepositoryCoordinator(lifecycle, reopened)
	if err != nil {
		t.Fatal(err)
	}
	stagingDir := filepath.Join(t.TempDir(), "restore-staging")
	staged, stagedRec, err := coordinator2.StageRestore(t.Context(), exported, cc.Certificate, RestoreStagingOptions{
		Path:                     stagingDir,
		RepositoryLimits:         limits,
		Restore:                  backupTest32(99),
		TargetClusterID:          backupTest16(81),
		TargetClusterIncarnation: backupTest16(82),
		MaxArtifactBytes:         4 << 20,
		MaxTotalBytes:            16 << 20,
		PayloadBuffer:            make([]byte, 64<<10),
	})
	if err != nil {
		t.Fatalf("StageRestore valid consistent backup: %v", err)
	}
	if stagedRec.Cursor[0] != backupStageRestoreStaged || staged.Permit.CertificateDigest != cc.Certificate.Digest {
		t.Fatalf("stagedRec=%+v permit=%+v", stagedRec, staged.Permit)
	}
	_ = staged.Close()

	// Tamper refusal: corrupt consistent-<hex>.cert on disk -> StageRestore MUST fail closed!
	sidecarName := "consistent-" + hex.EncodeToString(cc.Certificate.Digest[:]) + ".cert"
	sidecarPath := filepath.Join(repoDir, sidecarName)
	rawSidecar, err := os.ReadFile(sidecarPath)
	if err != nil {
		t.Fatal(err)
	}
	tampered := append([]byte(nil), rawSidecar...)
	tampered[len(tampered)-1] ^= 0xff
	if err := os.WriteFile(sidecarPath, tampered, 0o600); err != nil {
		t.Fatal(err)
	}

	// Reset catalog record to exported so StageRestore executes verification path cleanly.
	tamperAuth := &backupAuthorityStub{record: exported}
	tamperLifecycle := backupTestController(t, tamperAuth)
	tamperCoord, err := NewBackupRepositoryCoordinator(tamperLifecycle, reopened)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = tamperCoord.StageRestore(t.Context(), exported, cc.Certificate, RestoreStagingOptions{
		Path:                     filepath.Join(t.TempDir(), "restore-staging-tampered"),
		RepositoryLimits:         limits,
		Restore:                  sha256.Sum256([]byte("restore-tampered")),
		TargetClusterID:          backupTest16(83),
		TargetClusterIncarnation: backupTest16(84),
		MaxArtifactBytes:         4 << 20,
		MaxTotalBytes:            16 << 20,
		PayloadBuffer:            make([]byte, 64<<10),
	})
	if !errors.Is(err, clusterbackup.ErrRestoreVerify) || !errors.Is(err, clusterbackup.ErrConsistentTimestamp) {
		t.Fatalf("tampered StageRestore err=%v, want ErrRestoreVerify + ErrConsistentTimestamp", err)
	}
	if tamperAuth.record.Cursor[0] != backupStageExported {
		t.Fatalf("tampered StageRestore advanced record: %+v", tamperAuth.record)
	}
}
