package clusterbackup

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

type sourceExportTestValidator struct{}

func (sourceExportTestValidator) ValidatePut(_, _ []byte) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}

func (sourceExportTestValidator) ValidateDelete(_, _ []byte, _ bool) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}

func openSourceExportTestSnapshot(t *testing.T, rowCount int) (*replicatedstate.ReadSnapshot, raftmember.GroupKey, uint64) {
	t.Helper()
	dir := t.TempDir()
	makeID := func(seed byte) replication.ID128 {
		var id replication.ID128
		for i := range id {
			id[i] = seed + byte(i)
		}
		return id
	}
	const member = uint64(1)
	binding := replicatedstate.Binding{
		ClusterID:              makeID(1),
		ClusterIncarnation:     makeID(2),
		TopologyRecoveryEpoch:  3,
		Distribution:           "data",
		Shard:                  "s0",
		AllocationGeneration:   4,
		ShardIncarnation:       makeID(10),
		GroupID:                makeID(20),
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
	colLimits := func(col *durable.Collection) replicatedstate.CollectionLimits {
		return replicatedstate.CollectionLimits{
			MaxDocumentBytes:     col.MaxDocumentBytes(),
			MaxKeyBytes:          col.MaxKeyBytes(),
			MaxBatchBytes:        col.MaxBatchBytes(),
			MaxDistinctMutations: col.MaxBatchDocuments(),
		}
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
				Validator:        sourceExportTestValidator{},
			},
		},
		txnLog,
		replicatedstate.Options{
			MaxSessions: 4,
			RetryWindow: 4,
			TxnLimits: durable.TxnLimits{
				MaxCollections: 4,
				MaxDocuments:   replicatedstate.MaxDistinctMutations + 16,
				MaxBytes:       64 << 20,
			},
		},
	)
	if err != nil {
		t.Fatalf("replicatedstate.Open: %v", err)
	}
	if _, err := machine.InstallSnapshot(bootstrap); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	clientID := makeID(50)
	baseCmd := replication.Command{
		ClusterID:              binding.ClusterID,
		ClusterIncarnation:     binding.ClusterIncarnation,
		TopologyRecoveryEpoch:  binding.TopologyRecoveryEpoch,
		Distribution:           binding.Distribution,
		Shard:                  binding.Shard,
		AllocationGeneration:   binding.AllocationGeneration,
		ShardIncarnation:       binding.ShardIncarnation,
		GroupID:                binding.GroupID,
		ReplicaSetVersion:      1,
		ActivePolicyGeneration: binding.ActivePolicyGeneration,
		ProtectionEpoch:        binding.ProtectionEpoch,
		OwnershipEpoch:         binding.OwnershipEpoch,
		SchemaGeneration:       binding.SchemaGeneration,
		RoutingVersion:         binding.RoutingVersion,
		RouteGeneration:        binding.RouteGeneration,
		Tenant:                 []byte("tenant"),
		ClientID:               clientID,
	}
	applyCommand := func(raftIndex uint64, cmd replication.Command) {
		raw, encErr := replication.AppendCommand(nil, cmd)
		if encErr != nil {
			t.Fatalf("AppendCommand: %v", encErr)
		}
		if _, applyErr := machine.ApplyNormal(raftmodel.ApplyMeta{
			Index: raftIndex,
			Term:  2,
			Type:  pb.EntryNormal,
			Stamp: raftmodel.EntryStamp{Wall: int64(1_700_000_000_000_000_000 + raftIndex), Form: raftmodel.EntryStampAbsolute},
		}, raw); applyErr != nil {
			t.Fatalf("ApplyNormal(%d): %v", raftIndex, applyErr)
		}
	}
	openCmd := baseCmd
	openCmd.Kind = replication.CommandSessionOpen
	openCmd.ClientEpoch = 0
	openCmd.ClientSequence = 1
	openCmd.NextDeadlineUnixNano = 2_000_000_000_000_000_000
	openCmd.Fingerprint = sha256.Sum256([]byte("source-export-test-session-open"))
	applyCommand(2, openCmd)

	repeatedBody := bytes.Repeat([]byte("vibedb-backup-compressible-payload-"), 64)
	raftIndex := uint64(3)
	for i := 0; i < rowCount; i++ {
		var keyBuf [16]byte
		copy(keyBuf[:8], "doc-key-")
		binary.BigEndian.PutUint64(keyBuf[8:], uint64(i))
		val := fmt.Appendf(nil, `{"id":%d,"payload":"%s"}`, i, repeatedBody)
		cmd := baseCmd
		cmd.ClientEpoch = 2
		cmd.ClientSequence = uint64(i + 2)
		cmd.Fingerprint = sha256.Sum256(keyBuf[:])
		cmd.Batches = []replication.RelationMutationBatch{{
			Relation: 1,
			Mutations: []replication.Mutation{{
				Kind:  replication.MutationPut,
				Key:   keyBuf[:],
				Value: val,
			}},
		}}
		applyCommand(raftIndex, cmd)
		raftIndex++
	}

	snap, err := machine.Snapshot("docs")
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	group := raftmember.GroupKey{
		ClusterID:             [16]byte(binding.ClusterID),
		ClusterIncarnation:    [16]byte(binding.ClusterIncarnation),
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
		ShardIncarnation:      [16]byte(binding.ShardIncarnation),
		GroupID:               [16]byte(binding.GroupID),
	}
	return snap, group, member
}

func TestExportLinearizableGroupCutLZ4CompressionDeterminismAndRestoreParity(t *testing.T) {
	snapshot, group, member := openSourceExportTestSnapshot(t, 48)
	chunkBytes := replicatedstate.MinSnapshotArtifactChunkBytes

	// Baseline uncompressed artifact for size and logical-content comparison.
	var rawBuf bytes.Buffer
	rawManifest, err := replicatedstate.WriteSnapshotArtifact(&rawBuf, snapshot, replicatedstate.SnapshotArtifactOptions{
		TargetChunkBytes: chunkBytes,
		CompressLZ4:      false,
	})
	if err != nil {
		t.Fatalf("uncompressed WriteSnapshotArtifact: %v", err)
	}

	// Two passes of ExportLinearizableGroupCut reusing the same workspace must
	// produce byte-for-byte identical LZ4 artifacts and cuts.
	workspace := make([]byte, 0, chunkBytes)
	var firstBuf, secondBuf bytes.Buffer
	firstCut, firstManifest, err := ExportLinearizableGroupCut(&firstBuf, snapshot, group, member, chunkBytes, workspace)
	if err != nil {
		t.Fatalf("ExportLinearizableGroupCut #1: %v", err)
	}
	secondCut, secondManifest, err := ExportLinearizableGroupCut(&secondBuf, snapshot, group, member, chunkBytes, workspace)
	if err != nil {
		t.Fatalf("ExportLinearizableGroupCut #2: %v", err)
	}
	if !bytes.Equal(firstBuf.Bytes(), secondBuf.Bytes()) || firstCut != secondCut || firstManifest.Digest != secondManifest.Digest {
		t.Fatalf("LZ4 export not deterministic: len1=%d len2=%d", firstBuf.Len(), secondBuf.Len())
	}
	if firstBuf.Len() >= rawBuf.Len()/2 {
		t.Fatalf("expected >2x LZ4 size reduction on compressible rows: lz4=%d raw=%d", firstBuf.Len(), rawBuf.Len())
	}
	t.Logf("LZ4 backup size=%d bytes vs uncompressed=%d bytes (%.2fx smaller)",
		firstBuf.Len(), rawBuf.Len(), float64(rawBuf.Len())/float64(firstBuf.Len()))

	if firstManifest.ImageDigest != rawManifest.ImageDigest ||
		firstManifest.CaptureImageDigest != rawManifest.CaptureImageDigest ||
		firstManifest.UserRows != rawManifest.UserRows ||
		firstManifest.SystemRows != rawManifest.SystemRows {
		t.Fatalf("LZ4 manifest logical parity mismatch: lz4=%+v raw=%+v", firstManifest, rawManifest)
	}

	// Publish into repository, reopen, verify restore, stage restore, and prove
	// decoded rows equal uncompressed snapshot rows identically.
	op := filled32(0x41)
	authority := CatalogCut{
		Generation:       5,
		Digest:           filled32(0x42),
		PolicyGeneration: 6,
		Groups:           []raftmember.GroupKey{group},
	}
	cert, err := Certify(op, authority, []GroupCut{firstCut})
	if err != nil {
		t.Fatalf("Certify: %v", err)
	}
	repoDir := filepath.Join(t.TempDir(), "repo")
	limits := RepositoryLimits{MaxBackups: 4, MaxArtifacts: 8, MaxArtifactBytes: 4 << 20, MaxDiskBytes: 16 << 20}
	repo, err := OpenBackupRepository(repoDir, limits)
	if err != nil {
		t.Fatalf("OpenBackupRepository: %v", err)
	}
	if err := repo.Publish(cert, ArtifactInput{Reader: bytes.NewReader(firstBuf.Bytes())}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if err := repo.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	repo, err = OpenBackupRepository(repoDir, limits)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer repo.Close()

	permit, err := VerifyRestoreArtifacts(t.Context(), cert, filled32(0x43), filled16(0x91), filled16(0x92), RestoreVerifyOptions{
		Source:           repo,
		MaxArtifactBytes: 4 << 20,
		MaxTotalBytes:    16 << 20,
		PayloadBuffer:    make([]byte, chunkBytes),
	})
	if err != nil || permit.CertificateDigest != cert.Digest {
		t.Fatalf("VerifyRestoreArtifacts: permit=%+v err=%v", permit, err)
	}

	staged, err := BuildRestoreStagingRoot(t.Context(), filepath.Join(t.TempDir(), "staging"), limits, cert, permit, repo)
	if err != nil {
		t.Fatalf("BuildRestoreStagingRoot: %v", err)
	}
	defer staged.Close()

	// Compare decoded rows from uncompressed baseline vs staged LZ4 backup artifact.
	type kvRow struct {
		col   replicatedstate.SnapshotArtifactCollection
		key   []byte
		value []byte
	}
	collectRows := func(r io.Reader) []kvRow {
		var rows []kvRow
		if _, vErr := replicatedstate.VerifySnapshotArtifact(r, replicatedstate.SnapshotArtifactCallbacks{
			Row: func(col replicatedstate.SnapshotArtifactCollection, key, value []byte) error {
				rows = append(rows, kvRow{col: col, key: bytes.Clone(key), value: bytes.Clone(value)})
				return nil
			},
		}); vErr != nil {
			t.Fatalf("VerifySnapshotArtifact: %v", vErr)
		}
		return rows
	}
	wantRows := collectRows(bytes.NewReader(rawBuf.Bytes()))
	art, err := staged.Repository.OpenArtifact(cert.Digest, 0)
	if err != nil {
		t.Fatalf("staged OpenArtifact: %v", err)
	}
	gotRows := collectRows(art)
	if err := art.Close(); err != nil {
		t.Fatalf("staged art.Close: %v", err)
	}
	if len(gotRows) != len(wantRows) {
		t.Fatalf("row count mismatch: got=%d want=%d", len(gotRows), len(wantRows))
	}
	for i := range wantRows {
		if gotRows[i].col != wantRows[i].col || !bytes.Equal(gotRows[i].key, wantRows[i].key) || !bytes.Equal(gotRows[i].value, wantRows[i].value) {
			t.Fatalf("row[%d] mismatch", i)
		}
	}
	if sha256.Sum256(firstBuf.Bytes()) != firstCut.ArtifactHash {
		t.Fatalf("artifact hash mismatch")
	}
}
