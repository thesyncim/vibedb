package snapshottransfer

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/migrationbudget"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

func TestArtifactVerificationDrainsAfterInvalidHeader(t *testing.T) {
	// A malformed header stops manifest decoding before the final buffer.
	// Hash verification must still account for the unread tail.
	payload := make([]byte, 128<<10)
	d := testDescriptor(payload)
	raw, err := AppendDescriptor(nil, d)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.CreateTemp(t.TempDir(), "artifact")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := writeFull(f, append(raw, payload...)); err != nil {
		t.Fatal(err)
	}
	if err := verifyReplicatedArtifact(f, d); !errors.Is(err, ErrDescriptor) || errors.Is(err, ErrChunk) {
		t.Fatalf("malformed payload with matching hash: %v", err)
	}
	if _, err := f.WriteAt([]byte{1}, int64(DescriptorBytes+len(payload)-1)); err != nil {
		t.Fatal(err)
	}
	budget, err := migrationbudget.New(transferBudgetConfig(1, 1<<30, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	defer budget.Close()
	if err := verifyReplicatedArtifactWithHashBudgeted(t.Context(), budget, nil, f, d); !errors.Is(err, ErrChunk) {
		t.Fatalf("mismatched hash in unread tail: %v", err)
	}
	if got := budget.Metrics().DiskRead.ConsumedBytes; got != uint64(len(payload)) {
		t.Fatalf("disk bytes charged = %d, want %d", got, len(payload))
	}
}

type snapshotAcceptAll struct{}

func (snapshotAcceptAll) ValidatePut([]byte, []byte) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}
func (snapshotAcceptAll) ValidateDelete([]byte, []byte, bool) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}

func TestRepositoryAuthenticatesRealReplicatedStateArtifact(t *testing.T) {
	dir := t.TempDir()
	open := func(name string, options durable.Options) *durable.Table {
		f, err := os.OpenFile(filepath.Join(dir, name), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		c, err := durable.Create(f, options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	systemTable := open("system.vdb", durable.Options{OpaqueValues: true})
	userTable := open("user.vdb", durable.Options{})
	system := replicatedstate.TableTarget{Table: systemTable, Validation: replicatedstate.ValidationOpaqueBinary,
		Limits: replicatedstate.TableLimits{MaxKeyBytes: systemTable.MaxKeyBytes(), MaxDocumentBytes: systemTable.MaxDocumentBytes(), MaxDistinctMutations: systemTable.MaxBatchDocuments(), MaxBatchBytes: systemTable.MaxBatchBytes()}}
	validation := sha256.Sum256([]byte("snapshot-transfer-test"))
	user := replicatedstate.TableTarget{Table: userTable, Validation: replicatedstate.ValidationDeterministicMutation, ValidationDigest: validation, Validator: snapshotAcceptAll{},
		Limits: replicatedstate.TableLimits{MaxKeyBytes: userTable.MaxKeyBytes(), MaxDocumentBytes: userTable.MaxDocumentBytes(), MaxDistinctMutations: userTable.MaxBatchDocuments(), MaxBatchBytes: userTable.MaxBatchBytes()}}
	log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	id := func(seed byte) (out replication.ID128) {
		for i := range out {
			out[i] = seed + byte(i)
		}
		return
	}
	binding := replicatedstate.Binding{ClusterID: id(1), ClusterIncarnation: id(2), TopologyRecoveryEpoch: 3, Distribution: "d", Shard: "s", AllocationGeneration: 4, ShardIncarnation: id(5), GroupID: id(6), ActivePolicyGeneration: 7, ProtectionEpoch: 8, OwnershipEpoch: 9, SchemaGeneration: 10, RoutingVersion: 11, RouteGeneration: 12, OwnedRange: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}}
	index, term := uint64(1), uint64(1)
	bootstrap := &pb.Snapshot{Data: []byte("bootstrap"), Metadata: &pb.SnapshotMetadata{Index: &index, Term: &term, ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}}}}
	machine, err := replicatedstate.Open(binding, bootstrap, system, replicatedstate.UserTable{Name: "docs", Target: user}, log, replicatedstate.Options{TxnLimits: durable.TxnLimits{MaxTables: 2, MaxDocuments: user.Limits.MaxDistinctMutations + 4, MaxBytes: 64 << 20}, MaxSessions: 8, RetryWindow: 4})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = machine.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	cut, err := machine.Snapshot("docs")
	if err != nil {
		t.Fatal(err)
	}
	defer cut.Close()
	var artifact bytes.Buffer
	manifest, err := replicatedstate.WriteSnapshotArtifact(&artifact, cut, replicatedstate.SnapshotArtifactOptions{TargetChunkBytes: MinChunkBytes})
	if err != nil {
		t.Fatal(err)
	}
	payload := artifact.Bytes()
	d := Descriptor{Group: raftmember.GroupKey{ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation, TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch, ShardIncarnation: binding.ShardIncarnation, GroupID: binding.GroupID}, SourceMember: 1, TargetMember: 2, TargetStore: id(20), TargetIncarnation: 21, SchemaGeneration: binding.SchemaGeneration, ReplicaSetVersion: manifest.State.ReplicaSetVersion, SnapshotIndex: manifest.State.Applied, SnapshotTerm: manifest.State.LastTerm, Lineage: manifest.State.LastEntryDigest, ArtifactHash: sha256.Sum256(payload), ArtifactBytes: uint64(len(payload)), ChunkBytes: MinChunkBytes}
	repository, err := OpenRepository(filepath.Join(t.TempDir(), "artifacts"), Limits{MaxArtifacts: 1, MaxArtifactBytes: 1 << 20, MaxDiskBytes: 2 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()
	appendAll(t, repository, d, payload, 0)
	if _, complete, err := repository.Offset(d); err != nil || !complete {
		t.Fatalf("certified complete=%t err=%v", complete, err)
	}
}
