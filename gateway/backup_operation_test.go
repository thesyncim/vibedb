package gateway

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

type backupAuthorityStub struct {
	record         ReplicatedOperationRecord
	failAfterApply bool
}

func (authority *backupAuthorityStub) ReadOperation(context.Context, [32]byte) (ReplicatedOperationRecord, error) {
	return authority.record, nil
}
func (authority *backupAuthorityStub) SubmitOperation(_ context.Context, record ReplicatedOperationRecord) error {
	if authority.record.ID != ([32]byte{}) {
		return ErrReplicatedCatalogConflict
	}
	authority.record = record
	return nil
}
func (authority *backupAuthorityStub) AdvanceOperation(_ context.Context, expected uint64, record ReplicatedOperationRecord) error {
	if authority.record.Revision == record.Revision && authority.record.Equal(record) {
		return nil
	}
	if authority.record.Revision != expected {
		return ErrReplicatedCatalogConflict
	}
	authority.record = record
	if authority.failAfterApply {
		authority.failAfterApply = false
		return ErrReplicatedCatalogPending
	}
	return nil
}

func backupTest32(value byte) (result [32]byte) {
	for index := range result {
		result[index] = value
	}
	return
}
func backupTest16(value byte) (result [16]byte) {
	for index := range result {
		result[index] = value
	}
	return
}
func backupTestGroup(value byte) raftmember.GroupKey {
	return raftmember.GroupKey{ClusterID: backupTest16(1),
		ClusterIncarnation: backupTest16(2), TopologyRecoveryEpoch: 3,
		ShardIncarnation: backupTest16(value), GroupID: backupTest16(value)}
}
func backupTestCut(group raftmember.GroupKey, value byte) clusterbackup.GroupCut {
	return clusterbackup.GroupCut{Group: group, SourceMember: 1, OwnershipEpoch: 1, OwnedRange: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}, SchemaGeneration: 2,
		ReplicaSetVersion: 3, SnapshotIndex: 4, SnapshotTerm: 5, Lineage: backupTest32(value),
		RelationManifestDigest: backupTest32(value + 1), ArtifactHash: backupTest32(value + 2),
		ArtifactBytes: 4096, ArtifactManifestDigest: backupTest32(value + 3)}
}

func backupTestController(t testing.TB, authority BackupOperationAuthority) *BackupOperationController {
	t.Helper()
	operator := serviceauthz.Authority{Node: [16]byte{31}, Generation: 1}
	policy, err := serviceauthz.NewPolicy(1, []serviceauthz.Entry{{Node: operator.Node,
		Capabilities: serviceauthz.CapabilityBackup}})
	if err != nil {
		t.Fatal(err)
	}
	gate, err := serviceauthz.NewGate(policy)
	if err != nil {
		t.Fatal(err)
	}
	controller, err := NewBackupOperationController(authority, gate, operator)
	if err != nil {
		t.Fatal(err)
	}
	return controller
}

func TestBackupOperationCatalogLifecycleResumesOutcomeUnknown(t *testing.T) {
	groups := []raftmember.GroupKey{backupTestGroup(1), backupTestGroup(2)}
	cut := clusterbackup.CatalogCut{Generation: 7, Digest: backupTest32(8), PolicyGeneration: 9, Groups: groups}
	record, err := NewBackupOperation(backupTest32(10), cut)
	if err != nil || record.Kind != ReplicatedOperationBackup || record.Cursor[1] != 2 {
		t.Fatalf("record=%+v err=%v", record, err)
	}
	authority := new(backupAuthorityStub)
	controller := backupTestController(t, authority)
	if err = controller.Submit(t.Context(), record); err != nil {
		t.Fatal(err)
	}
	certificate, err := clusterbackup.Certify(record.ID, cut, []clusterbackup.GroupCut{
		backupTestCut(groups[0], 11), backupTestCut(groups[1], 12)})
	if err != nil {
		t.Fatal(err)
	}
	authority.failAfterApply = true
	if _, err = controller.PublishCertified(t.Context(), record, certificate, 1024); !errors.Is(err, ErrReplicatedCatalogPending) {
		t.Fatalf("first certified err=%v", err)
	}
	replayed, err := authority.ReadOperation(t.Context(), record.ID)
	if err != nil || replayed.Cursor[0] != backupStageCertified {
		t.Fatalf("replayed=%+v err=%v", replayed, err)
	}
	// A replacement controller resumes from the catalog record, never local phase state.
	controller = backupTestController(t, authority)
	exported, err := controller.PublishExported(t.Context(), replayed, backupTest32(20))
	if err != nil || exported.Cursor[0] != backupStageExported {
		t.Fatalf("exported=%+v err=%v", exported, err)
	}
	permit := clusterbackup.RestoreStagingPermit{Restore: backupTest32(21), CertificateDigest: certificate.Digest, Groups: 2,
		CatalogDigest: certificate.CatalogDigest, CatalogGeneration: certificate.CatalogGeneration,
		TargetClusterID: backupTest16(31), TargetClusterIncarnation: backupTest16(32)}
	for _, invalidate := range []func(*clusterbackup.RestoreStagingPermit){
		func(p *clusterbackup.RestoreStagingPermit) { p.CertificateDigest[0]++ },
		func(p *clusterbackup.RestoreStagingPermit) { p.CatalogDigest[0]++ },
		func(p *clusterbackup.RestoreStagingPermit) { p.CatalogGeneration++ },
		func(p *clusterbackup.RestoreStagingPermit) { p.Groups-- },
		func(p *clusterbackup.RestoreStagingPermit) { p.Restore = [32]byte{} },
		func(p *clusterbackup.RestoreStagingPermit) { p.TargetClusterID = [16]byte{} },
		func(p *clusterbackup.RestoreStagingPermit) { p.TargetClusterIncarnation = [16]byte{} },
	} {
		wrong := permit
		invalidate(&wrong)
		if _, err = controller.PublishRestoreStaged(t.Context(), exported, wrong); !errors.Is(err, ErrBackupOperation) {
			t.Fatalf("invalid staging permit %+v err=%v", wrong, err)
		}
	}
	other := permit
	other.TargetClusterID[0]++
	reincarnated := permit
	reincarnated.TargetClusterIncarnation[0]++
	if backupRestoreProof(permit) == backupRestoreProof(other) || backupRestoreProof(permit) == backupRestoreProof(reincarnated) {
		t.Fatal("restore proof ignores destination identity")
	}
	staged, err := controller.PublishRestoreStaged(t.Context(), exported, permit)
	if err != nil || staged.Cursor[0] != backupStageRestoreStaged {
		t.Fatalf("staged=%+v err=%v", staged, err)
	}
	complete, err := controller.Complete(t.Context(), staged)
	if err != nil || complete.State != ReplicatedOperationComplete {
		t.Fatalf("complete=%+v err=%v", complete, err)
	}
}

func TestBackupOperationRejectsInventoryNotInPortableGroupOrder(t *testing.T) {
	first, second := backupTestGroup(1), backupTestGroup(2)
	first.ClusterID[0], second.ClusterID[0] = 2, 1
	cut := clusterbackup.CatalogCut{Generation: 7, Digest: backupTest32(8), PolicyGeneration: 9,
		Groups: []raftmember.GroupKey{first, second}}
	if _, err := NewBackupOperation(backupTest32(10), cut); !errors.Is(err, ErrBackupOperation) {
		t.Fatalf("noncanonical inventory err=%v", err)
	}
}

func TestBackupOperationRejectsPartialCertificateAndWrongCatalog(t *testing.T) {
	groups := []raftmember.GroupKey{backupTestGroup(1), backupTestGroup(2)}
	cut := clusterbackup.CatalogCut{Generation: 7, Digest: backupTest32(8), PolicyGeneration: 9, Groups: groups}
	record, err := NewBackupOperation(backupTest32(10), cut)
	if err != nil {
		t.Fatal(err)
	}
	partialCut := clusterbackup.CatalogCut{Generation: 7, Digest: backupTest32(8), PolicyGeneration: 9, Groups: groups[:1]}
	certificate, err := clusterbackup.Certify(record.ID, partialCut, []clusterbackup.GroupCut{backupTestCut(groups[0], 11)})
	if err != nil {
		t.Fatal(err)
	}
	controller := backupTestController(t, new(backupAuthorityStub))
	if _, err = controller.PublishCertified(t.Context(), record, certificate, 1024); !errors.Is(err, ErrBackupOperation) {
		t.Fatalf("partial certificate err=%v", err)
	}
	certificate.CatalogGeneration++
	if _, err = controller.PublishCertified(t.Context(), record, certificate, 1024); !errors.Is(err, ErrBackupOperation) {
		t.Fatalf("wrong catalog err=%v", err)
	}
}

func TestBackupOperationControllerRequiresIndependentBackupAuthority(t *testing.T) {
	authority := new(backupAuthorityStub)
	operator := serviceauthz.Authority{Node: [16]byte{30}, Generation: 1}
	policy, err := serviceauthz.NewPolicy(1, []serviceauthz.Entry{{Node: operator.Node,
		Capabilities: serviceauthz.CapabilityTopology | serviceauthz.CapabilityDataRead}})
	if err != nil {
		t.Fatal(err)
	}
	gate, _ := serviceauthz.NewGate(policy)
	if _, err = NewBackupOperationController(authority, gate, operator); !errors.Is(err, ErrBackupOperation) {
		t.Fatalf("topology/data principal admitted err=%v", err)
	}
}
