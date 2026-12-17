package replicatedstate

import (
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
	"testing"
)

func directReceiptFixture(t testing.TB) (*Machine, replication.CommandView, [32]byte) {
	t.Helper()
	f := newMachineFixture(t)
	if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
		t.Fatal(err)
	}
	batches := []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{{Kind: replication.MutationPutAbsent, Key: []byte("proof"), Value: []byte(`{"id":"proof"}`)}}}}
	control := fusedTargetControl(t, relationBundleFixture{binding: f.binding}, transactionCodecID(33), distributedtxn.ReplicatedApplySingleTarget, 1, batches)
	raw := transactionCompletionCommand(t, f.binding, control, batches)
	view, err := replication.OpenCommand(raw)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := f.machine.RelationManifestDigest()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := f.machine.DirectCommitReceipt(view, manifest); ok {
		t.Fatal("unadmitted write proved committed")
	}
	if out := applyTransactionCommand(t, f.machine, 2, raw); out.AffectedRows != 1 || !out.AffectedRowsValid {
		t.Fatal(out)
	}
	return f.machine, view, manifest
}

func TestDirectCommitReceipt(t *testing.T) {
	m, cmd, manifest := directReceiptFixture(t)
	if rows, ok := m.DirectCommitReceipt(cmd, manifest); !ok || rows != 1 {
		t.Fatalf("missing applied receipt %d %v", rows, ok)
	}
	for _, change := range []func(*replication.CommandView){
		func(c *replication.CommandView) { c.GroupID[0]++ },
		func(c *replication.CommandView) { c.ShardIncarnation[0]++ },
		func(c *replication.CommandView) { c.ClusterIncarnation[0]++ },
		func(c *replication.CommandView) { c.AllocationGeneration++ },
		func(c *replication.CommandView) { c.TopologyRecoveryEpoch++ },
		func(c *replication.CommandView) { c.ActivePolicyGeneration++ },
		func(c *replication.CommandView) { c.OwnershipEpoch++ },
		func(c *replication.CommandView) { c.SchemaGeneration++ },
		func(c *replication.CommandView) { c.ClientSequence++ },
		func(c *replication.CommandView) { c.Fingerprint[0]++ },
		func(c *replication.CommandView) { c.Tenant = []byte("foreign") },
	} {
		other := cmd
		change(&other)
		if _, ok := m.DirectCommitReceipt(other, manifest); ok {
			t.Fatal("foreign receipt")
		}
	}
	manifest[0]++
	if _, ok := m.DirectCommitReceipt(cmd, manifest); ok {
		t.Fatal("wrong manifest")
	}
}
func BenchmarkDirectCommitReceipt(b *testing.B) {
	m, cmd, manifest := directReceiptFixture(b)
	b.ReportAllocs()
	for b.Loop() {
		if rows, ok := m.DirectCommitReceipt(cmd, manifest); !ok || rows != 1 {
			b.Fatal("missing receipt")
		}
	}
}
