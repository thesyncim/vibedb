package replicatedstate

import (
	"bytes"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
	"testing"
)

func splitAbortFixture(t testing.TB, coordinator bool) ([]byte, SplitReceiptChallenge) {
	t.Helper()
	f := newRelationBundleFixture(t, true)
	id := transactionCodecID(42)
	b := f.binding
	batches := []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{{Kind: replication.MutationPutAbsentOrEqual, Key: []byte("abort"), Value: []byte(`{"email":"abort@example.com"}`)}}}}
	prep := fusedTargetControl(t, f, id, distributedtxn.ReplicatedStagePrepareTarget, 0, batches)
	prep.Target.CoordinatorGroup[0] ^= 1
	e := SplitAbortEvidence{Pin: transactionCodecDigest(19), Mutation: prep.Target.MutationDigest}
	if coordinator {
		prep = fusedLocalBeginControl(t, b, f.machine.manifestDigest, id, batches)
		e.TargetCount = 1
	} else {
		e.Coordinator = replication.ID128(prep.Target.CoordinatorGroup)
		e.Incarnation = b.ShardIncarnation
		e.Allocation = b.AllocationGeneration
	}
	applyTransactionCommand(t, f.machine, 3, transactionCompletionCommand(t, b, prep, batches))
	export := func() []byte {
		cut, err := f.machine.SplitReceiptCut()
		if err != nil {
			t.Fatal(err)
		}
		defer cut.Close()
		var dst bytes.Buffer
		if err = cut.WriteSplitReceipts(&dst); err != nil {
			t.Fatal(err)
		}
		return dst.Bytes()
	}
	if len(export()) != 0 {
		t.Fatal("prepared target exported")
	}
	n := uint64(4)
	if coordinator {
		applyTransactionCommand(t, f.machine, n, transactionCompletionCommand(t, b, distributedtxn.ReplicatedCommand{Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedAbortCoordinator, ID: id, ExpectedRevision: 1, PayloadKind: distributedtxn.ReplicatedPayloadNone}, nil))
		n++
	}
	applyTransactionCommand(t, f.machine, n, transactionCompletionCommand(t, b, fusedTargetControl(t, f, id, distributedtxn.ReplicatedAbortReleaseTarget, 2, nil), nil))
	if coordinator {
		if len(export()) != 0 {
			t.Fatal("early retirement")
		}
		applyTransactionCommand(t, f.machine, n+1, transactionCompletionCommand(t, b, distributedtxn.ReplicatedCommand{Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedRetireCoordinator, ID: id, ExpectedRevision: 2, PayloadKind: distributedtxn.ReplicatedPayloadRetirement, Payload: transactionRetirementPayload(t, distributedtxn.ReplicatedRetirementSummary{})}, nil))
	}
	return export(), e.Challenge(b, f.machine.manifestDigest, id)
}
func TestSplitAbortReceipt(t *testing.T) {
	for _, coord := range []bool{false, true} {
		raw, q := splitAbortFixture(t, coord)
		var proof SplitReceiptProof
		if _, ok := q.Lookup(bytes.NewReader(raw), int64(len(raw)), &proof); !ok {
			t.Fatalf("coord=%t receipt %x", coord, raw)
		}
		for i := range raw {
			raw[i] ^= 1
			if _, ok := q.Lookup(bytes.NewReader(raw), int64(len(raw)), &proof); ok {
				t.Fatalf("accepted torn receipt %d", i)
			}
			raw[i] ^= 1
		}
	}
}
func BenchmarkSplitAbortReceipt(b *testing.B) {
	raw, q := splitAbortFixture(b, true)
	reader := bytes.NewReader(raw)
	var proof SplitReceiptProof
	b.ReportAllocs()
	for b.Loop() {
		if _, ok := q.Lookup(reader, int64(len(raw)), &proof); !ok {
			b.Fatal("miss")
		}
	}
}
