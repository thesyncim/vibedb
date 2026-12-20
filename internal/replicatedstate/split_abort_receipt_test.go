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

func TestPagedSplitAbortReceipt(t *testing.T) {
	for _, mode := range []string{"prepared", "staging", "refused", "commit", "coordinator", "page-zero"} {
		t.Run(mode, func(t *testing.T) {
			f := pagedTestFixture(t)
			pages := pagedRows("split", 3, 5)
			if mode == "refused" {
				pages[1][0].Mutations[0].Key = pages[0][0].Mutations[0].Key
			}
			p := newPagedTarget(t, f, transactionCodecID(94), pages)
			p.remoteCoordinator = mode != "coordinator"
			stage := p.stage()
			e := SplitAbortEvidence{Pin: transactionCodecDigest(19), Mutation: p.root, Coordinator: replication.ID128(stage.CoordinatorGroup), Incarnation: f.binding.ShardIncarnation, Allocation: f.binding.AllocationGeneration}
			if mode == "coordinator" {
				e = SplitAbortEvidence{Pin: e.Pin, Mutation: p.root, TargetCount: 1}
			}
			q := e.Challenge(f.binding, f.machine.manifestDigest, p.id)
			verify := func(want bool) {
				t.Helper()
				cut, err := p.machine.SplitReceiptCut()
				if err != nil {
					t.Fatal(err)
				}
				defer cut.Close()
				var dst bytes.Buffer
				if err = cut.WriteSplitReceipts(&dst); err != nil {
					t.Fatal(err)
				}
				var proof SplitReceiptProof
				if _, ok := q.Lookup(bytes.NewReader(dst.Bytes()), int64(dst.Len()), &proof); ok != want || !want && dst.Len() != 0 {
					t.Fatalf("receipt=%v want=%v state=%+v", ok, want, p.control())
				}
				if want {
					wrong := q
					wrong.Command[0] ^= 1
					if _, ok := wrong.Lookup(bytes.NewReader(dst.Bytes()), int64(dst.Len()), &proof); ok {
						t.Fatal("wrong challenge accepted")
					}
				}
			}
			switch mode {
			case "page-zero":
				holder := newPagedTarget(t, f, transactionCodecID(91), pages)
				holder.mustApply(holder.stageCommand(0, 0))
				p.index = holder.index
				c, _ := p.apply(p.stageCommand(0, 0))
				if c.ResultCode != ResultIndexConflict {
					t.Fatal(c.ResultCode)
				}
				verify(true)
				return
			case "coordinator":
				p.mustApply(p.beginCommand())
				p.mustApply(p.stageCommand(1, 1))
				p.mustApply(p.stageCommand(2, 2))
				p.mustApply(transactionCompletionCommand(t, f.binding, distributedtxn.ReplicatedCommand{
					Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedAbortCoordinator, ID: p.id, ExpectedRevision: 1, PayloadKind: distributedtxn.ReplicatedPayloadNone,
				}, nil))
			case "staging":
				p.mustApply(p.stageCommand(0, 0))
				p.mustApply(p.stageCommand(1, 1))
			case "refused":
				p.mustApply(p.stageCommand(0, 0))
				c, _ := p.apply(p.stageCommand(1, 1))
				if c.ResultCode != ResultIndexConflict {
					t.Fatal(c.ResultCode)
				}
			default:
				p.stageAll()
			}
			verify(false)
			c := p.control()
			rev := c.Revision
			for i := range c.PagesStaged {
				result := p.mustApply(p.releaseCommand(mode == "commit", i, c.PagesStaged, rev))
				rev = result.Revision
				// Export from a checkpoint reopened after each page. The old
				// process and any in-memory evidence are unavailable.
				p.machine = reopenRelationBundleFixture(t, f)
				verify(mode != "commit" && mode != "coordinator" && i+1 == c.PagesStaged)
			}
			if mode == "coordinator" {
				p.mustApply(transactionCompletionCommand(t, f.binding, distributedtxn.ReplicatedCommand{
					Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedRetireCoordinator, ID: p.id, ExpectedRevision: 2, PayloadKind: distributedtxn.ReplicatedPayloadRetirement,
					Payload: transactionRetirementPayload(t, distributedtxn.ReplicatedRetirementSummary{}),
				}, nil))
				p.machine = reopenRelationBundleFixture(t, f)
				verify(true)
			}
			requireNoTransactionResidue(t, p.machine)
		})
	}
}
