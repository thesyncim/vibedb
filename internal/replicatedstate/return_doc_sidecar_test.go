package replicatedstate

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
)

func TestDirectTransactionReturnDocSidecar(t *testing.T) {
	fixture := newNormalBatchFixtureWithSystemDocuments(t, 32, 8, 32)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}

	makeCmd := func(idByte byte, mutations []replication.Mutation) []byte {
		batches := []replication.RelationMutationBatch{{Relation: 1, Mutations: mutations}}
		digest, err := replication.TransactionMutationDigest(batches)
		if err != nil {
			t.Fatal(err)
		}
		return transactionCompletionCommand(t, fixture.binding,
			distributedtxn.ReplicatedCommand{
				Role:             distributedtxn.ReplicatedRoleTarget,
				Operation:        distributedtxn.ReplicatedApplySingleTarget,
				ID:               transactionCodecID(idByte),
				ExpectedRevision: 1,
				PayloadKind:      distributedtxn.ReplicatedPayloadTargetStage,
				Target: distributedtxn.TransactionTargetStage{
					CoordinatorGroup:            distributedtxn.ID(fixture.binding.GroupID),
					CoordinatorShardIncarnation: distributedtxn.ID(fixture.binding.ShardIncarnation),
					CoordinatorAllocation:       fixture.binding.AllocationGeneration,
					BucketBits:                  8,
					IntentScopes:                []distributedtxn.IntentScope{{Start: 0, End: 256}},
					MutationDigest:              digest,
				},
			}, batches,
		)
	}

	delta, err := replication.AppendJSONInt64Delta(nil, "n", 5)
	if err != nil {
		t.Fatal(err)
	}
	seedCmd := makeCmd(1, []replication.Mutation{
		{Kind: replication.MutationPutAbsent, Key: []byte("k1"), Value: []byte(`{"id":"k1","n":10}`)},
	})
	noopUpdCmd := makeCmd(2, []replication.Mutation{
		{Kind: replication.MutationPutPresent, Key: []byte("k1"), Value: []byte(`{"id":"k1","n":10}`), ReturnDoc: true},
	})
	deltaUpdCmd := makeCmd(3, []replication.Mutation{
		{Kind: replication.MutationJSONInt64Delta, Key: []byte("k1"), Value: delta, ReturnDoc: true},
	})
	delFoundCmd := makeCmd(4, []replication.Mutation{
		{Kind: replication.MutationDelete, Key: []byte("k1"), ReturnDoc: true},
	})
	delMissCmd := makeCmd(5, []replication.Mutation{
		{Kind: replication.MutationDelete, Key: []byte("k1"), ReturnDoc: true},
	})

	bigVal := append(append([]byte(`{"id":"big","p":"`), bytes.Repeat([]byte{'x'}, raftmodel.MaxNormalApplyReturnDocBytes)...), []byte(`"}`)...)
	bigCmd := makeCmd(6, []replication.Mutation{
		{Kind: replication.MutationPutAbsent, Key: []byte("big"), Value: bigVal, ReturnDoc: true},
	})

	entries := normalBatchEntries(2, seedCmd, noopUpdCmd, deltaUpdCmd, delFoundCmd, delMissCmd, bigCmd)
	var completions raftmodel.NormalApplyBatchCompletions
	applied, _, err := fixture.machine.ApplyNormalBatchWithCompletions(
		entries, normalBatchWitnesses(entries), &completions,
	)
	if err != nil || applied != 6 {
		t.Fatalf("ApplyNormalBatchWithCompletions = %d, %v", applied, err)
	}

	wantOne := func(idx int, want string) {
		t.Helper()
		frame, ok := completions.ReturnDocs(idx)
		if !ok {
			t.Fatalf("entry %d missing ReturnDocs frame", idx)
		}
		var got [][]byte
		if !raftmodel.ForEachReturnDoc(frame, func(_ uint16, _ uint32, doc []byte) bool {
			got = append(got, doc)
			return true
		}) || len(got) != 1 || string(got[0]) != want {
			t.Fatalf("entry %d ReturnDocs = %q, want %q", idx, got, want)
		}
	}

	if _, has := completions.ReturnDocs(0); has {
		t.Fatal("non-RETURNING seed must not emit ReturnDocs")
	}
	wantOne(1, `{"id":"k1","n":10}`)
	wantOne(2, `{"id":"k1","n":15}`)
	wantOne(3, `{"id":"k1","n":15}`)
	if _, has := completions.ReturnDocs(4); has {
		t.Fatal("missing-row DELETE must not emit ReturnDocs")
	}
	if _, has := completions.ReturnDocs(5); has {
		t.Fatal("oversized (>4 KiB) ReturnDoc must be omitted cleanly")
	}
}
