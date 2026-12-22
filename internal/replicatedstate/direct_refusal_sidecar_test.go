package replicatedstate

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
)

type detailedRefusalTestValidator struct{}

func (detailedRefusalTestValidator) ValidatePut(key, value []byte) MutationValidation {
	if bytes.Contains(value, []byte(`"bad":1`)) {
		return MutationValidationType
	}
	return MutationValidationAccept
}

func (detailedRefusalTestValidator) ValidateDelete(key, value []byte, found bool) MutationValidation {
	return MutationValidationAccept
}

func (detailedRefusalTestValidator) ValidatePutDetailed(
	key, value []byte, _ *hlc.StatementTimes, refusal *MutationRefusal,
) MutationValidation {
	if bytes.Contains(value, []byte(`"bad":1`)) {
		refusal.SQLState = SQLStateCheckViolation
		refusal.SetDetailString("positive_n")
		return MutationValidationType
	}
	if bytes.Contains(value, []byte(`"missing":1`)) {
		refusal.SQLState = SQLStateNotNullViolation
		refusal.SetDetailString("name")
		return MutationValidationNotNull
	}
	return MutationValidationAccept
}

func TestDirectTransactionRefusalSidecar(t *testing.T) {
	fixture := newNormalBatchFixtureWithSystemDocuments(t, 32, 8, 32)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	fixture.machine.relations[0].target.Validator = detailedRefusalTestValidator{}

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

	okCmd := makeCmd(1, []replication.Mutation{
		{Kind: replication.MutationPutAbsent, Key: []byte("k0"), Value: []byte(`{"id":"k0"}`)},
	})
	checkFailCmd := makeCmd(2, []replication.Mutation{
		{Kind: replication.MutationPutAbsent, Key: []byte("k1"), Value: []byte(`{"id":"k1"}`)},
		{Kind: replication.MutationPutAbsent, Key: []byte("k2"), Value: []byte(`{"id":"k2","bad":1}`)},
		{Kind: replication.MutationPutAbsent, Key: []byte("k3"), Value: []byte(`{"id":"k3","missing":1}`)},
	})
	notNullFailCmd := makeCmd(3, []replication.Mutation{
		{Kind: replication.MutationPutAbsent, Key: []byte("k4"), Value: []byte(`{"id":"k4","missing":1}`)},
	})

	entries := normalBatchEntries(2, okCmd, checkFailCmd, notNullFailCmd)
	var completions raftmodel.NormalApplyBatchCompletions
	applied, _, err := fixture.machine.ApplyNormalBatchWithCompletions(
		entries, normalBatchWitnesses(entries), &completions,
	)
	if err != nil || applied != 3 {
		t.Fatalf("ApplyNormalBatchWithCompletions = %d, %v", applied, err)
	}
	if _, has := completions.Refusal(0); has {
		t.Fatal("applied direct transaction must not emit a refusal sidecar")
	}

	rawCheck, ok := completions.Refusal(1)
	if !ok {
		t.Fatal("missing refusal sidecar for CHECK failure")
	}
	checkRefusal, err := OpenMutationRefusal(rawCheck)
	if err != nil {
		t.Fatalf("OpenMutationRefusal(check): %v", err)
	}
	if checkRefusal.Relation != 1 || checkRefusal.RowIndex != 1 ||
		checkRefusal.Code != ResultTypeViolation ||
		checkRefusal.SQLState != SQLStateCheckViolation ||
		checkRefusal.DetailString() != "positive_n" {
		t.Fatalf("check refusal = %+v detail=%q", checkRefusal, checkRefusal.DetailString())
	}

	rawNull, ok := completions.Refusal(2)
	if !ok {
		t.Fatal("missing refusal sidecar for NOT NULL failure")
	}
	nullRefusal, err := OpenMutationRefusal(rawNull)
	if err != nil {
		t.Fatalf("OpenMutationRefusal(not null): %v", err)
	}
	if nullRefusal.Relation != 1 || nullRefusal.RowIndex != 0 ||
		nullRefusal.Code != ResultNotNullViolation ||
		nullRefusal.SQLState != SQLStateNotNullViolation ||
		nullRefusal.DetailString() != "name" {
		t.Fatalf("not null refusal = %+v detail=%q", nullRefusal, nullRefusal.DetailString())
	}
}
