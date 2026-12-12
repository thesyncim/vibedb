package replicatedstate

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
)

func makeDirectSingleTargetTxCommand(
	t *testing.T,
	binding Binding,
	txID distributedtxn.ID,
	rev uint64,
	key, value []byte,
) []byte {
	t.Helper()
	batches := []replication.RelationMutationBatch{{
		Relation: 1,
		Mutations: []replication.Mutation{{
			Kind:  replication.MutationPut,
			Key:   key,
			Value: value,
		}},
	}}
	digest, err := replication.TransactionMutationDigest(batches)
	if err != nil {
		t.Fatal(err)
	}
	return transactionCompletionCommand(t, binding,
		distributedtxn.ReplicatedCommand{
			Role:             distributedtxn.ReplicatedRoleTarget,
			Operation:        distributedtxn.ReplicatedApplySingleTarget,
			ID:               txID,
			ExpectedRevision: rev,
			PayloadKind:      distributedtxn.ReplicatedPayloadTargetStage,
			Target: distributedtxn.TransactionTargetStage{
				CoordinatorGroup:            distributedtxn.ID(binding.GroupID),
				CoordinatorShardIncarnation: distributedtxn.ID(binding.ShardIncarnation),
				CoordinatorAllocation:       binding.AllocationGeneration,
				BucketBits:                  8,
				IntentScopes:                []distributedtxn.IntentScope{{Start: 0, End: 1}},
				MutationDigest:              digest,
			},
		}, batches,
	)
}

// TestTransactionControlReadDoesNotPoisonSessionScratch reproduces the
// deterministic RF3 crash where reading a TransactionControl row through
// commandPlanScratch polluted scratch.decodeRead, causing subsequent sessionAt
// or sessionSlotAt calls (in the same ApplyNormalBatch, across pooled
// normalBatchWorkspace reuse between Raft groups, or in AdmitCommandAt) to
// enter fixed-decode copy mode against an unallocated or smaller sessionRead /
// slotRead buffer and fail with ErrSessionCorrupt.
func TestTransactionControlReadDoesNotPoisonSessionScratch(t *testing.T) {
	t.Run("same-batch-tx-then-session-and-slot-read", func(t *testing.T) {
		fixture := newNormalBatchFixtureWithSystemDocuments(t, MaxDistinctMutations, 8, 64)
		if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
			t.Fatal(err)
		}

		// Seed one existing direct transaction (rev 1) and two sessions (short
		// and long tenant names). applySessionOpen occupies ClientSequence=1, so
		// the first ordinary command on each session uses ClientSequence=2.
		txID := transactionCodecID(0x41)
		seedTx := makeDirectSingleTargetTxCommand(
			t, fixture.binding, txID, 1,
			[]byte{0, 't', 'x', 1, 0xff}, []byte(`{"tx":1}`),
		)
		if _, err := fixture.machine.ApplyNormal(normalMeta(2), seedTx); err != nil {
			t.Fatalf("seed tx apply: %v", err)
		}

		protoShort := commandValue(fixture.binding, 1)
		protoShort.Tenant = []byte("a")
		protoShort.ClientID = id128(0x51)
		protoShort.ClientEpoch = 3
		applySessionOpen(t, fixture.machine, 3, protoShort)

		protoLong := commandValue(fixture.binding, 1)
		protoLong.Tenant = bytes.Repeat([]byte("long-tenant-"), 6)
		protoLong.ClientID = id128(0x52)
		protoLong.ClientEpoch = 4
		applySessionOpen(t, fixture.machine, 4, protoLong)

		shortSeq2 := protoShort
		shortSeq2.ClientSequence = 2
		shortSeq2.Batches[0].Mutations = []replication.Mutation{{
			Kind:  replication.MutationPut,
			Key:   []byte{0, 's', 2, 0xff},
			Value: []byte(`{"s":2}`),
		}}
		shortSeq2Bytes := encodeCommand(t, shortSeq2)
		if _, err := fixture.machine.ApplyNormal(normalMeta(5), shortSeq2Bytes); err != nil {
			t.Fatalf("seed short seq 2: %v", err)
		}

		// Apply a single ApplyNormalBatch starting with a direct transaction
		// (revision 2 hits the existing TransactionControl record), followed by:
		//  - an exact replay of shortSeq2 (reads both session header and slot),
		//  - a command on protoLong (longer tenant than protoShort's session record).
		txRev2 := makeDirectSingleTargetTxCommand(
			t, fixture.binding, txID, 2,
			[]byte{0, 't', 'x', 1, 0xff}, []byte(`{"tx":2}`),
		)
		longKey := []byte{0, 'l', 2, 0xff}
		longVal := []byte(`{"l":2}`)
		longSeq2 := protoLong
		longSeq2.ClientSequence = 2
		longSeq2.Batches[0].Mutations = []replication.Mutation{{
			Kind:  replication.MutationPut,
			Key:   longKey,
			Value: longVal,
		}}
		longSeq2Bytes := encodeCommand(t, longSeq2)

		entries := normalBatchEntries(6, txRev2, shortSeq2Bytes, longSeq2Bytes)
		var completions raftmodel.NormalApplyBatchCompletions
		applied, _, err := fixture.machine.ApplyNormalBatchWithCompletions(
			entries, normalBatchWitnesses(entries), &completions,
		)
		if err != nil {
			t.Fatalf("ApplyNormalBatchWithCompletions(tx + session replay + long-tenant session) = %v", err)
		}
		if applied != len(entries) {
			t.Fatalf("applied = %d, want %d", applied, len(entries))
		}
		got, found, err := fixture.user.Collection.AppendRaw(nil, longKey)
		if err != nil || !found || !bytes.Equal(got, longVal) {
			t.Fatalf("long-tenant row = (%q, %v, %v), want (%q, true, nil)", got, found, err, longVal)
		}
	})

	t.Run("pooled-workspace-cross-group-tx-then-session", func(t *testing.T) {
		// Machine A mimics a data table group executing direct single-target
		// transactions; Machine B mimics the catalog group executing session
		// commands on the same vibedb-shard process sharing normalBatchWorkspacePool.
		dataFix := newNormalBatchFixtureWithSystemDocuments(t, MaxDistinctMutations, 8, 64)
		if _, err := dataFix.machine.InstallSnapshot(dataFix.bootstrap); err != nil {
			t.Fatal(err)
		}
		catalogFix := newNormalBatchFixtureWithSystemDocuments(t, MaxDistinctMutations, 8, 64)
		if _, err := catalogFix.machine.InstallSnapshot(catalogFix.bootstrap); err != nil {
			t.Fatal(err)
		}

		catProto := commandValue(catalogFix.binding, 1)
		catProto.Tenant = []byte("catalog-control-plane-tenant")
		catProto.ClientID = id128(0x61)
		catProto.ClientEpoch = 2
		applySessionOpen(t, catalogFix.machine, 2, catProto)

		// Seed rev 1 and apply rev 2..5 via ApplyNormalBatchWithCompletions BEFORE
		// catalogFix runs any ApplyNormalBatch, so pooled workspaces have a
		// populated transaction control read buffer while sessionRead/slotRead
		// still have zero capacity.
		txID := transactionCodecID(0x62)
		txRev1 := makeDirectSingleTargetTxCommand(
			t, dataFix.binding, txID, 1,
			[]byte{0, 'd', 1, 0xff}, []byte(`{"w":1}`),
		)
		if _, err := dataFix.machine.ApplyNormal(normalMeta(2), txRev1); err != nil {
			t.Fatalf("seed data tx rev 1: %v", err)
		}
		dataNext := uint64(3)
		for rev := uint64(2); rev <= 5; rev++ {
			txCmd := makeDirectSingleTargetTxCommand(
				t, dataFix.binding, txID, rev,
				[]byte{0, 'd', byte(rev), 0xff}, []byte(`{"w":2}`),
			)
			txEntries := normalBatchEntries(dataNext, txCmd)
			var completions raftmodel.NormalApplyBatchCompletions
			if applied, _, err := dataFix.machine.ApplyNormalBatchWithCompletions(
				txEntries, normalBatchWitnesses(txEntries), &completions,
			); err != nil || applied != 1 {
				t.Fatalf("rev %d data tx batch = (%d, %v)", rev, applied, err)
			}
			dataNext++
		}

		catNext := uint64(3)
		for seq := uint64(2); seq <= 5; seq++ {
			catKey := []byte{0, 'c', byte(seq), 0xff}
			catVal := []byte(`{"cat":1}`)
			catCmd := catProto
			catCmd.ClientSequence = seq
			catCmd.Batches[0].Mutations = []replication.Mutation{{
				Kind:  replication.MutationPut,
				Key:   catKey,
				Value: catVal,
			}}
			catBytes := encodeCommand(t, catCmd)
			catEntries := normalBatchEntries(catNext, catBytes)
			if applied, _, err := catalogFix.machine.ApplyNormalBatch(
				catEntries, normalBatchWitnesses(catEntries),
			); err != nil || applied != 1 {
				t.Fatalf("seq %d catalog session batch = (%d, %v)", seq, applied, err)
			}
			got, found, err := catalogFix.user.Collection.AppendRaw(nil, catKey)
			if err != nil || !found || !bytes.Equal(got, catVal) {
				t.Fatalf("seq %d catalog row = (%q, %v, %v), want (%q, true, nil)", seq, got, found, err, catVal)
			}
			catNext++
		}
	})

	t.Run("admit-command-tx-then-session", func(t *testing.T) {
		fixture := newNormalBatchFixtureWithSystemDocuments(t, MaxDistinctMutations, 8, 64)
		if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
			t.Fatal(err)
		}

		txID := transactionCodecID(0x71)
		seedTx := makeDirectSingleTargetTxCommand(
			t, fixture.binding, txID, 1,
			[]byte{0, 'a', 1, 0xff}, []byte(`{"a":1}`),
		)
		if _, err := fixture.machine.ApplyNormal(normalMeta(2), seedTx); err != nil {
			t.Fatalf("seed tx: %v", err)
		}

		proto := commandValue(fixture.binding, 1)
		proto.Tenant = []byte("admit-session-tenant")
		proto.ClientID = id128(0x72)
		proto.ClientEpoch = 3
		applySessionOpen(t, fixture.machine, 3, proto)

		// Admit a revision-2 transaction first (populates Machine.commandPlanScratch
		// transaction control read buffer), then admit a session command on the
		// same Machine before any sessionRead capacity exists in commandPlanScratch.
		txRev2 := makeDirectSingleTargetTxCommand(
			t, fixture.binding, txID, 2,
			[]byte{0, 'a', 1, 0xff}, []byte(`{"a":2}`),
		)
		clock := hlc.Timestamp{WallTime: 1000, Logical: 1}
		if err := fixture.machine.AdmitCommandAt(txRev2, clock); err != nil {
			t.Fatalf("AdmitCommandAt(tx): %v", err)
		}

		sessCmd := proto
		sessCmd.ClientSequence = 2
		sessCmd.Batches[0].Mutations = []replication.Mutation{{
			Kind:  replication.MutationPut,
			Key:   []byte{0, 'b', 2, 0xff},
			Value: []byte(`{"b":2}`),
		}}
		if err := fixture.machine.AdmitCommandAt(encodeCommand(t, sessCmd), clock); err != nil {
			t.Fatalf("AdmitCommandAt(session after tx): %v", err)
		}
	})
}
