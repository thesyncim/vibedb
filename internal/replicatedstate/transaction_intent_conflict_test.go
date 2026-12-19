package replicatedstate

import (
	"crypto/sha256"
	"errors"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
)

// applyTransactionCommandCode applies one transaction command and returns
// the completion the proposer settles from durable lookup, whatever its
// code. A lookup error is returned as-is: it is what the proposer sees.
func applyTransactionCommandCode(
	t testing.TB,
	machine *Machine,
	index uint64,
	command []byte,
) (uint32, TransactionCompletionResult, error) {
	t.Helper()
	if err := machine.AdmitCommand(command); err != nil {
		t.Fatalf("admit transaction at %d: %v", index, err)
	}
	return applyProposedTransactionCommandCode(t, machine, index, command)
}

// applyProposedTransactionCommandCode applies an entry already in the log,
// skipping leader admission: a follower, or an entry proposed before a
// state change that admission would now refuse.
func applyProposedTransactionCommandCode(
	t testing.TB,
	machine *Machine,
	index uint64,
	command []byte,
) (uint32, TransactionCompletionResult, error) {
	t.Helper()
	if _, err := machine.ApplyNormal(normalMeta(index), command); err != nil {
		t.Fatalf("apply transaction at %d: %v", index, err)
	}
	lookup, err := machine.LookupCompletion(command)
	if err != nil {
		return 0, TransactionCompletionResult{}, err
	}
	completion, err := replication.OpenCompletion(lookup.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	result, err := OpenTransactionCompletionResult(completion.ResultCode, completion.InlineResult)
	if err != nil {
		t.Fatal(err)
	}
	return completion.ResultCode, result, nil
}

func fusedBeginControl(
	t testing.TB,
	fixture relationBundleFixture,
	id distributedtxn.ID,
	batches []replication.RelationMutationBatch,
) distributedtxn.ReplicatedCommand {
	t.Helper()
	digest, err := replication.TransactionMutationDigest(batches)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := distributedtxn.AppendCoordinator(nil, distributedtxn.CoordinatorRecord{
		ID: id, State: distributedtxn.CoordinatorStaging, Revision: 1,
		CatalogGeneration: fixture.binding.SchemaGeneration, RecoveryDeadline: 1,
		Targets: []distributedtxn.TransactionTargetRef{{
			Distribution:         []byte(fixture.binding.Distribution),
			Shard:                []byte(fixture.binding.Shard),
			RoutingVersion:       fixture.binding.RoutingVersion,
			AllocationGeneration: fixture.binding.AllocationGeneration,
			OwnershipEpoch:       fixture.binding.OwnershipEpoch,
			AuthorityWitness:     transactionRouteAuthorityWitness(fixture.binding, fixture.machine.manifestDigest),
			MutationDigest:       digest, State: distributedtxn.TargetStaged,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return distributedtxn.ReplicatedCommand{
		Role:        distributedtxn.ReplicatedRoleCoordinator,
		Operation:   distributedtxn.ReplicatedBeginPrepareCoordinator,
		ID:          id,
		PayloadKind: distributedtxn.ReplicatedPayloadCoordinator,
		Payload:     payload,
		Target: distributedtxn.TransactionTargetStage{
			CoordinatorGroup:            distributedtxn.ID(fixture.binding.GroupID),
			CoordinatorShardIncarnation: distributedtxn.ID(fixture.binding.ShardIncarnation),
			CoordinatorAllocation:       fixture.binding.AllocationGeneration,
			BucketBits:                  8,
			IntentScopes:                []distributedtxn.IntentScope{{Start: 0, End: 256}},
			MutationDigest:              digest,
		},
	}
}

func intentConflictPutBatches(key []byte, document string) []replication.RelationMutationBatch {
	return []replication.RelationMutationBatch{{
		Relation: 1,
		Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: key, Value: []byte(document),
		}},
	}}
}

func transactionControlFound(
	t testing.TB,
	fixture relationBundleFixture,
	role distributedtxn.ReplicatedRole,
	id distributedtxn.ID,
) (TransactionControlView, bool) {
	t.Helper()
	key, err := TransactionControlStorageKey(role, id)
	if err != nil {
		t.Fatal(err)
	}
	raw, found, err := fixture.system.Table.AppendRaw(nil, key[:])
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		return TransactionControlView{}, false
	}
	view, err := OpenTransactionControl(raw)
	if err != nil {
		t.Fatal(err)
	}
	return view, true
}

// assertRejectedVote checks the compact released witness a rejected fused
// vote retains: no intent, no payload, and the normalized conflict result.
func assertRejectedVote(t testing.TB, fixture relationBundleFixture, id distributedtxn.ID) {
	t.Helper()
	vote, found := transactionControlFound(t, fixture, distributedtxn.ReplicatedRoleTarget, id)
	if !found || vote.State != uint8(distributedtxn.TargetReleased) || vote.Revision != 3 ||
		vote.PrepareResultCode != ResultIndexConflict ||
		vote.ResidentMutationBytes != 0 || vote.ResidentIntentBytes != 0 {
		t.Fatalf("rejected vote found=%v control=%+v", found, vote.TransactionControl)
	}
}

func fusedPrepareCommand(
	t testing.TB,
	fixture relationBundleFixture,
	id distributedtxn.ID,
	batches []replication.RelationMutationBatch,
) []byte {
	t.Helper()
	return transactionCompletionCommand(t, fixture.binding, fusedTargetControl(
		t, fixture, id, distributedtxn.ReplicatedStagePrepareTarget, 0, batches,
	), batches)
}

func fusedFinishCommand(
	t testing.TB,
	fixture relationBundleFixture,
	id distributedtxn.ID,
	operation distributedtxn.ReplicatedOperation,
) []byte {
	t.Helper()
	return transactionCompletionCommand(t, fixture.binding, fusedTargetControl(
		t, fixture, id, operation, 2, nil,
	), nil)
}

func assertKeyIntentHeld(t testing.TB, machine *Machine, key []byte, want bool) {
	t.Helper()
	_, err := machine.PointReadInto(1, key, 1, machine.relations[0].target.Limits.MaxDocumentBytes, nil)
	if held := errors.Is(err, ErrTransactionIntentActive); held != want {
		t.Fatalf("intent on %q held=%v want %v (err=%v)", key, held, want, err)
	}
}

// TestTransactionFusedPrepareMeetingForeignIntentVotesNo shows that a fused
// prepare meeting another transaction's intent is a durable rejected vote,
// exactly like a failed condition: the loser retains only its compact
// witness, the holder's intent is untouched, and the vote stays definite
// after the holder releases.
func TestTransactionFusedPrepareMeetingForeignIntentVotesNo(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	key := []byte("intent-collision")
	holder := transactionCodecID(201)
	loser := transactionCodecID(202)
	applyTransactionCommand(t, fixture.machine, 3, fusedPrepareCommand(
		t, fixture, holder, intentConflictPutBatches(key, `{"email":"holder@example.com"}`),
	))
	before := fixture.machine.state

	loserPrepare := fusedPrepareCommand(
		t, fixture, loser, intentConflictPutBatches(key, `{"email":"loser@example.com"}`),
	)
	code, result, err := applyTransactionCommandCode(t, fixture.machine, 4, loserPrepare)
	if err != nil || code != ResultIndexConflict || result.Revision != 3 || result.AffectedRowsValid {
		t.Fatalf("foreign-intent prepare completion=%d %+v err=%v", code, result, err)
	}
	assertRejectedVote(t, fixture, loser)
	after := fixture.machine.state
	if after.TransactionControlCount != before.TransactionControlCount+1 ||
		after.ActiveTransactionCount != before.ActiveTransactionCount ||
		after.TransactionIntentRows != before.TransactionIntentRows ||
		after.TransactionPayloadRows != before.TransactionPayloadRows {
		t.Fatalf("foreign-intent vote accounting: before=%+v after=%+v", before, after)
	}
	assertKeyIntentHeld(t, fixture.machine, key, true)

	applyTransactionCommand(t, fixture.machine, 5,
		fusedFinishCommand(t, fixture, holder, distributedtxn.ReplicatedAbortReleaseTarget))
	code, result, err = applyTransactionCommandCode(t, fixture.machine, 6, loserPrepare)
	if err != nil || code != ResultIndexConflict || result.Revision != 3 {
		t.Fatalf("re-proposed vote after release=%d %+v err=%v", code, result, err)
	}
	assertRejectedVote(t, fixture, loser)
	if fixture.machine.state.TransactionIntentRows != 0 || fixture.machine.state.ActiveTransactionCount != 0 {
		t.Fatalf("held intents after both settled: %+v", fixture.machine.state)
	}
	// The ledger runner's abort branch fences and releases the rejected target;
	// both settle as the control-CAS loss it already accepts on that branch.
	fence := transactionTargetAbortFenceCommand(t, fixture, loser, fusedTargetControl(
		t, fixture, loser, distributedtxn.ReplicatedStagePrepareTarget, 0,
		intentConflictPutBatches(key, `{"email":"loser@example.com"}`),
	).Target.MutationDigest, 0)
	if code, _, err := applyTransactionCommandCode(t, fixture.machine, 7, fence); err != nil ||
		code != ResultTransactionConflict {
		t.Fatalf("abort fence over rejected vote=%d err=%v", code, err)
	}
	release := fusedFinishCommand(t, fixture, loser, distributedtxn.ReplicatedAbortReleaseTarget)
	if code, _, err := applyTransactionCommandCode(t, fixture.machine, 8, release); err != nil ||
		code != ResultTransactionConflict {
		t.Fatalf("abort release over rejected vote=%d err=%v", code, err)
	}
}

// A fused begin creates two controls in one entry, so a group's first
// entries can each add two; back-to-back begins right after bootstrap admit
// and apply, and the state survives a reopen.
func TestTransactionFusedBeginsInConsecutiveFirstEntries(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	for index, key := range []string{"first-begin", "second-begin"} {
		batches := intentConflictPutBatches([]byte(key), `{"email":"`+key+`@example.com"}`)
		begin := transactionCompletionCommand(
			t, fixture.binding, fusedBeginControl(t, fixture, transactionCodecID(byte(205+index)), batches), batches,
		)
		if code, _, err := applyTransactionCommandCode(t, fixture.machine, uint64(3+index), begin); err != nil ||
			code != ResultApplied {
			t.Fatalf("begin at %d = %d, %v", 3+index, code, err)
		}
	}
	if fixture.machine.state.TransactionControlCount != 4 || fixture.machine.state.Applied != 4 {
		t.Fatalf("controls=%d applied=%d", fixture.machine.state.TransactionControlCount, fixture.machine.state.Applied)
	}
	reopened := reopenRelationBundleFixture(t, fixture)
	if reopened.state.TransactionControlCount != 4 {
		t.Fatalf("reopened controls=%d", reopened.state.TransactionControlCount)
	}
}

// TestTransactionFusedBeginMeetingForeignIntentVotesNo shows the same vote
// for the coordinator's fused begin: the coordinator is staged with the
// rejected local vote, so its owner aborts deterministically.
func TestTransactionFusedBeginMeetingForeignIntentVotesNo(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	key := []byte("intent-collision-begin")
	holder := transactionCodecID(203)
	loser := transactionCodecID(204)
	applyTransactionCommand(t, fixture.machine, 3, fusedPrepareCommand(
		t, fixture, holder, intentConflictPutBatches(key, `{"email":"holder@example.com"}`),
	))
	loserBatches := intentConflictPutBatches(key, `{"email":"loser@example.com"}`)
	begin := transactionCompletionCommand(
		t, fixture.binding, fusedBeginControl(t, fixture, loser, loserBatches), loserBatches,
	)
	code, result, err := applyTransactionCommandCode(t, fixture.machine, 4, begin)
	if err != nil || code != ResultIndexConflict || result.Role != distributedtxn.ReplicatedRoleCoordinator {
		t.Fatalf("foreign-intent begin completion=%d %+v err=%v", code, result, err)
	}
	coordinator, found := transactionControlFound(t, fixture, distributedtxn.ReplicatedRoleCoordinator, loser)
	if !found || coordinator.State != uint8(distributedtxn.CoordinatorStaging) ||
		coordinator.PrepareResultCode != ResultIndexConflict {
		t.Fatalf("coordinator found=%v control=%+v", found, coordinator.TransactionControl)
	}
	assertRejectedVote(t, fixture, loser)
	if fixture.machine.state.TransactionControlCount != 3 ||
		fixture.machine.state.ActiveTransactionCount != 2 ||
		fixture.machine.state.TransactionIntentRows != 1 {
		t.Fatalf("foreign-intent begin accounting=%+v", fixture.machine.state)
	}
	applyTransactionCommand(t, fixture.machine, 5, transactionCompletionCommand(
		t, fixture.binding, distributedtxn.ReplicatedCommand{
			Role:      distributedtxn.ReplicatedRoleCoordinator,
			Operation: distributedtxn.ReplicatedAbortCoordinator, ID: loser,
			ExpectedRevision: 1, PayloadKind: distributedtxn.ReplicatedPayloadNone,
		}, nil))
}

func seedRelationDocument(t testing.TB, fixture relationBundleFixture, index, sequence uint64, key []byte, document string) []byte {
	t.Helper()
	seed := fixture.command(t, sequence, replication.RelationMutationBatch{
		Relation: 1, Mutations: []replication.Mutation{{Kind: replication.MutationPut, Key: key, Value: []byte(document)}},
	})
	if _, err := fixture.machine.ApplyNormal(normalMeta(index), seed); err != nil {
		t.Fatal(err)
	}
	raw, found, err := fixture.base.Table.AppendRaw(nil, key)
	if err != nil || !found {
		t.Fatalf("seeded %q found=%v err=%v", key, found, err)
	}
	return raw
}

func checkDigestEqual(key, current []byte) replication.Mutation {
	return replication.Mutation{
		Kind: replication.MutationCheckDigestEqual, Key: key,
		ExpectedValueLength: uint64(len(current)), ExpectedValueDigest: sha256.Sum256(current),
	}
}

func checkAbsent(key []byte) replication.Mutation {
	return replication.Mutation{Kind: replication.MutationCheckAbsent, Key: key}
}

type checkKindFixture struct {
	relationBundleFixture
	present, presentRaw, absent, written []byte
}

func newCheckKindFixture(t testing.TB) checkKindFixture {
	t.Helper()
	fixture := checkKindFixture{relationBundleFixture: newRelationBundleFixture(t, true),
		present: []byte("check-present"), absent: []byte("check-absent"), written: []byte("check-written")}
	fixture.presentRaw = seedRelationDocument(t, fixture.relationBundleFixture, 3, 1,
		fixture.present, `{"email":"present@example.com"}`)
	return fixture
}

func (fixture checkKindFixture) passingBatches() []replication.RelationMutationBatch {
	return []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{
		checkDigestEqual(fixture.present, fixture.presentRaw),
		checkAbsent(fixture.absent),
		{Kind: replication.MutationPut, Key: fixture.written, Value: []byte(`{"email":"written@example.com"}`)},
	}}}
}

// TestTransactionCheckKindsHoldIntentsAndChangeNoRow drives passing checks
// through prepare and both finishes: each check takes an intent until the
// decision, contributes no row and no affected-row count, and releases with
// the rest of the transaction.
func TestTransactionCheckKindsHoldIntentsAndChangeNoRow(t *testing.T) {
	for _, commit := range []bool{true, false} {
		name := "abort"
		if commit {
			name = "commit"
		}
		t.Run(name, func(t *testing.T) {
			fixture := newCheckKindFixture(t)
			id := transactionCodecID(210)
			result := applyTransactionCommand(t, fixture.machine, 4,
				fusedPrepareCommand(t, fixture.relationBundleFixture, id, fixture.passingBatches()))
			if result.Revision != 2 || fixture.machine.state.TransactionIntentRows != 3 {
				t.Fatalf("check prepare result=%+v state=%+v", result, fixture.machine.state)
			}
			for _, key := range [][]byte{fixture.present, fixture.absent, fixture.written} {
				assertKeyIntentHeld(t, fixture.machine, key, true)
			}
			// A plain write to a key held only by a check is refused while the
			// intent stands, as is a competing fused prepare.
			blocked := fixture.command(t, 2, replication.RelationMutationBatch{Relation: 1,
				Mutations: []replication.Mutation{{Kind: replication.MutationPut, Key: fixture.absent,
					Value: []byte(`{"email":"sneak@example.com"}`)}}})
			if _, err := fixture.machine.ApplyNormal(normalMeta(5), blocked); err != nil {
				t.Fatal(err)
			}
			if completion, _, _ := openMutationCompletion(t, fixture.machine, blocked); completion.ResultCode != ResultIntentBusy {
				t.Fatalf("plain write under a check intent result=%d", completion.ResultCode)
			}
			competitor := transactionCodecID(211)
			code, _, err := applyTransactionCommandCode(t, fixture.machine, 6, fusedPrepareCommand(
				t, fixture.relationBundleFixture, competitor,
				intentConflictPutBatches(fixture.present, `{"email":"changed@example.com"}`)))
			if err != nil || code != ResultIndexConflict {
				t.Fatalf("competing prepare over a check intent=%d err=%v", code, err)
			}
			operation := distributedtxn.ReplicatedAbortReleaseTarget
			if commit {
				operation = distributedtxn.ReplicatedApplyReleaseTarget
			}
			finish := applyTransactionCommand(t, fixture.machine, 7,
				fusedFinishCommand(t, fixture.relationBundleFixture, id, operation))
			if commit != finish.AffectedRowsValid || commit && finish.AffectedRows != 1 {
				t.Fatalf("finish result=%+v", finish)
			}
			if fixture.machine.state.TransactionIntentRows != 0 || fixture.machine.state.ActiveTransactionCount != 0 {
				t.Fatalf("intents after finish: %+v", fixture.machine.state)
			}
			for _, key := range [][]byte{fixture.present, fixture.absent, fixture.written} {
				assertKeyIntentHeld(t, fixture.machine, key, false)
			}
			raw, found, err := fixture.base.Table.AppendRaw(nil, fixture.present)
			if err != nil || !found || string(raw) != string(fixture.presentRaw) {
				t.Fatalf("checked row changed: %q found=%v err=%v", raw, found, err)
			}
			if _, found, err = fixture.base.Table.AppendRaw(nil, fixture.absent); err != nil || found {
				t.Fatalf("absence-checked row found=%v err=%v", found, err)
			}
			if _, found, err = fixture.base.Table.AppendRaw(nil, fixture.written); err != nil || found != commit {
				t.Fatalf("written row found=%v err=%v", found, err)
			}
		})
	}
}

// TestTransactionCheckOnlyBatchAppliesZeroRows takes a transaction made only
// of checks through prepare and apply-release.
func TestTransactionCheckOnlyBatchAppliesZeroRows(t *testing.T) {
	fixture := newCheckKindFixture(t)
	id := transactionCodecID(212)
	batches := []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{
		checkDigestEqual(fixture.present, fixture.presentRaw), checkAbsent(fixture.absent),
	}}}
	applyTransactionCommand(t, fixture.machine, 4, fusedPrepareCommand(t, fixture.relationBundleFixture, id, batches))
	chain := fixture.machine.state.DataChainDigest
	finish := applyTransactionCommand(t, fixture.machine, 5,
		fusedFinishCommand(t, fixture.relationBundleFixture, id, distributedtxn.ReplicatedApplyReleaseTarget))
	if !finish.AffectedRowsValid || finish.AffectedRows != 0 || finish.Revision != 4 {
		t.Fatalf("check-only finish=%+v", finish)
	}
	if fixture.machine.state.DataChainDigest != chain || fixture.machine.state.TransactionIntentRows != 0 {
		t.Fatalf("check-only finish changed data or kept intents: %+v", fixture.machine.state)
	}
}

// TestTransactionFailedCheckIsRejectedVote covers each failing assertion,
// and a check folded with another mutation of the same key.
func TestTransactionFailedCheckIsRejectedVote(t *testing.T) {
	for name, mutations := range map[string]func(checkKindFixture) []replication.Mutation{
		"absent check over present row": func(f checkKindFixture) []replication.Mutation {
			return []replication.Mutation{checkAbsent(f.present)}
		},
		"digest check over absent row": func(f checkKindFixture) []replication.Mutation {
			return []replication.Mutation{checkDigestEqual(f.absent, f.presentRaw)}
		},
		"digest check over changed row": func(f checkKindFixture) []replication.Mutation {
			return []replication.Mutation{checkDigestEqual(f.present, append([]byte(nil), `{"email":"stale@example.com"}`...))}
		},
		"check folded with a write": func(f checkKindFixture) []replication.Mutation {
			return []replication.Mutation{checkAbsent(f.written),
				{Kind: replication.MutationPut, Key: f.written, Value: []byte(`{"email":"w@example.com"}`)}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			fixture := newCheckKindFixture(t)
			id := transactionCodecID(213)
			batches := []replication.RelationMutationBatch{{Relation: 1, Mutations: mutations(fixture)}}
			code, result, err := applyTransactionCommandCode(t, fixture.machine, 4,
				fusedPrepareCommand(t, fixture.relationBundleFixture, id, batches))
			if err != nil || code != ResultIndexConflict || result.Revision != 3 {
				t.Fatalf("failed check completion=%d %+v err=%v", code, result, err)
			}
			assertRejectedVote(t, fixture.relationBundleFixture, id)
			if fixture.machine.state.TransactionIntentRows != 0 {
				t.Fatalf("rejected check kept intents: %+v", fixture.machine.state)
			}
		})
	}
}

// TestTransactionCheckReplayIsDeterministicAcrossReopen applies the same
// check-carrying history to two replicas, checkpointing and reopening one
// while its check intents are held, and requires identical state and
// completions at every step.
func TestTransactionCheckReplayIsDeterministicAcrossReopen(t *testing.T) {
	left, right := newCheckKindFixture(t), newCheckKindFixture(t)
	id, rejected := transactionCodecID(214), transactionCodecID(215)
	steps := func(fixture checkKindFixture) [][]byte {
		return [][]byte{
			fusedPrepareCommand(t, fixture.relationBundleFixture, id, fixture.passingBatches()),
			fusedPrepareCommand(t, fixture.relationBundleFixture, rejected, []replication.RelationMutationBatch{{
				Relation: 1, Mutations: []replication.Mutation{checkAbsent(fixture.absent)}}}),
			fusedFinishCommand(t, fixture.relationBundleFixture, id, distributedtxn.ReplicatedApplyReleaseTarget),
		}
	}
	leftSteps, rightSteps := steps(left), steps(right)
	leftMachine, rightMachine := left.machine, right.machine
	for index := range leftSteps {
		if index == 1 {
			// Cut a snapshot artifact while the check intents are held, then
			// reopen from the checkpoint and continue on the reopened replica.
			snapshot, err := rightMachine.Snapshot()
			if err != nil {
				t.Fatalf("snapshot with check intents held: %v", err)
			}
			if err := snapshot.Close(); err != nil {
				t.Fatal(err)
			}
			rightMachine = reopenRelationBundleFixture(t, right.relationBundleFixture)
			if uint64(len(rightMachine.transactionIntents)) != rightMachine.state.TransactionIntentRows ||
				rightMachine.state.TransactionIntentRows != 3 {
				t.Fatalf("reopen lost check intents: %d rows, state %+v",
					len(rightMachine.transactionIntents), rightMachine.state)
			}
		}
		leftCode, leftResult, leftErr := applyTransactionCommandCode(t, leftMachine, uint64(4+index), leftSteps[index])
		rightCode, rightResult, rightErr := applyTransactionCommandCode(t, rightMachine, uint64(4+index), rightSteps[index])
		if leftErr != nil || rightErr != nil || leftCode != rightCode || leftResult != rightResult {
			t.Fatalf("step %d left=%d %+v %v right=%d %+v %v", index,
				leftCode, leftResult, leftErr, rightCode, rightResult, rightErr)
		}
		if !reflect.DeepEqual(leftMachine.state, rightMachine.state) {
			t.Fatalf("step %d state diverged:\nleft=%+v\nright=%+v", index, leftMachine.state, rightMachine.state)
		}
	}
}

// TestCheckKindsOnGlobalIndexRelation applies both checks to a global-index
// relation: passing checks change nothing, failing ones are the conflict.
func TestCheckKindsOnGlobalIndexRelation(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	key, absent := []byte{0x91, 0x02, 'g'}, []byte{0x91, 0x02, 'h'}
	seed := fixture.command(t, 1, replication.RelationMutationBatch{Relation: 2, Mutations: []replication.Mutation{{
		Kind: replication.MutationPutAbsentOrEqual, Key: key, Value: []byte(`["global-check"]`),
	}}})
	if _, err := fixture.machine.ApplyNormal(normalMeta(3), seed); err != nil {
		t.Fatal(err)
	}
	if code := bundleCompletionResult(t, fixture.machine, seed); code != ResultApplied {
		t.Fatalf("seed global row result=%d", code)
	}
	raw, found, err := fixture.global.Table.AppendRaw(nil, key)
	if err != nil || !found {
		t.Fatalf("seeded global row found=%v err=%v", found, err)
	}
	for index, test := range []struct {
		mutations []replication.Mutation
		want      uint32
	}{
		{[]replication.Mutation{checkDigestEqual(key, raw), checkAbsent(absent)}, ResultApplied},
		{[]replication.Mutation{checkAbsent(key)}, ResultIndexConflict},
		{[]replication.Mutation{checkDigestEqual(absent, raw)}, ResultIndexConflict},
	} {
		chain := fixture.machine.state.DataChainDigest
		command := fixture.command(t, uint64(index+2), replication.RelationMutationBatch{Relation: 2, Mutations: test.mutations})
		if _, err := fixture.machine.ApplyNormal(normalMeta(uint64(4+index)), command); err != nil {
			t.Fatal(err)
		}
		if code := bundleCompletionResult(t, fixture.machine, command); code != test.want {
			t.Fatalf("global check %d result=%d, want %d", index, code, test.want)
		}
		if fixture.machine.state.DataChainDigest != chain {
			t.Fatalf("global check %d changed the data chain", index)
		}
	}
}

// TestCheckAbsentRunsOwnershipFenceFromKeyAlone proves an absence check on a
// key the shard no longer owns is a wrong-shard refusal, not a trivial pass
// over a row that is merely absent here.
func TestCheckAbsentRunsOwnershipFenceFromKeyAlone(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	fixture.machine.state.Binding.OwnedRange = distribution.KeyRange{
		End: distribution.KeyspaceEnd{Point: distribution.KeyspacePoint{0x80}},
	}
	fixture.machine.binding.OwnedRange = fixture.machine.state.Binding.OwnedRange
	fixture.machine.relations[0].target.Validator = mutationOwnershipValidator{
		MutationValidator: fixture.machine.relations[0].target.Validator,
	}
	for index, test := range []struct {
		key  []byte
		want uint32
	}{{[]byte{0x20}, ResultApplied}, {[]byte{0x90}, ResultWrongShard}} {
		command := fixture.command(t, uint64(index+1), replication.RelationMutationBatch{
			Relation: 1, Mutations: []replication.Mutation{checkAbsent(test.key)},
		})
		if _, err := fixture.machine.ApplyNormal(normalMeta(uint64(3+index)), command); err != nil {
			t.Fatal(err)
		}
		if code := bundleCompletionResult(t, fixture.machine, command); code != test.want {
			t.Fatalf("absence check on %x result=%d, want %d", test.key, code, test.want)
		}
	}
}

// TestTransactionWrongShardFirstWaveIsAdmittedAsAVote: a participant's
// stage-prepare and a coordinator's fused begin whose key the group no
// longer owns pass admission and apply as a wrong-shard vote, the group
// keeping only the vote witness. A topology step that moved the key away
// after the wave was staged is the only way a command under the group's
// current fences names such a key; refusing it before Raft would give that
// wave no answer at all, and its request no terminal.
func TestTransactionWrongShardFirstWaveIsAdmittedAsAVote(t *testing.T) {
	for index, fused := range []bool{false, true} {
		fixture := newRelationBundleFixture(t, true)
		fixture.machine.state.Binding.OwnedRange = distribution.KeyRange{
			End: distribution.KeyspaceEnd{Point: distribution.KeyspacePoint{0x80}},
		}
		fixture.machine.binding.OwnedRange = fixture.machine.state.Binding.OwnedRange
		fixture.machine.relations[0].target.Validator = mutationOwnershipValidator{
			MutationValidator: fixture.machine.relations[0].target.Validator,
		}
		id := transactionCodecID(byte(220 + index))
		batches := intentConflictPutBatches([]byte{0x90}, `{"email":"moved@example.com"}`)
		command := fusedPrepareCommand(t, fixture, id, batches)
		role := distributedtxn.ReplicatedRoleTarget
		if fused {
			command = transactionCompletionCommand(t, fixture.binding, fusedBeginControl(t, fixture, id, batches), batches)
			role = distributedtxn.ReplicatedRoleCoordinator
		}
		if err := fixture.machine.AdmitCommand(command); err != nil {
			t.Fatalf("fused=%t: admission refused the wrong-shard wave: %v", fused, err)
		}
		code, result, err := applyTransactionCommandCode(t, fixture.machine, 3, command)
		if err != nil || code != ResultWrongShard || result.Role != role {
			t.Fatalf("fused=%t: completion=%d %+v err=%v, want a wrong-shard vote", fused, code, result, err)
		}
		if fixture.machine.state.TransactionIntentRows != 0 {
			t.Fatalf("fused=%t: the wrong-shard vote wrote intents: %+v", fused, fixture.machine.state)
		}
	}
}
