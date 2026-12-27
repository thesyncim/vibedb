package replicatedstate

import (
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
)

func (r *retiredTransactionControls) count() int {
	return len(r.h.entries)
}

func TestRetiredTransactionControlsReclaimedPastRetentionWindow(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	fixture.machine.options.TransactionRetentionWindow = 6

	applied := uint64(2)
	runFullCoordinatorTxn := func(seed byte) ([]byte, distributedtxn.ID) {
		t.Helper()
		id := transactionCodecID(seed)
		batches := []replication.RelationMutationBatch{{
			Relation: 1,
			Mutations: []replication.Mutation{{
				Kind:  replication.MutationPutAbsentOrEqual,
				Key:   []byte(fmt.Sprintf("reclaim-win-%d", seed)),
				Value: []byte(fmt.Sprintf(`{"seed":%d}`, seed)),
			}},
		}}
		// Each transaction begins after the last: the reclaim floor admits
		// only begins past every reclaimed one.
		beginControl := fusedLocalBeginControl(t, fixture.binding, fixture.machine.manifestDigest, id, batches)
		beginControl.BeginWall = int64(seed)
		begin := transactionCompletionCommand(t, fixture.binding, beginControl, batches)
		applied++
		applyTransactionCommand(t, fixture.machine, applied, begin)

		decide := transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
			Role:             distributedtxn.ReplicatedRoleCoordinator,
			Operation:        distributedtxn.ReplicatedCommitCoordinator,
			ID:               id,
			ExpectedRevision: 1,
			PayloadKind:      distributedtxn.ReplicatedPayloadNone,
		}, nil)
		applied++
		applyTransactionCommand(t, fixture.machine, applied, decide)

		release := transactionCompletionCommand(
			t, fixture.binding, fusedTargetControl(t, fixture, id, distributedtxn.ReplicatedApplyReleaseTarget, 2, nil), nil,
		)
		applied++
		applyTransactionCommand(t, fixture.machine, applied, release)

		summary := distributedtxn.ReplicatedRetirementSummary{AffectedRows: 1, AffectedRowsValid: true}
		retire := transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
			Role:             distributedtxn.ReplicatedRoleCoordinator,
			Operation:        distributedtxn.ReplicatedRetireCoordinator,
			ID:               id,
			ExpectedRevision: 2,
			PayloadKind:      distributedtxn.ReplicatedPayloadRetirement,
			Payload:          transactionRetirementPayload(t, summary),
		}, nil)
		applied++
		applyTransactionCommand(t, fixture.machine, applied, retire)
		return retire, id
	}

	// Run 8 full coordinator+target transactions (16 control records total if never reclaimed).
	var lastRetire []byte
	var firstID, lastID distributedtxn.ID
	for i := byte(1); i <= 8; i++ {
		retireCmd, id := runFullCoordinatorTxn(i)
		if i == 1 {
			firstID = id
		}
		lastRetire = retireCmd
		lastID = id
	}

	// Oldest retired controls (seed=1) must have been reclaimed past the 6-entry retention window.
	if fixture.machine.state.TransactionControlCount >= 16 {
		t.Fatalf("expected retired controls to be reclaimed, got TransactionControlCount=%d", fixture.machine.state.TransactionControlCount)
	}
	if fixture.machine.state.ActiveTransactionCount != 0 {
		t.Fatalf("ActiveTransactionCount = %d, want 0", fixture.machine.state.ActiveTransactionCount)
	}
	firstCoordKey, _ := TransactionControlStorageKey(distributedtxn.ReplicatedRoleCoordinator, firstID)
	if _, found, err := fixture.system.Table.AppendRaw(nil, firstCoordKey[:]); err != nil || found {
		t.Fatalf("oldest retired coordinator control should be reclaimed: found=%v err=%v", found, err)
	}

	// Most recent retired transaction must still be retained for exact replay/idempotency!
	lastCoordKey, _ := TransactionControlStorageKey(distributedtxn.ReplicatedRoleCoordinator, lastID)
	if _, found, err := fixture.system.Table.AppendRaw(nil, lastCoordKey[:]); err != nil || !found {
		t.Fatalf("recent retired coordinator control should still be retained: found=%v err=%v", found, err)
	}
	retryCompletion, retryResult := openTransactionCompletion(t, fixture.machine, lastRetire)
	if retryCompletion.ResultCode != ResultApplied || !retryResult.AffectedRowsValid || retryResult.AffectedRows != 1 {
		t.Fatalf("recent retired txn exact replay failed: completion=%+v result=%+v", retryCompletion, retryResult)
	}

	// Reopen from disk to prove exact image/state accounting and deterministic heap rebuild.
	reopened := reopenRelationBundleFixture(t, fixture)
	if reopened.state.TransactionControlCount != fixture.machine.state.TransactionControlCount ||
		reopened.state.TransactionResidentBytes != fixture.machine.state.TransactionResidentBytes {
		t.Fatalf("reopen mismatch: got (%d, %d) want (%d, %d)",
			reopened.state.TransactionControlCount, reopened.state.TransactionResidentBytes,
			fixture.machine.state.TransactionControlCount, fixture.machine.state.TransactionResidentBytes)
	}
	if reopened.retiredTransactions.count() != fixture.machine.retiredTransactions.count() {
		t.Fatalf("reopened retired heap count = %d, want %d",
			reopened.retiredTransactions.count(), fixture.machine.retiredTransactions.count())
	}
}

func TestRetiredTransactionControlsReclaimedBeforeHittingCeiling(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	// Tight ceiling of 8 controls with a huge retention window so ceiling-pressure
	// reclamation is exercised directly.
	fixture.machine.options.MaxRetainedTransactions = 8
	fixture.machine.options.TransactionRetentionWindow = 1 << 20

	applied := uint64(2)
	for i := byte(1); i <= 16; i++ {
		id := transactionCodecID(0x80 + i)
		batches := []replication.RelationMutationBatch{{
			Relation: 1,
			Mutations: []replication.Mutation{{
				Kind:  replication.MutationPutAbsentOrEqual,
				Key:   []byte(fmt.Sprintf("ceil-key-%d", i)),
				Value: []byte(fmt.Sprintf(`{"i":%d}`, i)),
			}},
		}}
		stageControl := fusedTargetControl(t, fixture, id, distributedtxn.ReplicatedStagePrepareTarget, 0, batches)
		stageControl.BeginWall = int64(i)
		stage := transactionCompletionCommand(t, fixture.binding, stageControl, batches)
		// Admission must NOT hit ErrAdmissionBound because retired controls are reclaimed!
		if err := fixture.machine.AdmitCommand(stage); err != nil {
			t.Fatalf("txn %d AdmitCommand hit ceiling unexpectedly: %v (controls=%d active=%d retiredHeap=%d)",
				i, err, fixture.machine.state.TransactionControlCount, fixture.machine.state.ActiveTransactionCount, fixture.machine.retiredTransactions.count())
		}
		applied++
		applyTransactionCommand(t, fixture.machine, applied, stage)

		release := transactionCompletionCommand(
			t, fixture.binding, fusedTargetControl(t, fixture, id, distributedtxn.ReplicatedApplyReleaseTarget, 2, nil), nil,
		)
		applied++
		applyTransactionCommand(t, fixture.machine, applied, release)

		if fixture.machine.state.TransactionControlCount > 8 {
			t.Fatalf("txn %d exceeded MaxRetainedTransactions=8: got %d", i, fixture.machine.state.TransactionControlCount)
		}
	}

	// Now fill all 8 slots with ACTIVE (unreleased) transactions and prove the 9th IS refused
	// with ErrAdmissionBound (active controls are NEVER reclaimed!).
	for i := byte(1); i <= 8; i++ {
		id := transactionCodecID(0xc0 + i)
		batches := []replication.RelationMutationBatch{{
			Relation: 1,
			Mutations: []replication.Mutation{{
				Kind:  replication.MutationPutAbsentOrEqual,
				Key:   []byte(fmt.Sprintf("active-key-%d", i)),
				Value: []byte(fmt.Sprintf(`{"a":%d}`, i)),
			}},
		}}
		stageControl := fusedTargetControl(t, fixture, id, distributedtxn.ReplicatedStagePrepareTarget, 0, batches)
		stageControl.BeginWall = 16 + int64(i)
		stage := transactionCompletionCommand(t, fixture.binding, stageControl, batches)
		if err := fixture.machine.AdmitCommand(stage); err != nil {
			t.Fatalf("active txn %d admission failed: %v", i, err)
		}
		applied++
		applyTransactionCommand(t, fixture.machine, applied, stage)
	}
	if fixture.machine.state.ActiveTransactionCount != 8 || fixture.machine.state.TransactionControlCount != 8 {
		t.Fatalf("expected 8 active/retained controls, got active=%d total=%d",
			fixture.machine.state.ActiveTransactionCount, fixture.machine.state.TransactionControlCount)
	}
	ninthID := transactionCodecID(0xd0)
	ninthBatches := []replication.RelationMutationBatch{{
		Relation: 1,
		Mutations: []replication.Mutation{{
			Kind:  replication.MutationPutAbsentOrEqual,
			Key:   []byte("active-key-9"),
			Value: []byte(`{"a":9}`),
		}},
	}}
	ninthControl := fusedTargetControl(t, fixture, ninthID, distributedtxn.ReplicatedStagePrepareTarget, 0, ninthBatches)
	ninthControl.BeginWall = 25
	ninthStage := transactionCompletionCommand(t, fixture.binding, ninthControl, ninthBatches)
	if err := fixture.machine.AdmitCommand(ninthStage); !errors.Is(err, ErrAdmissionBound) {
		t.Fatalf("9th active txn admission = %v, want ErrAdmissionBound", err)
	}

	// Reopen from disk to prove full persistence integrity.
	reopened := reopenRelationBundleFixture(t, fixture)
	if reopened.state.ActiveTransactionCount != 8 || reopened.state.TransactionControlCount != 8 {
		t.Fatalf("reopened active=%d total=%d, want 8/8",
			reopened.state.ActiveTransactionCount, reopened.state.TransactionControlCount)
	}
}
