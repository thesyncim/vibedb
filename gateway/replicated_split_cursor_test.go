package gateway

import (
	"errors"
	"testing"
)

func TestPublishOperationRejectsSplitPhaseRegression(t *testing.T) {
	authority, _, _ := newCatalogAuthorityFixture(t)
	record := testReplicatedOperation(ReplicatedOperationRecord{ID: [32]byte{61}, Kind: ReplicatedOperationSplit,
		State: ReplicatedOperationRunning, Revision: 1, CatalogGeneration: 1, Proof: [32]byte{62},
		Cursor: [8]uint64{6, 0, 0, 4}})
	if err := authority.PublishOperation(t.Context(), 0, record); err != nil {
		t.Fatal(err)
	}
	refused := map[string]func(*ReplicatedOperationRecord){
		"lower phase":            func(r *ReplicatedOperationRecord) { r.Cursor = [8]uint64{2, 0, 0, 1} },
		"return to preparation":  func(r *ReplicatedOperationRecord) { r.Cursor = [8]uint64{0, 2} },
		"zero phase":             func(r *ReplicatedOperationRecord) { r.Cursor = [8]uint64{5, 0, 0, 0} },
		"phase beyond complete":  func(r *ReplicatedOperationRecord) { r.Cursor[SplitCursorPhase] = MaxSplitOperationPhase + 1 },
		"nonzero reserved slots": func(r *ReplicatedOperationRecord) { r.Cursor[7] = 1 },
	}
	for name, mutate := range refused {
		next := record
		next.Revision++
		mutate(&next)
		if err := authority.PublishOperation(t.Context(), record.Revision, next); !errors.Is(err, ErrReplicatedCatalogConflict) {
			t.Fatalf("%s accepted: %v", name, err)
		}
	}
	// Actions repeat within a phase, a barrier writes only its reason, and
	// the evidence owner is write-once.
	same := record
	same.Revision++
	same.Cursor = [8]uint64{4, 1, 0, 4}
	if err := authority.PublishOperation(t.Context(), record.Revision, same); err != nil {
		t.Fatalf("same-phase action refused: %v", err)
	}
	waiting := same
	waiting.Revision++
	waiting.Cursor[SplitCursorBarrier] = 3
	if err := authority.PublishOperation(t.Context(), same.Revision, waiting); err != nil {
		t.Fatalf("barrier reason refused: %v", err)
	}
	owned := waiting
	owned.Revision++
	owned.Cursor = [8]uint64{5, 0, 0, 5, 2}
	if err := authority.PublishOperation(t.Context(), waiting.Revision, owned); err != nil {
		t.Fatalf("later phase with an owner refused: %v", err)
	}
	moved := owned
	moved.Revision++
	moved.Cursor[SplitCursorOwner] = 3
	if err := authority.PublishOperation(t.Context(), owned.Revision, moved); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("evidence owner changed: %v", err)
	}
	// Under an outcome-unknown wave only the barrier slot may change.
	pending := owned
	pending.Revision++
	pending.Execution, pending.ExecutionRevision = []byte(`{"requests":["exact"]}`), pending.Revision
	if err := authority.PublishOperation(t.Context(), owned.Revision, pending); err != nil {
		t.Fatal(err)
	}
	stalled := pending
	stalled.Revision++
	stalled.Cursor[SplitCursorBarrier] = 5
	if err := authority.PublishOperation(t.Context(), pending.Revision, stalled); err != nil {
		t.Fatalf("pending wave refused its barrier reason: %v", err)
	}
	advanced := stalled
	advanced.Revision++
	advanced.Cursor[SplitCursorPhase]++
	if err := authority.PublishOperation(t.Context(), stalled.Revision, advanced); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatalf("pending wave cursor advanced: %v", err)
	}
}
