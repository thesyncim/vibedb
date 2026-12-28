package raftserve

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

type refusalTestAppliedBatch struct {
	testAppliedBatch
	refusals [][]byte
}

func (b refusalTestAppliedBatch) Refusal(index int) ([]byte, bool) {
	if index < 0 || index >= len(b.refusals) || len(b.refusals[index]) == 0 {
		return nil, false
	}
	return b.refusals[index], true
}

func TestRegistryRefusalSidecarLifecycleAndDelivery(t *testing.T) {
	group := testGroup(1)
	command := encodeTestCommand(t, testCommand(group, 1, 2))
	registry := testRegistry(t, 1, 2, 2)
	host := &testProposalHost{registry: registry, admit: true}

	waiter, err := registry.Enqueue(host, group, command)
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	second, err := registry.Enqueue(host, group, command)
	if err != nil {
		t.Fatalf("Enqueue second waiter: %v", err)
	}

	var refusal replicatedstate.MutationRefusal
	refusal.Relation = 1
	refusal.RowIndex = 2
	refusal.Code = replicatedstate.ResultTypeViolation
	refusal.SQLState = replicatedstate.SQLStateCheckViolation
	refusal.SetDetailString("price_positive")
	rawRefusal, err := replicatedstate.AppendMutationRefusal(nil, refusal)
	if err != nil {
		t.Fatal(err)
	}

	batch := refusalTestAppliedBatch{
		testAppliedBatch: newTestAppliedBatch(group, 10, 1, command),
		refusals:         [][]byte{rawRefusal},
	}
	batch.lookups[0].lookup = testCompletion(t, group, command, 10)
	if err := unownedBatch(batch).settle(registry); err != nil {
		t.Fatalf("settle applied batch: %v", err)
	}
	if registry.refusalCount != 1 {
		t.Fatalf("refusalCount = %d, want 1", registry.refusalCount)
	}

	completionDst := make([]byte, 0, completionSlotBytes)
	refusalDst := make([]byte, 0, replicatedstate.MaxMutationRefusalBytes)
	_, got1, _, err := waiter.TakeCompletionIntoWithRefusal(completionDst[:0], refusalDst[:0])
	if err != nil || !bytes.Equal(got1, rawRefusal) {
		t.Fatalf("first waiter refusal = %x err=%v, want %x", got1, err, rawRefusal)
	}
	if registry.refusalCount != 1 {
		t.Fatalf("refusalCount after first waiter = %d, want 1 (shared across waiters)", registry.refusalCount)
	}
	_, got2, _, err := second.TakeCompletionIntoWithRefusal(completionDst[:0], refusalDst[:0])
	if err != nil || !bytes.Equal(got2, rawRefusal) {
		t.Fatalf("second waiter refusal = %x err=%v, want %x", got2, err, rawRefusal)
	}
	if registry.refusalCount != 0 {
		t.Fatalf("refusalCount after entry release = %d, want 0 (leaked slab slot)", registry.refusalCount)
	}
}
