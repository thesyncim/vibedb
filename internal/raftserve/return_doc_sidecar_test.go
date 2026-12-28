package raftserve

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
)

type returnDocTestAppliedBatch struct {
	testAppliedBatch
	returnDocs [][]byte
}

func (b returnDocTestAppliedBatch) ReturnDocs(index int) ([]byte, bool) {
	if index < 0 || index >= len(b.returnDocs) || len(b.returnDocs[index]) == 0 {
		return nil, false
	}
	return b.returnDocs[index], true
}

func TestRegistryReturnDocSidecarLifecycleBoundsAndDelivery(t *testing.T) {
	group := testGroup(1)
	command := encodeTestCommand(t, testCommand(group, 1, 2))
	registry := testRegistry(t, maxRegistryReturnDocSlots+2, maxRegistryReturnDocSlots+4, maxRegistryReturnDocSlots+4)
	host := &testProposalHost{registry: registry, admit: true}

	waiter, err := registry.Enqueue(host, group, command)
	if err != nil {
		t.Fatal(err)
	}
	second, err := registry.Enqueue(host, group, command)
	if err != nil {
		t.Fatal(err)
	}

	frame, _, ok := raftmodel.AppendReturnDocEntry(nil, 0, 1, 0, []byte(`{"id":"k1","v":7}`))
	if !ok {
		t.Fatal("AppendReturnDocEntry")
	}
	batch := returnDocTestAppliedBatch{
		testAppliedBatch: newTestAppliedBatch(group, 10, 1, command),
		returnDocs:       [][]byte{frame},
	}
	batch.lookups[0].lookup = testCompletion(t, group, command, 10)
	if err := unownedBatch(batch).settle(registry); err != nil {
		t.Fatalf("settleAppliedBatch: %v", err)
	}
	if registry.returnDocCount != 1 {
		t.Fatalf("returnDocCount = %d, want 1", registry.returnDocCount)
	}

	completionDst := make([]byte, 0, completionSlotBytes)
	docDst := make([]byte, 0, raftmodel.MaxNormalApplyReturnDocsBytes)
	_, _, got1, _, err := waiter.TakeCompletionIntoWithSidecars(completionDst[:0], nil, docDst[:0])
	if err != nil || !bytes.Equal(got1, frame) {
		t.Fatalf("first waiter returnDocs = %x err=%v, want %x", got1, err, frame)
	}
	if registry.returnDocCount != 1 {
		t.Fatalf("returnDocCount after first waiter = %d, want 1", registry.returnDocCount)
	}
	_, _, got2, _, err := second.TakeCompletionIntoWithSidecars(completionDst[:0], nil, docDst[:0])
	if err != nil || !bytes.Equal(got2, frame) {
		t.Fatalf("second waiter returnDocs = %x err=%v, want %x", got2, err, frame)
	}
	if registry.returnDocCount != 0 {
		t.Fatalf("returnDocCount after entry release = %d, want 0 (leaked slab slot)", registry.returnDocCount)
	}

	// Exhaust all 16 slab slots; 17th entry must settle cleanly with ReturnDocs omitted.
	waiters := make([]Waiter, maxRegistryReturnDocSlots+1)
	for i := range waiters {
		cmd := encodeTestCommand(t, testCommand(group, 1, uint64(100+i)))
		w, err := registry.Enqueue(host, group, cmd)
		if err != nil {
			t.Fatalf("Enqueue %d: %v", i, err)
		}
		waiters[i] = w
		b := returnDocTestAppliedBatch{
			testAppliedBatch: newTestAppliedBatch(group, uint64(20+i), uint64(2+i), cmd),
			returnDocs:       [][]byte{frame},
		}
		b.lookups[0].lookup = testCompletion(t, group, cmd, uint64(20+i))
		if err := unownedBatch(b).settle(registry); err != nil {
			t.Fatalf("settle %d: %v", i, err)
		}
	}
	if registry.returnDocCount != maxRegistryReturnDocSlots {
		t.Fatalf("returnDocCount = %d, want capped %d", registry.returnDocCount, maxRegistryReturnDocSlots)
	}
	if _, has := waiters[maxRegistryReturnDocSlots].HasReturnDocs(); has {
		t.Fatal("17th entry unexpectedly obtained a slab slot")
	}
	for i := range waiters {
		if _, _, _, _, err := waiters[i].TakeCompletionIntoWithSidecars(completionDst[:0], nil, docDst[:0]); err != nil {
			t.Fatalf("take %d: %v", i, err)
		}
	}
	if registry.returnDocCount != 0 {
		t.Fatalf("returnDocCount after draining = %d, want 0", registry.returnDocCount)
	}
}
