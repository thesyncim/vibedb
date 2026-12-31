package storeio

import (
	"testing"
)

func TestExtentReclaimerReturnBatchPreservesRetiredBytes(t *testing.T) {
	leases, err := NewGenerationLeases(GenerationLeaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	r, err := NewExtentReclaimer(leases, ExtentReclaimerOptions{MaxRetiredExtents: 16})
	if err != nil {
		t.Fatal(err)
	}
	extents := []FreeExtent{
		{Offset: 4096, Length: 4096, RetiredGeneration: 1},
		{Offset: 8192, Length: 8192, RetiredGeneration: 2},
		{Offset: 16384, Length: 4096, RetiredGeneration: 3},
	}
	if err := r.RetireBatch(extents); err != nil {
		t.Fatalf("RetireBatch: %v", err)
	}
	wantRetired := uint64(4096 + 8192 + 4096)
	if st := r.Stats(); st.RetiredBytes != wantRetired || st.PendingBytes != wantRetired {
		t.Fatalf("after RetireBatch: got retired=%d pending=%d, want %d", st.RetiredBytes, st.PendingBytes, wantRetired)
	}

	popped, err := r.AppendReusable(make([]FreeExtent, 0, 3), 10, 10, 3)
	if err != nil {
		t.Fatalf("AppendReusable: %v", err)
	}
	if len(popped) != 3 {
		t.Fatalf("AppendReusable len = %d, want 3", len(popped))
	}
	if st := r.Stats(); st.RetiredBytes != wantRetired || st.PendingBytes != 0 {
		t.Fatalf("after AppendReusable: got retired=%d pending=%d, want retired=%d pending=0", st.RetiredBytes, st.PendingBytes, wantRetired)
	}

	// Single-extent fast path.
	if err := r.ReturnBatch(popped[:1]); err != nil {
		t.Fatalf("ReturnBatch single: %v", err)
	}
	if st := r.Stats(); st.RetiredBytes != wantRetired || st.PendingBytes != 4096 {
		t.Fatalf("after ReturnBatch single: got retired=%d pending=%d, want retired=%d pending=4096", st.RetiredBytes, st.PendingBytes, wantRetired)
	}

	// Multi-extent path, plus generation order restoration when an older generation is returned.
	if err := r.RetireBatch([]FreeExtent{{Offset: 32768, Length: 4096, RetiredGeneration: 5}}); err != nil {
		t.Fatalf("RetireBatch newer: %v", err)
	}
	wantRetired += 4096
	if err := r.ReturnBatch(popped[1:]); err != nil {
		t.Fatalf("ReturnBatch multi: %v", err)
	}
	if st := r.Stats(); st.RetiredBytes != wantRetired || st.PendingBytes != wantRetired {
		t.Fatalf("after ReturnBatch multi: got retired=%d pending=%d, want %d", st.RetiredBytes, st.PendingBytes, wantRetired)
	}

	pending := r.AppendPending(nil)
	for i := 1; i < len(pending); i++ {
		if compareReclamationGeneration(pending[i-1], pending[i]) > 0 {
			t.Fatalf("pending out of generation order at %d: %+v > %+v", i, pending[i-1], pending[i])
		}
	}

	// Overlap validation still applies.
	if err := r.ReturnBatch([]FreeExtent{{Offset: 4096, Length: 4096, RetiredGeneration: 1}}); err == nil {
		t.Fatal("expected overlap error from ReturnBatch")
	}
}
