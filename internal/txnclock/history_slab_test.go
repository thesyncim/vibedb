package txnclock

import (
	"fmt"
	"testing"
)

func TestExternalHistorySlabZeroLeakAndNonUnique(t *testing.T) {
	var h ExternalHistory
	keys := make([]string, 100)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%04d", i%40)
	}
	h.RecordAt(10, 0, keys)
	if len(h.Writes) != 40 {
		t.Fatalf("len(Writes) = %d, want 40", len(h.Writes))
	}
	// Mutating caller slice headers/backing must not affect retained keys.
	buf := []byte("temp-key-1")
	h.RecordAt(11, 0, []string{string(buf)})
	buf[0] = 'X'
	if !h.ConflictPoint(10, "temp-key-1") {
		t.Fatal("expected conflict on temp-key-1")
	}
	// Trigger prune to drop rev <= 10.
	batch := make([]string, HistoryKeys-10)
	for i := range batch {
		batch[i] = fmt.Sprintf("p-%05d", i)
	}
	h.RecordUniqueAt(12, 10, batch)
	if h.ConflictPoint(10, "key-0000") {
		// Floor is 0 and key-0000 had rev 10 <= oldest 10, so it must be pruned.
		t.Fatal("expected pruned key-0000 not to conflict at begin=10")
	}
	if !h.ConflictPoint(10, "temp-key-1") {
		t.Fatal("expected surviving temp-key-1 to conflict at begin=10")
	}
}

func BenchmarkExternalHistoryRecordAt4096NonUnique(b *testing.B) {
	keys := make([]string, HistoryKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%06d", i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		var h ExternalHistory
		h.RecordAt(1, 0, keys)
	}
}
