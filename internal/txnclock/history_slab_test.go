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
	if h.Writes.Len() != 40 {
		t.Fatalf("Writes.Len() = %d, want 40", h.Writes.Len())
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

func BenchmarkExternalHistoryConflictPoint4096(b *testing.B) {
	keys := make([]string, HistoryKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%06d", i)
	}
	var h ExternalHistory
	h.RecordUniqueAt(10, 0, keys)
	b.ReportAllocs()
	b.ResetTimer()
	var hits int
	for range b.N {
		for i := range keys {
			if h.ConflictPoint(5, keys[i]) {
				hits++
			}
		}
	}
	if hits == 0 {
		b.Fatal("unreachable")
	}
}

func TestExternalHistoryOverwriteAliasingAndPrune(t *testing.T) {
	var h ExternalHistory
	buf := []byte("alias-key-0001")
	h.RecordAt(5, 0, []string{string(buf)})
	buf[0] = 'Z'
	buf[len(buf)-1] = '9'
	if !h.ConflictPoint(4, "alias-key-0001") {
		t.Fatal("mutating caller bytes affected stored key")
	}
	if h.ConflictPoint(4, "Zlias-key-0009") {
		t.Fatal("unexpected conflict on mutated key")
	}
	// Overwrite existing key at newer revision without growing entry count.
	h.RecordAt(9, 0, []string{"alias-key-0001"})
	if h.ConflictPoint(9, "alias-key-0001") {
		t.Fatal("conflict at current revision")
	}
	if !h.ConflictPoint(8, "alias-key-0001") {
		t.Fatal("missing conflict after overwrite")
	}
	// Prune everything at oldest=9.
	h.prune(9)
	if h.Writes != nil {
		t.Fatalf("expected nil Writes after full prune, got len=%d", h.writesLen())
	}
}

func (h *ExternalHistory) writesLen() int {
	if h.Writes == nil {
		return 0
	}
	return h.Writes.Len()
}
