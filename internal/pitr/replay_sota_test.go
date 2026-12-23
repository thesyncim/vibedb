package pitr

import (
	"fmt"
	"testing"
)

func TestReplayKeyIndexZeroAllocsAndCorrectness(t *testing.T) {
	entries := make([]restorePendingMutation, 0, 256)
	keys := make([]byte, 0, 4096)
	idx := newReplayKeyIndex(16)
	for i := range 200 {
		k := fmt.Appendf(nil, "row-%06d", i)
		off := len(keys)
		keys = append(keys, k...)
		entries = append(entries, restorePendingMutation{keyOff: off, keyLen: len(k)})
		idx.put(i, hashReplayKey(k))
	}
	probe := []byte("row-000123")
	probeH := hashReplayKey(probe)
	if at, ok := idx.find(entries, keys, probe, probeH); !ok || at != 123 {
		t.Fatalf("find = (%d, %v), want (123, true)", at, ok)
	}
	if _, ok := idx.find(entries, keys, []byte("missing"), hashReplayKey([]byte("missing"))); ok {
		t.Fatal("unexpected hit for missing key")
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if at, ok := idx.find(entries, keys, probe, hashReplayKey(probe)); !ok || at != 123 {
			t.Fatalf("find = (%d, %v), want (123, true)", at, ok)
		}
	}); allocs != 0 {
		t.Fatalf("replayKeyIndex.find allocs/run = %v, want 0", allocs)
	}
	idx.reset()
	if _, ok := idx.find(entries, keys, probe, probeH); ok {
		t.Fatal("unexpected hit after reset")
	}
}
