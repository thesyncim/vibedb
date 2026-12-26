package driver

import "testing"

func TestWriteSetSlabReleaseOversized(t *testing.T) {
	var w txWriteSet
	const oversized = maxReusableMutations*2 + 64
	w.reserve(oversized)
	for i := range oversized {
		var buf [8]byte
		buf[0] = byte(i)
		buf[1] = byte(i >> 8)
		w.insertBytes(buf[:2], txMutation{bytes: make([]byte, 4)})
	}
	w.clear()
	if w.count() != 0 {
		t.Fatalf("count after clear = %d, want 0", w.count())
	}
	if cap(w.entries) > maxReusableMutations || cap(w.keySpans) > maxReusableMutations || cap(w.keyArena) > maxReusableKeyBytes {
		t.Fatalf("oversized slab retained: entries=%d spans=%d keyArena=%d",
			cap(w.entries), cap(w.keySpans), cap(w.keyArena))
	}
	if w.index != nil {
		t.Fatalf("oversized index retained with %d slots", w.index.SlotCount())
	}
}

func TestWriteSetSlabTruncateAndReuse(t *testing.T) {
	var w txWriteSet
	var keys [64]string
	for i := range keys {
		keys[i] = string([]byte{byte('a' + i/16), byte('0' + i%16)})
	}
	// Warm once.
	for i, k := range keys {
		w.insertValue(k, txMutation{bytes: []byte{byte(i)}})
	}
	if err := w.truncate(16); err != nil {
		t.Fatal(err)
	}
	if w.count() != 16 {
		t.Fatalf("count after truncate(16) = %d, want 16", w.count())
	}
	for i, k := range keys {
		got := w.has(k)
		if got != (i < 16) {
			t.Fatalf("has(%q) = %v, want %v", k, got, i < 16)
		}
	}
	w.reset(true)
	if got := testing.AllocsPerRun(100, func() {
		w.reset(true)
		for i, k := range keys {
			w.insertValue(k, txMutation{existed: i&1 == 0})
		}
		if err := w.truncate(32); err != nil {
			t.Fatal(err)
		}
	}); got != 0 {
		t.Fatalf("warm slab insert/truncate/reset allocated %v times", got)
	}
}
