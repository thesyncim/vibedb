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
		w.insertBytes(buf[:2], txMutation{Bytes: make([]byte, 4)})
	}
	w.clear()
	if w.count() != 0 {
		t.Fatalf("count after clear = %d, want 0", w.count())
	}
	if cap(w.Entries()) > maxReusableMutations || cap(w.KeySpans()) > maxReusableMutations || cap(w.KeyArena()) > maxReusableKeyBytes {
		t.Fatalf("oversized slab retained: entries=%d spans=%d keyArena=%d",
			cap(w.Entries()), cap(w.KeySpans()), cap(w.KeyArena()))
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
		w.insertValue(k, txMutation{Bytes: []byte{byte(i)}})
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
			w.insertValue(k, txMutation{Existed: i&1 == 0})
		}
		if err := w.truncate(32); err != nil {
			t.Fatal(err)
		}
	}); got != 0 {
		t.Fatalf("warm slab insert/truncate/reset allocated %v times", got)
	}
}
