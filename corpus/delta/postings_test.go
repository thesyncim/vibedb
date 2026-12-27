package delta

import (
	"encoding/binary"
	"testing"
)

func TestPostingCursorMixedWidths(t *testing.T) {
	entries := []struct{ ord, tf uint32 }{
		{0, 1}, {128, 128}, {257, 1}, {258, 129}, {1 << 24, 1 << 20}, {1<<24 + 1, 1},
	}
	var raw []byte
	var base uint32
	for _, entry := range entries {
		raw = binary.AppendUvarint(raw, uint64(entry.ord-base))
		raw = binary.AppendUvarint(raw, uint64(entry.tf-1))
		base = entry.ord + 1
	}
	p := newPostingCursor()
	for i, entry := range entries {
		prev := p
		if !p.nextSmall(raw) && !p.nextLarge(raw) {
			t.Fatalf("posting %d: unexpected end", i)
		}
		if p.ord != entry.ord || p.tf != entry.tf {
			t.Fatalf("posting %d: (%d,%d), want %+v", i, p.ord, p.tf, entry)
		}
		for end := prev.pos; end < p.pos; end++ {
			q := prev
			if q.nextSmall(raw[:end]) || q.nextLarge(raw[:end]) || q != prev {
				t.Fatalf("posting %d: consumed truncated pair at %d", i, end)
			}
		}
	}
	if p.pos != len(raw) || p.nextSmall(raw) || p.nextLarge(raw) {
		t.Fatal("incorrect end of list")
	}
}
