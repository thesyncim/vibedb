package query

import (
	"testing"
	"unsafe"
)

func TestChunkArenaLayoutAndDirectMode(t *testing.T) {
	const is64 = unsafe.Sizeof(uintptr(0)) == 8
	if is64 {
		if got := unsafe.Sizeof(chunkArena[byte]{}); got != 32 {
			t.Fatalf("sizeof(chunkArena[byte]) = %d, want 32", got)
		}
		if got := unsafe.Sizeof(compiler{}); got != 968 {
			t.Fatalf("sizeof(compiler) = %d, want 968", got)
		}
	} else {
		if got := unsafe.Sizeof(chunkArena[byte]{}); got != 20 {
			t.Fatalf("sizeof(chunkArena[byte]) = %d, want 20", got)
		}
		if got := unsafe.Sizeof(compiler{}); got != 524 {
			t.Fatalf("sizeof(compiler) = %d, want 524", got)
		}
	}

	var c compiler
	c.forOneShot()
	if c.text.at >= 0 || c.tree.at >= 0 {
		t.Fatalf("forOneShot did not enable direct mode: text.at=%d tree.at=%d", c.text.at, c.tree.at)
	}
	c.rewind()
	if c.text.at >= 0 || c.tree.at >= 0 {
		t.Fatalf("rewind cleared direct mode: text.at=%d tree.at=%d", c.text.at, c.tree.at)
	}
	if s := c.text.alloc(16); len(s) != 16 || len(c.text.chunks) != 0 {
		t.Fatalf("direct alloc used chunks: len=%d chunks=%d", len(s), len(c.text.chunks))
	}
	c.text.scrubReadReuse()
	if c.text.at >= 0 {
		t.Fatalf("scrubReadReuse cleared direct mode: text.at=%d", c.text.at)
	}

	var a chunkArena[int]
	p1 := a.alloc(5)
	for i := range p1 {
		p1[i] = i + 1
	}
	if p2 := a.allocDirty(3); len(p2) != 3 || len(a.chunks) != 1 {
		t.Fatalf("unexpected chunked alloc: len=%d chunks=%d", len(p2), len(a.chunks))
	}
	a.rewind()
	p3 := a.alloc(5)
	for i, v := range p3 {
		if v != 0 {
			t.Fatalf("alloc after rewind not zeroed at %d: %d", i, v)
		}
	}
	if &p3[0] != &p1[0] {
		t.Fatalf("alloc after rewind did not reuse first chunk")
	}
}
