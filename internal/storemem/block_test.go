package storemem

import (
	"math"
	"testing"
)

func TestBlock(t *testing.T) {
	b, err := Allocate(4096)
	if err != nil {
		t.Fatal(err)
	}
	if len(b.Bytes()) != 4096 || b.Len() != 4096 {
		t.Fatalf("block length = (%d, %d), want 4096", len(b.Bytes()), b.Len())
	}
	if outsideHeap != b.OutsideHeap() {
		t.Fatalf("OutsideHeap = %v, want %v", b.OutsideHeap(), outsideHeap)
	}
	for i, value := range b.Bytes() {
		if value != 0 {
			t.Fatalf("byte %d = %d, want zero", i, value)
		}
	}
	b.Bytes()[17] = 91
	if b.Bytes()[17] != 91 {
		t.Fatal("block did not retain write")
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if b.Bytes() != nil || b.Len() != 0 {
		t.Fatal("closed block still exposes bytes")
	}
}

func TestMappedBytesTracksLiveBlocks(t *testing.T) {
	base := MappedBytes()
	sizes := []int{4096, 3 * 4096, 1 << 20}
	blocks := make([]*Block, 0, len(sizes))
	var want uint64
	for _, size := range sizes {
		b, err := Allocate(size)
		if err != nil {
			t.Fatal(err)
		}
		blocks = append(blocks, b)
		if outsideHeap {
			want += uint64(cap(b.Bytes()))
		}
		if got := MappedBytes() - base; got != want {
			t.Fatalf("after Allocate(%d) mapped delta = %d, want %d", size, got, want)
		}
	}
	for _, b := range blocks {
		if outsideHeap {
			want -= uint64(cap(b.Bytes()))
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		if got := MappedBytes() - base; got != want {
			t.Fatalf("after Close mapped delta = %d, want %d", got, want)
		}
	}
}

// unmappableBytes exceeds any 64-bit address space. On 32-bit targets no int
// is both representable and guaranteed unmappable, so the test skips there.
const unmappableBytes = math.MaxInt/2 + 1

func TestMappedBytesUnchangedOnErrors(t *testing.T) {
	if math.MaxInt == math.MaxInt32 {
		t.Skip("no int-sized mapping is guaranteed to fail on a 32-bit target")
	}
	base := MappedBytes()
	if b, err := Allocate(unmappableBytes); err == nil {
		_ = b.Close()
		if outsideHeap {
			t.Fatal("Allocate(unmappableBytes) succeeded")
		}
	}
	if got := MappedBytes(); got != base {
		t.Fatalf("failed Allocate changed MappedBytes %d -> %d", base, got)
	}
	if outsideHeap {
		// Munmap refuses a slice its bookkeeping never produced; the counter
		// must keep charging nothing for a mapping that was never released.
		if err := release(make([]byte, 4096)); err == nil {
			t.Fatal("release of a heap slice succeeded")
		}
		if got := MappedBytes(); got != base {
			t.Fatalf("failed release changed MappedBytes %d -> %d", base, got)
		}
	}
}

func TestMappedBytesAllocatesNothing(t *testing.T) {
	if allocs := testing.AllocsPerRun(1000, func() { _ = MappedBytes() }); allocs != 0 {
		t.Fatalf("MappedBytes allocations = %v, want 0", allocs)
	}
	// Accounting adds nothing to the platform map/unmap pair itself.
	raw := testing.AllocsPerRun(100, func() {
		data, err := rawAllocate(4096)
		if err != nil {
			t.Fatal(err)
		}
		if err := rawRelease(data); err != nil {
			t.Fatal(err)
		}
	})
	counted := testing.AllocsPerRun(100, func() {
		data, err := allocate(4096)
		if err != nil {
			t.Fatal(err)
		}
		if err := release(data); err != nil {
			t.Fatal(err)
		}
	})
	if counted > raw {
		t.Fatalf("counted allocate/release allocations = %v, raw = %v", counted, raw)
	}
}
