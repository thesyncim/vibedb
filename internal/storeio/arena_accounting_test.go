package storeio

import (
	"runtime"
	"testing"
)

// arenaOutsideHeap mirrors the arena_mmap.go build constraint.
func arenaOutsideHeap() bool {
	switch runtime.GOOS {
	case "darwin", "dragonfly", "freebsd", "linux", "netbsd", "openbsd":
		return true
	}
	return false
}

func TestArenaMappedBytesTracksLiveArenas(t *testing.T) {
	base := ArenaMappedBytes()
	sizes := []int{4096, 5 * 4096, 2 << 20}
	arenas := make([][]byte, 0, len(sizes))
	var want uint64
	for _, size := range sizes {
		arena, err := allocateArena(size)
		if err != nil {
			t.Fatal(err)
		}
		arenas = append(arenas, arena)
		if arenaOutsideHeap() {
			want += uint64(cap(arena))
		}
		if got := ArenaMappedBytes() - base; got != want {
			t.Fatalf("after allocateArena(%d) mapped delta = %d, want %d", size, got, want)
		}
	}
	for _, arena := range arenas {
		if arenaOutsideHeap() {
			want -= uint64(cap(arena))
		}
		if err := releaseArena(arena); err != nil {
			t.Fatal(err)
		}
		if got := ArenaMappedBytes() - base; got != want {
			t.Fatalf("after releaseArena mapped delta = %d, want %d", got, want)
		}
	}
}

func TestArenaMappedBytesUnchangedOnErrors(t *testing.T) {
	if !arenaOutsideHeap() {
		t.Skip("heap arenas are never counted")
	}
	base := ArenaMappedBytes()
	if arena, err := allocateArena(1 << 62); err == nil {
		_ = releaseArena(arena)
		t.Fatal("allocateArena(1<<62) succeeded")
	}
	if got := ArenaMappedBytes(); got != base {
		t.Fatalf("failed allocateArena changed ArenaMappedBytes %d -> %d", base, got)
	}
	// Munmap refuses both a slice its bookkeeping never produced and a second
	// release of the same mapping; neither may uncharge live bytes.
	if err := releaseArena(make([]byte, 4096)); err == nil {
		t.Fatal("releaseArena of a heap slice succeeded")
	}
	arena, err := allocateArena(4096)
	if err != nil {
		t.Fatal(err)
	}
	if err := releaseArena(arena); err != nil {
		t.Fatal(err)
	}
	if err := releaseArena(arena); err == nil {
		t.Fatal("second releaseArena succeeded")
	}
	if got := ArenaMappedBytes(); got != base {
		t.Fatalf("failed releases changed ArenaMappedBytes %d -> %d", base, got)
	}
}

func TestArenaMappedBytesAllocatesNothing(t *testing.T) {
	if allocs := testing.AllocsPerRun(1000, func() { _ = ArenaMappedBytes() }); allocs != 0 {
		t.Fatalf("ArenaMappedBytes allocations = %v, want 0", allocs)
	}
	if !arenaOutsideHeap() {
		return
	}
	// Accounting adds nothing to the platform map/unmap pair itself.
	raw := testing.AllocsPerRun(100, func() {
		arena, err := rawAllocateArena(4096)
		if err != nil {
			t.Fatal(err)
		}
		if err := rawReleaseArena(arena); err != nil {
			t.Fatal(err)
		}
	})
	counted := testing.AllocsPerRun(100, func() {
		arena, err := allocateArena(4096)
		if err != nil {
			t.Fatal(err)
		}
		if err := releaseArena(arena); err != nil {
			t.Fatal(err)
		}
	})
	if counted > raw {
		t.Fatalf("counted allocateArena/releaseArena allocations = %v, raw = %v", counted, raw)
	}
}
