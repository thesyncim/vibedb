//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package storeio

import (
	"os"
	"testing"
)

func TestArenaPoolReuseZeroLeakAndDrain(t *testing.T) {
	if !arenaOutsideHeap() {
		t.Skip("heap-fallback platforms do not pool mmap arenas")
	}
	if err := DrainPooledArenas(); err != nil {
		t.Fatalf("initial DrainPooledArenas: %v", err)
	}
	base := ArenaMappedBytes()
	_, _, hitsBefore, missesBefore := PooledArenaStats()

	const size = 4 << 20
	pageSize := os.Getpagesize()

	// Allocate and dirty a few scattered pages (leaving gaps untouched).
	a1, err := allocateArena(size)
	if err != nil {
		t.Fatalf("allocateArena #1: %v", err)
	}
	if got := ArenaMappedBytes() - base; got != size {
		t.Fatalf("after alloc #1 mapped delta=%d, want %d", got, size)
	}
	dirtyOffsets := []int{0, pageSize * 3, pageSize * 17, size - pageSize}
	for _, off := range dirtyOffsets {
		a1[off] = 0xAB
		a1[off+pageSize-1] = 0xCD
	}
	if err := releaseArena(a1); err != nil {
		t.Fatalf("releaseArena #1: %v", err)
	}

	// Pooled mapping remains counted in ArenaMappedBytes until drained.
	idleCount, idleBytes, _, missesAfter := PooledArenaStats()
	if idleCount != 1 || idleBytes != size || missesAfter != missesBefore+1 {
		t.Fatalf("after release #1 stats=(count=%d bytes=%d misses=%d), want (1, %d, %d)",
			idleCount, idleBytes, missesAfter, size, missesBefore+1)
	}
	if got := ArenaMappedBytes() - base; got != size {
		t.Fatalf("while pooled mapped delta=%d, want %d", got, size)
	}

	// Double release of an idle pooled arena must fail without unmapping it.
	if err := releaseArena(a1); err == nil {
		t.Fatal("double releaseArena on pooled mapping succeeded")
	}

	// Re-acquire must hit pool and return zeroed bytes (zero cross-table leak).
	a2, err := allocateArena(size)
	if err != nil {
		t.Fatalf("allocateArena #2: %v", err)
	}
	idleCount, idleBytes, hitsAfter, _ := PooledArenaStats()
	if idleCount != 0 || idleBytes != 0 || hitsAfter != hitsBefore+1 {
		t.Fatalf("after alloc #2 stats=(count=%d bytes=%d hits=%d), want (0, 0, %d)",
			idleCount, idleBytes, hitsAfter, hitsBefore+1)
	}
	for _, off := range dirtyOffsets {
		if a2[off] != 0 || a2[off+pageSize-1] != 0 {
			t.Fatalf("stale byte leaked at offset %d: got (%x, %x)", off, a2[off], a2[off+pageSize-1])
		}
	}
	if err := releaseArena(a2); err != nil {
		t.Fatalf("releaseArena #2: %v", err)
	}

	// DrainPooledArenas unmaps idle entries and drops ArenaMappedBytes back to base.
	if err := DrainPooledArenas(); err != nil {
		t.Fatalf("DrainPooledArenas: %v", err)
	}
	idleCount, idleBytes, _, _ = PooledArenaStats()
	if idleCount != 0 || idleBytes != 0 {
		t.Fatalf("after drain stats=(count=%d bytes=%d), want (0, 0)", idleCount, idleBytes)
	}
	if got := ArenaMappedBytes(); got != base {
		t.Fatalf("after drain ArenaMappedBytes=%d, want %d", got, base)
	}
}

func TestArenaPoolBoundsEnforced(t *testing.T) {
	if !arenaOutsideHeap() {
		t.Skip("heap-fallback platforms do not pool mmap arenas")
	}
	if err := DrainPooledArenas(); err != nil {
		t.Fatalf("initial DrainPooledArenas: %v", err)
	}
	defer func() { _ = DrainPooledArenas() }()

	const size = 4 << 20
	arenas := make([][]byte, arenaPoolMaxEntries+3)
	for i := range arenas {
		a, err := allocateArena(size)
		if err != nil {
			t.Fatalf("allocateArena[%d]: %v", i, err)
		}
		arenas[i] = a
	}
	for i, a := range arenas {
		if err := releaseArena(a); err != nil {
			t.Fatalf("releaseArena[%d]: %v", i, err)
		}
	}
	count, idleBytes, _, _ := PooledArenaStats()
	if count > arenaPoolMaxEntries || idleBytes > arenaPoolMaxBytes {
		t.Fatalf("pool exceeded cap: count=%d (max %d) bytes=%d (max %d)",
			count, arenaPoolMaxEntries, idleBytes, arenaPoolMaxBytes)
	}

	// Verify 3 MiB small-table arenas also pool and MRU eviction retains the
	// newest size while dropping older entries under cap.
	const smallTableSize = 3 << 20
	aSmall, err := allocateArena(smallTableSize)
	if err != nil {
		t.Fatalf("allocateArena(3MiB): %v", err)
	}
	if err := releaseArena(aSmall); err != nil {
		t.Fatalf("releaseArena(3MiB): %v", err)
	}
	_, _, hitsBefore, _ := PooledArenaStats()
	aSmall2, err := allocateArena(smallTableSize)
	if err != nil {
		t.Fatalf("allocateArena(3MiB) #2: %v", err)
	}
	_, _, hitsAfter, _ := PooledArenaStats()
	if hitsAfter != hitsBefore+1 {
		t.Fatalf("expected 3 MiB arena pool hit: before=%d after=%d", hitsBefore, hitsAfter)
	}
	if err := releaseArena(aSmall2); err != nil {
		t.Fatalf("releaseArena(3MiB) #2: %v", err)
	}
}

func BenchmarkArenaReuse4MiB(b *testing.B) {
	if !arenaOutsideHeap() {
		b.Skip("heap-fallback platforms do not pool mmap arenas")
	}
	const size = 4 << 20
	pageSize := os.Getpagesize()

	b.Run("RawMmapMunmap", func(b *testing.B) {
		for b.Loop() {
			a, err := rawAllocateArena(size)
			if err != nil {
				b.Fatal(err)
			}
			for off := 0; off < size; off += pageSize {
				a[off] = 1
			}
			if err := rawReleaseArena(a); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("PooledPrefaulted", func(b *testing.B) {
		defer func() { _ = DrainPooledArenas() }()
		for b.Loop() {
			a, err := allocateArena(size)
			if err != nil {
				b.Fatal(err)
			}
			for off := 0; off < size; off += pageSize {
				a[off] = 1
			}
			if err := releaseArena(a); err != nil {
				b.Fatal(err)
			}
		}
	})
}
