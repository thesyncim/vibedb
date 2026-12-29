//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package storeio

import (
	"errors"
	"os"
	"syscall"
	"testing"
)

// rawAllocateArena and rawReleaseArena are the arena map/unmap pair without
// accounting.
func rawAllocateArena(size int) ([]byte, error) {
	return syscall.Mmap(-1, 0, size, syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_PRIVATE|syscall.MAP_ANON)
}

func rawReleaseArena(arena []byte) error { return syscall.Munmap(arena) }

func TestArenaDirectUnmapTracksAndRejectsIdleDoubleRelease(t *testing.T) {
	if err := DrainPooledArenas(); err != nil {
		t.Fatalf("initial DrainPooledArenas: %v", err)
	}
	defer func() { _ = DrainPooledArenas() }()
	base := ArenaMappedBytes()
	const size = 4 << 20

	// Direct unmap bypasses the idle pool and immediately returns mapped bytes.
	a1, err := allocateArena(size)
	if err != nil {
		t.Fatalf("allocateArena #1: %v", err)
	}
	a1[0] = 0x5A
	if err := releaseArenaDirectUnmap(a1); err != nil {
		t.Fatalf("releaseArenaDirectUnmap #1: %v", err)
	}
	if count, idleBytes, _, _ := PooledArenaStats(); count != 0 || idleBytes != 0 {
		t.Fatalf("after direct unmap pool = (count=%d bytes=%d), want (0, 0)", count, idleBytes)
	}
	if got := ArenaMappedBytes(); got != base {
		t.Fatalf("after direct unmap ArenaMappedBytes = %d, want %d", got, base)
	}

	// Direct unmap must reject an idle pooled arena with EINVAL without unmapping it.
	a2, err := allocateArena(size)
	if err != nil {
		t.Fatalf("allocateArena #2: %v", err)
	}
	if err := releaseArena(a2); err != nil {
		t.Fatalf("releaseArena #2: %v", err)
	}
	if err := releaseArenaDirectUnmap(a2); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("releaseArenaDirectUnmap on idle pooled arena = %v, want EINVAL", err)
	}
	if count, idleBytes, _, _ := PooledArenaStats(); count != 1 || idleBytes != size {
		t.Fatalf("after rejected direct unmap pool = (count=%d bytes=%d), want (1, %d)", count, idleBytes, size)
	}
	if got := ArenaMappedBytes() - base; got != size {
		t.Fatalf("after rejected direct unmap mapped delta = %d, want %d", got, size)
	}
}

func TestArenaPoolFullSameSizeUnmapsDirectly(t *testing.T) {
	if err := DrainPooledArenas(); err != nil {
		t.Fatalf("initial DrainPooledArenas: %v", err)
	}
	defer func() { _ = DrainPooledArenas() }()
	base := ArenaMappedBytes()
	const size = 4 << 20

	arenas := make([][]byte, arenaPoolMaxEntries+1)
	for i := range arenas {
		a, err := allocateArena(size)
		if err != nil {
			t.Fatalf("allocateArena[%d]: %v", i, err)
		}
		arenas[i] = a
	}
	for i := range arenaPoolMaxEntries {
		if err := releaseArena(arenas[i]); err != nil {
			t.Fatalf("releaseArena[%d]: %v", i, err)
		}
	}
	extra := arenas[arenaPoolMaxEntries]
	extra[0] = 0xEF
	if err := releaseArena(extra); err != nil {
		t.Fatalf("releaseArena extra: %v", err)
	}
	count, idleBytes, _, _ := PooledArenaStats()
	if count != arenaPoolMaxEntries || idleBytes != arenaPoolMaxEntries*size {
		t.Fatalf("pool = (count=%d bytes=%d), want (%d, %d)",
			count, idleBytes, arenaPoolMaxEntries, arenaPoolMaxEntries*size)
	}
	if got := ArenaMappedBytes() - base; got != arenaPoolMaxEntries*size {
		t.Fatalf("mapped delta = %d, want %d", got, arenaPoolMaxEntries*size)
	}
}

func TestPageCacheCloseDiscardBypassesPool(t *testing.T) {
	if err := DrainPooledArenas(); err != nil {
		t.Fatalf("initial DrainPooledArenas: %v", err)
	}
	defer func() { _ = DrainPooledArenas() }()
	base := ArenaMappedBytes()
	const resident = 4 << 20

	file, err := os.CreateTemp(t.TempDir(), "page-cache-discard-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	var storeID [16]byte
	storeID[0] = 1
	cache, err := NewPageCache(file, PageCacheOptions{
		StoreID:       storeID,
		PageSize:      4096,
		ResidentBytes: resident,
	})
	if err != nil {
		t.Fatalf("NewPageCache: %v", err)
	}
	if got := ArenaMappedBytes() - base; got != resident {
		_ = cache.CloseDiscard()
		t.Fatalf("after NewPageCache mapped delta = %d, want %d", got, resident)
	}
	if err := cache.CloseDiscard(); err != nil {
		t.Fatalf("CloseDiscard: %v", err)
	}
	if count, idleBytes, _, _ := PooledArenaStats(); count != 0 || idleBytes != 0 {
		t.Fatalf("after CloseDiscard pool = (count=%d bytes=%d), want (0, 0)", count, idleBytes)
	}
	if got := ArenaMappedBytes(); got != base {
		t.Fatalf("after CloseDiscard ArenaMappedBytes = %d, want %d", got, base)
	}
	// Repeated close calls stay idempotent.
	if err := cache.CloseDiscard(); err != nil {
		t.Fatalf("second CloseDiscard: %v", err)
	}
	if err := cache.Close(); err != nil {
		t.Fatalf("Close after CloseDiscard: %v", err)
	}
}

func TestArenaMunmapRetriesEINTR(t *testing.T) {
	if err := DrainPooledArenas(); err != nil {
		t.Fatalf("initial DrainPooledArenas: %v", err)
	}
	defer func() { _ = DrainPooledArenas() }()
	base := ArenaMappedBytes()
	const size = 4 << 20

	origMunmap := munmapFunc
	t.Cleanup(func() { munmapFunc = origMunmap })
	calls := 0
	munmapFunc = func(b []byte) error {
		calls++
		if calls <= 2 {
			return syscall.EINTR
		}
		return origMunmap(b)
	}

	arena, err := allocateArena(size)
	if err != nil {
		t.Fatalf("allocateArena: %v", err)
	}
	if err := releaseArenaDirectUnmap(arena); err != nil {
		t.Fatalf("releaseArenaDirectUnmap with EINTR: %v", err)
	}
	if calls != 3 {
		t.Fatalf("munmap calls = %d, want 3 (2 EINTR + 1 success)", calls)
	}
	if got := ArenaMappedBytes(); got != base {
		t.Fatalf("ArenaMappedBytes = %d, want %d", got, base)
	}
}

func TestArenaDrainRetainsFailedMunmap(t *testing.T) {
	if err := DrainPooledArenas(); err != nil {
		t.Fatalf("initial DrainPooledArenas: %v", err)
	}
	defer func() { _ = DrainPooledArenas() }()
	base := ArenaMappedBytes()
	const size = 4 << 20

	arena, err := allocateArena(size)
	if err != nil {
		t.Fatalf("allocateArena: %v", err)
	}
	if err := releaseArena(arena); err != nil {
		t.Fatalf("releaseArena: %v", err)
	}

	origMunmap := munmapFunc
	t.Cleanup(func() { munmapFunc = origMunmap })
	munmapFunc = func([]byte) error { return syscall.EIO }

	if err := DrainPooledArenas(); !errors.Is(err, syscall.EIO) {
		t.Fatalf("DrainPooledArenas err = %v, want EIO", err)
	}
	if count, idleBytes, _, _ := PooledArenaStats(); count != 1 || idleBytes != size {
		t.Fatalf("after failed drain pool = (count=%d bytes=%d), want (1, %d)", count, idleBytes, size)
	}
	if got := ArenaMappedBytes() - base; got != size {
		t.Fatalf("after failed drain mapped delta = %d, want %d", got, size)
	}

	munmapFunc = origMunmap
	if err := DrainPooledArenas(); err != nil {
		t.Fatalf("retry DrainPooledArenas: %v", err)
	}
	if count, idleBytes, _, _ := PooledArenaStats(); count != 0 || idleBytes != 0 {
		t.Fatalf("after retry drain pool = (count=%d bytes=%d), want (0, 0)", count, idleBytes)
	}
	if got := ArenaMappedBytes(); got != base {
		t.Fatalf("after retry drain ArenaMappedBytes = %d, want %d", got, base)
	}
}

func TestArenaEvictionRetainsFailedMunmapAtFront(t *testing.T) {
	if err := DrainPooledArenas(); err != nil {
		t.Fatalf("initial DrainPooledArenas: %v", err)
	}
	defer func() { _ = DrainPooledArenas() }()
	base := ArenaMappedBytes()

	arenas := make([][]byte, arenaPoolMaxEntries+1)
	for i := range arenaPoolMaxEntries {
		// Distinct sizes force eviction when the final arena is released.
		size := (4 + i) << 20
		a, err := allocateArena(size)
		if err != nil {
			t.Fatalf("allocateArena[%d]: %v", i, err)
		}
		arenas[i] = a
	}
	lastSize := (4 + arenaPoolMaxEntries) << 20
	last, err := allocateArena(lastSize)
	if err != nil {
		t.Fatalf("allocateArena last: %v", err)
	}
	arenas[arenaPoolMaxEntries] = last

	for i := range arenaPoolMaxEntries {
		if err := releaseArena(arenas[i]); err != nil {
			t.Fatalf("releaseArena[%d]: %v", i, err)
		}
	}
	oldestPtr := arenaPoolIdle[0].ptr
	var totalBytes int64
	for _, a := range arenas {
		totalBytes += int64(cap(a))
	}

	origMunmap := munmapFunc
	t.Cleanup(func() { munmapFunc = origMunmap })
	munmapFunc = func([]byte) error { return syscall.EIO }

	if err := releaseArena(last); err != nil {
		t.Fatalf("releaseArena last: %v", err)
	}
	munmapFunc = origMunmap

	arenaPoolMu.Lock()
	frontPtr := arenaPoolIdle[0].ptr
	count := len(arenaPoolIdle)
	idleBytes := arenaPoolIdleBytes
	arenaPoolMu.Unlock()
	if frontPtr != oldestPtr {
		t.Fatalf("failed evicted arena was not retained at front of idle pool")
	}
	if count != arenaPoolMaxEntries+1 || idleBytes != totalBytes {
		t.Fatalf("pool = (count=%d bytes=%d), want (%d, %d)",
			count, idleBytes, arenaPoolMaxEntries+1, totalBytes)
	}
	if got := ArenaMappedBytes() - base; got != uint64(totalBytes) {
		t.Fatalf("mapped delta = %d, want %d", got, totalBytes)
	}
}
