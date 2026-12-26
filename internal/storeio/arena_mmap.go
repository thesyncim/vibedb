//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package storeio

import (
	"os"
	"runtime"
	"sync"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	// Keep small mappings (including 4 KiB..2 MiB accounting and cold-residency
	// tests) on the direct mmap/munmap path so their residency and release
	// behavior remain completely unchanged, while pooling small-table arenas
	// starting at 3 MiB.
	arenaPoolMinSize        = 3 << 20
	arenaPoolMaxSingleBytes = 128 << 20
	arenaPoolMaxBytes       = 256 << 20
	arenaPoolMaxEntries     = 8
)

type pooledArena struct {
	ptr   uintptr
	arena []byte
}

var (
	arenaPoolMu        sync.Mutex
	arenaPoolLive      map[uintptr]int
	arenaPoolReleasing map[uintptr]struct{}
	arenaPoolDebugIDs  map[uintptr]uint64
	arenaPoolIdle      []pooledArena
	arenaPoolIdleBytes int64
	arenaPoolHits      uint64
	arenaPoolMisses    uint64
	mincoreScratchMu   sync.Mutex
	mincoreScratch     []byte
	munmapFunc         = syscall.Munmap
)

func munmapRetry(arena []byte) error {
	for {
		err := munmapFunc(arena)
		if err != syscall.EINTR {
			return err
		}
	}
}

func recordArenaDebugAlloc(arena []byte) {
	if len(arena) == 0 || !memlife.DebugTrackingEnabled() {
		return
	}
	ptr := uintptr(unsafe.Pointer(&arena[0]))
	runtime.KeepAlive(arena)
	id := memlife.TrackDebugAlloc(memlife.TagStoreIOArena, uint64(cap(arena)))
	arenaPoolMu.Lock()
	if arenaPoolDebugIDs == nil {
		arenaPoolDebugIDs = make(map[uintptr]uint64)
	}
	arenaPoolDebugIDs[ptr] = id
	arenaPoolMu.Unlock()
}

func recordArenaDebugFree(arena []byte) {
	if len(arena) == 0 {
		return
	}
	ptr := uintptr(unsafe.Pointer(&arena[0]))
	runtime.KeepAlive(arena)
	arenaPoolMu.Lock()
	var id uint64
	if arenaPoolDebugIDs != nil {
		id = arenaPoolDebugIDs[ptr]
		if id != 0 {
			delete(arenaPoolDebugIDs, ptr)
		}
	}
	arenaPoolMu.Unlock()
	if id != 0 {
		memlife.TrackDebugFree(memlife.TagStoreIOArena, id)
	}
}

// allocateArena returns an anonymous read/write mapping of size bytes.
// For mappings in [arenaPoolMinSize, arenaPoolMaxSingleBytes], it reuses
// exact-size pre-faulted mappings released by prior callers so subsequent
// table creates and bulk ingests avoid repeated OS zero-fill soft page faults.
// ArenaMappedBytes always counts every successful mmap not yet unmapped,
// including idle pooled mappings.
func allocateArena(size int) ([]byte, error) {
	if size <= 0 {
		return nil, syscall.EINVAL
	}
	if size >= arenaPoolMinSize && size <= arenaPoolMaxSingleBytes {
		arenaPoolMu.Lock()
		for i := len(arenaPoolIdle) - 1; i >= 0; i-- {
			entry := arenaPoolIdle[i]
			if cap(entry.arena) == size {
				last := len(arenaPoolIdle) - 1
				arenaPoolIdle[i] = arenaPoolIdle[last]
				arenaPoolIdle[last] = pooledArena{}
				arenaPoolIdle = arenaPoolIdle[:last]
				arenaPoolIdleBytes -= int64(size)
				if arenaPoolLive == nil {
					arenaPoolLive = make(map[uintptr]int)
				}
				arenaPoolLive[entry.ptr] = size
				arenaPoolHits++
				arenaPoolMu.Unlock()
				return entry.arena, nil
			}
		}
		arenaPoolMisses++
		arenaPoolMu.Unlock()
	}

	arena, err := syscall.Mmap(-1, 0, size, syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_PRIVATE|syscall.MAP_ANON)
	if err != nil {
		return nil, err
	}
	memlife.AddLive(memlife.TagStoreIOArena, uint64(cap(arena)))
	recordArenaDebugAlloc(arena)
	if size >= arenaPoolMinSize && size <= arenaPoolMaxSingleBytes &&
		len(arena) > 0 && len(arena) == cap(arena) {
		ptr := uintptr(unsafe.Pointer(&arena[0]))
		runtime.KeepAlive(arena)
		arenaPoolMu.Lock()
		if arenaPoolLive == nil {
			arenaPoolLive = make(map[uintptr]int)
		}
		arenaPoolLive[ptr] = cap(arena)
		arenaPoolMu.Unlock()
	}
	return arena, nil
}

// releaseArena returns a pooled-eligible mapping to the bounded idle pool
// after clearing every resident OS page via mincore (without faulting virgin
// pages, preventing cross-table data leakage). Untracked slices, double
// releases, oversized mappings, or slices when the pool is full with an entry
// of the same size fall straight through to syscall.Munmap, preserving exact
// ArenaMappedBytes accounting.
func releaseArena(arena []byte) error {
	return releaseArenaWithPolicy(arena, false)
}

// releaseArenaDirectUnmap unmaps arena immediately without running
// clearResidentArenaPages or returning it to the idle pool. Callers use it
// only when closing doomed resources whose mappings will not be reused; the OS
// kernel reclaims and zero-fills unmapped pages automatically.
func releaseArenaDirectUnmap(arena []byte) error {
	return releaseArenaWithPolicy(arena, true)
}

func isIdleArenaLocked(ptr uintptr) bool {
	for _, entry := range arenaPoolIdle {
		if entry.ptr == ptr {
			return true
		}
	}
	return false
}

func releaseArenaWithPolicy(arena []byte, directUnmap bool) error {
	if len(arena) > 0 && len(arena) == cap(arena) &&
		cap(arena) >= arenaPoolMinSize && cap(arena) <= arenaPoolMaxSingleBytes {
		ptr := uintptr(unsafe.Pointer(&arena[0]))
		runtime.KeepAlive(arena)

		arenaPoolMu.Lock()
		if _, busy := arenaPoolReleasing[ptr]; busy {
			arenaPoolMu.Unlock()
			memlife.RecordDoubleFree(memlife.TagStoreIOArena)
			return syscall.EINVAL
		}
		wantCap, tracked := arenaPoolLive[ptr]
		if !tracked && isIdleArenaLocked(ptr) {
			arenaPoolMu.Unlock()
			memlife.RecordDoubleFree(memlife.TagStoreIOArena)
			return syscall.EINVAL
		}
		canPool := !directUnmap && tracked && wantCap == cap(arena)
		if canPool &&
			(len(arenaPoolIdle) >= arenaPoolMaxEntries ||
				arenaPoolIdleBytes+int64(cap(arena)) > arenaPoolMaxBytes) {
			// Skip clearing and churning the pool when it is already full and
			// holds a warm zeroed arena of the exact same size.
			for _, entry := range arenaPoolIdle {
				if cap(entry.arena) == cap(arena) {
					canPool = false
					break
				}
			}
		}
		if canPool {
			if arenaPoolReleasing == nil {
				arenaPoolReleasing = make(map[uintptr]struct{})
			}
			arenaPoolReleasing[ptr] = struct{}{}
		}
		arenaPoolMu.Unlock()

		if canPool {
			cleared := clearResidentArenaPages(arena)
			var evictedBuf [arenaPoolMaxEntries]pooledArena
			evicted := evictedBuf[:0]
			arenaPoolMu.Lock()
			delete(arenaPoolReleasing, ptr)
			if cleared {
				if curCap, stillLive := arenaPoolLive[ptr]; stillLive && curCap == cap(arena) {
					delete(arenaPoolLive, ptr)
					// Evict the oldest (coldest) idle entries to keep the most
					// recently used hot arena resident within the byte/entry caps.
					for len(arenaPoolIdle) > 0 &&
						(len(arenaPoolIdle) >= arenaPoolMaxEntries ||
							arenaPoolIdleBytes+int64(cap(arena)) > arenaPoolMaxBytes) {
						cold := arenaPoolIdle[0]
						copy(arenaPoolIdle, arenaPoolIdle[1:])
						arenaPoolIdle[len(arenaPoolIdle)-1] = pooledArena{}
						arenaPoolIdle = arenaPoolIdle[:len(arenaPoolIdle)-1]
						arenaPoolIdleBytes -= int64(cap(cold.arena))
						evicted = append(evicted, cold)
					}
					arenaPoolIdle = append(arenaPoolIdle, pooledArena{ptr: ptr, arena: arena})
					arenaPoolIdleBytes += int64(cap(arena))
					arenaPoolMu.Unlock()
					var failedEvictedBuf [arenaPoolMaxEntries]pooledArena
					failedEvicted := failedEvictedBuf[:0]
					for _, cold := range evicted {
						if err := munmapRetry(cold.arena); err == nil {
							memlife.SubLive(memlife.TagStoreIOArena, uint64(cap(cold.arena)))
							recordArenaDebugFree(cold.arena)
						} else {
							failedEvicted = append(failedEvicted, cold)
						}
					}
					if len(failedEvicted) > 0 {
						arenaPoolMu.Lock()
						// Keep failed unmaps at the front (oldest) so FIFO
						// eviction retries them before dropping hotter arenas.
						retained := make([]pooledArena, len(failedEvicted)+len(arenaPoolIdle))
						copy(retained, failedEvicted)
						copy(retained[len(failedEvicted):], arenaPoolIdle)
						arenaPoolIdle = retained
						for _, cold := range failedEvicted {
							arenaPoolIdleBytes += int64(cap(cold.arena))
						}
						arenaPoolMu.Unlock()
					}
					return nil
				}
			}
			// Never unmap an arena that another caller already returned to the idle pool.
			if isIdleArenaLocked(ptr) {
				arenaPoolMu.Unlock()
				memlife.RecordDoubleFree(memlife.TagStoreIOArena)
				return syscall.EINVAL
			}
			arenaPoolMu.Unlock()
		}

		if err := munmapRetry(arena); err != nil {
			return err
		}
		memlife.SubLive(memlife.TagStoreIOArena, uint64(cap(arena)))
		recordArenaDebugFree(arena)
		if tracked {
			arenaPoolMu.Lock()
			delete(arenaPoolLive, ptr)
			arenaPoolMu.Unlock()
		}
		return nil
	}

	if err := munmapRetry(arena); err != nil {
		return err
	}
	memlife.SubLive(memlife.TagStoreIOArena, uint64(cap(arena)))
	recordArenaDebugFree(arena)
	return nil
}

// clearResidentArenaPages zeroes only OS pages already resident in RAM so
// returning an arena to the pool never leaks prior table contents and never
// faults untouched tail pages. Returns false if mincore fails.
func clearResidentArenaPages(arena []byte) bool {
	if len(arena) == 0 {
		return true
	}
	pageSize := os.Getpagesize()
	if pageSize <= 0 {
		return false
	}
	numPages := (len(arena) + pageSize - 1) / pageSize

	mincoreScratchMu.Lock()
	defer mincoreScratchMu.Unlock()
	if cap(mincoreScratch) < numPages {
		mincoreScratch = make([]byte, numPages)
	}
	vec := mincoreScratch[:numPages]
	clear(vec)

	var errno syscall.Errno
	for {
		_, _, errno = unix.Syscall(
			unix.SYS_MINCORE,
			uintptr(unsafe.Pointer(&arena[0])),
			uintptr(len(arena)),
			uintptr(unsafe.Pointer(&vec[0])),
		)
		if errno != unix.EINTR {
			break
		}
	}
	runtime.KeepAlive(arena)
	runtime.KeepAlive(vec)
	if errno != 0 {
		return false
	}

	for i := 0; i < numPages; {
		if vec[i]&1 == 0 {
			i++
			continue
		}
		start := i * pageSize
		j := i + 1
		for j < numPages && vec[j]&1 != 0 {
			j++
		}
		end := min(j*pageSize, len(arena))
		clear(arena[start:end])
		i = j
	}
	return true
}

// DrainPooledArenas unmaps every idle pooled arena and updates
// ArenaMappedBytes accordingly. On error it retains any un-unmapped arenas in
// the idle pool (and charged in ArenaMappedBytes) so callers can retry, and
// returns the first error encountered.
func DrainPooledArenas() error {
	arenaPoolMu.Lock()
	idle := arenaPoolIdle
	arenaPoolIdle = nil
	arenaPoolIdleBytes = 0
	arenaPoolMu.Unlock()

	var firstErr error
	var retained []pooledArena
	for _, entry := range idle {
		if err := munmapRetry(entry.arena); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			retained = append(retained, entry)
			continue
		}
		memlife.SubLive(memlife.TagStoreIOArena, uint64(cap(entry.arena)))
		recordArenaDebugFree(entry.arena)
	}
	if len(retained) > 0 {
		arenaPoolMu.Lock()
		for _, entry := range retained {
			arenaPoolIdle = append(arenaPoolIdle, entry)
			arenaPoolIdleBytes += int64(cap(entry.arena))
		}
		arenaPoolMu.Unlock()
	}
	return firstErr
}

// PooledArenaStats reports current idle count, idle mapped bytes, and lifetime
// exact-size pool hits and misses.
func PooledArenaStats() (count int, idleBytes, hits, misses uint64) {
	arenaPoolMu.Lock()
	count = len(arenaPoolIdle)
	idleBytes = uint64(max(arenaPoolIdleBytes, 0))
	hits = arenaPoolHits
	misses = arenaPoolMisses
	arenaPoolMu.Unlock()
	return count, idleBytes, hits, misses
}

// reclaimArena advises the OS kernel to discard physical backing pages for an
// evicted clean slice of an anonymous mmap arena, returning RSS immediately.
func reclaimArena(region []byte) {
	if len(region) == 0 {
		return
	}
	_ = unix.Madvise(region, unix.MADV_DONTNEED)
}
