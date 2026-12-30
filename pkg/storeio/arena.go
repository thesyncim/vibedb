package storeio

import (
	"github.com/thesyncim/vibedb/internal/storemem"
	"github.com/thesyncim/vibekit/nodemem"
	"github.com/thesyncim/vibekit/resourceguard"
	"github.com/thesyncim/vibemem/arenapool"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	arenaPoolMaxBytes   = arenapool.DefaultMaxPooledBytes
	arenaPoolMaxEntries = arenapool.DefaultMaxPooledEntries
)

func allocateArena(size int) ([]byte, error) { return arenapool.Allocate(size) }

func releaseArena(arena []byte) error { return arenapool.Release(arena) }

func releaseArenaDirectUnmap(arena []byte) error { return arenapool.ReleaseDirectUnmap(arena) }

// DrainPooledArenas unmaps every idle pooled arena in the process-wide pool.
func DrainPooledArenas() error { return arenapool.Drain() }

// PooledArenaStats reports current idle count, idle mapped bytes, and lifetime
// exact-size pool hits and misses.
func PooledArenaStats() (count int, idleBytes, hits, misses uint64) {
	s := arenapool.Stats()
	return s.Count, s.IdleBytes, s.Hits, s.Misses
}

func init() {
	nodemem.SetOffHeapStats(offHeapStatsSnapshot)
	resourceguard.SetOffHeapMappedBytes(offHeapMappedBytes)
}

func offHeapMappedBytes() uint64 {
	return storemem.MappedBytes() + ArenaMappedBytes()
}

func offHeapStatsSnapshot() nodemem.OffHeapStats {
	s := memlife.Snapshot()
	return nodemem.OffHeapStats{
		Epoch:              s.Epoch,
		TotalLiveBytes:     s.TotalLiveBytes,
		TotalLiveAllocs:    s.TotalLiveAllocs,
		TotalPeakBytes:     s.TotalPeakBytes,
		TotalAllocs:        s.TotalAllocs,
		TotalFrees:         s.TotalFrees,
		TotalDoubleFrees:   s.TotalDoubleFrees,
		TotalUseAfterClose: s.TotalUseAfterClose,
	}
}

// ArenaMappedBytes returns the live bytes of anonymous arena memory currently
// mapped outside the Go heap: the sum of capacities of every successful arena
// mapping not yet successfully unmapped. It is a single atomic load and is
// zero on platforms whose arenas live on the Go heap. Mapped bytes are an
// upper bound on resident bytes: untouched pages are reserved, not resident.
func ArenaMappedBytes() uint64 {
	return memlife.LiveBytes(memlife.TagStoreIOArena)
}
