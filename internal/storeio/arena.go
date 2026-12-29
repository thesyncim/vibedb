package storeio

import "github.com/thesyncim/vibemem/arenapool"

const (
	arenaPoolMaxBytes   = arenapool.DefaultMaxPooledBytes
	arenaPoolMaxEntries = arenapool.DefaultMaxPooledEntries
)

func allocateArena(size int) ([]byte, error) { return arenapool.Allocate(size) }

func releaseArena(arena []byte) error { return arenapool.Release(arena) }

func releaseArenaDirectUnmap(arena []byte) error { return arenapool.ReleaseDirectUnmap(arena) }

func reclaimArena(region []byte) { arenapool.Reclaim(region) }

// DrainPooledArenas unmaps every idle pooled arena in the process-wide pool.
func DrainPooledArenas() error { return arenapool.Drain() }

// PooledArenaStats reports current idle count, idle mapped bytes, and lifetime
// exact-size pool hits and misses.
func PooledArenaStats() (count int, idleBytes, hits, misses uint64) {
	s := arenapool.Stats()
	return s.Count, s.IdleBytes, s.Hits, s.Misses
}
