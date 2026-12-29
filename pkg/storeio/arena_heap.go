//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd

package storeio

func allocateArena(size int) ([]byte, error) { return make([]byte, size), nil }

func releaseArena([]byte) error { return nil }

func releaseArenaDirectUnmap([]byte) error { return nil }

func reclaimArena([]byte) {}

// DrainPooledArenas is a no-op on heap-fallback platforms.
func DrainPooledArenas() error { return nil }

// PooledArenaStats returns zeros on heap-fallback platforms.
func PooledArenaStats() (count int, idleBytes, hits, misses uint64) { return 0, 0, 0, 0 }
