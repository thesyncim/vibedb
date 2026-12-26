package storeio

import "github.com/thesyncim/vibedb/internal/memlife"

// ArenaMappedBytes returns the live bytes of anonymous arena memory currently
// mapped outside the Go heap: the sum of capacities of every successful arena
// mapping not yet successfully unmapped. It is a single atomic load and is
// zero on platforms whose arenas live on the Go heap. Mapped bytes are an
// upper bound on resident bytes: untouched pages are reserved, not resident.
func ArenaMappedBytes() uint64 {
	return memlife.LiveBytes(memlife.TagStoreIOArena)
}
