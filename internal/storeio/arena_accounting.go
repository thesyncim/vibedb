package storeio

import "sync/atomic"

// arenaMappedBytes is the process-wide live byte total of anonymous arenas
// (page-cache slots, portable device buffers, io_uring fixed buffers and write
// vectors). Heap-fallback platforms never change it; fd-backed io_uring ring
// mappings are kernel queue memory and are deliberately not counted.
var arenaMappedBytes atomic.Int64

// ArenaMappedBytes returns the live bytes of anonymous arena memory currently
// mapped outside the Go heap: the sum of capacities of every successful arena
// mapping not yet successfully unmapped. It is a single atomic load and is
// zero on platforms whose arenas live on the Go heap. Mapped bytes are an
// upper bound on resident bytes: untouched pages are reserved, not resident.
func ArenaMappedBytes() uint64 {
	return uint64(max(arenaMappedBytes.Load(), 0))
}
