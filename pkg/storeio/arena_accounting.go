package storeio

import (
	"github.com/thesyncim/vibedb/internal/storemem"
	"github.com/thesyncim/vibekit/nodemem"
	"github.com/thesyncim/vibekit/resourceguard"
	"github.com/thesyncim/vibemem/memlife"
)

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
