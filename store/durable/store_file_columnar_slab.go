package durable

import (
	"sync"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// columnarSlabMinBytes is the threshold for backing strictly-scoped
	// columnar byte buffers with the shared memlife.TieredSlab.
	columnarSlabMinBytes = 64 << 10
	// columnarLeafSlabSlots bounds the 64 KiB leaf-buffer tier at 4 MiB.
	columnarLeafSlabSlots = 64
	// columnarOverflowSlabBytes and columnarOverflowSlabSlots bound the
	// 256 KiB overflow/readback tier at 4 MiB. Larger strictly-scoped
	// buffers spill through MmapBackend and fall back to tracked Go heap.
	columnarOverflowSlabBytes = 256 << 10
	columnarOverflowSlabSlots = 16
)

var (
	columnarSlabOnce sync.Once
	columnarSlabPool *memlife.TieredSlab
)

func sharedColumnarSlab() *memlife.TieredSlab {
	columnarSlabOnce.Do(func() {
		s, err := memlife.NewTieredSlab(
			memlife.TagStorageSlab,
			[]memlife.SlabTier{
				{Size: storeio.CommonPrimaryLeafMaxExtentBytes, Capacity: columnarLeafSlabSlots},
				{Size: columnarOverflowSlabBytes, Capacity: columnarOverflowSlabSlots},
			},
			true,
		)
		if err == nil {
			columnarSlabPool = s
		}
	})
	return columnarSlabPool
}

// acquireColumnarSlab returns a memlife.SlabLease of length minBytes backed by
// the shared TieredSlab when minBytes >= columnarSlabMinBytes. Callers must
// pair acquireColumnarSlab with Release before returning.
func acquireColumnarSlab(minBytes int) memlife.SlabLease {
	if minBytes <= 0 {
		return memlife.SlabLease{}
	}
	if minBytes >= columnarSlabMinBytes {
		if pool := sharedColumnarSlab(); pool != nil {
			return pool.Acquire(minBytes)
		}
	}
	return memlife.SlabLease{}
}
