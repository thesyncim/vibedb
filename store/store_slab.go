package store

import (
	"math"
	"sync"

	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	// storeSlabMinBytes is the threshold for backing strictly-scoped byte
	// buffers with the shared memlife.TieredSlab.
	storeSlabMinBytes = 64 << 10
	// storeSlabSmallSlots bounds the 64 KiB tier at 2 MiB.
	storeSlabSmallSlots = 32
	// storeSlabLargeBytes and storeSlabLargeSlots bound the 256 KiB tier at
	// 4 MiB. Larger scoped regions spill through MmapBackend and fall back to
	// the tracked Go heap when exhausted or unavailable.
	storeSlabLargeBytes = 256 << 10
	storeSlabLargeSlots = 16
)

var (
	storeSlabOnce sync.Once
	storeSlabPool *memlife.TieredSlab
)

func sharedStoreSlab() *memlife.TieredSlab {
	storeSlabOnce.Do(func() {
		s, err := memlife.NewTieredSlab(
			memlife.TagStorageSlab,
			[]memlife.SlabTier{
				{Size: storeSlabMinBytes, Capacity: storeSlabSmallSlots},
				{Size: storeSlabLargeBytes, Capacity: storeSlabLargeSlots},
			},
			true,
		)
		if err == nil {
			storeSlabPool = s
		}
	})
	return storeSlabPool
}

// acquireStoreSlab returns a zeroed memlife.SlabLease of length minBytes
// backed by the shared TieredSlab when minBytes >= storeSlabMinBytes.
// Callers must pair acquireStoreSlab with Release before returning.
func acquireStoreSlab(minBytes int) memlife.SlabLease {
	if minBytes <= 0 {
		return memlife.SlabLease{}
	}
	if minBytes >= storeSlabMinBytes {
		if pool := sharedStoreSlab(); pool != nil {
			lease := pool.Acquire(minBytes)
			clear(lease.Bytes())
			return lease
		}
	}
	return memlife.SlabLease{}
}

// storeSlabBuf holds a transient fixed-stride array backed by a bounded off-heap
// slab when its byte size reaches storeSlabMinBytes, falling back to a Go slice.
type storeSlabBuf[T any] struct {
	heap   []T
	slab   memlife.SlabLease
	n      int
	stride int
}

func newStoreSlabBuf[T any](n, stride int, fill bool) storeSlabBuf[T] {
	if n <= 0 {
		return storeSlabBuf[T]{stride: stride}
	}
	if n <= math.MaxInt/stride && n*stride >= storeSlabMinBytes {
		if slab := acquireStoreSlab(n * stride); slab.Bytes() != nil {
			out := storeSlabBuf[T]{slab: slab, stride: stride}
			if fill {
				out.n = n
			}
			return out
		}
	}
	var heap []T
	if fill {
		heap = make([]T, n)
		return storeSlabBuf[T]{heap: heap, n: n, stride: stride}
	}
	return storeSlabBuf[T]{heap: make([]T, 0, n), stride: stride}
}

func (b storeSlabBuf[T]) len() int { return b.n }

func (b *storeSlabBuf[T]) release() {
	b.slab.Release()
	b.heap = nil
	b.n = 0
}
