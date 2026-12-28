package store

import (
	"sync"

	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	// storeSlabMinBytes is the threshold for backing strictly-scoped byte
	// buffers with bounded memlife off-heap slabs or mmap regions.
	storeSlabMinBytes = 64 << 10
	// storeSlabSmallSlots bounds the 64 KiB slab pool at 2 MiB.
	storeSlabSmallSlots = 32
	// storeSlabLargeBytes and storeSlabLargeSlots bound the 256 KiB slab pool
	// at 4 MiB. Larger scoped regions use storeSlabMmap and fall back to the
	// Go heap on allocation error.
	storeSlabLargeBytes = 256 << 10
	storeSlabLargeSlots = 16
)

var (
	storeSlabSmallOnce sync.Once
	storeSlabSmallPool *memlife.OffHeapSlab
	storeSlabLargeOnce sync.Once
	storeSlabLargePool *memlife.OffHeapSlab
	storeSlabMmap      = memlife.NewMmapBackend()
)

func sharedStoreSmallSlab() *memlife.OffHeapSlab {
	storeSlabSmallOnce.Do(func() {
		s, err := memlife.NewOffHeapSlab(
			memlife.TagStorageSlab,
			storeSlabMinBytes,
			storeSlabSmallSlots,
			true,
		)
		if err == nil {
			storeSlabSmallPool = s
		}
	})
	return storeSlabSmallPool
}

func sharedStoreLargeSlab() *memlife.OffHeapSlab {
	storeSlabLargeOnce.Do(func() {
		s, err := memlife.NewOffHeapSlab(
			memlife.TagStorageSlab,
			storeSlabLargeBytes,
			storeSlabLargeSlots,
			true,
		)
		if err == nil {
			storeSlabLargePool = s
		}
	})
	return storeSlabLargePool
}

// storeSlabLease owns one strictly-scoped byte buffer backed by a bounded
// memlife.OffHeapSlab slot (64 KiB or 256 KiB), a memlife.MmapBackend region
// (> 256 KiB), or a Go heap slice on fallback or sizes below 64 KiB.
// Callers must pair acquireStoreSlab with release before returning.
type storeSlabLease struct {
	buf    []byte
	pool   *memlife.OffHeapSlab
	handle memlife.SlabHandle
	region *memlife.Region
}

// acquireStoreSlab returns a zeroed byte slice of length minBytes backed by
// an off-heap slab or mmap region when minBytes >= storeSlabMinBytes.
func acquireStoreSlab(minBytes int) storeSlabLease {
	if minBytes <= 0 {
		return storeSlabLease{}
	}
	if minBytes >= storeSlabMinBytes {
		if minBytes <= storeSlabMinBytes {
			if pool := sharedStoreSmallSlab(); pool != nil {
				if h, buf, ok := pool.Alloc(); ok {
					out := buf[:minBytes:len(buf)]
					clear(out)
					return storeSlabLease{buf: out, pool: pool, handle: h}
				}
			}
		} else if minBytes <= storeSlabLargeBytes {
			if pool := sharedStoreLargeSlab(); pool != nil {
				if h, buf, ok := pool.Alloc(); ok {
					out := buf[:minBytes:len(buf)]
					clear(out)
					return storeSlabLease{buf: out, pool: pool, handle: h}
				}
			}
		} else {
			if reg, err := storeSlabMmap.Alloc(minBytes, memlife.TagStorageSlab); err == nil {
				if buf, err := reg.Bytes(); err == nil {
					out := buf[:minBytes:len(buf)]
					clear(out)
					return storeSlabLease{buf: out, region: reg}
				}
				_ = reg.Close()
			}
		}
	}
	return storeSlabLease{buf: make([]byte, minBytes)}
}

// offHeap reports whether the lease is backed by a tracked off-heap pool or
// mmap region rather than a Go heap fallback slice.
func (l *storeSlabLease) offHeap() bool {
	return l.pool != nil || l.region != nil
}

// release returns the backing slot or unmaps the region. It is idempotent.
func (l *storeSlabLease) release() {
	if l.pool != nil {
		_ = l.pool.Free(l.handle)
		l.pool = nil
		l.handle = 0
	} else if l.region != nil {
		_ = l.region.Close()
		l.region = nil
	}
	l.buf = nil
}
