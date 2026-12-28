package durable

import (
	"sync"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// columnarSlabMinBytes is the threshold for backing strictly-scoped
	// columnar byte buffers with memlife off-heap slabs or mmap regions.
	columnarSlabMinBytes = 64 << 10
	// columnarLeafSlabSlots bounds the 64 KiB leaf-buffer slab pool at 4 MiB.
	columnarLeafSlabSlots = 64
	// columnarOverflowSlabBytes and columnarOverflowSlabSlots bound the
	// 256 KiB overflow/readback slab pool at 4 MiB. Larger strictly-scoped
	// buffers use columnarOverflowMmap and fall back to Go heap on error.
	columnarOverflowSlabBytes = 256 << 10
	columnarOverflowSlabSlots = 16
)

var (
	columnarLeafSlabOnce     sync.Once
	columnarLeafSlabPool     *memlife.OffHeapSlab
	columnarOverflowSlabOnce sync.Once
	columnarOverflowSlabPool *memlife.OffHeapSlab
	columnarOverflowMmap     = memlife.NewMmapBackend()
)

func sharedColumnarLeafSlab() *memlife.OffHeapSlab {
	columnarLeafSlabOnce.Do(func() {
		s, err := memlife.NewOffHeapSlab(
			memlife.TagStorageSlab,
			storeio.CommonPrimaryLeafMaxExtentBytes,
			columnarLeafSlabSlots,
			true,
		)
		if err == nil {
			columnarLeafSlabPool = s
		}
	})
	return columnarLeafSlabPool
}

func sharedColumnarOverflowSlab() *memlife.OffHeapSlab {
	columnarOverflowSlabOnce.Do(func() {
		s, err := memlife.NewOffHeapSlab(
			memlife.TagStorageSlab,
			columnarOverflowSlabBytes,
			columnarOverflowSlabSlots,
			true,
		)
		if err == nil {
			columnarOverflowSlabPool = s
		}
	})
	return columnarOverflowSlabPool
}

// columnarSlabLease owns one strictly-scoped byte buffer backed by a bounded
// memlife.OffHeapSlab slot (64 KiB or 256 KiB), a memlife.MmapBackend region
// (> 256 KiB), or a Go heap slice on fallback or sizes below 64 KiB.
// Callers must pair acquireColumnarSlab with release before returning.
type columnarSlabLease struct {
	buf    []byte
	pool   *memlife.OffHeapSlab
	handle memlife.SlabHandle
	region *memlife.Region
}

func acquireColumnarSlab(minBytes int) columnarSlabLease {
	if minBytes <= 0 {
		return columnarSlabLease{}
	}
	if minBytes >= columnarSlabMinBytes {
		if minBytes <= storeio.CommonPrimaryLeafMaxExtentBytes {
			if pool := sharedColumnarLeafSlab(); pool != nil {
				if h, buf, ok := pool.Alloc(); ok {
					return columnarSlabLease{
						buf:    buf[:minBytes:len(buf)],
						pool:   pool,
						handle: h,
					}
				}
			}
		} else if minBytes <= columnarOverflowSlabBytes {
			if pool := sharedColumnarOverflowSlab(); pool != nil {
				if h, buf, ok := pool.Alloc(); ok {
					return columnarSlabLease{
						buf:    buf[:minBytes:len(buf)],
						pool:   pool,
						handle: h,
					}
				}
			}
		} else {
			if reg, err := columnarOverflowMmap.Alloc(minBytes, memlife.TagStorageSlab); err == nil {
				if buf, err := reg.Bytes(); err == nil {
					return columnarSlabLease{
						buf:    buf[:minBytes:cap(buf)],
						region: reg,
					}
				}
				_ = reg.Close()
			}
		}
	}
	return columnarSlabLease{buf: make([]byte, minBytes)}
}

func (l *columnarSlabLease) isOffHeap() bool {
	return l != nil && (l.region != nil || (l.pool != nil && l.handle != 0))
}

func (l *columnarSlabLease) release() {
	if l == nil {
		return
	}
	if l.region != nil {
		_ = l.region.Close()
	} else if l.pool != nil && l.handle != 0 {
		_ = l.pool.Free(l.handle)
	}
	*l = columnarSlabLease{}
}
