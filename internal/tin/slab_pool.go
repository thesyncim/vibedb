package tin

import (
	"sync"

	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	// tinSlabMinBytes is the threshold for backing strictly-scoped stream
	// read/write and pooled SealedReadScratch buffers with memlife off-heap slabs.
	tinSlabMinBytes = 64 << 10
	// tinSlabSlotBytes and tinSlabPoolSlots bound the 64 KiB stream I/O slab
	// pool at 2 MiB.
	tinSlabSlotBytes = 64 << 10
	tinSlabPoolSlots = 32
	// tinOverflowSlabBytes and tinOverflowSlabSlots bound the 256 KiB scratch
	// slab pool at 2 MiB. Larger strictly-scoped buffers use tinLargeMmap.
	tinOverflowSlabBytes = 256 << 10
	tinOverflowSlabSlots = 8
)

var (
	tinSlabOnce         sync.Once
	tinSlabPool         *memlife.OffHeapSlab
	tinOverflowSlabOnce sync.Once
	tinOverflowSlabPool *memlife.OffHeapSlab
	tinLargeMmap        = memlife.NewMmapBackend()
)

func sharedTinSlab() *memlife.OffHeapSlab {
	tinSlabOnce.Do(func() {
		s, err := memlife.NewOffHeapSlab(
			memlife.TagTinScratch,
			tinSlabSlotBytes,
			tinSlabPoolSlots,
			true,
		)
		if err == nil {
			tinSlabPool = s
		}
	})
	return tinSlabPool
}

func sharedTinOverflowSlab() *memlife.OffHeapSlab {
	tinOverflowSlabOnce.Do(func() {
		s, err := memlife.NewOffHeapSlab(
			memlife.TagTinScratch,
			tinOverflowSlabBytes,
			tinOverflowSlabSlots,
			true,
		)
		if err == nil {
			tinOverflowSlabPool = s
		}
	})
	return tinOverflowSlabPool
}

// tinSlabLease owns one strictly-scoped byte buffer backed by a bounded
// memlife.OffHeapSlab slot (64 KiB or 256 KiB), a memlife.MmapBackend region
// (> 256 KiB), or a Go heap slice on fallback. Callers must call release.
type tinSlabLease struct {
	buf    []byte
	pool   *memlife.OffHeapSlab
	handle memlife.SlabHandle
	region *memlife.Region
}

func acquireTinSlab(minBytes int) tinSlabLease {
	if minBytes <= 0 {
		return tinSlabLease{}
	}
	if minBytes >= tinSlabMinBytes {
		if minBytes <= tinSlabSlotBytes {
			if pool := sharedTinSlab(); pool != nil {
				if h, buf, ok := pool.Alloc(); ok {
					return tinSlabLease{
						buf:    buf[:minBytes:len(buf)],
						pool:   pool,
						handle: h,
					}
				}
			}
		} else if minBytes <= tinOverflowSlabBytes {
			if pool := sharedTinOverflowSlab(); pool != nil {
				if h, buf, ok := pool.Alloc(); ok {
					return tinSlabLease{
						buf:    buf[:minBytes:len(buf)],
						pool:   pool,
						handle: h,
					}
				}
			}
		} else {
			if reg, err := tinLargeMmap.Alloc(minBytes, memlife.TagTinScratch); err == nil {
				if buf, err := reg.Bytes(); err == nil {
					return tinSlabLease{
						buf:    buf[:minBytes:cap(buf)],
						region: reg,
					}
				}
				_ = reg.Close()
			}
		}
	}
	return tinSlabLease{buf: make([]byte, minBytes)}
}

func growTinSlab(l *tinSlabLease, minBytes int) []byte {
	if cap(l.buf) >= minBytes {
		return l.buf[:minBytes]
	}
	next := acquireTinSlab(minBytes)
	l.release()
	*l = next
	return l.buf[:minBytes]
}

func (l *tinSlabLease) isOffHeap() bool {
	return l != nil && (l.region != nil || (l.pool != nil && l.handle != 0))
}

func (l *tinSlabLease) release() {
	if l == nil {
		return
	}
	if l.region != nil {
		_ = l.region.Close()
	} else if l.pool != nil && l.handle != 0 {
		_ = l.pool.Free(l.handle)
	}
	*l = tinSlabLease{}
}

// tinStreamBufLease leases a 64 KiB off-heap slab slot for streaming CRC/open/
// write loops, falling back cleanly to streamCRCBufPool (32 KiB) when full.
type tinStreamBufLease struct {
	slab   tinSlabLease
	pooled *[]byte
}

func acquireTinStreamBuf() (tinStreamBufLease, []byte) {
	if pool := sharedTinSlab(); pool != nil {
		if h, buf, ok := pool.Alloc(); ok {
			return tinStreamBufLease{
				slab: tinSlabLease{
					buf:    buf,
					pool:   pool,
					handle: h,
				},
			}, buf
		}
	}
	bp := streamCRCBufPool.Get(32 * 1024)
	return tinStreamBufLease{pooled: bp}, (*bp)[:32*1024]
}

func (l *tinStreamBufLease) release() {
	if l == nil {
		return
	}
	if l.slab.isOffHeap() {
		l.slab.release()
	}
	if l.pooled != nil {
		streamCRCBufPool.Put(l.pooled)
		l.pooled = nil
	}
}
