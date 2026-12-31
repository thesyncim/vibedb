package durable

import (
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/scratchlease"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibemem"
)

// The process owns the size-class metadata. All leases belong to a table,
// never to sync.Pool. Use a single shard for infrequent capacity changes so
// sparse tables can share extents. Release empty extents to the OS immediately.
var overflowAllocator = sync.OnceValue(func() *vibemem.Allocator {
	return vibemem.New(vibemem.WithMaxEmptyExtentsPerBin(0))
})

// Each pool accepts eight idle owners. Key and stripe entries stay separate
// so a small directory cannot strand a large key buffer. The caps apply to
// individual leases, including size-class rounding.
const (
	maxIdleKeyBytes    = 512 << 10
	maxIdlePageBytes   = 256 << 10
	maxIdleColumnBytes = 512 << 10
)

type overflowMemory struct {
	closed  atomic.Bool
	alloc   *vibemem.Allocator
	stripes scratchlease.Pool[columnarOverflowDirEntry]
	keys    scratchlease.Pool[columnarOverflowDirEntry]
	readers scratchlease.Pool[overflowChainReader]
	// One additional full-stripe gather for multi-chunk scans. A burst of
	// concurrent scans must not leave eight maximum-size stripes resident.
	large atomic.Pointer[overflowChainReader]
}

func (c *Table) overflowStorage() *overflowMemory {
	if m := c.overflowMem.Load(); m != nil {
		return m
	}
	m := &overflowMemory{alloc: overflowAllocator()}
	if c.overflowMem.CompareAndSwap(nil, m) {
		return m
	}
	return c.overflowMem.Load()
}

func overflowCapacity(n int) int {
	if class, ok := vibemem.SizeClassIndex(n); ok {
		return vibemem.SizeClassBytes(class)
	}
	return n
}

// reserve invalidates any previous borrow from l. The caller has validated
// n against the owning frame and must fill the entire slice before use.
// Only byte data lives in these leases. The owner and Go pointers stay on heap.
func (m *overflowMemory) reserve(l *vibemem.Lease, n int) ([]byte, error) {
	if n < 0 {
		return nil, ErrOverflowChainCorrupt
	}
	if len(l.Bytes()) < n {
		l.Release()
		var err error
		*l, err = m.alloc.AcquireWithShard(0, overflowCapacity(n))
		if err != nil {
			return nil, err
		}
	}
	return l.Bytes()[:n:n], nil
}

func (m *overflowMemory) newEntry(keys bool) *columnarOverflowDirEntry {
	pool := &m.stripes
	if keys {
		pool = &m.keys
	}
	e := pool.Get()
	if e == nil {
		e = &columnarOverflowDirEntry{mem: m, pool: pool}
	}
	return e
}

func (m *overflowMemory) reader() *overflowChainReader {
	if m.large.Load() != nil {
		if r := m.large.Swap(nil); r != nil {
			return r
		}
	}
	if r := m.readers.Get(); r != nil {
		return r
	}
	r := &overflowChainReader{mem: m, cachedSpanIdx: -1}
	r.missing = r.inlineMissing[:0]
	return r
}

func (r *overflowChainReader) release() {
	r.cachedEntry = nil
	r.cachedSpanIdx = -1
	if len(r.page.Bytes()) > maxIdlePageBytes {
		r.page.Release()
	}
	m := r.mem
	if !m.keepReader(r) {
		r.free()
	} else if m.closed.Load() {
		// BatchProbeSession.End can release a gathered key after table close.
		// Check after publishing to cover a simultaneous drain. Do not touch
		// the reader after publication: another owner may already have acquired it.
		m.drainReaders()
	}
}

func (m *overflowMemory) keepReader(r *overflowChainReader) bool {
	if n := len(r.column.Bytes()); n > maxIdleColumnBytes {
		if n <= storeio.ColumnarWideMaxStripeBytes && m.large.CompareAndSwap(nil, r) {
			return true
		}
		r.column.Release()
	}
	return m.readers.Put(r)
}

func (r *overflowChainReader) free() {
	r.page.Release()
	r.column.Release()
}

// drain runs once after epochs, snapshots, FIFO records and slots have
// released their pins. A retry of Table.Close cannot consume them twice.
func (m *overflowMemory) drain() {
	m.closed.Store(true)
	for _, pool := range []*scratchlease.Pool[columnarOverflowDirEntry]{&m.keys, &m.stripes} {
		for e := pool.Get(); e != nil; e = pool.Get() {
			e.payload.Release()
		}
	}
	m.drainReaders()
}

func (m *overflowMemory) drainReaders() {
	if r := m.large.Swap(nil); r != nil {
		r.free()
	}
	for r := m.readers.Get(); r != nil; r = m.readers.Get() {
		r.free()
	}
}
