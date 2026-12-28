package query

import (
	"sync"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	// byteSlabMinBytes is the initial dynamic slab size for byteSlabArena.
	byteSlabMinBytes = 4 << 10
	// byteSlabMaxBytes caps standard bump-allocated slabs so tail slack stays
	// bounded while avoiding per-cell allocations. Single allocations larger
	// than this receive exact-sized dedicated slices in extra.largeSlabs.
	byteSlabMaxBytes = 256 << 10
	// queryByteSlabPoolSlots bounds the shared off-heap slab pool at 16 MiB
	// (64 * 256 KiB). Overflow falls back cleanly to Go heap allocations.
	queryByteSlabPoolSlots = 64
)

var (
	queryByteSlabOnce sync.Once
	queryByteSlabPool *memlife.OffHeapSlab
)

func sharedQueryByteSlabPool() *memlife.OffHeapSlab {
	queryByteSlabOnce.Do(func() {
		s, err := memlife.NewOffHeapSlab(memlife.TagQueryScratch, byteSlabMaxBytes, queryByteSlabPoolSlots, true)
		if err == nil {
			queryByteSlabPool = s
		}
	})
	return queryByteSlabPool
}

// byteSlabExtra holds cold oversized-slab state and optional off-heap slab
// handles (1:1 with byteSlabArena.slabs; 0 marks a heap-backed slab) so small
// arenas avoid pointer and handle overhead.
type byteSlabExtra struct {
	largeSlabs [][]byte
	handles    []memlife.SlabHandle
	largeUsed  int
}

// byteSlabArena is a zero-unsafe bump allocator backed by immutable slabs.
// Because previously filled slabs never reallocate or move as the arena grows,
// subslices returned for earlier cells or scalars never pin abandoned
// pre-growth backing arrays in Go heap.
//
// The zero value is ready to use. When enableOffHeap is set by a strictly
// scoped owner that calls release, standard byteSlabMaxBytes slabs are leased
// from the shared memlife.OffHeapSlab (with clean heap fallback when full).
// reset retains warmed slabs for zero-alloc reuse; release returns every
// leased handle and drops all backing storage.
type byteSlabArena struct {
	slabs      [][]byte       // standard bump-allocated arena slabs (4 KiB -> 256 KiB cap, or single exact slab via resetExact)
	extra      *byteSlabExtra // lazy oversized slabs + off-heap handles
	activeSlab int            // index into slabs for the current bump slab
	dataLen    int            // exact total logical payload bytes written across all slabs
	dataCap    int            // exact total byte capacity across slabs + extra.largeSlabs
	offHeap    bool           // opt-in for owners with deterministic release()
}

func (a *byteSlabArena) enableOffHeap() {
	if a == nil {
		return
	}
	a.offHeap = true
}

func (a *byteSlabArena) len() int {
	if a == nil {
		return 0
	}
	return a.dataLen
}

func (a *byteSlabArena) cap() int {
	if a == nil {
		return 0
	}
	return a.dataCap
}

func (a *byteSlabArena) largeSlabsLen() int {
	if a == nil || a.extra == nil {
		return 0
	}
	return len(a.extra.largeSlabs)
}

func (a *byteSlabArena) ensureExtra() *byteSlabExtra {
	if a.extra == nil {
		a.extra = new(byteSlabExtra)
	}
	return a.extra
}

func (a *byteSlabArena) releaseHandles() {
	if a == nil || a.extra == nil || len(a.extra.handles) == 0 {
		return
	}
	if pool := queryByteSlabPool; pool != nil {
		for i, h := range a.extra.handles {
			if h != 0 {
				_ = pool.Free(h)
				a.extra.handles[i] = 0
			}
		}
	}
	a.extra.handles = nil
}

func (a *byteSlabArena) reset() {
	if a == nil {
		return
	}
	for i := range a.slabs {
		a.slabs[i] = a.slabs[i][:0]
	}
	if a.extra != nil {
		for i := range a.extra.largeSlabs {
			a.extra.largeSlabs[i] = a.extra.largeSlabs[i][:0]
		}
		a.extra.largeUsed = 0
	}
	a.activeSlab = 0
	a.dataLen = 0
}

// scrubAndReset zeros every used byte in all slabs before resetting lengths to
// zero so retained slabs cannot retain data across reuse boundaries while
// preserving exact warmed capacity and leased off-heap handles.
func (a *byteSlabArena) scrubAndReset() {
	if a == nil {
		return
	}
	for i := range a.slabs {
		clear(a.slabs[i])
		a.slabs[i] = a.slabs[i][:0]
	}
	if a.extra != nil {
		for i := range a.extra.largeSlabs {
			clear(a.extra.largeSlabs[i])
			a.extra.largeSlabs[i] = a.extra.largeSlabs[i][:0]
		}
		a.extra.largeUsed = 0
	}
	a.activeSlab = 0
	a.dataLen = 0
}

func (a *byteSlabArena) release() {
	if a == nil {
		return
	}
	a.releaseHandles()
	*a = byteSlabArena{}
}

// resetExact prepares a contiguous single-slab fast path when the caller knows
// the exact payload size upfront (e.g. set_statement and recursive CTE
// publication). When slabs[0] already fits need, zero allocations occur.
func (a *byteSlabArena) resetExact(need int) {
	a.reset()
	if need <= 0 {
		return
	}
	if len(a.slabs) > 0 && cap(a.slabs[0]) >= need {
		if a.extra != nil && len(a.extra.handles) > 1 {
			if pool := queryByteSlabPool; pool != nil {
				for i := 1; i < len(a.extra.handles); i++ {
					if h := a.extra.handles[i]; h != 0 {
						_ = pool.Free(h)
						a.extra.handles[i] = 0
					}
				}
			}
			a.extra.handles = a.extra.handles[:1]
		}
		if len(a.slabs) > 1 {
			a.slabs = a.slabs[:1]
			if a.extra != nil {
				a.extra.largeSlabs = nil
				a.extra.largeUsed = 0
			}
			a.dataCap = cap(a.slabs[0])
		}
		return
	}
	a.releaseHandles()
	a.slabs = [][]byte{make([]byte, 0, need)}
	if a.extra != nil {
		a.extra.largeSlabs = nil
		a.extra.largeUsed = 0
	}
	a.activeSlab = 0
	a.dataLen = 0
	a.dataCap = need
}

// alloc reserves need contiguous bytes from an immutable slab without ever
// reallocating or moving previously filled slabs. The returned slice has
// len == cap == need so callers cannot accidentally append into neighbor cells.
func (a *byteSlabArena) alloc(need int) []byte {
	if need <= 0 {
		return nil
	}
	if a.activeSlab < len(a.slabs) {
		slab := a.slabs[a.activeSlab]
		if cap(slab)-len(slab) >= need {
			start := len(slab)
			end := start + need
			a.slabs[a.activeSlab] = slab[:end]
			a.dataLen += need
			return slab[start:end:end]
		}
	}
	if need > byteSlabMaxBytes {
		return a.allocLargeSlab(need)
	}
	return a.allocSlow(need)
}

//go:noinline
func (a *byteSlabArena) allocLargeSlab(need int) []byte {
	ex := a.ensureExtra()
	idx := ex.largeUsed
	// Reuse any warmed unused large slab that fits to avoid churning large
	// allocations when oversized cells arrive in a different order across runs.
	for i := idx; i < len(ex.largeSlabs); i++ {
		if cap(ex.largeSlabs[i]) >= need {
			if i != idx {
				ex.largeSlabs[idx], ex.largeSlabs[i] = ex.largeSlabs[i], ex.largeSlabs[idx]
			}
			slab := ex.largeSlabs[idx][:need]
			ex.largeSlabs[idx] = slab
			ex.largeUsed++
			a.dataLen += need
			return slab[:need:need]
		}
	}
	if idx < len(ex.largeSlabs) {
		oldCap := cap(ex.largeSlabs[idx])
		ex.largeSlabs[idx] = make([]byte, need)
		a.dataCap += need - oldCap
	} else {
		ex.largeSlabs = append(ex.largeSlabs, make([]byte, need))
		a.dataCap += need
	}
	ex.largeUsed++
	slab := ex.largeSlabs[idx]
	a.dataLen += need
	return slab[:need:need]
}

//go:noinline
func (a *byteSlabArena) allocSlow(need int) []byte {
	// Reuse a warmed subsequent slab if one fits; swap with the earliest empty
	// slot at or after activeSlab so no warmed slab is orphaned behind activeSlab.
	for next := a.activeSlab + 1; next < len(a.slabs); next++ {
		slab := a.slabs[next]
		if cap(slab)-len(slab) >= need {
			target := next
			if len(a.slabs[a.activeSlab]) == 0 {
				target = a.activeSlab
				a.slabs[target], a.slabs[next] = a.slabs[next], a.slabs[target]
			} else if next > a.activeSlab+1 && len(a.slabs[a.activeSlab+1]) == 0 {
				target = a.activeSlab + 1
				a.slabs[target], a.slabs[next] = a.slabs[next], a.slabs[target]
			}
			if target != next && a.extra != nil && len(a.extra.handles) > 0 {
				a.extra.handles[target], a.extra.handles[next] = a.extra.handles[next], a.extra.handles[target]
			}
			a.activeSlab = target
			slab = a.slabs[target]
			start := len(slab)
			end := start + need
			a.slabs[target] = slab[:end]
			a.dataLen += need
			return slab[start:end:end]
		}
	}

	slabSize := byteSlabMinBytes
	if len(a.slabs) > 0 {
		prevCap := cap(a.slabs[len(a.slabs)-1])
		if a.activeSlab < len(a.slabs) && cap(a.slabs[a.activeSlab]) > prevCap {
			prevCap = cap(a.slabs[a.activeSlab])
		}
		if prevCap >= byteSlabMaxBytes {
			slabSize = byteSlabMaxBytes
		} else if prevCap*2 > slabSize {
			slabSize = prevCap * 2
		}
	}
	if slabSize > byteSlabMaxBytes {
		slabSize = byteSlabMaxBytes
	}
	if slabSize < need {
		slabSize = need
	}
	var (
		slab   []byte
		handle memlife.SlabHandle
	)
	if a.offHeap && slabSize == byteSlabMaxBytes && slabSize >= need {
		if pool := sharedQueryByteSlabPool(); pool != nil {
			if h, buf, ok := pool.Alloc(); ok {
				slab = buf[:need:byteSlabMaxBytes]
				handle = h
			}
		}
	}
	if slab == nil {
		slab = make([]byte, need, slabSize)
	}
	a.activeSlab = len(a.slabs)
	a.slabs = append(a.slabs, slab)
	if handle != 0 {
		ex := a.ensureExtra()
		for len(ex.handles) < a.activeSlab {
			ex.handles = append(ex.handles, 0)
		}
		ex.handles = append(ex.handles, handle)
	} else if a.extra != nil && len(a.extra.handles) > 0 {
		a.extra.handles = append(a.extra.handles, 0)
	}
	a.dataCap += slabSize
	a.dataLen += need
	return slab[:need:need]
}

func (a *byteSlabArena) appendBytes(src []byte) []byte {
	if len(src) == 0 {
		return nil
	}
	dst := a.alloc(len(src))
	copy(dst, src)
	return dst
}

func (a *byteSlabArena) appendString(s string) string {
	if len(s) == 0 {
		return ""
	}
	dst := a.alloc(len(s))
	copy(dst, s)
	return byteview.String(dst)
}

func (a *byteSlabArena) appendJSONString(s string) []byte {
	n := int(jsonStringEncodedLen(s))
	dst := a.alloc(n)
	out := appendJSONString(dst[:0], s)
	return out[:len(out):len(out)]
}

// jsonStringEncodedLen returns the exact byte length produced by appendJSONString(dst, s).
func jsonStringEncodedLen(s string) int64 {
	var extra int64 = 2 // opening and closing quotes
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x20 && c != '"' && c != '\\' {
			continue
		}
		switch c {
		case '"', '\\', '\n', '\r', '\t':
			extra++
		default:
			extra += 5 // \u00XX is 6 bytes vs 1 original byte
		}
	}
	return saturatedBytes(int64(len(s)), extra)
}
