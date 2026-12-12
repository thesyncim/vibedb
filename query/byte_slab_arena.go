package query

import "github.com/thesyncim/vibejson/x/byteview"

const (
	// byteSlabMinBytes is the initial dynamic slab size for byteSlabArena.
	byteSlabMinBytes = 4 << 10
	// byteSlabMaxBytes caps standard bump-allocated slabs so tail slack stays
	// bounded while avoiding per-cell allocations. Single allocations larger
	// than this receive exact-sized dedicated slices in largeSlabs.
	byteSlabMaxBytes = 256 << 10
)

// byteSlabArena is a zero-unsafe bump allocator backed by immutable slabs.
// Because previously filled slabs never reallocate or move as the arena grows,
// subslices returned for earlier cells or scalars never pin abandoned
// pre-growth backing arrays in Go heap.
//
// The zero value is ready to use. reset retains warmed slabs for zero-alloc
// reuse; release drops all backing storage.
type byteSlabArena struct {
	slabs      [][]byte // standard bump-allocated arena slabs (4 KiB -> 256 KiB cap, or single exact slab via resetExact)
	largeSlabs [][]byte // exact-sized dedicated slabs for oversized single allocations (> byteSlabMaxBytes)
	activeSlab int      // index into slabs for the current bump slab
	largeUsed  int      // number of largeSlabs consumed since the last reset
	dataLen    int      // exact total logical payload bytes written across all slabs
	dataCap    int      // exact total byte capacity across slabs + largeSlabs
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

func (a *byteSlabArena) reset() {
	if a == nil {
		return
	}
	for i := range a.slabs {
		a.slabs[i] = a.slabs[i][:0]
	}
	for i := range a.largeSlabs {
		a.largeSlabs[i] = a.largeSlabs[i][:0]
	}
	a.activeSlab = 0
	a.largeUsed = 0
	a.dataLen = 0
}

// scrubAndReset zeros every used byte in all slabs before resetting lengths to
// zero so retained slabs cannot retain data across reuse boundaries while
// preserving exact warmed capacity.
func (a *byteSlabArena) scrubAndReset() {
	if a == nil {
		return
	}
	for i := range a.slabs {
		clear(a.slabs[i])
		a.slabs[i] = a.slabs[i][:0]
	}
	for i := range a.largeSlabs {
		clear(a.largeSlabs[i])
		a.largeSlabs[i] = a.largeSlabs[i][:0]
	}
	a.activeSlab = 0
	a.largeUsed = 0
	a.dataLen = 0
}

func (a *byteSlabArena) release() {
	if a == nil {
		return
	}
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
		return
	}
	a.slabs = [][]byte{make([]byte, 0, need)}
	a.largeSlabs = nil
	a.activeSlab = 0
	a.largeUsed = 0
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
	idx := a.largeUsed
	// Reuse any warmed unused large slab that fits to avoid churning large
	// allocations when oversized cells arrive in a different order across runs.
	for i := idx; i < len(a.largeSlabs); i++ {
		if cap(a.largeSlabs[i]) >= need {
			if i != idx {
				a.largeSlabs[idx], a.largeSlabs[i] = a.largeSlabs[i], a.largeSlabs[idx]
			}
			slab := a.largeSlabs[idx][:need]
			a.largeSlabs[idx] = slab
			a.largeUsed++
			a.dataLen += need
			return slab[:need:need]
		}
	}
	if idx < len(a.largeSlabs) {
		oldCap := cap(a.largeSlabs[idx])
		a.largeSlabs[idx] = make([]byte, need)
		a.dataCap += need - oldCap
	} else {
		a.largeSlabs = append(a.largeSlabs, make([]byte, need))
		a.dataCap += need
	}
	a.largeUsed++
	slab := a.largeSlabs[idx]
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
	slab := make([]byte, need, slabSize)
	a.activeSlab = len(a.slabs)
	a.slabs = append(a.slabs, slab)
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
