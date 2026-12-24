package durable

import (
	"bytes"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/index"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// lciMinLeaves gates lazy LCI1 construction so tiny tables (< 64 leaves) pay
// zero build time and zero directory memory.
const (
	lciMinLeaves        = 64
	lciScratchMaxFences = 16384
	lciScratchMaxPrefix = 256
	lciInlinePrefixCap  = 32
	lciTailCap          = 32
)

type leafDirLCIScratch struct {
	raw    [][]byte
	prefix []byte
}

// leafDirLCIScratchSlot retains one bounded scratch buffer across GC cycles
// so aggressive GOGC (e.g. GOGC=25) does not wipe reusable LCI build slices
// between leaf splits.
var leafDirLCIScratchSlot atomic.Pointer[leafDirLCIScratch]

func getLeafDirLCIScratch() *leafDirLCIScratch {
	if p := leafDirLCIScratchSlot.Swap(nil); p != nil {
		return p
	}
	return &leafDirLCIScratch{}
}

func putLeafDirLCIScratch(sc *leafDirLCIScratch) {
	if sc == nil {
		return
	}
	if cap(sc.raw) > lciScratchMaxFences {
		sc.raw = nil
	} else {
		if len(sc.raw) > 0 {
			clear(sc.raw)
		}
		sc.raw = sc.raw[:0]
	}
	if cap(sc.prefix) > lciScratchMaxPrefix {
		sc.prefix = nil
	} else {
		sc.prefix = sc.prefix[:0]
	}
	leafDirLCIScratchSlot.Store(sc)
}

// leafDirLCI caches an immutable LCI1 learned-CDF directory over the fences of
// one ResidentPrimaryRouter generation when all real fences share a common
// prefix and differ in at most 8 trailing bytes (covering fixed-width 64-bit
// numeric keys and prefix-truncated ASCII/numeric separator fences).
//
// Built synchronously on first lookup (zero background goroutines, zero unsafe);
// ineligible key spaces are cached negatively (eligible=false) and fall back
// cleanly to ResidentPrimaryRouter.Route.
type leafDirLCI struct {
	router     *storeio.ResidentPrimaryRouter
	generation uint64
	routerLen  int
	eligible   bool
	uniformLen bool
	prefix     []byte
	prefixBuf  [lciInlinePrefixCap]byte
	keyLen     int // exact length required when uniformLen == true
	maxKeyLen  int // len(prefix) + 8 when uniformLen == false
	fences     []uint64
	tailLen    int
	tailFences [lciTailCap]uint64
	model      *index.LearnedCDF
	rankView   storeio.ResidentPrimaryRankView
}

func buildLeafDirLCI(router *storeio.ResidentPrimaryRouter, generation uint64) *leafDirLCI {
	n := router.Len()
	d := &leafDirLCI{
		router:     router,
		generation: generation,
		routerLen:  n,
	}
	if router == nil || n < lciMinLeaves {
		return d
	}

	numFences := n - 1
	firstRoute, ok := router.RouteAtRank(0)
	if !ok {
		return d
	}
	firstFence, ok := router.UpperFence(firstRoute)
	if !ok || len(firstFence) == 0 {
		return d
	}
	sc := getLeafDirLCIScratch()
	defer putLeafDirLCIScratch(sc)

	if cap(sc.prefix) < len(firstFence) {
		sc.prefix = make([]byte, len(firstFence))
	} else {
		sc.prefix = sc.prefix[:len(firstFence)]
	}
	prefix := sc.prefix
	copy(prefix, firstFence)
	prefixLen := len(firstFence)
	firstLen := len(firstFence)
	maxLen := firstLen
	uniformLen := true

	if cap(sc.raw) < numFences {
		sc.raw = make([][]byte, numFences)
	} else {
		sc.raw = sc.raw[:numFences]
	}
	raw := sc.raw
	raw[0] = firstFence
	for i := 1; i < numFences; i++ {
		r, ok := router.RouteAtRank(i)
		if !ok {
			return d
		}
		f, ok := router.UpperFence(r)
		if !ok || len(f) == 0 {
			return d
		}
		if bytes.Compare(raw[i-1], f) >= 0 {
			return d
		}
		raw[i] = f
		if len(f) != firstLen {
			uniformLen = false
		}
		if len(f) > maxLen {
			maxLen = len(f)
		}
		limit := min(prefixLen, len(f))
		lcp := 0
		for lcp < limit && prefix[lcp] == f[lcp] {
			lcp++
		}
		prefixLen = lcp
	}

	if maxLen-prefixLen > 8 || (uniformLen && maxLen == prefixLen) {
		return d // differing suffix wider than uint64: fall back to router.Route
	}

	fences := make([]uint64, numFences)
	for i, f := range raw {
		if uniformLen {
			fences[i] = packSuffixBE(f[prefixLen:])
		} else {
			suf := f[prefixLen:]
			// Trailing 0x00 in a variable-length fence could alias with a
			// shorter prefix under MSB zero-padding; reject to stay exact.
			if len(suf) > 0 && suf[len(suf)-1] == 0 {
				return d
			}
			fences[i] = packSuffixMSB(suf)
		}
		if i > 0 && fences[i] <= fences[i-1] {
			return d
		}
	}

	model, err := index.BuildLearnedCDF(fences, 4)
	if err != nil {
		return d
	}
	d.eligible = true
	d.uniformLen = uniformLen
	if prefixLen <= lciInlinePrefixCap {
		copy(d.prefixBuf[:prefixLen], prefix[:prefixLen])
		d.prefix = d.prefixBuf[:prefixLen]
	} else {
		p := make([]byte, prefixLen)
		copy(p, prefix[:prefixLen])
		d.prefix = p
	}
	d.keyLen = firstLen
	d.maxKeyLen = prefixLen + 8
	d.fences = fences
	d.model = model
	d.rankView = router.BuildRankView()
	return d
}

func packSuffixBE(b []byte) uint64 {
	var v uint64
	for _, c := range b {
		v = (v << 8) | uint64(c)
	}
	return v
}

func packSuffixMSB(b []byte) uint64 {
	var v uint64
	for i, c := range b {
		v |= uint64(c) << uint((7-i)*8)
	}
	return v
}

func (d *leafDirLCI) encodeKey(key []byte) (uint64, bool) {
	p := len(d.prefix)
	if d.uniformLen {
		if len(key) != d.keyLen {
			return 0, false
		}
		if p > 0 && !bytes.Equal(key[:p], d.prefix) {
			return 0, false
		}
		return packSuffixBE(key[p:]), true
	}
	if len(key) < p || len(key) > d.maxKeyLen {
		return 0, false
	}
	if p > 0 && !bytes.Equal(key[:p], d.prefix) {
		return 0, false
	}
	return packSuffixMSB(key[p:]), true
}

func (d *leafDirLCI) lookupRank(key []byte) (int, bool) {
	if d == nil || !d.eligible {
		return 0, false
	}
	uk, ok := d.encodeKey(key)
	if !ok {
		return 0, false
	}
	// FindLeaf returns -1 for key < fences[0] (rank 0) and i for fences[i] (rank i+1).
	if d.tailLen > 0 && uk >= d.tailFences[0] {
		lo, hi := 0, d.tailLen
		for lo+1 < hi {
			mid := (lo + hi) >> 1
			if uk >= d.tailFences[mid] {
				lo = mid
			} else {
				hi = mid
			}
		}
		return len(d.fences) + 1 + lo, true
	}
	return d.model.FindLeaf(uk, d.fences) + 1, true
}

// advanceLeafDirLCITailLocked extends the cached LCI1 directory in O(added)
// time immediately after a proven rightmost tail split without rescanning
// existing fences or rebuilding LearnedCDF. Falls back cleanly (leaving the
// stale cache for the next full rebuild) whenever the appended fence is
// ineligible or the inline tail buffer is full.
func (c *Table) advanceLeafDirLCITailLocked(router *storeio.ResidentPrimaryRouter, generation uint64) {
	if c == nil || router == nil {
		return
	}
	dir := c.lciDir.Load()
	if dir == nil || !dir.eligible || dir.routerLen < lciMinLeaves {
		return
	}
	newLen := router.Len()
	added := newLen - dir.routerLen
	if added <= 0 || dir.tailLen+added > lciTailCap {
		return
	}
	var nextTail [lciTailCap]uint64
	copy(nextTail[:dir.tailLen], dir.tailFences[:dir.tailLen])
	var prevFence uint64
	if dir.tailLen > 0 {
		prevFence = dir.tailFences[dir.tailLen-1]
	} else {
		prevFence = dir.fences[len(dir.fences)-1]
	}
	for i := range added {
		rank := dir.routerLen - 1 + i
		r, ok := router.RouteAtRank(rank)
		if !ok {
			return
		}
		f, ok := router.UpperFence(r)
		if !ok || len(f) == 0 {
			return
		}
		if !dir.uniformLen {
			if len(f) < len(dir.prefix) {
				return
			}
			suf := f[len(dir.prefix):]
			if len(suf) > 8 || (len(suf) > 0 && suf[len(suf)-1] == 0) {
				return
			}
		}
		uf, ok := dir.encodeKey(f)
		if !ok || uf <= prevFence {
			return
		}
		nextTail[dir.tailLen+i] = uf
		prevFence = uf
	}
	next := &leafDirLCI{
		router:     router,
		generation: generation,
		routerLen:  newLen,
		eligible:   true,
		uniformLen: dir.uniformLen,
		keyLen:     dir.keyLen,
		maxKeyLen:  dir.maxKeyLen,
		fences:     dir.fences,
		tailLen:    dir.tailLen + added,
		tailFences: nextTail,
		model:      dir.model,
		rankView:   router.BuildRankView(),
	}
	if len(dir.prefix) <= lciInlinePrefixCap {
		copy(next.prefixBuf[:len(dir.prefix)], dir.prefix)
		next.prefix = next.prefixBuf[:len(dir.prefix)]
	} else {
		next.prefix = dir.prefix
	}
	c.lciDir.Store(next)
}

func (c *Table) leafDirLCIFor(router *storeio.ResidentPrimaryRouter, generation uint64) *leafDirLCI {
	dir := c.lciDir.Load()
	// AdvanceGeneration and UpdateLeaf mutate cells in place without altering
	// fences, ranks, or cell pointers; only a new router pointer or leaf count
	// invalidates the cached LCI1 directory.
	if dir != nil && dir.router == router && dir.routerLen == router.Len() {
		return dir
	}
	if router == nil || router.Len() < lciMinLeaves {
		return nil
	}
	// Single-flight try-build: concurrent callers during a split burst fall
	// back directly to router.Route instead of duplicating the full build.
	if !c.lciBuilding.CompareAndSwap(false, true) {
		return nil
	}
	defer c.lciBuilding.Store(false)
	if dir = c.lciDir.Load(); dir != nil && dir.router == router && dir.routerLen == router.Len() {
		return dir
	}
	built := buildLeafDirLCI(router, generation)
	c.lciDir.Store(built)
	return built
}

// routePrimaryWithLCI resolves key through the lazily built LCI1 learned-CDF
// directory when eligible, falling back cleanly to router.Route otherwise.
// Warm calls execute with 0 B/op, 0 allocs/op.
func (c *Table) routePrimaryWithLCI(
	storeID [16]byte,
	router *storeio.ResidentPrimaryRouter,
	generation uint64,
	key []byte,
) (storeio.ResidentPrimaryRoute, bool) {
	if dir := c.leafDirLCIFor(router, generation); dir != nil {
		if rank, ok := dir.lookupRank(key); ok {
			hash := storeio.KeyHashBytes(storeID, key)
			if route, rok := dir.rankView.RouteAtRank(rank, hash); rok {
				return route, true
			}
		}
	}
	return router.Route(key)
}
