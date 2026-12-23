package query

import (
	"cmp"
	"slices"
)

// LeapfrogWeightedEdge represents one directed edge (src -> dst) with an
// integer weight. Duplicate (src, dst) pairs are folded into exact bag
// multiplicity and summed weight inside LeapfrogCSR.
type LeapfrogWeightedEdge struct {
	Src    int64
	Dst    int64
	Weight int64
}

// LeapfrogTenantEdge associates a weighted edge with a tenant partition.
type LeapfrogTenantEdge struct {
	TenantID uint64
	Src      int64
	Dst      int64
	Weight   int64
}

// WCOJAggResult carries fused semi-ring aggregate outputs from Leapfrog Triejoin.
type WCOJAggResult struct {
	Count     uint64
	WeightSum int64
}

// WCOJTriangle represents one output tuple (a, b, c) with bag multiplicity and
// combined edge weight sum.
type WCOJTriangle struct {
	A      int64
	B      int64
	C      int64
	Mult   uint64
	Weight int64
}

// WCOJQuad represents one 4-clique output tuple (a < b < c < d) with bag
// multiplicity and combined edge weight sum across all 6 edges.
type WCOJQuad struct {
	A      int64
	B      int64
	C      int64
	D      int64
	Mult   uint64
	Weight int64
}

// LeapfrogCSR is a 100% pointer-free (noscan), zero-unsafe sorted CSR trie
// encoding a binary relation R(src, dst) with exact duplicate multiplicity and
// summed edge weights.
type LeapfrogCSR struct {
	keys    []int64  // strictly ascending distinct src values
	offsets []uint32 // len = len(keys)+1; CSR range for keys[i]
	targets []int64  // strictly ascending distinct dst values per src
	mults   []uint64 // exact multiplicity >= 1 per (src, dst)
	weights []int64  // exact sum of weights across duplicate (src, dst)
}

// EdgeCount returns the number of distinct (src, dst) edges in the trie.
func (c *LeapfrogCSR) EdgeCount() int {
	if c == nil {
		return 0
	}
	return len(c.targets)
}

// BuildLeapfrogCSR constructs a sorted pointer-free CSR trie from edges,
// folding duplicate (src, dst) edges into exact multiplicity and weight sums.
func BuildLeapfrogCSR(edges []LeapfrogWeightedEdge) *LeapfrogCSR {
	if len(edges) == 0 {
		return &LeapfrogCSR{}
	}
	tmp := make([]LeapfrogWeightedEdge, len(edges))
	copy(tmp, edges)
	slices.SortFunc(tmp, func(a, b LeapfrogWeightedEdge) int {
		if a.Src != b.Src {
			return cmp.Compare(a.Src, b.Src)
		}
		return cmp.Compare(a.Dst, b.Dst)
	})
	c := &LeapfrogCSR{
		keys:    make([]int64, 0, min(len(tmp), 1024)),
		offsets: make([]uint32, 0, min(len(tmp), 1024)+1),
		targets: make([]int64, 0, len(tmp)),
		mults:   make([]uint64, 0, len(tmp)),
		weights: make([]int64, 0, len(tmp)),
	}
	for i := 0; i < len(tmp); {
		src := tmp[i].Src
		c.keys = append(c.keys, src)
		c.offsets = append(c.offsets, uint32(len(c.targets)))
		for i < len(tmp) && tmp[i].Src == src {
			dst := tmp[i].Dst
			var mult uint64
			var wsum int64
			for i < len(tmp) && tmp[i].Src == src && tmp[i].Dst == dst {
				mult++
				wsum += tmp[i].Weight
				i++
			}
			c.targets = append(c.targets, dst)
			c.mults = append(c.mults, mult)
			c.weights = append(c.weights, wsum)
		}
	}
	c.offsets = append(c.offsets, uint32(len(c.targets)))
	return c
}

// BuildTenantLeapfrogCSR builds a CSR trie restricted to edges belonging to tenantID.
func BuildTenantLeapfrogCSR(edges []LeapfrogTenantEdge, tenantID uint64) *LeapfrogCSR {
	var filtered []LeapfrogWeightedEdge
	for _, e := range edges {
		if e.TenantID == tenantID {
			filtered = append(filtered, LeapfrogWeightedEdge{Src: e.Src, Dst: e.Dst, Weight: e.Weight})
		}
	}
	return BuildLeapfrogCSR(filtered)
}

// Transpose returns the reversed relation {(dst, src)} preserving exact
// multiplicities and summed edge weights.
func (c *LeapfrogCSR) Transpose() *LeapfrogCSR {
	if c == nil || len(c.targets) == 0 {
		return &LeapfrogCSR{}
	}
	type revEntry struct {
		src  int64
		dst  int64
		mult uint64
		w    int64
	}
	tmp := make([]revEntry, 0, len(c.targets))
	for i, s := range c.keys {
		lo, hi := c.offsets[i], c.offsets[i+1]
		for j := lo; j < hi; j++ {
			tmp = append(tmp, revEntry{src: c.targets[j], dst: s, mult: c.mults[j], w: c.weights[j]})
		}
	}
	slices.SortFunc(tmp, func(a, b revEntry) int {
		if a.src != b.src {
			return cmp.Compare(a.src, b.src)
		}
		return cmp.Compare(a.dst, b.dst)
	})
	out := &LeapfrogCSR{
		keys:    make([]int64, 0, len(tmp)),
		offsets: make([]uint32, 0, len(tmp)+1),
		targets: make([]int64, len(tmp)),
		mults:   make([]uint64, len(tmp)),
		weights: make([]int64, len(tmp)),
	}
	for i := 0; i < len(tmp); {
		src := tmp[i].src
		out.keys = append(out.keys, src)
		out.offsets = append(out.offsets, uint32(i))
		for i < len(tmp) && tmp[i].src == src {
			out.targets[i] = tmp[i].dst
			out.mults[i] = tmp[i].mult
			out.weights[i] = tmp[i].w
			i++
		}
	}
	out.offsets = append(out.offsets, uint32(len(tmp)))
	return out
}

// LeapfrogIter is a zero-allocation exponential-search (gallop) iterator over a
// sorted []int64 slice.
type LeapfrogIter struct {
	vals  []int64
	pos   int
	end   int
	atEnd bool
}

func (it *LeapfrogIter) reset(vals []int64) {
	it.vals = vals
	it.pos = 0
	it.end = len(vals)
	it.atEnd = len(vals) == 0
}

// AtEnd reports whether the iterator is exhausted.
func (it *LeapfrogIter) AtEnd() bool { return it.atEnd }

// Key returns the current key (valid only when !AtEnd()).
func (it *LeapfrogIter) Key() int64 { return it.vals[it.pos] }

// Next advances to the next key.
func (it *LeapfrogIter) Next() {
	it.pos++
	if it.pos >= it.end {
		it.atEnd = true
	}
}

// SeekTo advances using exponential search (gallop) followed by binary search to
// the first element >= target. Optimal on skewed hub-vs-leaf intersections.
func (it *LeapfrogIter) SeekTo(target int64) {
	if it.atEnd || it.vals[it.pos] >= target {
		return
	}
	lo := it.pos
	end := it.end
	vals := it.vals
	step := 1
	hi := lo + step
	for hi < end && vals[hi] < target {
		lo = hi
		step <<= 1
		hi = lo + step
	}
	if hi > end {
		hi = end
	}
	// Binary search in (lo, hi).
	l := lo + 1
	r := hi
	for l < r {
		mid := int(uint(l+r) >> 1)
		if vals[mid] < target {
			l = mid + 1
		} else {
			r = mid
		}
	}
	it.pos = l
	if l >= end {
		it.atEnd = true
	}
}

// LeapfrogJoinScratch holds caller-owned reusable state for 0 B/op, 0 allocs/op
// warm Leapfrog Triejoin execution.
type LeapfrogJoinScratch struct {
	iters      []LeapfrogIter
	order      []int
	OutKeys    []int64
	OutTriples []WCOJTriangle
	OutQuads   []WCOJQuad
	Count      uint64
	WeightSum  int64
	SeekCount  uint64
}

// LeapfrogIntersectMulti computes the exact sorted intersection of k sorted
// []int64 lists using multi-way gallop Leapfrog join (0 B/op, 0 allocs/op warm).
func LeapfrogIntersectMulti(lists [][]int64, sc *LeapfrogJoinScratch) []int64 {
	if sc == nil {
		sc = &LeapfrogJoinScratch{}
	}
	sc.OutKeys = sc.OutKeys[:0]
	k := len(lists)
	if k == 0 {
		return sc.OutKeys
	}
	if k == 1 {
		sc.OutKeys = slices.Grow(sc.OutKeys[:0], len(lists[0]))[:len(lists[0])]
		copy(sc.OutKeys, lists[0])
		return sc.OutKeys
	}
	if cap(sc.iters) < k {
		sc.iters = make([]LeapfrogIter, k)
	}
	if cap(sc.order) < k {
		sc.order = make([]int, k)
	}
	iters := sc.iters[:k]
	order := sc.order[:k]
	for i := range k {
		if len(lists[i]) == 0 {
			return sc.OutKeys
		}
		iters[i].reset(lists[i])
		order[i] = i
	}
	// Insertion sort iterators by initial key ascending.
	for i := 1; i < k; i++ {
		oi := order[i]
		ki := iters[oi].Key()
		j := i - 1
		for j >= 0 && iters[order[j]].Key() > ki {
			order[j+1] = order[j]
			j--
		}
		order[j+1] = oi
	}

	p := 0
	maxKey := iters[order[k-1]].Key()
	out := sc.OutKeys
	for {
		cur := &iters[order[p]]
		if cur.Key() == maxKey {
			out = append(out, maxKey)
			cur.Next()
			if cur.AtEnd() {
				sc.OutKeys = out
				return out
			}
			maxKey = cur.Key()
			p++
			if p == k {
				p = 0
			}
			continue
		}
		cur.SeekTo(maxKey)
		sc.SeekCount++
		if cur.AtEnd() {
			sc.OutKeys = out
			return out
		}
		maxKey = cur.Key()
		p++
		if p == k {
			p = 0
		}
	}
}

// LeapfrogTriangle evaluates the cyclic 3-way join R(a,b) ⋈ S(b,c) ⋈ T(a,c)
// using Worst-Case Optimal Leapfrog Triejoin with zero intermediate hash tables.
// Supports exact bag multiplicities, fused COUNT(*)/SUM(weight), and optional
// full tuple emission into sc.OutTriples (0 B/op, 0 allocs/op warm).
func LeapfrogTriangle(r, s, tAC *LeapfrogCSR, sc *LeapfrogJoinScratch, emit bool) WCOJAggResult {
	if sc == nil {
		sc = &LeapfrogJoinScratch{}
	}
	sc.OutTriples = sc.OutTriples[:0]
	var res WCOJAggResult
	if r == nil || s == nil || tAC == nil || len(r.keys) == 0 || len(s.keys) == 0 || len(tAC.keys) == 0 {
		sc.Count = 0
		sc.WeightSum = 0
		return res
	}

	// Level 0: intersect a in R.keys ∩ T.keys.
	var itRA, itTA LeapfrogIter
	itRA.reset(r.keys)
	itTA.reset(tAC.keys)

	var itRB, itSB LeapfrogIter
	var itSC, itTC LeapfrogIter

	for !itRA.AtEnd() && !itTA.AtEnd() {
		aR := itRA.Key()
		aT := itTA.Key()
		if aR < aT {
			itRA.SeekTo(aT)
			continue
		}
		if aT < aR {
			itTA.SeekTo(aR)
			continue
		}
		a := aR
		raIdx := itRA.pos
		taIdx := itTA.pos
		rBLo, rBHi := int(r.offsets[raIdx]), int(r.offsets[raIdx+1])
		tCLo, tCHi := int(tAC.offsets[taIdx]), int(tAC.offsets[taIdx+1])

		// Level 1: intersect b in R[a] ∩ S.keys.
		itRB.reset(r.targets[rBLo:rBHi])
		itSB.reset(s.keys)
		for !itRB.AtEnd() && !itSB.AtEnd() {
			bR := itRB.Key()
			bS := itSB.Key()
			if bR < bS {
				itRB.SeekTo(bS)
				continue
			}
			if bS < bR {
				itSB.SeekTo(bR)
				continue
			}
			b := bR
			rbEdge := rBLo + itRB.pos
			sbIdx := itSB.pos
			sCLo, sCHi := int(s.offsets[sbIdx]), int(s.offsets[sbIdx+1])
			mR := r.mults[rbEdge]
			wR := r.weights[rbEdge]

			// Level 2: intersect c in S[b] ∩ T[a].
			itSC.reset(s.targets[sCLo:sCHi])
			itTC.reset(tAC.targets[tCLo:tCHi])
			for !itSC.AtEnd() && !itTC.AtEnd() {
				cS := itSC.Key()
				cT := itTC.Key()
				if cS < cT {
					itSC.SeekTo(cT)
					continue
				}
				if cT < cS {
					itTC.SeekTo(cS)
					continue
				}
				c := cS
				scEdge := sCLo + itSC.pos
				tcEdge := tCLo + itTC.pos
				mS := s.mults[scEdge]
				mT := tAC.mults[tcEdge]
				wS := s.weights[scEdge]
				wT := tAC.weights[tcEdge]

				mult := mR * mS * mT
				wSum := wR*int64(mS*mT) + wS*int64(mR*mT) + wT*int64(mR*mS)
				res.Count += mult
				res.WeightSum += wSum
				if emit {
					sc.OutTriples = append(sc.OutTriples, WCOJTriangle{
						A: a, B: b, C: c, Mult: mult, Weight: wSum,
					})
				}
				itSC.Next()
				itTC.Next()
			}
			itRB.Next()
			itSB.Next()
		}
		itRA.Next()
		itTA.Next()
	}
	sc.Count = res.Count
	sc.WeightSum = res.WeightSum
	return res
}

// LeapfrogFourClique evaluates the 4-clique (K4) WCOJ over an undirected/ordered
// graph CSR (edges stored with src < dst):
//
//	E(a,b) ⋈ E(a,c) ⋈ E(a,d) ⋈ E(b,c) ⋈ E(b,d) ⋈ E(c,d),  a < b < c < d.
//
// Uses 3-way gallop intersection at Level 3 with zero intermediate hash tables
// (0 B/op, 0 allocs/op warm).
func LeapfrogFourClique(e *LeapfrogCSR, sc *LeapfrogJoinScratch, emit bool) WCOJAggResult {
	if sc == nil {
		sc = &LeapfrogJoinScratch{}
	}
	sc.OutQuads = sc.OutQuads[:0]
	var res WCOJAggResult
	if e == nil || len(e.keys) == 0 {
		sc.Count = 0
		sc.WeightSum = 0
		return res
	}
	var itA LeapfrogIter
	itA.reset(e.keys)
	var itB, itKB LeapfrogIter
	var itAC, itBC, itKC LeapfrogIter
	var itAD, itBD, itCD LeapfrogIter

	for !itA.AtEnd() {
		a := itA.Key()
		aIdx := itA.pos
		aLo, aHi := int(e.offsets[aIdx]), int(e.offsets[aIdx+1])
		aTargets := e.targets[aLo:aHi]

		itB.reset(aTargets)
		itB.SeekTo(a + 1)
		itKB.reset(e.keys)
		for !itB.AtEnd() && !itKB.AtEnd() {
			bA := itB.Key()
			bK := itKB.Key()
			if bA < bK {
				itB.SeekTo(bK)
				continue
			}
			if bK < bA {
				itKB.SeekTo(bA)
				continue
			}
			b := bA
			abEdge := aLo + itB.pos
			bIdx := itKB.pos
			bLo, bHi := int(e.offsets[bIdx]), int(e.offsets[bIdx+1])
			bTargets := e.targets[bLo:bHi]
			mAB, wAB := e.mults[abEdge], e.weights[abEdge]

			// Level 2: c in e[a] ∩ e[b] ∩ e.keys, c > b.
			itAC.reset(aTargets)
			itAC.SeekTo(b + 1)
			itBC.reset(bTargets)
			itBC.SeekTo(b + 1)
			itKC.reset(e.keys)
			itKC.SeekTo(b + 1)
			for !itAC.AtEnd() && !itBC.AtEnd() && !itKC.AtEnd() {
				mx := itAC.Key()
				if v := itBC.Key(); v > mx {
					mx = v
				}
				if v := itKC.Key(); v > mx {
					mx = v
				}
				if itAC.Key() != mx {
					itAC.SeekTo(mx)
					continue
				}
				if itBC.Key() != mx {
					itBC.SeekTo(mx)
					continue
				}
				if itKC.Key() != mx {
					itKC.SeekTo(mx)
					continue
				}
				c := mx
				acEdge := aLo + itAC.pos
				bcEdge := bLo + itBC.pos
				cIdx := itKC.pos
				cLo, cHi := int(e.offsets[cIdx]), int(e.offsets[cIdx+1])
				cTargets := e.targets[cLo:cHi]
				mAC, wAC := e.mults[acEdge], e.weights[acEdge]
				mBC, wBC := e.mults[bcEdge], e.weights[bcEdge]

				// Level 3: 3-way leapfrog intersection d in e[a] ∩ e[b] ∩ e[c], d > c.
				itAD.reset(aTargets)
				itAD.SeekTo(c + 1)
				itBD.reset(bTargets)
				itBD.SeekTo(c + 1)
				itCD.reset(cTargets)
				itCD.SeekTo(c + 1)
				for !itAD.AtEnd() && !itBD.AtEnd() && !itCD.AtEnd() {
					md := itAD.Key()
					if v := itBD.Key(); v > md {
						md = v
					}
					if v := itCD.Key(); v > md {
						md = v
					}
					if itAD.Key() != md {
						itAD.SeekTo(md)
						continue
					}
					if itBD.Key() != md {
						itBD.SeekTo(md)
						continue
					}
					if itCD.Key() != md {
						itCD.SeekTo(md)
						continue
					}
					d := md
					adEdge := aLo + itAD.pos
					bdEdge := bLo + itBD.pos
					cdEdge := cLo + itCD.pos
					mAD, wAD := e.mults[adEdge], e.weights[adEdge]
					mBD, wBD := e.mults[bdEdge], e.weights[bdEdge]
					mCD, wCD := e.mults[cdEdge], e.weights[cdEdge]

					mult := mAB * mAC * mBC * mAD * mBD * mCD
					wSum := wAB*int64(mult/mAB) + wAC*int64(mult/mAC) + wBC*int64(mult/mBC) +
						wAD*int64(mult/mAD) + wBD*int64(mult/mBD) + wCD*int64(mult/mCD)
					res.Count += mult
					res.WeightSum += wSum
					if emit {
						sc.OutQuads = append(sc.OutQuads, WCOJQuad{
							A: a, B: b, C: c, D: d, Mult: mult, Weight: wSum,
						})
					}
					itAD.Next()
					itBD.Next()
					itCD.Next()
				}
				itAC.Next()
				itBC.Next()
				itKC.Next()
			}
			itB.Next()
			itKB.Next()
		}
		itA.Next()
	}
	sc.Count = res.Count
	sc.WeightSum = res.WeightSum
	return res
}
