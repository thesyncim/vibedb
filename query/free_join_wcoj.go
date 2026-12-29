package query

import (
	"fmt"
	"slices"
)

// WCOJPair represents a binary relation tuple (First, Second).
type WCOJPair struct {
	First  int64
	Second int64
}

// WCOJBinaryRel is a compact 2-level sorted trie over distinct (First, Second)
// pairs with exact duplicate multiplicities.
//
// Level 0 stores strictly ascending distinct First values (`keys`) and CSR
// offsets into level 1. Level 1 stores strictly ascending distinct Second
// values (`vals`) per First key together with exact occurrence counts (`mults`).
type WCOJBinaryRel struct {
	keys    []int64
	offsets []int32
	vals    []int64
	mults   []int64
}

// NewWCOJBinaryRel builds a sorted 2-level trie from arbitrary (possibly
// unsorted or duplicated) binary pairs without mutating the caller's slice.
// Callers implementing SQL inner equijoins must exclude NULL keys beforehand.
func NewWCOJBinaryRel(pairs []WCOJPair) *WCOJBinaryRel {
	if len(pairs) == 0 {
		return &WCOJBinaryRel{}
	}
	buf := make([]WCOJPair, len(pairs))
	copy(buf, pairs)
	slices.SortFunc(buf, func(a, b WCOJPair) int {
		if a.First != b.First {
			if a.First < b.First {
				return -1
			}
			return 1
		}
		if a.Second < b.Second {
			return -1
		}
		if a.Second > b.Second {
			return 1
		}
		return 0
	})
	return WCOJBinaryRelFromSorted(buf)
}

// WCOJBinaryRelFromSorted builds a 2-level trie from pairs already sorted
// lexicographically by (First, Second), collapsing duplicates into exact
// multiplicities.
func WCOJBinaryRelFromSorted(sorted []WCOJPair) *WCOJBinaryRel {
	if len(sorted) == 0 {
		return &WCOJBinaryRel{}
	}
	rel := &WCOJBinaryRel{
		offsets: make([]int32, 1, 16),
	}
	i := 0
	for i < len(sorted) {
		first := sorted[i].First
		rel.keys = append(rel.keys, first)
		for i < len(sorted) && sorted[i].First == first {
			second := sorted[i].Second
			var mult int64
			for i < len(sorted) && sorted[i].First == first && sorted[i].Second == second {
				mult++
				i++
			}
			rel.vals = append(rel.vals, second)
			rel.mults = append(rel.mults, mult)
		}
		rel.offsets = append(rel.offsets, int32(len(rel.vals)))
	}
	return rel
}

// Empty reports whether the relation contains zero tuples.
func (r *WCOJBinaryRel) Empty() bool {
	return r == nil || len(r.keys) == 0
}

func (r *WCOJBinaryRel) valsSlice(firstIdx int) ([]int64, []int64) {
	lo, hi := r.offsets[firstIdx], r.offsets[firstIdx+1]
	return r.vals[lo:hi], r.mults[lo:hi]
}

// leapfrogSeek returns the smallest index i >= pos in sorted slice s such that
// s[i] >= target, or len(s) if no such index exists.
//
// Exponential (galloping) probing followed by binary search achieves
// O(log(gap)) seek time, which underpins Leapfrog Triejoin's worst-case
// optimality on skewed and cyclic joins.
func leapfrogSeek(s []int64, pos int, target int64) int {
	n := len(s)
	if pos >= n || s[pos] >= target {
		return pos
	}
	step := 1
	hi := pos + step
	for hi < n && s[hi] < target {
		pos = hi
		step <<= 1
		hi = pos + step
	}
	if hi >= n {
		hi = n
	}
	lo := pos + 1
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if s[mid] < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// leapfrogRunLen counts consecutive occurrences of s[pos] starting at pos.
func leapfrogRunLen(s []int64, pos int) int64 {
	v := s[pos]
	end := pos + 1
	for end < len(s) && s[end] == v {
		end++
	}
	return int64(end - pos)
}

// LeapfrogIntersect2 intersects two sorted int64 slices using galloping
// leapfrog search, invoking emit once per distinct common key with exact
// duplicate multiplicity count(a, key) * count(b, key).
func LeapfrogIntersect2(a, b []int64, emit func(key, mult int64)) {
	if len(a) == 0 || len(b) == 0 {
		return
	}
	ia, ib := 0, 0
	for ia < len(a) && ib < len(b) {
		va, vb := a[ia], b[ib]
		if va < vb {
			ia = leapfrogSeek(a, ia, vb)
			continue
		}
		if vb < va {
			ib = leapfrogSeek(b, ib, va)
			continue
		}
		ma := leapfrogRunLen(a, ia)
		mb := leapfrogRunLen(b, ib)
		if emit != nil {
			emit(va, ma*mb)
		}
		ia += int(ma)
		ib += int(mb)
	}
}

// LeapfrogIntersect3 intersects three sorted int64 slices using cyclic
// galloping leapfrog search, invoking emit once per distinct common key with
// exact duplicate multiplicity count(a, key) * count(b, key) * count(c, key).
func LeapfrogIntersect3(a, b, c []int64, emit func(key, mult int64)) {
	if len(a) == 0 || len(b) == 0 || len(c) == 0 {
		return
	}
	iters := [3]struct {
		s   []int64
		pos int
	}{
		{s: a}, {s: b}, {s: c},
	}
	// Sort the 3 iterators by initial head value to establish the cyclic invariant.
	if iters[0].s[0] > iters[1].s[0] {
		iters[0], iters[1] = iters[1], iters[0]
	}
	if iters[1].s[0] > iters[2].s[0] {
		iters[1], iters[2] = iters[2], iters[1]
	}
	if iters[0].s[0] > iters[1].s[0] {
		iters[0], iters[1] = iters[1], iters[0]
	}

	p := 0
	maxVal := iters[2].s[0]
	for {
		cur := iters[p].s[iters[p].pos]
		if cur == maxVal {
			m0 := leapfrogRunLen(iters[0].s, iters[0].pos)
			m1 := leapfrogRunLen(iters[1].s, iters[1].pos)
			m2 := leapfrogRunLen(iters[2].s, iters[2].pos)
			if emit != nil {
				emit(maxVal, m0*m1*m2)
			}
			// Advance past the full duplicate run of the current iterator.
			nextPos := iters[p].pos + int(leapfrogRunLen(iters[p].s, iters[p].pos))
			if nextPos >= len(iters[p].s) {
				return
			}
			iters[p].pos = nextPos
			maxVal = iters[p].s[nextPos]
			p = (p + 1) % 3
			continue
		}
		nextPos := leapfrogSeek(iters[p].s, iters[p].pos, maxVal)
		if nextPos >= len(iters[p].s) {
			return
		}
		iters[p].pos = nextPos
		maxVal = iters[p].s[nextPos]
		p = (p + 1) % 3
	}
}

// WCOJTriangleJoin executes the worst-case optimal cyclic triangle join
// R(a, b) ⋈ S(b, c) ⋈ T(a, c) via Leapfrog Triejoin in variable order (a, b, c)
// without materializing quadratic intermediate pairs.
//
// Returns the total join output cardinality (sum of exact multiplicities).
// When emit is non-nil, it is invoked once per distinct matching triple
// (a, b, c) with its exact multiplicity mR * mS * mT.
func WCOJTriangleJoin(r, s, t *WCOJBinaryRel, emit func(a, b, c, mult int64)) int64 {
	if r.Empty() || s.Empty() || t.Empty() {
		return 0
	}
	var total int64
	rKeys, tKeys, sKeys := r.keys, t.keys, s.keys

	// Level 0: intersect variable a across R.keys and T.keys.
	ia, it := 0, 0
	for ia < len(rKeys) && it < len(tKeys) {
		va, vt := rKeys[ia], tKeys[it]
		if va < vt {
			ia = leapfrogSeek(rKeys, ia, vt)
			continue
		}
		if vt < va {
			it = leapfrogSeek(tKeys, it, va)
			continue
		}
		rbVals, rbMults := r.valsSlice(ia)
		tcVals, tcMults := t.valsSlice(it)

		// Level 1: intersect variable b across R[a] and S.keys.
		ib, is := 0, 0
		for ib < len(rbVals) && is < len(sKeys) {
			vb, vs := rbVals[ib], sKeys[is]
			if vb < vs {
				ib = leapfrogSeek(rbVals, ib, vs)
				continue
			}
			if vs < vb {
				is = leapfrogSeek(sKeys, is, vb)
				continue
			}
			mR := rbMults[ib]
			scVals, scMults := s.valsSlice(is)

			// Level 2: intersect variable c across S[b] and T[a].
			ics, ict := 0, 0
			for ics < len(scVals) && ict < len(tcVals) {
				vcs, vct := scVals[ics], tcVals[ict]
				if vcs < vct {
					ics = leapfrogSeek(scVals, ics, vct)
					continue
				}
				if vct < vcs {
					ict = leapfrogSeek(tcVals, ict, vcs)
					continue
				}
				m := mR * scMults[ics] * tcMults[ict]
				total += m
				if emit != nil {
					emit(va, vb, vcs, m)
				}
				ics++
				ict++
			}
			ib++
			is++
		}
		ia++
		it++
	}
	return total
}

// WCOJClause binds a sorted binary relation Rel(Vars[0], Vars[1]) inside a
// general recursive Leapfrog Triejoin / Free-Join query (e.g. 4-cycle, star,
// chain). Vars must satisfy 0 <= Vars[0] < Vars[1] < numVars.
type WCOJClause struct {
	Rel  *WCOJBinaryRel
	Vars [2]int
}

type wcojIter struct {
	keys     []int64
	mults    []int64 // nil at level 0 (multiplicity applied when Vars[1] is bound)
	pos      int
	clause   int
	isSecond bool
}

type wcojExec struct {
	clauses     []WCOJClause
	numVars     int
	binding     []int64
	clauseFirst []int
	emit        func(binding []int64, mult int64)
	total       int64
}

// WCOJJoin executes a general Leapfrog Triejoin / Free-Join query over binary
// relations bound to variables 0..numVars-1 in ascending variable order.
// It handles cyclic 4-cycles, stars, chains, and triangles with exact
// duplicate multiplicities and zero intermediate blowup.
func WCOJJoin(clauses []WCOJClause, numVars int, emit func(binding []int64, mult int64)) (int64, error) {
	if numVars <= 0 || len(clauses) == 0 {
		return 0, nil
	}
	for i, c := range clauses {
		if c.Vars[0] < 0 || c.Vars[1] < 0 || c.Vars[0] >= numVars || c.Vars[1] >= numVars || c.Vars[0] >= c.Vars[1] {
			return 0, fmt.Errorf("query: wcoj clause %d has invalid variable order [%d, %d] for %d vars", i, c.Vars[0], c.Vars[1], numVars)
		}
		if c.Rel.Empty() {
			return 0, nil
		}
	}

	var bindBuf [8]int64
	var firstBuf [8]int
	binding := bindBuf[:numVars]
	if numVars > len(bindBuf) {
		binding = make([]int64, numVars)
	}
	clauseFirst := firstBuf[:len(clauses)]
	if len(clauses) > len(firstBuf) {
		clauseFirst = make([]int, len(clauses))
	}

	ex := &wcojExec{
		clauses:     clauses,
		numVars:     numVars,
		binding:     binding,
		clauseFirst: clauseFirst,
		emit:        emit,
	}
	ex.bindVar(0, 1)
	return ex.total, nil
}

func (ex *wcojExec) bindVar(v int, mult int64) {
	if v == ex.numVars {
		ex.total += mult
		if ex.emit != nil {
			ex.emit(ex.binding, mult)
		}
		return
	}

	var iterBuf [8]wcojIter
	iters := iterBuf[:0]
	for ci, c := range ex.clauses {
		if c.Vars[0] == v {
			iters = append(iters, wcojIter{keys: c.Rel.keys, clause: ci})
		} else if c.Vars[1] == v {
			vals, mults := c.Rel.valsSlice(ex.clauseFirst[ci])
			if len(vals) == 0 {
				return
			}
			iters = append(iters, wcojIter{keys: vals, mults: mults, clause: ci, isSecond: true})
		}
	}
	if len(iters) == 0 {
		return
	}

	// Single-iterator fast path.
	if len(iters) == 1 {
		it := iters[0]
		for i, val := range it.keys {
			ex.binding[v] = val
			m := mult
			if it.isSecond {
				m *= it.mults[i]
			} else {
				ex.clauseFirst[it.clause] = i
			}
			ex.bindVar(v+1, m)
		}
		return
	}

	// Insertion sort iterators by initial head value to satisfy cyclic leapfrog invariant.
	for i := 1; i < len(iters); i++ {
		cur := iters[i]
		j := i - 1
		for j >= 0 && iters[j].keys[0] > cur.keys[0] {
			iters[j+1] = iters[j]
			j--
		}
		iters[j+1] = cur
	}

	k := len(iters)
	p := 0
	maxVal := iters[k-1].keys[0]
	for {
		cur := iters[p].keys[iters[p].pos]
		if cur == maxVal {
			ex.binding[v] = maxVal
			m := mult
			for i := range k {
				if iters[i].isSecond {
					m *= iters[i].mults[iters[i].pos]
				} else {
					ex.clauseFirst[iters[i].clause] = iters[i].pos
				}
			}
			ex.bindVar(v+1, m)
			nextPos := iters[p].pos + 1
			if nextPos >= len(iters[p].keys) {
				return
			}
			iters[p].pos = nextPos
			maxVal = iters[p].keys[nextPos]
			p = (p + 1) % k
			continue
		}
		nextPos := leapfrogSeek(iters[p].keys, iters[p].pos, maxVal)
		if nextPos >= len(iters[p].keys) {
			return
		}
		iters[p].pos = nextPos
		maxVal = iters[p].keys[nextPos]
		p = (p + 1) % k
	}
}
