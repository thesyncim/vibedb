package pipe

import (
	"math"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// RLEGroupRun describes one run-length encoded (groupCode, value) tuple spanning
// RunLen consecutive logical rows. When Null is true the run represents NULL
// values and is skipped by non-NULL aggregates.
type RLEGroupRun struct {
	GroupCode uint32
	Val       int64
	RunLen    uint32
	Null      bool
}

// RLEValRun describes one run-length encoded value spanning RunLen consecutive rows.
type RLEValRun struct {
	Val    int64
	RunLen uint32
	Null   bool
}

// RLEGroupScratch holds reusable flat generation-stamped accumulators so
// RLEGroupSumCountMinMaxInto resets in O(1) time and allocates 0 B/op warm.
// Not safe for concurrent use; give each worker its own instance.
type RLEGroupScratch struct {
	sums   []int64
	mins   []int64
	maxs   []int64
	cnts   []int64
	seen   []uint32
	active []uint32
	out    []GroupAgg
	gen    uint32
}

func (sc *RLEGroupScratch) ensureGroups(need int) {
	if need <= cap(sc.sums) {
		sc.sums = sc.sums[:need]
		sc.mins = sc.mins[:need]
		sc.maxs = sc.maxs[:need]
		sc.cnts = sc.cnts[:need]
		sc.seen = sc.seen[:need]
		return
	}
	grow := max(need, cap(sc.sums)*2, 64)
	sums := make([]int64, grow)
	mins := make([]int64, grow)
	maxs := make([]int64, grow)
	cnts := make([]int64, grow)
	seen := make([]uint32, grow)
	copy(sums, sc.sums)
	copy(mins, sc.mins)
	copy(maxs, sc.maxs)
	copy(cnts, sc.cnts)
	copy(seen, sc.seen)
	sc.sums = sums
	sc.mins = mins
	sc.maxs = maxs
	sc.cnts = cnts
	sc.seen = seen
}

func (sc *RLEGroupScratch) nextGen() uint32 {
	sc.gen++
	if sc.gen == 0 {
		clear(sc.seen)
		sc.gen = 1
	}
	return sc.gen
}

// RLEGroupSumCountMinMaxInto aggregates run-length encoded (groupCode, val, runLen)
// tuples directly in O(runs) time instead of O(rows). Each run contributes
// sum += val * int64(runLen) (exact two's-complement parity with row-by-row
// addition) and count += int64(runLen). Warm calls allocate 0 B/op, 0 allocs/op.
func RLEGroupSumCountMinMaxInto(runs []RLEGroupRun, sc *RLEGroupScratch) []GroupAgg {
	if sc == nil {
		var tmp RLEGroupScratch
		return RLEGroupSumCountMinMaxInto(runs, &tmp)
	}
	sc.out = sc.out[:0]
	if len(runs) == 0 {
		return sc.out
	}
	gen := sc.nextGen()
	sc.active = sc.active[:0]

	for i := range runs {
		r := runs[i]
		if r.Null || r.RunLen == 0 {
			continue
		}
		g := int(r.GroupCode)
		if g >= len(sc.seen) {
			sc.ensureGroups(g + 1)
		}
		n := int64(r.RunLen)
		v := r.Val
		contrib := v * n
		if sc.seen[g] != gen {
			sc.seen[g] = gen
			sc.cnts[g] = n
			sc.sums[g] = contrib
			sc.mins[g] = v
			sc.maxs[g] = v
			sc.active = append(sc.active, r.GroupCode)
		} else {
			sc.cnts[g] += n
			sc.sums[g] += contrib
			if v < sc.mins[g] {
				sc.mins[g] = v
			}
			if v > sc.maxs[g] {
				sc.maxs[g] = v
			}
		}
	}

	if cap(sc.out) < len(sc.active) {
		sc.out = make([]GroupAgg, 0, len(sc.active))
	}
	for _, code := range sc.active {
		g := int(code)
		sc.out = append(sc.out, GroupAgg{
			Key:   int64(code),
			Count: sc.cnts[g],
			Sum:   sc.sums[g],
			Min:   sc.mins[g],
			Max:   sc.maxs[g],
		})
	}
	return sc.out
}

// RLESumCountMinMaxInto aggregates ungrouped value runs directly in O(runs) time.
// Returns (agg, true) if at least one non-NULL row was observed.
func RLESumCountMinMaxInto(runs []RLEValRun) (GroupAgg, bool) {
	var ag GroupAgg
	has := false
	for i := range runs {
		r := runs[i]
		if r.Null || r.RunLen == 0 {
			continue
		}
		n := int64(r.RunLen)
		v := r.Val
		if !has {
			ag.Min, ag.Max, has = v, v, true
		} else {
			if v < ag.Min {
				ag.Min = v
			}
			if v > ag.Max {
				ag.Max = v
			}
		}
		ag.Count += n
		ag.Sum += v * n
	}
	return ag, has
}

// DictJoinScratch holds reusable pointer-free SWAR lookup and CSR posting
// buffers for DictDomainEquiJoinInto. Zero Go maps, zero string() casts, and
// 0 B/op, 0 allocs/op warm. Not safe for concurrent use.
type DictJoinScratch struct {
	lookup    bytemap.Table[uint32]
	leftCanon []int32
	remap     []int32
	head      []int32
	next      []int32
	matchCnt  []int64
	pairs     []JoinPair
}

func growI32(dst []int32, n int) []int32 {
	if cap(dst) < n {
		return make([]int32, n)
	}
	return dst[:n]
}

// buildDictRemap populates sc.leftCanon (mapping duplicate left dictionary
// entries to their canonical first code) and sc.remap (mapping each right
// dictionary code to the canonical left code, or -1 if unmatched/NULL).
func (sc *DictJoinScratch) buildDictRemap(
	leftDict [][]byte, leftNullCode int,
	rightDict [][]byte, rightNullCode int,
) (validPairs int) {
	sc.lookup.Reset()
	sc.lookup.Reserve(len(leftDict))
	sc.leftCanon = growI32(sc.leftCanon, len(leftDict))
	for lc, entry := range leftDict {
		if lc == leftNullCode {
			sc.leftCanon[lc] = -1
			continue
		}
		if prev, exists := sc.lookup.Get(entry); exists {
			sc.leftCanon[lc] = int32(prev)
			continue
		}
		sc.lookup.Put(entry, uint32(lc))
		sc.leftCanon[lc] = int32(lc)
	}

	sc.remap = growI32(sc.remap, len(rightDict))
	for rc, entry := range rightDict {
		if rc == rightNullCode {
			sc.remap[rc] = -1
			continue
		}
		if lc, ok := sc.lookup.Get(entry); ok {
			sc.remap[rc] = int32(lc)
			validPairs++
		} else {
			sc.remap[rc] = -1
		}
	}
	return validPairs
}

// DictDomainEquiJoinInto executes an inner equi-join between two dictionary-
// encoded columns purely in uint32 code space:
//  1. Maps rightDict entries into canonical leftDict codes ONCE in O(|D_L|+|D_R|)
//     via internal/bytemap (zero string() casts, zero Go maps).
//  2. Builds an integer-indexed posting list over leftCodes.
//  3. Probes rightCodes purely by uint32 equality with ZERO byte comparisons
//     or string hashes per row.
//
// Pass -1 for leftNullCode / rightNullCode when the column has no NULL dictionary
// entry. Unmatched and NULL codes are excluded (SQL inner-join semantics).
// Warm calls reusing sc allocate 0 B/op, 0 allocs/op.
func DictDomainEquiJoinInto(
	leftDict [][]byte, leftCodes []uint32, leftNullCode int,
	rightDict [][]byte, rightCodes []uint32, rightNullCode int,
	sc *DictJoinScratch,
) []JoinPair {
	if sc == nil {
		var tmp DictJoinScratch
		return DictDomainEquiJoinInto(leftDict, leftCodes, leftNullCode, rightDict, rightCodes, rightNullCode, &tmp)
	}
	sc.pairs = sc.pairs[:0]
	if len(leftDict) == 0 || len(rightDict) == 0 || len(leftCodes) == 0 || len(rightCodes) == 0 {
		return sc.pairs
	}
	if sc.buildDictRemap(leftDict, leftNullCode, rightDict, rightNullCode) == 0 {
		return sc.pairs
	}

	// Build integer-indexed linked posting lists over left rows.
	sc.head = growI32(sc.head, len(leftDict))
	for i := range sc.head {
		sc.head[i] = -1
	}
	sc.next = growI32(sc.next, len(leftCodes))
	leftLen := len(leftDict)
	for li := len(leftCodes) - 1; li >= 0; li-- {
		raw := int(leftCodes[li])
		if raw >= leftLen {
			continue
		}
		canon := sc.leftCanon[raw]
		if canon < 0 {
			continue
		}
		sc.next[li] = sc.head[canon]
		sc.head[canon] = int32(li)
	}

	// Probe right rows purely on integer dictionary codes.
	rightLen := len(rightDict)
	remap := sc.remap
	head := sc.head
	next := sc.next
	pairs := sc.pairs
	for ri, rc := range rightCodes {
		if uint64(rc) >= uint64(rightLen) {
			continue
		}
		lc := remap[rc]
		if lc < 0 {
			continue
		}
		for li := head[lc]; li >= 0; li = next[li] {
			pairs = append(pairs, JoinPair{
				BuildRow: uint32(li),
				ProbeRow: uint32(ri),
			})
		}
	}
	sc.pairs = pairs
	return sc.pairs
}

// DictDomainEquiJoinCountInto returns the exact inner-join output cardinality
// between two dictionary-encoded columns in O(|D_L| + |D_R| + N_L + N_R) time
// without materializing JoinPair tuples. Allocates 0 B/op, 0 allocs/op warm.
func DictDomainEquiJoinCountInto(
	leftDict [][]byte, leftCodes []uint32, leftNullCode int,
	rightDict [][]byte, rightCodes []uint32, rightNullCode int,
	sc *DictJoinScratch,
) uint64 {
	if sc == nil {
		var tmp DictJoinScratch
		return DictDomainEquiJoinCountInto(leftDict, leftCodes, leftNullCode, rightDict, rightCodes, rightNullCode, &tmp)
	}
	if len(leftDict) == 0 || len(rightDict) == 0 || len(leftCodes) == 0 || len(rightCodes) == 0 {
		return 0
	}
	if sc.buildDictRemap(leftDict, leftNullCode, rightDict, rightNullCode) == 0 {
		return 0
	}
	if cap(sc.matchCnt) < len(leftDict) {
		sc.matchCnt = make([]int64, len(leftDict))
	} else {
		sc.matchCnt = sc.matchCnt[:len(leftDict)]
		clear(sc.matchCnt)
	}
	leftLen := len(leftDict)
	for _, raw := range leftCodes {
		if int(raw) >= leftLen {
			continue
		}
		canon := sc.leftCanon[raw]
		if canon >= 0 {
			sc.matchCnt[canon]++
		}
	}
	rightLen := len(rightDict)
	var total uint64
	for _, rc := range rightCodes {
		if uint64(rc) >= uint64(rightLen) {
			continue
		}
		lc := sc.remap[rc]
		if lc >= 0 {
			total += uint64(sc.matchCnt[lc])
		}
	}
	return total
}

// FORRangeResult holds exact COUNT/SUM/MIN/MAX computed directly in Frame-Of-
// Reference (FOR) compressed code space with a single base adjustment at the end.
type FORRangeResult struct {
	Count     uint64
	Sum       int64
	Min       int64
	Max       int64
	HasValue  bool
	FullSkip  bool
	FullMatch bool
}

// shiftFORBounds maps signed predicate bounds [lo, hi] into unsigned code space
// [cLo, cHi] clamped to [0, maxCode] without signed-subtraction overflow.
func shiftFORBounds(base, lo, hi int64, maxCode uint64) (cLo, cHi uint64, fullSkip, fullMatch bool) {
	if lo > hi {
		return 0, 0, true, false
	}
	if lo > base {
		dLo := uint64(lo) - uint64(base)
		if dLo > maxCode {
			return 0, 0, true, false
		}
		cLo = dLo
	} else {
		cLo = 0
	}
	if hi < base {
		return 0, 0, true, false
	}
	dHi := uint64(hi) - uint64(base)
	if dHi < maxCode {
		cHi = dHi
	} else {
		cHi = maxCode
	}
	if cLo > cHi {
		return 0, 0, true, false
	}
	return cLo, cHi, false, cLo == 0 && cHi == maxCode
}

func isFORRowNull(nulls []uint64, row int) bool {
	if len(nulls) == 0 {
		return false
	}
	return (nulls[row>>6] & (1 << (uint(row) & 63))) != 0
}

// FORRangeSumCountU16Into evaluates WHERE (base+code) BETWEEN lo AND hi and
// computes exact COUNT/SUM/MIN/MAX directly on uint16 FOR codes, shifting the
// predicate bounds into code space and adjusting SUM ONCE at the end
// (sum += count * base). Optional nulls bitmap is LSB-first (1 = NULL).
// Zero allocations.
func FORRangeSumCountU16Into(codes []uint16, base int64, nulls []uint64, lo, hi int64) FORRangeResult {
	var res FORRangeResult
	if len(codes) == 0 {
		return res
	}
	cLo, cHi, fullSkip, fullMatch := shiftFORBounds(base, lo, hi, math.MaxUint16)
	if fullSkip {
		res.FullSkip = true
		return res
	}
	res.FullMatch = fullMatch
	loC := uint16(cLo)
	width := uint16(cHi - cLo)
	var cnt, codeSum uint64
	minC := uint16(math.MaxUint16)
	maxC := uint16(0)

	if fullMatch && len(nulls) == 0 {
		for _, c := range codes {
			codeSum += uint64(c)
			minC = min(minC, c)
			maxC = max(maxC, c)
		}
		cnt = uint64(len(codes))
	} else if len(nulls) == 0 {
		// 4-way unrolled branchless range accumulate (zero branch mispredicts at 50% selectivity).
		i := 0
		for ; i+3 < len(codes); i += 4 {
			c0, c1, c2, c3 := codes[i], codes[i+1], codes[i+2], codes[i+3]
			if c0-loC <= width {
				cnt++
				codeSum += uint64(c0)
				minC = min(minC, c0)
				maxC = max(maxC, c0)
			}
			if c1-loC <= width {
				cnt++
				codeSum += uint64(c1)
				minC = min(minC, c1)
				maxC = max(maxC, c1)
			}
			if c2-loC <= width {
				cnt++
				codeSum += uint64(c2)
				minC = min(minC, c2)
				maxC = max(maxC, c2)
			}
			if c3-loC <= width {
				cnt++
				codeSum += uint64(c3)
				minC = min(minC, c3)
				maxC = max(maxC, c3)
			}
		}
		for ; i < len(codes); i++ {
			c := codes[i]
			if c-loC <= width {
				cnt++
				codeSum += uint64(c)
				minC = min(minC, c)
				maxC = max(maxC, c)
			}
		}
	} else {
		for i, c := range codes {
			if isFORRowNull(nulls, i) {
				continue
			}
			if fullMatch || c-loC <= width {
				cnt++
				codeSum += uint64(c)
				minC = min(minC, c)
				maxC = max(maxC, c)
			}
		}
	}
	if cnt == 0 {
		return res
	}
	res.Count = cnt
	res.Sum = int64(codeSum) + int64(cnt)*base
	res.Min = base + int64(minC)
	res.Max = base + int64(maxC)
	res.HasValue = true
	return res
}

// FORRangeSumCountU32Into evaluates WHERE (base+code) BETWEEN lo AND hi and
// computes exact COUNT/SUM/MIN/MAX directly on uint32 FOR codes, shifting the
// predicate bounds into code space and adjusting SUM ONCE at the end
// (sum += count * base). Optional nulls bitmap is LSB-first (1 = NULL).
// Zero allocations.
func FORRangeSumCountU32Into(codes []uint32, base int64, nulls []uint64, lo, hi int64) FORRangeResult {
	var res FORRangeResult
	if len(codes) == 0 {
		return res
	}
	cLo, cHi, fullSkip, fullMatch := shiftFORBounds(base, lo, hi, math.MaxUint32)
	if fullSkip {
		res.FullSkip = true
		return res
	}
	res.FullMatch = fullMatch
	loC := uint32(cLo)
	width := uint32(cHi - cLo)
	var cnt, codeSum uint64
	minC := uint32(math.MaxUint32)
	maxC := uint32(0)

	if fullMatch && len(nulls) == 0 {
		for _, c := range codes {
			codeSum += uint64(c)
			minC = min(minC, c)
			maxC = max(maxC, c)
		}
		cnt = uint64(len(codes))
	} else if len(nulls) == 0 {
		// 4-way unrolled branchless range accumulate (zero branch mispredicts at 50% selectivity).
		i := 0
		for ; i+3 < len(codes); i += 4 {
			c0, c1, c2, c3 := codes[i], codes[i+1], codes[i+2], codes[i+3]
			if c0-loC <= width {
				cnt++
				codeSum += uint64(c0)
				minC = min(minC, c0)
				maxC = max(maxC, c0)
			}
			if c1-loC <= width {
				cnt++
				codeSum += uint64(c1)
				minC = min(minC, c1)
				maxC = max(maxC, c1)
			}
			if c2-loC <= width {
				cnt++
				codeSum += uint64(c2)
				minC = min(minC, c2)
				maxC = max(maxC, c2)
			}
			if c3-loC <= width {
				cnt++
				codeSum += uint64(c3)
				minC = min(minC, c3)
				maxC = max(maxC, c3)
			}
		}
		for ; i < len(codes); i++ {
			c := codes[i]
			if c-loC <= width {
				cnt++
				codeSum += uint64(c)
				minC = min(minC, c)
				maxC = max(maxC, c)
			}
		}
	} else {
		for i, c := range codes {
			if isFORRowNull(nulls, i) {
				continue
			}
			if fullMatch || c-loC <= width {
				cnt++
				codeSum += uint64(c)
				minC = min(minC, c)
				maxC = max(maxC, c)
			}
		}
	}
	if cnt == 0 {
		return res
	}
	res.Count = cnt
	res.Sum = int64(codeSum) + int64(cnt)*base
	res.Min = base + int64(minC)
	res.Max = base + int64(maxC)
	res.HasValue = true
	return res
}
