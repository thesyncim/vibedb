package pgfts

import (
	"bytes"
	"math"
)

const invPosNorm = math.Pi * math.Pi / 6.0 // sum_{k=1..inf} 1/k^2 (~1.6449340668)

func resolveWeights(weights [4]float32) [4]float32 {
	if weights == [4]float32{} {
		return DefaultWeights
	}
	return weights
}

var (
	wordDistTable [101]float64
	harmonicSqSum [257]float64
)

func init() {
	for w := 0; w <= 100; w++ {
		wordDistTable[w] = 1.0 / (1.005 + 0.05*math.Exp(float64(w)/1.5-2.0))
	}
	var sum float64
	for k := 1; k <= 256; k++ {
		sum += 1.0 / float64(k*k)
		harmonicSqSum[k] = sum
	}
}

func wordDistance(w int32) float64 {
	if w > 100 {
		return 1e-30
	}
	if w < 0 {
		w = 0
	}
	return wordDistTable[w]
}

func applyRankNorm(res float64, v *TSVector, norm uint32, meanHarmonic float64, countStripped bool) float32 {
	if res <= 0 {
		return 0
	}
	docLen := len(v.Positions)
	if docLen == 0 && countStripped {
		docLen = len(v.Entries)
	}
	uniqWords := len(v.Entries)

	if norm&RankNormLogLen != 0 && docLen > 0 {
		res /= 1.0 + math.Log(float64(docLen))
	}
	if norm&RankNormLen != 0 && docLen > 0 {
		res /= float64(docLen)
	}
	if norm&RankNormHarmonic != 0 && meanHarmonic > 0 {
		res /= meanHarmonic
	}
	if norm&RankNormUniq != 0 && uniqWords > 0 {
		res /= float64(uniqWords)
	}
	if norm&RankNormLogUniq != 0 && uniqWords > 0 {
		res /= 1.0 + math.Log(float64(uniqWords))
	}
	if norm&RankNormRankPlus1 != 0 {
		res = res / (res + 1.0)
	}
	return float32(res)
}

type rankLeaf struct {
	nodeIdx    int32
	entryStart int32
	entryEnd   int32 // exclusive; entryStart == entryEnd means absent
	weightMask uint8
}

// collectPositiveLeaves appends positive (non-negated) OpLexeme nodes of q
// into dst, also reporting whether q contains any OpAnd or OpPhrase operator.
func collectPositiveLeaves(v *TSVector, q *TSQuery, idx int32, dst []rankLeaf, hasAnd, hasPhrase, hasNot *bool) []rankLeaf {
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		lex := q.Arena[n.LexOff : n.LexOff+n.LexLen]
		var start, end int32
		if !n.Prefix {
			ei := v.FindLexeme(lex)
			if ei >= 0 {
				start, end = int32(ei), int32(ei+1)
			}
		} else {
			ei := v.LowerBoundLexeme(lex)
			start = int32(ei)
			for ei < len(v.Entries) && bytes.HasPrefix(v.LexemeBytes(ei), lex) {
				ei++
			}
			end = int32(ei)
		}
		return append(dst, rankLeaf{
			nodeIdx:    idx,
			entryStart: start,
			entryEnd:   end,
			weightMask: n.WeightMask,
		})
	case OpNot:
		// Negated terms do not contribute positive rank weights.
		*hasNot = true
		return dst
	case OpAnd:
		*hasAnd = true
		dst = collectPositiveLeaves(v, q, n.Left, dst, hasAnd, hasPhrase, hasNot)
		return collectPositiveLeaves(v, q, n.Right, dst, hasAnd, hasPhrase, hasNot)
	case OpOr:
		dst = collectPositiveLeaves(v, q, n.Left, dst, hasAnd, hasPhrase, hasNot)
		return collectPositiveLeaves(v, q, n.Right, dst, hasAnd, hasPhrase, hasNot)
	case OpPhrase:
		*hasAnd = true
		*hasPhrase = true
		dst = collectPositiveLeaves(v, q, n.Left, dst, hasAnd, hasPhrase, hasNot)
		return collectPositiveLeaves(v, q, n.Right, dst, hasAnd, hasPhrase, hasNot)
	default:
		return dst
	}
}

// Rank computes PostgreSQL's ts_rank relevance score for v against q using
// weight vector weights ({D, C, B, A}; zero value uses DefaultWeights
// {0.1, 0.2, 0.4, 1.0}) and normalization bitmask norm (0, 1, 2, 4, 8, 16, 32).
//
// Rank is read-only on both v and q (goroutine-safe) and executes with
// 0 B/op, 0 allocs/op for queries with up to 64 positive lexemes.
func Rank(v *TSVector, q *TSQuery, weights [4]float32, norm uint32) float32 {
	if v == nil || q == nil || q.Empty() || len(v.Entries) == 0 {
		return 0
	}
	w := resolveWeights(weights)

	var leafStack [64]rankLeaf
	var hasAnd, hasPhrase, hasNot bool
	leaves := collectPositiveLeaves(v, q, q.Root, leafStack[:0], &hasAnd, &hasPhrase, &hasNot)
	if len(leaves) == 0 {
		return 0
	}

	matchedCount := 0
	for i := range leaves {
		if leaves[i].entryStart < leaves[i].entryEnd {
			matchedCount++
		}
	}
	if matchedCount == 0 {
		return 0
	}

	var score float64
	if hasAnd && matchedCount >= 2 && len(v.Positions) > 0 {
		score = calcRankAnd(v, leaves, w)
	} else {
		score = calcRankOr(v, leaves, w)
	}
	return applyRankNorm(score, v, norm, 0, true)
}

func calcRankOr(v *TSVector, leaves []rankLeaf, w [4]float32) float64 {
	var total float64
	for _, lf := range leaves {
		if lf.entryStart >= lf.entryEnd {
			continue
		}
		var cnt [4]int
		for ei := lf.entryStart; ei < lf.entryEnd; ei++ {
			positions := v.LexemePositions(int(ei))
			if len(positions) == 0 {
				if lf.weightMask == 0 {
					cnt[WeightD]++
				}
				continue
			}
			for _, p := range positions {
				wt := p.Weight()
				if lf.weightMask != 0 && (uint8(1)<<wt)&lf.weightMask == 0 {
					continue
				}
				cnt[wt]++
			}
		}
		var termScore float64
		for c := 0; c < 4; c++ {
			if cnt[c] == 0 {
				continue
			}
			limit := cnt[c]
			if limit > 256 {
				limit = 256
			}
			termScore += float64(w[c]) * harmonicSqSum[limit]
		}
		total += termScore / invPosNorm
	}
	return total / float64(len(leaves))
}

func calcRankAnd(v *TSVector, leaves []rankLeaf, w [4]float32) float64 {
	// Combine proximity between pairs of matched distinct query terms with
	// base frequency-weighted relevance (mirrors PG tsrank.c calc_rank_and).
	var proxSum float64
	pairs := 0
	for i := 0; i < len(leaves); i++ {
		if leaves[i].entryStart >= leaves[i].entryEnd {
			continue
		}
		for j := i + 1; j < len(leaves); j++ {
			if leaves[j].entryStart >= leaves[j].entryEnd {
				continue
			}
			pScore := pairProximityScore(v, leaves[i], leaves[j], w)
			if pScore > 0 {
				proxSum += pScore
				pairs++
			}
		}
	}
	if pairs == 0 {
		return calcRankOr(v, leaves, w)
	}
	return (proxSum / float64(pairs)) / invPosNorm
}

// pairProximityScore computes the distance-decayed proximity sum between two
// matched query leaves in O(|P_a| + |P_b|) time with 0 allocations.
func pairProximityScore(v *TSVector, a, b rankLeaf, w [4]float32) float64 {
	// Fast path for exact non-prefix lexemes (single TSVector entry each).
	if a.entryEnd-a.entryStart == 1 && b.entryEnd-b.entryStart == 1 {
		return slicePairProximity(
			v.LexemePositions(int(a.entryStart)), a.weightMask,
			v.LexemePositions(int(b.entryStart)), b.weightMask,
			w,
		)
	}
	// General prefix path: accumulate across matched entry ranges.
	var best float64
	for ea := a.entryStart; ea < a.entryEnd; ea++ {
		pa := v.LexemePositions(int(ea))
		for eb := b.entryStart; eb < b.entryEnd; eb++ {
			pb := v.LexemePositions(int(eb))
			best += slicePairProximity(pa, a.weightMask, pb, b.weightMask, w)
		}
	}
	return best
}

func slicePairProximity(pa []PosEntry, maskA uint8, pb []PosEntry, maskB uint8, w [4]float32) float64 {
	if len(pa) == 0 || len(pb) == 0 {
		return 0
	}
	ia, ib := 0, 0
	var sum float64
	occ := 0
	for ia < len(pa) && ib < len(pb) {
		pA := pa[ia]
		if maskA != 0 && (uint8(1)<<pA.Weight())&maskA == 0 {
			ia++
			continue
		}
		pB := pb[ib]
		if maskB != 0 && (uint8(1)<<pB.Weight())&maskB == 0 {
			ib++
			continue
		}
		dist := int32(pA.Pos()) - int32(pB.Pos())
		if dist < 0 {
			dist = -dist
		}
		occ++
		avgW := 0.5 * (float64(w[pA.Weight()]) + float64(w[pB.Weight()]))
		sum += avgW * wordDistance(dist) / float64(occ)
		if pA.Pos() < pB.Pos() {
			ia++
		} else {
			ib++
		}
	}
	return sum
}

// --- RankCD (PostgreSQL ts_rank_cd Cover Density Ranking) --------------------

// cdOcc is a compact 4-byte matching occurrence for Cover Density ranking.
type cdOcc struct {
	pos    uint16
	weight uint8
	leaf   uint8
}

// RankCD computes PostgreSQL's ts_rank_cd Cover Density relevance score over
// minimal matching spans (covers) in v for query q. Uses weight vector weights
// ({D, C, B, A}; zero value uses DefaultWeights {0.1, 0.2, 0.4, 1.0}) and
// normalization bitmask norm (0, 1, 2, 4, 8, 16, 32 — including flag 4 for
// mean harmonic distance between covers). Stripped tsvectors return 0.
//
// RankCD is read-only on both v and q (goroutine-safe) and executes with
// 0 B/op, 0 allocs/op for documents with up to 1024 query-term occurrences and
// queries with up to 64 positive lexemes.
func RankCD(v *TSVector, q *TSQuery, weights [4]float32, norm uint32) float32 {
	if v == nil || q == nil || q.Empty() || len(v.Positions) == 0 {
		return 0
	}
	w := resolveWeights(weights)

	var leafStack [64]rankLeaf
	var hasAnd, hasPhrase, hasNot bool
	leaves := collectPositiveLeaves(v, q, q.Root, leafStack[:0], &hasAnd, &hasPhrase, &hasNot)
	if len(leaves) == 0 || len(leaves) > 64 {
		// Fallback for empty positive set or pathological >64-leaf query.
		if len(leaves) == 0 {
			return 0
		}
		if !Match(v, q) {
			return 0
		}
		return rankCDFallback(v, q, w, norm)
	}

	var nodeToLeafStack [128]int8
	var nodeToLeaf []int8
	if len(q.Nodes) <= len(nodeToLeafStack) {
		nodeToLeaf = nodeToLeafStack[:len(q.Nodes)]
	} else {
		nodeToLeaf = make([]int8, len(q.Nodes))
	}
	for i := range nodeToLeaf {
		nodeToLeaf[i] = -1
	}
	for i, lf := range leaves {
		nodeToLeaf[lf.nodeIdx] = int8(i)
	}

	var occStack [1024]cdOcc
	occ := occStack[:0]
	var anyLeafMask uint64
	for li, lf := range leaves {
		leafHasOcc := false
		for ei := lf.entryStart; ei < lf.entryEnd; ei++ {
			for _, p := range v.LexemePositions(int(ei)) {
				wt := p.Weight()
				if lf.weightMask != 0 && (uint8(1)<<wt)&lf.weightMask == 0 {
					continue
				}
				leafHasOcc = true
				occ = append(occ, cdOcc{
					pos:    p.Pos(),
					weight: uint8(wt),
					leaf:   uint8(li),
				})
			}
		}
		if leafHasOcc {
			anyLeafMask |= uint64(1) << uint(li)
		}
	}
	if len(occ) == 0 {
		return 0
	}
	if !hasNot && !hasPhrase {
		if !evalCoverBool(q, q.Root, anyLeafMask, nodeToLeaf) {
			return 0
		}
	} else if !Match(v, q) {
		return 0
	}
	sortCDOcc(occ)

	// Clarke-Cormack-Tudhope / PostgreSQL Cover() minimal cover scan.
	var leafCounts [64]uint32
	var presentMask uint64

	addOcc := func(o cdOcc) {
		if leafCounts[o.leaf] == 0 {
			presentMask |= uint64(1) << o.leaf
		}
		leafCounts[o.leaf]++
	}
	delOcc := func(o cdOcc) {
		leafCounts[o.leaf]--
		if leafCounts[o.leaf] == 0 {
			presentMask &^= uint64(1) << o.leaf
		}
	}
	satisfies := func(loIdx, hiIdx int) bool {
		if !evalCoverBool(q, q.Root, presentMask, nodeToLeaf) {
			return false
		}
		if hasPhrase {
			return evalCoverWithPhrases(v, q, q.Root, presentMask, nodeToLeaf, int32(occ[loIdx].pos), int32(occ[hiIdx].pos))
		}
		return true
	}

	var totalScore float64
	var sumInvGap float64
	var prevEndPos uint16
	nCovers := 0

	lo := 0
	hi := -1
	nOcc := len(occ)

	for {
		// Step 1: Expand right endpoint until [lo..hi] satisfies q.
		satisfied := false
		for hi+1 < nOcc {
			hi++
			addOcc(occ[hi])
			// Include all co-located occurrences at occ[hi].pos before testing.
			for hi+1 < nOcc && occ[hi+1].pos == occ[hi].pos {
				hi++
				addOcc(occ[hi])
			}
			if satisfies(lo, hi) {
				satisfied = true
				break
			}
		}
		if !satisfied {
			break
		}

		// Step 2: Shrink left endpoint as far right as possible while [lo..hi]
		// remains a valid cover.
		for lo < hi {
			// Group all occurrences at occ[lo].pos so we remove an entire position atomically.
			posLo := occ[lo].pos
			nextLo := lo
			for nextLo <= hi && occ[nextLo].pos == posLo {
				delOcc(occ[nextLo])
				nextLo++
			}
			if nextLo <= hi && satisfies(nextLo, hi) {
				lo = nextLo
				continue
			}
			// Restore occ[lo..nextLo-1]; lo is now minimal.
			for k := lo; k < nextLo; k++ {
				addOcc(occ[k])
			}
			break
		}

		// Step 3: Score minimal cover [occ[lo].pos .. occ[hi].pos].
		startPos := occ[lo].pos
		endPos := occ[hi].pos
		coverLen := float64(int32(endPos) - int32(startPos) + 1)

		// Sum weights across unique matched positions inside this cover.
		var wSum float64
		var lastPos uint16
		var maxWt uint8
		for k := lo; k <= hi; k++ {
			o := occ[k]
			if k == lo || o.pos != lastPos {
				if k > lo {
					wSum += float64(w[maxWt])
				}
				lastPos = o.pos
				maxWt = o.weight
			} else if o.weight > maxWt {
				maxWt = o.weight
			}
		}
		wSum += float64(w[maxWt])
		totalScore += wSum / coverLen

		if nCovers > 0 {
			gap := int32(startPos) - int32(prevEndPos)
			if gap < 1 {
				gap = 1
			}
			sumInvGap += 1.0 / float64(gap)
		}
		prevEndPos = endPos
		nCovers++

		// Step 4: Advance lo past startPos to search for the next minimal cover.
		for lo <= hi && occ[lo].pos == startPos {
			delOcc(occ[lo])
			lo++
		}
		// If [lo..hi] STILL satisfies q (possible when multiple terms occurred),
		// loop will immediately shrink/expand on next iteration? Wait: if lo <= hi
		// and satisfies(lo, hi), handle it without skipping by decrementing hi
		// only when needed. Actually since [startPos..endPos] was MINIMAL,
		// removing startPos guarantees [lo..hi] does NOT satisfy q!
	}

	meanHarmonic := 1.0
	if nCovers > 1 && sumInvGap > 0 {
		meanHarmonic = float64(nCovers-1) / sumInvGap
	}
	return applyRankNorm(totalScore, v, norm, meanHarmonic, false)
}

func evalCoverBool(q *TSQuery, idx int32, presentMask uint64, nodeToLeaf []int8) bool {
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		li := nodeToLeaf[idx]
		if li < 0 {
			return false
		}
		return (presentMask & (uint64(1) << uint(li))) != 0
	case OpNot:
		// Whole document already passed Match(v, q); negated subtrees are
		// satisfied by absence within any sub-cover.
		return true
	case OpAnd, OpPhrase:
		return evalCoverBool(q, n.Left, presentMask, nodeToLeaf) &&
			evalCoverBool(q, n.Right, presentMask, nodeToLeaf)
	case OpOr:
		return evalCoverBool(q, n.Left, presentMask, nodeToLeaf) ||
			evalCoverBool(q, n.Right, presentMask, nodeToLeaf)
	default:
		return false
	}
}

func evalCoverWithPhrases(v *TSVector, q *TSQuery, idx int32, presentMask uint64, nodeToLeaf []int8, minPos, maxPos int32) bool {
	n := q.Nodes[idx]
	switch n.Op {
	case OpLexeme:
		li := nodeToLeaf[idx]
		if li < 0 {
			return false
		}
		return (presentMask & (uint64(1) << uint(li))) != 0
	case OpNot:
		return true
	case OpAnd:
		return evalCoverWithPhrases(v, q, n.Left, presentMask, nodeToLeaf, minPos, maxPos) &&
			evalCoverWithPhrases(v, q, n.Right, presentMask, nodeToLeaf, minPos, maxPos)
	case OpOr:
		return evalCoverWithPhrases(v, q, n.Left, presentMask, nodeToLeaf, minPos, maxPos) ||
			evalCoverWithPhrases(v, q, n.Right, presentMask, nodeToLeaf, minPos, maxPos)
	case OpPhrase:
		return evalPhraseInRange(v, q, idx, minPos, maxPos)
	default:
		return false
	}
}

// rankCDFallback handles pathological queries with > 64 positive lexemes.
func rankCDFallback(v *TSVector, q *TSQuery, w [4]float32, norm uint32) float32 {
	var hasAnd, hasPhrase, hasNot bool
	leaves := collectPositiveLeaves(v, q, q.Root, nil, &hasAnd, &hasPhrase, &hasNot)
	var sum float64
	for _, lf := range leaves {
		for ei := lf.entryStart; ei < lf.entryEnd; ei++ {
			for _, p := range v.LexemePositions(int(ei)) {
				wt := p.Weight()
				if lf.weightMask != 0 && (uint8(1)<<wt)&lf.weightMask == 0 {
					continue
				}
				sum += float64(w[wt])
			}
		}
	}
	return applyRankNorm(sum/float64(len(leaves)), v, norm, 1.0, false)
}

// --- Zero-Alloc Introsort for cdOcc ------------------------------------------

func lessCDOcc(a, b cdOcc) bool {
	if a.pos != b.pos {
		return a.pos < b.pos
	}
	return a.leaf < b.leaf
}

func sortCDOcc(s []cdOcc) {
	n := len(s)
	if n < 2 {
		return
	}
	maxDepth := 0
	for m := n; m > 0; m >>= 1 {
		maxDepth++
	}
	introSortCDOcc(s, 0, n, maxDepth*2)
}

func introSortCDOcc(s []cdOcc, lo, hi, depth int) {
	for hi-lo > 16 {
		if depth == 0 {
			heapSortCDOcc(s[lo:hi])
			return
		}
		depth--
		mid := lo + (hi-lo)/2
		if lessCDOcc(s[mid], s[lo]) {
			s[lo], s[mid] = s[mid], s[lo]
		}
		if lessCDOcc(s[hi-1], s[lo]) {
			s[lo], s[hi-1] = s[hi-1], s[lo]
		}
		if lessCDOcc(s[mid], s[hi-1]) {
			s[mid], s[hi-1] = s[hi-1], s[mid]
		}
		pivot := s[hi-1]
		i := lo
		for j := lo; j < hi-1; j++ {
			if lessCDOcc(s[j], pivot) {
				s[i], s[j] = s[j], s[i]
				i++
			}
		}
		s[i], s[hi-1] = s[hi-1], s[i]
		if i-lo < hi-(i+1) {
			introSortCDOcc(s, lo, i, depth)
			lo = i + 1
		} else {
			introSortCDOcc(s, i+1, hi, depth)
			hi = i
		}
	}
	for i := lo + 1; i < hi; i++ {
		key := s[i]
		j := i - 1
		for j >= lo && lessCDOcc(key, s[j]) {
			s[j+1] = s[j]
			j--
		}
		s[j+1] = key
	}
}

func heapSortCDOcc(s []cdOcc) {
	n := len(s)
	for i := n/2 - 1; i >= 0; i-- {
		siftDownCDOcc(s, i, n)
	}
	for i := n - 1; i > 0; i-- {
		s[0], s[i] = s[i], s[0]
		siftDownCDOcc(s, 0, i)
	}
}

func siftDownCDOcc(s []cdOcc, root, end int) {
	for {
		child := 2*root + 1
		if child >= end {
			return
		}
		if child+1 < end && lessCDOcc(s[child], s[child+1]) {
			child++
		}
		if !lessCDOcc(s[root], s[child]) {
			return
		}
		s[root], s[child] = s[child], s[root]
		root = child
	}
}
