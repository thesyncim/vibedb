package query

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"slices"
)

const (
	// SafeBoundMagic identifies serialized SafeBound column stats frames.
	SafeBoundMagic   = "SBF1"
	safeBoundVersion = 1

	// SafeBoundMaxTopK caps exact top heavy-hitter degrees per column.
	SafeBoundMaxTopK = 4
	// SafeBoundMaxBuckets caps piecewise-constant degree-envelope buckets.
	SafeBoundMaxBuckets = 8
	// SafeBoundMaxRels caps relations in a single zero-alloc SafeBoundQuery.
	SafeBoundMaxRels = 6
	// SafeBoundMaxColsPerRel caps join columns tracked per relation.
	SafeBoundMaxColsPerRel = 6
	// SafeBoundMaxAttrs caps join equivalence-class attributes per query.
	SafeBoundMaxAttrs = 12

	safeBoundHeaderBytes  = 8
	safeBoundTrailerBytes = 4
	safeBoundMinFrame     = safeBoundHeaderBytes + 3 + 8 + safeBoundTrailerBytes
)

var (
	safeBoundCRC32Table = crc32c.Table

	// ErrSafeBoundCorrupt is returned when a serialized SafeBound frame fails
	// magic, version, CRC32C, bounds, or monotonicity validation.
	ErrSafeBoundCorrupt = errors.New("safebound: corrupt or invalid stats frame")
)

// SafeBoundBucket upper-bounds all true sorted degrees d_r for ranks r in
// (prevEndRank, EndRank] by UpperDeg.
type SafeBoundBucket struct {
	EndRank  uint64
	UpperDeg uint64
}

// SafeBoundColStats stores a compact, provably conservative degree-sequence
// summary for a single join-key column (zero pointers, zero unsafe).
type SafeBoundColStats struct {
	L1        uint64  // Total non-NULL rows (sum of degrees).
	NDV       uint64  // Distinct non-NULL keys.
	MaxDeg    uint64  // L_inf norm (maximum degree).
	L2Sq      float64 // Upper bound on sum(d_i^2); L2 = sqrt(L2Sq).
	TopKCount uint8
	BucketCnt uint8
	TopK      [SafeBoundMaxTopK]uint64
	Buckets   [SafeBoundMaxBuckets]SafeBoundBucket
}

// L2 returns a conservative upper bound on the L2 norm sqrt(sum(d_i^2)).
func (s SafeBoundColStats) L2() float64 {
	if s.L1 == 0 || s.L2Sq <= 0 {
		return 0
	}
	return safeBoundCeilFloat(math.Sqrt(s.L2Sq))
}

// safeBoundCeilFloat bumps a positive finite float64 up by 4 ULPs (and a tiny
// relative guard against multi-step rounding) so floating-point arithmetic can
// never dip below the true mathematical bound.
func safeBoundCeilFloat(v float64) float64 {
	if v <= 0 {
		return 0
	}
	if math.IsNaN(v) || math.IsInf(v, 1) {
		return math.Inf(1)
	}
	return v * (1.0 + 1e-12)
}

func safeBoundToUint64Ceil(v float64) uint64 {
	if v <= 0 {
		return 0
	}
	if math.IsNaN(v) || math.IsInf(v, 1) || v >= float64(^uint64(0)) {
		return ^uint64(0)
	}
	c := math.Ceil(v)
	if c >= float64(^uint64(0)) {
		return ^uint64(0)
	}
	return uint64(c)
}

func safeBoundMulUint64Sat(a, b uint64) uint64 {
	if a == 0 || b == 0 {
		return 0
	}
	if a > ^uint64(0)/b {
		return ^uint64(0)
	}
	return a * b
}

func safeBoundAddUint64Sat(a, b uint64) uint64 {
	if a > ^uint64(0)-b {
		return ^uint64(0)
	}
	return a + b
}

// BuildSafeBoundFromDegrees builds a conservative SafeBoundColStats from raw
// per-key multiplicities (unsorted; the input slice is copied only if sorting
// is needed). Zero entries are ignored.
func BuildSafeBoundFromDegrees(degrees []uint64) SafeBoundColStats {
	if len(degrees) == 0 {
		return SafeBoundColStats{}
	}
	sorted := make([]uint64, 0, len(degrees))
	for _, d := range degrees {
		if d > 0 {
			sorted = append(sorted, d)
		}
	}
	if len(sorted) == 0 {
		return SafeBoundColStats{}
	}
	slices.SortFunc(sorted, func(a, b uint64) int {
		if a > b {
			return -1
		}
		if a < b {
			return 1
		}
		return 0
	})
	return BuildSafeBoundFromSortedDesc(sorted)
}

// BuildSafeBoundFromSortedDesc builds a conservative SafeBoundColStats from
// strictly positive multiplicities already sorted in descending order.
func BuildSafeBoundFromSortedDesc(sorted []uint64) SafeBoundColStats {
	var st SafeBoundColStats
	if len(sorted) == 0 {
		return st
	}
	var l1 uint64
	var l2sq float64
	for _, d := range sorted {
		if d == 0 {
			break
		}
		st.NDV++
		l1 = safeBoundAddUint64Sat(l1, d)
		fd := float64(d)
		l2sq += fd * fd
	}
	if st.NDV == 0 {
		return SafeBoundColStats{}
	}
	st.L1 = l1
	st.MaxDeg = sorted[0]
	st.L2Sq = safeBoundCeilFloat(l2sq)

	n := int(st.NDV)
	topK := min(SafeBoundMaxTopK, n)
	st.TopKCount = uint8(topK)
	for i := range topK {
		st.TopK[i] = sorted[i]
	}

	// Build piecewise-constant upper-bounding cumulative buckets covering
	// ranks (topK, NDV] in descending order. Exponential bucket widths capture
	// Zipfian/power-law tails tightly while keeping serialized size ~32-64 B.
	remStart := topK
	if remStart < n {
		rem := n - remStart
		var bCount int
		if rem <= SafeBoundMaxBuckets {
			for i := remStart; i < n; i++ {
				st.Buckets[bCount] = SafeBoundBucket{
					EndRank:  uint64(i + 1),
					UpperDeg: sorted[i],
				}
				bCount++
			}
		} else {
			// Partition remaining ranks with geometric widths (1, 2, 4, ...).
			pos := remStart
			width := 1
			for pos < n && bCount < SafeBoundMaxBuckets {
				end := pos + width
				if bCount == SafeBoundMaxBuckets-1 || end > n {
					end = n
				}
				// sorted is descending, so sorted[pos] upper-bounds [pos, end).
				st.Buckets[bCount] = SafeBoundBucket{
					EndRank:  uint64(end),
					UpperDeg: sorted[pos],
				}
				bCount++
				pos = end
				width <<= 1
			}
		}
		st.BucketCnt = uint8(bCount)
	}
	return st
}

// BuildSafeBoundFromInt64Keys builds stats directly from a slice of int64 join keys.
func BuildSafeBoundFromInt64Keys(keys []int64) SafeBoundColStats {
	if len(keys) == 0 {
		return SafeBoundColStats{}
	}
	counts := make(map[int64]uint64, min(len(keys), 64))
	for _, k := range keys {
		counts[k]++
	}
	degrees := make([]uint64, 0, len(counts))
	for _, c := range counts {
		degrees = append(degrees, c)
	}
	return BuildSafeBoundFromDegrees(degrees)
}

// Validate checks every structural and mathematical invariant of s.
func (s SafeBoundColStats) Validate() error {
	if s.L1 == 0 {
		if s.NDV != 0 || s.MaxDeg != 0 || s.L2Sq != 0 || s.TopKCount != 0 || s.BucketCnt != 0 {
			return ErrSafeBoundCorrupt
		}
		return nil
	}
	if s.NDV == 0 || s.MaxDeg == 0 || s.NDV > s.L1 || s.MaxDeg > s.L1 {
		return ErrSafeBoundCorrupt
	}
	if math.IsNaN(s.L2Sq) || math.IsInf(s.L2Sq, 0) || s.L2Sq <= 0 {
		return ErrSafeBoundCorrupt
	}
	// Since every d_i >= 1, sum(d_i^2) >= sum(d_i) = L1 and >= MaxDeg^2.
	minL2 := float64(s.MaxDeg) * float64(s.MaxDeg)
	if s.L2Sq < float64(s.L1) || s.L2Sq < minL2 {
		return ErrSafeBoundCorrupt
	}
	if int(s.TopKCount) > SafeBoundMaxTopK || int(s.BucketCnt) > SafeBoundMaxBuckets {
		return ErrSafeBoundCorrupt
	}
	if uint64(s.TopKCount) > s.NDV {
		return ErrSafeBoundCorrupt
	}
	prevDeg := s.MaxDeg
	var envSum uint64
	for i := range int(s.TopKCount) {
		d := s.TopK[i]
		if d == 0 || d > prevDeg {
			return ErrSafeBoundCorrupt
		}
		if i == 0 && d != s.MaxDeg {
			return ErrSafeBoundCorrupt
		}
		prevDeg = d
		envSum = safeBoundAddUint64Sat(envSum, d)
	}
	prevRank := uint64(s.TopKCount)
	for i := range int(s.BucketCnt) {
		b := s.Buckets[i]
		if b.EndRank <= prevRank || b.EndRank > s.NDV {
			return ErrSafeBoundCorrupt
		}
		if b.UpperDeg == 0 || b.UpperDeg > prevDeg {
			return ErrSafeBoundCorrupt
		}
		width := b.EndRank - prevRank
		envSum = safeBoundAddUint64Sat(envSum, safeBoundMulUint64Sat(width, b.UpperDeg))
		prevRank = b.EndRank
		prevDeg = b.UpperDeg
	}
	if s.TopKCount > 0 || s.BucketCnt > 0 {
		if prevRank != s.NDV || envSum < s.L1 {
			return ErrSafeBoundCorrupt
		}
	}
	return nil
}

// WithFilter returns a provably sound upper-bound summary after an arbitrary
// (possibly key-correlated) predicate retains at most filteredRows rows.
// By majorization, removing rows can only decrease the sorted degree at every
// rank while lowering total row mass to filteredRows.
func (s SafeBoundColStats) WithFilter(filteredRows uint64) SafeBoundColStats {
	if s.L1 == 0 || filteredRows == 0 {
		return SafeBoundColStats{}
	}
	if filteredRows >= s.L1 {
		return s
	}
	out := s
	out.L1 = filteredRows
	if out.NDV > filteredRows {
		out.NDV = filteredRows
	}
	if out.MaxDeg > filteredRows {
		out.MaxDeg = filteredRows
	}
	capL2 := safeBoundCeilFloat(float64(out.L1) * float64(out.MaxDeg))
	if capL2 < out.L2Sq {
		out.L2Sq = capL2
	}
	newTop := 0
	for i := range int(out.TopKCount) {
		if uint64(i) >= out.NDV {
			break
		}
		d := out.TopK[i]
		if d > out.MaxDeg {
			d = out.MaxDeg
		}
		out.TopK[newTop] = d
		newTop++
	}
	out.TopKCount = uint8(newTop)
	newBuckets := 0
	for i := range int(out.BucketCnt) {
		b := out.Buckets[i]
		end := b.EndRank
		if end > out.NDV {
			end = out.NDV
		}
		if end <= uint64(newTop) || (newBuckets > 0 && end <= out.Buckets[newBuckets-1].EndRank) {
			break
		}
		d := b.UpperDeg
		if d > out.MaxDeg {
			d = out.MaxDeg
		}
		out.Buckets[newBuckets] = SafeBoundBucket{EndRank: end, UpperDeg: d}
		newBuckets++
		if end == out.NDV {
			break
		}
	}
	out.BucketCnt = uint8(newBuckets)
	return out
}

// AppendMarshal encodes s into a compact SBF1 binary frame protected by a
// trailing Castagnoli CRC32C checksum. Zero heap allocations when cap(dst) fits.
func (s SafeBoundColStats) AppendMarshal(dst []byte) ([]byte, error) {
	if err := s.Validate(); err != nil {
		return dst, err
	}
	start := len(dst)
	dst = append(dst, SafeBoundMagic[0], SafeBoundMagic[1], SafeBoundMagic[2], SafeBoundMagic[3])
	dst = append(dst, safeBoundVersion, (s.TopKCount<<4)|s.BucketCnt, 0, 0)
	dst = binary.AppendUvarint(dst, s.L1)
	dst = binary.AppendUvarint(dst, s.NDV)
	dst = binary.AppendUvarint(dst, s.MaxDeg)
	dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(s.L2Sq))
	for i := range int(s.TopKCount) {
		dst = binary.AppendUvarint(dst, s.TopK[i])
	}
	prevRank := uint64(s.TopKCount)
	for i := range int(s.BucketCnt) {
		b := s.Buckets[i]
		dst = binary.AppendUvarint(dst, b.EndRank-prevRank)
		dst = binary.AppendUvarint(dst, b.UpperDeg)
		prevRank = b.EndRank
	}
	crc := crc32.Checksum(dst[start:], safeBoundCRC32Table)
	dst = binary.LittleEndian.AppendUint32(dst, crc)
	return dst, nil
}

// UnmarshalSafeBoundColStats decodes and strictly validates an SBF1 frame.
func UnmarshalSafeBoundColStats(src []byte) (SafeBoundColStats, error) {
	var st SafeBoundColStats
	if len(src) < safeBoundMinFrame {
		return st, ErrSafeBoundCorrupt
	}
	if string(src[:4]) != SafeBoundMagic || src[4] != safeBoundVersion {
		return st, ErrSafeBoundCorrupt
	}
	if src[6] != 0 || src[7] != 0 {
		return st, ErrSafeBoundCorrupt
	}
	payloadEnd := len(src) - safeBoundTrailerBytes
	wantCRC := binary.LittleEndian.Uint32(src[payloadEnd:])
	gotCRC := crc32.Checksum(src[:payloadEnd], safeBoundCRC32Table)
	if gotCRC != wantCRC {
		return st, ErrSafeBoundCorrupt
	}
	counts := src[5]
	topK := counts >> 4
	buck := counts & 0x0f
	if int(topK) > SafeBoundMaxTopK || int(buck) > SafeBoundMaxBuckets {
		return st, ErrSafeBoundCorrupt
	}
	st.TopKCount = topK
	st.BucketCnt = buck

	p := src[safeBoundHeaderBytes:payloadEnd]
	readUV := func() (uint64, bool) {
		v, n := binary.Uvarint(p)
		if n <= 0 {
			return 0, false
		}
		p = p[n:]
		return v, true
	}
	var ok bool
	if st.L1, ok = readUV(); !ok {
		return SafeBoundColStats{}, ErrSafeBoundCorrupt
	}
	if st.NDV, ok = readUV(); !ok {
		return SafeBoundColStats{}, ErrSafeBoundCorrupt
	}
	if st.MaxDeg, ok = readUV(); !ok {
		return SafeBoundColStats{}, ErrSafeBoundCorrupt
	}
	if len(p) < 8 {
		return SafeBoundColStats{}, ErrSafeBoundCorrupt
	}
	st.L2Sq = math.Float64frombits(binary.LittleEndian.Uint64(p[:8]))
	p = p[8:]
	for i := range int(topK) {
		if st.TopK[i], ok = readUV(); !ok {
			return SafeBoundColStats{}, ErrSafeBoundCorrupt
		}
	}
	prevRank := uint64(topK)
	for i := range int(buck) {
		delta, okD := readUV()
		deg, okG := readUV()
		if !okD || !okG || delta == 0 || delta > ^uint64(0)-prevRank {
			return SafeBoundColStats{}, ErrSafeBoundCorrupt
		}
		prevRank += delta
		st.Buckets[i] = SafeBoundBucket{EndRank: prevRank, UpperDeg: deg}
	}
	if len(p) != 0 {
		return SafeBoundColStats{}, ErrSafeBoundCorrupt
	}
	if err := st.Validate(); err != nil {
		return SafeBoundColStats{}, err
	}
	return st, nil
}

// segCursor walks a SafeBoundColStats descending upper-bound envelope in
// piecewise-constant segments without allocating.
type segCursor struct {
	s       *SafeBoundColStats
	pos     uint64 // current 0-based rank
	topDone int
	bIdx    int
	remL1   uint64
}

func newSegCursor(s *SafeBoundColStats) segCursor {
	return segCursor{s: s, remL1: s.L1}
}

// next returns the next segment (width > 0, upperDeg > 0) or (0, 0) at end.
func (c *segCursor) next() (width uint64, deg uint64) {
	if c.pos >= c.s.NDV {
		return 0, 0
	}
	if c.s.TopKCount == 0 && c.s.BucketCnt == 0 {
		w := c.s.NDV - c.pos
		c.pos = c.s.NDV
		return w, c.s.MaxDeg
	}
	if c.topDone < int(c.s.TopKCount) {
		d := c.s.TopK[c.topDone]
		c.topDone++
		c.pos++
		return 1, d
	}
	if c.bIdx < int(c.s.BucketCnt) {
		b := c.s.Buckets[c.bIdx]
		c.bIdx++
		w := b.EndRank - c.pos
		c.pos = b.EndRank
		return w, b.UpperDeg
	}
	w := c.s.NDV - c.pos
	c.pos = c.s.NDV
	return w, c.s.MaxDeg
}

type segSlice struct {
	start uint64
	end   uint64
	deg   uint64
}

// flattenSegments materializes s's descending upper-bound envelope into dst.
func flattenSegments(s *SafeBoundColStats, dst []segSlice) []segSlice {
	dst = dst[:0]
	c := newSegCursor(s)
	var rank uint64
	for {
		w, d := c.next()
		if w == 0 {
			break
		}
		dst = append(dst, segSlice{start: rank, end: rank + w, deg: d})
		rank += w
	}
	return dst
}

// starDriverBound computes sum_r min(dHat_driver(r), remDriver) * prod_{i!=driver} dHat_i(r).
// Because every dHat_i is non-increasing, front-loading driver's row mass strictly
// upper-bounds sum_k prod_i d_i(k) for any true degree sequences bounded by dHat_i.
func starDriverBound(cols []SafeBoundColStats, driver int) uint64 {
	n := len(cols)
	if n == 0 {
		return 0
	}
	if n > SafeBoundMaxRels {
		return ^uint64(0)
	}
	var segs [SafeBoundMaxRels][SafeBoundMaxTopK + SafeBoundMaxBuckets + 1]segSlice
	var segLen [SafeBoundMaxRels]int
	var segIdx [SafeBoundMaxRels]int
	minNDV := cols[0].NDV
	for i := range n {
		if cols[i].L1 == 0 || cols[i].NDV == 0 {
			return 0
		}
		if cols[i].NDV < minNDV {
			minNDV = cols[i].NDV
		}
		sl := flattenSegments(&cols[i], segs[i][:0])
		segLen[i] = len(sl)
	}
	var rank uint64
	rem := cols[driver].L1
	var total float64
	for rank < minNDV && rem > 0 {
		nextEnd := minNDV
		for i := range n {
			for segIdx[i] < segLen[i] && segs[i][segIdx[i]].end <= rank {
				segIdx[i]++
			}
			if segIdx[i] >= segLen[i] {
				return safeBoundToUint64Ceil(safeBoundCeilFloat(total))
			}
			if segs[i][segIdx[i]].end < nextEnd {
				nextEnd = segs[i][segIdx[i]].end
			}
		}
		width := nextEnd - rank
		dDriver := segs[driver][segIdx[driver]].deg
		prodOther := 1.0
		for i := range n {
			if i == driver {
				continue
			}
			prodOther *= float64(segs[i][segIdx[i]].deg)
		}
		// Front-load driver mass: at most width*dDriver rows fit in this slice.
		maxMass := float64(width) * float64(dDriver)
		var contrib float64
		if float64(rem) >= maxMass {
			contrib = maxMass * prodOther
			// Exact integer subtraction when no overflow occurred.
			sub := safeBoundMulUint64Sat(width, dDriver)
			if sub >= rem {
				rem = 0
			} else {
				rem -= sub
			}
		} else {
			contrib = float64(rem) * prodOther
			rem = 0
		}
		total += contrib
		if math.IsInf(total, 1) {
			return ^uint64(0)
		}
		rank = nextEnd
	}
	return safeBoundToUint64Ceil(safeBoundCeilFloat(total))
}

// EstimateStarJoinBound returns a provably guaranteed upper bound on an
// n-way equi-join (2..6 relations) all sharing a single join attribute.
// Always satisfies est >= actual for any data distribution and correlation.
func EstimateStarJoinBound(cols []SafeBoundColStats) uint64 {
	n := len(cols)
	if n == 0 {
		return 0
	}
	if n == 1 {
		return cols[0].L1
	}
	for i := range n {
		if cols[i].L1 == 0 || cols[i].NDV == 0 {
			return 0
		}
	}
	best := ^uint64(0)
	// 1. Generalized degree-sequence majorization bound across every driver.
	for d := range n {
		b := starDriverBound(cols, d)
		if b < best {
			best = b
		}
	}
	// 2. L1 * prod(L_inf) across every driver.
	for d := range n {
		b := cols[d].L1
		for i := range n {
			if i == d {
				continue
			}
			b = safeBoundMulUint64Sat(b, cols[i].MaxDeg)
		}
		if b < best {
			best = b
		}
	}
	// 3. Pairwise Cauchy-Schwarz (L2 * L2 * prod_{other} L_inf) for n >= 2.
	for i := range n {
		for j := i + 1; j < n; j++ {
			b := safeBoundCeilFloat(cols[i].L2() * cols[j].L2())
			for k := range n {
				if k != i && k != j {
					b = safeBoundCeilFloat(b * float64(cols[k].MaxDeg))
				}
			}
			if u := safeBoundToUint64Ceil(b); u < best {
				best = u
			}
		}
	}
	// 4. Cartesian product cap.
	cart := cols[0].L1
	for i := 1; i < n; i++ {
		cart = safeBoundMulUint64Sat(cart, cols[i].L1)
	}
	if cart < best {
		best = cart
	}
	return best
}

// EstimateBinaryJoinBound returns a provably guaranteed upper bound on R |><| S
// over the given column statistics. Always executes with 0 B/op, 0 allocs/op.
func EstimateBinaryJoinBound(a, b SafeBoundColStats) uint64 {
	var pair [2]SafeBoundColStats
	pair[0] = a
	pair[1] = b
	return EstimateStarJoinBound(pair[:])
}

// EstimateNaiveIndependence is included solely for test/benchmark comparison
// against traditional independence assumptions (|A|*|B|/max(NDV_A, NDV_B)).
func EstimateNaiveIndependence(a, b SafeBoundColStats) uint64 {
	if a.L1 == 0 || b.L1 == 0 {
		return 0
	}
	ndv := max(a.NDV, b.NDV)
	if ndv == 0 {
		return 0
	}
	return safeBoundToUint64Ceil((float64(a.L1) * float64(b.L1)) / float64(ndv))
}

// SafeBoundRelation describes one relation participating in a multi-way join.
type SafeBoundRelation struct {
	ID   uint8
	Rows uint64
	// SetSemantics indicates unique tuples (set, not duplicate bags), enabling
	// exact AGM fractional edge-cover bounds on cyclic joins such as triangles.
	SetSemantics bool
	ColCount     uint8
	Cols         [SafeBoundMaxColsPerRel]SafeBoundColStats
}

// SafeBoundEdge represents one binary equi-join predicate
// R[LeftRel].Cols[LeftCol] = R[RightRel].Cols[RightCol] on Attr.
type SafeBoundEdge struct {
	Attr     uint8
	LeftRel  uint8
	LeftCol  uint8
	RightRel uint8
	RightCol uint8
}

// SafeBoundQuery describes a 1..6-relation equi-join hypergraph with zero heap
// allocations.
type SafeBoundQuery struct {
	RelCount  uint8
	EdgeCount uint8
	Rels      [SafeBoundMaxRels]SafeBoundRelation
	Edges     [SafeBoundMaxAttrs * 2]SafeBoundEdge
}

// EstimateMultiWayJoinBound computes a provably sound upper bound on any
// 1..6-way star, chain, tree, or cyclic equi-join query (0 B/op, 0 allocs/op).
// For cyclic triangles whose relations all carry SetSemantics=true, the exact
// AGM bound sqrt(|R|*|S|*|T|) is also considered alongside bag-sound degree
// sequence bounds.
func EstimateMultiWayJoinBound(q *SafeBoundQuery) uint64 {
	if q == nil || q.RelCount == 0 {
		return 0
	}
	n := int(q.RelCount)
	if n > SafeBoundMaxRels {
		n = SafeBoundMaxRels
	}
	for i := range n {
		if q.Rels[i].Rows == 0 {
			return 0
		}
	}
	if n == 1 {
		return q.Rels[0].Rows
	}
	eCnt := int(q.EdgeCount)
	if eCnt > len(q.Edges) {
		eCnt = len(q.Edges)
	}
	// Check zero-row columns referenced by any edge.
	for i := range eCnt {
		e := q.Edges[i]
		if int(e.LeftRel) >= n || int(e.RightRel) >= n {
			return 0
		}
		lc := q.Rels[e.LeftRel].Cols[e.LeftCol]
		rc := q.Rels[e.RightRel].Cols[e.RightCol]
		if lc.L1 == 0 || rc.L1 == 0 || lc.NDV == 0 || rc.NDV == 0 {
			return 0
		}
	}
	// 1. Cartesian product ceiling.
	best := q.Rels[0].Rows
	for i := 1; i < n; i++ {
		best = safeBoundMulUint64Sat(best, q.Rels[i].Rows)
	}

	// 2. Single-attribute star bound when all relations share one join attr.
	if eCnt >= n-1 {
		attr := q.Edges[0].Attr
		allSameAttr := true
		var seenMask uint8
		var starCols [SafeBoundMaxRels]SafeBoundColStats
		for i := range eCnt {
			e := q.Edges[i]
			if e.Attr != attr {
				allSameAttr = false
				break
			}
			bitL := uint8(1) << e.LeftRel
			bitR := uint8(1) << e.RightRel
			if seenMask&bitL == 0 {
				starCols[e.LeftRel] = q.Rels[e.LeftRel].Cols[e.LeftCol]
				seenMask |= bitL
			}
			if seenMask&bitR == 0 {
				starCols[e.RightRel] = q.Rels[e.RightRel].Cols[e.RightCol]
				seenMask |= bitR
			}
		}
		fullMask := uint8((1 << uint(n)) - 1)
		if allSameAttr && seenMask == fullMask {
			if b := EstimateStarJoinBound(starCols[:n]); b < best {
				best = b
			}
		}
	}

	// 3. Spanning-tree / chain bounds rooted at every edge (bag-sound for ALL
	//    topologies including cyclic joins with arbitrary duplicates!).
	for startEdge := range eCnt {
		e0 := q.Edges[startEdge]
		if e0.LeftRel == e0.RightRel {
			continue
		}
		seed := EstimateBinaryJoinBound(
			q.Rels[e0.LeftRel].Cols[e0.LeftCol],
			q.Rels[e0.RightRel].Cols[e0.RightCol],
		)
		visited := (uint8(1) << e0.LeftRel) | (uint8(1) << e0.RightRel)
		cur := seed
		// Greedily absorb connected relations using their smallest MaxDeg.
		for range n - 2 {
			bestStep := ^uint64(0)
			bestRel := -1
			for ei := range eCnt {
				e := q.Edges[ei]
				lIn := visited&(uint8(1)<<e.LeftRel) != 0
				rIn := visited&(uint8(1)<<e.RightRel) != 0
				if lIn == rIn {
					continue
				}
				var deg uint64
				var nextRel int
				if lIn {
					nextRel = int(e.RightRel)
					deg = q.Rels[e.RightRel].Cols[e.RightCol].MaxDeg
				} else {
					nextRel = int(e.LeftRel)
					deg = q.Rels[e.LeftRel].Cols[e.LeftCol].MaxDeg
				}
				if deg < bestStep {
					bestStep = deg
					bestRel = nextRel
				}
			}
			if bestRel < 0 {
				break
			}
			cur = safeBoundMulUint64Sat(cur, bestStep)
			visited |= uint8(1) << uint(bestRel)
		}
		// Multiply any remaining disconnected components by their row counts.
		for r := range n {
			if visited&(uint8(1)<<uint(r)) == 0 {
				cur = safeBoundMulUint64Sat(cur, q.Rels[r].Rows)
			}
		}
		if cur < best {
			best = cur
		}
	}

	// 4. Single-relation root L1 * prod(MaxDeg) spanning bounds (catches chains
	//    where starting at a middle hub gives a tighter L1 * Max_L * Max_R bound).
	for root := range n {
		visited := uint8(1) << uint(root)
		cur := q.Rels[root].Rows
		for range n - 1 {
			bestStep := ^uint64(0)
			bestRel := -1
			for ei := range eCnt {
				e := q.Edges[ei]
				lIn := visited&(uint8(1)<<e.LeftRel) != 0
				rIn := visited&(uint8(1)<<e.RightRel) != 0
				if lIn == rIn {
					continue
				}
				var deg uint64
				var nextRel int
				if lIn {
					nextRel = int(e.RightRel)
					deg = q.Rels[e.RightRel].Cols[e.RightCol].MaxDeg
				} else {
					nextRel = int(e.LeftRel)
					deg = q.Rels[e.LeftRel].Cols[e.LeftCol].MaxDeg
				}
				if deg < bestStep {
					bestStep = deg
					bestRel = nextRel
				}
			}
			if bestRel < 0 {
				break
			}
			cur = safeBoundMulUint64Sat(cur, bestStep)
			visited |= uint8(1) << uint(bestRel)
		}
		for r := range n {
			if visited&(uint8(1)<<uint(r)) == 0 {
				cur = safeBoundMulUint64Sat(cur, q.Rels[r].Rows)
			}
		}
		if cur < best {
			best = cur
		}
	}

	// 5. AGM triangle bound sqrt(|R|*|S|*|T|) when all 3 triangle relations
	//    guarantee SetSemantics (unique tuples) and cover 3 distinct attributes.
	if n >= 3 && eCnt >= 3 {
		for r0 := range n {
			if !q.Rels[r0].SetSemantics {
				continue
			}
			for r1 := r0 + 1; r1 < n; r1++ {
				if !q.Rels[r1].SetSemantics {
					continue
				}
				for r2 := r1 + 1; r2 < n; r2++ {
					if !q.Rels[r2].SetSemantics {
						continue
					}
					a01, ok01 := findDistinctEdgeAttr(q.Edges[:eCnt], r0, r1, 0, false)
					if !ok01 {
						continue
					}
					a12, ok12 := findDistinctEdgeAttr(q.Edges[:eCnt], r1, r2, a01, true)
					if !ok12 {
						continue
					}
					_, ok20 := findEdgeAttrExcluding2(q.Edges[:eCnt], r2, r0, a01, a12)
					if !ok20 {
						continue
					}
					// Valid triangle on distinct attributes (a01, a12, a20) with set semantics.
					agm := safeBoundCeilFloat(math.Sqrt(
						float64(q.Rels[r0].Rows) * float64(q.Rels[r1].Rows) * float64(q.Rels[r2].Rows),
					))
					triBound := safeBoundToUint64Ceil(agm)
					visited := (uint8(1) << uint(r0)) | (uint8(1) << uint(r1)) | (uint8(1) << uint(r2))
					cur := triBound
					for range n - 3 {
						bestStep := ^uint64(0)
						bestRel := -1
						for ei := range eCnt {
							e := q.Edges[ei]
							lIn := visited&(uint8(1)<<e.LeftRel) != 0
							rIn := visited&(uint8(1)<<e.RightRel) != 0
							if lIn == rIn {
								continue
							}
							var deg uint64
							var nextRel int
							if lIn {
								nextRel = int(e.RightRel)
								deg = q.Rels[e.RightRel].Cols[e.RightCol].MaxDeg
							} else {
								nextRel = int(e.LeftRel)
								deg = q.Rels[e.LeftRel].Cols[e.LeftCol].MaxDeg
							}
							if deg < bestStep {
								bestStep = deg
								bestRel = nextRel
							}
						}
						if bestRel < 0 {
							break
						}
						cur = safeBoundMulUint64Sat(cur, bestStep)
						visited |= uint8(1) << uint(bestRel)
					}
					for r := range n {
						if visited&(uint8(1)<<uint(r)) == 0 {
							cur = safeBoundMulUint64Sat(cur, q.Rels[r].Rows)
						}
					}
					if cur < best {
						best = cur
					}
				}
			}
		}
	}

	return best
}

func findDistinctEdgeAttr(edges []SafeBoundEdge, rA, rB int, excl uint8, hasExcl bool) (uint8, bool) {
	for _, e := range edges {
		if hasExcl && e.Attr == excl {
			continue
		}
		if (int(e.LeftRel) == rA && int(e.RightRel) == rB) ||
			(int(e.LeftRel) == rB && int(e.RightRel) == rA) {
			return e.Attr, true
		}
	}
	return 0, false
}

func findEdgeAttrExcluding2(edges []SafeBoundEdge, rA, rB int, excl1, excl2 uint8) (uint8, bool) {
	for _, e := range edges {
		if e.Attr == excl1 || e.Attr == excl2 {
			continue
		}
		if (int(e.LeftRel) == rA && int(e.RightRel) == rB) ||
			(int(e.LeftRel) == rB && int(e.RightRel) == rA) {
			return e.Attr, true
		}
	}
	return 0, false
}

// subQueryBound computes the SafeBound upper bound for the subset bitmask.
func subQueryBound(q *SafeBoundQuery, mask uint8) uint64 {
	var sub SafeBoundQuery
	var remap [SafeBoundMaxRels]int8
	for i := range SafeBoundMaxRels {
		remap[i] = -1
	}
	n := int(q.RelCount)
	if n > SafeBoundMaxRels {
		n = SafeBoundMaxRels
	}
	var k uint8
	for i := range n {
		if mask&(uint8(1)<<uint(i)) != 0 {
			sub.Rels[k] = q.Rels[i]
			remap[i] = int8(k)
			k++
		}
	}
	sub.RelCount = k
	eCnt := int(q.EdgeCount)
	if eCnt > len(q.Edges) {
		eCnt = len(q.Edges)
	}
	for i := range eCnt {
		e := q.Edges[i]
		l := remap[e.LeftRel]
		r := remap[e.RightRel]
		if l >= 0 && r >= 0 {
			sub.Edges[sub.EdgeCount] = SafeBoundEdge{
				Attr:     e.Attr,
				LeftRel:  uint8(l),
				LeftCol:  e.LeftCol,
				RightRel: uint8(r),
				RightCol: e.RightCol,
			}
			sub.EdgeCount++
		}
	}
	return EstimateMultiWayJoinBound(&sub)
}

// ChooseJoinOrderSafeBound computes the optimal left-deep join order over
// q (1..6 relations) minimizing cumulative SafeBound worst-case intermediate
// cardinalities via exact subset DP on the stack (0 B/op, 0 allocs/op).
// Returns the chosen order slice (reusing orderOut[:n]) and total DP cost.
func ChooseJoinOrderSafeBound(q *SafeBoundQuery, orderOut []uint8) ([]uint8, uint64) {
	if q == nil || q.RelCount == 0 {
		return orderOut[:0], 0
	}
	n := int(q.RelCount)
	if n > SafeBoundMaxRels {
		n = SafeBoundMaxRels
	}
	if cap(orderOut) < n {
		orderOut = make([]uint8, n)
	} else {
		orderOut = orderOut[:n]
	}
	if n == 1 {
		orderOut[0] = q.Rels[0].ID
		return orderOut, 0
	}

	const maxSubsets = 1 << SafeBoundMaxRels
	var dpCost [maxSubsets]uint64
	var dpCard [maxSubsets]uint64
	var dpLast [maxSubsets]uint8
	fullMask := (1 << uint(n)) - 1
	for m := 1; m <= fullMask; m++ {
		dpCost[m] = ^uint64(0)
	}
	for i := range n {
		bit := 1 << uint(i)
		dpCost[bit] = 0
		dpCard[bit] = q.Rels[i].Rows
		dpLast[bit] = uint8(i)
	}

	eCnt := int(q.EdgeCount)
	if eCnt > len(q.Edges) {
		eCnt = len(q.Edges)
	}

	for mask := 1; mask < fullMask; mask++ {
		if dpCost[mask] == ^uint64(0) {
			continue
		}
		for next := range n {
			bit := 1 << uint(next)
			if mask&bit != 0 {
				continue
			}
			// Prefer connected joins; allow cross products only when no edge connects.
			connected := false
			for ei := range eCnt {
				e := q.Edges[ei]
				lIn := mask&(1<<e.LeftRel) != 0
				rIn := mask&(1<<e.RightRel) != 0
				if (int(e.RightRel) == next && lIn) || (int(e.LeftRel) == next && rIn) {
					connected = true
					break
				}
			}
			if !connected {
				anyConnected := false
				for cand := range n {
					if mask&(1<<uint(cand)) != 0 {
						continue
					}
					for ei := range eCnt {
						e := q.Edges[ei]
						lIn := mask&(1<<e.LeftRel) != 0
						rIn := mask&(1<<e.RightRel) != 0
						if (int(e.RightRel) == cand && lIn) || (int(e.LeftRel) == cand && rIn) {
							anyConnected = true
							break
						}
					}
					if anyConnected {
						break
					}
				}
				if anyConnected {
					continue
				}
			}
			nextMask := mask | bit
			card := subQueryBound(q, uint8(nextMask))
			cost := safeBoundAddUint64Sat(dpCost[mask], card)
			if cost < dpCost[nextMask] || (cost == dpCost[nextMask] && card < dpCard[nextMask]) {
				dpCost[nextMask] = cost
				dpCard[nextMask] = card
				dpLast[nextMask] = uint8(next)
			}
		}
	}

	// Reconstruct optimal join order backwards.
	curMask := fullMask
	for pos := n - 1; pos >= 0; pos-- {
		r := dpLast[curMask]
		orderOut[pos] = q.Rels[r].ID
		curMask &^= 1 << uint(r)
	}
	return orderOut, dpCost[fullMask]
}
