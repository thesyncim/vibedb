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
	sorted := slices.Clone(keys)
	slices.Sort(sorted)
	degrees := make([]uint64, 0, min(len(sorted), 64))
	run := uint64(1)
	for i := 1; i < len(sorted); i++ {
		if sorted[i] == sorted[i-1] {
			run++
		} else {
			degrees = append(degrees, run)
			run = 1
		}
	}
	degrees = append(degrees, run)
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
