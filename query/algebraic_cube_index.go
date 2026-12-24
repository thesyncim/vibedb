package query

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
)

// VAC1 is an inline, synchronous, pointer-free algebraic leaf summary cube
// combining a Fenwick tree (exact COUNT, signed 128-bit SUM, unsigned 192-bit
// SUM_SQ) with an iterative segment tree (MIN, MAX) over L ordered leaves.
//
// Design and invariants:
//   - Zero background goroutines and zero vacuum: all updates execute inline
//     and deterministically in O(log L) time.
//   - Exact arithmetic: SUM uses signed 128-bit two's-complement (exact for up
//     to 2^64 rows of any int64), and SUM_SQ uses unsigned 192-bit (exact for
//     up to 2^66 rows of math.MinInt64^2), eliminating silent overflow.
//   - Empty leaves encode Min = math.MaxInt64, Max = math.MinInt64 (Min > Max)
//     and zero Count, Sum, and SumSq.
//   - Wire format ("VAC1", little-endian, Castagnoli CRC32C): 24-byte header
//     with headerCRC over [0..19], numLeaves * 64-byte leaf records, and a
//     4-byte frameCRC over [0..24+payloadLen).
//   - Not safe for concurrent use; callers synchronize access externally.
//   - Zero unsafe; warm QueryLeaves, SetLeaf, InsertRow, UpdateRow, DeleteRow,
//     MarshalVAC1Into, and OpenVAC1Into perform 0 B/op and 0 allocs/op.
const (
	vac1Magic0, vac1Magic1, vac1Magic2, vac1Magic3 = 'V', 'A', 'C', '1'
	vac1Version                                    = 1
	vac1HdrLen                                     = 24
	vac1HdrCRCOff                                  = 20
	vac1LeafWireBytes                              = 64
	vac1TrailerLen                                 = 4
	vac1MaxLeaves                                  = 16 << 20
)

var (
	// ErrVAC1Corrupt reports a truncated, malformed, invariant-violating, or
	// CRC-invalid VAC1 frame.
	ErrVAC1Corrupt = errors.New("query: corrupt VAC1 algebraic cube")
	// ErrVAC1Bounds reports an out-of-range leaf index, inverted range, or
	// leaf count exceeding vac1MaxLeaves.
	ErrVAC1Bounds = errors.New("query: VAC1 leaf index or range out of bounds")

	vac1CRCTable = crc32c.Table
)

// CubeU128 holds a signed 128-bit two's-complement sum (Lo low, Hi high word).
type CubeU128 struct {
	Lo uint64
	Hi uint64
}

// CubeU192 holds an unsigned 192-bit sum of squares (Lo, Mid, Hi words).
type CubeU192 struct {
	Lo  uint64
	Mid uint64
	Hi  uint64
}

func cubeU128Add(a, b CubeU128) CubeU128 {
	lo, c := bits.Add64(a.Lo, b.Lo, 0)
	hi, _ := bits.Add64(a.Hi, b.Hi, c)
	return CubeU128{Lo: lo, Hi: hi}
}

func cubeU128Sub(a, b CubeU128) CubeU128 {
	lo, br := bits.Sub64(a.Lo, b.Lo, 0)
	hi, _ := bits.Sub64(a.Hi, b.Hi, br)
	return CubeU128{Lo: lo, Hi: hi}
}

func cubeI64To128(v int64) CubeU128 {
	return CubeU128{Lo: uint64(v), Hi: uint64(v >> 63)}
}

func cubeU192Add(a, b CubeU192) CubeU192 {
	lo, c := bits.Add64(a.Lo, b.Lo, 0)
	mid, c := bits.Add64(a.Mid, b.Mid, c)
	hi, _ := bits.Add64(a.Hi, b.Hi, c)
	return CubeU192{Lo: lo, Mid: mid, Hi: hi}
}

func cubeU192Sub(a, b CubeU192) CubeU192 {
	lo, br := bits.Sub64(a.Lo, b.Lo, 0)
	mid, br := bits.Sub64(a.Mid, b.Mid, br)
	hi, _ := bits.Sub64(a.Hi, b.Hi, br)
	return CubeU192{Lo: lo, Mid: mid, Hi: hi}
}

func cubeI64Square(v int64) CubeU192 {
	u := uint64(v)
	if v < 0 {
		u = -u
	}
	hi, lo := bits.Mul64(u, u)
	return CubeU192{Lo: lo, Mid: hi}
}

func cubeU128ToFloat64(s CubeU128) float64 {
	if int64(s.Hi) < 0 {
		neg := cubeU128Sub(CubeU128{}, s)
		return -(math.Ldexp(float64(neg.Hi), 64) + float64(neg.Lo))
	}
	return math.Ldexp(float64(s.Hi), 64) + float64(s.Lo)
}

func cubeU192ToFloat64(s CubeU192) float64 {
	return math.Ldexp(float64(s.Hi), 128) + math.Ldexp(float64(s.Mid), 64) + float64(s.Lo)
}

// CubeLeafSummary holds exact sufficient statistics for a single leaf.
type CubeLeafSummary struct {
	Count uint64
	Sum   CubeU128
	SumSq CubeU192
	Min   int64
	Max   int64
}

// EmptyCubeLeafSummary returns the canonical empty leaf summary (Min > Max).
func EmptyCubeLeafSummary() CubeLeafSummary {
	return CubeLeafSummary{Min: math.MaxInt64, Max: math.MinInt64}
}

// Valid reports whether s satisfies the empty/non-empty summary invariants.
func (s CubeLeafSummary) Valid() bool {
	if s.Count == 0 {
		return s.Sum == (CubeU128{}) && s.SumSq == (CubeU192{}) && s.Min == math.MaxInt64 && s.Max == math.MinInt64
	}
	return s.Min <= s.Max
}

// SumInt64 returns the exact signed sum as int64, or (0, false) if it overflows int64.
func (s CubeLeafSummary) SumInt64() (int64, bool) {
	if s.Sum.Hi != uint64(int64(s.Sum.Lo)>>63) {
		return 0, false
	}
	return int64(s.Sum.Lo), true
}

// Avg returns the arithmetic mean, or (0, false) when Count == 0.
func (s CubeLeafSummary) Avg() (float64, bool) {
	if s.Count == 0 {
		return 0, false
	}
	return cubeU128ToFloat64(s.Sum) / float64(s.Count), true
}

// VarPop returns population variance, or (0, false) when Count == 0.
// Constant ranges (Min == Max) return exactly 0.0 without floating cancellation.
func (s CubeLeafSummary) VarPop() (float64, bool) {
	if s.Count == 0 {
		return 0, false
	}
	if s.Min == s.Max {
		return 0, true
	}
	n := float64(s.Count)
	mean := cubeU128ToFloat64(s.Sum) / n
	v := cubeU192ToFloat64(s.SumSq)/n - mean*mean
	if v < 0 {
		return 0, true
	}
	return v, true
}

// StddevPop returns population standard deviation, or (0, false) when Count == 0.
func (s CubeLeafSummary) StddevPop() (float64, bool) {
	v, ok := s.VarPop()
	if !ok {
		return 0, false
	}
	return math.Sqrt(v), true
}

// Merge returns the exact combined sufficient statistics of s and other.
func (s CubeLeafSummary) Merge(other CubeLeafSummary) CubeLeafSummary {
	if s.Count == 0 {
		return other
	}
	if other.Count == 0 {
		return s
	}
	return CubeLeafSummary{
		Count: s.Count + other.Count,
		Sum:   cubeU128Add(s.Sum, other.Sum),
		SumSq: cubeU192Add(s.SumSq, other.SumSq),
		Min:   min(s.Min, other.Min),
		Max:   max(s.Max, other.Max),
	}
}

type cubeAddNode struct {
	count uint64
	sum   CubeU128
	sq    CubeU192
}

type cubeMinMax struct {
	min int64
	max int64
}

func mergeMinMax(a, b cubeMinMax) cubeMinMax {
	if a.min > a.max {
		return b
	}
	if b.min > b.max {
		return a
	}
	return cubeMinMax{min: min(a.min, b.min), max: max(a.max, b.max)}
}

// AlgebraicCubeIndex maintains pointer-free Fenwick and iterative segment-tree
// aggregates over numLeaves ordered leaves for O(log L) analytical range queries
// and inline O(log L) updates.
type AlgebraicCubeIndex struct {
	numLeaves int
	segN      int
	leaves    []CubeLeafSummary
	bit       []cubeAddNode // 1-indexed Fenwick tree, len = numLeaves + 1
	seg       []cubeMinMax  // iterative segment tree, len = 2 * segN
}

// NewAlgebraicCubeIndex allocates a cube initialized to numLeaves empty leaves.
func NewAlgebraicCubeIndex(numLeaves int) (*AlgebraicCubeIndex, error) {
	if numLeaves < 0 || numLeaves > vac1MaxLeaves {
		return nil, ErrVAC1Bounds
	}
	c := &AlgebraicCubeIndex{}
	c.resetSize(numLeaves)
	for i := range numLeaves {
		c.leaves[i] = EmptyCubeLeafSummary()
	}
	c.rebuild()
	return c, nil
}

// BuildAlgebraicCubeIndex constructs a cube from leaf summaries in O(L) time.
func BuildAlgebraicCubeIndex(leaves []CubeLeafSummary) (*AlgebraicCubeIndex, error) {
	if len(leaves) > vac1MaxLeaves {
		return nil, ErrVAC1Bounds
	}
	for i := range leaves {
		if !leaves[i].Valid() {
			return nil, ErrVAC1Corrupt
		}
	}
	c := &AlgebraicCubeIndex{}
	c.resetSize(len(leaves))
	copy(c.leaves, leaves)
	c.rebuild()
	return c, nil
}

// NumLeaves returns the number of indexed leaves.
func (c *AlgebraicCubeIndex) NumLeaves() int { return c.numLeaves }

// Leaf returns the exact summary stored for leaf idx.
func (c *AlgebraicCubeIndex) Leaf(idx int) (CubeLeafSummary, error) {
	if idx < 0 || idx >= c.numLeaves {
		return CubeLeafSummary{}, ErrVAC1Bounds
	}
	return c.leaves[idx], nil
}

func (c *AlgebraicCubeIndex) resetSize(n int) {
	c.numLeaves = n
	segN := 1
	for segN < n {
		segN <<= 1
	}
	c.segN = segN
	c.leaves = slices.Grow(c.leaves[:0], n)[:n]
	c.bit = slices.Grow(c.bit[:0], n+1)[:n+1]
	c.seg = slices.Grow(c.seg[:0], segN*2)[:segN*2]
}

// rebuild constructs both Fenwick and segment trees in linear O(L) time.
func (c *AlgebraicCubeIndex) rebuild() {
	n := c.numLeaves
	clear(c.bit)
	for i := range n {
		lf := c.leaves[i]
		p := i + 1
		c.bit[p].count += lf.Count
		c.bit[p].sum = cubeU128Add(c.bit[p].sum, lf.Sum)
		c.bit[p].sq = cubeU192Add(c.bit[p].sq, lf.SumSq)
		if parent := p + (p & -p); parent <= n {
			c.bit[parent].count += c.bit[p].count
			c.bit[parent].sum = cubeU128Add(c.bit[parent].sum, c.bit[p].sum)
			c.bit[parent].sq = cubeU192Add(c.bit[parent].sq, c.bit[p].sq)
		}
	}
	empty := cubeMinMax{min: math.MaxInt64, max: math.MinInt64}
	for i := range c.segN {
		if i < n && c.leaves[i].Count > 0 {
			c.seg[c.segN+i] = cubeMinMax{min: c.leaves[i].Min, max: c.leaves[i].Max}
		} else {
			c.seg[c.segN+i] = empty
		}
	}
	for i := c.segN - 1; i >= 1; i-- {
		c.seg[i] = mergeMinMax(c.seg[i<<1], c.seg[(i<<1)|1])
	}
}

func (c *AlgebraicCubeIndex) bitAdd(idx int, dCount uint64, dSum CubeU128, dSq CubeU192) {
	n := c.numLeaves
	for p := idx + 1; p <= n; p += p & -p {
		c.bit[p].count += dCount
		c.bit[p].sum = cubeU128Add(c.bit[p].sum, dSum)
		c.bit[p].sq = cubeU192Add(c.bit[p].sq, dSq)
	}
}

func (c *AlgebraicCubeIndex) segSet(idx int, mm cubeMinMax) {
	p := c.segN + idx
	c.seg[p] = mm
	for p >>= 1; p >= 1; p >>= 1 {
		c.seg[p] = mergeMinMax(c.seg[p<<1], c.seg[(p<<1)|1])
	}
}

// SetLeaf replaces leaf idx with s in O(log L) inline time.
func (c *AlgebraicCubeIndex) SetLeaf(idx int, s CubeLeafSummary) error {
	if idx < 0 || idx >= c.numLeaves {
		return ErrVAC1Bounds
	}
	if !s.Valid() {
		return ErrVAC1Corrupt
	}
	old := c.leaves[idx]
	c.leaves[idx] = s
	c.bitAdd(idx, s.Count-old.Count, cubeU128Sub(s.Sum, old.Sum), cubeU192Sub(s.SumSq, old.SumSq))
	mm := cubeMinMax{min: math.MaxInt64, max: math.MinInt64}
	if s.Count > 0 {
		mm = cubeMinMax{min: s.Min, max: s.Max}
	}
	c.segSet(idx, mm)
	return nil
}

// InsertRow updates leaf idx inline in O(log L) when inserting a single value.
func (c *AlgebraicCubeIndex) InsertRow(idx int, val int64) error {
	if idx < 0 || idx >= c.numLeaves {
		return ErrVAC1Bounds
	}
	lf := &c.leaves[idx]
	dSum := cubeI64To128(val)
	dSq := cubeI64Square(val)
	mmChanged := false
	if lf.Count == 0 {
		lf.Min, lf.Max = val, val
		mmChanged = true
	} else {
		if val < lf.Min {
			lf.Min = val
			mmChanged = true
		}
		if val > lf.Max {
			lf.Max = val
			mmChanged = true
		}
	}
	lf.Count++
	lf.Sum = cubeU128Add(lf.Sum, dSum)
	lf.SumSq = cubeU192Add(lf.SumSq, dSq)
	c.bitAdd(idx, 1, dSum, dSq)
	if mmChanged {
		c.segSet(idx, cubeMinMax{min: lf.Min, max: lf.Max})
	}
	return nil
}

// UpdateRow adjusts leaf idx inline in O(log L) when replacing oldVal with newVal.
// Returns needMinMaxRescan=true when oldVal was the leaf's Min or Max and the caller
// should recompute exact leaf extrema via SetLeaf.
func (c *AlgebraicCubeIndex) UpdateRow(idx int, oldVal, newVal int64) (bool, error) {
	if idx < 0 || idx >= c.numLeaves {
		return false, ErrVAC1Bounds
	}
	lf := &c.leaves[idx]
	if lf.Count == 0 {
		return false, ErrVAC1Corrupt
	}
	dSum := cubeU128Sub(cubeI64To128(newVal), cubeI64To128(oldVal))
	dSq := cubeU192Sub(cubeI64Square(newVal), cubeI64Square(oldVal))
	lf.Sum = cubeU128Add(lf.Sum, dSum)
	lf.SumSq = cubeU192Add(lf.SumSq, dSq)
	c.bitAdd(idx, 0, dSum, dSq)

	if oldVal == newVal {
		return false, nil
	}
	needRescan := false
	mmChanged := false
	if lf.Count == 1 {
		lf.Min, lf.Max = newVal, newVal
		mmChanged = true
	} else {
		if newVal < lf.Min {
			lf.Min = newVal
			mmChanged = true
		} else if oldVal == lf.Min {
			needRescan = true
		}
		if newVal > lf.Max {
			lf.Max = newVal
			mmChanged = true
		} else if oldVal == lf.Max {
			needRescan = true
		}
	}
	if mmChanged {
		c.segSet(idx, cubeMinMax{min: lf.Min, max: lf.Max})
	}
	return needRescan, nil
}

// DeleteRow adjusts leaf idx inline in O(log L) when removing oldVal.
// Returns needMinMaxRescan=true if the leaf remains non-empty and oldVal matched Min or Max.
func (c *AlgebraicCubeIndex) DeleteRow(idx int, oldVal int64) (bool, error) {
	if idx < 0 || idx >= c.numLeaves {
		return false, ErrVAC1Bounds
	}
	lf := &c.leaves[idx]
	if lf.Count == 0 {
		return false, ErrVAC1Corrupt
	}
	dSum := cubeU128Sub(CubeU128{}, cubeI64To128(oldVal))
	dSq := cubeU192Sub(CubeU192{}, cubeI64Square(oldVal))
	lf.Count--
	lf.Sum = cubeU128Add(lf.Sum, dSum)
	lf.SumSq = cubeU192Add(lf.SumSq, dSq)
	c.bitAdd(idx, ^uint64(0), dSum, dSq)

	if lf.Count == 0 {
		*lf = EmptyCubeLeafSummary()
		c.segSet(idx, cubeMinMax{min: math.MaxInt64, max: math.MinInt64})
		return false, nil
	}
	return oldVal == lf.Min || oldVal == lf.Max, nil
}

func (c *AlgebraicCubeIndex) bitPrefix(idx int) cubeAddNode {
	var acc cubeAddNode
	for p := idx + 1; p > 0; p -= p & -p {
		n := c.bit[p]
		acc.count += n.count
		acc.sum = cubeU128Add(acc.sum, n.sum)
		acc.sq = cubeU192Add(acc.sq, n.sq)
	}
	return acc
}

func (c *AlgebraicCubeIndex) segQuery(lo, hi int) cubeMinMax {
	res := cubeMinMax{min: math.MaxInt64, max: math.MinInt64}
	l, r := c.segN+lo, c.segN+hi
	for l <= r {
		if l&1 == 1 {
			res = mergeMinMax(res, c.seg[l])
			l++
		}
		if r&1 == 0 {
			res = mergeMinMax(res, c.seg[r])
			r--
		}
		l >>= 1
		r >>= 1
	}
	return res
}

// QueryLeaves returns the exact aggregate over closed leaf interval [lo, hi] in O(log L).
func (c *AlgebraicCubeIndex) QueryLeaves(lo, hi int) (CubeLeafSummary, error) {
	if lo < 0 || hi < lo || hi >= c.numLeaves {
		return CubeLeafSummary{}, ErrVAC1Bounds
	}
	if lo == hi {
		return c.leaves[lo], nil
	}
	hiP := c.bitPrefix(hi)
	if lo > 0 {
		loP := c.bitPrefix(lo - 1)
		hiP.count -= loP.count
		hiP.sum = cubeU128Sub(hiP.sum, loP.sum)
		hiP.sq = cubeU192Sub(hiP.sq, loP.sq)
	}
	if hiP.count == 0 {
		return EmptyCubeLeafSummary(), nil
	}
	mm := c.segQuery(lo, hi)
	return CubeLeafSummary{Count: hiP.count, Sum: hiP.sum, SumSq: hiP.sq, Min: mm.min, Max: mm.max}, nil
}

// QueryRange summarizes [loLeaf, hiLeaf] by combining caller-scanned partial
// boundary leaves with O(log L) algebraic aggregation over interior leaves [loLeaf+1, hiLeaf-1].
func (c *AlgebraicCubeIndex) QueryRange(loLeaf, hiLeaf int, scanLeft, scanRight func() CubeLeafSummary) (CubeLeafSummary, error) {
	if loLeaf < 0 || hiLeaf < loLeaf || hiLeaf >= c.numLeaves {
		return CubeLeafSummary{}, ErrVAC1Bounds
	}
	out := EmptyCubeLeafSummary()
	if scanLeft != nil {
		out = out.Merge(scanLeft())
	}
	if loLeaf+1 <= hiLeaf-1 {
		mid, err := c.QueryLeaves(loLeaf+1, hiLeaf-1)
		if err != nil {
			return CubeLeafSummary{}, err
		}
		out = out.Merge(mid)
	}
	if hiLeaf != loLeaf && scanRight != nil {
		out = out.Merge(scanRight())
	}
	return out, nil
}

// MarshalVAC1Into serializes the leaf summaries into a CRC32C-protected VAC1 frame.
func (c *AlgebraicCubeIndex) MarshalVAC1Into(dst []byte) ([]byte, error) {
	if c.numLeaves > vac1MaxLeaves {
		return dst, ErrVAC1Bounds
	}
	payLen := c.numLeaves * vac1LeafWireBytes
	total := vac1HdrLen + payLen + vac1TrailerLen
	start := len(dst)
	dst = slices.Grow(dst, total)[:start+total]
	buf := dst[start : start+total]
	clear(buf[:vac1HdrLen])
	buf[0], buf[1], buf[2], buf[3] = vac1Magic0, vac1Magic1, vac1Magic2, vac1Magic3
	buf[4] = vac1Version
	binary.LittleEndian.PutUint32(buf[8:12], uint32(c.numLeaves))
	binary.LittleEndian.PutUint32(buf[16:20], uint32(payLen))
	binary.LittleEndian.PutUint32(buf[vac1HdrCRCOff:vac1HdrLen], crc32.Checksum(buf[:vac1HdrCRCOff], vac1CRCTable))

	pos := vac1HdrLen
	for _, lf := range c.leaves {
		binary.LittleEndian.PutUint64(buf[pos:pos+8], lf.Count)
		binary.LittleEndian.PutUint64(buf[pos+8:pos+16], lf.Sum.Lo)
		binary.LittleEndian.PutUint64(buf[pos+16:pos+24], lf.Sum.Hi)
		binary.LittleEndian.PutUint64(buf[pos+24:pos+32], lf.SumSq.Lo)
		binary.LittleEndian.PutUint64(buf[pos+32:pos+40], lf.SumSq.Mid)
		binary.LittleEndian.PutUint64(buf[pos+40:pos+48], lf.SumSq.Hi)
		binary.LittleEndian.PutUint64(buf[pos+48:pos+56], uint64(lf.Min))
		binary.LittleEndian.PutUint64(buf[pos+56:pos+64], uint64(lf.Max))
		pos += vac1LeafWireBytes
	}
	binary.LittleEndian.PutUint32(buf[pos:pos+vac1TrailerLen], crc32.Checksum(buf[:pos], vac1CRCTable))
	return dst, nil
}

// OpenVAC1Into validates a VAC1 frame fail-closed and rebuilds dst in O(L) time.
func OpenVAC1Into(dst *AlgebraicCubeIndex, src []byte) error {
	if dst == nil || len(src) < vac1HdrLen+vac1TrailerLen {
		return ErrVAC1Corrupt
	}
	if src[0] != vac1Magic0 || src[1] != vac1Magic1 || src[2] != vac1Magic2 || src[3] != vac1Magic3 ||
		src[4] != vac1Version || src[5] != 0 || src[6] != 0 || src[7] != 0 {
		return ErrVAC1Corrupt
	}
	if binary.LittleEndian.Uint32(src[12:16]) != 0 {
		return ErrVAC1Corrupt
	}
	if crc32.Checksum(src[:vac1HdrCRCOff], vac1CRCTable) != binary.LittleEndian.Uint32(src[vac1HdrCRCOff:vac1HdrLen]) {
		return ErrVAC1Corrupt
	}
	n := int(binary.LittleEndian.Uint32(src[8:12]))
	payLen := uint64(binary.LittleEndian.Uint32(src[16:20]))
	if n > vac1MaxLeaves || payLen != uint64(n)*vac1LeafWireBytes || uint64(vac1HdrLen)+payLen+vac1TrailerLen != uint64(len(src)) {
		return ErrVAC1Corrupt
	}
	payEnd := vac1HdrLen + int(payLen)
	if crc32.Checksum(src[:payEnd], vac1CRCTable) != binary.LittleEndian.Uint32(src[payEnd:payEnd+vac1TrailerLen]) {
		return ErrVAC1Corrupt
	}
	dst.resetSize(n)
	pos := vac1HdrLen
	for i := range n {
		lf := CubeLeafSummary{
			Count: binary.LittleEndian.Uint64(src[pos : pos+8]),
			Sum: CubeU128{
				Lo: binary.LittleEndian.Uint64(src[pos+8 : pos+16]),
				Hi: binary.LittleEndian.Uint64(src[pos+16 : pos+24]),
			},
			SumSq: CubeU192{
				Lo:  binary.LittleEndian.Uint64(src[pos+24 : pos+32]),
				Mid: binary.LittleEndian.Uint64(src[pos+32 : pos+40]),
				Hi:  binary.LittleEndian.Uint64(src[pos+40 : pos+48]),
			},
			Min: int64(binary.LittleEndian.Uint64(src[pos+48 : pos+56])),
			Max: int64(binary.LittleEndian.Uint64(src[pos+56 : pos+64])),
		}
		if !lf.Valid() {
			dst.resetSize(0)
			dst.rebuild()
			return ErrVAC1Corrupt
		}
		dst.leaves[i] = lf
		pos += vac1LeafWireBytes
	}
	dst.rebuild()
	return nil
}
