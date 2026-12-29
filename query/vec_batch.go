package query

import (
	"bytes"
	"math"
	"math/bits"
)

// VecBatchSize is the fixed L1-friendly row count processed per vectorized batch.
const VecBatchSize = 1024

// VecMaskWords is the number of 64-bit words required for a VecBatchSize bitmask.
const VecMaskWords = VecBatchSize / 64

// VecStrMaxBytes bounds the flat pointer-free byte arena of a VecStringCol.
const VecStrMaxBytes = 32 << 10

// VecAggCap is the power-of-2 capacity of the flat pointer-free VecHashAgg /
// VecHashProbe open-addressed tables (sized for 1024-row batches at <= 0.5 load).
const VecAggCap = 2048

const vecAggMask = VecAggCap - 1
const vecAggWords = VecAggCap / 64

// VecCmpOp identifies a vectorized comparison predicate.
type VecCmpOp uint8

const (
	VecCmpEQ VecCmpOp = iota + 1
	VecCmpNE
	VecCmpLT
	VecCmpLE
	VecCmpGT
	VecCmpGE
)

// VecSelection is a pointer-free selection vector pairing a 128-byte bitmask
// with an optional materialized index array for dense gather/scatter kernels.
type VecSelection struct {
	Mask   [VecMaskWords]uint64
	Idx    [VecBatchSize]uint16
	Count  int
	HasIdx bool
}

func vecWordLimitMask(n, w int) uint64 {
	rem := n - (w << 6)
	if rem >= 64 {
		return ^uint64(0)
	}
	if rem <= 0 {
		return 0
	}
	return (uint64(1) << uint(rem)) - 1
}

func vecValidBit(valid *[VecMaskWords]uint64, i, n int) bool {
	return i >= 0 && i < n && (valid[i>>6]&(uint64(1)<<uint(i&63))) != 0
}

// Clear zeroes the selection mask.
func (s *VecSelection) Clear() {
	clear(s.Mask[:])
	s.Count = 0
	s.HasIdx = false
}

// SetAll selects rows [0, n).
func (s *VecSelection) SetAll(n int) {
	for w := range VecMaskWords {
		s.Mask[w] = vecWordLimitMask(n, w)
	}
	s.Count = min(max(n, 0), VecBatchSize)
	s.HasIdx = false
}

// And intersects s with other bitmask word-by-word.
func (s *VecSelection) And(other *VecSelection) {
	for w := range VecMaskWords {
		s.Mask[w] &= other.Mask[w]
	}
	s.HasIdx, s.Count = false, -1
}

// Or unions s with other bitmask word-by-word.
func (s *VecSelection) Or(other *VecSelection) {
	for w := range VecMaskWords {
		s.Mask[w] |= other.Mask[w]
	}
	s.HasIdx, s.Count = false, -1
}

// Not inverts rows [0, n).
func (s *VecSelection) Not(n int) {
	for w := range VecMaskWords {
		s.Mask[w] = ^s.Mask[w] & vecWordLimitMask(n, w)
	}
	s.HasIdx, s.Count = false, -1
}

// PopCount returns the number of selected rows.
func (s *VecSelection) PopCount() int {
	c := 0
	for w := range VecMaskWords {
		c += bits.OnesCount64(s.Mask[w])
	}
	s.Count = c
	return c
}

func vecValidAll(valid *[VecMaskWords]uint64, n int) bool {
	for w := range (n + 63) >> 6 {
		if need := vecWordLimitMask(n, w); valid[w]&need != need {
			return false
		}
	}
	return true
}

func vecApplyValidMask(out *VecSelection, valid *[VecMaskWords]uint64, n int) {
	for w := range VecMaskWords {
		out.Mask[w] &= valid[w] & vecWordLimitMask(n, w)
	}
	out.HasIdx, out.Count = false, -1
}

func vecAndValid(dst, a, b *[VecMaskWords]uint64) {
	for w := range VecMaskWords {
		dst[w] = a[w] & b[w]
	}
}

func vecMaskWord(valid *[VecMaskWords]uint64, sel *VecSelection, w, n int) uint64 {
	m := valid[w] & vecWordLimitMask(n, w)
	if sel != nil {
		m &= sel.Mask[w]
	}
	return m
}

// vecFixedCol is a strictly pointer-free 1,024-row numeric column vector.
type vecFixedCol[T int64 | float64] struct {
	Vals  [VecBatchSize]T
	Valid [VecMaskWords]uint64
	Len   int
}

// Reset clears the column length and validity bitmap.
func (c *vecFixedCol[T]) Reset() {
	clear(c.Valid[:])
	c.Len = 0
}

// Append writes a non-null value. Returns false when full.
func (c *vecFixedCol[T]) Append(v T) bool {
	i := c.Len
	if i >= VecBatchSize {
		return false
	}
	c.Vals[i] = v
	c.Valid[i>>6] |= uint64(1) << uint(i&63)
	c.Len = i + 1
	return true
}

// AppendNull appends a SQL NULL slot. Returns false when full.
func (c *vecFixedCol[T]) AppendNull() bool {
	i := c.Len
	if i >= VecBatchSize {
		return false
	}
	c.Vals[i] = 0
	c.Valid[i>>6] &^= uint64(1) << uint(i&63)
	c.Len = i + 1
	return true
}

// IsValid reports whether row i is non-null.
func (c *vecFixedCol[T]) IsValid(i int) bool { return vecValidBit(&c.Valid, i, c.Len) }
func (c *vecFixedCol[T]) allValid() bool     { return vecValidAll(&c.Valid, c.Len) }

// VecInt64Col is a strictly pointer-free 1,024-row int64 column vector.
type VecInt64Col struct{ vecFixedCol[int64] }

// VecFloat64Col is a strictly pointer-free 1,024-row float64 column vector.
type VecFloat64Col struct{ vecFixedCol[float64] }

// VecStringCol is a strictly pointer-free 1,024-row flat byte-arena string column.
type VecStringCol struct {
	Offsets [VecBatchSize + 1]uint32
	Valid   [VecMaskWords]uint64
	Data    [VecStrMaxBytes]byte
	DataLen uint32
	Len     int
}

// Reset clears the string column while keeping its fixed inline arena.
func (c *VecStringCol) Reset() {
	clear(c.Valid[:])
	c.Offsets[0], c.DataLen, c.Len = 0, 0, 0
}

// Append copies s into the flat byte arena. Returns false when row or byte cap is reached.
func (c *VecStringCol) Append(s string) bool {
	i := c.Len
	if i >= VecBatchSize || uint64(c.DataLen)+uint64(len(s)) > VecStrMaxBytes {
		return false
	}
	copy(c.Data[c.DataLen:], s)
	c.DataLen += uint32(len(s))
	c.Offsets[i+1] = c.DataLen
	c.Valid[i>>6] |= uint64(1) << uint(i&63)
	c.Len = i + 1
	return true
}

// AppendNull appends a SQL NULL string slot.
func (c *VecStringCol) AppendNull() bool {
	i := c.Len
	if i >= VecBatchSize {
		return false
	}
	c.Offsets[i+1] = c.DataLen
	c.Valid[i>>6] &^= uint64(1) << uint(i&63)
	c.Len = i + 1
	return true
}

// At returns the zero-copy byte slice of row i inside c.Data.
func (c *VecStringCol) At(i int) []byte { return c.Data[c.Offsets[i]:c.Offsets[i+1]] }

// IsValid reports whether row i is non-null.
func (c *VecStringCol) IsValid(i int) bool { return vecValidBit(&c.Valid, i, c.Len) }

func vecApplyBin[T int64 | float64](dst, a, b *vecFixedCol[T], fn func([]T, []T, []T)) {
	n := min(a.Len, b.Len)
	dst.Len = n
	fn(dst.Vals[:n], a.Vals[:n], b.Vals[:n])
	vecAndValid(&dst.Valid, &a.Valid, &b.Valid)
}

func (dst *VecInt64Col) Add(a, b *VecInt64Col) {
	vecApplyBin(&dst.vecFixedCol, &a.vecFixedCol, &b.vecFixedCol, vecAddInt64Impl)
}
func (dst *VecInt64Col) Sub(a, b *VecInt64Col) {
	vecApplyBin(&dst.vecFixedCol, &a.vecFixedCol, &b.vecFixedCol, vecSubInt64Impl)
}
func (dst *VecInt64Col) Mul(a, b *VecInt64Col) {
	vecApplyBin(&dst.vecFixedCol, &a.vecFixedCol, &b.vecFixedCol, vecMulInt64Scalar)
}

// Div computes dst = a / b with NULL propagation and div-by-zero /
// MinInt64/-1 safety (clears validity bit instead of panicking).
func (dst *VecInt64Col) Div(a, b *VecInt64Col) {
	n := min(a.Len, b.Len)
	dst.Len = n
	vecAndValid(&dst.Valid, &a.Valid, &b.Valid)
	for i := range n {
		if d := b.Vals[i]; d == 0 || (a.Vals[i] == math.MinInt64 && d == -1) {
			dst.Vals[i] = 0
			dst.Valid[i>>6] &^= uint64(1) << uint(i&63)
		} else {
			dst.Vals[i] = a.Vals[i] / d
		}
	}
}

func (dst *VecFloat64Col) Add(a, b *VecFloat64Col) {
	vecApplyBin(&dst.vecFixedCol, &a.vecFixedCol, &b.vecFixedCol, vecAddFloat64Impl)
}
func (dst *VecFloat64Col) Sub(a, b *VecFloat64Col) {
	vecApplyBin(&dst.vecFixedCol, &a.vecFixedCol, &b.vecFixedCol, vecSubFloat64Impl)
}
func (dst *VecFloat64Col) Mul(a, b *VecFloat64Col) {
	vecApplyBin(&dst.vecFixedCol, &a.vecFixedCol, &b.vecFixedCol, vecMulFloat64Impl)
}
func (dst *VecFloat64Col) Div(a, b *VecFloat64Col) {
	vecApplyBin(&dst.vecFixedCol, &a.vecFixedCol, &b.vecFixedCol, vecDivFloat64Impl)
}

// Filter writes a validity-masked selection bitmask for col <op> thresh.
func (col *VecInt64Col) Filter(op VecCmpOp, thresh int64, out *VecSelection) {
	n := col.Len
	if n == 0 {
		out.Clear()
		return
	}
	if n != VecBatchSize {
		out.Clear()
	}
	switch op {
	case VecCmpGT:
		vecFilterInt64GTImpl(col.Vals[:n], thresh, &out.Mask)
	case VecCmpEQ:
		vecFilterInt64EQImpl(col.Vals[:n], thresh, &out.Mask)
	case VecCmpLT:
		vecFilterInt64LTImpl(col.Vals[:n], thresh, &out.Mask)
	case VecCmpGE:
		vecFilterInt64LTImpl(col.Vals[:n], thresh, &out.Mask)
		out.Not(n)
	case VecCmpLE:
		vecFilterInt64GTImpl(col.Vals[:n], thresh, &out.Mask)
		out.Not(n)
	case VecCmpNE:
		vecFilterInt64EQImpl(col.Vals[:n], thresh, &out.Mask)
		out.Not(n)
	}
	vecApplyValidMask(out, &col.Valid, n)
}

// Filter writes a validity-masked selection bitmask for col <op> thresh.
func (col *VecFloat64Col) Filter(op VecCmpOp, thresh float64, out *VecSelection) {
	n := col.Len
	if n == 0 {
		out.Clear()
		return
	}
	if n != VecBatchSize || op != VecCmpGT {
		out.Clear()
	}
	if op == VecCmpGT {
		vecFilterFloat64GTImpl(col.Vals[:n], thresh, &out.Mask)
	} else {
		for i, v := range col.Vals[:n] {
			if vecCmpOrdered(op, v, thresh) {
				out.Mask[i>>6] |= uint64(1) << uint(i&63)
			}
		}
	}
	vecApplyValidMask(out, &col.Valid, n)
}

// FilterEq writes a validity-masked selection bitmask where col[i] == target.
func (col *VecStringCol) FilterEq(target []byte, out *VecSelection) {
	out.Clear()
	for i := range col.Len {
		if vecValidBit(&col.Valid, i, col.Len) && bytes.Equal(col.At(i), target) {
			out.Mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
	out.HasIdx, out.Count = false, -1
}

func vecSumCol[T int64 | float64](col *vecFixedCol[T], sel *VecSelection, sumAll func([]T) T, sumPartial func([]T, uint64) (T, int)) (T, int) {
	n := col.Len
	if n == 0 {
		return 0, 0
	}
	if sel == nil && col.allValid() {
		return sumAll(col.Vals[:n]), n
	}
	var sum T
	cnt := 0
	for w := range (n + 63) >> 6 {
		m := vecMaskWord(&col.Valid, sel, w, n)
		if m == 0 {
			continue
		}
		base := w << 6
		if m == ^uint64(0) {
			sum += sumAll(col.Vals[base : base+64])
			cnt += 64
			continue
		}
		ps, pc := sumPartial(col.Vals[base:base+64], m)
		sum, cnt = sum+ps, cnt+pc
	}
	return sum, cnt
}

// Sum sums non-null selected rows (or all non-null rows when sel == nil).
func (col *VecInt64Col) Sum(sel *VecSelection) (int64, int) {
	return vecSumCol(&col.vecFixedCol, sel, vecSumInt64AllImpl, func(vals []int64, m uint64) (int64, int) {
		pc := bits.OnesCount64(m)
		var sum int64
		if pc <= 8 {
			for m != 0 {
				sum += vals[bits.TrailingZeros64(m)]
				m &= m - 1
			}
			return sum, pc
		}
		var s0, s1, s2, s3 int64
		for i := 0; i < 64; i += 4 {
			s0 += vals[i] & -int64(m&1)
			s1 += vals[i+1] & -int64((m>>1)&1)
			s2 += vals[i+2] & -int64((m>>2)&1)
			s3 += vals[i+3] & -int64((m>>3)&1)
			m >>= 4
		}
		return s0 + s1 + s2 + s3, pc
	})
}

// Sum sums non-null selected rows (or all non-null rows when sel == nil).
func (col *VecFloat64Col) Sum(sel *VecSelection) (float64, int) {
	return vecSumCol(&col.vecFixedCol, sel, vecSumFloat64AllImpl, func(vals []float64, m uint64) (float64, int) {
		var sum float64
		cnt := 0
		for m != 0 {
			sum += vals[bits.TrailingZeros64(m)]
			cnt++
			m &= m - 1
		}
		return sum, cnt
	})
}

// vecCompressOffsets8 maps every 8-bit mask to lane offsets (0..7) for
// branchless selection compaction.
var (
	vecCompressOffsets8 [256][8]uint16
	vecCompressCount8   [256]uint8
)

func init() {
	for m := range 256 {
		k := 0
		for b := range 8 {
			if m&(1<<uint(b)) != 0 {
				vecCompressOffsets8[m][k] = uint16(b)
				k++
			}
		}
		vecCompressCount8[m] = uint8(k)
	}
}

func vecIsNull(nulls []uint64, absRow int) bool {
	return nulls != nil && (nulls[absRow>>6]>>(uint(absRow)&63))&1 != 0
}

func vecCmpOrdered[T int64 | float64 | uint32](op VecCmpOp, a, b T) bool {
	switch op {
	case VecCmpEQ:
		return a == b
	case VecCmpNE:
		return a != b
	case VecCmpLT:
		return a < b
	case VecCmpLE:
		return a <= b
	case VecCmpGT:
		return a > b
	case VecCmpGE:
		return a >= b
	default:
		return false
	}
}

func vecCmpI64(op VecCmpOp, a, b int64) bool { return vecCmpOrdered(op, a, b) }

func vecBoolU64(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

func vecEmitMask8(out []uint16, k, i int, m uint64) int {
	if m == 0 {
		return k
	}
	off := &vecCompressOffsets8[m]
	base := uint16(i)
	cnt := int(vecCompressCount8[m])
	for j := range cnt {
		out[k+j] = base + off[j]
	}
	return k + cnt
}

func vecFilterSelOrdered[T int64 | uint32](op VecCmpOp, col []T, nulls []uint64, offset int, target T, selIn, selOut []uint16) int {
	n := len(col)
	out := selOut[:cap(selOut)]
	k := 0
	if selIn != nil {
		for _, r := range selIn {
			if (nulls == nil || !vecIsNull(nulls, offset+int(r))) && vecCmpOrdered(op, col[r], target) {
				out[k] = r
				k++
			}
		}
		return k
	}
	if nulls == nil {
		i := 0
		for ; i+8 <= n; i += 8 {
			c := col[i : i+8]
			m := vecBoolU64(vecCmpOrdered(op, c[0], target)) | (vecBoolU64(vecCmpOrdered(op, c[1], target)) << 1) |
				(vecBoolU64(vecCmpOrdered(op, c[2], target)) << 2) | (vecBoolU64(vecCmpOrdered(op, c[3], target)) << 3) |
				(vecBoolU64(vecCmpOrdered(op, c[4], target)) << 4) | (vecBoolU64(vecCmpOrdered(op, c[5], target)) << 5) |
				(vecBoolU64(vecCmpOrdered(op, c[6], target)) << 6) | (vecBoolU64(vecCmpOrdered(op, c[7], target)) << 7)
			k = vecEmitMask8(out, k, i, m)
		}
		for ; i < n; i++ {
			if vecCmpOrdered(op, col[i], target) {
				out[k] = uint16(i)
				k++
			}
		}
		return k
	}
	for i := range n {
		if !vecIsNull(nulls, offset+i) && vecCmpOrdered(op, col[i], target) {
			out[k] = uint16(i)
			k++
		}
	}
	return k
}

func vecFilterCmpI64Sel(op VecCmpOp, col []int64, nulls []uint64, offset int, target int64, selIn, selOut []uint16) int {
	return vecFilterSelOrdered(op, col, nulls, offset, target, selIn, selOut)
}

func vecFilterDictEqU32Sel(col []uint32, nulls []uint64, offset int, target uint32, selIn, selOut []uint16) int {
	return vecFilterSelOrdered(VecCmpEQ, col, nulls, offset, target, selIn, selOut)
}
