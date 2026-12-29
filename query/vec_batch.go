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

// Clear zeroes the selection mask.
func (s *VecSelection) Clear() {
	clear(s.Mask[:])
	s.Count = 0
	s.HasIdx = false
}

// SetAll selects rows [0, n).
func (s *VecSelection) SetAll(n int) {
	if n < 0 {
		n = 0
	}
	if n > VecBatchSize {
		n = VecBatchSize
	}
	full := n >> 6
	for w := 0; w < full; w++ {
		s.Mask[w] = ^uint64(0)
	}
	if rem := uint(n & 63); rem > 0 {
		s.Mask[full] = (uint64(1) << rem) - 1
		full++
	}
	for w := full; w < VecMaskWords; w++ {
		s.Mask[w] = 0
	}
	s.Count = n
	s.HasIdx = false
}

// And intersects s with other bitmask word-by-word.
func (s *VecSelection) And(other *VecSelection) {
	for w := 0; w < VecMaskWords; w++ {
		s.Mask[w] &= other.Mask[w]
	}
	s.HasIdx = false
	s.Count = -1
}

// Or unions s with other bitmask word-by-word.
func (s *VecSelection) Or(other *VecSelection) {
	for w := 0; w < VecMaskWords; w++ {
		s.Mask[w] |= other.Mask[w]
	}
	s.HasIdx = false
	s.Count = -1
}

// Not inverts rows [0, n).
func (s *VecSelection) Not(n int) {
	if n < 0 {
		n = 0
	}
	if n > VecBatchSize {
		n = VecBatchSize
	}
	full := n >> 6
	for w := 0; w < full; w++ {
		s.Mask[w] = ^s.Mask[w]
	}
	if rem := uint(n & 63); rem > 0 {
		s.Mask[full] = (^s.Mask[full]) & ((uint64(1) << rem) - 1)
		full++
	}
	for w := full; w < VecMaskWords; w++ {
		s.Mask[w] = 0
	}
	s.HasIdx = false
	s.Count = -1
}

// PopCount returns the number of selected rows.
func (s *VecSelection) PopCount() int {
	c := 0
	for w := 0; w < VecMaskWords; w++ {
		c += bits.OnesCount64(s.Mask[w])
	}
	s.Count = c
	return c
}

// VecInt64Col is a strictly pointer-free 1,024-row int64 column vector.
type VecInt64Col struct {
	Vals  [VecBatchSize]int64
	Valid [VecMaskWords]uint64
	Len   int
}

// Reset clears the column length and validity bitmap.
func (c *VecInt64Col) Reset() {
	clear(c.Valid[:])
	c.Len = 0
}

// Append writes a non-null int64 value. Returns false when full.
func (c *VecInt64Col) Append(v int64) bool {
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
func (c *VecInt64Col) AppendNull() bool {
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
func (c *VecInt64Col) IsValid(i int) bool {
	return i >= 0 && i < c.Len && (c.Valid[i>>6]&(uint64(1)<<uint(i&63))) != 0
}

func vecValidAll(valid *[VecMaskWords]uint64, n int) bool {
	full := n >> 6
	for w := 0; w < full; w++ {
		if valid[w] != ^uint64(0) {
			return false
		}
	}
	if rem := uint(n & 63); rem > 0 {
		need := (uint64(1) << rem) - 1
		if valid[full]&need != need {
			return false
		}
	}
	return true
}

func vecApplyValidMask(out *VecSelection, valid *[VecMaskWords]uint64, n int) {
	full := n >> 6
	for w := 0; w < full; w++ {
		out.Mask[w] &= valid[w]
	}
	if rem := uint(n & 63); rem > 0 {
		out.Mask[full] &= valid[full] & ((uint64(1) << rem) - 1)
		full++
	}
	for w := full; w < VecMaskWords; w++ {
		out.Mask[w] = 0
	}
	out.HasIdx = false
	out.Count = -1
}

func vecAndValid(dst, a, b *[VecMaskWords]uint64) {
	for w := 0; w < VecMaskWords; w++ {
		dst[w] = a[w] & b[w]
	}
}

func (c *VecInt64Col) allValid() bool { return vecValidAll(&c.Valid, c.Len) }

// VecFloat64Col is a strictly pointer-free 1,024-row float64 column vector.
type VecFloat64Col struct {
	Vals  [VecBatchSize]float64
	Valid [VecMaskWords]uint64
	Len   int
}

// Reset clears the column length and validity bitmap.
func (c *VecFloat64Col) Reset() {
	clear(c.Valid[:])
	c.Len = 0
}

// Append writes a non-null float64 value. Returns false when full.
func (c *VecFloat64Col) Append(v float64) bool {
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
func (c *VecFloat64Col) AppendNull() bool {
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
func (c *VecFloat64Col) IsValid(i int) bool {
	return i >= 0 && i < c.Len && (c.Valid[i>>6]&(uint64(1)<<uint(i&63))) != 0
}

func (c *VecFloat64Col) allValid() bool { return vecValidAll(&c.Valid, c.Len) }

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
	c.Offsets[0] = 0
	c.DataLen = 0
	c.Len = 0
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
func (c *VecStringCol) At(i int) []byte {
	return c.Data[c.Offsets[i]:c.Offsets[i+1]]
}

// IsValid reports whether row i is non-null.
func (c *VecStringCol) IsValid(i int) bool {
	return i >= 0 && i < c.Len && (c.Valid[i>>6]&(uint64(1)<<uint(i&63))) != 0
}

// Add computes dst = a + b with NULL propagation.
func (dst *VecInt64Col) Add(a, b *VecInt64Col) {
	n := min(a.Len, b.Len)
	dst.Len = n
	vecAddInt64Impl(dst.Vals[:n], a.Vals[:n], b.Vals[:n])
	vecAndValid(&dst.Valid, &a.Valid, &b.Valid)
}

// Sub computes dst = a - b with NULL propagation.
func (dst *VecInt64Col) Sub(a, b *VecInt64Col) {
	n := min(a.Len, b.Len)
	dst.Len = n
	vecSubInt64Impl(dst.Vals[:n], a.Vals[:n], b.Vals[:n])
	vecAndValid(&dst.Valid, &a.Valid, &b.Valid)
}

// Mul computes dst = a * b with NULL propagation.
func (dst *VecInt64Col) Mul(a, b *VecInt64Col) {
	n := min(a.Len, b.Len)
	dst.Len = n
	vecMulInt64Scalar(dst.Vals[:n], a.Vals[:n], b.Vals[:n])
	vecAndValid(&dst.Valid, &a.Valid, &b.Valid)
}

// Div computes dst = a / b with NULL propagation and div-by-zero /
// MinInt64/-1 safety (clears validity bit instead of panicking).
func (dst *VecInt64Col) Div(a, b *VecInt64Col) {
	n := min(a.Len, b.Len)
	dst.Len = n
	vecAndValid(&dst.Valid, &a.Valid, &b.Valid)
	for i := 0; i < n; i++ {
		d := b.Vals[i]
		if d == 0 || (a.Vals[i] == math.MinInt64 && d == -1) {
			dst.Vals[i] = 0
			dst.Valid[i>>6] &^= uint64(1) << uint(i&63)
			continue
		}
		dst.Vals[i] = a.Vals[i] / d
	}
}

// Add computes dst = a + b with NULL propagation.
func (dst *VecFloat64Col) Add(a, b *VecFloat64Col) {
	n := min(a.Len, b.Len)
	dst.Len = n
	vecAddFloat64Impl(dst.Vals[:n], a.Vals[:n], b.Vals[:n])
	vecAndValid(&dst.Valid, &a.Valid, &b.Valid)
}

// Sub computes dst = a - b with NULL propagation.
func (dst *VecFloat64Col) Sub(a, b *VecFloat64Col) {
	n := min(a.Len, b.Len)
	dst.Len = n
	vecSubFloat64Impl(dst.Vals[:n], a.Vals[:n], b.Vals[:n])
	vecAndValid(&dst.Valid, &a.Valid, &b.Valid)
}

// Mul computes dst = a * b with NULL propagation.
func (dst *VecFloat64Col) Mul(a, b *VecFloat64Col) {
	n := min(a.Len, b.Len)
	dst.Len = n
	vecMulFloat64Impl(dst.Vals[:n], a.Vals[:n], b.Vals[:n])
	vecAndValid(&dst.Valid, &a.Valid, &b.Valid)
}

// Div computes dst = a / b with NULL propagation.
func (dst *VecFloat64Col) Div(a, b *VecFloat64Col) {
	n := min(a.Len, b.Len)
	dst.Len = n
	vecDivFloat64Impl(dst.Vals[:n], a.Vals[:n], b.Vals[:n])
	vecAndValid(&dst.Valid, &a.Valid, &b.Valid)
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
		vals := col.Vals[:n]
		for i := 0; i < n; i++ {
			v := vals[i]
			var ok bool
			switch op {
			case VecCmpEQ:
				ok = v == thresh
			case VecCmpNE:
				ok = v != thresh
			case VecCmpLT:
				ok = v < thresh
			case VecCmpLE:
				ok = v <= thresh
			case VecCmpGE:
				ok = v >= thresh
			}
			if ok {
				out.Mask[i>>6] |= uint64(1) << uint(i&63)
			}
		}
	}
	vecApplyValidMask(out, &col.Valid, n)
}

// FilterEq writes a validity-masked selection bitmask where col[i] == target.
func (col *VecStringCol) FilterEq(target []byte, out *VecSelection) {
	out.Clear()
	n := col.Len
	for i := 0; i < n; i++ {
		if (col.Valid[i>>6]&(uint64(1)<<uint(i&63))) != 0 && bytes.Equal(col.At(i), target) {
			out.Mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
	out.HasIdx = false
	out.Count = -1
}

func vecMaskWord(valid *[16]uint64, sel *VecSelection, w, words, n int) uint64 {
	m := valid[w]
	if sel != nil {
		m &= sel.Mask[w]
	}
	if w == words-1 {
		if rem := uint(n & 63); rem > 0 {
			m &= (uint64(1) << rem) - 1
		}
	}
	return m
}

// Sum sums non-null selected rows (or all non-null rows when sel == nil).
func (col *VecInt64Col) Sum(sel *VecSelection) (int64, int) {
	n := col.Len
	if n == 0 {
		return 0, 0
	}
	if sel == nil && col.allValid() {
		return vecSumInt64AllImpl(col.Vals[:n]), n
	}
	var sum int64
	cnt := 0
	words := (n + 63) >> 6
	for w := 0; w < words; w++ {
		m := vecMaskWord(&col.Valid, sel, w, words, n)
		if m == 0 {
			continue
		}
		base := w << 6
		if m == ^uint64(0) {
			sum += vecSumInt64AllImpl(col.Vals[base : base+64])
			cnt += 64
			continue
		}
		pc := bits.OnesCount64(m)
		cnt += pc
		if pc <= 8 {
			for m != 0 {
				sum += col.Vals[base+bits.TrailingZeros64(m)]
				m &= m - 1
			}
			continue
		}
		vals := col.Vals[base : base+64]
		var s0, s1, s2, s3 int64
		for i := 0; i < 64; i += 4 {
			s0 += vals[i] & -int64(m&1)
			s1 += vals[i+1] & -int64((m>>1)&1)
			s2 += vals[i+2] & -int64((m>>2)&1)
			s3 += vals[i+3] & -int64((m>>3)&1)
			m >>= 4
		}
		sum += s0 + s1 + s2 + s3
	}
	return sum, cnt
}

// Sum sums non-null selected rows (or all non-null rows when sel == nil).
func (col *VecFloat64Col) Sum(sel *VecSelection) (float64, int) {
	n := col.Len
	if n == 0 {
		return 0, 0
	}
	if sel == nil && col.allValid() {
		return vecSumFloat64AllImpl(col.Vals[:n]), n
	}
	var sum float64
	cnt := 0
	words := (n + 63) >> 6
	for w := 0; w < words; w++ {
		m := vecMaskWord(&col.Valid, sel, w, words, n)
		if m == 0 {
			continue
		}
		base := w << 6
		if m == ^uint64(0) {
			sum += vecSumFloat64AllImpl(col.Vals[base : base+64])
			cnt += 64
			continue
		}
		for m != 0 {
			sum += col.Vals[base+bits.TrailingZeros64(m)]
			cnt++
			m &= m - 1
		}
	}
	return sum, cnt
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

func vecCmpOrdered[T int64 | float64](op VecCmpOp, a, b T) bool {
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

func vecFilterCmpI64Sel(op VecCmpOp, col []int64, nulls []uint64, offset int, target int64, selIn, selOut []uint16) int {
	n := len(col)
	out := selOut[:cap(selOut)]
	k := 0
	if selIn != nil {
		if nulls == nil {
			for _, r := range selIn {
				if vecCmpI64(op, col[r], target) {
					out[k] = r
					k++
				}
			}
			return k
		}
		for _, r := range selIn {
			if !vecIsNull(nulls, offset+int(r)) && vecCmpI64(op, col[r], target) {
				out[k] = r
				k++
			}
		}
		return k
	}
	if nulls == nil {
		i := 0
		for ; i+8 <= n; i += 8 {
			m := vecBoolU64(vecCmpI64(op, col[i], target)) | (vecBoolU64(vecCmpI64(op, col[i+1], target)) << 1) |
				(vecBoolU64(vecCmpI64(op, col[i+2], target)) << 2) | (vecBoolU64(vecCmpI64(op, col[i+3], target)) << 3) |
				(vecBoolU64(vecCmpI64(op, col[i+4], target)) << 4) | (vecBoolU64(vecCmpI64(op, col[i+5], target)) << 5) |
				(vecBoolU64(vecCmpI64(op, col[i+6], target)) << 6) | (vecBoolU64(vecCmpI64(op, col[i+7], target)) << 7)
			k = vecEmitMask8(out, k, i, m)
		}
		for ; i < n; i++ {
			if vecCmpI64(op, col[i], target) {
				out[k] = uint16(i)
				k++
			}
		}
		return k
	}
	for i := range n {
		if !vecIsNull(nulls, offset+i) && vecCmpI64(op, col[i], target) {
			out[k] = uint16(i)
			k++
		}
	}
	return k
}

func vecFilterDictEqU32Sel(col []uint32, nulls []uint64, offset int, target uint32, selIn, selOut []uint16) int {
	n := len(col)
	out := selOut[:cap(selOut)]
	k := 0
	if selIn != nil {
		for _, r := range selIn {
			if (nulls == nil || !vecIsNull(nulls, offset+int(r))) && col[r] == target {
				out[k] = r
				k++
			}
		}
		return k
	}
	if nulls == nil {
		i := 0
		for ; i+8 <= n; i += 8 {
			m := vecBoolU64(col[i] == target) | (vecBoolU64(col[i+1] == target) << 1) |
				(vecBoolU64(col[i+2] == target) << 2) | (vecBoolU64(col[i+3] == target) << 3) |
				(vecBoolU64(col[i+4] == target) << 4) | (vecBoolU64(col[i+5] == target) << 5) |
				(vecBoolU64(col[i+6] == target) << 6) | (vecBoolU64(col[i+7] == target) << 7)
			k = vecEmitMask8(out, k, i, m)
		}
		for ; i < n; i++ {
			if col[i] == target {
				out[k] = uint16(i)
				k++
			}
		}
		return k
	}
	for i := range n {
		if !vecIsNull(nulls, offset+i) && col[i] == target {
			out[k] = uint16(i)
			k++
		}
	}
	return k
}
