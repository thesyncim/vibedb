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

func (c *VecInt64Col) allValid() bool {
	full := c.Len >> 6
	for w := 0; w < full; w++ {
		if c.Valid[w] != ^uint64(0) {
			return false
		}
	}
	if rem := uint(c.Len & 63); rem > 0 {
		need := (uint64(1) << rem) - 1
		if c.Valid[full]&need != need {
			return false
		}
	}
	return true
}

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

func (c *VecFloat64Col) allValid() bool {
	full := c.Len >> 6
	for w := 0; w < full; w++ {
		if c.Valid[w] != ^uint64(0) {
			return false
		}
	}
	if rem := uint(c.Len & 63); rem > 0 {
		need := (uint64(1) << rem) - 1
		if c.Valid[full]&need != need {
			return false
		}
	}
	return true
}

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

// VecAddInt64 computes dst = a + b with NULL propagation.
func VecAddInt64(dst, a, b *VecInt64Col) {
	n := min(a.Len, b.Len)
	dst.Len = n
	vecAddInt64Impl(dst.Vals[:n], a.Vals[:n], b.Vals[:n])
	for w := 0; w < VecMaskWords; w++ {
		dst.Valid[w] = a.Valid[w] & b.Valid[w]
	}
}

// VecSubInt64 computes dst = a - b with NULL propagation.
func VecSubInt64(dst, a, b *VecInt64Col) {
	n := min(a.Len, b.Len)
	dst.Len = n
	vecSubInt64Impl(dst.Vals[:n], a.Vals[:n], b.Vals[:n])
	for w := 0; w < VecMaskWords; w++ {
		dst.Valid[w] = a.Valid[w] & b.Valid[w]
	}
}

// VecMulInt64 computes dst = a * b with NULL propagation.
func VecMulInt64(dst, a, b *VecInt64Col) {
	n := min(a.Len, b.Len)
	dst.Len = n
	vecMulInt64Scalar(dst.Vals[:n], a.Vals[:n], b.Vals[:n])
	for w := 0; w < VecMaskWords; w++ {
		dst.Valid[w] = a.Valid[w] & b.Valid[w]
	}
}

// VecDivInt64 computes dst = a / b with NULL propagation and div-by-zero /
// MinInt64/-1 safety (clears validity bit instead of panicking).
func VecDivInt64(dst, a, b *VecInt64Col) {
	n := min(a.Len, b.Len)
	dst.Len = n
	for w := 0; w < VecMaskWords; w++ {
		dst.Valid[w] = a.Valid[w] & b.Valid[w]
	}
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

// VecAddFloat64 computes dst = a + b with NULL propagation.
func VecAddFloat64(dst, a, b *VecFloat64Col) {
	n := min(a.Len, b.Len)
	dst.Len = n
	vecAddFloat64Impl(dst.Vals[:n], a.Vals[:n], b.Vals[:n])
	for w := 0; w < VecMaskWords; w++ {
		dst.Valid[w] = a.Valid[w] & b.Valid[w]
	}
}

// VecSubFloat64 computes dst = a - b with NULL propagation.
func VecSubFloat64(dst, a, b *VecFloat64Col) {
	n := min(a.Len, b.Len)
	dst.Len = n
	vecSubFloat64Impl(dst.Vals[:n], a.Vals[:n], b.Vals[:n])
	for w := 0; w < VecMaskWords; w++ {
		dst.Valid[w] = a.Valid[w] & b.Valid[w]
	}
}

// VecMulFloat64 computes dst = a * b with NULL propagation.
func VecMulFloat64(dst, a, b *VecFloat64Col) {
	n := min(a.Len, b.Len)
	dst.Len = n
	vecMulFloat64Impl(dst.Vals[:n], a.Vals[:n], b.Vals[:n])
	for w := 0; w < VecMaskWords; w++ {
		dst.Valid[w] = a.Valid[w] & b.Valid[w]
	}
}

// VecDivFloat64 computes dst = a / b with NULL propagation.
func VecDivFloat64(dst, a, b *VecFloat64Col) {
	n := min(a.Len, b.Len)
	dst.Len = n
	vecDivFloat64Impl(dst.Vals[:n], a.Vals[:n], b.Vals[:n])
	for w := 0; w < VecMaskWords; w++ {
		dst.Valid[w] = a.Valid[w] & b.Valid[w]
	}
}

// VecFilterInt64 writes a validity-masked selection bitmask for col <op> thresh.
func VecFilterInt64(col *VecInt64Col, op VecCmpOp, thresh int64, out *VecSelection) {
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
	full := n >> 6
	for w := 0; w < full; w++ {
		out.Mask[w] &= col.Valid[w]
	}
	if rem := uint(n & 63); rem > 0 {
		out.Mask[full] &= col.Valid[full] & ((uint64(1) << rem) - 1)
		full++
	}
	for w := full; w < VecMaskWords; w++ {
		out.Mask[w] = 0
	}
	out.HasIdx = false
	out.Count = -1
}

// VecFilterFloat64 writes a validity-masked selection bitmask for col <op> thresh.
func VecFilterFloat64(col *VecFloat64Col, op VecCmpOp, thresh float64, out *VecSelection) {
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
	full := n >> 6
	for w := 0; w < full; w++ {
		out.Mask[w] &= col.Valid[w]
	}
	if rem := uint(n & 63); rem > 0 {
		out.Mask[full] &= col.Valid[full] & ((uint64(1) << rem) - 1)
		full++
	}
	for w := full; w < VecMaskWords; w++ {
		out.Mask[w] = 0
	}
	out.HasIdx = false
	out.Count = -1
}

// VecFilterStringEq writes a validity-masked selection bitmask where col[i] == target.
func VecFilterStringEq(col *VecStringCol, target []byte, out *VecSelection) {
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

// VecSumInt64 sums non-null selected rows (or all non-null rows when sel == nil).
func VecSumInt64(col *VecInt64Col, sel *VecSelection) (int64, int) {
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
		m := col.Valid[w]
		if sel != nil {
			m &= sel.Mask[w]
		}
		if w == words-1 {
			if rem := uint(n & 63); rem > 0 {
				m &= (uint64(1) << rem) - 1
			}
		}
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
				tz := bits.TrailingZeros64(m)
				sum += col.Vals[base+tz]
				m &= m - 1
			}
			continue
		}
		// Branchless 4-way masked accumulation for dense/medium bitmasks.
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

// VecSumFloat64 sums non-null selected rows (or all non-null rows when sel == nil).
func VecSumFloat64(col *VecFloat64Col, sel *VecSelection) (float64, int) {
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
		m := col.Valid[w]
		if sel != nil {
			m &= sel.Mask[w]
		}
		if w == words-1 {
			if rem := uint(n & 63); rem > 0 {
				m &= (uint64(1) << rem) - 1
			}
		}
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
			tz := bits.TrailingZeros64(m)
			sum += col.Vals[base+tz]
			cnt++
			m &= m - 1
		}
	}
	return sum, cnt
}

func vecHashInt64(k int64) uint32 {
	return uint32((uint64(k) * 11400714819323198485) >> (64 - 11))
}

// VecHashAgg is a fixed-capacity, strictly pointer-free open-addressed hash
// aggregator supporting vectorized GROUP BY int64 key SUM/COUNT with 0 allocs.
type VecHashAgg struct {
	Keys   [VecAggCap]int64
	Sums   [VecAggCap]int64
	Counts [VecAggCap]uint64
	Used   [vecAggWords]uint64
	Len    int
}

// Reset empties the hash aggregate table while keeping it pointer-free.
func (h *VecHashAgg) Reset() {
	clear(h.Used[:])
	h.Len = 0
}

// AddSum accumulates non-null (key, val) pairs (filtered by sel if non-nil).
// Returns false if the table reaches full capacity.
func (h *VecHashAgg) AddSum(keys, vals *VecInt64Col, sel *VecSelection) bool {
	n := min(keys.Len, vals.Len)
	words := (n + 63) >> 6
	for w := 0; w < words; w++ {
		m := keys.Valid[w] & vals.Valid[w]
		if sel != nil {
			m &= sel.Mask[w]
		}
		if w == words-1 {
			if rem := uint(n & 63); rem > 0 {
				m &= (uint64(1) << rem) - 1
			}
		}
		base := w << 6
		for m != 0 {
			tz := bits.TrailingZeros64(m)
			idx := base + tz
			k := keys.Vals[idx]
			v := vals.Vals[idx]
			slot := vecHashInt64(k)
			found := false
			for probe := 0; probe < VecAggCap; probe++ {
				sw := slot >> 6
				sb := uint64(1) << (slot & 63)
				if h.Used[sw]&sb == 0 {
					h.Used[sw] |= sb
					h.Keys[slot] = k
					h.Sums[slot] = v
					h.Counts[slot] = 1
					h.Len++
					found = true
					break
				}
				if h.Keys[slot] == k {
					h.Sums[slot] += v
					h.Counts[slot]++
					found = true
					break
				}
				slot = (slot + 1) & vecAggMask
			}
			if !found {
				return false
			}
			m &= m - 1
		}
	}
	return true
}

// Lookup retrieves the accumulated (sum, count) for key.
func (h *VecHashAgg) Lookup(key int64) (int64, uint64, bool) {
	slot := vecHashInt64(key)
	for probe := 0; probe < VecAggCap; probe++ {
		sw := slot >> 6
		sb := uint64(1) << (slot & 63)
		if h.Used[sw]&sb == 0 {
			return 0, 0, false
		}
		if h.Keys[slot] == key {
			return h.Sums[slot], h.Counts[slot], true
		}
		slot = (slot + 1) & vecAggMask
	}
	return 0, 0, false
}

// VecHashProbe is a fixed-capacity, strictly pointer-free open-addressed hash
// probe table for vectorized equi-join probing.
type VecHashProbe struct {
	Keys   [VecAggCap]int64
	RowIDs [VecAggCap]uint32
	Used   [vecAggWords]uint64
	Len    int
}

// Reset clears the probe table.
func (p *VecHashProbe) Reset() {
	clear(p.Used[:])
	p.Len = 0
}

// Build populates the probe table from non-null unique keys in keyCol.
// Returns false if the table reaches full capacity.
func (p *VecHashProbe) Build(keyCol *VecInt64Col) bool {
	n := keyCol.Len
	words := (n + 63) >> 6
	for w := 0; w < words; w++ {
		m := keyCol.Valid[w]
		if w == words-1 {
			if rem := uint(n & 63); rem > 0 {
				m &= (uint64(1) << rem) - 1
			}
		}
		base := w << 6
		for m != 0 {
			tz := bits.TrailingZeros64(m)
			row := base + tz
			k := keyCol.Vals[row]
			slot := vecHashInt64(k)
			inserted := false
			for probe := 0; probe < VecAggCap; probe++ {
				sw := slot >> 6
				sb := uint64(1) << (slot & 63)
				if p.Used[sw]&sb == 0 {
					p.Used[sw] |= sb
					p.Keys[slot] = k
					p.RowIDs[slot] = uint32(row)
					p.Len++
					inserted = true
					break
				}
				slot = (slot + 1) & vecAggMask
			}
			if !inserted {
				return false
			}
			m &= m - 1
		}
	}
	return true
}

// Probe looks up every non-null key in probeKeys, setting out.Mask and writing
// matched build rowIDs (or -1) into matchRows. Returns match count.
func (p *VecHashProbe) Probe(probeKeys *VecInt64Col, out *VecSelection, matchRows *[VecBatchSize]int32) int {
	out.Clear()
	n := probeKeys.Len
	hits := 0
	words := (n + 63) >> 6
	for w := 0; w < words; w++ {
		m := probeKeys.Valid[w]
		if w == words-1 {
			if rem := uint(n & 63); rem > 0 {
				m &= (uint64(1) << rem) - 1
			}
		}
		base := w << 6
		for m != 0 {
			tz := bits.TrailingZeros64(m)
			row := base + tz
			k := probeKeys.Vals[row]
			matched := int32(-1)
			slot := vecHashInt64(k)
			for probe := 0; probe < VecAggCap; probe++ {
				sw := slot >> 6
				sb := uint64(1) << (slot & 63)
				if p.Used[sw]&sb == 0 {
					break
				}
				if p.Keys[slot] == k {
					matched = int32(p.RowIDs[slot])
					out.Mask[w] |= uint64(1) << uint(tz)
					hits++
					break
				}
				slot = (slot + 1) & vecAggMask
			}
			if matchRows != nil {
				matchRows[row] = matched
			}
			m &= m - 1
		}
	}
	out.Count = hits
	out.HasIdx = false
	return hits
}

// --- Pure scalar reference kernels (shared fallback & parity reference) ---

func vecAddInt64Scalar(dst, a, b []int64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = a[i] + b[i]
		dst[i+1] = a[i+1] + b[i+1]
		dst[i+2] = a[i+2] + b[i+2]
		dst[i+3] = a[i+3] + b[i+3]
	}
	for ; i < n; i++ {
		dst[i] = a[i] + b[i]
	}
}

func vecSubInt64Scalar(dst, a, b []int64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = a[i] - b[i]
		dst[i+1] = a[i+1] - b[i+1]
		dst[i+2] = a[i+2] - b[i+2]
		dst[i+3] = a[i+3] - b[i+3]
	}
	for ; i < n; i++ {
		dst[i] = a[i] - b[i]
	}
}

func vecMulInt64Scalar(dst, a, b []int64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = a[i] * b[i]
		dst[i+1] = a[i+1] * b[i+1]
		dst[i+2] = a[i+2] * b[i+2]
		dst[i+3] = a[i+3] * b[i+3]
	}
	for ; i < n; i++ {
		dst[i] = a[i] * b[i]
	}
}

func vecAddFloat64Scalar(dst, a, b []float64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = a[i] + b[i]
		dst[i+1] = a[i+1] + b[i+1]
		dst[i+2] = a[i+2] + b[i+2]
		dst[i+3] = a[i+3] + b[i+3]
	}
	for ; i < n; i++ {
		dst[i] = a[i] + b[i]
	}
}

func vecSubFloat64Scalar(dst, a, b []float64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = a[i] - b[i]
		dst[i+1] = a[i+1] - b[i+1]
		dst[i+2] = a[i+2] - b[i+2]
		dst[i+3] = a[i+3] - b[i+3]
	}
	for ; i < n; i++ {
		dst[i] = a[i] - b[i]
	}
}

func vecMulFloat64Scalar(dst, a, b []float64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = a[i] * b[i]
		dst[i+1] = a[i+1] * b[i+1]
		dst[i+2] = a[i+2] * b[i+2]
		dst[i+3] = a[i+3] * b[i+3]
	}
	for ; i < n; i++ {
		dst[i] = a[i] * b[i]
	}
}

func vecDivFloat64Scalar(dst, a, b []float64) {
	n := len(a)
	dst, a, b = dst[:n], a[:n], b[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		dst[i] = a[i] / b[i]
		dst[i+1] = a[i+1] / b[i+1]
		dst[i+2] = a[i+2] / b[i+2]
		dst[i+3] = a[i+3] / b[i+3]
	}
	for ; i < n; i++ {
		dst[i] = a[i] / b[i]
	}
}

func vecFilterInt64GTScalar(vals []int64, thresh int64, mask *[VecMaskWords]uint64) {
	n := len(vals)
	fullWords := n >> 6
	for w := 0; w < fullWords; w++ {
		chunk := vals[w<<6 : (w<<6)+64]
		var m uint64
		for k := 0; k < 64; k += 8 {
			c := chunk[k : k+8]
			b := vecBoolU64(c[0] > thresh) |
				(vecBoolU64(c[1] > thresh) << 1) |
				(vecBoolU64(c[2] > thresh) << 2) |
				(vecBoolU64(c[3] > thresh) << 3) |
				(vecBoolU64(c[4] > thresh) << 4) |
				(vecBoolU64(c[5] > thresh) << 5) |
				(vecBoolU64(c[6] > thresh) << 6) |
				(vecBoolU64(c[7] > thresh) << 7)
			m |= b << uint(k)
		}
		mask[w] = m
	}
	for i := fullWords << 6; i < n; i++ {
		if vals[i] > thresh {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
}

func vecFilterInt64EQScalar(vals []int64, thresh int64, mask *[VecMaskWords]uint64) {
	n := len(vals)
	fullWords := n >> 6
	for w := 0; w < fullWords; w++ {
		chunk := vals[w<<6 : (w<<6)+64]
		var m uint64
		for k := 0; k < 64; k += 8 {
			c := chunk[k : k+8]
			b := vecBoolU64(c[0] == thresh) |
				(vecBoolU64(c[1] == thresh) << 1) |
				(vecBoolU64(c[2] == thresh) << 2) |
				(vecBoolU64(c[3] == thresh) << 3) |
				(vecBoolU64(c[4] == thresh) << 4) |
				(vecBoolU64(c[5] == thresh) << 5) |
				(vecBoolU64(c[6] == thresh) << 6) |
				(vecBoolU64(c[7] == thresh) << 7)
			m |= b << uint(k)
		}
		mask[w] = m
	}
	for i := fullWords << 6; i < n; i++ {
		if vals[i] == thresh {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
}

func vecFilterInt64LTScalar(vals []int64, thresh int64, mask *[VecMaskWords]uint64) {
	n := len(vals)
	fullWords := n >> 6
	for w := 0; w < fullWords; w++ {
		chunk := vals[w<<6 : (w<<6)+64]
		var m uint64
		for k := 0; k < 64; k += 8 {
			c := chunk[k : k+8]
			b := vecBoolU64(c[0] < thresh) |
				(vecBoolU64(c[1] < thresh) << 1) |
				(vecBoolU64(c[2] < thresh) << 2) |
				(vecBoolU64(c[3] < thresh) << 3) |
				(vecBoolU64(c[4] < thresh) << 4) |
				(vecBoolU64(c[5] < thresh) << 5) |
				(vecBoolU64(c[6] < thresh) << 6) |
				(vecBoolU64(c[7] < thresh) << 7)
			m |= b << uint(k)
		}
		mask[w] = m
	}
	for i := fullWords << 6; i < n; i++ {
		if vals[i] < thresh {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
}

func vecFilterFloat64GTScalar(vals []float64, thresh float64, mask *[VecMaskWords]uint64) {
	n := len(vals)
	fullWords := n >> 6
	for w := 0; w < fullWords; w++ {
		chunk := vals[w<<6 : (w<<6)+64]
		var m uint64
		for k := 0; k < 64; k += 8 {
			c := chunk[k : k+8]
			b := vecBoolU64(c[0] > thresh) |
				(vecBoolU64(c[1] > thresh) << 1) |
				(vecBoolU64(c[2] > thresh) << 2) |
				(vecBoolU64(c[3] > thresh) << 3) |
				(vecBoolU64(c[4] > thresh) << 4) |
				(vecBoolU64(c[5] > thresh) << 5) |
				(vecBoolU64(c[6] > thresh) << 6) |
				(vecBoolU64(c[7] > thresh) << 7)
			m |= b << uint(k)
		}
		mask[w] = m
	}
	for i := fullWords << 6; i < n; i++ {
		if vals[i] > thresh {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
}

func vecSumInt64AllScalar(vals []int64) int64 {
	n := len(vals)
	var s0, s1, s2, s3 int64
	i := 0
	for ; i+4 <= n; i += 4 {
		s0 += vals[i]
		s1 += vals[i+1]
		s2 += vals[i+2]
		s3 += vals[i+3]
	}
	s := (s0 + s1) + (s2 + s3)
	for ; i < n; i++ {
		s += vals[i]
	}
	return s
}

func vecSumFloat64AllScalar(vals []float64) float64 {
	n := len(vals)
	var s0, s1, s2, s3 float64
	i := 0
	for ; i+4 <= n; i += 4 {
		s0 += vals[i]
		s1 += vals[i+1]
		s2 += vals[i+2]
		s3 += vals[i+3]
	}
	s := (s0 + s1) + (s2 + s3)
	for ; i < n; i++ {
		s += vals[i]
	}
	return s
}
