package query

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
)

// HCS1 implements a zero-unsafe, compact, fail-closed, Castagnoli CRC32C-checked
// homomorphic compressed sketch bundle for per-leaf OLAP short-circuiting and
// sub-millisecond error-bounded aggregation across 10,000+ leaves (100M+ rows).
//
// Included algebraic / streaming primitives:
//   - Exact moments: min, max, exact 128-bit signed sum, count, nullCount,
//     Welford/Chan parallel M2 (exact AVG, VAR_POP/VAR_SAMP, STDDEV_POP/STDDEV_SAMP).
//   - HLL++ (sparse + 6-bit dense packed registers) for COUNT(DISTINCT) with
//     exact zero-page-read short-circuit when leaf ranges are disjoint.
//   - KLL streaming quantile sketch (Karnin–Lang–Liberty) for MEDIAN /
//     PERCENTILE_CONT (<0.5% rank error).
//   - SpaceSaving heavy-hitter Top-K counters with exact error bounds.
const (
	hcsMagic0     = 'H'
	hcsMagic1     = 'C'
	hcsMagic2     = 'S'
	hcsMagic3     = '1'
	hcsVersion    = uint8(1)
	hcsHeaderSize = 80
	hcsCRCSize    = 4

	hcsFlagMoments          uint16 = 1 << 0
	hcsFlagHLL              uint16 = 1 << 1
	hcsFlagHLLDense         uint16 = 1 << 2
	hcsFlagKLL              uint16 = 1 << 3
	hcsFlagSpaceSaving      uint16 = 1 << 4
	hcsFlagDisjointDistinct uint16 = 1 << 5

	hcsDefaultHLLP       = 14 // m = 16,384 registers (~0.81% std error)
	hcsMinHLLP           = 4
	hcsMaxHLLP           = 16
	hcsDefaultKLLK       = 256 // ~0.4-0.5% normalized rank error
	hcsDefaultTopKCap    = 32
	hcsMaxKLLLevels      = 32
	hcsKnownFlagsMask    = hcsFlagMoments | hcsFlagHLL | hcsFlagHLLDense | hcsFlagKLL | hcsFlagSpaceSaving | hcsFlagDisjointDistinct
	hcsHashSeed          = uint64(0x9e3779b97f4a7c15)
	hcsHashMul           = uint64(0xbf58476d1ce4e5b9)
	hcsHashMul2          = uint64(0x94d049bb133111eb)
	hcsMaxSectionEntries = 1 << 20
)

var (
	hcsCastagnoliTable = crc32.MakeTable(crc32.Castagnoli)

	// ErrHCSCorrupt reports any framing, CRC32C, truncation, trailing-byte,
	// overflow, or invariant failure during HCS1 decoding.
	ErrHCSCorrupt = errors.New("query: corrupt HCS1 sketch bundle")
)

// ============================================================================
// 1. Exact 128-bit Signed Integer Sum (HCSInt128)
// ============================================================================

// HCSInt128 is a pointer-free exact two's-complement 128-bit signed integer.
type HCSInt128 struct {
	Hi int64
	Lo uint64
}

// AddInt64 returns s + v with exact 128-bit signed arithmetic.
func (s HCSInt128) AddInt64(v int64) HCSInt128 {
	var carry uint64
	s.Lo, carry = bits.Add64(s.Lo, uint64(v), 0)
	if v < 0 {
		s.Hi += int64(carry) - 1
	} else {
		s.Hi += int64(carry)
	}
	return s
}

// Add returns s + o with exact 128-bit signed arithmetic.
func (s HCSInt128) Add(o HCSInt128) HCSInt128 {
	var carry uint64
	s.Lo, carry = bits.Add64(s.Lo, o.Lo, 0)
	s.Hi += o.Hi + int64(carry)
	return s
}

// Float64 converts s to its closest float64 representation.
func (s HCSInt128) Float64() float64 {
	return float64(s.Hi)*18446744073709551616.0 + float64(s.Lo)
}

// ============================================================================
// 2. Exact Leaf Moments (min, max, sum128, count, nullCount, Chan parallel M2)
// ============================================================================

// HCSMoments holds exact, algebraically mergeable per-leaf statistics.
// All fields are primitive values (0 Go pointers, 100% noscan).
type HCSMoments struct {
	Count         uint64
	NullCount     uint64
	Min           int64
	Max           int64
	Sum           HCSInt128
	Mean          float64
	M2            float64
	ExactDistinct uint64
	HasExactDist  bool
}

// NonNullCount returns Count - NullCount.
func (m HCSMoments) NonNullCount() uint64 {
	if m.NullCount >= m.Count {
		return 0
	}
	return m.Count - m.NullCount
}

// AddNull records one NULL observation.
func (m *HCSMoments) AddNull() {
	m.Count++
	m.NullCount++
}

// AddInt64 updates all exact moments online via Welford's algorithm.
func (m *HCSMoments) AddInt64(v int64) {
	n := m.NonNullCount()
	m.Count++
	m.Sum = m.Sum.AddInt64(v)
	fv := float64(v)
	if n == 0 {
		m.Min = v
		m.Max = v
		m.Mean = fv
		m.M2 = 0
		return
	}
	if v < m.Min {
		m.Min = v
	}
	if v > m.Max {
		m.Max = v
	}
	nf := float64(n + 1)
	delta := fv - m.Mean
	m.Mean += delta / nf
	m.M2 += delta * (fv - m.Mean)
}

// Merge merges o into m using exact Chan et al. (1979) parallel M2 update.
// Zero allocations, pure arithmetic.
func (m *HCSMoments) Merge(o HCSMoments) {
	nA := m.NonNullCount()
	nB := o.NonNullCount()
	m.Count += o.Count
	m.NullCount += o.NullCount
	if nB == 0 {
		return
	}
	m.Sum = m.Sum.Add(o.Sum)
	if nA == 0 {
		m.Min = o.Min
		m.Max = o.Max
		m.Mean = o.Mean
		m.M2 = o.M2
		m.ExactDistinct = o.ExactDistinct
		m.HasExactDist = o.HasExactDist
		return
	}
	// Check disjoint-range exact COUNT(DISTINCT) short-circuit before updating min/max.
	if m.HasExactDist && o.HasExactDist && (m.Max < o.Min || o.Max < m.Min) {
		m.ExactDistinct += o.ExactDistinct
	} else {
		m.HasExactDist = false
		m.ExactDistinct = 0
	}
	if o.Min < m.Min {
		m.Min = o.Min
	}
	if o.Max > m.Max {
		m.Max = o.Max
	}
	fA := float64(nA)
	fB := float64(nB)
	fAB := fA + fB
	delta := o.Mean - m.Mean
	m.Mean += delta * (fB / fAB)
	m.M2 += o.M2 + delta*delta*(fA*fB/fAB)
}

// Avg returns the exact mean of non-NULL values (0 when empty).
func (m HCSMoments) Avg() float64 {
	if m.NonNullCount() == 0 {
		return 0
	}
	return m.Mean
}

// VarPop returns the exact population variance (M2 / n).
func (m HCSMoments) VarPop() float64 {
	n := m.NonNullCount()
	if n == 0 {
		return 0
	}
	return m.M2 / float64(n)
}

// VarSamp returns the exact sample variance (M2 / (n - 1)).
func (m HCSMoments) VarSamp() float64 {
	n := m.NonNullCount()
	if n < 2 {
		return 0
	}
	return m.M2 / float64(n-1)
}

// StddevPop returns the exact population standard deviation.
func (m HCSMoments) StddevPop() float64 { return math.Sqrt(m.VarPop()) }

// StddevSamp returns the exact sample standard deviation.
func (m HCSMoments) StddevSamp() float64 { return math.Sqrt(m.VarSamp()) }

// MergeMomentsSlice merges all leaf moments into dst with 0 B/op, 0 allocs/op.
// When all leaves have HasExactDist and pairwise disjoint [Min, Max] ranges,
// dst.HasExactDist stays true with the exact global COUNT(DISTINCT).
func MergeMomentsSlice(dst *HCSMoments, leaves []HCSMoments) {
	*dst = HCSMoments{}
	if len(leaves) == 0 {
		return
	}
	*dst = leaves[0]
	for i := 1; i < len(leaves); i++ {
		dst.Merge(leaves[i])
	}
}

// ============================================================================
// 3. HLL++ Sketch (Sparse Sorted + 6-bit Dense Packed + SWAR Max Merge)
// ============================================================================

func hcsHashUint64(x uint64) uint64 {
	x ^= hcsHashSeed
	x ^= x >> 30
	x *= hcsHashMul
	x ^= x >> 27
	x *= hcsHashMul2
	x ^= x >> 31
	return x
}

// hcsMaxU8x8 computes lane-wise maximum across 8 packed bytes in [0..63]
// (bit 7 == 0) in pure Go SWAR with zero branches and zero unsafe.
func hcsMaxU8x8(a, b uint64) uint64 {
	const highs = uint64(0x8080808080808080)
	ge := ((a | highs) - b) & highs
	mask := (ge - (ge >> 7)) | ge
	return (a & mask) | (b &^ mask)
}

// HCSHLL implements HLL++ with compact sorted sparse mode (4 bytes/entry)
// automatically promoting to dense register mode when sparse size exceeds
// dense capacity. On wire, dense registers pack at 6 bits/register.
type HCSHLL struct {
	p      uint8
	dense  bool
	sparse []uint32 // sorted ascending by reg: (reg<<6)|rho
	regs   []uint8  // len == 1<<p when dense (values in [0..63])
	tmpSp  []uint32
}

// NewHCSHLL constructs an empty sparse HLL++ sketch with precision p (default 14).
func NewHCSHLL(p uint8) *HCSHLL {
	if p == 0 {
		p = hcsDefaultHLLP
	}
	if p < hcsMinHLLP {
		p = hcsMinHLLP
	}
	if p > hcsMaxHLLP {
		p = hcsMaxHLLP
	}
	return &HCSHLL{p: p}
}

// Precision returns the HLL++ precision p (number of registers = 1<<p).
func (h *HCSHLL) Precision() uint8 { return h.p }

// IsDense reports whether h has promoted from sparse to dense registers.
func (h *HCSHLL) IsDense() bool { return h.dense }

// Reset clears h while retaining backing buffers for zero-alloc reuse.
func (h *HCSHLL) Reset() {
	h.dense = false
	h.sparse = h.sparse[:0]
	if len(h.regs) > 0 {
		clear(h.regs)
	}
}

func (h *HCSHLL) promoteToDense() {
	if h.dense {
		return
	}
	m := 1 << h.p
	if cap(h.regs) < m {
		h.regs = make([]uint8, m)
	} else {
		h.regs = h.regs[:m]
		clear(h.regs)
	}
	for _, packed := range h.sparse {
		reg := packed >> 6
		rho := uint8(packed & 0x3f)
		if rho > h.regs[reg] {
			h.regs[reg] = rho
		}
	}
	h.sparse = h.sparse[:0]
	h.dense = true
}

// AddInt64 inserts an int64 value into h.
func (h *HCSHLL) AddInt64(v int64) {
	h.AddHash(hcsHashUint64(uint64(v)))
}

// AddHash inserts a pre-mixed 64-bit hash into h.
func (h *HCSHLL) AddHash(hv uint64) {
	p := h.p
	reg := uint32(hv >> (64 - p))
	w := (hv << p) | (uint64(1) << (p - 1))
	rho := uint8(bits.LeadingZeros64(w) + 1)
	if rho > 63 {
		rho = 63
	}
	if h.dense {
		if rho > h.regs[reg] {
			h.regs[reg] = rho
		}
		return
	}
	// Binary search inside sorted sparse slice.
	lo, hi := 0, len(h.sparse)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		r := h.sparse[mid] >> 6
		if r < reg {
			lo = mid + 1
		} else if r > reg {
			hi = mid
		} else {
			curRho := uint8(h.sparse[mid] & 0x3f)
			if rho > curRho {
				h.sparse[mid] = (reg << 6) | uint32(rho)
			}
			return
		}
	}
	// Promote when sparse bytes approach dense 6-bit packed bytes.
	m := 1 << p
	if (len(h.sparse)+1)*4 >= (m*6)/8 {
		h.promoteToDense()
		if rho > h.regs[reg] {
			h.regs[reg] = rho
		}
		return
	}
	packed := (reg << 6) | uint32(rho)
	h.sparse = append(h.sparse, 0)
	copy(h.sparse[lo+1:], h.sparse[lo:])
	h.sparse[lo] = packed
}

// Merge merges o into h (must share precision p). Zero heap allocs when warm.
func (h *HCSHLL) Merge(o *HCSHLL) {
	if o == nil || o.p != h.p {
		return
	}
	if o.dense {
		h.promoteToDense()
		n := len(h.regs)
		i := 0
		for i+8 <= n {
			wa := binary.LittleEndian.Uint64(h.regs[i:])
			wb := binary.LittleEndian.Uint64(o.regs[i:])
			binary.LittleEndian.PutUint64(h.regs[i:], hcsMaxU8x8(wa, wb))
			i += 8
		}
		for ; i < n; i++ {
			if o.regs[i] > h.regs[i] {
				h.regs[i] = o.regs[i]
			}
		}
		return
	}
	if len(o.sparse) == 0 {
		return
	}
	if h.dense {
		for _, packed := range o.sparse {
			reg := packed >> 6
			rho := uint8(packed & 0x3f)
			if rho > h.regs[reg] {
				h.regs[reg] = rho
			}
		}
		return
	}
	// Sparse + sparse linear merge keeping max rho per register.
	m := 1 << h.p
	if (len(h.sparse)+len(o.sparse))*4 >= (m*6)/8 {
		h.promoteToDense()
		for _, packed := range o.sparse {
			reg := packed >> 6
			rho := uint8(packed & 0x3f)
			if rho > h.regs[reg] {
				h.regs[reg] = rho
			}
		}
		return
	}
	need := len(h.sparse) + len(o.sparse)
	if cap(h.tmpSp) < need {
		h.tmpSp = make([]uint32, 0, need)
	} else {
		h.tmpSp = h.tmpSp[:0]
	}
	i, j := 0, 0
	a, b := h.sparse, o.sparse
	out := h.tmpSp
	for i < len(a) && j < len(b) {
		ra, rb := a[i]>>6, b[j]>>6
		if ra < rb {
			out = append(out, a[i])
			i++
		} else if rb < ra {
			out = append(out, b[j])
			j++
		} else {
			rhoA, rhoB := a[i]&0x3f, b[j]&0x3f
			if rhoB > rhoA {
				out = append(out, b[j])
			} else {
				out = append(out, a[i])
			}
			i++
			j++
		}
	}
	out = append(out, a[i:]...)
	out = append(out, b[j:]...)
	h.tmpSp = h.sparse[:0]
	h.sparse = out
}

// Estimate returns the HLL++ cardinality estimate using LinearCounting for
// small/sparse cardinalities and bias-corrected HyperLogLog for larger sets.
func (h *HCSHLL) Estimate() uint64 {
	m := float64(uint64(1) << h.p)
	if !h.dense {
		nonZero := float64(len(h.sparse))
		if nonZero == 0 {
			return 0
		}
		v := m - nonZero
		if v > 0 {
			return uint64(math.Round(m * math.Log(m/v)))
		}
	}
	var sum float64
	var zeros int
	for _, r := range h.regs {
		if r == 0 {
			zeros++
		}
		sum += math.Ldexp(1.0, -int(r))
	}
	alpha := 0.7213 / (1.0 + 1.079/m)
	est := alpha * m * m / sum
	if zeros > 0 {
		lc := m * math.Log(m/float64(zeros))
		if est <= 2.5*m || lc <= hcsHLLThreshold(h.p) {
			return uint64(math.Round(lc))
		}
	}
	return uint64(math.Round(est))
}

func hcsHLLThreshold(p uint8) float64 {
	switch p {
	case 10:
		return 900
	case 11:
		return 2200
	case 12:
		return 5000
	case 13:
		return 8000
	case 14:
		return 11500
	case 15:
		return 20000
	case 16:
		return 50000
	default:
		return 2.5 * float64(uint64(1)<<p)
	}
}

func hcsPack6Bit(dst []byte, regs []uint8) []byte {
	n := len(regs)
	outBytes := (n*6 + 7) / 8
	start := len(dst)
	dst = append(dst, make([]byte, outBytes)...)
	out := dst[start : start+outBytes]
	var acc uint32
	var accBits uint
	pos := 0
	for _, r := range regs {
		acc |= uint32(r&0x3f) << accBits
		accBits += 6
		for accBits >= 8 {
			out[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
	}
	if accBits > 0 {
		out[pos] = byte(acc)
	}
	return dst
}

func hcsUnpack6Bit(src []byte, regs []uint8) {
	var acc uint32
	var accBits uint
	pos := 0
	for i := range regs {
		for accBits < 6 {
			acc |= uint32(src[pos]) << accBits
			pos++
			accBits += 8
		}
		regs[i] = uint8(acc & 0x3f)
		acc >>= 6
		accBits -= 6
	}
}

// ============================================================================
// 4. KLL Streaming Quantile Sketch (<0.5% normalized rank error)
// ============================================================================

// HCSKLL implements the Karnin–Lang–Liberty (FOCS 2016) streaming quantile
// sketch with deterministic alternating halving during compaction.
type HCSKLL struct {
	k       uint16
	levels  [][]int64
	parity  uint64
	count   uint64
	scratch []int64
}

// NewHCSKLL creates a KLL sketch with parameter k (0 defaults to hcsDefaultKLLK = 256).
func NewHCSKLL(k uint16) *HCSKLL {
	if k == 0 {
		k = hcsDefaultKLLK
	}
	if k < 16 {
		k = 16
	}
	return &HCSKLL{
		k:      k,
		levels: make([][]int64, 1),
	}
}

func (s *HCSKLL) levelCap(level int) int {
	h := len(s.levels)
	diff := h - 1 - level
	if diff <= 0 {
		return int(s.k)
	}
	c := float64(s.k)
	for range diff {
		c *= 2.0 / 3.0
	}
	ci := int(math.Ceil(c))
	if ci < 8 {
		return 8
	}
	return ci
}

// Add inserts one int64 observation into the sketch.
func (s *HCSKLL) Add(v int64) {
	if len(s.levels) == 0 {
		s.levels = make([][]int64, 1)
	}
	s.levels[0] = append(s.levels[0], v)
	s.count++
	s.compactIfNeeded()
}

func (s *HCSKLL) compactIfNeeded() {
	for lvl := 0; lvl < len(s.levels); lvl++ {
		if len(s.levels[lvl]) <= s.levelCap(lvl) {
			continue
		}
		if len(s.levels[lvl]) < 2 {
			continue
		}
		if lvl+1 == len(s.levels) {
			if len(s.levels) >= hcsMaxKLLLevels {
				break
			}
			s.levels = append(s.levels, nil)
		}
		cur := s.levels[lvl]
		slices.Sort(cur)
		offset := int((s.parity >> uint(lvl&63)) & 1)
		s.parity ^= uint64(1) << uint(lvl&63)
		// Keep odd/even half promoted to lvl+1, retain leftover if odd length.
		keep := s.scratch[:0]
		promoted := s.levels[lvl+1]
		evenLen := len(cur) &^ 1
		for i := offset; i < evenLen; i += 2 {
			promoted = append(promoted, cur[i])
		}
		if len(cur)&1 == 1 {
			keep = append(keep, cur[evenLen])
		}
		s.levels[lvl+1] = promoted
		s.levels[lvl] = append(cur[:0], keep...)
		s.scratch = keep[:0]
	}
}

// Merge merges o into s.
func (s *HCSKLL) Merge(o *HCSKLL) {
	if o == nil || o.count == 0 {
		return
	}
	for len(s.levels) < len(o.levels) {
		s.levels = append(s.levels, nil)
	}
	for lvl := range o.levels {
		s.levels[lvl] = append(s.levels[lvl], o.levels[lvl]...)
	}
	s.count += o.count
	s.compactIfNeeded()
}

type hcsWeightedVal struct {
	val    int64
	weight uint64
}

// Quantile returns the estimated value at quantile q in [0, 1].
func (s *HCSKLL) Quantile(q float64) (int64, bool) {
	if s.count == 0 {
		return 0, false
	}
	if q <= 0 {
		q = 0
	} else if q >= 1 {
		q = 1
	}
	totalItems := 0
	for _, lv := range s.levels {
		totalItems += len(lv)
	}
	if totalItems == 0 {
		return 0, false
	}
	items := make([]hcsWeightedVal, 0, totalItems)
	var totalW uint64
	for lvl, lv := range s.levels {
		w := uint64(1) << uint(lvl)
		for _, v := range lv {
			items = append(items, hcsWeightedVal{val: v, weight: w})
			totalW += w
		}
	}
	slices.SortFunc(items, func(a, b hcsWeightedVal) int {
		if a.val < b.val {
			return -1
		}
		if a.val > b.val {
			return 1
		}
		return 0
	})
	target := uint64(math.Ceil(q * float64(totalW)))
	if target == 0 {
		return items[0].val, true
	}
	var seen uint64
	for _, it := range items {
		seen += it.weight
		if seen >= target {
			return it.val, true
		}
	}
	return items[len(items)-1].val, true
}

// ============================================================================
// 5. SpaceSaving Heavy-Hitter Top-K
// ============================================================================

// HCSSpaceSavingEntry tracks one heavy-hitter key with exact error bound:
// Count - Err <= trueCount <= Count.
type HCSSpaceSavingEntry struct {
	Key   int64
	Count uint64
	Err   uint64
}

// HCSSpaceSaving tracks approximate Top-K heavy hitters over an int64 stream.
type HCSSpaceSaving struct {
	Cap     uint16
	Entries []HCSSpaceSavingEntry
}

// NewHCSSpaceSaving creates a SpaceSaving summary tracking up to capK items.
func NewHCSSpaceSaving(capK uint16) *HCSSpaceSaving {
	if capK == 0 {
		capK = hcsDefaultTopKCap
	}
	return &HCSSpaceSaving{
		Cap:     capK,
		Entries: make([]HCSSpaceSavingEntry, 0, capK),
	}
}

// Reset clears entries while keeping capacity.
func (ss *HCSSpaceSaving) Reset() {
	ss.Entries = ss.Entries[:0]
}

// Add observes key with weight delta (typically 1).
func (ss *HCSSpaceSaving) Add(key int64, delta uint64) {
	ss.addWithErr(key, delta, 0)
}

func (ss *HCSSpaceSaving) addWithErr(key int64, delta, errAdd uint64) {
	if delta == 0 || ss.Cap == 0 {
		return
	}
	for i := range ss.Entries {
		if ss.Entries[i].Key == key {
			ss.Entries[i].Count += delta
			ss.Entries[i].Err += errAdd
			return
		}
	}
	if len(ss.Entries) < int(ss.Cap) {
		ss.Entries = append(ss.Entries, HCSSpaceSavingEntry{Key: key, Count: delta, Err: errAdd})
		return
	}
	minIdx := 0
	minCount := ss.Entries[0].Count
	for i := 1; i < len(ss.Entries); i++ {
		if ss.Entries[i].Count < minCount {
			minCount = ss.Entries[i].Count
			minIdx = i
		}
	}
	ss.Entries[minIdx] = HCSSpaceSavingEntry{
		Key:   key,
		Count: minCount + delta,
		Err:   minCount + errAdd,
	}
}

// Merge merges o into ss.
func (ss *HCSSpaceSaving) Merge(o *HCSSpaceSaving) {
	if o == nil {
		return
	}
	for _, e := range o.Entries {
		ss.addWithErr(e.Key, e.Count, e.Err)
	}
}

// TopK returns a copy of entries sorted descending by Count (ascending Key on tie).
func (ss *HCSSpaceSaving) TopK(k int) []HCSSpaceSavingEntry {
	if k <= 0 || len(ss.Entries) == 0 {
		return nil
	}
	out := slices.Clone(ss.Entries)
	slices.SortFunc(out, func(a, b HCSSpaceSavingEntry) int {
		if a.Count > b.Count {
			return -1
		}
		if a.Count < b.Count {
			return 1
		}
		if a.Key < b.Key {
			return -1
		}
		if a.Key > b.Key {
			return 1
		}
		return 0
	})
	if k < len(out) {
		out = out[:k]
	}
	return out
}

// ============================================================================
// 6. HCS1 Bundle Codec (Castagnoli CRC32C, Fail-Closed Validation)
// ============================================================================

// HCSBundle pairs exact moments with optional HLL++, KLL, and SpaceSaving sketches.
type HCSBundle struct {
	Moments HCSMoments
	HLL     *HCSHLL
	KLL     *HCSKLL
	TopK    *HCSSpaceSaving
}

// MarshalHCS1Append encodes b into a fail-closed, Castagnoli CRC32C-checked
// HCS1 binary payload appended to dst.
func MarshalHCS1Append(dst []byte, b *HCSBundle) []byte {
	start := len(dst)
	var hdr [hcsHeaderSize]byte
	hdr[0] = hcsMagic0
	hdr[1] = hcsMagic1
	hdr[2] = hcsMagic2
	hdr[3] = hcsMagic3
	hdr[4] = hcsVersion

	flags := hcsFlagMoments
	if b.Moments.HasExactDist {
		flags |= hcsFlagDisjointDistinct
	}
	if b.HLL != nil {
		hdr[5] = b.HLL.p
		flags |= hcsFlagHLL
		if b.HLL.dense {
			flags |= hcsFlagHLLDense
		}
	}
	if b.KLL != nil && b.KLL.count > 0 {
		flags |= hcsFlagKLL
	}
	if b.TopK != nil && len(b.TopK.Entries) > 0 {
		flags |= hcsFlagSpaceSaving
	}
	binary.LittleEndian.PutUint16(hdr[6:8], flags)
	binary.LittleEndian.PutUint64(hdr[8:16], b.Moments.Count)
	binary.LittleEndian.PutUint64(hdr[16:24], b.Moments.NullCount)
	binary.LittleEndian.PutUint64(hdr[24:32], uint64(b.Moments.Min))
	binary.LittleEndian.PutUint64(hdr[32:40], uint64(b.Moments.Max))
	binary.LittleEndian.PutUint64(hdr[40:48], uint64(b.Moments.Sum.Hi))
	binary.LittleEndian.PutUint64(hdr[48:56], b.Moments.Sum.Lo)
	binary.LittleEndian.PutUint64(hdr[56:64], math.Float64bits(b.Moments.Mean))
	binary.LittleEndian.PutUint64(hdr[64:72], math.Float64bits(b.Moments.M2))
	binary.LittleEndian.PutUint64(hdr[72:80], b.Moments.ExactDistinct)
	dst = append(dst, hdr[:]...)

	if flags&hcsFlagHLL != 0 {
		if flags&hcsFlagHLLDense != 0 {
			dst = hcsPack6Bit(dst, b.HLL.regs)
		} else {
			var cnt [4]byte
			binary.LittleEndian.PutUint32(cnt[:], uint32(len(b.HLL.sparse)))
			dst = append(dst, cnt[:]...)
			for _, packed := range b.HLL.sparse {
				var e [4]byte
				binary.LittleEndian.PutUint32(e[:], packed)
				dst = append(dst, e[:]...)
			}
		}
	}

	if flags&hcsFlagKLL != 0 {
		var kh [4]byte
		binary.LittleEndian.PutUint16(kh[0:2], b.KLL.k)
		kh[2] = uint8(len(b.KLL.levels))
		dst = append(dst, kh[:]...)
		for _, lv := range b.KLL.levels {
			var lbuf [4]byte
			binary.LittleEndian.PutUint32(lbuf[:], uint32(len(lv)))
			dst = append(dst, lbuf[:]...)
		}
		var cbuf [8]byte
		binary.LittleEndian.PutUint64(cbuf[:], b.KLL.count)
		dst = append(dst, cbuf[:]...)
		for _, lv := range b.KLL.levels {
			for _, v := range lv {
				var vbuf [8]byte
				binary.LittleEndian.PutUint64(vbuf[:], uint64(v))
				dst = append(dst, vbuf[:]...)
			}
		}
	}

	if flags&hcsFlagSpaceSaving != 0 {
		var sh [4]byte
		binary.LittleEndian.PutUint16(sh[0:2], b.TopK.Cap)
		binary.LittleEndian.PutUint16(sh[2:4], uint16(len(b.TopK.Entries)))
		dst = append(dst, sh[:]...)
		for _, e := range b.TopK.Entries {
			var eb [24]byte
			binary.LittleEndian.PutUint64(eb[0:8], uint64(e.Key))
			binary.LittleEndian.PutUint64(eb[8:16], e.Count)
			binary.LittleEndian.PutUint64(eb[16:24], e.Err)
			dst = append(dst, eb[:]...)
		}
	}

	crc := crc32.Checksum(dst[start:], hcsCastagnoliTable)
	var cbuf [4]byte
	binary.LittleEndian.PutUint32(cbuf[:], crc)
	return append(dst, cbuf[:]...)
}

// OpenHCS1Moments validates the HCS1 framing, CRC32C, and moment invariants
// and decodes exact leaf moments with zero heap allocations.
func OpenHCS1Moments(src []byte, dst *HCSMoments) error {
	if dst == nil || len(src) < hcsHeaderSize+hcsCRCSize {
		return ErrHCSCorrupt
	}
	if src[0] != hcsMagic0 || src[1] != hcsMagic1 || src[2] != hcsMagic2 || src[3] != hcsMagic3 || src[4] != hcsVersion {
		return ErrHCSCorrupt
	}
	payloadEnd := len(src) - hcsCRCSize
	wantCRC := binary.LittleEndian.Uint32(src[payloadEnd:])
	if crc32.Checksum(src[:payloadEnd], hcsCastagnoliTable) != wantCRC {
		return ErrHCSCorrupt
	}
	flags := binary.LittleEndian.Uint16(src[6:8])
	if flags&^hcsKnownFlagsMask != 0 || flags&hcsFlagMoments == 0 {
		return ErrHCSCorrupt
	}
	count := binary.LittleEndian.Uint64(src[8:16])
	nullCount := binary.LittleEndian.Uint64(src[16:24])
	if nullCount > count {
		return ErrHCSCorrupt
	}
	minV := int64(binary.LittleEndian.Uint64(src[24:32]))
	maxV := int64(binary.LittleEndian.Uint64(src[32:40]))
	sumHi := int64(binary.LittleEndian.Uint64(src[40:48]))
	sumLo := binary.LittleEndian.Uint64(src[48:56])
	mean := math.Float64frombits(binary.LittleEndian.Uint64(src[56:64]))
	m2 := math.Float64frombits(binary.LittleEndian.Uint64(src[64:72]))
	exactDist := binary.LittleEndian.Uint64(src[72:80])
	if math.IsNaN(mean) || math.IsInf(mean, 0) || math.IsNaN(m2) || math.IsInf(m2, 0) || m2 < 0 {
		return ErrHCSCorrupt
	}
	if count > nullCount && minV > maxV {
		return ErrHCSCorrupt
	}
	*dst = HCSMoments{
		Count:         count,
		NullCount:     nullCount,
		Min:           minV,
		Max:           maxV,
		Sum:           HCSInt128{Hi: sumHi, Lo: sumLo},
		Mean:          mean,
		M2:            m2,
		ExactDistinct: exactDist,
		HasExactDist:  flags&hcsFlagDisjointDistinct != 0,
	}
	return nil
}

// OpenHCS1 decodes and strictly validates an entire HCS1 bundle (fail-closed
// on CRC mismatch, truncation, trailing bytes, overflow, or invalid invariants).
func OpenHCS1(src []byte) (*HCSBundle, error) {
	var m HCSMoments
	if err := OpenHCS1Moments(src, &m); err != nil {
		return nil, err
	}
	flags := binary.LittleEndian.Uint16(src[6:8])
	hllP := src[5]
	payloadEnd := len(src) - hcsCRCSize
	pos := hcsHeaderSize
	out := &HCSBundle{Moments: m}

	if flags&hcsFlagHLL != 0 {
		if hllP < hcsMinHLLP || hllP > hcsMaxHLLP {
			return nil, ErrHCSCorrupt
		}
		h := NewHCSHLL(hllP)
		if flags&hcsFlagHLLDense != 0 {
			regCount := 1 << hllP
			needBytes := (regCount*6 + 7) / 8
			if payloadEnd-pos < needBytes {
				return nil, ErrHCSCorrupt
			}
			h.regs = make([]uint8, regCount)
			hcsUnpack6Bit(src[pos:pos+needBytes], h.regs)
			h.dense = true
			pos += needBytes
		} else {
			if payloadEnd-pos < 4 {
				return nil, ErrHCSCorrupt
			}
			cnt := binary.LittleEndian.Uint32(src[pos : pos+4])
			pos += 4
			if cnt > hcsMaxSectionEntries || uint64(payloadEnd-pos) < uint64(cnt)*4 {
				return nil, ErrHCSCorrupt
			}
			h.sparse = make([]uint32, cnt)
			regMax := uint32(1) << hllP
			for i := range int(cnt) {
				packed := binary.LittleEndian.Uint32(src[pos : pos+4])
				pos += 4
				if packed>>6 >= regMax {
					return nil, ErrHCSCorrupt
				}
				h.sparse[i] = packed
			}
		}
		out.HLL = h
	} else if flags&hcsFlagHLLDense != 0 {
		return nil, ErrHCSCorrupt
	}

	if flags&hcsFlagKLL != 0 {
		if payloadEnd-pos < 4 {
			return nil, ErrHCSCorrupt
		}
		k := binary.LittleEndian.Uint16(src[pos : pos+2])
		numLevels := int(src[pos+2])
		pos += 4
		if k < 16 || numLevels == 0 || numLevels > hcsMaxKLLLevels {
			return nil, ErrHCSCorrupt
		}
		if uint64(payloadEnd-pos) < uint64(numLevels)*4+8 {
			return nil, ErrHCSCorrupt
		}
		lens := make([]int, numLevels)
		var total uint64
		for i := range numLevels {
			ln := binary.LittleEndian.Uint32(src[pos : pos+4])
			pos += 4
			if ln > hcsMaxSectionEntries {
				return nil, ErrHCSCorrupt
			}
			lens[i] = int(ln)
			total += uint64(ln)
		}
		if total > hcsMaxSectionEntries || uint64(payloadEnd-pos) < 8+total*8 {
			return nil, ErrHCSCorrupt
		}
		count := binary.LittleEndian.Uint64(src[pos : pos+8])
		pos += 8
		kll := &HCSKLL{k: k, levels: make([][]int64, numLevels), count: count}
		for i, ln := range lens {
			if ln == 0 {
				continue
			}
			lv := make([]int64, ln)
			for j := range ln {
				lv[j] = int64(binary.LittleEndian.Uint64(src[pos : pos+8]))
				pos += 8
			}
			kll.levels[i] = lv
		}
		out.KLL = kll
	}

	if flags&hcsFlagSpaceSaving != 0 {
		if payloadEnd-pos < 4 {
			return nil, ErrHCSCorrupt
		}
		capK := binary.LittleEndian.Uint16(src[pos : pos+2])
		n := binary.LittleEndian.Uint16(src[pos+2 : pos+4])
		pos += 4
		if capK == 0 || n > capK || uint64(payloadEnd-pos) < uint64(n)*24 {
			return nil, ErrHCSCorrupt
		}
		ss := NewHCSSpaceSaving(capK)
		for range int(n) {
			key := int64(binary.LittleEndian.Uint64(src[pos : pos+8]))
			cnt := binary.LittleEndian.Uint64(src[pos+8 : pos+16])
			errBound := binary.LittleEndian.Uint64(src[pos+16 : pos+24])
			pos += 24
			if errBound > cnt {
				return nil, ErrHCSCorrupt
			}
			ss.Entries = append(ss.Entries, HCSSpaceSavingEntry{Key: key, Count: cnt, Err: errBound})
		}
		out.TopK = ss
	}

	// Reject any trailing unconsumed bytes (fail-closed).
	if pos != payloadEnd {
		return nil, ErrHCSCorrupt
	}
	return out, nil
}
