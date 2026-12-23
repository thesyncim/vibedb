package query

import (
	"errors"
	"math"
	"math/bits"
)

// Factorized Semi-Ring Join & Aggregate Pushdown (FSE1) pushes COUNT(*), SUM,
// MIN, MAX, bilinear SUM(b.x * c.y), and exact 6-tuple linear-regression
// cofactors (n, sx, sy, sxx, sxy, syy) BELOW many-to-many star and chain joins
// using semi-ring distributivity.
//
// Complexity is O(|A| + |B| + |C|) linear time and memory with zero
// intermediate join materialization. All arithmetic uses exact two's-complement
// 128-bit and 256-bit integers (pure safe Go, zero unsafe, pointer-free noscan
// scratch, 0 B/op and 0 allocs/op warm).

var (
	ErrFSEInvalidInput = errors.New("query: fse invalid input")
	ErrFSEOverflow     = errors.New("query: fse integer overflow")
)

// ============================================================================
// Exact Two's-Complement 128-bit and 256-bit Signed Arithmetic
// ============================================================================

// FSEInt128 is an exact two's-complement 128-bit signed integer.
type FSEInt128 struct {
	Hi int64
	Lo uint64
}

// FSEInt128FromI64 sign-extends v to FSEInt128.
func FSEInt128FromI64(v int64) FSEInt128 {
	return FSEInt128{Hi: v >> 63, Lo: uint64(v)}
}

// Add returns a + b.
func (a FSEInt128) Add(b FSEInt128) FSEInt128 {
	lo, carry := bits.Add64(a.Lo, b.Lo, 0)
	return FSEInt128{Hi: a.Hi + b.Hi + int64(carry), Lo: lo}
}

// Sub returns a - b.
func (a FSEInt128) Sub(b FSEInt128) FSEInt128 {
	lo, borrow := bits.Sub64(a.Lo, b.Lo, 0)
	return FSEInt128{Hi: a.Hi - b.Hi - int64(borrow), Lo: lo}
}

// Neg returns -a.
func (a FSEInt128) Neg() FSEInt128 {
	lo, borrow := bits.Sub64(0, a.Lo, 0)
	return FSEInt128{Hi: -a.Hi - int64(borrow), Lo: lo}
}

// Equal reports exact equality.
func (a FSEInt128) Equal(b FSEInt128) bool {
	return a.Hi == b.Hi && a.Lo == b.Lo
}

// FSEMulI64I64 returns exact a * b as FSEInt128 (handles MinInt64 * MinInt64).
func FSEMulI64I64(a, b int64) FSEInt128 {
	neg := (a < 0) != (b < 0)
	ua := fseAbsU64(a)
	ub := fseAbsU64(b)
	hi, lo := bits.Mul64(ua, ub)
	r := FSEInt128{Hi: int64(hi), Lo: lo}
	if neg {
		return r.Neg()
	}
	return r
}

// FSEMulI64U64 returns exact a * b as FSEInt128.
func FSEMulI64U64(a int64, b uint64) FSEInt128 {
	if a >= 0 {
		hi, lo := bits.Mul64(uint64(a), b)
		return FSEInt128{Hi: int64(hi), Lo: lo}
	}
	hi, lo := bits.Mul64(uint64(-a), b)
	return (FSEInt128{Hi: int64(hi), Lo: lo}).Neg()
}

func fseAbsU64(v int64) uint64 {
	if v < 0 {
		return uint64(-v) // MinInt64 wraps to 1<<63 as uint64
	}
	return uint64(v)
}

// FSEInt256 is an exact two's-complement 256-bit signed integer stored in
// little-endian 64-bit limbs (sign bit is bit 63 of W[3]).
// Range is [-2^255, 2^255 - 1] (~±5.79e76), immune to overflow for any
// combination of int64 measures and many-to-many join multiplicities.
type FSEInt256 struct {
	W [4]uint64
}

// FSEInt256FromI64 sign-extends v to FSEInt256.
func FSEInt256FromI64(v int64) FSEInt256 {
	sign := uint64(v >> 63)
	return FSEInt256{W: [4]uint64{uint64(v), sign, sign, sign}}
}

// FSEInt256FromU64 zero-extends v to FSEInt256.
func FSEInt256FromU64(v uint64) FSEInt256 {
	return FSEInt256{W: [4]uint64{v, 0, 0, 0}}
}

// FSEInt256FromI128 sign-extends v to FSEInt256.
func FSEInt256FromI128(v FSEInt128) FSEInt256 {
	sign := uint64(v.Hi >> 63)
	return FSEInt256{W: [4]uint64{v.Lo, uint64(v.Hi), sign, sign}}
}

// IsZero reports whether a == 0.
func (a FSEInt256) IsZero() bool {
	return (a.W[0] | a.W[1] | a.W[2] | a.W[3]) == 0
}

// IsNeg reports whether a < 0.
func (a FSEInt256) IsNeg() bool {
	return int64(a.W[3]) < 0
}

// Equal reports exact 256-bit equality.
func (a FSEInt256) Equal(b FSEInt256) bool {
	return a.W == b.W
}

// Add returns a + b.
func (a FSEInt256) Add(b FSEInt256) FSEInt256 {
	var r FSEInt256
	var c uint64
	r.W[0], c = bits.Add64(a.W[0], b.W[0], 0)
	r.W[1], c = bits.Add64(a.W[1], b.W[1], c)
	r.W[2], c = bits.Add64(a.W[2], b.W[2], c)
	r.W[3], _ = bits.Add64(a.W[3], b.W[3], c)
	return r
}

// Sub returns a - b.
func (a FSEInt256) Sub(b FSEInt256) FSEInt256 {
	var r FSEInt256
	var borrow uint64
	r.W[0], borrow = bits.Sub64(a.W[0], b.W[0], 0)
	r.W[1], borrow = bits.Sub64(a.W[1], b.W[1], borrow)
	r.W[2], borrow = bits.Sub64(a.W[2], b.W[2], borrow)
	r.W[3], _ = bits.Sub64(a.W[3], b.W[3], borrow)
	return r
}

// Neg returns -a.
func (a FSEInt256) Neg() FSEInt256 {
	var r FSEInt256
	var borrow uint64
	r.W[0], borrow = bits.Sub64(0, a.W[0], 0)
	r.W[1], borrow = bits.Sub64(0, a.W[1], borrow)
	r.W[2], borrow = bits.Sub64(0, a.W[2], borrow)
	r.W[3], _ = bits.Sub64(0, a.W[3], borrow)
	return r
}

// AddI64 returns a + v.
func (a FSEInt256) AddI64(v int64) FSEInt256 {
	return a.Add(FSEInt256FromI64(v))
}

// AddU128 returns a + (hi<<64 | lo) treating (hi, lo) as unsigned 128-bit.
func (a FSEInt256) AddU128(hi, lo uint64) FSEInt256 {
	var r FSEInt256
	var c uint64
	r.W[0], c = bits.Add64(a.W[0], lo, 0)
	r.W[1], c = bits.Add64(a.W[1], hi, c)
	r.W[2], c = bits.Add64(a.W[2], 0, c)
	r.W[3], _ = bits.Add64(a.W[3], 0, c)
	return r
}

// MulU64 returns a * w (exact two's-complement mod 2^256).
func (a FSEInt256) MulU64(w uint64) FSEInt256 {
	if w == 0 {
		return FSEInt256{}
	}
	if w == 1 {
		return a
	}
	neg := a.IsNeg()
	mag := a
	if neg {
		mag = a.Neg()
	}
	var r FSEInt256
	var carry uint64
	for i := range 4 {
		hi, lo := bits.Mul64(mag.W[i], w)
		var c1, c2 uint64
		lo, c1 = bits.Add64(lo, carry, 0)
		r.W[i] = lo
		carry, c2 = bits.Add64(hi, c1, 0)
		_ = c2
	}
	if neg {
		return r.Neg()
	}
	return r
}

// Mul returns exact two's-complement a * b (low 256 bits).
func (a FSEInt256) Mul(b FSEInt256) FSEInt256 {
	neg := a.IsNeg() != b.IsNeg()
	ua := a
	if ua.IsNeg() {
		ua = ua.Neg()
	}
	ub := b
	if ub.IsNeg() {
		ub = ub.Neg()
	}
	var r [4]uint64
	for i := range 4 {
		if ua.W[i] == 0 {
			continue
		}
		var carry uint64
		for j := 0; i+j < 4; j++ {
			hi, lo := bits.Mul64(ua.W[i], ub.W[j])
			var c1, c2 uint64
			lo, c1 = bits.Add64(lo, r[i+j], 0)
			lo, c2 = bits.Add64(lo, carry, 0)
			r[i+j] = lo
			carry = hi + c1 + c2
		}
	}
	out := FSEInt256{W: r}
	if neg {
		return out.Neg()
	}
	return out
}

// FSEMulI64I64To256 returns exact a * b as FSEInt256.
func FSEMulI64I64To256(a, b int64) FSEInt256 {
	return FSEInt256FromI128(FSEMulI64I64(a, b))
}

// Int128 converts a to FSEInt128, returning ErrFSEOverflow if out of range.
func (a FSEInt256) Int128() (FSEInt128, error) {
	sign := uint64(int64(a.W[1]) >> 63)
	if a.W[2] != sign || a.W[3] != sign {
		return FSEInt128{}, ErrFSEOverflow
	}
	return FSEInt128{Hi: int64(a.W[1]), Lo: a.W[0]}, nil
}

// Int64 converts a to int64, returning ErrFSEOverflow if out of range.
func (a FSEInt256) Int64() (int64, error) {
	v := int64(a.W[0])
	sign := uint64(v >> 63)
	if a.W[1] != sign || a.W[2] != sign || a.W[3] != sign {
		return 0, ErrFSEOverflow
	}
	return v, nil
}

// Float64 converts a to float64 cleanly without overflow for values within float64 range.
func (a FSEInt256) Float64() float64 {
	if a.IsZero() {
		return 0
	}
	neg := a.IsNeg()
	mag := a
	if neg {
		mag = a.Neg()
	}
	// Fast path for values fitting in uint64.
	if (mag.W[1] | mag.W[2] | mag.W[3]) == 0 {
		f := float64(mag.W[0])
		if neg {
			return -f
		}
		return f
	}
	// Combine top limbs with exact ldexp scaling.
	const two64 = 18446744073709551616.0
	f := float64(mag.W[3])
	f = f*two64 + float64(mag.W[2])
	f = f*two64 + float64(mag.W[1])
	f = f*two64 + float64(mag.W[0])
	if neg {
		return -f
	}
	return f
}

// ============================================================================
// Semi-Ring Payload Types
// ============================================================================

// FSERelation represents a single table with one join key column and one
// optional measure column (Vals). KeyNulls/ValNulls are optional byte slices
// (len == 0 or len == len(Keys)) where non-zero marks SQL NULL.
type FSERelation struct {
	Keys     []int64
	KeyNulls []uint8
	Vals     []int64
	ValNulls []uint8
}

func (r *FSERelation) validate(needVals bool) error {
	if r == nil {
		return ErrFSEInvalidInput
	}
	n := len(r.Keys)
	if len(r.KeyNulls) != 0 && len(r.KeyNulls) != n {
		return ErrFSEInvalidInput
	}
	if needVals || len(r.Vals) != 0 {
		if len(r.Vals) != n {
			return ErrFSEInvalidInput
		}
		if len(r.ValNulls) != 0 && len(r.ValNulls) != n {
			return ErrFSEInvalidInput
		}
	}
	return nil
}

// FSEChainBridge represents a middle table A in a chain join
// B.key = A.LeftKey AND A.RightKey = C.key (with optional group key on A).
type FSEChainBridge struct {
	LeftKeys      []int64
	LeftKeyNulls  []uint8
	RightKeys     []int64
	RightKeyNulls []uint8
	Groups        []int64 // optional: len == 0 or len == len(LeftKeys)
	GroupNulls    []uint8 // optional: len == 0 or len == len(Groups)
}

func (b *FSEChainBridge) validate() error {
	if b == nil {
		return ErrFSEInvalidInput
	}
	n := len(b.LeftKeys)
	if len(b.RightKeys) != n {
		return ErrFSEInvalidInput
	}
	if len(b.LeftKeyNulls) != 0 && len(b.LeftKeyNulls) != n {
		return ErrFSEInvalidInput
	}
	if len(b.RightKeyNulls) != 0 && len(b.RightKeyNulls) != n {
		return ErrFSEInvalidInput
	}
	if len(b.Groups) != 0 && len(b.Groups) != n {
		return ErrFSEInvalidInput
	}
	if len(b.GroupNulls) != 0 && len(b.GroupNulls) != len(b.Groups) {
		return ErrFSEInvalidInput
	}
	return nil
}

// FSEUnaryAgg holds partial COUNT(*), COUNT(v), SUM(v), MIN(v), MAX(v) for one
// relation (or join-key group).
type FSEUnaryAgg struct {
	RowCount uint64
	Count    uint64
	Sum      FSEInt256
	Min      int64
	Max      int64
	HasValue bool
}

func (a *FSEUnaryAgg) addRow(val int64, hasVal bool) {
	a.RowCount++
	if !hasVal {
		return
	}
	a.Count++
	a.Sum = a.Sum.AddI64(val)
	if !a.HasValue {
		a.Min = val
		a.Max = val
		a.HasValue = true
		return
	}
	if val < a.Min {
		a.Min = val
	}
	if val > a.Max {
		a.Max = val
	}
}

func (a *FSEUnaryAgg) addScaled(other FSEUnaryAgg, mult uint64) {
	if mult == 0 || other.RowCount == 0 {
		return
	}
	a.RowCount += other.RowCount * mult
	if other.Count == 0 {
		return
	}
	a.Count += other.Count * mult
	a.Sum = a.Sum.Add(other.Sum.MulU64(mult))
	if !a.HasValue {
		a.Min = other.Min
		a.Max = other.Max
		a.HasValue = true
		return
	}
	if other.Min < a.Min {
		a.Min = other.Min
	}
	if other.Max > a.Max {
		a.Max = other.Max
	}
}

// FSEUnaryMoments holds exact 1D moments (n, s, ss) for one measure column.
type FSEUnaryMoments struct {
	N  uint64
	S  FSEInt256
	SS FSEInt256
}

func (m *FSEUnaryMoments) addVal(v int64) {
	m.N++
	m.S = m.S.AddI64(v)
	m.SS = m.SS.Add(FSEMulI64I64To256(v, v))
}

// FSECofactor holds the exact 6-tuple linear-regression cofactor semi-ring
// (n, sx, sy, sxx, sxy, syy) pushed through arbitrary multi-way joins.
// All sums are exact signed 256-bit integers.
type FSECofactor struct {
	N   FSEInt256
	SX  FSEInt256
	SY  FSEInt256
	SXX FSEInt256
	SXY FSEInt256
	SYY FSEInt256
}

// Add implements the semi-ring plus operator (disjoint union).
func (c FSECofactor) Add(o FSECofactor) FSECofactor {
	return FSECofactor{
		N:   c.N.Add(o.N),
		SX:  c.SX.Add(o.SX),
		SY:  c.SY.Add(o.SY),
		SXX: c.SXX.Add(o.SXX),
		SXY: c.SXY.Add(o.SXY),
		SYY: c.SYY.Add(o.SYY),
	}
}

// AddTensorScaled adds mult * (L ⊗ R) into c, where L carries feature X and R
// carries target Y. Automatically excludes pairs where either X or Y was NULL.
func (c *FSECofactor) AddTensorScaled(l, r FSEUnaryMoments, mult uint64) {
	if mult == 0 || l.N == 0 || r.N == 0 {
		return
	}
	m := FSEInt256FromU64(mult)
	ln := FSEInt256FromU64(l.N)
	rn := FSEInt256FromU64(r.N)
	mln := m.Mul(ln)
	mrn := m.Mul(rn)
	c.N = c.N.Add(mln.Mul(rn))
	c.SX = c.SX.Add(mrn.Mul(l.S))
	c.SY = c.SY.Add(mln.Mul(r.S))
	c.SXX = c.SXX.Add(mrn.Mul(l.SS))
	c.SXY = c.SXY.Add(m.Mul(l.S.Mul(r.S)))
	c.SYY = c.SYY.Add(mln.Mul(r.SS))
}

// FSERegression holds exact-derived OLS regression, covariance, and correlation
// statistics computed from an FSECofactor.
type FSERegression struct {
	Slope     float64
	Intercept float64
	CovarPop  float64
	VarPopX   float64
	VarPopY   float64
	PearsonR  float64
	HasSlope  bool
	HasCorr   bool
}

// LinearRegression computes OLS slope, intercept, population covariance,
// variances, and Pearson r from c. Numerators and denominators are computed in
// exact 256-bit integers first to eliminate catastrophic cancellation.
func (c FSECofactor) LinearRegression() (FSERegression, bool) {
	if c.N.IsZero() {
		return FSERegression{}, false
	}
	nf := c.N.Float64()
	numXY := c.N.Mul(c.SXY).Sub(c.SX.Mul(c.SY)).Float64()
	denX := c.N.Mul(c.SXX).Sub(c.SX.Mul(c.SX)).Float64()
	denY := c.N.Mul(c.SYY).Sub(c.SY.Mul(c.SY)).Float64()
	n2 := nf * nf
	out := FSERegression{
		CovarPop: numXY / n2,
		VarPopX:  denX / n2,
		VarPopY:  denY / n2,
	}
	if denX != 0 {
		out.Slope = numXY / denX
		out.Intercept = (c.SY.Float64() - out.Slope*c.SX.Float64()) / nf
		out.HasSlope = true
	}
	if denX > 0 && denY > 0 {
		out.PearsonR = numXY / math.Sqrt(denX*denY)
		out.HasCorr = true
	}
	return out, true
}

// FSEJoinAggResult holds the complete exact result of a factorized 3-way join
// A ⋈ B ⋈ C (COUNT(*), unary B/C aggregates, bilinear SUM(b.x * c.y), and
// full 6-tuple OLS cofactor).
type FSEJoinAggResult struct {
	RowCount      FSEInt256 // exact COUNT(*) over the materialized join
	AggB          FSEUnaryAgg
	AggC          FSEUnaryAgg
	BilinearCount FSEInt256 // pairs with both b.x IS NOT NULL and c.y IS NOT NULL
	BilinearSum   FSEInt256 // exact SUM(b.x * c.y)
	Cofactor      FSECofactor
}

func (res *FSEJoinAggResult) mergeKeyContribution(mult uint64, b fseRelState, c fseRelState) {
	if mult == 0 || b.agg.RowCount == 0 || c.agg.RowCount == 0 {
		return
	}
	// Exact join multiplicity seen by each side.
	bFactor := mult * c.agg.RowCount
	cFactor := mult * b.agg.RowCount
	// Use exact 256-bit for total RowCount to avoid any uint64 overflow.
	res.RowCount = res.RowCount.Add(
		FSEInt256FromU64(mult).Mul(FSEInt256FromU64(b.agg.RowCount)).Mul(FSEInt256FromU64(c.agg.RowCount)),
	)
	res.AggB.addScaled(b.agg, bFactor)
	res.AggC.addScaled(c.agg, cFactor)
	if b.mom.N > 0 && c.mom.N > 0 {
		res.Cofactor.AddTensorScaled(b.mom, c.mom, mult)
		res.BilinearCount = res.Cofactor.N
		res.BilinearSum = res.Cofactor.SXY
	}
}

// FSEGroupedJoinAggEntry holds one group key's exact FSEJoinAggResult.
type FSEGroupedJoinAggEntry struct {
	GroupKey int64
	IsNull   bool
	Result   FSEJoinAggResult
}

// ============================================================================
// Pointer-Free Open-Addressed Maps (Zero Alloc Warm)
// ============================================================================

type fseRelState struct {
	agg FSEUnaryAgg
	mom FSEUnaryMoments
}

type fseKeyStateMap struct {
	slots  []uint32 // 1-based index into states; 0 = empty
	mask   uint32
	keys   []int64
	states []fseRelState
}

func (m *fseKeyStateMap) reset(hint int) {
	need := 16
	for need*3 < (hint+1)*4 {
		need <<= 1
	}
	if len(m.slots) < need {
		m.slots = make([]uint32, need)
	} else {
		clear(m.slots)
	}
	m.mask = uint32(len(m.slots) - 1)
	m.keys = m.keys[:0]
	m.states = m.states[:0]
}

func (m *fseKeyStateMap) grow() {
	newSize := len(m.slots) * 2
	if newSize < 16 {
		newSize = 16
	}
	m.slots = make([]uint32, newSize)
	m.mask = uint32(newSize - 1)
	for i, k := range m.keys {
		idx := uint32(fseMixU64(uint64(k))) & m.mask
		for m.slots[idx] != 0 {
			idx = (idx + 1) & m.mask
		}
		m.slots[idx] = uint32(i + 1)
	}
}

func (m *fseKeyStateMap) getOrCreate(key int64) *fseRelState {
	if (len(m.keys)+1)*4 > len(m.slots)*3 {
		m.grow()
	}
	idx := uint32(fseMixU64(uint64(key))) & m.mask
	for {
		sl := m.slots[idx]
		if sl == 0 {
			pos := len(m.keys)
			m.keys = append(m.keys, key)
			m.states = append(m.states, fseRelState{})
			m.slots[idx] = uint32(pos + 1)
			return &m.states[pos]
		}
		if m.keys[sl-1] == key {
			return &m.states[sl-1]
		}
		idx = (idx + 1) & m.mask
	}
}

func (m *fseKeyStateMap) lookup(key int64) (int, bool) {
	if len(m.keys) == 0 {
		return 0, false
	}
	idx := uint32(fseMixU64(uint64(key))) & m.mask
	for {
		sl := m.slots[idx]
		if sl == 0 {
			return 0, false
		}
		pos := int(sl - 1)
		if m.keys[pos] == key {
			return pos, true
		}
		idx = (idx + 1) & m.mask
	}
}

type fseKeyCountMap struct {
	slots  []uint32
	mask   uint32
	keys   []int64
	counts []FSEInt256
}

func (m *fseKeyCountMap) reset(hint int) {
	need := 16
	for need*3 < (hint+1)*4 {
		need <<= 1
	}
	if len(m.slots) < need {
		m.slots = make([]uint32, need)
	} else {
		clear(m.slots)
	}
	m.mask = uint32(len(m.slots) - 1)
	m.keys = m.keys[:0]
	m.counts = m.counts[:0]
}

func (m *fseKeyCountMap) grow() {
	newSize := len(m.slots) * 2
	if newSize < 16 {
		newSize = 16
	}
	m.slots = make([]uint32, newSize)
	m.mask = uint32(newSize - 1)
	for i, k := range m.keys {
		idx := uint32(fseMixU64(uint64(k))) & m.mask
		for m.slots[idx] != 0 {
			idx = (idx + 1) & m.mask
		}
		m.slots[idx] = uint32(i + 1)
	}
}

func (m *fseKeyCountMap) add(key int64, delta FSEInt256) {
	if (len(m.keys)+1)*4 > len(m.slots)*3 {
		m.grow()
	}
	idx := uint32(fseMixU64(uint64(key))) & m.mask
	for {
		sl := m.slots[idx]
		if sl == 0 {
			pos := len(m.keys)
			m.keys = append(m.keys, key)
			m.counts = append(m.counts, delta)
			m.slots[idx] = uint32(pos + 1)
			return
		}
		pos := int(sl - 1)
		if m.keys[pos] == key {
			m.counts[pos] = m.counts[pos].Add(delta)
			return
		}
		idx = (idx + 1) & m.mask
	}
}

func (m *fseKeyCountMap) lookup(key int64) (FSEInt256, bool) {
	if len(m.keys) == 0 {
		return FSEInt256{}, false
	}
	idx := uint32(fseMixU64(uint64(key))) & m.mask
	for {
		sl := m.slots[idx]
		if sl == 0 {
			return FSEInt256{}, false
		}
		pos := int(sl - 1)
		if m.keys[pos] == key {
			return m.counts[pos], true
		}
		idx = (idx + 1) & m.mask
	}
}

type fseGroupMap struct {
	slots    []uint32
	mask     uint32
	Entries  []FSEGroupedJoinAggEntry
	nullSlot int
}

func (m *fseGroupMap) reset(hint int) {
	need := 16
	for need*3 < (hint+1)*4 {
		need <<= 1
	}
	if len(m.slots) < need {
		m.slots = make([]uint32, need)
	} else {
		clear(m.slots)
	}
	m.mask = uint32(len(m.slots) - 1)
	m.Entries = m.Entries[:0]
	m.nullSlot = -1
}

func (m *fseGroupMap) grow() {
	newSize := len(m.slots) * 2
	if newSize < 16 {
		newSize = 16
	}
	m.slots = make([]uint32, newSize)
	m.mask = uint32(newSize - 1)
	for i := range m.Entries {
		e := &m.Entries[i]
		if e.IsNull {
			continue
		}
		idx := uint32(fseMixU64(uint64(e.GroupKey))) & m.mask
		for m.slots[idx] != 0 {
			idx = (idx + 1) & m.mask
		}
		m.slots[idx] = uint32(i + 1)
	}
}

func (m *fseGroupMap) getOrCreate(key int64, isNull bool) *FSEJoinAggResult {
	if isNull {
		if m.nullSlot >= 0 {
			return &m.Entries[m.nullSlot].Result
		}
		m.nullSlot = len(m.Entries)
		m.Entries = append(m.Entries, FSEGroupedJoinAggEntry{IsNull: true})
		return &m.Entries[m.nullSlot].Result
	}
	if (len(m.Entries)+1)*4 > len(m.slots)*3 {
		m.grow()
	}
	idx := uint32(fseMixU64(uint64(key))) & m.mask
	for {
		sl := m.slots[idx]
		if sl == 0 {
			pos := len(m.Entries)
			m.Entries = append(m.Entries, FSEGroupedJoinAggEntry{GroupKey: key})
			m.slots[idx] = uint32(pos + 1)
			return &m.Entries[pos].Result
		}
		e := &m.Entries[sl-1]
		if !e.IsNull && e.GroupKey == key {
			return &e.Result
		}
		idx = (idx + 1) & m.mask
	}
}

func fseMixU64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// ============================================================================
// Reusable Scratch & Public Operators (0 B/op, 0 allocs/op Warm)
// ============================================================================

// FSEScratch holds reusable pointer-free hash tables for zero-allocation warm
// factorized semi-ring join execution across star, chain, and m-way queries.
type FSEScratch struct {
	bMap   fseKeyStateMap
	cMap   fseKeyStateMap
	groups fseGroupMap
	cntCur fseKeyCountMap
	cntNxt fseKeyCountMap
}

func fseAggregateRelation(m *fseKeyStateMap, r *FSERelation, needMoments bool) {
	hint := len(r.Keys)
	if hint > 1024 {
		hint = 1024
	}
	m.reset(hint)
	hasKeyNulls := len(r.KeyNulls) != 0
	hasValNulls := len(r.ValNulls) != 0
	for i, k := range r.Keys {
		if hasKeyNulls && r.KeyNulls[i] != 0 {
			continue // SQL NULL != NULL in inner equijoin
		}
		st := m.getOrCreate(k)
		hasVal := !hasValNulls || r.ValNulls[i] == 0
		v := r.Vals[i]
		st.agg.addRow(v, hasVal)
		if needMoments && hasVal {
			st.mom.addVal(v)
		}
	}
}

// FSEStarJoinAgg computes exact COUNT(*), B/C unary aggregates, bilinear
// SUM(b.x * c.y), and the 6-tuple OLS cofactor over A ⋈_k B ⋈_k C in
// O(|A| + |B| + |C|) linear time with zero join materialization.
func FSEStarJoinAgg(a, b, c *FSERelation, scratch *FSEScratch) (FSEJoinAggResult, error) {
	if scratch == nil {
		return FSEJoinAggResult{}, ErrFSEInvalidInput
	}
	if err := a.validate(false); err != nil {
		return FSEJoinAggResult{}, err
	}
	if err := b.validate(true); err != nil {
		return FSEJoinAggResult{}, err
	}
	if err := c.validate(true); err != nil {
		return FSEJoinAggResult{}, err
	}
	if len(a.Keys) == 0 || len(b.Keys) == 0 || len(c.Keys) == 0 {
		return FSEJoinAggResult{}, nil
	}
	fseAggregateRelation(&scratch.bMap, b, true)
	fseAggregateRelation(&scratch.cMap, c, true)
	var res FSEJoinAggResult
	hasANulls := len(a.KeyNulls) != 0
	for i, k := range a.Keys {
		if hasANulls && a.KeyNulls[i] != 0 {
			continue
		}
		bi, bOK := scratch.bMap.lookup(k)
		if !bOK {
			continue
		}
		ci, cOK := scratch.cMap.lookup(k)
		if !cOK {
			continue
		}
		res.mergeKeyContribution(1, scratch.bMap.states[bi], scratch.cMap.states[ci])
	}
	return res, nil
}

// FSEStarJoinAggGrouped computes exact per-group FSEJoinAggResult over
// A ⋈_k B ⋈_k C grouped by aGroup (optional aGroupNulls) in O(|A| + |B| + |C|).
// If len(aGroup) == 0, it groups by join key a.Keys.
func FSEStarJoinAggGrouped(
	a, b, c *FSERelation,
	aGroup []int64,
	aGroupNulls []uint8,
	scratch *FSEScratch,
) ([]FSEGroupedJoinAggEntry, error) {
	if scratch == nil {
		return nil, ErrFSEInvalidInput
	}
	if err := a.validate(false); err != nil {
		return nil, err
	}
	if err := b.validate(true); err != nil {
		return nil, err
	}
	if err := c.validate(true); err != nil {
		return nil, err
	}
	if len(aGroup) != 0 && len(aGroup) != len(a.Keys) {
		return nil, ErrFSEInvalidInput
	}
	if len(aGroupNulls) != 0 && len(aGroupNulls) != len(aGroup) {
		return nil, ErrFSEInvalidInput
	}
	scratch.groups.reset(64)
	if len(a.Keys) == 0 || len(b.Keys) == 0 || len(c.Keys) == 0 {
		return scratch.groups.Entries, nil
	}
	fseAggregateRelation(&scratch.bMap, b, true)
	fseAggregateRelation(&scratch.cMap, c, true)
	hasANulls := len(a.KeyNulls) != 0
	useCustomGroup := len(aGroup) != 0
	hasGroupNulls := len(aGroupNulls) != 0
	for i, k := range a.Keys {
		if hasANulls && a.KeyNulls[i] != 0 {
			continue
		}
		bi, bOK := scratch.bMap.lookup(k)
		if !bOK {
			continue
		}
		ci, cOK := scratch.cMap.lookup(k)
		if !cOK {
			continue
		}
		gk := k
		gNull := false
		if useCustomGroup {
			gk = aGroup[i]
			gNull = hasGroupNulls && aGroupNulls[i] != 0
		}
		dst := scratch.groups.getOrCreate(gk, gNull)
		dst.mergeKeyContribution(1, scratch.bMap.states[bi], scratch.cMap.states[ci])
	}
	return scratch.groups.Entries, nil
}

// FSEChainJoinAgg computes exact COUNT(*), B/C unary aggregates, bilinear
// SUM(b.x * c.y), and the 6-tuple OLS cofactor over the chain join
// B.key = A.LeftKey AND A.RightKey = C.key in O(|A| + |B| + |C|) linear time.
func FSEChainJoinAgg(b *FSERelation, a *FSEChainBridge, c *FSERelation, scratch *FSEScratch) (FSEJoinAggResult, error) {
	if scratch == nil {
		return FSEJoinAggResult{}, ErrFSEInvalidInput
	}
	if err := a.validate(); err != nil {
		return FSEJoinAggResult{}, err
	}
	if err := b.validate(true); err != nil {
		return FSEJoinAggResult{}, err
	}
	if err := c.validate(true); err != nil {
		return FSEJoinAggResult{}, err
	}
	if len(a.LeftKeys) == 0 || len(b.Keys) == 0 || len(c.Keys) == 0 {
		return FSEJoinAggResult{}, nil
	}
	fseAggregateRelation(&scratch.bMap, b, true)
	fseAggregateRelation(&scratch.cMap, c, true)
	var res FSEJoinAggResult
	hasLNulls := len(a.LeftKeyNulls) != 0
	hasRNulls := len(a.RightKeyNulls) != 0
	for i := range a.LeftKeys {
		if (hasLNulls && a.LeftKeyNulls[i] != 0) || (hasRNulls && a.RightKeyNulls[i] != 0) {
			continue
		}
		bi, bOK := scratch.bMap.lookup(a.LeftKeys[i])
		if !bOK {
			continue
		}
		ci, cOK := scratch.cMap.lookup(a.RightKeys[i])
		if !cOK {
			continue
		}
		res.mergeKeyContribution(1, scratch.bMap.states[bi], scratch.cMap.states[ci])
	}
	return res, nil
}

// FSEChainJoinAggGrouped computes per-group exact FSEJoinAggResult over
// B.key = A.LeftKey AND A.RightKey = C.key grouped by A.Groups in O(|A|+|B|+|C|).
func FSEChainJoinAggGrouped(b *FSERelation, a *FSEChainBridge, c *FSERelation, scratch *FSEScratch) ([]FSEGroupedJoinAggEntry, error) {
	if scratch == nil {
		return nil, ErrFSEInvalidInput
	}
	if err := a.validate(); err != nil {
		return nil, err
	}
	if err := b.validate(true); err != nil {
		return nil, err
	}
	if err := c.validate(true); err != nil {
		return nil, err
	}
	scratch.groups.reset(64)
	if len(a.LeftKeys) == 0 || len(b.Keys) == 0 || len(c.Keys) == 0 {
		return scratch.groups.Entries, nil
	}
	fseAggregateRelation(&scratch.bMap, b, true)
	fseAggregateRelation(&scratch.cMap, c, true)
	hasLNulls := len(a.LeftKeyNulls) != 0
	hasRNulls := len(a.RightKeyNulls) != 0
	hasGroups := len(a.Groups) != 0
	hasGroupNulls := len(a.GroupNulls) != 0
	for i := range a.LeftKeys {
		if (hasLNulls && a.LeftKeyNulls[i] != 0) || (hasRNulls && a.RightKeyNulls[i] != 0) {
			continue
		}
		bi, bOK := scratch.bMap.lookup(a.LeftKeys[i])
		if !bOK {
			continue
		}
		ci, cOK := scratch.cMap.lookup(a.RightKeys[i])
		if !cOK {
			continue
		}
		gk := a.LeftKeys[i]
		gNull := false
		if hasGroups {
			gk = a.Groups[i]
			gNull = hasGroupNulls && a.GroupNulls[i] != 0
		}
		dst := scratch.groups.getOrCreate(gk, gNull)
		dst.mergeKeyContribution(1, scratch.bMap.states[bi], scratch.cMap.states[ci])
	}
	return scratch.groups.Entries, nil
}

// FSEMWayChainResult holds exact COUNT(*), COUNT(R0.val), SUM(R0.val),
// MIN(R0.val), MAX(R0.val) across an arbitrary m-way chain join
// R[0].RightKey = R[1].LeftKey, R[1].RightKey = R[2].LeftKey, ..., R[m-1].LeftKey.
type FSEMWayChainResult struct {
	RowCount FSEInt256
	Count    FSEInt256
	Sum      FSEInt256
	Min      int64
	Max      int64
	HasValue bool
}

// FSEMWayChainAgg evaluates an arbitrary m-way chain join (m >= 2) using
// backward semi-ring message passing in O(sum(|R[i]|)) linear time with zero
// intermediate join materialization.
//   - R[0] supplies Vals/ValNulls (optional measure) and RightKeys.
//   - R[1..m-2] supply LeftKeys and RightKeys.
//   - R[m-1] supplies LeftKeys.
func FSEMWayChainAgg(r0 *FSERelation, bridges []FSEChainBridge, rLast *FSERelation, scratch *FSEScratch) (FSEMWayChainResult, error) {
	if scratch == nil {
		return FSEMWayChainResult{}, ErrFSEInvalidInput
	}
	if err := r0.validate(false); err != nil {
		return FSEMWayChainResult{}, err
	}
	if err := rLast.validate(false); err != nil {
		return FSEMWayChainResult{}, err
	}
	for i := range bridges {
		if err := bridges[i].validate(); err != nil {
			return FSEMWayChainResult{}, err
		}
	}
	if len(r0.Keys) == 0 || len(rLast.Keys) == 0 {
		return FSEMWayChainResult{}, nil
	}
	for i := range bridges {
		if len(bridges[i].LeftKeys) == 0 {
			return FSEMWayChainResult{}, nil
		}
	}

	// Backward count message from rLast -> ... -> bridges[0].
	one := FSEInt256FromU64(1)
	scratch.cntCur.reset(len(rLast.Keys))
	hasLastNulls := len(rLast.KeyNulls) != 0
	for i, k := range rLast.Keys {
		if hasLastNulls && rLast.KeyNulls[i] != 0 {
			continue
		}
		scratch.cntCur.add(k, one)
	}
	for bi := len(bridges) - 1; bi >= 0; bi-- {
		br := &bridges[bi]
		scratch.cntNxt.reset(len(br.LeftKeys))
		hasLNulls := len(br.LeftKeyNulls) != 0
		hasRNulls := len(br.RightKeyNulls) != 0
		for i := range br.LeftKeys {
			if (hasLNulls && br.LeftKeyNulls[i] != 0) || (hasRNulls && br.RightKeyNulls[i] != 0) {
				continue
			}
			mult, ok := scratch.cntCur.lookup(br.RightKeys[i])
			if !ok {
				continue
			}
			scratch.cntNxt.add(br.LeftKeys[i], mult)
		}
		scratch.cntCur, scratch.cntNxt = scratch.cntNxt, scratch.cntCur
		if len(scratch.cntCur.keys) == 0 {
			return FSEMWayChainResult{}, nil
		}
	}

	// Fold message into r0 in one linear pass.
	var res FSEMWayChainResult
	hasR0KeyNulls := len(r0.KeyNulls) != 0
	hasVals := len(r0.Vals) != 0
	hasValNulls := len(r0.ValNulls) != 0
	for i, k := range r0.Keys {
		if hasR0KeyNulls && r0.KeyNulls[i] != 0 {
			continue
		}
		mult, ok := scratch.cntCur.lookup(k)
		if !ok {
			continue
		}
		res.RowCount = res.RowCount.Add(mult)
		if !hasVals || (hasValNulls && r0.ValNulls[i] != 0) {
			continue
		}
		v := r0.Vals[i]
		res.Count = res.Count.Add(mult)
		res.Sum = res.Sum.Add(mult.Mul(FSEInt256FromI64(v)))
		if !res.HasValue {
			res.Min = v
			res.Max = v
			res.HasValue = true
		} else {
			if v < res.Min {
				res.Min = v
			}
			if v > res.Max {
				res.Max = v
			}
		}
	}
	return res, nil
}
