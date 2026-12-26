package query

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
)

// Compressed-Domain Execution (CDE) runs analytical filters, aggregations,
// GROUP BY, and equijoins directly over RLE, dictionary, FSST, FOR, and
// FOR-delta encoded columns without decompressing row vectors.
//
// All structures use pure safe Go (zero unsafe), pointer-free flat backing
// slices (noscan), and caller-owned scratch for 0 B/op, 0 allocs/op warm
// execution.

var (
	ErrCDEInvalidInput = errors.New("query: cde invalid encoded input")
	ErrCDEOverflow     = errors.New("query: cde integer overflow")
)

const (
	// CDEDictNullCode marks a SQL NULL row in CDEDictColumn.Codes.
	CDEDictNullCode = uint32(math.MaxUint32)
	// CDEDictNoMatch marks a dictionary entry with no match in a remapped join.
	CDEDictNoMatch = uint32(math.MaxUint32)

	cdeFSSTEscapeCode  = byte(255)
	cdeFSSTMaxSymbols  = 255
	cdeFSSTMaxSymLen   = 8
	cdeFSSTSampleCap   = 16 << 10
	cdeFSSTGenerations = 5
	cdeFSSTHashBits    = 10
	cdeFSSTHashSize    = 1 << cdeFSSTHashBits
	cdeFSSTHashMask    = cdeFSSTHashSize - 1
	cdeFSSTMaxGen      = (1 << 28) - 1
)

// CDEInt128 is an exact two's-complement 128-bit signed integer used for
// overflow-free SUM accumulation over int64 columns and run lengths.
type CDEInt128 struct {
	Hi int64
	Lo uint64
}

// CDEInt128FromInt64 sign-extends v to CDEInt128.
func CDEInt128FromInt64(v int64) CDEInt128 {
	return CDEInt128{Hi: v >> 63, Lo: uint64(v)}
}

// Add returns a + b in two's-complement 128-bit arithmetic.
func (a CDEInt128) Add(b CDEInt128) CDEInt128 {
	lo, carry := bits.Add64(a.Lo, b.Lo, 0)
	hi := a.Hi + b.Hi + int64(carry)
	return CDEInt128{Hi: hi, Lo: lo}
}

// AddInt64 returns a + v.
func (a CDEInt128) AddInt64(v int64) CDEInt128 {
	return a.Add(CDEInt128FromInt64(v))
}

// AddU128 returns a + (hi<<64 | lo) treating (hi, lo) as unsigned 128-bit.
func (a CDEInt128) AddU128(hi, lo uint64) CDEInt128 {
	newLo, carry := bits.Add64(a.Lo, lo, 0)
	newHi := uint64(a.Hi) + hi + carry
	return CDEInt128{Hi: int64(newHi), Lo: newLo}
}

// SubU128 returns a - (hi<<64 | lo) treating (hi, lo) as unsigned 128-bit.
func (a CDEInt128) SubU128(hi, lo uint64) CDEInt128 {
	newLo, borrow := bits.Sub64(a.Lo, lo, 0)
	newHi := uint64(a.Hi) - hi - borrow
	return CDEInt128{Hi: int64(newHi), Lo: newLo}
}

// AddMulI64U64 returns a + d*w with exact 128-bit precision, including MinInt64.
func (a CDEInt128) AddMulI64U64(d int64, w uint64) CDEInt128 {
	if d >= 0 {
		hi, lo := bits.Mul64(uint64(d), w)
		return a.AddU128(hi, lo)
	}
	hi, lo := bits.Mul64(uint64(-d), w)
	return a.SubU128(hi, lo)
}

// Int64 converts a to int64, returning ErrCDEOverflow if out of range.
func (a CDEInt128) Int64() (int64, error) {
	v := int64(a.Lo)
	if a.Hi != v>>63 {
		return 0, ErrCDEOverflow
	}
	return v, nil
}

// Equal reports exact 128-bit equality.
func (a CDEInt128) Equal(b CDEInt128) bool {
	return a.Hi == b.Hi && a.Lo == b.Lo
}

// cdeMulU64ToU128 computes a*b as unsigned (hi, lo).
func cdeMulI64U64Signed(d int64, w uint64) CDEInt128 {
	if d >= 0 {
		hi, lo := bits.Mul64(uint64(d), w)
		return CDEInt128{Hi: int64(hi), Lo: lo}
	}
	hi, lo := bits.Mul64(uint64(-d), w)
	return (CDEInt128{}).SubU128(hi, lo)
}

// CDEAggI64 holds exact aggregate results for an int64 column.
type CDEAggI64 struct {
	Sum       CDEInt128
	Count     uint64
	NullCount uint64
	Min       int64
	Max       int64
	HasValue  bool
}

// ============================================================================
// Pillar 1: RLE-Direct SUM / COUNT / MIN / MAX / GROUP BY
// ============================================================================

// CDERLEInt64 stores a run-length-encoded nullable int64 column using parallel
// pointer-free slices. When Nulls is empty, all runs are non-null.
type CDERLEInt64 struct {
	Values    []int64
	Lengths   []uint32
	Nulls     []uint8 // optional: len==0 or len==len(Values); 1 means SQL NULL
	TotalRows uint64
}

// EncodeCDERLEInt64Into encodes vals (and optional nulls bitset or byte slice
// where nulls[i]!=0 marks NULL) into dst, reusing backing slices for 0 allocs
// warm.
func EncodeCDERLEInt64Into(dst *CDERLEInt64, vals []int64, nulls []uint8) error {
	if len(nulls) != 0 && len(nulls) != len(vals) {
		return ErrCDEInvalidInput
	}
	dst.Values = dst.Values[:0]
	dst.Lengths = dst.Lengths[:0]
	dst.Nulls = dst.Nulls[:0]
	dst.TotalRows = uint64(len(vals))
	if len(vals) == 0 {
		return nil
	}
	hasNulls := false
	for _, nf := range nulls {
		if nf != 0 {
			hasNulls = true
			break
		}
	}
	curVal := vals[0]
	curNull := uint8(0)
	if hasNulls && nulls[0] != 0 {
		curNull = 1
		curVal = 0
	}
	curLen := uint32(1)
	for i := 1; i < len(vals); i++ {
		nv := vals[i]
		nn := uint8(0)
		if hasNulls && nulls[i] != 0 {
			nn = 1
			nv = 0
		}
		if nn == curNull && nv == curVal && curLen < math.MaxUint32 {
			curLen++
			continue
		}
		dst.Values = append(dst.Values, curVal)
		dst.Lengths = append(dst.Lengths, curLen)
		if hasNulls {
			dst.Nulls = append(dst.Nulls, curNull)
		}
		curVal = nv
		curNull = nn
		curLen = 1
	}
	dst.Values = append(dst.Values, curVal)
	dst.Lengths = append(dst.Lengths, curLen)
	if hasNulls {
		dst.Nulls = append(dst.Nulls, curNull)
	}
	return nil
}

// Validate checks internal consistency of a CDERLEInt64 column.
func (c *CDERLEInt64) Validate() error {
	if len(c.Values) != len(c.Lengths) {
		return ErrCDEInvalidInput
	}
	if len(c.Nulls) != 0 && len(c.Nulls) != len(c.Values) {
		return ErrCDEInvalidInput
	}
	var total uint64
	for _, rl := range c.Lengths {
		if rl == 0 {
			return ErrCDEInvalidInput
		}
		next := total + uint64(rl)
		if next < total {
			return ErrCDEOverflow
		}
		total = next
	}
	if c.TotalRows != 0 && c.TotalRows != total {
		return ErrCDEInvalidInput
	}
	return nil
}

// SumCountMinMax computes SUM, COUNT, NullCount, MIN, and MAX in O(runs) time
// — one operation per run instead of per row.
func (c *CDERLEInt64) SumCountMinMax() (CDEAggI64, error) {
	n := len(c.Values)
	if n != len(c.Lengths) || (len(c.Nulls) != 0 && len(c.Nulls) != n) {
		return CDEAggI64{}, ErrCDEInvalidInput
	}
	var agg CDEAggI64
	if n == 0 {
		return agg, nil
	}
	if len(c.Nulls) == 0 {
		for i := range n {
			rl := c.Lengths[i]
			if rl == 0 {
				return CDEAggI64{}, ErrCDEInvalidInput
			}
			v := c.Values[i]
			w := uint64(rl)
			agg.Sum = agg.Sum.AddMulI64U64(v, w)
			agg.Count += w
			if !agg.HasValue {
				agg.Min = v
				agg.Max = v
				agg.HasValue = true
			} else {
				if v < agg.Min {
					agg.Min = v
				}
				if v > agg.Max {
					agg.Max = v
				}
			}
		}
		return agg, nil
	}
	for i := range n {
		rl := c.Lengths[i]
		if rl == 0 {
			return CDEAggI64{}, ErrCDEInvalidInput
		}
		w := uint64(rl)
		if c.Nulls[i] != 0 {
			agg.NullCount += w
			continue
		}
		v := c.Values[i]
		agg.Sum = agg.Sum.AddMulI64U64(v, w)
		agg.Count += w
		if !agg.HasValue {
			agg.Min = v
			agg.Max = v
			agg.HasValue = true
		} else {
			if v < agg.Min {
				agg.Min = v
			}
			if v > agg.Max {
				agg.Max = v
			}
		}
	}
	return agg, nil
}

// Sum computes exact 128-bit SUM and non-null COUNT in O(runs).
func (c *CDERLEInt64) Sum() (CDEInt128, uint64, error) {
	n := len(c.Values)
	if n != len(c.Lengths) || (len(c.Nulls) != 0 && len(c.Nulls) != n) {
		return CDEInt128{}, 0, ErrCDEInvalidInput
	}
	var sum CDEInt128
	var count uint64
	if len(c.Nulls) == 0 {
		for i := range n {
			rl := c.Lengths[i]
			if rl == 0 {
				return CDEInt128{}, 0, ErrCDEInvalidInput
			}
			w := uint64(rl)
			sum = sum.AddMulI64U64(c.Values[i], w)
			count += w
		}
		return sum, count, nil
	}
	for i := range n {
		rl := c.Lengths[i]
		if rl == 0 {
			return CDEInt128{}, 0, ErrCDEInvalidInput
		}
		if c.Nulls[i] != 0 {
			continue
		}
		w := uint64(rl)
		sum = sum.AddMulI64U64(c.Values[i], w)
		count += w
	}
	return sum, count, nil
}

// SumInt64 returns overflow-checked int64 SUM and non-null COUNT in O(runs).
func (c *CDERLEInt64) SumInt64() (int64, uint64, bool, error) {
	s128, cnt, err := c.Sum()
	if err != nil {
		return 0, 0, false, err
	}
	if cnt == 0 {
		return 0, 0, false, nil
	}
	s, err := s128.Int64()
	if err != nil {
		return 0, cnt, true, err
	}
	return s, cnt, true, nil
}

// CountNonNull returns non-null row count in O(runs).
func (c *CDERLEInt64) CountNonNull() (uint64, error) {
	n := len(c.Values)
	if n != len(c.Lengths) || (len(c.Nulls) != 0 && len(c.Nulls) != n) {
		return 0, ErrCDEInvalidInput
	}
	var count uint64
	if len(c.Nulls) == 0 {
		for i := range n {
			rl := c.Lengths[i]
			if rl == 0 {
				return 0, ErrCDEInvalidInput
			}
			count += uint64(rl)
		}
		return count, nil
	}
	for i := range n {
		rl := c.Lengths[i]
		if rl == 0 {
			return 0, ErrCDEInvalidInput
		}
		if c.Nulls[i] == 0 {
			count += uint64(rl)
		}
	}
	return count, nil
}

// CDERLEGroupEntry holds one group produced by RLE-direct GROUP BY.
type CDERLEGroupEntry struct {
	Key      int64
	IsNull   bool
	Sum      CDEInt128
	Count    uint64 // non-null value count
	RowCount uint64 // total rows in group (including NULL values)
	Min      int64
	Max      int64
	HasValue bool
}

// CDERLEGroupScratch holds reusable pointer-free open-addressed hash table
// state for RLE-direct GROUP BY (0 B/op, 0 allocs/op warm).
type CDERLEGroupScratch struct {
	Entries  []CDERLEGroupEntry
	slots    []uint32 // 1-based index into Entries; 0 = empty
	mask     uint32
	nullSlot int // index into Entries, or -1 if SQL NULL key not seen
}

func (s *CDERLEGroupScratch) reset(hint int) {
	s.Entries = s.Entries[:0]
	s.nullSlot = -1
	need := 16
	for need < hint*2 {
		need <<= 1
	}
	if len(s.slots) < need {
		s.slots = make([]uint32, need)
	} else {
		clear(s.slots)
	}
	s.mask = uint32(len(s.slots) - 1)
}

func (s *CDERLEGroupScratch) grow() {
	newSize := len(s.slots) * 2
	if newSize < 16 {
		newSize = 16
	}
	s.slots = make([]uint32, newSize)
	s.mask = uint32(newSize - 1)
	for i := range s.Entries {
		e := &s.Entries[i]
		if e.IsNull {
			continue
		}
		idx := uint32(cdeMixU64(uint64(e.Key))) & s.mask
		for s.slots[idx] != 0 {
			idx = (idx + 1) & s.mask
		}
		s.slots[idx] = uint32(i + 1)
	}
}

func cdeMixU64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func (s *CDERLEGroupScratch) getOrCreate(key int64, isNull bool) *CDERLEGroupEntry {
	if isNull {
		if s.nullSlot >= 0 {
			return &s.Entries[s.nullSlot]
		}
		s.nullSlot = len(s.Entries)
		s.Entries = append(s.Entries, CDERLEGroupEntry{Key: 0, IsNull: true})
		return &s.Entries[s.nullSlot]
	}
	if (len(s.Entries)+1)*4 > len(s.slots)*3 {
		s.grow()
	}
	idx := uint32(cdeMixU64(uint64(key))) & s.mask
	for {
		slot := s.slots[idx]
		if slot == 0 {
			pos := len(s.Entries)
			s.Entries = append(s.Entries, CDERLEGroupEntry{Key: key})
			s.slots[idx] = uint32(pos + 1)
			return &s.Entries[pos]
		}
		e := &s.Entries[slot-1]
		if !e.IsNull && e.Key == key {
			return e
		}
		idx = (idx + 1) & s.mask
	}
}

// GroupByRLE performs GROUP BY key aggregating SUM/COUNT/MIN/MAX directly over
// two aligned RLE columns via lockstep run intersection — O(runs(keys)+runs(vals)).
func GroupByRLERLE(keys, vals *CDERLEInt64, scratch *CDERLEGroupScratch) ([]CDERLEGroupEntry, error) {
	if keys == nil || vals == nil || scratch == nil {
		return nil, ErrCDEInvalidInput
	}
	if len(keys.Values) != len(keys.Lengths) || (len(keys.Nulls) != 0 && len(keys.Nulls) != len(keys.Values)) {
		return nil, ErrCDEInvalidInput
	}
	if len(vals.Values) != len(vals.Lengths) || (len(vals.Nulls) != 0 && len(vals.Nulls) != len(vals.Values)) {
		return nil, ErrCDEInvalidInput
	}
	hint := len(keys.Values)
	if hint > 1024 {
		hint = 1024
	}
	scratch.reset(hint)
	if len(keys.Values) == 0 && len(vals.Values) == 0 {
		return scratch.Entries, nil
	}
	ki, vi := 0, 0
	var krem, vrem uint32
	if len(keys.Lengths) > 0 {
		krem = keys.Lengths[0]
		if krem == 0 {
			return nil, ErrCDEInvalidInput
		}
	}
	if len(vals.Lengths) > 0 {
		vrem = vals.Lengths[0]
		if vrem == 0 {
			return nil, ErrCDEInvalidInput
		}
	}
	kHasNulls := len(keys.Nulls) != 0
	vHasNulls := len(vals.Nulls) != 0
	for ki < len(keys.Values) && vi < len(vals.Values) {
		span := krem
		if vrem < span {
			span = vrem
		}
		w := uint64(span)
		kNull := kHasNulls && keys.Nulls[ki] != 0
		e := scratch.getOrCreate(keys.Values[ki], kNull)
		e.RowCount += w
		if !vHasNulls || vals.Nulls[vi] == 0 {
			v := vals.Values[vi]
			e.Sum = e.Sum.AddMulI64U64(v, w)
			e.Count += w
			if !e.HasValue {
				e.Min = v
				e.Max = v
				e.HasValue = true
			} else {
				if v < e.Min {
					e.Min = v
				}
				if v > e.Max {
					e.Max = v
				}
			}
		}
		krem -= span
		vrem -= span
		if krem == 0 {
			ki++
			if ki < len(keys.Lengths) {
				krem = keys.Lengths[ki]
				if krem == 0 {
					return nil, ErrCDEInvalidInput
				}
			}
		}
		if vrem == 0 {
			vi++
			if vi < len(vals.Lengths) {
				vrem = vals.Lengths[vi]
				if vrem == 0 {
					return nil, ErrCDEInvalidInput
				}
			}
		}
	}
	if ki != len(keys.Values) || vi != len(vals.Values) {
		return nil, ErrCDEInvalidInput
	}
	return scratch.Entries, nil
}

// GroupByRLESelf computes SELECT key, COUNT(*) FROM t GROUP BY key in O(runs).
func (c *CDERLEInt64) GroupByCount(scratch *CDERLEGroupScratch) ([]CDERLEGroupEntry, error) {
	if scratch == nil {
		return nil, ErrCDEInvalidInput
	}
	n := len(c.Values)
	if n != len(c.Lengths) || (len(c.Nulls) != 0 && len(c.Nulls) != n) {
		return nil, ErrCDEInvalidInput
	}
	hint := n
	if hint > 1024 {
		hint = 1024
	}
	scratch.reset(hint)
	hasNulls := len(c.Nulls) != 0
	for i := range n {
		rl := c.Lengths[i]
		if rl == 0 {
			return nil, ErrCDEInvalidInput
		}
		w := uint64(rl)
		isNull := hasNulls && c.Nulls[i] != 0
		e := scratch.getOrCreate(c.Values[i], isNull)
		e.RowCount += w
		e.Count += w
	}
	return scratch.Entries, nil
}

// ============================================================================
// Pillar 2: Dictionary-Code-Direct GROUP BY, JOIN, and = / LIKE Filtering
// ============================================================================

// CDEDictColumn stores a dictionary-encoded byte/string column in pointer-free
// flat slices. SQL NULL rows carry code CDEDictNullCode.
type CDEDictColumn struct {
	DictData    []byte
	DictOffsets []uint32 // len = numDict + 1
	Codes       []uint32 // len = numRows
}

// DictLen returns the number of distinct dictionary entries.
func (d *CDEDictColumn) DictLen() int {
	if len(d.DictOffsets) == 0 {
		return 0
	}
	return len(d.DictOffsets) - 1
}

// RowCount returns the number of logical rows.
func (d *CDEDictColumn) RowCount() int {
	return len(d.Codes)
}

// Entry returns the raw bytes of dictionary entry code.
func (d *CDEDictColumn) Entry(code uint32) ([]byte, bool) {
	if int(code) >= d.DictLen() {
		return nil, false
	}
	lo := d.DictOffsets[code]
	hi := d.DictOffsets[code+1]
	if hi < lo || int(hi) > len(d.DictData) {
		return nil, false
	}
	return d.DictData[lo:hi], true
}

// Validate checks offsets and codes fail-closed.
func (d *CDEDictColumn) Validate() error {
	if len(d.DictOffsets) == 0 {
		if len(d.DictData) != 0 {
			return ErrCDEInvalidInput
		}
		for _, c := range d.Codes {
			if c != CDEDictNullCode {
				return ErrCDEInvalidInput
			}
		}
		return nil
	}
	if d.DictOffsets[0] != 0 || uint64(d.DictOffsets[len(d.DictOffsets)-1]) != uint64(len(d.DictData)) {
		return ErrCDEInvalidInput
	}
	for i := 1; i < len(d.DictOffsets); i++ {
		if d.DictOffsets[i] < d.DictOffsets[i-1] {
			return ErrCDEInvalidInput
		}
	}
	dictN := uint32(len(d.DictOffsets) - 1)
	for _, c := range d.Codes {
		if c != CDEDictNullCode && c >= dictN {
			return ErrCDEInvalidInput
		}
	}
	return nil
}

// EncodeCDEDictColumnInto encodes rows into a flat pointer-free dictionary
// column. If nulls is non-empty, nulls[i]!=0 encodes CDEDictNullCode.
func EncodeCDEDictColumnInto(dst *CDEDictColumn, rows [][]byte, nulls []uint8) error {
	if len(nulls) != 0 && len(nulls) != len(rows) {
		return ErrCDEInvalidInput
	}
	dst.DictData = dst.DictData[:0]
	dst.DictOffsets = dst.DictOffsets[:0]
	dst.DictOffsets = append(dst.DictOffsets, 0)
	if cap(dst.Codes) < len(rows) {
		dst.Codes = make([]uint32, len(rows))
	} else {
		dst.Codes = dst.Codes[:len(rows)]
	}
	if len(rows) == 0 {
		return nil
	}
	// Pointer-free open-addressed hash table over DictData offsets.
	tableSize := 64
	slots := make([]uint32, tableSize) // 1-based dict code; 0 = empty
	mask := uint32(tableSize - 1)
	dictCount := uint32(0)
	grow := func() {
		tableSize *= 2
		slots = make([]uint32, tableSize)
		mask = uint32(tableSize - 1)
		for code := range dictCount {
			lo := dst.DictOffsets[code]
			hi := dst.DictOffsets[code+1]
			idx := cdeHashBytes(dst.DictData[lo:hi]) & mask
			for slots[idx] != 0 {
				idx = (idx + 1) & mask
			}
			slots[idx] = code + 1
		}
	}
	hasNulls := len(nulls) != 0
	for i, row := range rows {
		if hasNulls && nulls[i] != 0 {
			dst.Codes[i] = CDEDictNullCode
			continue
		}
		if (int(dictCount)+1)*4 > tableSize*3 {
			grow()
		}
		h := cdeHashBytes(row)
		idx := h & mask
		found := false
		for {
			sl := slots[idx]
			if sl == 0 {
				break
			}
			code := sl - 1
			lo := dst.DictOffsets[code]
			hi := dst.DictOffsets[code+1]
			if bytes.Equal(dst.DictData[lo:hi], row) {
				dst.Codes[i] = code
				found = true
				break
			}
			idx = (idx + 1) & mask
		}
		if !found {
			if dictCount >= CDEDictNullCode {
				return ErrCDEOverflow
			}
			dst.DictData = append(dst.DictData, row...)
			if uint64(len(dst.DictData)) > math.MaxUint32 {
				return ErrCDEOverflow
			}
			dst.DictOffsets = append(dst.DictOffsets, uint32(len(dst.DictData)))
			slots[idx] = dictCount + 1
			dst.Codes[i] = dictCount
			dictCount++
		}
	}
	return nil
}

func cdeHashBytes(b []byte) uint32 {
	// Fast FNV-1a-64 folded with Murmur-style avalanche; zero unsafe.
	h := uint64(14695981039346656037)
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return uint32(h)
}

// CDEDictFilterScratch holds the O(|dict|) compiled predicate table reused
// across queries (0 B/op, 0 allocs/op warm).
type CDEDictFilterScratch struct {
	Allow      []uint8  // len = DictLen(); 1 = matches
	Mask       []uint64 // compact bitset: 1 bit per dictionary entry
	MatchCount int      // number of matching dictionary entries
	SingleCode uint32   // valid iff MatchCount == 1
}

func (s *CDEDictFilterScratch) ensure(dictLen int) {
	if cap(s.Allow) < dictLen {
		s.Allow = make([]uint8, dictLen)
	} else {
		s.Allow = s.Allow[:dictLen]
		clear(s.Allow)
	}
	words := (dictLen + 63) >> 6
	if cap(s.Mask) < words {
		s.Mask = make([]uint64, words)
	} else {
		s.Mask = s.Mask[:words]
		clear(s.Mask)
	}
	s.MatchCount = 0
	s.SingleCode = CDEDictNoMatch
}

// PrepareEq evaluates `= needle` once over the dictionary (O(|dict|)).
func (d *CDEDictColumn) PrepareEq(needle []byte, scratch *CDEDictFilterScratch) error {
	if scratch == nil {
		return ErrCDEInvalidInput
	}
	dl := d.DictLen()
	scratch.ensure(dl)
	for code := range dl {
		lo := d.DictOffsets[code]
		hi := d.DictOffsets[code+1]
		if hi < lo || int(hi) > len(d.DictData) {
			return ErrCDEInvalidInput
		}
		if bytes.Equal(d.DictData[lo:hi], needle) {
			scratch.Allow[code] = 1
			scratch.Mask[code>>6] |= uint64(1) << (uint(code) & 63)
			scratch.MatchCount++
			scratch.SingleCode = uint32(code)
			break // dictionary entries are unique
		}
	}
	return nil
}

// PrepareEqFirstMatch finds the single dictionary code matching needle in O(|dict|).
func (d *CDEDictColumn) FindEqCode(needle []byte) (uint32, bool, error) {
	dl := d.DictLen()
	for code := range dl {
		lo := d.DictOffsets[code]
		hi := d.DictOffsets[code+1]
		if hi < lo || int(hi) > len(d.DictData) {
			return 0, false, ErrCDEInvalidInput
		}
		if bytes.Equal(d.DictData[lo:hi], needle) {
			return uint32(code), true, nil
		}
	}
	return 0, false, nil
}

// PrepareLike evaluates SQL LIKE (`%`, `_`, `\` escape) once over the
// dictionary (O(|dict|)), enabling branch-minimal array-indexed scanning over
// Codes with zero per-row string reads.
func (d *CDEDictColumn) PrepareLike(pattern []byte, scratch *CDEDictFilterScratch) error {
	if scratch == nil {
		return ErrCDEInvalidInput
	}
	dl := d.DictLen()
	scratch.ensure(dl)
	// Specialize the three hottest ClickBench LIKE shapes: %sub%, pre%, %suf.
	mode, lit := cdeClassifyLike(pattern)
	for code := range dl {
		lo := d.DictOffsets[code]
		hi := d.DictOffsets[code+1]
		if hi < lo || int(hi) > len(d.DictData) {
			return ErrCDEInvalidInput
		}
		entry := d.DictData[lo:hi]
		var ok bool
		switch mode {
		case cdeLikeAll:
			ok = true
		case cdeLikeExact:
			ok = bytes.Equal(entry, lit)
		case cdeLikePrefix:
			ok = bytes.HasPrefix(entry, lit)
		case cdeLikeSuffix:
			ok = bytes.HasSuffix(entry, lit)
		case cdeLikeContains:
			ok = bytes.Contains(entry, lit)
		default:
			ok = cdeMatchLikeGeneric(entry, pattern)
		}
		if ok {
			scratch.Allow[code] = 1
			scratch.Mask[code>>6] |= uint64(1) << (uint(code) & 63)
			scratch.MatchCount++
			scratch.SingleCode = uint32(code)
		}
	}
	return nil
}

const (
	cdeLikeGeneric = iota
	cdeLikeAll
	cdeLikeExact
	cdeLikePrefix
	cdeLikeSuffix
	cdeLikeContains
)

func cdeClassifyLike(pattern []byte) (int, []byte) {
	if len(pattern) == 0 {
		return cdeLikeExact, pattern
	}
	leadPct := pattern[0] == '%'
	if len(pattern) == 1 && leadPct {
		return cdeLikeAll, nil
	}
	trailPct := pattern[len(pattern)-1] == '%'
	start := 0
	if leadPct {
		start = 1
	}
	end := len(pattern)
	if trailPct {
		end--
	}
	if start >= end {
		return cdeLikeAll, nil
	}
	mid := pattern[start:end]
	for _, c := range mid {
		if c == '%' || c == '_' || c == '\\' {
			return cdeLikeGeneric, nil
		}
	}
	switch {
	case leadPct && trailPct:
		return cdeLikeContains, mid
	case leadPct:
		return cdeLikeSuffix, mid
	case trailPct:
		return cdeLikePrefix, mid
	default:
		return cdeLikeExact, mid
	}
}

func cdeMatchLikeGeneric(s, p []byte) bool {
	si, pi := 0, 0
	starP, starS := -1, -1
	for si < len(s) {
		if pi < len(p) {
			pc := p[pi]
			if pc == '%' {
				starP = pi
				starS = si
				pi++
				continue
			}
			if pc == '_' {
				si++
				pi++
				continue
			}
			if pc == '\\' && pi+1 < len(p) {
				pi++
				if p[pi] == s[si] {
					si++
					pi++
					continue
				}
			} else if pc == s[si] {
				si++
				pi++
				continue
			}
		}
		if starP >= 0 {
			pi = starP + 1
			starS++
			si = starS
			continue
		}
		return false
	}
	for pi < len(p) && p[pi] == '%' {
		pi++
	}
	return pi == len(p)
}

// CountMatching counts rows passing the prepared dictionary predicate directly
// on Codes with zero string reads and zero hashing, using 8-wide unrolled
// branchless bitset lookup.
func (d *CDEDictColumn) CountMatching(scratch *CDEDictFilterScratch) uint64 {
	if scratch == nil || scratch.MatchCount == 0 {
		return 0
	}
	codes := d.Codes
	n := len(codes)
	if n == 0 {
		return 0
	}
	mask := scratch.Mask
	al := uint64(len(scratch.Allow))
	if scratch.MatchCount == 1 {
		target := scratch.SingleCode
		var c0, c1, c2, c3, c4, c5, c6, c7 uint64
		i := 0
		for ; i+8 <= n; i += 8 {
			cw := codes[i : i+8 : i+8]
			if cw[0] == target {
				c0++
			}
			if cw[1] == target {
				c1++
			}
			if cw[2] == target {
				c2++
			}
			if cw[3] == target {
				c3++
			}
			if cw[4] == target {
				c4++
			}
			if cw[5] == target {
				c5++
			}
			if cw[6] == target {
				c6++
			}
			if cw[7] == target {
				c7++
			}
		}
		cnt := c0 + c1 + c2 + c3 + c4 + c5 + c6 + c7
		for ; i < n; i++ {
			if codes[i] == target {
				cnt++
			}
		}
		return cnt
	}
	if scratch.MatchCount == len(scratch.Allow) {
		var c0, c1, c2, c3, c4, c5, c6, c7 uint64
		i := 0
		for ; i+8 <= n; i += 8 {
			cw := codes[i : i+8 : i+8]
			if cw[0] != CDEDictNullCode {
				c0++
			}
			if cw[1] != CDEDictNullCode {
				c1++
			}
			if cw[2] != CDEDictNullCode {
				c2++
			}
			if cw[3] != CDEDictNullCode {
				c3++
			}
			if cw[4] != CDEDictNullCode {
				c4++
			}
			if cw[5] != CDEDictNullCode {
				c5++
			}
			if cw[6] != CDEDictNullCode {
				c6++
			}
			if cw[7] != CDEDictNullCode {
				c7++
			}
		}
		cnt := c0 + c1 + c2 + c3 + c4 + c5 + c6 + c7
		for ; i < n; i++ {
			if codes[i] != CDEDictNullCode {
				cnt++
			}
		}
		return cnt
	}
	// Single-register 64-entry dictionary fast path: 8-wide completely branchless
	// bitset lookup (exact for all uint32 codes including CDEDictNullCode).
	if len(mask) == 1 {
		m0 := mask[0]
		var c0, c1, c2, c3, c4, c5, c6, c7 uint64
		i := 0
		for ; i+8 <= n; i += 8 {
			cw := codes[i : i+8 : i+8]
			v0, v1, v2, v3 := uint64(cw[0]), uint64(cw[1]), uint64(cw[2]), uint64(cw[3])
			v4, v5, v6, v7 := uint64(cw[4]), uint64(cw[5]), uint64(cw[6]), uint64(cw[7])
			c0 += (m0 >> (v0 & 63)) & ((v0 - al) >> 63)
			c1 += (m0 >> (v1 & 63)) & ((v1 - al) >> 63)
			c2 += (m0 >> (v2 & 63)) & ((v2 - al) >> 63)
			c3 += (m0 >> (v3 & 63)) & ((v3 - al) >> 63)
			c4 += (m0 >> (v4 & 63)) & ((v4 - al) >> 63)
			c5 += (m0 >> (v5 & 63)) & ((v5 - al) >> 63)
			c6 += (m0 >> (v6 & 63)) & ((v6 - al) >> 63)
			c7 += (m0 >> (v7 & 63)) & ((v7 - al) >> 63)
		}
		cnt := c0 + c1 + c2 + c3 + c4 + c5 + c6 + c7
		for ; i < n; i++ {
			v := uint64(codes[i])
			cnt += (m0 >> (v & 63)) & ((v - al) >> 63)
		}
		return cnt
	}
	// General multi-word bitset path: 8-wide unrolled lookup (8x smaller than byte table).
	if len(mask) > 1 {
		al32 := uint32(al)
		var c0, c1, c2, c3, c4, c5, c6, c7 uint64
		i := 0
		for ; i+8 <= n; i += 8 {
			cw := codes[i : i+8 : i+8]
			v0, v1, v2, v3 := cw[0], cw[1], cw[2], cw[3]
			v4, v5, v6, v7 := cw[4], cw[5], cw[6], cw[7]
			if v0 < al32 {
				c0 += (mask[v0>>6] >> (v0 & 63)) & 1
			}
			if v1 < al32 {
				c1 += (mask[v1>>6] >> (v1 & 63)) & 1
			}
			if v2 < al32 {
				c2 += (mask[v2>>6] >> (v2 & 63)) & 1
			}
			if v3 < al32 {
				c3 += (mask[v3>>6] >> (v3 & 63)) & 1
			}
			if v4 < al32 {
				c4 += (mask[v4>>6] >> (v4 & 63)) & 1
			}
			if v5 < al32 {
				c5 += (mask[v5>>6] >> (v5 & 63)) & 1
			}
			if v6 < al32 {
				c6 += (mask[v6>>6] >> (v6 & 63)) & 1
			}
			if v7 < al32 {
				c7 += (mask[v7>>6] >> (v7 & 63)) & 1
			}
		}
		cnt := c0 + c1 + c2 + c3 + c4 + c5 + c6 + c7
		for ; i < n; i++ {
			v := codes[i]
			if v < al32 {
				cnt += (mask[v>>6] >> (v & 63)) & 1
			}
		}
		return cnt
	}
	allow := scratch.Allow
	al32 := uint32(len(allow))
	var c0, c1, c2, c3 uint64
	i := 0
	for ; i+3 < n; i += 4 {
		v0, v1, v2, v3 := codes[i], codes[i+1], codes[i+2], codes[i+3]
		if v0 < al32 {
			c0 += uint64(allow[v0])
		}
		if v1 < al32 {
			c1 += uint64(allow[v1])
		}
		if v2 < al32 {
			c2 += uint64(allow[v2])
		}
		if v3 < al32 {
			c3 += uint64(allow[v3])
		}
	}
	cnt := c0 + c1 + c2 + c3
	for ; i < n; i++ {
		if codes[i] < al32 {
			cnt += uint64(allow[codes[i]])
		}
	}
	return cnt
}

// SumMatchingI64 sums vals[i] for rows passing the prepared dictionary predicate.
func (d *CDEDictColumn) SumMatchingI64(vals []int64, scratch *CDEDictFilterScratch) (CDEInt128, uint64, error) {
	if len(vals) != len(d.Codes) || scratch == nil {
		return CDEInt128{}, 0, ErrCDEInvalidInput
	}
	if scratch.MatchCount == 0 {
		return CDEInt128{}, 0, nil
	}
	codes := d.Codes
	n := len(codes)
	var sum CDEInt128
	var cnt uint64
	if scratch.MatchCount == 1 {
		target := scratch.SingleCode
		for i, c := range codes {
			if c == target {
				sum = sum.AddInt64(vals[i])
				cnt++
			}
		}
		return sum, cnt, nil
	}
	mask := scratch.Mask
	al := uint64(len(scratch.Allow))
	if scratch.MatchCount == len(scratch.Allow) {
		for i, c := range codes {
			if c != CDEDictNullCode {
				sum = sum.AddInt64(vals[i])
				cnt++
			}
		}
		return sum, cnt, nil
	}
	if len(mask) == 1 {
		m0 := mask[0]
		const chunk = 4096
		for start := 0; start < n; start += chunk {
			end := start + chunk
			if end > n {
				end = n
			}
			var s0, s1, s2, s3 int64
			var c0, c1, c2, c3 uint64
			var mag uint64
			i := start
			for ; i+4 <= end; i += 4 {
				cw := codes[i : i+4 : i+4]
				vw := vals[i : i+4 : i+4]
				x0, x1, x2, x3 := vw[0], vw[1], vw[2], vw[3]
				mag |= uint64(x0^(x0>>63)) | uint64(x1^(x1>>63)) | uint64(x2^(x2>>63)) | uint64(x3^(x3>>63))
				u0, u1, u2, u3 := uint64(cw[0]), uint64(cw[1]), uint64(cw[2]), uint64(cw[3])
				h0 := (m0 >> (u0 & 63)) & ((u0 - al) >> 63)
				h1 := (m0 >> (u1 & 63)) & ((u1 - al) >> 63)
				h2 := (m0 >> (u2 & 63)) & ((u2 - al) >> 63)
				h3 := (m0 >> (u3 & 63)) & ((u3 - al) >> 63)
				s0 += x0 & -int64(h0)
				s1 += x1 & -int64(h1)
				s2 += x2 & -int64(h2)
				s3 += x3 & -int64(h3)
				c0 += h0
				c1 += h1
				c2 += h2
				c3 += h3
			}
			if (mag >> 50) == 0 {
				sum = sum.AddInt64(s0 + s1 + s2 + s3)
				cnt += c0 + c1 + c2 + c3
				for ; i < end; i++ {
					u := uint64(codes[i])
					if ((m0 >> (u & 63)) & ((u - al) >> 63)) != 0 {
						sum = sum.AddInt64(vals[i])
						cnt++
					}
				}
			} else {
				for j := start; j < end; j++ {
					u := uint64(codes[j])
					if ((m0 >> (u & 63)) & ((u - al) >> 63)) != 0 {
						sum = sum.AddInt64(vals[j])
						cnt++
					}
				}
			}
		}
		return sum, cnt, nil
	}
	if len(mask) > 1 {
		al32 := uint32(al)
		for i, c := range codes {
			if c < al32 && (mask[c>>6]>>(c&63))&1 != 0 {
				sum = sum.AddInt64(vals[i])
				cnt++
			}
		}
		return sum, cnt, nil
	}
	allow := scratch.Allow
	al32 := uint32(len(allow))
	for i, c := range codes {
		if c < al32 && allow[c] != 0 {
			sum = sum.AddInt64(vals[i])
			cnt++
		}
	}
	return sum, cnt, nil
}

// FilterRowIndicesInto appends matching row indices into dst using the prepared
// dictionary predicate.
func (d *CDEDictColumn) FilterRowIndicesInto(dst []uint32, scratch *CDEDictFilterScratch) []uint32 {
	if scratch == nil || scratch.MatchCount == 0 {
		return dst[:0]
	}
	codes := d.Codes
	n := len(codes)
	if n == 0 {
		return dst[:0]
	}
	if scratch.MatchCount == 1 {
		out := dst[:0]
		target := scratch.SingleCode
		for i, c := range codes {
			if c == target {
				out = append(out, uint32(i))
			}
		}
		return out
	}
	mask := scratch.Mask
	al := uint64(len(scratch.Allow))
	if len(mask) == 1 && cap(dst) >= n {
		out := dst[:n]
		m0 := mask[0]
		pos := 0
		for i, c := range codes {
			u := uint64(c)
			out[pos] = uint32(i)
			pos += int((m0 >> (u & 63)) & ((u - al) >> 63))
		}
		return out[:pos]
	}
	out := dst[:0]
	if len(mask) > 0 {
		al32 := uint32(al)
		for i, c := range codes {
			if c < al32 && (mask[c>>6]>>(c&63))&1 != 0 {
				out = append(out, uint32(i))
			}
		}
		return out
	}
	allow := scratch.Allow
	al32 := uint32(len(allow))
	for i, c := range codes {
		if c < al32 && allow[c] != 0 {
			out = append(out, uint32(i))
		}
	}
	return out
}

// CDEDictGroupScratch holds reusable direct-indexed group accumulators indexed
// straight by dictionary code (zero hashing, zero string reads, 0 allocs warm).
type CDEDictGroupScratch struct {
	Sums      []CDEInt128
	Counts    []uint64
	HasNull   bool
	NullSum   CDEInt128
	NullCount uint64
}

func (s *CDEDictGroupScratch) reset(dictLen int) {
	if cap(s.Sums) < dictLen {
		s.Sums = make([]CDEInt128, dictLen)
	} else {
		s.Sums = s.Sums[:dictLen]
		clear(s.Sums)
	}
	if cap(s.Counts) < dictLen {
		s.Counts = make([]uint64, dictLen)
	} else {
		s.Counts = s.Counts[:dictLen]
		clear(s.Counts)
	}
	s.HasNull = false
	s.NullSum = CDEInt128{}
	s.NullCount = 0
}

// GroupBySumCount computes SELECT key, SUM(val), COUNT(val) GROUP BY key
// directly by indexing flat arrays with dictionary codes — zero hashing and
// zero string accesses.
func (d *CDEDictColumn) GroupBySumCount(vals []int64, valNulls []uint8, scratch *CDEDictGroupScratch) error {
	if scratch == nil || len(vals) != len(d.Codes) {
		return ErrCDEInvalidInput
	}
	if len(valNulls) != 0 && len(valNulls) != len(vals) {
		return ErrCDEInvalidInput
	}
	dl := d.DictLen()
	scratch.reset(dl)
	codes := d.Codes
	sums := scratch.Sums
	counts := scratch.Counts
	udl := uint32(dl)
	if len(valNulls) == 0 {
		for i, c := range codes {
			if c == CDEDictNullCode {
				scratch.HasNull = true
				scratch.NullSum = scratch.NullSum.AddInt64(vals[i])
				scratch.NullCount++
				continue
			}
			if c >= udl {
				return ErrCDEInvalidInput
			}
			sums[c] = sums[c].AddInt64(vals[i])
			counts[c]++
		}
		return nil
	}
	for i, c := range codes {
		if valNulls[i] != 0 {
			if c == CDEDictNullCode {
				scratch.HasNull = true
			}
			continue
		}
		if c == CDEDictNullCode {
			scratch.HasNull = true
			scratch.NullSum = scratch.NullSum.AddInt64(vals[i])
			scratch.NullCount++
			continue
		}
		if c >= udl {
			return ErrCDEInvalidInput
		}
		sums[c] = sums[c].AddInt64(vals[i])
		counts[c]++
	}
	return nil
}

// CDEJoinPair holds one matching (leftRow, rightRow) pair.
type CDEJoinPair struct {
	LeftRow  uint32
	RightRow uint32
}

// CDEDictJoinScratch holds reusable flat pointer-free buffers for
// dictionary-code-direct equijoin (0 B/op, 0 allocs/op warm).
type CDEDictJoinScratch struct {
	slots       []uint32 // hash table over left dict entries (1-based code)
	mask        uint32
	rightToLeft []uint32 // maps right dict code -> left dict code or CDEDictNoMatch
	leftCounts  []uint32 // frequency of each left dict code
	leftOffsets []uint32 // CSR offsets (len = leftDictLen + 1)
	leftCursor  []uint32 // write cursor during scatter
	leftRowIDs  []uint32 // packed left row IDs grouped by left dict code
}

func (s *CDEDictJoinScratch) prepare(left, right *CDEDictColumn) error {
	lDict := left.DictLen()
	rDict := right.DictLen()
	need := 16
	for need*3 < (lDict+1)*4 {
		need <<= 1
	}
	if len(s.slots) < need {
		s.slots = make([]uint32, need)
	} else {
		clear(s.slots[:need])
	}
	s.mask = uint32(need - 1)
	// Index left dictionary entries once: O(|leftDict|).
	for code := range lDict {
		lo := left.DictOffsets[code]
		hi := left.DictOffsets[code+1]
		if hi < lo || int(hi) > len(left.DictData) {
			return ErrCDEInvalidInput
		}
		idx := cdeHashBytes(left.DictData[lo:hi]) & s.mask
		for s.slots[idx] != 0 {
			idx = (idx + 1) & s.mask
		}
		s.slots[idx] = uint32(code + 1)
	}
	// Remap right dictionary codes to left dictionary codes once: O(|rightDict|).
	if cap(s.rightToLeft) < rDict {
		s.rightToLeft = make([]uint32, rDict)
	} else {
		s.rightToLeft = s.rightToLeft[:rDict]
	}
	for rc := range rDict {
		lo := right.DictOffsets[rc]
		hi := right.DictOffsets[rc+1]
		if hi < lo || int(hi) > len(right.DictData) {
			return ErrCDEInvalidInput
		}
		key := right.DictData[lo:hi]
		idx := cdeHashBytes(key) & s.mask
		mapped := CDEDictNoMatch
		for {
			sl := s.slots[idx]
			if sl == 0 {
				break
			}
			lc := sl - 1
			llo := left.DictOffsets[lc]
			lhi := left.DictOffsets[lc+1]
			if bytes.Equal(left.DictData[llo:lhi], key) {
				mapped = lc
				break
			}
			idx = (idx + 1) & s.mask
		}
		s.rightToLeft[rc] = mapped
	}
	// Build direct code-indexed counts over left.
	if cap(s.leftCounts) < lDict {
		s.leftCounts = make([]uint32, lDict)
	} else {
		s.leftCounts = s.leftCounts[:lDict]
		clear(s.leftCounts)
	}
	ulDict := uint32(lDict)
	for _, c := range left.Codes {
		if c == CDEDictNullCode {
			continue
		}
		if c >= ulDict {
			return ErrCDEInvalidInput
		}
		s.leftCounts[c]++
	}
	return nil
}

// JoinCount returns the exact inner-equijoin row count between left and right
// without hashing or touching strings per row. SQL NULL != NULL.
func CDEDictJoinCount(left, right *CDEDictColumn, scratch *CDEDictJoinScratch) (uint64, error) {
	if left == nil || right == nil || scratch == nil {
		return 0, ErrCDEInvalidInput
	}
	if err := scratch.prepare(left, right); err != nil {
		return 0, err
	}
	rDict := uint32(right.DictLen())
	rtl := scratch.rightToLeft
	counts := scratch.leftCounts
	var total uint64
	for _, rc := range right.Codes {
		if rc == CDEDictNullCode {
			continue
		}
		if rc >= rDict {
			return 0, ErrCDEInvalidInput
		}
		lc := rtl[rc]
		if lc != CDEDictNoMatch {
			total += uint64(counts[lc])
		}
	}
	return total, nil
}

// JoinPairsInto emits all matching (leftRow, rightRow) inner-equijoin pairs
// using direct dictionary-code CSR lookup (zero per-row hashing or string
// compares).
func CDEDictJoinPairsInto(dst []CDEJoinPair, left, right *CDEDictColumn, scratch *CDEDictJoinScratch) ([]CDEJoinPair, error) {
	if left == nil || right == nil || scratch == nil {
		return dst[:0], ErrCDEInvalidInput
	}
	if err := scratch.prepare(left, right); err != nil {
		return dst[:0], err
	}
	lDict := left.DictLen()
	if cap(scratch.leftOffsets) < lDict+1 {
		scratch.leftOffsets = make([]uint32, lDict+1)
	} else {
		scratch.leftOffsets = scratch.leftOffsets[:lDict+1]
	}
	if cap(scratch.leftCursor) < lDict {
		scratch.leftCursor = make([]uint32, lDict)
	} else {
		scratch.leftCursor = scratch.leftCursor[:lDict]
	}
	var off uint32
	for c := range lDict {
		scratch.leftOffsets[c] = off
		scratch.leftCursor[c] = off
		off += scratch.leftCounts[c]
	}
	scratch.leftOffsets[lDict] = off
	if cap(scratch.leftRowIDs) < int(off) {
		scratch.leftRowIDs = make([]uint32, off)
	} else {
		scratch.leftRowIDs = scratch.leftRowIDs[:off]
	}
	for i, c := range left.Codes {
		if c == CDEDictNullCode {
			continue
		}
		pos := scratch.leftCursor[c]
		scratch.leftRowIDs[pos] = uint32(i)
		scratch.leftCursor[c] = pos + 1
	}
	out := dst[:0]
	rDict := uint32(right.DictLen())
	rtl := scratch.rightToLeft
	offsets := scratch.leftOffsets
	rowIDs := scratch.leftRowIDs
	for ri, rc := range right.Codes {
		if rc == CDEDictNullCode {
			continue
		}
		if rc >= rDict {
			return out[:0], ErrCDEInvalidInput
		}
		lc := rtl[rc]
		if lc == CDEDictNoMatch {
			continue
		}
		lo := offsets[lc]
		hi := offsets[lc+1]
		for p := lo; p < hi; p++ {
			out = append(out, CDEJoinPair{LeftRow: rowIDs[p], RightRow: uint32(ri)})
		}
	}
	return out, nil
}

// ============================================================================
// Pillar 3: FSST-Compressed Symbol-Space Equality & Prefix Filtering
// ============================================================================

// CDEFSSTColumn stores strings compressed with a 1..8-byte FSST symbol table
// (code 255 escapes one literal byte). All storage is flat and pointer-free.
type CDEFSSTColumn struct {
	SymCount uint16
	SymLen   [cdeFSSTMaxSymbols]uint8
	SymBytes [cdeFSSTMaxSymbols][cdeFSSTMaxSymLen]byte
	Data     []byte
	Offsets  []uint32 // len = numRows + 1
	Nulls    []uint64 // optional bitset (len == 0 means no SQL NULLs)
}

// RowCount returns the number of logical rows.
func (f *CDEFSSTColumn) RowCount() int {
	if len(f.Offsets) == 0 {
		return 0
	}
	return len(f.Offsets) - 1
}

func (f *CDEFSSTColumn) isNull(row int) bool {
	if len(f.Nulls) == 0 {
		return false
	}
	return (f.Nulls[row>>6] & (uint64(1) << (uint(row) & 63))) != 0
}

// Validate checks offsets, symbol lengths, codes, and truncated escapes fail-closed.
func (f *CDEFSSTColumn) Validate() error {
	if f.SymCount > cdeFSSTMaxSymbols {
		return ErrCDEInvalidInput
	}
	for i := range int(f.SymCount) {
		l := f.SymLen[i]
		if l == 0 || l > cdeFSSTMaxSymLen {
			return ErrCDEInvalidInput
		}
	}
	if len(f.Offsets) == 0 {
		if len(f.Data) != 0 {
			return ErrCDEInvalidInput
		}
		return nil
	}
	if f.Offsets[0] != 0 || uint64(f.Offsets[len(f.Offsets)-1]) != uint64(len(f.Data)) {
		return ErrCDEInvalidInput
	}
	if len(f.Nulls) != 0 && len(f.Nulls) < (f.RowCount()+63)/64 {
		return ErrCDEInvalidInput
	}
	for i := 1; i < len(f.Offsets); i++ {
		lo := f.Offsets[i-1]
		hi := f.Offsets[i]
		if hi < lo {
			return ErrCDEInvalidInput
		}
		if f.isNull(i - 1) {
			continue
		}
		enc := f.Data[lo:hi]
		for p := 0; p < len(enc); {
			c := enc[p]
			if c == cdeFSSTEscapeCode {
				if p+1 >= len(enc) {
					return ErrCDEInvalidInput
				}
				p += 2
				continue
			}
			if uint16(c) >= f.SymCount {
				return ErrCDEInvalidInput
			}
			p++
		}
	}
	return nil
}

// DecodeRowInto decodes one FSST-encoded row into dst.
func (f *CDEFSSTColumn) DecodeRowInto(dst []byte, row int) ([]byte, bool, error) {
	if row < 0 || row >= f.RowCount() {
		return dst[:0], false, ErrCDEInvalidInput
	}
	if f.isNull(row) {
		return dst[:0], true, nil
	}
	lo := f.Offsets[row]
	hi := f.Offsets[row+1]
	if hi < lo || uint64(hi) > uint64(len(f.Data)) {
		return dst[:0], false, ErrCDEInvalidInput
	}
	enc := f.Data[lo:hi]
	out := dst[:0]
	for p := 0; p < len(enc); {
		c := enc[p]
		if c == cdeFSSTEscapeCode {
			if p+1 >= len(enc) {
				return out[:0], false, ErrCDEInvalidInput
			}
			out = append(out, enc[p+1])
			p += 2
			continue
		}
		if uint16(c) >= f.SymCount {
			return out[:0], false, ErrCDEInvalidInput
		}
		sl := f.SymLen[c]
		out = append(out, f.SymBytes[c][:sl]...)
		p++
	}
	return out, false, nil
}

type cdeFSSTSym struct {
	val uint64
	len uint8
}

type cdeFSSTCountEntry struct {
	val    uint64
	count  uint32
	genLen uint32
}

type cdeFSSTCand struct {
	sym  cdeFSSTSym
	gain uint64
}

// EncodeCDEFSSTColumnInto trains an FSST symbol table over rows (up to 16 KiB
// sample, 5 generations of greedy gain selection) and encodes all rows into dst.
func EncodeCDEFSSTColumnInto(dst *CDEFSSTColumn, rows [][]byte, nulls []uint8) error {
	if len(nulls) != 0 && len(nulls) != len(rows) {
		return ErrCDEInvalidInput
	}
	dst.SymCount = 0
	dst.Data = dst.Data[:0]
	dst.Offsets = dst.Offsets[:0]
	dst.Offsets = append(dst.Offsets, 0)
	dst.Nulls = dst.Nulls[:0]
	if len(rows) == 0 {
		return nil
	}
	hasNulls := false
	for _, nf := range nulls {
		if nf != 0 {
			hasNulls = true
			break
		}
	}
	if hasNulls {
		words := (len(rows) + 63) / 64
		if cap(dst.Nulls) < words {
			dst.Nulls = make([]uint64, words)
		} else {
			dst.Nulls = dst.Nulls[:words]
			clear(dst.Nulls)
		}
		for i, nf := range nulls {
			if nf != 0 {
				dst.Nulls[i>>6] |= uint64(1) << (uint(i) & 63)
			}
		}
	}

	// Collect sample up to cdeFSSTSampleCap.
	sample := make([]byte, 0, cdeFSSTSampleCap)
	var sampleRows [][]byte
	for i, r := range rows {
		if hasNulls && nulls[i] != 0 {
			continue
		}
		if len(r) == 0 {
			continue
		}
		if len(sample)+len(r) > cdeFSSTSampleCap {
			if len(sample) == 0 {
				sampleRows = append(sampleRows, r[:cdeFSSTSampleCap])
			}
			break
		}
		sampleRows = append(sampleRows, r)
		sample = append(sample, r...)
	}

	// Build symbol table via multi-generation FSST training.
	syms, symCount := cdeTrainFSST(sampleRows)
	dst.SymCount = uint16(symCount)
	var lut [256][]uint8 // candidate symbol codes sorted longest-first per first byte
	for c := range symCount {
		s := syms[c]
		dst.SymLen[c] = s.len
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], s.val)
		copy(dst.SymBytes[c][:s.len], buf[:s.len])
		fb := buf[0]
		lut[fb] = append(lut[fb], uint8(c))
	}
	// Sort each bucket longest-first (tie-break by smaller code).
	for fb := range 256 {
		b := lut[fb]
		for i := 1; i < len(b); i++ {
			cur := b[i]
			cl := dst.SymLen[cur]
			j := i - 1
			for j >= 0 && dst.SymLen[b[j]] < cl {
				b[j+1] = b[j]
				j--
			}
			b[j+1] = cur
		}
	}

	// Encode all rows greedily (longest matching symbol wins).
	for i, r := range rows {
		if hasNulls && nulls[i] != 0 {
			dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))
			continue
		}
		for p := 0; p < len(r); {
			rem := r[p:]
			bestCode := -1
			bestLen := 0
			for _, code := range lut[rem[0]] {
				sl := int(dst.SymLen[code])
				if sl <= len(rem) && sl > bestLen && bytes.Equal(dst.SymBytes[code][:sl], rem[:sl]) {
					bestCode = int(code)
					bestLen = sl
					break // bucket is sorted longest-first
				}
			}
			if bestCode >= 0 {
				dst.Data = append(dst.Data, byte(bestCode))
				p += bestLen
			} else {
				dst.Data = append(dst.Data, cdeFSSTEscapeCode, rem[0])
				p++
			}
		}
		if uint64(len(dst.Data)) > math.MaxUint32 {
			return ErrCDEOverflow
		}
		dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))
	}
	return nil
}

func cdeMixSym(val uint64, l uint8) uint32 {
	x := (val ^ (uint64(l) * 0x9e3779b97f4a7c15)) * 0xbf58476d1ce4e5b9
	x ^= x >> 29
	return uint32(x)
}

func cdeTrainFSST(sampleRows [][]byte) ([cdeFSSTMaxSymbols]cdeFSSTSym, int) {
	var syms [cdeFSSTMaxSymbols]cdeFSSTSym
	if len(sampleRows) == 0 {
		return syms, 0
	}
	// Seed with most frequent 1-byte symbols.
	var freq [256]uint32
	for _, r := range sampleRows {
		for _, b := range r {
			freq[b]++
		}
	}
	type bc struct {
		b byte
		c uint32
	}
	var bytesRank [256]bc
	nBytes := 0
	for b := range 256 {
		if freq[b] > 0 {
			bytesRank[nBytes] = bc{b: byte(b), c: freq[b]}
			nBytes++
		}
	}
	for i := 1; i < nBytes; i++ {
		cur := bytesRank[i]
		j := i - 1
		for j >= 0 && bytesRank[j].c < cur.c {
			bytesRank[j+1] = bytesRank[j]
			j--
		}
		bytesRank[j+1] = cur
	}
	symCount := nBytes
	if symCount > cdeFSSTMaxSymbols {
		symCount = cdeFSSTMaxSymbols
	}
	for i := range symCount {
		syms[i] = cdeFSSTSym{val: uint64(bytesRank[i].b), len: 1}
	}

	// Fast generation loop counting single symbols and adjacent pairs.
	slots := make([]cdeFSSTCountEntry, 2048)
	mask := uint32(len(slots) - 1)
	active := make([]uint32, 0, 512)
	var gen uint32
	var lut [256][]uint8
	var symBytes [cdeFSSTMaxSymbols][8]byte
	var symLens [cdeFSSTMaxSymbols]uint8

	incSym := func(s cdeFSSTSym) {
		if s.len == 0 || s.len > 8 {
			return
		}
		if (len(active)+1)*2 > len(slots) {
			newSlots := make([]cdeFSSTCountEntry, len(slots)*2)
			newMask := uint32(len(newSlots) - 1)
			for ai, idx := range active {
				e := slots[idx]
				if e.genLen>>4 != gen {
					continue
				}
				ni := cdeMixSym(e.val, uint8(e.genLen&0xf)) & newMask
				for newSlots[ni].genLen>>4 == gen {
					ni = (ni + 1) & newMask
				}
				newSlots[ni] = e
				active[ai] = ni
			}
			slots = newSlots
			mask = newMask
		}
		gl := (gen << 4) | uint32(s.len)
		idx := cdeMixSym(s.val, s.len) & mask
		for {
			e := &slots[idx]
			if e.genLen>>4 != gen {
				e.val = s.val
				e.count = 1
				e.genLen = gl
				active = append(active, idx)
				return
			}
			if e.genLen == gl && e.val == s.val {
				e.count++
				return
			}
			idx = (idx + 1) & mask
		}
	}

	cands := make([]cdeFSSTCand, 0, 1024)
	for range cdeFSSTGenerations {
		gen++
		if gen >= cdeFSSTMaxGen {
			clear(slots)
			gen = 1
		}
		active = active[:0]
		for fb := range 256 {
			lut[fb] = lut[fb][:0]
		}
		for c := range symCount {
			s := syms[c]
			symLens[c] = s.len
			binary.LittleEndian.PutUint64(symBytes[c][:], s.val)
			fb := symBytes[c][0]
			lut[fb] = append(lut[fb], uint8(c))
		}
		for fb := range 256 {
			b := lut[fb]
			for i := 1; i < len(b); i++ {
				cur := b[i]
				cl := symLens[cur]
				j := i - 1
				for j >= 0 && symLens[b[j]] < cl {
					b[j+1] = b[j]
					j--
				}
				b[j+1] = cur
			}
		}
		for _, r := range sampleRows {
			var prev cdeFSSTSym
			for p := 0; p < len(r); {
				rem := r[p:]
				var cur cdeFSSTSym
				found := false
				for _, code := range lut[rem[0]] {
					sl := int(symLens[code])
					if sl <= len(rem) && bytes.Equal(symBytes[code][:sl], rem[:sl]) {
						cur = syms[code]
						p += sl
						found = true
						break
					}
				}
				if !found {
					cur = cdeFSSTSym{val: uint64(rem[0]), len: 1}
					p++
				}
				incSym(cur)
				if prev.len > 0 && prev.len+cur.len <= cdeFSSTMaxSymLen {
					merged := cdeFSSTSym{
						val: prev.val | (cur.val << (uint(prev.len) * 8)),
						len: prev.len + cur.len,
					}
					incSym(merged)
				}
				prev = cur
			}
		}
		cands = cands[:0]
		for _, idx := range active {
			e := slots[idx]
			if e.genLen>>4 != gen {
				continue
			}
			sl := uint8(e.genLen & 0xf)
			gain := uint64(e.count) * uint64(sl)
			if sl == 1 {
				gain = uint64(e.count)
			}
			cands = append(cands, cdeFSSTCand{
				sym:  cdeFSSTSym{val: e.val, len: sl},
				gain: gain,
			})
		}
		// Partial top-255 selection via simple insertion/quicksort-free top pass
		// (active is bounded by sample size).
		if len(cands) > 1 {
			cdeSortCandidatesDesc(cands)
		}
		symCount = len(cands)
		if symCount > cdeFSSTMaxSymbols {
			symCount = cdeFSSTMaxSymbols
		}
		for i := range symCount {
			syms[i] = cands[i].sym
		}
	}
	return syms, symCount
}

func cdeSortCandidatesDesc(cands []cdeFSSTCand) {
	// Heapsort placing highest-gain symbols first: pure safe Go, zero extra
	// allocs, O(n log n) worst case.
	n := len(cands)
	worse := func(a, b cdeFSSTCand) bool {
		if a.gain != b.gain {
			return a.gain < b.gain
		}
		if a.sym.len != b.sym.len {
			return a.sym.len < b.sym.len
		}
		return a.sym.val > b.sym.val
	}
	siftDown := func(root, end int) {
		for {
			child := 2*root + 1
			if child >= end {
				return
			}
			if child+1 < end && worse(cands[child+1], cands[child]) {
				child++
			}
			if !worse(cands[child], cands[root]) {
				return
			}
			cands[root], cands[child] = cands[child], cands[root]
			root = child
		}
	}
	for i := n/2 - 1; i >= 0; i-- {
		siftDown(i, n)
	}
	for end := n - 1; end > 0; end-- {
		cands[0], cands[end] = cands[end], cands[0]
		siftDown(0, end)
	}
}

// CDEFSSTFilterScratch holds reusable symbol-space precomputation tables for
// zero-allocation FSST equality and prefix filtering (0 B/op, 0 allocs/op warm).
type CDEFSSTFilterScratch struct {
	// firstCodeOK[c] != 0 iff encoded first code c can possibly start a match.
	firstCodeOK [256]uint8
	// FirstCodeRejected counts rows rejected on their very first code byte
	// without consulting the symbol table.
	FirstCodeRejected uint64
	// SymbolChecked counts rows that passed byte-0 screening and were verified
	// directly in symbol space (without allocating or writing a decode buffer).
	SymbolChecked uint64
}

func (f *CDEFSSTColumn) prepareFirstCodeTable(target []byte, isPrefix bool, scratch *CDEFSSTFilterScratch) {
	clear(scratch.firstCodeOK[:])
	if len(target) == 0 {
		return
	}
	t0 := target[0]
	// Escape code can match iff the escaped byte equals target[0].
	scratch.firstCodeOK[cdeFSSTEscapeCode] = 1
	sc := int(f.SymCount)
	for c := range sc {
		sl := int(f.SymLen[c])
		if sl == 0 {
			continue
		}
		if f.SymBytes[c][0] != t0 {
			continue
		}
		if isPrefix {
			// A symbol can start a prefix match if it is a prefix of target OR
			// target is a prefix of the symbol.
			cmpLen := sl
			if len(target) < cmpLen {
				cmpLen = len(target)
			}
			if bytes.Equal(f.SymBytes[c][:cmpLen], target[:cmpLen]) {
				scratch.firstCodeOK[c] = 1
			}
		} else {
			// For equality, the first symbol cannot be longer than target.
			if sl <= len(target) && bytes.Equal(f.SymBytes[c][:sl], target[:sl]) {
				scratch.firstCodeOK[c] = 1
			}
		}
	}
}

// FilterEqCount counts rows equal to needle directly in FSST symbol space —
// zero decompression buffer, zero heap allocs. Guaranteed zero false negatives
// and zero false positives even on non-canonical FSST encodings.
func (f *CDEFSSTColumn) FilterEqCount(needle []byte, scratch *CDEFSSTFilterScratch) (uint64, error) {
	if scratch == nil {
		return 0, ErrCDEInvalidInput
	}
	scratch.FirstCodeRejected = 0
	scratch.SymbolChecked = 0
	nRows := f.RowCount()
	if nRows == 0 {
		return 0, nil
	}
	if len(needle) == 0 {
		var cnt uint64
		for r := range nRows {
			if f.isNull(r) {
				continue
			}
			if f.Offsets[r] == f.Offsets[r+1] {
				cnt++
			}
		}
		return cnt, nil
	}
	f.prepareFirstCodeTable(needle, false, scratch)
	nLen := len(needle)
	n0 := needle[0]
	data := f.Data
	offsets := f.Offsets
	sc := f.SymCount
	hasNulls := len(f.Nulls) != 0
	var cnt uint64
	for r := range nRows {
		if hasNulls && f.isNull(r) {
			continue
		}
		lo := offsets[r]
		hi := offsets[r+1]
		if hi == lo {
			scratch.FirstCodeRejected++
			continue
		}
		c0 := data[lo]
		if scratch.firstCodeOK[c0] == 0 {
			scratch.FirstCodeRejected++
			continue
		}
		if c0 == cdeFSSTEscapeCode {
			if lo+1 >= hi {
				return 0, ErrCDEInvalidInput
			}
			if data[lo+1] != n0 {
				scratch.FirstCodeRejected++
				continue
			}
		}
		scratch.SymbolChecked++
		if matched, err := f.matchRowEq(data[lo:hi], needle, nLen, sc); err != nil {
			return 0, err
		} else if matched {
			cnt++
		}
	}
	return cnt, nil
}

// FilterEqIndicesInto appends row indices equal to needle directly in FSST
// symbol space into dst.
func (f *CDEFSSTColumn) FilterEqIndicesInto(dst []uint32, needle []byte, scratch *CDEFSSTFilterScratch) ([]uint32, error) {
	if scratch == nil {
		return dst[:0], ErrCDEInvalidInput
	}
	scratch.FirstCodeRejected = 0
	scratch.SymbolChecked = 0
	out := dst[:0]
	nRows := f.RowCount()
	if nRows == 0 {
		return out, nil
	}
	if len(needle) == 0 {
		for r := range nRows {
			if f.isNull(r) {
				continue
			}
			if f.Offsets[r] == f.Offsets[r+1] {
				out = append(out, uint32(r))
			}
		}
		return out, nil
	}
	f.prepareFirstCodeTable(needle, false, scratch)
	nLen := len(needle)
	n0 := needle[0]
	data := f.Data
	offsets := f.Offsets
	sc := f.SymCount
	hasNulls := len(f.Nulls) != 0
	for r := range nRows {
		if hasNulls && f.isNull(r) {
			continue
		}
		lo := offsets[r]
		hi := offsets[r+1]
		if hi == lo {
			scratch.FirstCodeRejected++
			continue
		}
		c0 := data[lo]
		if scratch.firstCodeOK[c0] == 0 {
			scratch.FirstCodeRejected++
			continue
		}
		if c0 == cdeFSSTEscapeCode {
			if lo+1 >= hi {
				return out[:0], ErrCDEInvalidInput
			}
			if data[lo+1] != n0 {
				scratch.FirstCodeRejected++
				continue
			}
		}
		scratch.SymbolChecked++
		if matched, err := f.matchRowEq(data[lo:hi], needle, nLen, sc); err != nil {
			return out[:0], err
		} else if matched {
			out = append(out, uint32(r))
		}
	}
	return out, nil
}

func (f *CDEFSSTColumn) matchRowEq(enc, needle []byte, nLen int, sc uint16) (bool, error) {
	pos := 0
	for p := 0; p < len(enc); {
		c := enc[p]
		if c == cdeFSSTEscapeCode {
			if p+1 >= len(enc) {
				return false, ErrCDEInvalidInput
			}
			if pos >= nLen || enc[p+1] != needle[pos] {
				return false, nil
			}
			pos++
			p += 2
			continue
		}
		if uint16(c) >= sc {
			return false, ErrCDEInvalidInput
		}
		sl := int(f.SymLen[c])
		if pos+sl > nLen || !bytes.Equal(f.SymBytes[c][:sl], needle[pos:pos+sl]) {
			return false, nil
		}
		pos += sl
		p++
	}
	return pos == nLen, nil
}

// FilterPrefixCount counts non-null rows starting with prefix directly in FSST
// symbol space — stops at the first mismatch or as soon as prefix is matched.
func (f *CDEFSSTColumn) FilterPrefixCount(prefix []byte, scratch *CDEFSSTFilterScratch) (uint64, error) {
	if scratch == nil {
		return 0, ErrCDEInvalidInput
	}
	scratch.FirstCodeRejected = 0
	scratch.SymbolChecked = 0
	nRows := f.RowCount()
	if nRows == 0 {
		return 0, nil
	}
	if len(prefix) == 0 {
		if len(f.Nulls) == 0 {
			return uint64(nRows), nil
		}
		var cnt uint64
		for r := range nRows {
			if !f.isNull(r) {
				cnt++
			}
		}
		return cnt, nil
	}
	f.prepareFirstCodeTable(prefix, true, scratch)
	pLen := len(prefix)
	p0 := prefix[0]
	data := f.Data
	offsets := f.Offsets
	sc := f.SymCount
	hasNulls := len(f.Nulls) != 0
	var cnt uint64
	for r := range nRows {
		if hasNulls && f.isNull(r) {
			continue
		}
		lo := offsets[r]
		hi := offsets[r+1]
		if hi == lo {
			scratch.FirstCodeRejected++
			continue
		}
		c0 := data[lo]
		if scratch.firstCodeOK[c0] == 0 {
			scratch.FirstCodeRejected++
			continue
		}
		if c0 == cdeFSSTEscapeCode {
			if lo+1 >= hi {
				return 0, ErrCDEInvalidInput
			}
			if data[lo+1] != p0 {
				scratch.FirstCodeRejected++
				continue
			}
		}
		scratch.SymbolChecked++
		if matched, err := f.matchRowPrefix(data[lo:hi], prefix, pLen, sc); err != nil {
			return 0, err
		} else if matched {
			cnt++
		}
	}
	return cnt, nil
}

func (f *CDEFSSTColumn) matchRowPrefix(enc, prefix []byte, pLen int, sc uint16) (bool, error) {
	pos := 0
	for p := 0; p < len(enc); {
		c := enc[p]
		if c == cdeFSSTEscapeCode {
			if p+1 >= len(enc) {
				return false, ErrCDEInvalidInput
			}
			if enc[p+1] != prefix[pos] {
				return false, nil
			}
			pos++
			if pos == pLen {
				return true, nil
			}
			p += 2
			continue
		}
		if uint16(c) >= sc {
			return false, ErrCDEInvalidInput
		}
		sl := int(f.SymLen[c])
		rem := pLen - pos
		if sl >= rem {
			return bytes.Equal(f.SymBytes[c][:rem], prefix[pos:pLen]), nil
		}
		if !bytes.Equal(f.SymBytes[c][:sl], prefix[pos:pos+sl]) {
			return false, nil
		}
		pos += sl
		p++
	}
	return false, nil
}

// ============================================================================
// Pillar 4: FOR & FOR-Delta-Direct SUM (Zero []int64 Materialization)
// ============================================================================

// CDEFORColumn stores bitpacked Frame-of-Reference unsigned offsets from Base.
// Exact 128-bit sum holds unconditionally for all int64 values (including
// MinInt64/MaxInt64): SUM = nonNullCount * Base + SUM(offsets).
type CDEFORColumn struct {
	Base     int64
	BitWidth uint8
	RowCount int
	Packed   []byte
	Nulls    []uint64 // optional bitset; NULL rows store offset 0
}

// EncodeCDEFORColumnInto encodes vals into a bitpacked FOR column (0 allocs warm).
func EncodeCDEFORColumnInto(dst *CDEFORColumn, vals []int64, nulls []uint8) error {
	if len(nulls) != 0 && len(nulls) != len(vals) {
		return ErrCDEInvalidInput
	}
	dst.RowCount = len(vals)
	dst.Packed = dst.Packed[:0]
	dst.Nulls = dst.Nulls[:0]
	dst.Base = 0
	dst.BitWidth = 0
	if len(vals) == 0 {
		return nil
	}
	hasNulls := false
	hasValid := false
	var minV, maxV int64
	for i, v := range vals {
		if len(nulls) != 0 && nulls[i] != 0 {
			hasNulls = true
			continue
		}
		if !hasValid {
			minV = v
			maxV = v
			hasValid = true
		} else {
			if v < minV {
				minV = v
			}
			if v > maxV {
				maxV = v
			}
		}
	}
	if hasNulls {
		words := (len(vals) + 63) / 64
		if cap(dst.Nulls) < words {
			dst.Nulls = make([]uint64, words)
		} else {
			dst.Nulls = dst.Nulls[:words]
			clear(dst.Nulls)
		}
		for i, nf := range nulls {
			if nf != 0 {
				dst.Nulls[i>>6] |= uint64(1) << (uint(i) & 63)
			}
		}
	}
	if !hasValid {
		return nil
	}
	dst.Base = minV
	span := uint64(maxV) - uint64(minV)
	bw := uint8(bits.Len64(span))
	dst.BitWidth = bw
	if bw == 0 {
		return nil
	}
	need, ok := cdeBitpackByteLen(len(vals), bw)
	if !ok {
		return ErrCDEOverflow
	}
	if cap(dst.Packed) < need {
		dst.Packed = make([]byte, need)
	} else {
		dst.Packed = dst.Packed[:need]
		clear(dst.Packed)
	}
	cdePackOffsets(dst.Packed, vals, dst.Nulls, minV, bw)
	return nil
}

func cdeBitpackByteLen(count int, bw uint8) (int, bool) {
	if count < 0 || bw > 64 {
		return 0, false
	}
	if count == 0 || bw == 0 {
		return 0, true
	}
	hi, lo := bits.Mul64(uint64(count), uint64(bw))
	if hi != 0 || lo > uint64(math.MaxInt-7) {
		return 0, false
	}
	return int((lo + 7) >> 3), true
}

func cdePackOffsets(dst []byte, vals []int64, nulls []uint64, base int64, bw uint8) {
	hasNulls := len(nulls) != 0
	ub := uint64(base)
	switch bw {
	case 8:
		for i, v := range vals {
			if hasNulls && (nulls[i>>6]&(uint64(1)<<(uint(i)&63))) != 0 {
				dst[i] = 0
				continue
			}
			dst[i] = byte(uint64(v) - ub)
		}
		return
	case 16:
		for i, v := range vals {
			var off uint16
			if !hasNulls || (nulls[i>>6]&(uint64(1)<<(uint(i)&63))) == 0 {
				off = uint16(uint64(v) - ub)
			}
			binary.LittleEndian.PutUint16(dst[i*2:i*2+2], off)
		}
		return
	case 32:
		for i, v := range vals {
			var off uint32
			if !hasNulls || (nulls[i>>6]&(uint64(1)<<(uint(i)&63))) == 0 {
				off = uint32(uint64(v) - ub)
			}
			binary.LittleEndian.PutUint32(dst[i*4:i*4+4], off)
		}
		return
	case 64:
		for i, v := range vals {
			var off uint64
			if !hasNulls || (nulls[i>>6]&(uint64(1)<<(uint(i)&63))) == 0 {
				off = uint64(v) - ub
			}
			binary.LittleEndian.PutUint64(dst[i*8:i*8+8], off)
		}
		return
	}
	var bitPos uint64
	for i, v := range vals {
		var off uint64
		if !hasNulls || (nulls[i>>6]&(uint64(1)<<(uint(i)&63))) == 0 {
			off = uint64(v) - ub
		}
		byteIdx := int(bitPos >> 3)
		shift := uint(bitPos & 7)
		rem := bw
		val := off
		for rem > 0 {
			take := uint8(8 - shift)
			if take > rem {
				take = rem
			}
			dst[byteIdx] |= byte((val & ((uint64(1) << take) - 1)) << shift)
			val >>= take
			rem -= take
			byteIdx++
			shift = 0
		}
		bitPos += uint64(bw)
	}
}

// Sum computes exact 128-bit SUM and non-null COUNT directly over bitpacked
// FOR offsets using N*base + SUM(offsets) — zero []int64 materialization.
func (c *CDEFORColumn) Sum() (CDEInt128, uint64, error) {
	n := c.RowCount
	if n < 0 || c.BitWidth > 64 {
		return CDEInt128{}, 0, ErrCDEInvalidInput
	}
	if n == 0 {
		return CDEInt128{}, 0, nil
	}
	valid := uint64(n)
	if len(c.Nulls) != 0 {
		needWords := (n + 63) / 64
		if len(c.Nulls) < needWords {
			return CDEInt128{}, 0, ErrCDEInvalidInput
		}
		var nullCnt uint64
		for i := range needWords - 1 {
			nullCnt += uint64(bits.OnesCount64(c.Nulls[i]))
		}
		lastMask := ^uint64(0)
		if rem := uint(n) & 63; rem != 0 {
			lastMask = (uint64(1) << rem) - 1
		}
		nullCnt += uint64(bits.OnesCount64(c.Nulls[needWords-1] & lastMask))
		if nullCnt > valid {
			return CDEInt128{}, 0, ErrCDEInvalidInput
		}
		valid -= nullCnt
		if valid == 0 {
			return CDEInt128{}, 0, nil
		}
	}
	baseTerm := cdeMulI64U64Signed(c.Base, valid)
	bw := c.BitWidth
	if bw == 0 {
		return baseTerm, valid, nil
	}
	need, ok := cdeBitpackByteLen(n, bw)
	if !ok || len(c.Packed) < need {
		return CDEInt128{}, 0, ErrCDEInvalidInput
	}
	offHi, offLo := cdeSumPackedU64(c.Packed[:need], n, bw)
	return baseTerm.AddU128(offHi, offLo), valid, nil
}

// cdeSumPackedU64 sums n unsigned bw-bit integers packed little-endian into src
// directly into a 128-bit accumulator (hi, lo) with zero buffer allocation.
func cdeSumPackedU64(src []byte, n int, bw uint8) (hi, lo uint64) {
	switch bw {
	case 0:
		return 0, 0
	case 1:
		fullWords := n >> 6
		var s uint64
		for w := 0; w < fullWords; w++ {
			s += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(src[w*8 : w*8+8])))
		}
		fullBytes := n >> 3
		for _, b := range src[fullWords*8 : fullBytes] {
			s += uint64(bits.OnesCount8(b))
		}
		if rem := uint(n) & 7; rem != 0 {
			s += uint64(bits.OnesCount8(src[fullBytes] & ((1 << rem) - 1)))
		}
		return 0, s
	case 2:
		var s uint64
		full := n >> 2
		for _, b := range src[:full] {
			s += uint64(b&3) + uint64((b>>2)&3) + uint64((b>>4)&3) + uint64(b>>6)
		}
		if rem := n & 3; rem != 0 {
			b := src[full]
			for k := range rem {
				s += uint64((b >> uint(k*2)) & 3)
			}
		}
		return 0, s
	case 4:
		var s uint64
		fullWords := n >> 4
		const nibMask = 0x0f0f0f0f0f0f0f0f
		const ones = 0x0101010101010101
		for w := 0; w < fullWords; w++ {
			v := binary.LittleEndian.Uint64(src[w*8 : w*8+8])
			byteSum := (v & nibMask) + ((v >> 4) & nibMask)
			s += (byteSum * ones) >> 56
		}
		full := n >> 1
		for _, b := range src[fullWords*8 : full] {
			s += uint64(b&0x0f) + uint64(b>>4)
		}
		if (n & 1) != 0 {
			s += uint64(src[full] & 0x0f)
		}
		return 0, s
	case 8:
		var s0, s1, s2, s3 uint64
		i := 0
		for ; i+3 < n; i += 4 {
			s0 += uint64(src[i])
			s1 += uint64(src[i+1])
			s2 += uint64(src[i+2])
			s3 += uint64(src[i+3])
		}
		s := s0 + s1 + s2 + s3
		for ; i < n; i++ {
			s += uint64(src[i])
		}
		return 0, s
	case 16:
		var s0, s1, s2, s3 uint64
		i := 0
		for ; i+3 < n; i += 4 {
			b := src[i*2 : i*2+8]
			s0 += uint64(binary.LittleEndian.Uint16(b[0:2]))
			s1 += uint64(binary.LittleEndian.Uint16(b[2:4]))
			s2 += uint64(binary.LittleEndian.Uint16(b[4:6]))
			s3 += uint64(binary.LittleEndian.Uint16(b[6:8]))
		}
		s := s0 + s1 + s2 + s3
		for ; i < n; i++ {
			s += uint64(binary.LittleEndian.Uint16(src[i*2 : i*2+2]))
		}
		return 0, s
	case 32:
		var s uint64
		var c uint64
		for i := range n {
			v := uint64(binary.LittleEndian.Uint32(src[i*4 : i*4+4]))
			var carry uint64
			s, carry = bits.Add64(s, v, 0)
			c += carry
		}
		return c, s
	case 64:
		var s uint64
		var c uint64
		for i := range n {
			v := binary.LittleEndian.Uint64(src[i*8 : i*8+8])
			var carry uint64
			s, carry = bits.Add64(s, v, 0)
			c += carry
		}
		return c, s
	}
	// Generic bit-buffer reader for arbitrary bw in 3..63.
	mask := (uint64(1) << bw) - 1
	var bitPos uint64
	var s uint64
	var c uint64
	srcLen := len(src)
	for range n {
		byteIdx := int(bitPos >> 3)
		shift := uint(bitPos & 7)
		var v uint64
		if byteIdx+9 <= srcLen {
			w := binary.LittleEndian.Uint64(src[byteIdx : byteIdx+8])
			v = (w >> shift) & mask
			if uint(bw)+shift > 64 {
				v |= (uint64(src[byteIdx+8]) << (64 - shift)) & mask
			}
		} else {
			var rem = bw
			var outShift uint
			bi := byteIdx
			sh := shift
			for rem > 0 && bi < srcLen {
				take := uint8(8 - sh)
				if take > rem {
					take = rem
				}
				chunk := uint64((src[bi] >> sh) & ((1 << take) - 1))
				v |= chunk << outShift
				outShift += uint(take)
				rem -= take
				bi++
				sh = 0
			}
		}
		var carry uint64
		s, carry = bits.Add64(s, v, 0)
		c += carry
		bitPos += uint64(bw)
	}
	return c, s
}

// CDEFORDeltaColumn stores Base + zigzag-encoded delta-1 residuals bitpacked
// at the minimum exact width.
//   - If IsArith is true (all deltas identical), Sum executes in O(1).
//   - If HasWrap is false, Sum computes exact 128-bit N*base + sum((N-1-j)*d[j])
//     directly over bitpacked deltas without materializing []int64.
//   - If HasWrap is true (a running prefix wrapped int64), Sum tracks exact
//     64-bit wrapping values in registers with zero buffer materialization.
type CDEFORDeltaColumn struct {
	Base     int64
	Step     int64 // valid when IsArith is true
	BitWidth uint8
	IsArith  bool
	HasWrap  bool
	RowCount int
	Packed   []byte
}

// EncodeCDEFORDeltaColumnInto encodes non-null vals into a FOR-delta column.
func EncodeCDEFORDeltaColumnInto(dst *CDEFORDeltaColumn, vals []int64) error {
	dst.RowCount = len(vals)
	dst.Packed = dst.Packed[:0]
	dst.Base = 0
	dst.Step = 0
	dst.BitWidth = 0
	dst.IsArith = false
	dst.HasWrap = false
	n := len(vals)
	if n == 0 {
		return nil
	}
	base := vals[0]
	dst.Base = base
	if n == 1 {
		dst.IsArith = true
		return nil
	}
	deltas := n - 1
	step0 := vals[1] - base
	allSame := true
	hasWrap := false
	var orAll uint64
	prev := base
	for i := range deltas {
		cur := vals[i+1]
		d := cur - prev
		if (prev^d) >= 0 && (prev^cur) < 0 {
			hasWrap = true
		}
		if d != step0 {
			allSame = false
		}
		z := uint64((d << 1) ^ (d >> 63))
		orAll |= z
		prev = cur
	}
	dst.HasWrap = hasWrap
	if allSame && !hasWrap {
		dst.IsArith = true
		dst.Step = step0
		return nil
	}
	bw := uint8(bits.Len64(orAll))
	dst.BitWidth = bw
	if bw == 0 {
		return nil
	}
	need, ok := cdeBitpackByteLen(deltas, bw)
	if !ok {
		return ErrCDEOverflow
	}
	if cap(dst.Packed) < need {
		dst.Packed = make([]byte, need)
	} else {
		dst.Packed = dst.Packed[:need]
		clear(dst.Packed)
	}
	cdePackZigzagDeltas(dst.Packed, vals, bw)
	return nil
}

func cdePackZigzagDeltas(dst []byte, vals []int64, bw uint8) {
	deltas := len(vals) - 1
	prev := vals[0]
	switch bw {
	case 8:
		for i := range deltas {
			cur := vals[i+1]
			d := cur - prev
			dst[i] = byte(uint64((d << 1) ^ (d >> 63)))
			prev = cur
		}
		return
	case 16:
		for i := range deltas {
			cur := vals[i+1]
			d := cur - prev
			binary.LittleEndian.PutUint16(dst[i*2:i*2+2], uint16(uint64((d<<1)^(d>>63))))
			prev = cur
		}
		return
	case 32:
		for i := range deltas {
			cur := vals[i+1]
			d := cur - prev
			binary.LittleEndian.PutUint32(dst[i*4:i*4+4], uint32(uint64((d<<1)^(d>>63))))
			prev = cur
		}
		return
	case 64:
		for i := range deltas {
			cur := vals[i+1]
			d := cur - prev
			binary.LittleEndian.PutUint64(dst[i*8:i*8+8], uint64((d<<1)^(d>>63)))
			prev = cur
		}
		return
	}
	var bitPos uint64
	for i := range deltas {
		cur := vals[i+1]
		d := cur - prev
		z := uint64((d << 1) ^ (d >> 63))
		prev = cur
		byteIdx := int(bitPos >> 3)
		shift := uint(bitPos & 7)
		rem := bw
		for rem > 0 {
			take := uint8(8 - shift)
			if take > rem {
				take = rem
			}
			dst[byteIdx] |= byte((z & ((uint64(1) << take) - 1)) << shift)
			z >>= take
			rem -= take
			byteIdx++
			shift = 0
		}
		bitPos += uint64(bw)
	}
}

func cdeZigzagDecode(z uint64) int64 {
	return int64((z >> 1) ^ -(z & 1))
}

// Sum computes exact 128-bit SUM directly over bitpacked FOR-delta residuals
// without materializing []int64.
func (c *CDEFORDeltaColumn) Sum() (CDEInt128, uint64, error) {
	n := c.RowCount
	if n < 0 || c.BitWidth > 64 {
		return CDEInt128{}, 0, ErrCDEInvalidInput
	}
	if n == 0 {
		return CDEInt128{}, 0, nil
	}
	un := uint64(n)
	if c.IsArith {
		baseTerm := cdeMulI64U64Signed(c.Base, un)
		if n == 1 || c.Step == 0 {
			return baseTerm, un, nil
		}
		// N*(N-1)/2 fits in uint64 for any feasible slice length.
		var tri uint64
		if un&1 == 0 {
			tri = (un >> 1) * (un - 1)
		} else {
			tri = un * ((un - 1) >> 1)
		}
		return baseTerm.Add(cdeMulI64U64Signed(c.Step, tri)), un, nil
	}
	deltas := n - 1
	bw := c.BitWidth
	if bw == 0 {
		return cdeMulI64U64Signed(c.Base, un), un, nil
	}
	need, ok := cdeBitpackByteLen(deltas, bw)
	if !ok || len(c.Packed) < need {
		return CDEInt128{}, 0, ErrCDEInvalidInput
	}
	src := c.Packed[:need]
	// Running-sum accumulation in registers (zero []int64 materialization, zero
	// bits.Mul64 per element, exact two's-complement 128-bit sum regardless of
	// HasWrap!).
	cur := c.Base
	sLo := uint64(cur)
	sHi := cur >> 63
	var carry uint64
	switch bw {
	case 8:
		for _, b := range src[:deltas] {
			cur += cdeZigzagDecode(uint64(b))
			sLo, carry = bits.Add64(sLo, uint64(cur), 0)
			sHi += (cur >> 63) + int64(carry)
		}
		return CDEInt128{Hi: sHi, Lo: sLo}, un, nil
	case 16:
		for i := range deltas {
			z := uint64(binary.LittleEndian.Uint16(src[i*2 : i*2+2]))
			cur += cdeZigzagDecode(z)
			sLo, carry = bits.Add64(sLo, uint64(cur), 0)
			sHi += (cur >> 63) + int64(carry)
		}
		return CDEInt128{Hi: sHi, Lo: sLo}, un, nil
	case 32:
		for i := range deltas {
			z := uint64(binary.LittleEndian.Uint32(src[i*4 : i*4+4]))
			cur += cdeZigzagDecode(z)
			sLo, carry = bits.Add64(sLo, uint64(cur), 0)
			sHi += (cur >> 63) + int64(carry)
		}
		return CDEInt128{Hi: sHi, Lo: sLo}, un, nil
	case 64:
		for i := range deltas {
			z := binary.LittleEndian.Uint64(src[i*8 : i*8+8])
			cur += cdeZigzagDecode(z)
			sLo, carry = bits.Add64(sLo, uint64(cur), 0)
			sHi += (cur >> 63) + int64(carry)
		}
		return CDEInt128{Hi: sHi, Lo: sLo}, un, nil
	}
	mask := (uint64(1) << bw) - 1
	var bitPos uint64
	srcLen := len(src)
	i := 0
	// Fast branch-minimal interior loop while a full 8-byte load is in bounds.
	if bw <= 56 {
		for i < deltas {
			bi := int(bitPos >> 3)
			if bi+8 > srcLen {
				break
			}
			sh := uint(bitPos & 7)
			if uint(bw)+sh > 64 {
				break
			}
			w := binary.LittleEndian.Uint64(src[bi : bi+8])
			cur += cdeZigzagDecode((w >> sh) & mask)
			sLo, carry = bits.Add64(sLo, uint64(cur), 0)
			sHi += (cur >> 63) + int64(carry)
			bitPos += uint64(bw)
			i++
		}
	}
	for ; i < deltas; i++ {
		z := cdeReadPackedBits(src, srcLen, bitPos, bw, mask)
		cur += cdeZigzagDecode(z)
		sLo, carry = bits.Add64(sLo, uint64(cur), 0)
		sHi += (cur >> 63) + int64(carry)
		bitPos += uint64(bw)
	}
	return CDEInt128{Hi: sHi, Lo: sLo}, un, nil
}

func cdeReadPackedBits(src []byte, srcLen int, bitPos uint64, bw uint8, mask uint64) uint64 {
	byteIdx := int(bitPos >> 3)
	shift := uint(bitPos & 7)
	if byteIdx+9 <= srcLen {
		w := binary.LittleEndian.Uint64(src[byteIdx : byteIdx+8])
		v := (w >> shift) & mask
		if uint(bw)+shift > 64 {
			v |= (uint64(src[byteIdx+8]) << (64 - shift)) & mask
		}
		return v
	}
	var v uint64
	rem := bw
	var outShift uint
	bi := byteIdx
	sh := shift
	for rem > 0 && bi < srcLen {
		take := uint8(8 - sh)
		if take > rem {
			take = rem
		}
		v |= uint64((src[bi]>>sh)&((1<<take)-1)) << outShift
		outShift += uint(take)
		rem -= take
		bi++
		sh = 0
	}
	return v
}
