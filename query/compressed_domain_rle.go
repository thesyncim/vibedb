package query

import "math"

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
