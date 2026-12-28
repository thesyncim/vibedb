package columnbatch

import (
	"encoding/binary"
	"math"
)

type bucketMode uint8

const (
	bucketEmpty bucketMode = iota
	bucketConstInt
	bucketConstFloat
	bucketInts
	bucketFloats
	bucketCount
	bucketALP
)

// The result owns numeric buffers. Column and ALP metadata borrow stripe
// slices and must be cleared on success, fallback and decode errors.
func (dst *TimeBucketDictResult) releaseInputs() {
	clear(dst.aggCols)
	clear(dst.aggALPMeta)
}

func (s *bucketScan) prepareValues(cols []stripeColInfo, sc *CompressedOpScratch) (bool, error) {
	dst, nSpecs := s.dst, len(s.specs)
	dst.aggCols = growScratch(dst.aggCols, nSpecs)
	dst.aggI64Bufs = growScratch(dst.aggI64Bufs, nSpecs)
	dst.aggF64Bufs = growScratch(dst.aggF64Bufs, nSpecs)
	dst.aggConstI = growScratch(dst.aggConstI, nSpecs)
	dst.aggConstF = growScratch(dst.aggConstF, nSpecs)
	dst.aggMode = growScratch(dst.aggMode, nSpecs)
	dst.aggALPMeta = growScratch(dst.aggALPMeta, nSpecs)
	dst.aggALPExcPos = growScratch(dst.aggALPExcPos, nSpecs)
	dst.aggALPExcNext = growScratch(dst.aggALPExcNext, nSpecs)
	dst.alpIntSet = dst.alpIntSet[:0]

	s.bulkCount = s.group == nil || s.groupNull || (s.group.enc == EncConst && !s.group.hasNulls)
	for i, spec := range s.specs {
		dst.aggMode[i] = bucketEmpty
		if spec.Op == TimeBucketAggCountStar {
			continue
		}
		s.bulkCount = false
		ci := &cols[i]
		if ci.allNull || ci.enc == EncAllNull {
			continue
		}
		dst.aggCols[i] = *ci
		if spec.Op == TimeBucketAggCountCol {
			dst.aggMode[i] = bucketCount
			continue
		}
		if ok, err := dst.prepareNumeric(i, spec.Op, ci, &sc.wideBatch); !ok || err != nil {
			return false, err
		}
		if dst.aggMode[i] == bucketALP {
			s.hasALP = true
		}
	}
	return true, nil
}

func (dst *TimeBucketDictResult) prepareNumeric(i int, op TimeBucketAggOp, ci *stripeColInfo, dec *Batch) (bool, error) {
	rows := ci.rows
	col := Column{Type: ci.colType, Scale: ci.scale}
	switch ci.colType {
	case TypeInt64, TypeDecimal:
		if ci.enc == EncConst {
			if len(ci.data) != 8 {
				return false, ErrCorruptStream
			}
			dst.aggConstI[i] = int64(binary.LittleEndian.Uint64(ci.data))
			dst.aggMode[i] = bucketConstInt
		} else {
			col.I64 = dst.aggI64Bufs[i]
			if err := dec.decodeInt64Column(&col, ci.enc, rows, ci.data); err != nil {
				return false, err
			}
			dst.aggI64Bufs[i] = col.I64
			dst.aggMode[i] = bucketInts
		}
	case TypeFloat64:
		if ci.enc == EncConst {
			if len(ci.data) != 8 {
				return false, ErrCorruptStream
			}
			v := math.Float64frombits(binary.LittleEndian.Uint64(ci.data))
			if math.IsNaN(v) && (op == TimeBucketAggMin || op == TimeBucketAggMax) {
				return false, nil
			}
			dst.aggConstF[i] = v
			dst.aggMode[i] = bucketConstFloat
		} else if ci.enc == EncALP && (op == TimeBucketAggMin || op == TimeBucketAggMax || op == TimeBucketAggSum) {
			// Sum and extrema can use integer mantissas until finalization.
			am, err := parseALPMeta(ci.data, rows)
			if err != nil {
				return false, err
			}
			buf := growScratch(dst.aggI64Bufs[i], rows)
			am.unpackMantissas(buf)
			dst.aggI64Bufs[i] = buf
			dst.aggALPMeta[i] = am
			dst.aggALPExcPos[i] = 0
			if am.excCount > 0 {
				dst.aggALPExcNext[i] = int(binary.LittleEndian.Uint32(am.excIdx[0:4]))
			} else {
				dst.aggALPExcNext[i] = rows
			}
			dst.aggMode[i] = bucketALP
		} else {
			col.F64 = dst.aggF64Bufs[i]
			if err := dec.decodeFloat64Column(&col, ci.enc, rows, ci.data); err != nil {
				return false, err
			}
			dst.aggF64Bufs[i] = col.F64
			dst.aggMode[i] = bucketFloats
		}
	default:
		return false, nil
	}
	return true, nil
}

// A false return requests scalar fallback for overflow or NaN extrema.
func (s *bucketScan) addRow(bucket int64, bucketNull bool, row int) bool {
	dst := s.dst
	var code uint32
	null := s.groupNull
	if s.group != nil && !null {
		null = s.group.hasNulls && s.group.isNull(row)
		if !null && s.codes != nil {
			code = s.codes[row]
		}
	}
	n := len(s.specs)
	base := dst.findOrInsert(bucket, bucketNull, code, null, n) * n
	aggs := dst.Aggs[base:]
	for i, spec := range s.specs {
		st, op := &aggs[i], spec.Op
		if op == TimeBucketAggCountStar {
			st.Count++
			continue
		}
		ci := &dst.aggCols[i]
		mode := dst.aggMode[i]
		if mode == bucketEmpty || ci.hasNulls && ci.isNull(row) {
			continue
		}
		switch mode {
		case bucketCount:
			st.Count++
		case bucketConstInt, bucketInts:
			v := dst.aggConstI[i]
			if mode == bucketInts {
				v = dst.aggI64Bufs[i][row]
			}
			st.ColType, st.Scale = ci.colType, ci.scale
			if !st.addInt(op, v) {
				return false
			}
		case bucketConstFloat, bucketFloats:
			v := dst.aggConstF[i]
			if mode == bucketFloats {
				v = dst.aggF64Bufs[i][row]
			}
			if !st.addFloat(op, v) {
				return false
			}
		case bucketALP:
			if !dst.addALP(i, row, base+i, op, bucketNull) {
				return false
			}
		}
	}
	return true
}

func (st *TimeBucketAggState) addInt(op TimeBucketAggOp, v int64) bool {
	switch op {
	case TimeBucketAggSum, TimeBucketAggAvg:
		sum, overflow := addInt64Checked(st.SumI64, v)
		if overflow {
			st.Overflow = true
			return false
		}
		st.SumI64 = sum
		st.Count++
	case TimeBucketAggMin, TimeBucketAggMax:
		if !st.HasExtreme {
			st.MinI64 = v
			st.MaxI64 = v
			st.HasExtreme = true
		} else if v < st.MinI64 {
			st.MinI64 = v
		} else if v > st.MaxI64 {
			st.MaxI64 = v
		}
		st.Count++
	}
	return true
}

func (st *TimeBucketAggState) addFloat(op TimeBucketAggOp, v float64) bool {
	if math.IsNaN(v) && (op == TimeBucketAggMin || op == TimeBucketAggMax) {
		return false
	}
	st.ColType = TypeFloat64
	switch op {
	case TimeBucketAggSum, TimeBucketAggAvg:
		st.SumF64 += v
		st.Count++
	case TimeBucketAggMin, TimeBucketAggMax:
		if !st.HasExtreme {
			st.MinF64 = v
			st.MaxF64 = v
			st.HasExtreme = true
		} else if v < st.MinF64 {
			st.MinF64 = v
		} else if v > st.MaxF64 {
			st.MaxF64 = v
		}
		st.Count++
	}
	return true
}

func (dst *TimeBucketDictResult) addALP(i, row, slot int, op TimeBucketAggOp, bucketNull bool) bool {
	st := &dst.Aggs[slot]
	am := &dst.aggALPMeta[i]
	if am.excCount > 0 {
		// DoD visits NULL timestamps first in each block. Those probes must
		// not advance the forward cursor past an earlier non-NULL timestamp.
		if bucketNull {
			if v, ok := am.exceptionAt(row); ok {
				return st.addFloat(op, v)
			}
		} else {
			pos, next := dst.aggALPExcPos[i], dst.aggALPExcNext[i]
			if next < row {
				for next < row {
					pos++
					if pos == am.excCount {
						next = dst.aggCols[i].rows
						break
					}
					next = int(binary.LittleEndian.Uint32(am.excIdx[pos*4:]))
				}
				dst.aggALPExcPos[i], dst.aggALPExcNext[i] = pos, next
			}
			if next == row {
				v := math.Float64frombits(binary.LittleEndian.Uint64(am.excBits[pos*8:]))
				return st.addFloat(op, v)
			}
		}
	}
	m := dst.aggI64Bufs[i][row]
	st.ColType = TypeFloat64
	switch op {
	case TimeBucketAggSum:
		sum, overflow := addInt64Checked(st.SumI64, m)
		if overflow || sum > alpMaxSafeMantissa || sum < alpMinSafeMantissa {
			return false
		}
		st.SumI64 = sum
		dst.alpIntSet[slot] = 1
		st.Count++
	case TimeBucketAggMin, TimeBucketAggMax:
		if dst.alpIntSet[slot] == 0 {
			st.MinI64 = m
			st.MaxI64 = m
			dst.alpIntSet[slot] = 1
		} else if m < st.MinI64 {
			st.MinI64 = m
		} else if m > st.MaxI64 {
			st.MaxI64 = m
		}
		st.Count++
	}

	return true
}

func (dst *TimeBucketDictResult) finishALP(aggSpecs []TimeBucketAggSpec) {
	nSpecs := len(aggSpecs)
	nGroups := len(dst.Keys)
	for i := 0; i < nSpecs; i++ {
		if dst.aggMode[i] != bucketALP {
			continue
		}
		am := &dst.aggALPMeta[i]
		op := aggSpecs[i].Op
		scale := alpPow10[am.exp]
		fac := alpPow10[am.fac]
		for g := 0; g < nGroups; g++ {
			slot := g*nSpecs + i
			if dst.alpIntSet[slot] == 0 {
				continue
			}
			st := &dst.Aggs[slot]
			switch op {
			case TimeBucketAggSum:
				st.SumF64 += float64(st.SumI64) * fac / scale
				st.SumI64 = 0
			case TimeBucketAggMin, TimeBucketAggMax:
				minF := float64(st.MinI64) * fac / scale
				maxF := float64(st.MaxI64) * fac / scale
				if !st.HasExtreme {
					st.MinF64 = minF
					st.MaxF64 = maxF
					st.HasExtreme = true
				} else {
					if minF < st.MinF64 {
						st.MinF64 = minF
					}
					if maxF > st.MaxF64 {
						st.MaxF64 = maxF
					}
				}
			}
		}
	}
}
