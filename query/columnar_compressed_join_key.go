package query

import (
	"bytes"
	"cmp"
	"math"

	"github.com/thesyncim/vibecodec/columnbatch"
)

func joinAggKindToQuery(k CompressedJoinAggKind) aggKind {
	switch k {
	case JoinOutputCountStar, JoinOutputCountCol:
		return aggCount
	case JoinOutputSum:
		return aggSum
	case JoinOutputAvg:
		return aggAvg
	case JoinOutputMin:
		return aggMin
	case JoinOutputMax:
		return aggMax
	default:
		return aggNone
	}
}

func (st *columnarAggState) accumulateJoinRow(kind CompressedJoinAggKind, col *columnbatch.Column, row int) bool {
	switch kind {
	case JoinOutputCountStar:
		st.count++
		return true
	case JoinOutputCountCol:
		if col != nil && !col.IsNull(row) {
			st.count++
		}
		return true
	}
	if col == nil || col.IsNull(row) {
		return true
	}
	switch col.Type {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		st.colType = col.Type
		st.scale = col.Scale
		v := col.I64[row]
		switch kind {
		case JoinOutputSum, JoinOutputAvg:
			return st.addI64(v)
		case JoinOutputMin, JoinOutputMax:
			st.updateExtremeI64(v)
			return true
		}
	case columnbatch.TypeFloat64:
		st.colType = columnbatch.TypeFloat64
		v := col.F64[row]
		switch kind {
		case JoinOutputSum, JoinOutputAvg:
			return st.addF64(v)
		case JoinOutputMin, JoinOutputMax:
			st.updateExtremeF64(v)
			return true
		}
	default:
		return false
	}
	return false
}

func (st *columnarAggState) addI64(v int64) bool {
	total, ok := checkedAddInt64(st.sumI64, v)
	if !ok {
		return false
	}
	st.sumI64 = total
	st.count++
	return true
}

func (st *columnarAggState) updateExtremeI64(v int64) {
	mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, v, v)
	st.count++
}

func (st *columnarAggState) addF64(v float64) bool {
	sum, ok := checkedAddFloat64(st.sumF64, v)
	if !ok {
		return false
	}
	st.sumF64 = sum
	st.count++
	return true
}

func (st *columnarAggState) updateExtremeF64(v float64) {
	mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, v, v)
	st.count++
}

func cloneJoinKeyVal(col *columnbatch.Column, row int, arena *[]byte) (columnarGroupKeyVal, bool) {
	if col == nil || col.IsNull(row) {
		return columnarGroupKeyVal{isNull: true}, true
	}
	if col.Type == columnbatch.TypeDynamic {
		return columnarGroupKeyVal{}, false
	}
	return extractBatchKeyVal(col, row, arena), true
}

func joinKeyEqual(a, b columnarGroupKeyVal, arenaA, arenaB []byte) bool {
	if a.isNull != b.isNull {
		return false
	}
	if a.isNull {
		return true
	}
	if a.typ != b.typ {
		return false
	}
	if a.typ == columnbatch.TypeBytes {
		return bytes.Equal(arenaA[a.strOff:a.strOff+a.strLen], arenaB[b.strOff:b.strOff+b.strLen])
	}
	return a.equalScalar(&b, true)
}

func canonicalJoinFloat64Bits(f float64) uint64 {
	if math.IsNaN(f) {
		return 0x7ff8000000000001
	}
	if f == 0 {
		return 0
	}
	return math.Float64bits(f)
}

func hashJoinKeyVal(kv columnarGroupKeyVal, arena []byte) uint64 {
	if kv.isNull {
		return 0x9e3779b97f4a7c15
	}
	switch kv.typ {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		return columnbatch.CanonicalHash64Int64(kv.i64)
	case columnbatch.TypeFloat64:
		return columnbatch.CanonicalHash64Int64(int64(canonicalJoinFloat64Bits(kv.f64)))
	case columnbatch.TypeBool:
		if kv.bval {
			return columnbatch.CanonicalHash64Int64(2)
		}
		return columnbatch.CanonicalHash64Int64(1)
	case columnbatch.TypeBytes:
		return columnbatch.CanonicalHash64(arena[kv.strOff : kv.strOff+kv.strLen])
	default:
		return 0
	}
}

func compareResultCells(a, b Cell, desc bool) int {
	dir := Asc
	if desc {
		dir = Desc
	}
	// SQL default ordering: NULLs sort LAST for ASC, FIRST for DESC.
	aNull := a.kind == TypeNull
	bNull := b.kind == TypeNull
	if aNull || bNull {
		return compareOrderedNulls(aNull, bNull, dir)
	}
	c := 0
	switch a.kind {
	case TypeNumber:
		if b.kind == TypeNumber {
			aInt := a.flag&cellInteger != 0
			bInt := b.flag&cellInteger != 0
			if aInt && bInt {
				c = cmp.Compare(int64(a.word), int64(b.word))
			} else {
				af := math.Float64frombits(a.word)
				if aInt {
					af = float64(int64(a.word))
				}
				bf := math.Float64frombits(b.word)
				if bInt {
					bf = float64(int64(b.word))
				}
				c = cmpFloat64PG(af, bf)
			}
		}
	case TypeBool:
		c = cmpBool(a.flag&cellTrue != 0, b.flag&cellTrue != 0)
	case TypeString:
		c = cmp.Compare(a.text, b.text)
	}
	return applyOrderDir(c, dir)
}
