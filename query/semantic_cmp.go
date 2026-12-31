package query

import (
	"encoding/binary"
	"hash/maphash"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// semanticOrder selects PostgreSQL-faithful comparison, equality, hashing,
// and ordering semantics for types whose JSON text representation does not
// sort identically to PostgreSQL.
type semanticOrder = sqlscalar.SemanticOrder

const (
	semanticDefault  = sqlscalar.SemanticDefault
	semanticInterval = sqlscalar.SemanticInterval
	semanticJSONB    = sqlscalar.SemanticJSONB
	semanticTimeTZ   = sqlscalar.SemanticTimeTZ
)

func semanticOrderOf(t sqlast.SQLType) semanticOrder {
	switch t {
	case sqlast.SQLTypeInterval:
		return semanticInterval
	case sqlast.SQLTypeJSONB:
		return semanticJSONB
	case sqlast.SQLTypeTimeTZ:
		return semanticTimeTZ
	default:
		return semanticDefault
	}
}

func mergeSemanticOrder(a, b semanticOrder) semanticOrder {
	if a != semanticDefault {
		return a
	}
	return b
}

func compareSemantic(o semanticOrder, a, b scalar) int {
	return sqlscalar.CompareSemantic(o, toSScalar(a), toSScalar(b))
}

func evalCmpSemantic(o semanticOrder, cell scalar, op Op, lit scalar) bool {
	if cell.kind == kindNull || lit.kind == kindNull {
		return false
	}
	return acceptSign(compareSemantic(o, cell, lit), op)
}

func compareJSONBScalars(a, b scalar) int {
	return sqlscalar.CompareJSONBScalars(toSScalar(a), toSScalar(b))
}

func semanticText(s scalar) (string, bool) {
	if s.kind == kindString {
		return s.sval, true
	}
	if len(s.raw) >= 2 && s.raw[0] == '"' && s.raw[len(s.raw)-1] == '"' {
		return byteview.String(s.raw[1 : len(s.raw)-1]), true
	}
	return "", false
}

func jsonbScalarBytes(s scalar, numBuf *[20]byte, strBuf *[]byte) ([]byte, bool) {
	switch s.kind {
	case kindNull:
		return nullBytes, true
	case kindBool:
		if s.bval {
			return trueBytes, true
		}
		return falseBytes, true
	case kindNumber:
		if len(s.num) != 0 {
			return s.num, true
		}
		if s.isInt {
			return strconv.AppendInt(numBuf[:0], s.ival, 10), true
		}
		return s.raw, len(s.raw) != 0
	case kindString:
		if len(s.raw) >= 2 && s.raw[0] == '"' && s.raw[len(s.raw)-1] == '"' {
			return s.raw, true
		}
		if len(s.raw) != 0 && vibejson.Valid(s.raw) {
			return s.raw, true
		}
		b := byteview.Bytes(s.sval)
		if len(b) != 0 && vibejson.Valid(b) {
			return b, true
		}
		*strBuf = appendJSONString((*strBuf)[:0], s.sval)
		return *strBuf, true
	default:
		return s.raw, len(s.raw) != 0
	}
}

const (
	gkSemInterval = 0x05
	gkSemTimeTZ   = 0x06
	gkSemJSONB    = 0x07
)

// appendSemanticGroupKey appends a self-delimiting canonical key such that two
// scalars encode equal bytes if and only if compareSemantic(o, a, b) == 0.
func appendSemanticGroupKey(dst []byte, o semanticOrder, s scalar) []byte {
	if s.kind == kindNull {
		return append(dst, gkNull)
	}
	switch o {
	case semanticInterval:
		if text, ok := semanticText(s); ok {
			if k, ok := extremeKeyOf(ExtremeInterval, text); ok {
				var buf [17]byte
				buf[0] = gkSemInterval
				binary.BigEndian.PutUint64(buf[1:9], uint64(k.hi))
				binary.BigEndian.PutUint64(buf[9:17], uint64(k.lo))
				return append(dst, buf[:]...)
			}
		}
	case semanticTimeTZ:
		if text, ok := semanticText(s); ok {
			if k, ok := extremeKeyOf(ExtremeTimeTZ, text); ok {
				var buf [17]byte
				buf[0] = gkSemTimeTZ
				binary.BigEndian.PutUint64(buf[1:9], uint64(k.hi))
				binary.BigEndian.PutUint64(buf[9:17], uint64(k.lo))
				return append(dst, buf[:]...)
			}
		}
	case semanticJSONB:
		var numBuf [20]byte
		var strStack [128]byte
		strBuf := strStack[:0]
		if raw, ok := jsonbScalarBytes(s, &numBuf, &strBuf); ok {
			var canonBuf [128]byte
			canon := sqlscalar.AppendCanonicalJSONB(canonBuf[:0], raw)
			dst = append(dst, gkSemJSONB)
			dst = binary.AppendUvarint(dst, uint64(len(canon)))
			return append(dst, canon...)
		}
	}
	return appendGroupKey(dst, s)
}

func semanticGroupKeyBytes(o semanticOrder, s scalar) int64 {
	if s.kind == kindNull {
		return 1
	}
	switch o {
	case semanticInterval:
		if text, ok := semanticText(s); ok {
			if _, ok := extremeKeyOf(ExtremeInterval, text); ok {
				return 17
			}
		}
	case semanticTimeTZ:
		if text, ok := semanticText(s); ok {
			if _, ok := extremeKeyOf(ExtremeTimeTZ, text); ok {
				return 17
			}
		}
	case semanticJSONB:
		var numBuf [20]byte
		var strStack [128]byte
		strBuf := strStack[:0]
		if raw, ok := jsonbScalarBytes(s, &numBuf, &strBuf); ok {
			var canonBuf [128]byte
			canon := sqlscalar.AppendCanonicalJSONB(canonBuf[:0], raw)
			n := int64(len(canon))
			return saturatedBytes(1+groupKeyUvarintBytes(uint64(n)), n)
		}
	}
	return scalarGroupKeyBytes(s)
}

// hashSemanticValue computes a hash consistent with compareSemantic(o, a, b) == 0.
func hashSemanticValue(seed maphash.Seed, o semanticOrder, cell scalar) uint64 {
	if o == semanticDefault {
		return hashJoinValue(seed, cell)
	}
	var stack [128]byte
	key := appendSemanticGroupKey(stack[:0], o, cell)
	return maphash.Bytes(seed, key)
}
