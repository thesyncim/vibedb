package query

import (
	"strconv"

	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// scalarKind is a value's place in the query's total order over JSON values:
// null < bool < number < string < container.
type scalarKind = sqlscalar.ScalarKind

const (
	kindNull      = sqlscalar.KindNull
	kindBool      = sqlscalar.KindBool
	kindNumber    = sqlscalar.KindNumber
	kindString    = sqlscalar.KindString
	kindContainer = sqlscalar.KindContainer
)

// A scalar is one classified JSON value: a WHERE literal, or the value a path
// resolves to in one document. It borrows the bytes it was built from (the
// document arena for a cell, the compiled literal for a literal) and stays
// valid for the extraction pass that produced it.
type scalar struct {
	kind  scalarKind
	bval  bool // kindBool
	num   []byte
	isInt bool
	ival  int64
	sval  string // kindString: decoded content (escapes resolved)
	raw   []byte // original JSON bytes, for projection passthrough and containers
}

// classifyRawInto classifies one extracted cell using caller-owned scratch.
func classifyRawInto(r vibejson.RawValue, scratch *[]byte) scalar {
	b := r.Bytes()
	if len(b) == 0 {
		return scalar{kind: kindNull}
	}
	switch r.Kind() {
	case document.Null:
		return scalar{kind: kindNull, raw: b}
	case document.Bool:
		v, _ := r.Bool()
		return scalar{kind: kindBool, bval: v, raw: b}
	case document.Number:
		s := scalar{kind: kindNumber, num: b, raw: b}
		if i, ok := r.Int64(); ok {
			s.isInt, s.ival = true, i
		}
		return s
	case document.String:
		if scratch == nil && len(b) >= 2 && b[0] == '"' && b[len(b)-1] == '"' {
			return scalar{kind: kindString, sval: byteview.String(b[1 : len(b)-1]), raw: b}
		}
		if content, clean := r.StringBytes(); clean {
			return scalar{kind: kindString, sval: byteview.String(content), raw: b}
		}
		mark := len(*scratch)
		decoded, ok, err := r.AppendText(*scratch)
		if ok && err == nil {
			*scratch = decoded
			return scalar{kind: kindString, sval: byteview.String(decoded[mark:]), raw: b}
		}
		return scalar{kind: kindString, sval: byteview.String(b), raw: b}
	default:
		return scalar{kind: kindContainer, raw: b}
	}
}

// classifyLiteral builds the scalar for a typed WHERE literal.
func classifyLiteral(l literal) scalar {
	switch l.kind {
	case kindBool:
		return scalar{kind: kindBool, bval: l.bval}
	case kindNumber:
		s := scalar{kind: kindNumber, num: l.num, raw: l.num}
		s.isInt, s.ival = l.isInt, l.ival
		return s
	case kindString:
		return scalar{kind: kindString, sval: l.sval}
	default:
		return scalar{kind: kindNull}
	}
}

// compareScalar returns the sign of a - b under the query's total order over
// JSON values, delegating to github.com/thesyncim/vibedb-ext/sqlscalar.
func compareScalar(a, b scalar) int {
	return sqlscalar.CompareScalar(toSScalar(a), toSScalar(b))
}

// float64OfNumber returns a number cell's float64 value for aggregation, and
// false for a non-number scalar or a magnitude float64 cannot represent.
func (s scalar) float64OfNumber() (float64, bool) {
	if s.kind != kindNumber {
		return 0, false
	}
	if s.isInt {
		return float64(s.ival), true
	}
	f, err := strconv.ParseFloat(byteview.String(s.num), 64)
	if err != nil {
		return 0, false
	}
	return f, true
}
