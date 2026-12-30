package query

import (
	"math"
	"strconv"

	"github.com/thesyncim/vibedb-ext/qcell"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
)

var emptyNonNilBytes = []byte{}

// evalFunc bridges query unit tests directly onto sqlscalar.State.EvalFunc.
func (r *statementScalar) evalFunc(
	node *statementScalarNode,
	arena *[]byte,
	intermediate *intermediateBudget,
	intermediateCharge *int64,
	cancel *CancelFlag,
) (statementScalarValue, error) {
	r.ensureState()
	var qi qcell.IntermediateBudget
	var qc qcell.CancelFlag
	var qCharge int64
	out, err := r.state.EvalFunc(node, arena, bindQIntBudget(&qi, intermediate), &qCharge, bindQCancel(&qc, cancel))
	if qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar func workspace", qCharge); rErr != nil {
			return statementScalarValue{}, rErr
		}
		if intermediateCharge != nil {
			*intermediateCharge = saturatedBytes(*intermediateCharge, qCharge)
		}
	}
	return out, mapWindowErr(err)
}

func evalScalarSubscript(left, right statementScalarValue, arena *[]byte) (statementScalarValue, error) {
	var st sqlscalar.State
	st.Values = []sqlscalar.ScalarValue{left, right}
	st.Nodes = []sqlscalar.Node{
		{Kind: sqlscalar.NodeNull},
		{Kind: sqlscalar.NodeNull},
		{Kind: sqlscalar.NodeBinary, Op: sqlast.ScalarSubscript, Left: 0, Right: 1},
	}
	return st.EvalBinary(&st.Nodes[2], arena, nil, nil, nil)
}

func castScalarJSON(pos int, left statementScalarValue, isJSONB bool, arena *[]byte, intermediate *intermediateBudget, charge *int64) (statementScalarValue, error) {
	var st sqlscalar.State
	var qi qcell.IntermediateBudget
	var qCharge int64
	node := sqlscalar.Node{Kind: sqlscalar.NodeCast, Cast: sqlast.ScalarCastJSON, IsJSONB: isJSONB, Pos: pos}
	out, err := st.EvalCast(&node, left, arena, nil, bindQIntBudget(&qi, intermediate), &qCharge)
	if qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar cast workspace", qCharge); rErr != nil {
			return statementScalarValue{}, rErr
		}
		if charge != nil {
			*charge = saturatedBytes(*charge, qCharge)
		}
	}
	return out, mapWindowErr(err)
}

func appendFormatPGType(dst []byte, oid, typmod int64) []byte {
	switch oid {
	case 16:
		return append(dst, "boolean"...)
	case 20:
		return append(dst, "bigint"...)
	case 21:
		return append(dst, "smallint"...)
	case 23:
		return append(dst, "integer"...)
	case 25:
		return append(dst, "text"...)
	case 700:
		return append(dst, "real"...)
	case 701:
		return append(dst, "double precision"...)
	case 1043:
		if typmod > 4 {
			dst = append(dst, "character varying("...)
			dst = strconv.AppendInt(dst, typmod-4, 10)
			return append(dst, ')')
		}
		return append(dst, "character varying"...)
	case 1700:
		if typmod > 4 {
			tm := typmod - 4
			prec := (tm >> 16) & 0xffff
			scale := tm & 0xffff
			dst = append(dst, "numeric("...)
			dst = strconv.AppendInt(dst, prec, 10)
			dst = append(dst, ',')
			dst = strconv.AppendInt(dst, scale, 10)
			return append(dst, ')')
		}
		return append(dst, "numeric"...)
	case 1184:
		if typmod >= 0 {
			dst = append(dst, "timestamp("...)
			dst = strconv.AppendInt(dst, typmod, 10)
			return append(dst, ") with time zone"...)
		}
		return append(dst, "timestamp with time zone"...)
	}
	return append(dst, sqlscalar.FormatPGType(oid, typmod)...)
}

func parseASCIIInt64(b []byte) (int64, bool) {
	v, err := strconv.ParseInt(string(b), 10, 64)
	return v, err == nil
}

func parseScalarFloat64(b []byte) (float64, bool) {
	v, err := strconv.ParseFloat(string(b), 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return v, false
	}
	return v, true
}

func appendScalarDisplay(dst []byte, v statementScalarValue) []byte {
	switch v.Value.Kind {
	case kindString:
		return append(dst, v.Value.SVal...)
	case kindBool:
		if v.Value.BVal {
			return append(dst, "true"...)
		}
		return append(dst, "false"...)
	case kindNumber:
		if v.Value.IsInt {
			return strconv.AppendInt(dst, v.Value.IVal, 10)
		}
		return append(dst, v.Value.Num...)
	default:
		return append(dst, v.Value.Raw...)
	}
}

func appendScalarJSON(dst []byte, v statementScalarValue) []byte {
	switch v.Value.Kind {
	case kindNull:
		return append(dst, "null"...)
	case kindString:
		return appendJSONString(dst, v.Value.SVal)
	case kindBool:
		if v.Value.BVal {
			return append(dst, "true"...)
		}
		return append(dst, "false"...)
	case kindNumber:
		if v.Value.IsInt {
			return strconv.AppendInt(dst, v.Value.IVal, 10)
		}
		return append(dst, v.Value.Num...)
	default:
		return append(dst, v.Value.Raw...)
	}
}

func scalarJSONTypeOf(v statementScalarValue) string {
	switch v.Value.Kind {
	case kindNull:
		return "null"
	case kindBool:
		return "boolean"
	case kindNumber:
		return "number"
	case kindString:
		return "string"
	case kindContainer:
		if len(v.Value.Raw) > 0 && v.Value.Raw[0] == '[' {
			return "array"
		}
		return "object"
	default:
		return "null"
	}
}

func scalarJSONBytes(v statementScalarValue, arena *[]byte) []byte {
	if len(v.Value.Raw) != 0 {
		return v.Value.Raw
	}
	start := len(*arena)
	*arena = appendScalarJSON(*arena, v)
	return (*arena)[start:]
}
