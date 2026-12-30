package query

import (
	"bytes"
	"errors"
	"math"
	"regexp"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb-ext/qcell"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	maxRetainedScalarEvalArenaBytes  = 64 << 10
	maxUnboundedScalarEvalArenaBytes = 256 << 20
)

func bindQIntBudget(dst *qcell.IntermediateBudget, src *intermediateBudget) *qcell.IntermediateBudget {
	if src == nil {
		return nil
	}
	rem := src.remaining()
	if rem < 0 || (src.limit >= NoByteLimit && rem > maxUnboundedScalarEvalArenaBytes) {
		rem = maxUnboundedScalarEvalArenaBytes
	}
	dst.Begin(rem)
	return dst
}

func mapScalarIntErr(err error, intermediate *intermediateBudget) error {
	if err == nil {
		return nil
	}
	var bErr *qcell.IntermediateBudgetError
	if errors.As(err, &bErr) {
		if intermediate != nil && intermediate.node.res != nil {
			if nErr := intermediate.node.charge(saturatedBytes(intermediate.used, bErr.Bytes)); nErr != nil {
				return nErr
			}
		}
		return &IntermediateBudgetError{
			Resource: bErr.Resource,
			Bytes:    bErr.Bytes,
			Limit:    bErr.Limit,
		}
	}
	return mapWindowErr(err)
}

func bindQCancel(dst *qcell.CancelFlag, src *CancelFlag) *qcell.CancelFlag {
	if src == nil {
		return nil
	}
	*dst = qcell.CancelFlag{}
	if src.Canceled() {
		dst.Cancel()
	}
	return dst
}

func toSScalar(s scalar) sqlscalar.Scalar {
	return sqlscalar.Scalar{Kind: s.kind, BVal: s.bval, Num: s.num, IsInt: s.isInt, IVal: s.ival, SVal: s.sval, Raw: s.raw}
}

func fromSScalar(s sqlscalar.Scalar) scalar {
	return scalar{kind: s.Kind, bval: s.BVal, num: s.Num, isInt: s.IsInt, ival: s.IVal, sval: s.SVal, raw: s.Raw}
}

func toScalarRep(r OutputRepresentation) sqlscalar.OutputRepresentation {
	switch r {
	case OutputSQLBool:
		return sqlscalar.OutputSQLBool
	case OutputSQLNumber, OutputSQLInt2, OutputSQLInt4, OutputSQLNumeric:
		return sqlscalar.OutputSQLNumber
	case OutputSQLText:
		return sqlscalar.OutputSQLText
	case OutputSQLInt8:
		return sqlscalar.OutputSQLInt8
	case OutputSQLFloat8:
		return sqlscalar.OutputSQLFloat8
	case OutputSQLVarchar:
		return sqlscalar.OutputSQLVarchar
	case OutputSQLBPChar:
		return sqlscalar.OutputSQLBPChar
	case OutputSQLName:
		return sqlscalar.OutputSQLName
	default:
		return sqlscalar.OutputJSON
	}
}

func fromScalarRep(r sqlscalar.OutputRepresentation) OutputRepresentation {
	switch r {
	case sqlscalar.OutputSQLBool:
		return OutputSQLBool
	case sqlscalar.OutputSQLNumber:
		return OutputSQLNumber
	case sqlscalar.OutputSQLText:
		return OutputSQLText
	case sqlscalar.OutputSQLInt8:
		return OutputSQLInt8
	case sqlscalar.OutputSQLFloat8:
		return OutputSQLFloat8
	case sqlscalar.OutputSQLVarchar:
		return OutputSQLVarchar
	case sqlscalar.OutputSQLBPChar:
		return OutputSQLBPChar
	case sqlscalar.OutputSQLName:
		return OutputSQLName
	default:
		return OutputJSON
	}
}

func toSClock(c Clock) sqlscalar.Clock {
	return sqlscalar.Clock{Transaction: c.Transaction, Statement: c.Statement, Submitted: c.Submitted}
}

// --- Thin package-internal helper shims ---

func builtinScalarFuncValueType(name string) ValueType {
	vt := sqlscalar.BuiltinScalarFuncValueType(name)
	if vt != TypeAny {
		return vt
	}
	if evt, ok := extScalarFuncValueType(name); ok {
		return evt
	}
	if isBuiltinSQLStringFunc(name) {
		return TypeString
	}
	return TypeAny
}

func builtinScalarFuncRepresentation(name string) OutputRepresentation {
	switch builtinScalarFuncValueType(name) {
	case TypeNumber:
		return OutputSQLNumber
	case TypeBool:
		return OutputSQLBool
	case TypeString:
		return OutputSQLText
	default:
		return OutputJSON
	}
}

func isJSONReturningFunc(name string) bool {
	switch name {
	case "json_build_object", "jsonb_build_object",
		"json_build_array", "jsonb_build_array",
		"to_json", "to_jsonb",
		"json_extract_path", "jsonb_extract_path",
		"json_strip_nulls", "jsonb_strip_nulls",
		"json_set", "jsonb_set":
		return true
	default:
		return false
	}
}

func timestampReturningFuncKind(name string) sqlast.TimestampTypeKind {
	switch name {
	case "now", "current_timestamp", "transaction_timestamp",
		"clock_timestamp", "statement_timestamp",
		"to_timestamp", "make_timestamptz":
		return sqlast.TimestampTypeWithTZ
	case "make_timestamp", "localtimestamp":
		return sqlast.TimestampTypeNoTZ
	default:
		return sqlast.TimestampTypeNone
	}
}

func decimalOperation(op sqlast.ScalarOp) (sqlScalarArithmeticOp, bool) {
	switch op {
	case sqlast.ScalarAdd:
		return sqlScalarAdd, true
	case sqlast.ScalarSubtract:
		return sqlScalarSubtract, true
	case sqlast.ScalarMultiply:
		return sqlScalarMultiply, true
	case sqlast.ScalarDivide:
		return sqlScalarDivide, true
	case sqlast.ScalarModulo:
		return sqlScalarModulo, true
	default:
		return 0, false
	}
}

func resizeSlice[T any](s []T, n int) []T {
	if cap(s) >= n {
		return s[:n]
	}
	return make([]T, n)
}

func nullScalarValue() statementScalarValue {
	return statementScalarValue{Value: sqlscalar.Scalar{Kind: kindNull}}
}

func arenaStringValue(arena *[]byte, start int) statementScalarValue {
	s := byteview.String((*arena)[start:])
	return statementScalarValue{Value: sqlscalar.Scalar{Kind: kindString, SVal: s}}
}

func arenaJSONValue(arena *[]byte, start int) statementScalarValue {
	raw := (*arena)[start:]
	return statementScalarValue{
		Value: sqlscalar.Scalar{Kind: kindContainer, Raw: raw},
		Cell:  qcell.RawCell(qcell.KindContainer, raw),
		Exact: true,
	}
}

func arenaIntScalar(arena *[]byte, v int64) sqlscalar.Scalar {
	start := len(*arena)
	*arena = strconv.AppendInt(*arena, v, 10)
	return sqlscalar.Scalar{Kind: kindNumber, IsInt: true, IVal: v, Num: (*arena)[start:], Raw: (*arena)[start:]}
}

func arenaFloatScalar(arena *[]byte, f float64) sqlscalar.Scalar {
	start := len(*arena)
	switch {
	case math.IsNaN(f):
		*arena = append(*arena, "NaN"...)
	case math.IsInf(f, 1):
		*arena = append(*arena, "Infinity"...)
	case math.IsInf(f, -1):
		*arena = append(*arena, "-Infinity"...)
	default:
		*arena = strconv.AppendFloat(*arena, f, 'g', -1, 64)
	}
	b := (*arena)[start:]
	return sqlscalar.Scalar{Kind: kindNumber, Num: b, Raw: b}
}

func requireStringArg(name string, v statementScalarValue) (string, error) {
	switch v.Value.Kind {
	case kindString:
		return v.Value.SVal, nil
	case kindBool:
		if v.Value.BVal {
			return "true", nil
		}
		return "false", nil
	case kindNumber:
		if v.Value.IsInt {
			return strconv.FormatInt(v.Value.IVal, 10), nil
		}
		return byteview.String(v.Value.Num), nil
	default:
		return "", &ScalarTypeError{Operation: name, Left: valueTypeOfScalar(fromSScalar(v.Value)), Right: TypeString}
	}
}

func requireInt64Arg(name string, v statementScalarValue) (int64, error) {
	if v.Direct || v.Exact {
		if n, ok := v.Cell.Int64(); ok {
			return n, nil
		}
	}
	if v.Value.Kind != kindNumber {
		return 0, &ScalarTypeError{Operation: name, Left: valueTypeOfScalar(fromSScalar(v.Value)), Right: TypeNumber}
	}
	if v.Value.IsInt {
		return v.Value.IVal, nil
	}
	if n, ok := sqlscalar.RoundNumberToInt64(v.Value.Num); ok {
		return n, nil
	}
	return 0, &ScalarTypeError{Operation: name, Left: TypeNumber, Right: TypeNumber}
}

func growScalarArena(arena *[]byte, additional int) {
	if additional <= 0 || cap(*arena)-len(*arena) >= additional {
		return
	}
	need := len(*arena) + additional
	newCap := need
	if need <= maxRetainedScalarEvalArenaBytes {
		if doubled := cap(*arena) * 2; doubled > newCap {
			newCap = min(doubled, maxRetainedScalarEvalArenaBytes)
		}
	}
	buf := make([]byte, len(*arena), newCap)
	copy(buf, *arena)
	*arena = buf
}

func (b *intermediateBudget) reserveScalarArena(charge *int64, arena *[]byte, need int64, resource string) error {
	if need <= 0 || int64(cap(*arena)-len(*arena)) >= need {
		return nil
	}
	if b == nil {
		return nil
	}
	if err := b.reserve(resource, need); err != nil {
		return err
	}
	if charge != nil {
		*charge = saturatedBytes(*charge, need)
	}
	return nil
}

func classifyComputedNumber(raw []byte) scalar {
	if len(raw) == 0 {
		return scalar{kind: kindNull}
	}
	if raw[0] != '+' && bytes.IndexAny(raw, ".eE") < 0 {
		if i, err := strconv.ParseInt(byteview.String(raw), 10, 64); err == nil {
			return scalar{kind: kindNumber, isInt: true, ival: i, num: raw, raw: raw}
		}
	}
	return scalar{kind: kindNumber, num: raw, raw: raw}
}

func scalarFromResultCell(cell Cell, scratch *[]byte) scalar {
	return fromSScalar(sqlscalar.ScalarFromResultCell(toQCell(cell), scratch))
}

func valueTypeOfScalar(value scalar) ValueType {
	return sqlscalar.ValueTypeOfScalar(toSScalar(value))
}

func castScalarArray(pos int, value statementScalarValue, arena *[]byte, intermediate *intermediateBudget, charge *int64) (statementScalarValue, error) {
	var st sqlscalar.State
	var qi qcell.IntermediateBudget
	var qCharge int64
	node := sqlscalar.Node{Kind: sqlscalar.NodeCast, Cast: sqlast.ScalarCastArray, Pos: pos}
	out, err := st.EvalCast(&node, value, arena, nil, bindQIntBudget(&qi, intermediate), &qCharge)
	if qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar cast workspace", qCharge); rErr != nil {
			return statementScalarValue{}, rErr
		}
		*charge = saturatedBytes(*charge, qCharge)
	}
	return out, mapWindowErr(err)
}

func regexFlags(insensitive bool) string {
	if insensitive {
		return "i"
	}
	return ""
}

func cachedPGRegexp(pat, flags string) (*regexp.Regexp, error) {
	cr, err := sqlscalar.CachedCompiledPGRegexp(pat, flags)
	if err != nil {
		return nil, err
	}
	return cr.Regexp(), nil
}

func pgInputIsValid(text, target string, cancel *CancelFlag) (bool, error) {
	var qc qcell.CancelFlag
	ok, err := sqlscalar.PGInputIsValid(text, target, bindQCancel(&qc, cancel))
	return ok, mapWindowErr(err)
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	if len(s) <= maxRunes {
		return s
	}
	n := 0
	for i := range s {
		if n == maxRunes {
			return s[:i]
		}
		n++
	}
	return s
}

func buildPooledJSONIndex(buf *[]vibejson.IndexEntry, src []byte) (vibejson.Index, error) {
	need := max(len(src)/8+8, 1)
	limit := len(src) + 2
	for {
		if cap(*buf) < need {
			*buf = make([]vibejson.IndexEntry, need)
		}
		idx, err := vibejson.BuildIndex(src, (*buf)[:cap(*buf)])
		if err != document.ErrIndexFull || cap(*buf) >= limit {
			return idx, err
		}
		next := cap(*buf) * 2
		if next < need || next > limit {
			next = limit
		}
		need = next
	}
}

func inferParameterOperand(r *statementScalar, param, other int32) {
	node := &r.state.Nodes[param]
	if node.Kind != statementScalarLiteral || node.Operand.Kind != sqlast.OperandParam ||
		node.SQLType != sqlast.SQLTypeUnknown {
		return
	}
	if t := r.state.Nodes[other].SQLType; t.IsInteger() {
		node.SQLType = t
	}
}

func coerceIntegerParameter(node *statementScalarNode) error {
	value := node.Bound
	switch value.Kind {
	case kindString:
		bits := 64
		switch node.SQLType {
		case sqlast.SQLTypeInt2:
			bits = 16
		case sqlast.SQLTypeInt4:
			bits = 32
		}
		n, err := pginput.Integer(value.SVal, bits, nil)
		switch err {
		case nil:
		case pginput.ErrIntegerRange:
			return &ScalarIntegerRangeError{Pos: node.Pos, Type: node.SQLType}
		default:
			return &ScalarInvalidTextError{Pos: node.Pos, Target: strings.ToUpper(node.SQLType.String())}
		}
		node.Bound = sqlscalar.Scalar{Kind: kindNumber, IsInt: true, IVal: n}
	case kindNumber:
		var n int64
		ok := false
		if value.IsInt {
			n, ok = value.IVal, true
		} else {
			n, ok = sqlscalar.RoundNumberToInt64(value.Num)
		}
		if !ok {
			return &ScalarIntegerRangeError{Pos: node.Pos, Type: node.SQLType}
		}
		if (node.SQLType == sqlast.SQLTypeInt2 && (n < math.MinInt16 || n > math.MaxInt16)) ||
			(node.SQLType == sqlast.SQLTypeInt4 && (n < math.MinInt32 || n > math.MaxInt32)) {
			return &ScalarIntegerRangeError{Pos: node.Pos, Type: node.SQLType}
		}
		node.Bound = sqlscalar.Scalar{Kind: kindNumber, IsInt: true, IVal: n}
	}
	return nil
}

func literalType(s *Statement, v sqlast.Operand) sqlast.SQLType {
	if v.Kind == sqlast.OperandParam {
		if s == nil {
			return sqlast.SQLTypeUnknown
		}
		return s.ParameterType(v.Ordinal).SQLType()
	}
	return sqlast.OperandType(v)
}

func RoundNumberToInt64(raw []byte) (int64, bool) {
	return sqlscalar.RoundNumberToInt64(raw)
}
