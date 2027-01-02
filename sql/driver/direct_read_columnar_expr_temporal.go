package driver

import (
	"math"
	"strings"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibeexpr/sqldatetime"
)

func temporalTruncUnit(field string) (int64, bool) {
	switch {
	case sqldatetime.EqualFoldASCII(field, "second"):
		return 1_000_000, true
	case sqldatetime.EqualFoldASCII(field, "minute"):
		return 60_000_000, true
	case sqldatetime.EqualFoldASCII(field, "hour"):
		return 3_600_000_000, true
	case sqldatetime.EqualFoldASCII(field, "day"):
		return 86_400_000_000, true
	default:
		return 0, false
	}
}

func floorMulSigned(x, unit int64) (int64, bool) {
	if unit <= 0 {
		return 0, false
	}
	rem := x % unit
	if rem < 0 {
		if x < math.MinInt64+unit+rem {
			return 0, false
		}
		return x - rem - unit, true
	}
	return x - rem, true
}

func groupDateTruncUnit(field string) (unit int64, isWeek bool, ok bool) {
	switch {
	case sqldatetime.EqualFoldASCII(field, "microseconds"), sqldatetime.EqualFoldASCII(field, "microsecond"):
		return 1, false, true
	case sqldatetime.EqualFoldASCII(field, "milliseconds"), sqldatetime.EqualFoldASCII(field, "millisecond"):
		return 1_000, false, true
	case sqldatetime.EqualFoldASCII(field, "second"), sqldatetime.EqualFoldASCII(field, "seconds"):
		return 1_000_000, false, true
	case sqldatetime.EqualFoldASCII(field, "minute"), sqldatetime.EqualFoldASCII(field, "minutes"):
		return 60_000_000, false, true
	case sqldatetime.EqualFoldASCII(field, "hour"), sqldatetime.EqualFoldASCII(field, "hours"):
		return 3_600_000_000, false, true
	case sqldatetime.EqualFoldASCII(field, "day"), sqldatetime.EqualFoldASCII(field, "days"):
		return 86_400_000_000, false, true
	case sqldatetime.EqualFoldASCII(field, "week"), sqldatetime.EqualFoldASCII(field, "weeks"):
		return 7 * 86_400_000_000, true, true
	default:
		return 0, false, false
	}
}

func floorTruncMicros(ts, unit int64, isWeek bool) (int64, bool) {
	if unit <= 0 {
		return 0, false
	}
	if unit == 1 {
		return ts, true
	}
	const weekOffset = 3 * 86_400_000_000 // shifts Monday 1969-12-29 00:00:00Z to 0
	if isWeek {
		if ts > math.MaxInt64-weekOffset {
			return 0, false
		}
		floored, ok := floorMulSigned(ts+weekOffset, unit)
		if !ok || floored < math.MinInt64+weekOffset {
			return 0, false
		}
		return floored - weekOffset, true
	}
	return floorMulSigned(ts, unit)
}

func (b *durableWhereBuilder) temporalColNode(phys int) (int32, bool) {
	slot, ok := b.bindTypedCol(phys, dColTemporal)
	if !ok {
		return -1, false
	}
	return b.push(exprjit.ColRef(slot))
}

func (b *durableWhereBuilder) bindTemporalParam(argIdx int, kind typedColumnKind) (int32, bool) {
	for _, tb := range b.temporalBinds {
		if tb.argIdx == argIdx && tb.kind == kind {
			return b.push(exprjit.ParamI64(int(tb.slot)))
		}
	}
	if b.nParam >= exprjit.MaxParams {
		return -1, false
	}
	sl := b.nParam
	b.nParam++
	b.temporalBinds = append(b.temporalBinds, durableTemporalBind{argIdx: argIdx, slot: sl, kind: kind})
	return b.push(exprjit.ParamI64(int(sl)))
}

func computedAllTemporalFoldable(a *computedArgs) bool {
	if a == nil || len(a.operands) == 0 {
		return false
	}
	for i := range a.operands {
		o := &a.operands[i]
		kind := typedTimestampTZ
		isDate := false
		switch o.Type {
		case sqlast.SQLTypeDate:
			kind = typedDate
			isDate = true
		case sqlast.SQLTypeTimestamp:
			kind = typedTimestamp
		case sqlast.SQLTypeTimestampTZ, sqlast.SQLTypeUnknown:
		default:
			return false
		}
		if _, ok := tryFoldNowExpr(o.Expr, isDate); ok {
			continue
		}
		if _, ok := tryFoldLitTemporalExpr(o.Expr, kind); ok {
			continue
		}
		return false
	}
	return true
}

func (b *durableWhereBuilder) bindComputedTemporal(compIdx int, kind typedColumnKind) (int32, bool) {
	if b.s.computed == nil || compIdx < 0 || compIdx >= len(b.s.computed.operands) {
		return -1, false
	}
	expr := b.s.computed.operands[compIdx].Expr
	if nb, ok := tryFoldNowExpr(expr, kind == typedDate); ok {
		if b.nParam >= exprjit.MaxParams {
			return -1, false
		}
		sl := b.nParam
		b.nParam++
		nb.slot = sl
		b.nowBinds = append(b.nowBinds, nb)
		return b.push(exprjit.ParamI64(int(sl)))
	}
	if v, ok := tryFoldLitTemporalExpr(expr, kind); ok {
		return b.push(exprjit.ConstI64(v))
	}
	return -1, false
}

func (b *durableWhereBuilder) bindTemporalOperand(op *sqlast.Operand, kind typedColumnKind) (int32, bool) {
	switch op.Kind {
	case sqlast.OperandString:
		v, ok := parseTemporalValue(kind, op.Text)
		if !ok {
			return -1, false
		}
		return b.push(exprjit.ConstI64(v))
	case sqlast.OperandParam:
		if b.s.computed != nil && op.Ordinal >= b.s.params {
			return b.bindComputedTemporal(op.Ordinal-b.s.params, kind)
		}
		argIdx, ok := resolveDirectParamIdx(b.s, op.Ordinal)
		if !ok {
			return -1, false
		}
		return b.bindTemporalParam(argIdx, kind)
	default:
		return -1, false
	}
}

func (b *durableWhereBuilder) emitDateTrunc(colNode int32, unit int64) (int32, bool) {
	if unit <= 0 {
		return -1, false
	}
	if unit > b.maxTruncUnit {
		b.maxTruncUnit = unit
	}
	rem, ok := b.push(exprjit.Node{Op: exprjit.OpModConst, A: colNode, B: -1, C: -1, Imm: unit})
	if !ok {
		return -1, false
	}
	trunc0, ok := b.push(exprjit.Binary(exprjit.OpSub, colNode, rem))
	if !ok {
		return -1, false
	}
	zero, ok := b.push(exprjit.ConstI64(0))
	if !ok {
		return -1, false
	}
	unitNode, ok := b.push(exprjit.ConstI64(unit))
	if !ok {
		return -1, false
	}
	isNeg, ok := b.push(exprjit.Binary(exprjit.OpLt, rem, zero))
	if !ok {
		return -1, false
	}
	adj, ok := b.push(exprjit.Ternary(exprjit.OpSelect, isNeg, unitNode, zero))
	if !ok {
		return -1, false
	}
	return b.push(exprjit.Binary(exprjit.OpSub, trunc0, adj))
}

func parseIntervalScalar(se *sqlast.ScalarExpr) (months, days int, dur time.Duration, ok bool) {
	var raw string
	switch {
	case se == nil:
		return 0, 0, 0, false
	case se.Kind == sqlast.ScalarCast && se.CastHint == sqlast.ScalarCastHintInterval &&
		se.Left != nil && se.Left.Kind == sqlast.ScalarLiteral && se.Left.Value.Kind == sqlast.OperandString:
		raw = se.Left.Value.Text
	case se.Kind == sqlast.ScalarLiteral && se.Value.Kind == sqlast.OperandString && se.Value.Type == sqlast.SQLTypeInterval:
		raw = se.Value.Text
	default:
		return 0, 0, 0, false
	}
	iv, err := pginput.ParseInterval(raw)
	if err != nil || iv.Micros > math.MaxInt64/1000 || iv.Micros < math.MinInt64/1000 {
		return 0, 0, 0, false
	}
	d := time.Duration(iv.Micros) * time.Microsecond
	if iv.Months == math.MinInt32 || iv.Days == math.MinInt32 || d == math.MinInt64 {
		return 0, 0, 0, false
	}
	return int(iv.Months), int(iv.Days), d, true
}

func addNowInterval(nb *durableNowBind, months, days int, dur time.Duration, subtract bool) bool {
	if nb.postTruncUnit != 0 {
		return false
	}
	if subtract {
		months, days, dur = -months, -days, -dur
	}
	if nb.isDate && dur != 0 {
		return false
	}
	m64 := int64(nb.months) + int64(months)
	d64 := int64(nb.days) + int64(days)
	if m64 > math.MaxInt32 || m64 < math.MinInt32 || d64 > math.MaxInt32 || d64 < math.MinInt32 {
		return false
	}
	if (dur > 0 && nb.dur > math.MaxInt64-dur) || (dur < 0 && nb.dur < math.MinInt64-dur) {
		return false
	}
	nb.months, nb.days, nb.dur = int(m64), int(d64), nb.dur+dur
	return true
}

func tryFoldNowExpr(se *sqlast.ScalarExpr, isDate bool) (durableNowBind, bool) {
	if se == nil {
		return durableNowBind{}, false
	}
	switch se.Kind {
	case sqlast.ScalarFunc:
		if se.Value.Kind != sqlast.OperandString {
			return durableNowBind{}, false
		}
		fn := se.Value.Text
		if len(se.Whens) == 0 {
			switch fn {
			case "now", "transaction_timestamp", "current_timestamp", "localtimestamp":
				return durableNowBind{isDate: isDate}, !isDate
			case "current_date":
				return durableNowBind{isDate: isDate}, isDate
			}
			return durableNowBind{}, false
		}
		if fn == "date_trunc" && len(se.Whens) == 2 && se.Whens[0].Result != nil &&
			se.Whens[0].Result.Kind == sqlast.ScalarLiteral && se.Whens[0].Result.Value.Kind == sqlast.OperandString {
			if isDate {
				return durableNowBind{}, false
			}
			unit, okU := temporalTruncUnit(se.Whens[0].Result.Value.Text)
			if !okU {
				return durableNowBind{}, false
			}
			nb, okN := tryFoldNowExpr(se.Whens[1].Result, false)
			if !okN {
				return durableNowBind{}, false
			}
			if nb.months == 0 && nb.days == 0 && nb.dur == 0 && nb.preTruncUnit == 0 {
				nb.preTruncUnit = unit
			} else if nb.postTruncUnit == 0 {
				nb.postTruncUnit = unit
			} else {
				return durableNowBind{}, false
			}
			return nb, true
		}
		return durableNowBind{}, false
	case sqlast.ScalarBinary:
		if se.Op != sqlast.ScalarAdd && se.Op != sqlast.ScalarSubtract {
			return durableNowBind{}, false
		}
		sub := se.Op == sqlast.ScalarSubtract
		if m, d, dur, okI := parseIntervalScalar(se.Right); okI {
			nb, okN := tryFoldNowExpr(se.Left, isDate)
			if !okN || !addNowInterval(&nb, m, d, dur, sub) {
				return durableNowBind{}, false
			}
			return nb, true
		}
		if !sub {
			if m, d, dur, okI := parseIntervalScalar(se.Left); okI {
				nb, okN := tryFoldNowExpr(se.Right, isDate)
				if !okN || !addNowInterval(&nb, m, d, dur, false) {
					return durableNowBind{}, false
				}
				return nb, true
			}
		}
	}
	return durableNowBind{}, false
}

func extractTemporalLitText(se *sqlast.ScalarExpr) (string, typedColumnKind, bool) {
	if se == nil {
		return "", typedNone, false
	}
	if se.Kind == sqlast.ScalarLiteral && se.Value.Kind == sqlast.OperandString {
		switch se.Value.Type {
		case sqlast.SQLTypeDate:
			return se.Value.Text, typedDate, true
		case sqlast.SQLTypeTimestamp:
			return se.Value.Text, typedTimestamp, true
		case sqlast.SQLTypeTimestampTZ:
			return se.Value.Text, typedTimestampTZ, true
		default:
			return se.Value.Text, typedNone, true
		}
	}
	if se.Kind == sqlast.ScalarCast && se.Left != nil && se.Left.Kind == sqlast.ScalarLiteral && se.Left.Value.Kind == sqlast.OperandString {
		switch se.CastHint {
		case sqlast.ScalarCastHintTimestamp:
			return se.Left.Value.Text, typedTimestamp, true
		case sqlast.ScalarCastHintTimestamptz:
			return se.Left.Value.Text, typedTimestampTZ, true
		case sqlast.ScalarCastHintDate:
			return se.Left.Value.Text, typedDate, true
		case sqlast.ScalarCastHintOther:
			if se.Left.Value.Type == sqlast.SQLTypeDate {
				return se.Left.Value.Text, typedDate, true
			}
		}
	}
	return "", typedNone, false
}

func tryFoldLitTemporalExpr(se *sqlast.ScalarExpr, targetKind typedColumnKind) (int64, bool) {
	if se == nil {
		return 0, false
	}
	if raw, litKind, ok := extractTemporalLitText(se); ok {
		if litKind != typedNone && litKind != targetKind {
			return 0, false
		}
		return parseTemporalValue(targetKind, raw)
	}
	if se.Kind == sqlast.ScalarFunc && se.Value.Kind == sqlast.OperandString &&
		se.Value.Text == "date_trunc" && len(se.Whens) == 2 && targetKind != typedDate &&
		se.Whens[0].Result != nil && se.Whens[0].Result.Kind == sqlast.ScalarLiteral &&
		se.Whens[0].Result.Value.Kind == sqlast.OperandString {
		unit, okU := temporalTruncUnit(se.Whens[0].Result.Value.Text)
		if !okU {
			return 0, false
		}
		v, okV := tryFoldLitTemporalExpr(se.Whens[1].Result, targetKind)
		if !okV {
			return 0, false
		}
		return floorMulSigned(v, unit)
	}
	if se.Kind == sqlast.ScalarBinary && (se.Op == sqlast.ScalarAdd || se.Op == sqlast.ScalarSubtract) {
		sub := se.Op == sqlast.ScalarSubtract
		var base *sqlast.ScalarExpr
		var m, d int
		var dur time.Duration
		var okI bool
		if m, d, dur, okI = parseIntervalScalar(se.Right); okI {
			base = se.Left
		} else if !sub {
			if m, d, dur, okI = parseIntervalScalar(se.Left); okI {
				base = se.Right
			}
		}
		if !okI {
			return 0, false
		}
		v, okV := tryFoldLitTemporalExpr(base, targetKind)
		if !okV {
			return 0, false
		}
		if sub {
			m, d, dur = -m, -d, -dur
		}
		if targetKind == typedDate {
			if dur != 0 {
				return 0, false
			}
			ts := time.Unix(v*86400, 0).UTC()
			res := sqldatetime.AddPGInterval(ts, 0, m, d, 0)
			return res.Unix() / 86400, true
		}
		ts := time.UnixMicro(v).UTC()
		res := sqldatetime.AddPGInterval(ts, 0, m, d, dur)
		return timeToUnixMicroChecked(res)
	}
	return 0, false
}

func (b *durableWhereBuilder) lowerTemporalScalar(se *sqlast.ScalarExpr, targetKind typedColumnKind) (int32, bool) {
	if se == nil {
		return -1, false
	}
	if se.Kind == sqlast.ScalarPath {
		phys, k, ok := b.typedColPhys(se.Path)
		if !ok || !isTemporalTypedKind(k) || (targetKind != typedNone && k != targetKind) {
			return -1, false
		}
		return b.temporalColNode(phys)
	}
	if se.Kind == sqlast.ScalarFunc && se.Value.Kind == sqlast.OperandString &&
		se.Value.Text == "date_trunc" && len(se.Whens) == 2 &&
		se.Whens[1].Result != nil && se.Whens[1].Result.Kind == sqlast.ScalarPath {
		if se.Whens[0].Result == nil || se.Whens[0].Result.Kind != sqlast.ScalarLiteral || se.Whens[0].Result.Value.Kind != sqlast.OperandString {
			return -1, false
		}
		phys, k, ok := b.typedColPhys(se.Whens[1].Result.Path)
		if !ok || (k != typedTimestamp && k != typedTimestampTZ) || (targetKind != typedNone && k != targetKind) {
			return -1, false
		}
		unit, okU := temporalTruncUnit(se.Whens[0].Result.Value.Text)
		if !okU {
			return -1, false
		}
		colNode, okC := b.temporalColNode(phys)
		if !okC {
			return -1, false
		}
		return b.emitDateTrunc(colNode, unit)
	}
	if targetKind == typedNone {
		return -1, false
	}
	if nb, ok := tryFoldNowExpr(se, targetKind == typedDate); ok {
		if b.nParam >= exprjit.MaxParams {
			return -1, false
		}
		sl := b.nParam
		b.nParam++
		nb.slot = sl
		b.nowBinds = append(b.nowBinds, nb)
		return b.push(exprjit.ParamI64(int(sl)))
	}
	if v, ok := tryFoldLitTemporalExpr(se, targetKind); ok {
		return b.push(exprjit.ConstI64(v))
	}
	if se.Kind == sqlast.ScalarLiteral && se.Value.Kind == sqlast.OperandParam {
		return b.bindTemporalOperand(&se.Value, targetKind)
	}
	return -1, false
}

func inferTemporalKindFromScalar(b *durableWhereBuilder, se *sqlast.ScalarExpr) typedColumnKind {
	if se == nil {
		return typedNone
	}
	if se.Kind == sqlast.ScalarPath {
		if _, k, ok := b.typedColPhys(se.Path); ok && isTemporalTypedKind(k) {
			return k
		}
	}
	if se.Kind == sqlast.ScalarFunc && se.Value.Kind == sqlast.OperandString &&
		se.Value.Text == "date_trunc" && len(se.Whens) == 2 &&
		se.Whens[1].Result != nil && se.Whens[1].Result.Kind == sqlast.ScalarPath {
		if _, k, ok := b.typedColPhys(se.Whens[1].Result.Path); ok && (k == typedTimestamp || k == typedTimestampTZ) {
			return k
		}
	}
	return typedNone
}

func (b *durableWhereBuilder) lowerTemporalCompare(ex *sqlast.Expr, phys int, kind typedColumnKind) (int32, bool) {
	op, okOp := exprCompareOp(ex.Op)
	if !okOp {
		return -1, false
	}
	lhs, ok := b.temporalColNode(phys)
	if !ok {
		return -1, false
	}
	var rhs int32
	if ex.RightPath != nil {
		rPhys, rKind, rOK := b.typedColPhys(ex.RightPath)
		if !rOK || rKind != kind {
			return -1, false
		}
		if rhs, ok = b.temporalColNode(rPhys); !ok {
			return -1, false
		}
	} else if rhs, ok = b.bindTemporalOperand(&ex.Value, kind); !ok {
		return -1, false
	}
	idx, ok := b.push(exprjit.Binary(op, lhs, rhs))
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *durableWhereBuilder) lowerTemporalBetween(ex *sqlast.Expr, phys int, kind typedColumnKind) (int32, bool) {
	if len(ex.List) != 2 || ex.RightPath != nil {
		return -1, false
	}
	lhs, ok := b.temporalColNode(phys)
	if !ok {
		return -1, false
	}
	lo, ok1 := b.bindTemporalOperand(&ex.List[0], kind)
	hi, ok2 := b.bindTemporalOperand(&ex.List[1], kind)
	if !ok1 || !ok2 {
		return -1, false
	}
	idx, ok := b.push(exprjit.Ternary(exprjit.OpBetween, lhs, lo, hi))
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *durableWhereBuilder) lowerTemporalIn(phys int, kind typedColumnKind, list []sqlast.Operand, negated bool) (int32, bool) {
	vals := make([]int64, 0, len(list))
	for i := range list {
		if list[i].Kind != sqlast.OperandString {
			return -1, false
		}
		v, ok := parseTemporalValue(kind, list[i].Text)
		if !ok {
			return -1, false
		}
		vals = append(vals, v)
	}
	lhs, ok := b.temporalColNode(phys)
	if !ok {
		return -1, false
	}
	return b.lowerInt64ValsIn(lhs, vals, negated)
}

func (b *durableWhereBuilder) lowerTemporalIsNull(phys int, negated bool) (int32, bool) {
	lhs, ok := b.temporalColNode(phys)
	if !ok {
		return -1, false
	}
	op := exprjit.OpIsNull
	if negated {
		op = exprjit.OpIsNotNull
	}
	return b.push(exprjit.Unary(op, lhs))
}

func (b *durableWhereBuilder) lowerTemporalArrayQuantParam(ex *sqlast.Expr, phys int, kind typedColumnKind) (int32, bool) {
	if !b.allowInSets || len(b.probeSets) >= exprjit.MaxProbeTables {
		return -1, false
	}
	if ex.ScalarLeft != nil || ex.ScalarRight == nil ||
		ex.ScalarRight.Kind != sqlast.ScalarLiteral || ex.ScalarRight.Value.Kind != sqlast.OperandParam {
		return -1, false
	}
	negated := false
	switch {
	case ex.Op == sqlast.OpEq && !ex.Insensitive:
	case ex.Op == sqlast.OpNe && ex.Insensitive:
		negated = true
	default:
		return -1, false
	}
	argIdx, ok := resolveDirectParamIdx(b.s, ex.ScalarRight.Value.Ordinal)
	if !ok {
		return -1, false
	}
	lhs, ok := b.temporalColNode(phys)
	if !ok {
		return -1, false
	}
	slot := uint8(len(b.probeSets))
	b.probeSets = append(b.probeSets, durableProbeSet{
		slot:       slot,
		argIdx:     argIdx,
		colPos:     -1,
		isTemporal: true,
		tempKind:   kind,
	})
	idx, ok := b.push(exprjit.Node{Op: exprjit.OpHashProbeSlotExists, A: lhs, B: -1, C: -1, Imm: int64(slot)})
	return b.negateIf(idx, ok, negated)
}

func parseTemporalArrayString(s string, kind typedColumnKind, dst *[]int64) bool {
	if len(s) < 2 {
		return false
	}
	openB, closeB := s[0], s[len(s)-1]
	if !((openB == '[' && closeB == ']') || (openB == '{' && closeB == '}')) {
		return false
	}
	body := s[1 : len(s)-1]
	out := (*dst)[:0]
	for len(body) > 0 {
		for len(body) > 0 && (body[0] == ' ' || body[0] == '\t') {
			body = body[1:]
		}
		if len(body) == 0 {
			return false
		}
		comma := len(body)
		for i := range len(body) {
			if body[i] == ',' {
				comma = i
				break
			}
		}
		tok := strings.TrimSpace(body[:comma])
		if len(tok) >= 2 && tok[0] == '"' && tok[len(tok)-1] == '"' {
			tok = tok[1 : len(tok)-1]
		}
		v, ok := parseTemporalValue(kind, tok)
		if !ok {
			return false
		}
		out = append(out, v)
		if comma == len(body) {
			break
		}
		body = body[comma+1:]
	}
	if len(out) == 0 {
		return false
	}
	*dst = out
	return true
}

func coerceDurableTemporalSliceArg(raw any, kind typedColumnKind, dst *[]int64) bool {
	switch xs := raw.(type) {
	case string:
		return parseTemporalArrayString(xs, kind, dst)
	case []string:
		if len(xs) == 0 {
			return false
		}
		if cap(*dst) < len(xs) {
			*dst = make([]int64, len(xs))
		}
		out := (*dst)[:len(xs)]
		for i, s := range xs {
			v, ok := parseTemporalValue(kind, s)
			if !ok {
				return false
			}
			out[i] = v
		}
		*dst = out
		return true
	case []time.Time:
		if len(xs) == 0 {
			return false
		}
		if cap(*dst) < len(xs) {
			*dst = make([]int64, len(xs))
		}
		out := (*dst)[:len(xs)]
		for i, t := range xs {
			v, ok := coerceDurableTemporalArg(t, kind)
			if !ok {
				return false
			}
			out[i] = v
		}
		*dst = out
		return true
	default:
		return false
	}
}

func coerceDurableTemporalArg(raw any, kind typedColumnKind) (int64, bool) {
	switch x := raw.(type) {
	case time.Time:
		if kind == typedDate {
			if x.Hour() != 0 || x.Minute() != 0 || x.Second() != 0 || x.Nanosecond() != 0 {
				return 0, false
			}
			return time.Date(x.Year(), x.Month(), x.Day(), 0, 0, 0, 0, time.UTC).Unix() / 86400, true
		}
		if kind == typedTimestamp {
			y, mo, d := x.Date()
			h, mi, se := x.Clock()
			return timeToUnixMicroChecked(time.Date(y, mo, d, h, mi, se, x.Nanosecond(), time.UTC))
		}
		return timeToUnixMicroChecked(x)
	case *time.Time:
		if x != nil {
			return coerceDurableTemporalArg(*x, kind)
		}
	case string:
		return parseTemporalValue(kind, x)
	case []byte:
		return parseTemporalValue(kind, string(x))
	case *string:
		if x != nil {
			return parseTemporalValue(kind, *x)
		}
	case *[]byte:
		if x != nil {
			return parseTemporalValue(kind, string(*x))
		}
	}
	return 0, false
}

func evalDurableNowBind(nb durableNowBind, nowMicros int64) (int64, bool) {
	now := time.UnixMicro(nowMicros).UTC()
	if nb.preTruncUnit != 0 {
		tm, ok := floorMulSigned(nowMicros, nb.preTruncUnit)
		if !ok {
			return 0, false
		}
		now = time.UnixMicro(tm).UTC()
	}
	if nb.isDate {
		y, m, d := now.Date()
		base := time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
		res := sqldatetime.AddPGInterval(base, 0, nb.months, nb.days, 0)
		return res.Unix() / 86400, true
	}
	if nb.months != 0 || nb.days != 0 || nb.dur != 0 {
		now = sqldatetime.AddPGInterval(now, 0, nb.months, nb.days, nb.dur)
	}
	v, ok := timeToUnixMicroChecked(now)
	if !ok {
		return 0, false
	}
	if nb.postTruncUnit != 0 {
		return floorMulSigned(v, nb.postTruncUnit)
	}
	return v, true
}

func bindDurableTemporalParams(binds []durableTemporalBind, args []any, in *exprjit.EvalInput) bool {
	for _, tb := range binds {
		if tb.argIdx >= len(args) {
			return false
		}
		v, ok := coerceDurableTemporalArg(args[tb.argIdx], tb.kind)
		if !ok {
			return false
		}
		in.ParamsI64[tb.slot] = v
	}
	return true
}

func bindDurableNowParams(binds []durableNowBind, nowMicros int64, in *exprjit.EvalInput) bool {
	for _, nb := range binds {
		v, ok := evalDurableNowBind(nb, nowMicros)
		if !ok {
			return false
		}
		in.ParamsI64[nb.slot] = v
	}
	return true
}
