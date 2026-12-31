package driver

import (
	"bytes"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibeexpr/sqldatetime"
	"github.com/thesyncim/vibekit/pgv3enc"
)

type durableBoundKind uint8

const (
	dBoundColI64 durableBoundKind = iota
	dBoundColF64
	dBoundConstI64
	dBoundConstF64
	dBoundParamI64
	dBoundParamF64
	dBoundI64ToF64
	dBoundNegI64
	dBoundNegF64
	dBoundBinI64
	dBoundBinF64
	dBoundNullI64
	dBoundNullF64
	dBoundSelectI64
	dBoundSelectF64
	dBoundCoalesceI64
	dBoundCoalesceF64
	dBoundNullIfI64
	dBoundMinMaxI64
	dBoundMinMaxF64
	dBoundAbsI64
	dBoundAbsF64
	dBoundSqrtF64
	dBoundModI64
	dBoundBitwiseI64
	dBoundShiftI64
	dBoundJSONBMeta
)

type durableBoundNode struct {
	kind      durableBoundKind
	op        sqlast.ScalarOp
	colPos    int // physical col index during build, remapped to cc.cols index after sort
	pSlot     uint8
	widthBits uint8 // 16, 32, or 64 for dBoundShiftI64
	a, b      int
	constI    int64
	constF    float64
	jsonb     *jsonbBindMeta
}

type durableBoundInterval struct {
	loI, hiI int64
	loF, hiF float64
	isNull   bool
}

type durableExprVal struct {
	node    int32
	bound   int
	isFloat bool
	isConst bool
	constI  int64
	constF  float64
}

type durableProjPlan struct {
	outColIdx    int
	isFloat      bool
	hasNullSynth bool
	maxPrec      bool
	prog         durableExprProg
	cols         []int // exprCol -> index in cc.cols
	floatCols    []int // indices in cc.cols needing NaN/Inf check
	params       []durableParamBind
	bounds       []durableBoundNode
	checkRoot    int
	out          directColumnarCol
}

type durableMultiAggCol struct {
	agg             sqlast.AggKind
	isStar          bool
	isFilteredCount bool
	isFloat         bool
	isDecimal       bool
	colPos          int // physical col index during build, remapped to cc.cols index after sort
}

type durableDecimalBind struct {
	slot    uint8
	colPos  int // physical col index during build, remapped to cc.cols index after sort
	argIdx  int // -1 for literal
	litText string
}

const (
	dStrExact uint8 = iota
	dStrPrefix
	dStrContains
)

type durableStrTargetBind struct {
	argIdx      int // -1 for literal
	slot        uint8
	likeKind    uint8
	isLikeParam bool
	insensitive bool
	lowerOnly   bool
	ciColMask   uint8
	lit         []byte
}

type durableColKind uint8

const (
	dColDefault durableColKind = iota
	dColTemporal
	dColTemporalTrunc
	dColUUIDHi
	dColUUIDLo
	dColJSONB
)

type durableTemporalBind struct {
	argIdx int
	slot   uint8
	kind   typedColumnKind
}

type durableUUIDBind struct {
	argIdx int
	slotHi uint8
	slotLo uint8
}

type durableNowBind struct {
	slot          uint8
	isDate        bool
	preTruncUnit  int64
	postTruncUnit int64
	months        int
	days          int
	dur           time.Duration
}

type durableProbeSet struct {
	slot        uint8
	argIdx      int // >= 0 for = ANY($1) / != ALL($1) slice param, -1 for literal set
	colPos      int // physical col index for decimal, remapped to cc.cols index after sort
	isDecimal   bool
	isTemporal  bool
	tempKind    typedColumnKind
	decBuilt    bool
	scaleCached int
	decTexts    []string
	keys        []int64
	occ         []uint64
	tmpKeys     []int64
}

type durableBitsetBind struct {
	slot    uint8
	colPos  int // physical col index during build, remapped to cc.cols index after sort
	litSet  map[string]struct{}
	built   bool
	gen     uint64
	numDict int
	bits    []uint64
}

type durableMultiAggPlan struct {
	prog          durableExprProg
	cols          []int // exprCol -> index in cc.cols
	colKinds      []durableColKind
	floatCols     []int // indices in cc.cols needing NaN/Inf check
	maxPrec       bool
	params        []durableParamBind
	decs          []durableDecimalBind
	temporalBinds []durableTemporalBind
	uuidBinds     []durableUUIDBind
	nowBinds      []durableNowBind
	maxTruncUnit  int64
	strCols       []int // strViewCol -> index in cc.cols
	strTgts       []durableStrTargetBind
	probeSets     []durableProbeSet
	bitsets       []durableBitsetBind
	arrays        []durableArrayBind
	strProbes     []durableStrProbeSet
	bounds        []durableBoundNode
	aggBounds     []int // bound index per agg (-1 for COUNT(*))
	aggSpecs      []durableMultiAggCol
	usesFilter    bool
}

type durableWhereBuilder struct {
	s             *stmt
	cSchema       *query.ColumnarSchema
	colKinds      []typedColumnKind
	scanCols      []int
	nodes         []exprjit.Node
	exprPhys      []int
	exprKinds     []durableColKind
	floatPhys     []int
	params        []durableParamBind
	decs          []durableDecimalBind
	temporalBinds []durableTemporalBind
	uuidBinds     []durableUUIDBind
	nowBinds      []durableNowBind
	maxTruncUnit  int64
	strPhys       []int
	strTgts       []durableStrTargetBind
	probeSets     []durableProbeSet
	bitsets       []durableBitsetBind
	arrays        []durableArrayBind
	bounds        []durableBoundNode
	nParam        uint8
	usesFloat     bool
	hasArith      bool
	hasNullSynth  bool
	allowInSets   bool
	ext           *durableScanWhereExt
	hasNullI64    bool
	nullI64Val    durableExprVal
	hasNullF64    bool
	nullF64Val    durableExprVal
	maxI64Prec    bool // require |col| <= 2^53 if promoting i64 col for mixed compare
}

func (b *durableWhereBuilder) colTypedKind(phys int) typedColumnKind {
	if phys >= 0 && phys < len(b.colKinds) {
		return b.colKinds[phys]
	}
	return typedNone
}

func (b *durableWhereBuilder) typedColPhys(path *sqlast.PathExpr) (int, typedColumnKind, bool) {
	name, ok := directColumn(path)
	if !ok {
		return -1, typedNone, false
	}
	phys := b.cSchema.IndexOf(name)
	if phys < 0 || phys >= len(b.cSchema.Types) || b.cSchema.Types[phys] != columnbatch.TypeBytes {
		return -1, typedNone, false
	}
	k := b.colTypedKind(phys)
	if !isTemporalTypedKind(k) && k != typedUUID {
		return -1, typedNone, false
	}
	return phys, k, true
}

func (b *durableWhereBuilder) bindTypedCol(phys int, kind durableColKind) (uint8, bool) {
	for i, p := range b.exprPhys {
		k := dColDefault
		if i < len(b.exprKinds) {
			k = b.exprKinds[i]
		}
		if p == phys && k == kind {
			return uint8(i), true
		}
	}
	if len(b.exprPhys) >= exprjit.MaxCols {
		return 0, false
	}
	idx := len(b.exprPhys)
	if kind != dColDefault && len(b.exprKinds) < idx {
		for len(b.exprKinds) < idx {
			b.exprKinds = append(b.exprKinds, dColDefault)
		}
	}
	b.exprPhys = append(b.exprPhys, phys)
	if kind != dColDefault || len(b.exprKinds) > 0 {
		b.exprKinds = append(b.exprKinds, kind)
	}
	if !slices.Contains(b.scanCols, phys) {
		b.scanCols = append(b.scanCols, phys)
	}
	return uint8(idx), true
}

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

func (b *durableWhereBuilder) uuidColNodes(phys int) (hi, lo int32, ok bool) {
	sHi, ok1 := b.bindTypedCol(phys, dColUUIDHi)
	sLo, ok2 := b.bindTypedCol(phys, dColUUIDLo)
	if !ok1 || !ok2 {
		return -1, -1, false
	}
	hi, ok1 = b.push(exprjit.ColRef(sHi))
	lo, ok2 = b.push(exprjit.ColRef(sLo))
	return hi, lo, ok1 && ok2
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

func (b *durableWhereBuilder) bindUUIDParam(argIdx int) (hi, lo int32, ok bool) {
	for _, ub := range b.uuidBinds {
		if ub.argIdx == argIdx {
			hi, ok1 := b.push(exprjit.ParamI64(int(ub.slotHi)))
			lo, ok2 := b.push(exprjit.ParamI64(int(ub.slotLo)))
			return hi, lo, ok1 && ok2
		}
	}
	if b.nParam+2 > exprjit.MaxParams {
		return -1, -1, false
	}
	sHi := b.nParam
	sLo := b.nParam + 1
	b.nParam += 2
	b.uuidBinds = append(b.uuidBinds, durableUUIDBind{argIdx: argIdx, slotHi: sHi, slotLo: sLo})
	hi, ok1 := b.push(exprjit.ParamI64(int(sHi)))
	lo, ok2 := b.push(exprjit.ParamI64(int(sLo)))
	return hi, lo, ok1 && ok2
}

func (b *durableWhereBuilder) bindUUIDOperand(op *sqlast.Operand) (hi, lo int32, ok bool) {
	switch op.Kind {
	case sqlast.OperandString:
		h, l, okP := parseUUIDAnyBiased(op.Text)
		if !okP {
			return -1, -1, false
		}
		hi, ok1 := b.push(exprjit.ConstI64(h))
		lo, ok2 := b.push(exprjit.ConstI64(l))
		return hi, lo, ok1 && ok2
	case sqlast.OperandParam:
		argIdx, okP := resolveDirectParamIdx(b.s, op.Ordinal)
		if !okP {
			return -1, -1, false
		}
		return b.bindUUIDParam(argIdx)
	default:
		return -1, -1, false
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

func (b *durableWhereBuilder) emitUUIDCmp(op sqlast.CmpOp, aHi, aLo, bHi, bLo int32) (int32, bool) {
	switch op {
	case sqlast.OpEq:
		hEq, ok1 := b.push(exprjit.Binary(exprjit.OpEq, aHi, bHi))
		lEq, ok2 := b.push(exprjit.Binary(exprjit.OpEq, aLo, bLo))
		if !ok1 || !ok2 {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpAnd, hEq, lEq))
	case sqlast.OpNe:
		hNe, ok1 := b.push(exprjit.Binary(exprjit.OpNe, aHi, bHi))
		lNe, ok2 := b.push(exprjit.Binary(exprjit.OpNe, aLo, bLo))
		if !ok1 || !ok2 {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpOr, hNe, lNe))
	case sqlast.OpLt, sqlast.OpLe, sqlast.OpGt, sqlast.OpGe:
		hiOp, loOp := exprjit.OpLt, exprjit.OpLt
		switch op {
		case sqlast.OpLe:
			hiOp, loOp = exprjit.OpLt, exprjit.OpLe
		case sqlast.OpGt:
			hiOp, loOp = exprjit.OpGt, exprjit.OpGt
		case sqlast.OpGe:
			hiOp, loOp = exprjit.OpGt, exprjit.OpGe
		}
		hStrict, ok1 := b.push(exprjit.Binary(hiOp, aHi, bHi))
		hEq, ok2 := b.push(exprjit.Binary(exprjit.OpEq, aHi, bHi))
		lCmp, ok3 := b.push(exprjit.Binary(loOp, aLo, bLo))
		if !ok1 || !ok2 || !ok3 {
			return -1, false
		}
		tie, ok4 := b.push(exprjit.Binary(exprjit.OpAnd, hEq, lCmp))
		if !ok4 {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpOr, hStrict, tie))
	default:
		return -1, false
	}
}

func (b *durableWhereBuilder) lowerUUIDCompare(ex *sqlast.Expr, phys int) (int32, bool) {
	aHi, aLo, ok := b.uuidColNodes(phys)
	if !ok {
		return -1, false
	}
	var bHi, bLo int32
	if ex.RightPath != nil {
		rPhys, rKind, rOK := b.typedColPhys(ex.RightPath)
		if !rOK || rKind != typedUUID {
			return -1, false
		}
		if bHi, bLo, ok = b.uuidColNodes(rPhys); !ok {
			return -1, false
		}
	} else if bHi, bLo, ok = b.bindUUIDOperand(&ex.Value); !ok {
		return -1, false
	}
	idx, ok := b.emitUUIDCmp(ex.Op, aHi, aLo, bHi, bLo)
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *durableWhereBuilder) lowerUUIDBetween(ex *sqlast.Expr, phys int) (int32, bool) {
	if len(ex.List) != 2 || ex.RightPath != nil {
		return -1, false
	}
	aHi, aLo, ok := b.uuidColNodes(phys)
	if !ok {
		return -1, false
	}
	loHi, loLo, ok1 := b.bindUUIDOperand(&ex.List[0])
	hiHi, hiLo, ok2 := b.bindUUIDOperand(&ex.List[1])
	if !ok1 || !ok2 {
		return -1, false
	}
	ge, ok1 := b.emitUUIDCmp(sqlast.OpGe, aHi, aLo, loHi, loLo)
	le, ok2 := b.emitUUIDCmp(sqlast.OpLe, aHi, aLo, hiHi, hiLo)
	if !ok1 || !ok2 {
		return -1, false
	}
	idx, ok := b.push(exprjit.Binary(exprjit.OpAnd, ge, le))
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *durableWhereBuilder) lowerUUIDIn(phys int, list []sqlast.Operand, negated bool) (int32, bool) {
	if len(list) > 8 {
		// Keep exact (hi, lo) comparisons only; never risk hash-collision false positives.
		return -1, false
	}
	type uPair struct{ hi, lo int64 }
	pairs := make([]uPair, 0, len(list))
	for i := range list {
		if list[i].Kind != sqlast.OperandString {
			return -1, false
		}
		hi, lo, ok := parseUUIDAnyBiased(list[i].Text)
		if !ok {
			return -1, false
		}
		p := uPair{hi, lo}
		if !slices.Contains(pairs, p) {
			pairs = append(pairs, p)
		}
	}
	aHi, aLo, ok := b.uuidColNodes(phys)
	if !ok {
		return -1, false
	}
	acc := int32(-1)
	for _, p := range pairs {
		pHi, ok1 := b.push(exprjit.ConstI64(p.hi))
		pLo, ok2 := b.push(exprjit.ConstI64(p.lo))
		if !ok1 || !ok2 {
			return -1, false
		}
		eq, okE := b.emitUUIDCmp(sqlast.OpEq, aHi, aLo, pHi, pLo)
		if !okE {
			return -1, false
		}
		if acc < 0 {
			acc = eq
		} else if acc, ok = b.push(exprjit.Binary(exprjit.OpOr, acc, eq)); !ok {
			return -1, false
		}
	}
	return b.negateIf(acc, acc >= 0, negated)
}

func (b *durableWhereBuilder) lowerUUIDIsNull(phys int, negated bool) (int32, bool) {
	sHi, ok := b.bindTypedCol(phys, dColUUIDHi)
	if !ok {
		return -1, false
	}
	colNode, ok := b.push(exprjit.ColRef(sHi))
	if !ok {
		return -1, false
	}
	op := exprjit.OpIsNull
	if negated {
		op = exprjit.OpIsNotNull
	}
	return b.push(exprjit.Unary(op, colNode))
}

func (b *durableWhereBuilder) lowerUUIDScalarVal(se *sqlast.ScalarExpr) (hi, lo int32, ok bool) {
	if se == nil {
		return -1, -1, false
	}
	switch {
	case se.Kind == sqlast.ScalarPath:
		phys, k, okP := b.typedColPhys(se.Path)
		if !okP || k != typedUUID {
			return -1, -1, false
		}
		return b.uuidColNodes(phys)
	case se.Kind == sqlast.ScalarLiteral:
		return b.bindUUIDOperand(&se.Value)
	case se.Kind == sqlast.ScalarCast && se.Left != nil && se.Left.Kind == sqlast.ScalarLiteral &&
		se.Left.Value.Kind == sqlast.OperandString && se.Left.Value.Type == sqlast.SQLTypeUUID:
		return b.bindUUIDOperand(&se.Left.Value)
	default:
		return -1, -1, false
	}
}

func (b *durableWhereBuilder) lowerTemporalOrUUIDScalarCompare(ex *sqlast.Expr) (int32, bool) {
	left := ex.ScalarLeft
	right := ex.ScalarRight
	if left == nil && ex.Path != nil {
		left = &sqlast.ScalarExpr{Kind: sqlast.ScalarPath, Path: ex.Path}
	}
	if right == nil && ex.RightPath != nil {
		right = &sqlast.ScalarExpr{Kind: sqlast.ScalarPath, Path: ex.RightPath}
	} else if right == nil {
		right = &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: ex.Value}
	}
	if left == nil || right == nil {
		return -1, false
	}
	if tKind := inferTemporalKindFromScalar(b, left); tKind != typedNone {
		op, okOp := exprCompareOp(ex.Op)
		if !okOp {
			return -1, false
		}
		lhs, ok1 := b.lowerTemporalScalar(left, tKind)
		rhs, ok2 := b.lowerTemporalScalar(right, tKind)
		if !ok1 || !ok2 {
			return -1, false
		}
		idx, ok := b.push(exprjit.Binary(op, lhs, rhs))
		return b.negateIf(idx, ok, ex.Negated)
	}
	if tKind := inferTemporalKindFromScalar(b, right); tKind != typedNone {
		op, okOp := exprCompareOp(ex.Op)
		if !okOp {
			return -1, false
		}
		lhs, ok1 := b.lowerTemporalScalar(left, tKind)
		rhs, ok2 := b.lowerTemporalScalar(right, tKind)
		if !ok1 || !ok2 {
			return -1, false
		}
		idx, ok := b.push(exprjit.Binary(op, lhs, rhs))
		return b.negateIf(idx, ok, ex.Negated)
	}
	if left.Kind == sqlast.ScalarPath {
		if _, k, ok := b.typedColPhys(left.Path); ok && k == typedUUID {
			aHi, aLo, ok1 := b.lowerUUIDScalarVal(left)
			bHi, bLo, ok2 := b.lowerUUIDScalarVal(right)
			if !ok1 || !ok2 {
				return -1, false
			}
			idx, okC := b.emitUUIDCmp(ex.Op, aHi, aLo, bHi, bLo)
			return b.negateIf(idx, okC, ex.Negated)
		}
	}
	if right.Kind == sqlast.ScalarPath {
		if _, k, ok := b.typedColPhys(right.Path); ok && k == typedUUID {
			aHi, aLo, ok1 := b.lowerUUIDScalarVal(left)
			bHi, bLo, ok2 := b.lowerUUIDScalarVal(right)
			if !ok1 || !ok2 {
				return -1, false
			}
			idx, okC := b.emitUUIDCmp(ex.Op, aHi, aLo, bHi, bLo)
			return b.negateIf(idx, okC, ex.Negated)
		}
	}
	return -1, false
}

func (b *durableWhereBuilder) bytesColPhys(path *sqlast.PathExpr) (int, bool) {
	name, ok := directColumn(path)
	if !ok {
		return -1, false
	}
	phys := b.cSchema.IndexOf(name)
	if phys < 0 || phys >= len(b.cSchema.Types) || b.cSchema.Types[phys] != columnbatch.TypeBytes {
		return -1, false
	}
	if !isPlainBytewiseTextKind(b.colTypedKind(phys)) {
		return -1, false
	}
	return phys, true
}

func (b *durableWhereBuilder) lowerInt64VsDecimalLit(lhs int32, op exprjit.Op, raw string, negated bool) (int32, bool) {
	v, isExactInt, ok := parseDecimalLitFloorCeil(raw)
	if !ok {
		return -1, false
	}
	if isExactInt {
		rhs, okR := b.push(exprjit.ConstI64(v))
		if !okR {
			return -1, false
		}
		idx, okE := b.push(exprjit.Binary(op, lhs, rhs))
		return b.negateIf(idx, okE, negated)
	}
	var target int64
	var iOp exprjit.Op
	switch op {
	case exprjit.OpLt, exprjit.OpLe:
		target, iOp = v, exprjit.OpLe
	case exprjit.OpGt, exprjit.OpGe:
		if v == math.MaxInt64 {
			return -1, false
		}
		target, iOp = v+1, exprjit.OpGe
	default:
		return -1, false
	}
	rhs, okR := b.push(exprjit.ConstI64(target))
	if !okR {
		return -1, false
	}
	idx, okE := b.push(exprjit.Binary(iOp, lhs, rhs))
	return b.negateIf(idx, okE, negated)
}

func parseDecimalLitFloorCeil(raw string) (floorVal int64, isExactInt bool, ok bool) {
	s := raw
	if len(s) == 0 {
		return 0, false, false
	}
	neg := false
	if s[0] == '-' {
		neg = true
		s = s[1:]
	} else if s[0] == '+' {
		s = s[1:]
	}
	if len(s) == 0 {
		return 0, false, false
	}
	dot := strings.IndexByte(s, '.')
	intPart := s
	fracPart := ""
	if dot >= 0 {
		intPart = s[:dot]
		fracPart = s[dot+1:]
	}
	if len(intPart) == 0 && len(fracPart) == 0 {
		return 0, false, false
	}
	for i := range len(intPart) {
		if intPart[i] < '0' || intPart[i] > '9' {
			return 0, false, false
		}
	}
	hasNonZeroFrac := false
	for i := range len(fracPart) {
		c := fracPart[i]
		if c < '0' || c > '9' {
			return 0, false, false
		}
		if c != '0' {
			hasNonZeroFrac = true
		}
	}
	var mag int64
	if len(intPart) > 0 {
		u, err := strconv.ParseUint(intPart, 10, 64)
		if err != nil {
			return 0, false, false
		}
		if neg {
			if hasNonZeroFrac {
				if u >= 1<<63 {
					return 0, false, false
				}
				return -int64(u) - 1, false, true
			}
			if u > 1<<63 {
				return 0, false, false
			}
			return -int64(u), true, true
		}
		if u > math.MaxInt64 {
			return 0, false, false
		}
		mag = int64(u)
	} else if neg && hasNonZeroFrac {
		return -1, false, true
	}
	if !hasNonZeroFrac {
		return mag, true, true
	}
	return mag, false, true
}

func (b *durableWhereBuilder) bindStrCol(phys int) (uint8, bool) {
	idx := slices.Index(b.strPhys, phys)
	if idx >= 0 {
		return uint8(idx), true
	}
	if len(b.strPhys) >= exprjit.MaxStrViewCols {
		return 0, false
	}
	idx = len(b.strPhys)
	b.strPhys = append(b.strPhys, phys)
	if !slices.Contains(b.scanCols, phys) {
		b.scanCols = append(b.scanCols, phys)
	}
	return uint8(idx), true
}

func (b *durableWhereBuilder) bindStrLit(lit []byte) (uint8, bool) {
	for _, tb := range b.strTgts {
		if tb.argIdx < 0 && bytes.Equal(tb.lit, lit) {
			return tb.slot, true
		}
	}
	if len(b.strTgts) >= exprjit.MaxStrViewCols {
		return 0, false
	}
	sl := uint8(len(b.strTgts))
	b.strTgts = append(b.strTgts, durableStrTargetBind{argIdx: -1, slot: sl, lit: append([]byte(nil), lit...)})
	return sl, true
}

func (b *durableWhereBuilder) bindStrParam(argIdx int, isLikeParam, insensitive, lowerOnly bool) (uint8, bool) {
	for _, tb := range b.strTgts {
		if tb.argIdx == argIdx && tb.isLikeParam == isLikeParam && tb.insensitive == insensitive && tb.lowerOnly == lowerOnly {
			return tb.slot, true
		}
	}
	if len(b.strTgts) >= exprjit.MaxStrViewCols {
		return 0, false
	}
	sl := uint8(len(b.strTgts))
	b.strTgts = append(b.strTgts, durableStrTargetBind{
		argIdx: argIdx, slot: sl,
		isLikeParam: isLikeParam, insensitive: insensitive, lowerOnly: lowerOnly,
	})
	return sl, true
}

func bytesAllASCII(b []byte) bool {
	for _, ch := range b {
		if ch >= 0x80 {
			return false
		}
	}
	return true
}

func hasASCIIUpper(b []byte) bool {
	for _, ch := range b {
		if ch >= 'A' && ch <= 'Z' {
			return true
		}
	}
	return false
}

func exprStrCompareOp(op sqlast.CmpOp) (exprjit.StrView16Op, bool) {
	switch op {
	case sqlast.OpEq:
		return exprjit.StrOpEq, true
	case sqlast.OpNe:
		return exprjit.StrOpNe, true
	case sqlast.OpLt:
		return exprjit.StrOpLt, true
	case sqlast.OpLe:
		return exprjit.StrOpLe, true
	case sqlast.OpGt:
		return exprjit.StrOpGt, true
	case sqlast.OpGe:
		return exprjit.StrOpGe, true
	default:
		return exprjit.StrOpNone, false
	}
}

func parsePurePrefixLikeBytes(pat []byte) (prefix []byte, isExact bool, ok bool) {
	needle, kind, ok := parseLikePatternBytes(pat)
	if !ok || kind == dStrContains {
		return nil, false, false
	}
	return needle, kind == dStrExact, true
}

func parseLikePatternBytes(pat []byte) (needle []byte, kind uint8, ok bool) {
	for _, ch := range pat {
		if ch == '\\' || ch == '_' {
			return nil, 0, false
		}
	}
	lead := 0
	for lead < len(pat) && pat[lead] == '%' {
		lead++
	}
	if lead == len(pat) {
		if lead == 0 {
			return pat, dStrExact, true
		}
		return nil, dStrPrefix, true
	}
	trail := len(pat)
	for trail > lead && pat[trail-1] == '%' {
		trail--
	}
	mid := pat[lead:trail]
	for _, ch := range mid {
		if ch == '%' {
			return nil, 0, false
		}
	}
	if lead == 0 && trail == len(pat) {
		return mid, dStrExact, true
	}
	if lead == 0 {
		return mid, dStrPrefix, true
	}
	if trail < len(pat) {
		return mid, dStrContains, true
	}
	return nil, 0, false
}

func strOpForLike(kind uint8, insensitive bool) exprjit.StrView16Op {
	switch kind {
	case dStrExact:
		if insensitive {
			return exprjit.StrOpIEq
		}
		return exprjit.StrOpEq
	case dStrPrefix:
		if insensitive {
			return exprjit.StrOpIPrefix
		}
		return exprjit.StrOpPrefix
	default:
		if insensitive {
			return exprjit.StrOpIContains
		}
		return exprjit.StrOpContains
	}
}

func (b *durableWhereBuilder) bindStrOperand(op *sqlast.Operand, isLike, insensitive, lowerOnly bool) (tgtSlot uint8, likeKind uint8, ok bool) {
	if op.Kind == sqlast.OperandString {
		needle := []byte(op.Text)
		likeKind = dStrExact
		if isLike {
			needle, likeKind, ok = parseLikePatternBytes(needle)
			if !ok {
				return 0, 0, false
			}
		}
		if insensitive && !bytesAllASCII(needle) {
			return 0, 0, false
		}
		if lowerOnly && hasASCIIUpper(needle) {
			return 0, 0, false
		}
		tgtSlot, ok = b.bindStrLit(needle)
		return tgtSlot, likeKind, ok
	}
	if op.Kind != sqlast.OperandParam {
		return 0, 0, false
	}
	argIdx, ok := resolveDirectParamIdx(b.s, op.Ordinal)
	if !ok {
		return 0, 0, false
	}
	tgtSlot, ok = b.bindStrParam(argIdx, isLike, insensitive, lowerOnly)
	return tgtSlot, dStrPrefix, ok
}

func (b *durableWhereBuilder) lowerStrEq(phys int, op *sqlast.Operand, insensitive, lowerOnly bool) (int32, bool) {
	colSlot, ok := b.bindStrCol(phys)
	if !ok {
		return -1, false
	}
	tgtSlot, _, ok := b.bindStrOperand(op, false, insensitive, lowerOnly)
	if !ok {
		return -1, false
	}
	if insensitive {
		b.strTgts[tgtSlot].ciColMask |= uint8(1) << colSlot
	}
	sop := exprjit.StrOpEq
	if insensitive {
		sop = exprjit.StrOpIEq
	}
	return b.push(exprjit.StrView16Cmp(colSlot, sop, int(tgtSlot)))
}

func (b *durableWhereBuilder) lowerStrCompare(ex *sqlast.Expr, phys int) (int32, bool) {
	if ex.RightPath != nil {
		return -1, false
	}
	sop, okOp := exprStrCompareOp(ex.Op)
	if !okOp {
		return -1, false
	}
	colSlot, ok := b.bindStrCol(phys)
	if !ok {
		return -1, false
	}
	tgtSlot, _, ok := b.bindStrOperand(&ex.Value, false, false, false)
	if !ok {
		return -1, false
	}
	idx, ok := b.push(exprjit.StrView16Cmp(colSlot, sop, int(tgtSlot)))
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *durableWhereBuilder) lowerStrIsNull(phys int, negated bool) (int32, bool) {
	colSlot, ok := b.bindStrCol(phys)
	if !ok {
		return -1, false
	}
	sop := exprjit.StrOpIsNull
	if negated {
		sop = exprjit.StrOpIsNotNull
	}
	return b.push(exprjit.StrView16Cmp(colSlot, sop, 0))
}

func scalarLowerBytesCol(se *sqlast.ScalarExpr) (*sqlast.PathExpr, bool) {
	if se == nil || se.Kind != sqlast.ScalarFunc || se.Value.Kind != sqlast.OperandString || se.Value.Text != "lower" {
		return nil, false
	}
	if len(se.Whens) != 1 || se.Whens[0].Result == nil || se.Whens[0].Result.Kind != sqlast.ScalarPath {
		return nil, false
	}
	return se.Whens[0].Result.Path, true
}

func (b *durableWhereBuilder) lowerStrLike(ex *sqlast.Expr) (int32, bool) {
	if ex.RightPath != nil || ex.ScalarRight != nil {
		return -1, false
	}
	if ex.ScalarLeft == nil {
		if phys, key, ok := b.jsonbExtractKey(ex.Path, false); ok {
			return b.lowerJSONBTextLike(ex, phys, key)
		}
	} else if phys, key, ok := b.matchJSONBTextExtractScalar(ex.ScalarLeft); ok {
		return b.lowerJSONBTextLike(ex, phys, key)
	}
	path := ex.Path
	insensitive := ex.Insensitive
	lowerOnly := false
	if path == nil && ex.ScalarLeft != nil {
		lp, okL := scalarLowerBytesCol(ex.ScalarLeft)
		if !okL {
			return -1, false
		}
		path = lp
		lowerOnly = !insensitive
		insensitive = true
	}
	phys, ok := b.bytesColPhys(path)
	if !ok {
		return -1, false
	}
	colSlot, ok := b.bindStrCol(phys)
	if !ok {
		return -1, false
	}
	tgtSlot, likeKind, ok := b.bindStrOperand(&ex.Value, true, insensitive, lowerOnly)
	if !ok {
		return -1, false
	}
	if insensitive {
		b.strTgts[tgtSlot].ciColMask |= uint8(1) << colSlot
	}
	sop := strOpForLike(likeKind, insensitive)
	idx, ok := b.push(exprjit.StrView16Cmp(colSlot, sop, int(tgtSlot)))
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *durableWhereBuilder) lowerLowerStrCompare(ex *sqlast.Expr) (int32, bool) {
	if ex.Op != sqlast.OpEq && ex.Op != sqlast.OpNe {
		return -1, false
	}
	lp, okL := scalarLowerBytesCol(ex.ScalarLeft)
	if !okL || ex.ScalarRight == nil || ex.ScalarRight.Kind != sqlast.ScalarLiteral {
		return -1, false
	}
	phys, ok := b.bytesColPhys(lp)
	if !ok {
		return -1, false
	}
	idx, ok := b.lowerStrEq(phys, &ex.ScalarRight.Value, true, true)
	return b.negateIf(idx, ok, (ex.Op == sqlast.OpNe) != ex.Negated)
}

func coerceDurableStringArg(raw any, dst []byte) ([]byte, bool) {
	switch x := raw.(type) {
	case string:
		return append(dst[:0], x...), true
	case []byte:
		if x != nil {
			return append(dst[:0], x...), true
		}
	case *string:
		if x != nil {
			return append(dst[:0], *x...), true
		}
	case *[]byte:
		if x != nil && *x != nil {
			return append(dst[:0], *x...), true
		}
	}
	return dst[:0], false
}

func bindDurableStrViews(
	cc *directColumnarCache,
	strCols []int,
	strTgts []durableStrTargetBind,
	args []any,
	in *exprjit.EvalInput,
	buf *[exprjit.MaxStrViewCols][]byte,
) bool {
	return bindDurableStrViewsWithJSONB(cc, strCols, strTgts, nil, args, in, buf)
}

func bindDurableStrViewsWithJSONB(
	cc *directColumnarCache,
	strCols []int,
	strTgts []durableStrTargetBind,
	bounds []durableBoundNode,
	args []any,
	in *exprjit.EvalInput,
	buf *[exprjit.MaxStrViewCols][]byte,
) bool {
	if len(strCols) == 0 {
		return true
	}
	var asciiFlags [exprjit.MaxStrViewCols]bool
	for i, pos := range strCols {
		col := cc.cols[pos]
		if views, arena, nulls, allASCII, isJSONB, okJ := bindJSONBStrViewCol(cc, pos, bounds, i); isJSONB {
			if !okJ {
				return false
			}
			in.StrViewCols[i] = views
			in.StrViewArenas[i] = arena
			in.StrViewNulls[i] = nulls
			asciiFlags[i] = allASCII
			continue
		}
		if !col.ensureStrViews(cc.rows) {
			return false
		}
		in.StrViewCols[i] = col.strViews[:cc.rows]
		in.StrViewArenas[i] = col.strArena.Bytes()
		if col.hasNulls {
			in.StrViewNulls[i] = col.nulls
		}
		asciiFlags[i] = col.allASCII
	}
	for _, tb := range strTgts {
		if tb.ciColMask != 0 {
			for c := range len(strCols) {
				if tb.ciColMask&(uint8(1)<<uint(c)) != 0 && !asciiFlags[c] {
					return false
				}
			}
		}
		if tb.argIdx < 0 {
			in.StrViewTargets[tb.slot] = tb.lit
			continue
		}
		if tb.argIdx >= len(args) {
			return false
		}
		val, ok := coerceDurableStringArg(args[tb.argIdx], buf[tb.slot])
		buf[tb.slot] = val
		if !ok {
			return false
		}
		if tb.isLikeParam {
			pfx, kind, okP := parseLikePatternBytes(val)
			if !okP || kind != dStrPrefix {
				return false
			}
			val = pfx
		}
		if tb.insensitive && !bytesAllASCII(val) {
			return false
		}
		if tb.lowerOnly && hasASCIIUpper(val) {
			return false
		}
		in.StrViewTargets[tb.slot] = val
	}
	return true
}

func (b *durableWhereBuilder) push(n exprjit.Node) (int32, bool) {
	if len(b.nodes) >= exprjit.MaxOps {
		return -1, false
	}
	b.nodes = append(b.nodes, n)
	return int32(len(b.nodes) - 1), true
}

func (b *durableWhereBuilder) pushBound(bn durableBoundNode) (int, bool) {
	if len(b.bounds) >= exprjit.MaxOps {
		return -1, false
	}
	b.bounds = append(b.bounds, bn)
	return len(b.bounds) - 1, true
}

func (b *durableWhereBuilder) recordFloatPhys(phys int) {
	b.usesFloat = true
	if !slices.Contains(b.floatPhys, phys) {
		b.floatPhys = append(b.floatPhys, phys)
	}
}

func (b *durableWhereBuilder) colNodeWithBound(path *sqlast.PathExpr) (int32, int, columnbatch.ColType, bool) {
	return b.colNodeWithBoundKind(path, false)
}

func (b *durableWhereBuilder) groupColNode(path *sqlast.PathExpr) (int32, int, columnbatch.ColType, bool) {
	return b.colNodeWithBoundKind(path, true)
}

func (b *durableWhereBuilder) colNodeWithBoundKind(path *sqlast.PathExpr, allowBytes bool) (int32, int, columnbatch.ColType, bool) {
	name, ok := directColumn(path)
	if !ok {
		return -1, -1, 0, false
	}
	phys := b.cSchema.IndexOf(name)
	if phys < 0 || phys >= len(b.cSchema.Types) {
		return -1, -1, 0, false
	}
	typ := b.cSchema.Types[phys]
	switch typ {
	case columnbatch.TypeInt64, columnbatch.TypeFloat64, columnbatch.TypeBool, columnbatch.TypeDecimal:
	case columnbatch.TypeBytes:
		if !allowBytes {
			return -1, -1, 0, false
		}
	default:
		return -1, -1, 0, false
	}
	if typ == columnbatch.TypeFloat64 {
		b.recordFloatPhys(phys)
	}
	idx, ok := b.bindTypedCol(phys, dColDefault)
	if !ok {
		return -1, -1, 0, false
	}
	node := exprjit.ColRef(idx)
	bk := dBoundColI64
	if typ == columnbatch.TypeFloat64 {
		node = exprjit.F64ColRef(idx)
		bk = dBoundColF64
	}
	ni, ok := b.push(node)
	if !ok {
		return -1, -1, 0, false
	}
	bi, ok := b.pushBound(durableBoundNode{kind: bk, colPos: phys})
	return ni, bi, typ, ok
}

func (b *durableWhereBuilder) colNodeWithPhys(path *sqlast.PathExpr) (int32, int, int, columnbatch.ColType, bool) {
	ni, bi, typ, ok := b.colNodeWithBoundKind(path, false)
	if !ok {
		return -1, -1, -1, 0, false
	}
	phys := b.bounds[bi].colPos
	return ni, bi, phys, typ, true
}

func (b *durableWhereBuilder) bindDecimalOperand(op *sqlast.Operand, colPhys int) (int32, bool) {
	if b.nParam >= exprjit.MaxParams {
		return -1, false
	}
	var db durableDecimalBind
	db.colPos = colPhys
	switch op.Kind {
	case sqlast.OperandNumber:
		db.argIdx = -1
		db.litText = op.Text
	case sqlast.OperandParam:
		argIdx, ok := resolveDirectParamIdx(b.s, op.Ordinal)
		if !ok {
			return -1, false
		}
		db.argIdx = argIdx
	default:
		return -1, false
	}
	sl := b.nParam
	b.nParam++
	db.slot = sl
	b.decs = append(b.decs, db)
	return b.push(exprjit.ParamI64(int(sl)))
}

func (b *durableWhereBuilder) lowerBoolCompare(ex *sqlast.Expr, lhs int32) (int32, bool) {
	if ex.Op != sqlast.OpEq && ex.Op != sqlast.OpNe {
		return -1, false
	}
	op, okOp := exprCompareOp(ex.Op)
	if !okOp {
		return -1, false
	}
	var rhs int32
	if ex.RightPath != nil {
		var rTyp columnbatch.ColType
		var ok bool
		if rhs, rTyp, ok = b.colNode(ex.RightPath); !ok || rTyp != columnbatch.TypeBool {
			return -1, false
		}
	} else if ex.Value.Kind == sqlast.OperandBool {
		var v int64
		if ex.Value.Bool {
			v = 1
		}
		var ok bool
		if rhs, ok = b.push(exprjit.ConstI64(v)); !ok {
			return -1, false
		}
	} else {
		return -1, false
	}
	idx, ok := b.push(exprjit.Binary(op, lhs, rhs))
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *durableWhereBuilder) colNode(path *sqlast.PathExpr) (int32, columnbatch.ColType, bool) {
	ni, _, typ, ok := b.colNodeWithBound(path)
	return ni, typ, ok
}

func (b *durableWhereBuilder) bindParam(argIdx int, isFloat bool) (uint8, bool) {
	for _, pb := range b.params {
		if pb.argIdx == argIdx {
			if pb.isFloat != isFloat {
				return 0, false
			}
			return pb.slot, true
		}
	}
	if b.nParam >= exprjit.MaxParams {
		return 0, false
	}
	sl := b.nParam
	b.nParam++
	b.params = append(b.params, durableParamBind{argIdx: argIdx, slot: sl, isFloat: isFloat})
	return sl, true
}

func (b *durableWhereBuilder) operandNode(op *sqlast.Operand, isFloat bool) (int32, bool) {
	ev, ok := b.operandVal(op, isFloat)
	return ev.node, ok
}

func (b *durableWhereBuilder) operandVal(op *sqlast.Operand, isFloat bool) (durableExprVal, bool) {
	if op.Kind == sqlast.OperandNumber {
		if isFloat {
			f, err := strconv.ParseFloat(op.Text, 64)
			if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
				return durableExprVal{}, false
			}
			ni, ok := b.push(exprjit.F64Const(f))
			if !ok {
				return durableExprVal{}, false
			}
			bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstF64, constF: f})
			return durableExprVal{node: ni, bound: bi, isFloat: true, isConst: true, constF: f}, ok
		}
		v, err := strconv.ParseInt(op.Text, 10, 64)
		if err != nil {
			return durableExprVal{}, false
		}
		ni, ok := b.push(exprjit.ConstI64(v))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstI64, constI: v})
		return durableExprVal{node: ni, bound: bi, isConst: true, constI: v}, ok
	}
	if op.Kind != sqlast.OperandParam {
		return durableExprVal{}, false
	}
	argIdx, ok := resolveDirectParamIdx(b.s, op.Ordinal)
	if !ok {
		return durableExprVal{}, false
	}
	sl, ok := b.bindParam(argIdx, isFloat)
	if !ok {
		return durableExprVal{}, false
	}
	if isFloat {
		ni, ok := b.push(exprjit.ParamF64(int(sl)))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundParamF64, pSlot: sl})
		return durableExprVal{node: ni, bound: bi, isFloat: true}, ok
	}
	ni, ok := b.push(exprjit.ParamI64(int(sl)))
	if !ok {
		return durableExprVal{}, false
	}
	bi, ok := b.pushBound(durableBoundNode{kind: dBoundParamI64, pSlot: sl})
	return durableExprVal{node: ni, bound: bi}, ok
}

func (b *durableWhereBuilder) promoteToFloat(ev durableExprVal) (durableExprVal, bool) {
	if ev.isFloat {
		return ev, true
	}
	if ev.isConst {
		if absU64(ev.constI) > 1<<53 {
			return durableExprVal{}, false
		}
		f := float64(ev.constI)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return durableExprVal{}, false
		}
		ni, ok := b.push(exprjit.F64Const(f))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstF64, constF: f})
		return durableExprVal{node: ni, bound: bi, isFloat: true, isConst: true, constF: f}, ok
	}
	b.maxI64Prec = true
	ni, ok := b.push(exprjit.Unary(exprjit.OpI64ToF64, ev.node))
	if !ok {
		return durableExprVal{}, false
	}
	bi, ok := b.pushBound(durableBoundNode{kind: dBoundI64ToF64, a: ev.bound})
	return durableExprVal{node: ni, bound: bi, isFloat: true}, ok
}

func (b *durableWhereBuilder) nullVal(isFloat bool) (durableExprVal, bool) {
	if !b.hasNullI64 {
		c0, ok := b.push(exprjit.ConstI64(0))
		if !ok {
			return durableExprVal{}, false
		}
		ni, ok := b.push(exprjit.Binary(exprjit.OpNullIf, c0, c0))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundNullI64})
		if !ok {
			return durableExprVal{}, false
		}
		b.hasNullSynth = true
		b.hasNullI64 = true
		b.nullI64Val = durableExprVal{node: ni, bound: bi}
	}
	if !isFloat {
		return b.nullI64Val, true
	}
	if !b.hasNullF64 {
		ni, ok := b.push(exprjit.Unary(exprjit.OpI64ToF64, b.nullI64Val.node))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundNullF64})
		if !ok {
			return durableExprVal{}, false
		}
		b.hasNullF64 = true
		b.nullF64Val = durableExprVal{node: ni, bound: bi, isFloat: true}
	}
	return b.nullF64Val, true
}

func (b *durableWhereBuilder) lowerCaseMatchCond(selExpr *sqlast.ScalarExpr, selVal durableExprVal, selStrPhys int, hasSelVal bool, match *sqlast.ScalarExpr) (int32, bool) {
	if match == nil {
		return -1, false
	}
	if selStrPhys >= 0 {
		if match.Kind == sqlast.ScalarNull {
			return b.push(exprjit.ConstI64(0))
		}
		if match.Kind != sqlast.ScalarLiteral || match.Value.Kind != sqlast.OperandString && match.Value.Kind != sqlast.OperandParam {
			return -1, false
		}
		return b.lowerStrEq(selStrPhys, &match.Value, false, false)
	}
	if !hasSelVal {
		return -1, false
	}
	mv, ok := b.lowerScalar(match, selVal.isFloat)
	if !ok {
		return -1, false
	}
	lhs := selVal
	if lhs.isFloat || mv.isFloat {
		if !lhs.isFloat && !lhs.isConst {
			b.maxI64Prec = true
		}
		if !mv.isFloat && !mv.isConst {
			b.maxI64Prec = true
		}
		if lhs, ok = b.promoteToFloat(lhs); !ok {
			return -1, false
		}
		if mv, ok = b.promoteToFloat(mv); !ok {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpF64Eq, lhs.node, mv.node))
	}
	_ = selExpr
	return b.push(exprjit.Binary(exprjit.OpEq, lhs.node, mv.node))
}

func (b *durableWhereBuilder) lowerScalarCase(se *sqlast.ScalarExpr, hintFloat bool) (durableExprVal, bool) {
	if len(se.Whens) == 0 {
		return durableExprVal{}, false
	}
	wantFloat := hintFloat || scalarIsFloatHint(se.Else, b.cSchema)
	for i := range se.Whens {
		if scalarIsFloatHint(se.Whens[i].Result, b.cSchema) {
			wantFloat = true
			break
		}
	}
	var selVal durableExprVal
	selStrPhys := -1
	hasSelVal := false
	if se.Left != nil {
		if se.Left.Kind == sqlast.ScalarPath {
			if _, _, isTyped := b.typedColPhys(se.Left.Path); !isTyped {
				if phys, isBytes := b.bytesColPhys(se.Left.Path); isBytes {
					selStrPhys = phys
				}
			}
		}
		if selStrPhys < 0 {
			selHint := scalarIsFloatHint(se.Left, b.cSchema)
			for i := range se.Whens {
				if scalarIsFloatHint(se.Whens[i].Match, b.cSchema) {
					selHint = true
					break
				}
			}
			var ok bool
			if selVal, ok = b.lowerScalar(se.Left, selHint); !ok {
				return durableExprVal{}, false
			}
			hasSelVal = true
		}
	}
	var acc durableExprVal
	var ok bool
	if se.Else != nil {
		acc, ok = b.lowerScalar(se.Else, wantFloat)
	} else {
		acc, ok = b.nullVal(wantFloat)
	}
	if !ok {
		return durableExprVal{}, false
	}
	b.hasArith = true
	for i := len(se.Whens) - 1; i >= 0; i-- {
		arm := &se.Whens[i]
		var cond int32
		if se.Left == nil {
			cond, ok = b.lowerWithJSONB(arm.Predicate)
		} else {
			cond, ok = b.lowerCaseMatchCond(se.Left, selVal, selStrPhys, hasSelVal, arm.Match)
		}
		if !ok {
			return durableExprVal{}, false
		}
		res, okR := b.lowerScalar(arm.Result, wantFloat || acc.isFloat)
		if !okR {
			return durableExprVal{}, false
		}
		isF := res.isFloat || acc.isFloat
		if isF {
			if res, ok = b.promoteToFloat(res); !ok {
				return durableExprVal{}, false
			}
			if acc, ok = b.promoteToFloat(acc); !ok {
				return durableExprVal{}, false
			}
		}
		op, bk := exprjit.OpSelect, dBoundSelectI64
		if isF {
			op, bk = exprjit.OpF64Select, dBoundSelectF64
		}
		ni, okN := b.push(exprjit.Ternary(op, cond, res.node, acc.node))
		if !okN {
			return durableExprVal{}, false
		}
		bi, okB := b.pushBound(durableBoundNode{kind: bk, a: res.bound, b: acc.bound})
		if !okB {
			return durableExprVal{}, false
		}
		acc = durableExprVal{node: ni, bound: bi, isFloat: isF}
	}
	return acc, true
}

func (b *durableWhereBuilder) lowerScalarConditional(se *sqlast.ScalarExpr, hintFloat bool) (durableExprVal, bool) {
	wantFloat := hintFloat || scalarIsFloatHint(se.Left, b.cSchema) || scalarIsFloatHint(se.Right, b.cSchema)
	lhs, ok1 := b.lowerScalar(se.Left, wantFloat)
	rhs, ok2 := b.lowerScalar(se.Right, wantFloat)
	if !ok1 || !ok2 {
		return durableExprVal{}, false
	}
	b.hasArith = true
	if se.Op == sqlast.ScalarNullIf {
		if lhs.isFloat || rhs.isFloat {
			return durableExprVal{}, false
		}
		b.hasNullSynth = true
		ni, ok := b.push(exprjit.Binary(exprjit.OpNullIf, lhs.node, rhs.node))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundNullIfI64, a: lhs.bound})
		return durableExprVal{node: ni, bound: bi}, ok
	}
	isF := lhs.isFloat || rhs.isFloat
	if isF {
		var ok bool
		if lhs, ok = b.promoteToFloat(lhs); !ok {
			return durableExprVal{}, false
		}
		if rhs, ok = b.promoteToFloat(rhs); !ok {
			return durableExprVal{}, false
		}
	}
	if se.Op == sqlast.ScalarCoalesce {
		op, bk := exprjit.OpCoalesce, dBoundCoalesceI64
		if isF {
			op, bk = exprjit.OpF64Coalesce, dBoundCoalesceF64
		}
		ni, ok := b.push(exprjit.Binary(op, lhs.node, rhs.node))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: bk, a: lhs.bound, b: rhs.bound})
		return durableExprVal{node: ni, bound: bi, isFloat: isF}, ok
	}
	// PostgreSQL LEAST/GREATEST ignore NULLs unless all inputs are NULL.
	// Combine NullStrict Min2/Max2 with Coalesce(a, b) for exact parity.
	mmOp, cOp, bk := exprjit.OpMin2, exprjit.OpCoalesce, dBoundMinMaxI64
	if se.Op == sqlast.ScalarGreatest {
		mmOp = exprjit.OpMax2
	}
	if isF {
		mmOp, cOp, bk = exprjit.OpF64Min2, exprjit.OpF64Coalesce, dBoundMinMaxF64
		if se.Op == sqlast.ScalarGreatest {
			mmOp = exprjit.OpF64Max2
		}
	}
	mm, ok := b.push(exprjit.Binary(mmOp, lhs.node, rhs.node))
	if !ok {
		return durableExprVal{}, false
	}
	fb, ok := b.push(exprjit.Binary(cOp, lhs.node, rhs.node))
	if !ok {
		return durableExprVal{}, false
	}
	ni, ok := b.push(exprjit.Binary(cOp, mm, fb))
	if !ok {
		return durableExprVal{}, false
	}
	bi, ok := b.pushBound(durableBoundNode{kind: bk, a: lhs.bound, b: rhs.bound})
	return durableExprVal{node: ni, bound: bi, isFloat: isF}, ok
}

func (b *durableWhereBuilder) lowerDistinctPredicate(se *sqlast.ScalarExpr, negated bool) (int32, bool) {
	wantFloat := scalarIsFloatHint(se.Left, b.cSchema) || scalarIsFloatHint(se.Right, b.cSchema)
	lhs, ok1 := b.lowerScalar(se.Left, wantFloat)
	rhs, ok2 := b.lowerScalar(se.Right, wantFloat)
	if !ok1 || !ok2 {
		return -1, false
	}
	invert := (se.Op == sqlast.ScalarNotDistinct) != negated
	if !lhs.isFloat && !rhs.isFloat {
		idx, ok := b.push(exprjit.Binary(exprjit.OpIsDistinctFrom, lhs.node, rhs.node))
		return b.negateIf(idx, ok, invert)
	}
	var ok bool
	if !lhs.isFloat && !lhs.isConst {
		b.maxI64Prec = true
	}
	if !rhs.isFloat && !rhs.isConst {
		b.maxI64Prec = true
	}
	if lhs, ok = b.promoteToFloat(lhs); !ok {
		return -1, false
	}
	if rhs, ok = b.promoteToFloat(rhs); !ok {
		return -1, false
	}
	aN, ok := b.push(exprjit.Unary(exprjit.OpF64IsNull, lhs.node))
	if !ok {
		return -1, false
	}
	bN, ok := b.push(exprjit.Unary(exprjit.OpF64IsNull, rhs.node))
	if !ok {
		return -1, false
	}
	anyN, ok := b.push(exprjit.Binary(exprjit.OpOr, aN, bN))
	if !ok {
		return -1, false
	}
	bothN, ok := b.push(exprjit.Binary(exprjit.OpAnd, aN, bN))
	if !ok {
		return -1, false
	}
	notBothN, ok := b.push(exprjit.Unary(exprjit.OpNot, bothN))
	if !ok {
		return -1, false
	}
	oneN, ok := b.push(exprjit.Binary(exprjit.OpAnd, anyN, notBothN))
	if !ok {
		return -1, false
	}
	notAnyN, ok := b.push(exprjit.Unary(exprjit.OpNot, anyN))
	if !ok {
		return -1, false
	}
	ne, ok := b.push(exprjit.Binary(exprjit.OpF64Ne, lhs.node, rhs.node))
	if !ok {
		return -1, false
	}
	neitherNe, ok := b.push(exprjit.Binary(exprjit.OpAnd, notAnyN, ne))
	if !ok {
		return -1, false
	}
	idx, ok := b.push(exprjit.Binary(exprjit.OpOr, oneN, neitherNe))
	return b.negateIf(idx, ok, invert)
}

func (b *durableWhereBuilder) lowerScalarTruth(ex *sqlast.Expr) (int32, bool) {
	se := ex.ScalarLeft
	if se == nil {
		return -1, false
	}
	if se.Kind == sqlast.ScalarBinary && (se.Op == sqlast.ScalarDistinct || se.Op == sqlast.ScalarNotDistinct) {
		return b.lowerDistinctPredicate(se, ex.Negated)
	}
	if se.Kind == sqlast.ScalarPath {
		node, typ, ok := b.colNode(se.Path)
		if ok && typ == columnbatch.TypeBool {
			return b.negateIf(node, true, ex.Negated)
		}
	}
	return -1, false
}

func (b *durableWhereBuilder) lowerScalarIsNull(ex *sqlast.Expr) (int32, bool) {
	if idx, ok := b.lowerJSONBScalarIsNull(ex); ok {
		return idx, true
	}
	if tKind := inferTemporalKindFromScalar(b, ex.ScalarLeft); tKind != typedNone {
		lhs, ok := b.lowerTemporalScalar(ex.ScalarLeft, tKind)
		if !ok {
			return -1, false
		}
		op := exprjit.OpIsNull
		if ex.Negated {
			op = exprjit.OpIsNotNull
		}
		return b.push(exprjit.Unary(op, lhs))
	}
	ev, ok := b.lowerScalar(ex.ScalarLeft, false)
	if !ok {
		return -1, false
	}
	op := exprjit.OpIsNull
	if ex.Negated {
		op = exprjit.OpIsNotNull
	}
	if ev.isFloat {
		op = exprjit.OpF64IsNull
		if ex.Negated {
			op = exprjit.OpF64IsNotNull
		}
	}
	return b.push(exprjit.Unary(op, ev.node))
}

func fillHashProbeTable(keysDst *[]int64, occDst *[]uint64, vals []int64) {
	capN := 16
	for capN < len(vals)*2 {
		capN <<= 1
	}
	if cap(*keysDst) < capN {
		*keysDst = make([]int64, capN)
	}
	keys := (*keysDst)[:capN]
	clear(keys)
	occWords := columnbatch.NullWords(capN)
	if cap(*occDst) < occWords {
		*occDst = make([]uint64, occWords)
	}
	occ := (*occDst)[:occWords]
	clear(occ)
	mask := uint64(capN - 1)
	for _, k := range vals {
		slot := exprjit.HashMix64(uint64(k)) & mask
		for {
			w, bit := slot>>6, uint64(1)<<(slot&63)
			if occ[w]&bit == 0 {
				occ[w] |= bit
				keys[slot] = k
				break
			}
			if keys[slot] == k {
				break
			}
			slot = (slot + 1) & mask
		}
	}
}

func (b *durableWhereBuilder) lowerIntIn(lhs int32, list []sqlast.Operand, negated bool) (int32, bool) {
	vals := make([]int64, 0, len(list))
	for i := range list {
		if list[i].Kind != sqlast.OperandNumber {
			return -1, false
		}
		v, err := strconv.ParseInt(list[i].Text, 10, 64)
		if err != nil {
			return -1, false
		}
		vals = append(vals, v)
	}
	return b.lowerInt64ValsIn(lhs, vals, negated)
}

func (b *durableWhereBuilder) lowerInt64ValsIn(lhs int32, vals []int64, negated bool) (int32, bool) {
	if len(vals) == 0 {
		return -1, false
	}
	minV, maxV := vals[0], vals[0]
	for _, v := range vals[1:] {
		if v < minV {
			minV = v
		} else if v > maxV {
			maxV = v
		}
	}
	if uint64(maxV)-uint64(minV) < 64 {
		var mask uint64
		for _, v := range vals {
			mask |= uint64(1) << (uint64(v) - uint64(minV))
		}
		idx, ok := b.push(exprjit.InBitset64(lhs, minV, mask))
		return b.negateIf(idx, ok, negated)
	}
	if !b.allowInSets || len(b.probeSets) >= exprjit.MaxProbeTables {
		return -1, false
	}
	var keys []int64
	var occ []uint64
	fillHashProbeTable(&keys, &occ, vals)
	slot := uint8(len(b.probeSets))
	b.probeSets = append(b.probeSets, durableProbeSet{
		slot:   slot,
		argIdx: -1,
		colPos: -1,
		keys:   keys,
		occ:    occ,
	})
	idx, ok := b.push(exprjit.Node{Op: exprjit.OpHashProbeSlotExists, A: lhs, B: -1, C: -1, Imm: int64(slot)})
	return b.negateIf(idx, ok, negated)
}

func (b *durableWhereBuilder) lowerDecIn(lhs int32, colPhys int, list []sqlast.Operand, negated bool) (int32, bool) {
	if !b.allowInSets || len(b.probeSets) >= exprjit.MaxProbeTables {
		return -1, false
	}
	texts := make([]string, len(list))
	for i := range list {
		if list[i].Kind != sqlast.OperandNumber {
			return -1, false
		}
		texts[i] = list[i].Text
	}
	slot := uint8(len(b.probeSets))
	b.probeSets = append(b.probeSets, durableProbeSet{
		slot:      slot,
		argIdx:    -1,
		colPos:    colPhys,
		isDecimal: true,
		decTexts:  texts,
	})
	idx, ok := b.push(exprjit.Node{Op: exprjit.OpHashProbeSlotExists, A: lhs, B: -1, C: -1, Imm: int64(slot)})
	return b.negateIf(idx, ok, negated)
}

func (b *durableWhereBuilder) lowerStrIn(path *sqlast.PathExpr, phys int, list []sqlast.Operand, negated bool) (int32, bool) {
	for i := range list {
		if list[i].Kind != sqlast.OperandString {
			return -1, false
		}
	}
	if len(list) <= exprjit.MaxStrViewCols && len(b.strTgts)+len(list) <= exprjit.MaxStrViewCols {
		colSlot, ok := b.bindStrCol(phys)
		if !ok {
			return -1, false
		}
		acc := int32(-1)
		for i := range list {
			tgtSlot, okT := b.bindStrLit([]byte(list[i].Text))
			if !okT {
				return -1, false
			}
			cmp, okC := b.push(exprjit.StrView16Cmp(colSlot, exprjit.StrOpEq, int(tgtSlot)))
			if !okC {
				return -1, false
			}
			if acc < 0 {
				acc = cmp
			} else if acc, ok = b.push(exprjit.Binary(exprjit.OpOr, acc, cmp)); !ok {
				return -1, false
			}
		}
		return b.negateIf(acc, true, negated)
	}
	if !b.allowInSets {
		return -1, false
	}
	if b.ext == nil {
		if len(b.bitsets)+b.topBitsetSlotsUsed() >= exprjit.MaxBitsets {
			return -1, false
		}
		lhs, _, typ, ok := b.groupColNode(path)
		if !ok || typ != columnbatch.TypeBytes {
			return -1, false
		}
		litSet := make(map[string]struct{}, len(list))
		for i := range list {
			litSet[list[i].Text] = struct{}{}
		}
		slot := uint8(len(b.bitsets))
		b.bitsets = append(b.bitsets, durableBitsetBind{
			slot:   slot,
			colPos: phys,
			litSet: litSet,
		})
		idx, ok := b.push(exprjit.BitsetSlot(slot, lhs))
		return b.negateIf(idx, ok, negated)
	}
	if len(b.ext.strProbes) >= exprjit.MaxStrProbeTables {
		return -1, false
	}
	colSlot, ok := b.bindStrCol(phys)
	if !ok {
		return -1, false
	}
	lits := make([][]byte, len(list))
	for i := range list {
		lits[i] = []byte(list[i].Text)
	}
	slot := uint8(len(b.ext.strProbes))
	b.ext.strProbes = append(b.ext.strProbes, durableStrProbeSet{
		slot:   slot,
		argIdx: -1,
		tbl:    exprjit.BuildStrProbeTable(lits),
	})
	b.ext.usesStrView = true
	idx, ok := b.push(exprjit.StrViewHashProbe(colSlot, int(slot)))
	return b.negateIf(idx, ok, negated)
}

func (b *durableWhereBuilder) lowerIn(ex *sqlast.Expr) (int32, bool) {
	if ex.Subquery != nil || ex.RightPath != nil || len(ex.List) == 0 {
		return -1, false
	}
	for i := range ex.List {
		if ex.List[i].Kind == sqlast.OperandNull {
			return -1, false
		}
	}
	if ex.ScalarLeft != nil {
		if tKind := inferTemporalKindFromScalar(b, ex.ScalarLeft); tKind != typedNone {
			vals := make([]int64, 0, len(ex.List))
			for i := range ex.List {
				if ex.List[i].Kind != sqlast.OperandString {
					return -1, false
				}
				v, ok := parseTemporalValue(tKind, ex.List[i].Text)
				if !ok {
					return -1, false
				}
				vals = append(vals, v)
			}
			lhs, ok := b.lowerTemporalScalar(ex.ScalarLeft, tKind)
			if !ok {
				return -1, false
			}
			return b.lowerInt64ValsIn(lhs, vals, ex.Negated)
		}
		return -1, false
	}
	if phys, k, isTyped := b.typedColPhys(ex.Path); isTyped {
		if isTemporalTypedKind(k) {
			return b.lowerTemporalIn(phys, k, ex.List, ex.Negated)
		}
		if k == typedUUID {
			return b.lowerUUIDIn(phys, ex.List, ex.Negated)
		}
	}
	if phys, key, isJSONB := b.jsonbExtractKey(ex.Path, false); isJSONB {
		return b.lowerJSONBTextIn(phys, key, ex.List, ex.Negated)
	}
	if phys, isBytes := b.bytesColPhys(ex.Path); isBytes {
		return b.lowerStrIn(ex.Path, phys, ex.List, ex.Negated)
	}
	lhs, _, colPhys, typ, ok := b.colNodeWithPhys(ex.Path)
	if !ok {
		return -1, false
	}
	switch typ {
	case columnbatch.TypeInt64:
		return b.lowerIntIn(lhs, ex.List, ex.Negated)
	case columnbatch.TypeDecimal:
		return b.lowerDecIn(lhs, colPhys, ex.List, ex.Negated)
	default:
		return -1, false
	}
}

func (b *durableWhereBuilder) lowerArrayQuantParam(ex *sqlast.Expr) (int32, bool) {
	if phys, k, isTyped := b.typedColPhys(ex.Path); isTyped && isTemporalTypedKind(k) {
		return b.lowerTemporalArrayQuantParam(ex, phys, k)
	}
	if !b.allowInSets {
		return -1, false
	}
	if ex.ScalarLeft != nil || ex.Path == nil || ex.ScalarRight == nil ||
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
	if phys, isBytes := b.bytesColPhys(ex.Path); isBytes {
		if b.ext == nil || len(b.ext.strProbes) >= exprjit.MaxStrProbeTables {
			return -1, false
		}
		colSlot, okC := b.bindStrCol(phys)
		if !okC {
			return -1, false
		}
		slot := uint8(len(b.ext.strProbes))
		b.ext.strProbes = append(b.ext.strProbes, durableStrProbeSet{
			slot:   slot,
			argIdx: argIdx,
		})
		b.ext.usesStrView = true
		idx, okN := b.push(exprjit.StrViewHashProbe(colSlot, int(slot)))
		return b.negateIf(idx, okN, negated)
	}
	if len(b.probeSets) >= exprjit.MaxProbeTables {
		return -1, false
	}
	lhs, typ, ok := b.colNode(ex.Path)
	if !ok || typ != columnbatch.TypeInt64 {
		return -1, false
	}
	slot := uint8(len(b.probeSets))
	b.probeSets = append(b.probeSets, durableProbeSet{
		slot:   slot,
		argIdx: argIdx,
		colPos: -1,
	})
	idx, ok := b.push(exprjit.Node{Op: exprjit.OpHashProbeSlotExists, A: lhs, B: -1, C: -1, Imm: int64(slot)})
	return b.negateIf(idx, ok, negated)
}

func parseIntArrayString(s string, dst *[]int64) bool {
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
		tok := body[:comma]
		for len(tok) > 0 && (tok[len(tok)-1] == ' ' || tok[len(tok)-1] == '\t') {
			tok = tok[:len(tok)-1]
		}
		v, err := strconv.ParseInt(tok, 10, 64)
		if err != nil {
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

func coerceDurableIntSliceArg(raw any, dst *[]int64) bool {
	switch xs := raw.(type) {
	case string:
		return parseIntArrayString(xs, dst)
	case []int64:
		if len(xs) == 0 {
			return false
		}
		if cap(*dst) < len(xs) {
			*dst = make([]int64, len(xs))
		}
		*dst = (*dst)[:len(xs)]
		copy(*dst, xs)
		return true
	case []int:
		if len(xs) == 0 {
			return false
		}
		if cap(*dst) < len(xs) {
			*dst = make([]int64, len(xs))
		}
		out := (*dst)[:len(xs)]
		for i, v := range xs {
			out[i] = int64(v)
		}
		*dst = out
		return true
	case []int32:
		if len(xs) == 0 {
			return false
		}
		if cap(*dst) < len(xs) {
			*dst = make([]int64, len(xs))
		}
		out := (*dst)[:len(xs)]
		for i, v := range xs {
			out[i] = int64(v)
		}
		*dst = out
		return true
	default:
		return false
	}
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

func bindDurableInSets(probeSets []durableProbeSet, bitsets []durableBitsetBind, cc *directColumnarCache, args []any, in *exprjit.EvalInput) bool {
	for i := range probeSets {
		ps := &probeSets[i]
		if ps.argIdx >= 0 {
			var okArg bool
			if ps.isTemporal {
				okArg = ps.argIdx < len(args) && coerceDurableTemporalSliceArg(args[ps.argIdx], ps.tempKind, &ps.tmpKeys)
			} else {
				okArg = ps.argIdx < len(args) && coerceDurableIntSliceArg(args[ps.argIdx], &ps.tmpKeys)
			}
			if !okArg {
				return false
			}
			fillHashProbeTable(&ps.keys, &ps.occ, ps.tmpKeys)
		} else if ps.isDecimal {
			scale := int(cc.cols[ps.colPos].scale)
			if !ps.decBuilt || ps.scaleCached != scale {
				if cap(ps.tmpKeys) < len(ps.decTexts) {
					ps.tmpKeys = make([]int64, len(ps.decTexts))
				}
				tmp := ps.tmpKeys[:len(ps.decTexts)]
				for j, txt := range ps.decTexts {
					v, ok := scaleDecimalLiteralToInt64Exact(txt, scale)
					if !ok {
						return false
					}
					tmp[j] = v
				}
				ps.tmpKeys = tmp
				fillHashProbeTable(&ps.keys, &ps.occ, tmp)
				ps.decBuilt = true
				ps.scaleCached = scale
			}
		}
		in.ProbeSlotKeys[ps.slot] = ps.keys
		in.ProbeSlotOccupied[ps.slot] = ps.occ
	}
	for i := range bitsets {
		bs := &bitsets[i]
		col := cc.cols[bs.colPos]
		_, dictViews, ok := col.ensureGroupDict(cc.rows)
		if !ok {
			return false
		}
		if !bs.built || bs.gen != cc.gen {
			words := max(1, columnbatch.NullWords(len(dictViews)))
			if cap(bs.bits) < words {
				bs.bits = make([]uint64, words)
			}
			bs.bits = bs.bits[:words]
			clear(bs.bits)
			viewArena := col.strArena.Bytes()
			var buf [exprjit.StringView16MaxInline]byte
			for code, sv := range dictViews {
				raw := strView16Bytes(sv, viewArena, &buf)
				if _, hit := bs.litSet[string(raw)]; hit {
					bs.bits[code>>6] |= uint64(1) << uint(code&63)
				}
			}
			bs.built = true
			bs.gen = cc.gen
			bs.numDict = len(dictViews)
		}
		in.Bitsets[bs.slot] = bs.bits
		in.BitsetSlotsBits[bs.slot] = uint64(bs.numDict)
	}
	return true
}

func remapProbeSets(ps []durableProbeSet, scanCols []int) []durableProbeSet {
	for i := range ps {
		if ps[i].isDecimal {
			ps[i].colPos = slices.Index(scanCols, ps[i].colPos)
		}
	}
	return ps
}

func remapBitsets(bs []durableBitsetBind, scanCols []int) []durableBitsetBind {
	for i := range bs {
		bs[i].colPos = slices.Index(scanCols, bs[i].colPos)
	}
	return bs
}

func (b *durableWhereBuilder) lowerScalar(se *sqlast.ScalarExpr, hintFloat bool) (durableExprVal, bool) {
	if se == nil || se.TypedConstant {
		return durableExprVal{}, false
	}
	switch se.Kind {
	case sqlast.ScalarNull:
		return b.nullVal(hintFloat)
	case sqlast.ScalarPath:
		ni, bi, typ, ok := b.colNodeWithBound(se.Path)
		if !ok || (typ != columnbatch.TypeInt64 && typ != columnbatch.TypeFloat64) {
			return durableExprVal{}, false
		}
		return durableExprVal{node: ni, bound: bi, isFloat: typ == columnbatch.TypeFloat64}, true
	case sqlast.ScalarLiteral:
		isF := hintFloat
		if se.Value.Kind == sqlast.OperandNumber && !isF {
			if _, err := strconv.ParseInt(se.Value.Text, 10, 64); err != nil {
				isF = true
			}
		}
		if se.Value.Kind == sqlast.OperandParam && hintFloat {
			isF = true
		}
		return b.operandVal(&se.Value, isF)
	case sqlast.ScalarUnary:
		if se.Op == sqlast.ScalarBitNot {
			if scalarIsFloatHint(se.Left, b.cSchema) {
				return durableExprVal{}, false
			}
			sub, ok := b.lowerScalar(se.Left, false)
			if !ok || sub.isFloat {
				return durableExprVal{}, false
			}
			b.hasArith = true
			if sub.isConst {
				v := ^sub.constI
				ni, ok := b.push(exprjit.ConstI64(v))
				if !ok {
					return durableExprVal{}, false
				}
				bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstI64, constI: v})
				return durableExprVal{node: ni, bound: bi, isConst: true, constI: v}, ok
			}
			kNeg1, ok := b.push(exprjit.ConstI64(-1))
			if !ok {
				return durableExprVal{}, false
			}
			ni, ok := b.push(exprjit.Binary(exprjit.OpBitXor, sub.node, kNeg1))
			if !ok {
				return durableExprVal{}, false
			}
			bi, ok := b.pushBound(durableBoundNode{kind: dBoundBitwiseI64, op: sqlast.ScalarBitNot, a: sub.bound, b: -1})
			return durableExprVal{node: ni, bound: bi}, ok
		}
		sub, ok := b.lowerScalar(se.Left, hintFloat)
		if !ok {
			return durableExprVal{}, false
		}
		if se.Op == sqlast.ScalarPositive {
			return sub, true
		}
		if se.Op != sqlast.ScalarNegative {
			return durableExprVal{}, false
		}
		b.hasArith = true
		if sub.isFloat {
			if sub.isConst {
				f := -sub.constF
				ni, ok := b.push(exprjit.F64Const(f))
				if !ok {
					return durableExprVal{}, false
				}
				bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstF64, constF: f})
				return durableExprVal{node: ni, bound: bi, isFloat: true, isConst: true, constF: f}, ok
			}
			ni, ok := b.push(exprjit.Unary(exprjit.OpF64Neg, sub.node))
			if !ok {
				return durableExprVal{}, false
			}
			bi, ok := b.pushBound(durableBoundNode{kind: dBoundNegF64, a: sub.bound})
			return durableExprVal{node: ni, bound: bi, isFloat: true}, ok
		}
		if sub.isConst {
			if sub.constI == math.MinInt64 {
				return durableExprVal{}, false
			}
			v := -sub.constI
			ni, ok := b.push(exprjit.ConstI64(v))
			if !ok {
				return durableExprVal{}, false
			}
			bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstI64, constI: v})
			return durableExprVal{node: ni, bound: bi, isConst: true, constI: v}, ok
		}
		ni, ok := b.push(exprjit.Unary(exprjit.OpNeg, sub.node))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundNegI64, a: sub.bound})
		return durableExprVal{node: ni, bound: bi}, ok
	case sqlast.ScalarBinary:
		return b.lowerScalarBinary(se, hintFloat)
	case sqlast.ScalarCase:
		return b.lowerScalarCase(se, hintFloat)
	case sqlast.ScalarFunc:
		if se.Value.Kind != sqlast.OperandString {
			return durableExprVal{}, false
		}
		name := se.Value.Text
		switch {
		case strings.EqualFold(name, "abs"):
			if len(se.Whens) != 1 || se.Whens[0].Result == nil {
				return durableExprVal{}, false
			}
			argFloat := scalarIsFloatHint(se.Whens[0].Result, b.cSchema)
			sub, ok := b.lowerScalar(se.Whens[0].Result, argFloat)
			if !ok {
				return durableExprVal{}, false
			}
			b.hasArith = true
			if sub.isFloat {
				if sub.isConst {
					f := math.Abs(sub.constF)
					ni, ok := b.push(exprjit.F64Const(f))
					if !ok {
						return durableExprVal{}, false
					}
					bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstF64, constF: f})
					return durableExprVal{node: ni, bound: bi, isFloat: true, isConst: true, constF: f}, ok
				}
				ni, ok := b.push(exprjit.Unary(exprjit.OpF64Abs, sub.node))
				if !ok {
					return durableExprVal{}, false
				}
				bi, ok := b.pushBound(durableBoundNode{kind: dBoundAbsF64, a: sub.bound})
				return durableExprVal{node: ni, bound: bi, isFloat: true}, ok
			}
			if sub.isConst {
				if sub.constI == math.MinInt64 {
					return durableExprVal{}, false
				}
				v := sub.constI
				if v < 0 {
					v = -v
				}
				ni, ok := b.push(exprjit.ConstI64(v))
				if !ok {
					return durableExprVal{}, false
				}
				bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstI64, constI: v})
				return durableExprVal{node: ni, bound: bi, isConst: true, constI: v}, ok
			}
			ni, ok := b.push(exprjit.Unary(exprjit.OpAbs, sub.node))
			if !ok {
				return durableExprVal{}, false
			}
			bi, ok := b.pushBound(durableBoundNode{kind: dBoundAbsI64, a: sub.bound})
			return durableExprVal{node: ni, bound: bi}, ok
		case strings.EqualFold(name, "sqrt"):
			if len(se.Whens) != 1 || se.Whens[0].Result == nil {
				return durableExprVal{}, false
			}
			argFloat := scalarIsFloatHint(se.Whens[0].Result, b.cSchema)
			sub, ok := b.lowerScalar(se.Whens[0].Result, argFloat)
			if !ok {
				return durableExprVal{}, false
			}
			b.hasArith = true
			if !sub.isFloat {
				if !sub.isConst {
					b.maxI64Prec = true
				}
				if sub, ok = b.promoteToFloat(sub); !ok {
					return durableExprVal{}, false
				}
			}
			if sub.isConst {
				if sub.constF < 0 || math.IsNaN(sub.constF) || math.IsInf(sub.constF, 0) {
					return durableExprVal{}, false
				}
				f := math.Sqrt(sub.constF)
				ni, ok := b.push(exprjit.F64Const(f))
				if !ok {
					return durableExprVal{}, false
				}
				bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstF64, constF: f})
				return durableExprVal{node: ni, bound: bi, isFloat: true, isConst: true, constF: f}, ok
			}
			ni, ok := b.push(exprjit.Unary(exprjit.OpF64Sqrt, sub.node))
			if !ok {
				return durableExprVal{}, false
			}
			bi, ok := b.pushBound(durableBoundNode{kind: dBoundSqrtF64, a: sub.bound})
			return durableExprVal{node: ni, bound: bi, isFloat: true}, ok
		case strings.EqualFold(name, "mod"):
			if len(se.Whens) != 2 || se.Whens[0].Result == nil || se.Whens[1].Result == nil {
				return durableExprVal{}, false
			}
			if scalarIsFloatHint(se.Whens[0].Result, b.cSchema) || scalarIsFloatHint(se.Whens[1].Result, b.cSchema) {
				return durableExprVal{}, false
			}
			lhs, ok1 := b.lowerScalar(se.Whens[0].Result, false)
			rhs, ok2 := b.lowerScalar(se.Whens[1].Result, false)
			if !ok1 || !ok2 || lhs.isFloat || rhs.isFloat || !rhs.isConst || rhs.constI == 0 {
				return durableExprVal{}, false
			}
			b.hasArith = true
			ni, ok := b.push(exprjit.Node{Op: exprjit.OpModConst, A: lhs.node, B: -1, C: -1, Imm: rhs.constI})
			if !ok {
				return durableExprVal{}, false
			}
			bi, ok := b.pushBound(durableBoundNode{kind: dBoundModI64, a: lhs.bound, constI: rhs.constI})
			return durableExprVal{node: ni, bound: bi}, ok
		default:
			return durableExprVal{}, false
		}
	default:
		return durableExprVal{}, false
	}
}

func scalarIsFloatHint(se *sqlast.ScalarExpr, cSchema *query.ColumnarSchema) bool {
	if se == nil {
		return false
	}
	switch se.Kind {
	case sqlast.ScalarPath:
		if name, ok := directColumn(se.Path); ok {
			if idx := cSchema.IndexOf(name); idx >= 0 && idx < len(cSchema.Types) {
				return cSchema.Types[idx] == columnbatch.TypeFloat64
			}
		}
	case sqlast.ScalarLiteral:
		if se.Value.Kind == sqlast.OperandNumber {
			_, err := strconv.ParseInt(se.Value.Text, 10, 64)
			return err != nil
		}
	case sqlast.ScalarUnary:
		return scalarIsFloatHint(se.Left, cSchema)
	case sqlast.ScalarBinary:
		return scalarIsFloatHint(se.Left, cSchema) || scalarIsFloatHint(se.Right, cSchema)
	case sqlast.ScalarCase:
		if scalarIsFloatHint(se.Else, cSchema) {
			return true
		}
		for i := range se.Whens {
			if scalarIsFloatHint(se.Whens[i].Result, cSchema) {
				return true
			}
		}
	case sqlast.ScalarFunc:
		if se.Value.Kind != sqlast.OperandString {
			return false
		}
		if strings.EqualFold(se.Value.Text, "sqrt") {
			return true
		}
		if strings.EqualFold(se.Value.Text, "abs") && len(se.Whens) == 1 {
			return scalarIsFloatHint(se.Whens[0].Result, cSchema)
		}
	}
	return false
}

func scalarFloatOp(op sqlast.ScalarOp) (exprjit.Op, bool) {
	switch op {
	case sqlast.ScalarAdd:
		return exprjit.OpF64Add, true
	case sqlast.ScalarSubtract:
		return exprjit.OpF64Sub, true
	case sqlast.ScalarMultiply:
		return exprjit.OpF64Mul, true
	case sqlast.ScalarDivide:
		return exprjit.OpF64Div, true
	default:
		return 0, false
	}
}

func intSQLTypeWidthBits(t sqlast.SQLType) (uint8, bool) {
	switch t {
	case sqlast.SQLTypeInt2:
		return 16, true
	case sqlast.SQLTypeInt4:
		return 32, true
	case sqlast.SQLTypeInt8:
		return 64, true
	default:
		return 0, false
	}
}

func resolveScalarIntSQLType(se *sqlast.ScalarExpr, lookup func(segments []sqlast.Segment) sqlast.SQLType) (sqlast.SQLType, bool) {
	if se == nil {
		return sqlast.SQLTypeUnknown, false
	}
	switch se.Kind {
	case sqlast.ScalarPath:
		if se.Path == nil || lookup == nil {
			return sqlast.SQLTypeUnknown, false
		}
		t := lookup(se.Path.Segments)
		if !t.IsInteger() {
			return sqlast.SQLTypeUnknown, false
		}
		return t, true
	case sqlast.ScalarLiteral:
		t := sqlast.OperandType(se.Value)
		if !t.IsInteger() {
			return sqlast.SQLTypeUnknown, false
		}
		return t, true
	case sqlast.ScalarUnary:
		t, ok := resolveScalarIntSQLType(se.Left, lookup)
		if !ok {
			return sqlast.SQLTypeUnknown, false
		}
		if se.Op == sqlast.ScalarBitNot {
			return t, true
		}
		if se.Op == sqlast.ScalarPositive || se.Op == sqlast.ScalarNegative {
			nt := sqlast.NegateType(t)
			return nt, nt.IsInteger()
		}
		return sqlast.SQLTypeUnknown, false
	case sqlast.ScalarBinary:
		if se.Op.BitShift() {
			return resolveScalarIntSQLType(se.Left, lookup)
		}
		switch se.Op {
		case sqlast.ScalarAdd, sqlast.ScalarSubtract, sqlast.ScalarMultiply, sqlast.ScalarDivide,
			sqlast.ScalarModulo, sqlast.ScalarBitAnd, sqlast.ScalarBitOr, sqlast.ScalarBitXor:
			l, okL := resolveScalarIntSQLType(se.Left, lookup)
			r, okR := resolveScalarIntSQLType(se.Right, lookup)
			if !okL || !okR {
				return sqlast.SQLTypeUnknown, false
			}
			at := sqlast.ArithmeticType(l, r)
			return at, at.IsInteger()
		}
		return sqlast.SQLTypeUnknown, false
	case sqlast.ScalarFunc:
		if se.Value.Kind == sqlast.OperandString && strings.EqualFold(se.Value.Text, "abs") && len(se.Whens) == 1 {
			return resolveScalarIntSQLType(se.Whens[0].Result, lookup)
		}
		return sqlast.SQLTypeUnknown, false
	default:
		return sqlast.SQLTypeUnknown, false
	}
}

func shiftLeftIntervalBounds(aLo, aHi, k int64, widthBits uint8) (lo, hi int64, ok bool) {
	if k < 0 || k >= int64(widthBits) {
		return 0, 0, false
	}
	if k == 0 {
		switch widthBits {
		case 16:
			if aLo < math.MinInt16 || aHi > math.MaxInt16 {
				return 0, 0, false
			}
		case 32:
			if aLo < math.MinInt32 || aHi > math.MaxInt32 {
				return 0, 0, false
			}
		case 64:
		default:
			return 0, 0, false
		}
		return aLo, aHi, true
	}
	switch widthBits {
	case 16:
		if aLo < (math.MinInt16>>uint(k)) || aHi > (math.MaxInt16>>uint(k)) {
			return 0, 0, false
		}
		return aLo << uint(k), aHi << uint(k), true
	case 32:
		if aLo < (math.MinInt32>>uint(k)) || aHi > (math.MaxInt32>>uint(k)) {
			return 0, 0, false
		}
		return aLo << uint(k), aHi << uint(k), true
	case 64:
		if aLo >= (math.MinInt64>>uint(k)) && aHi <= (math.MaxInt64>>uint(k)) {
			return aLo << uint(k), aHi << uint(k), true
		}
		return math.MinInt64, math.MaxInt64, true
	default:
		return 0, 0, false
	}
}

func (b *durableWhereBuilder) resolveShiftWidth(se *sqlast.ScalarExpr) (uint8, bool) {
	if b.s == nil || b.s.conn == nil || b.s.tree == nil || b.s.tree.Select == nil || len(b.s.tree.Select.From) != 1 {
		return 0, false
	}
	tableName := b.s.tree.Select.From[0].Name
	if tableName == "" {
		return 0, false
	}
	t, ok := resolveScalarIntSQLType(se, func(segments []sqlast.Segment) sqlast.SQLType {
		return b.s.conn.ResolveColumnType(tableName, segments)
	})
	if !ok {
		return 0, false
	}
	return intSQLTypeWidthBits(t)
}

func scalarIntOp(op sqlast.ScalarOp) (exprjit.Op, bool) {
	switch op {
	case sqlast.ScalarAdd:
		return exprjit.OpAdd, true
	case sqlast.ScalarSubtract:
		return exprjit.OpSub, true
	case sqlast.ScalarMultiply:
		return exprjit.OpMul, true
	default:
		return 0, false
	}
}

func aggOpForKind(agg sqlast.AggKind, isFloat bool) (exprjit.AggOp, bool) {
	switch agg {
	case sqlast.AggCount:
		return exprjit.AggCount, true
	case sqlast.AggSum, sqlast.AggAvg:
		if isFloat {
			return exprjit.AggSumF64, true
		}
		return exprjit.AggSumI64, true
	case sqlast.AggMin:
		if isFloat {
			return exprjit.AggMinF64, true
		}
		return exprjit.AggMinI64, true
	case sqlast.AggMax:
		if isFloat {
			return exprjit.AggMaxF64, true
		}
		return exprjit.AggMaxI64, true
	default:
		return 0, false
	}
}

func (b *durableWhereBuilder) lowerScalarBinary(se *sqlast.ScalarExpr, hintFloat bool) (durableExprVal, bool) {
	switch se.Op {
	case sqlast.ScalarCoalesce, sqlast.ScalarLeast, sqlast.ScalarGreatest, sqlast.ScalarNullIf:
		return b.lowerScalarConditional(se, hintFloat)
	case sqlast.ScalarShiftLeft, sqlast.ScalarShiftRight:
		if scalarIsFloatHint(se.Left, b.cSchema) || scalarIsFloatHint(se.Right, b.cSchema) {
			return durableExprVal{}, false
		}
		widthBits, okW := b.resolveShiftWidth(se.Left)
		if !okW {
			return durableExprVal{}, false
		}
		lhs, ok1 := b.lowerScalar(se.Left, false)
		rhs, ok2 := b.lowerScalar(se.Right, false)
		if !ok1 || !ok2 || lhs.isFloat || rhs.isFloat || !rhs.isConst {
			return durableExprVal{}, false
		}
		k := rhs.constI
		if k < 0 {
			return durableExprVal{}, false
		}
		var op exprjit.Op
		if se.Op == sqlast.ScalarShiftRight {
			if k >= int64(widthBits) {
				k = int64(widthBits - 1)
			}
			op = exprjit.OpShr
		} else {
			if k >= int64(widthBits) {
				return durableExprVal{}, false
			}
			op = exprjit.OpShl
		}
		kNode, okK := b.push(exprjit.ConstI64(k))
		if !okK {
			return durableExprVal{}, false
		}
		ni, ok := b.push(exprjit.Binary(op, lhs.node, kNode))
		if !ok {
			return durableExprVal{}, false
		}
		b.hasArith = true
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundShiftI64, op: se.Op, a: lhs.bound, constI: k, widthBits: widthBits})
		return durableExprVal{node: ni, bound: bi}, ok
	case sqlast.ScalarModulo, sqlast.ScalarBitAnd, sqlast.ScalarBitOr, sqlast.ScalarBitXor:
		if scalarIsFloatHint(se.Left, b.cSchema) || scalarIsFloatHint(se.Right, b.cSchema) {
			return durableExprVal{}, false
		}
		lhs, ok1 := b.lowerScalar(se.Left, false)
		rhs, ok2 := b.lowerScalar(se.Right, false)
		if !ok1 || !ok2 || lhs.isFloat || rhs.isFloat {
			return durableExprVal{}, false
		}
		b.hasArith = true
		if se.Op == sqlast.ScalarModulo {
			if !rhs.isConst || rhs.constI == 0 {
				return durableExprVal{}, false
			}
			ni, ok := b.push(exprjit.Node{Op: exprjit.OpModConst, A: lhs.node, B: -1, C: -1, Imm: rhs.constI})
			if !ok {
				return durableExprVal{}, false
			}
			bi, ok := b.pushBound(durableBoundNode{kind: dBoundModI64, a: lhs.bound, constI: rhs.constI})
			return durableExprVal{node: ni, bound: bi}, ok
		}
		var op exprjit.Op
		switch se.Op {
		case sqlast.ScalarBitAnd:
			op = exprjit.OpBitAnd
		case sqlast.ScalarBitOr:
			op = exprjit.OpBitOr
		case sqlast.ScalarBitXor:
			op = exprjit.OpBitXor
		}
		ni, ok := b.push(exprjit.Binary(op, lhs.node, rhs.node))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundBitwiseI64, op: se.Op, a: lhs.bound, b: rhs.bound})
		return durableExprVal{node: ni, bound: bi}, ok
	case sqlast.ScalarAdd, sqlast.ScalarSubtract, sqlast.ScalarMultiply, sqlast.ScalarDivide:
	default:
		return durableExprVal{}, false
	}
	wantFloat := hintFloat || scalarIsFloatHint(se.Left, b.cSchema) || scalarIsFloatHint(se.Right, b.cSchema)
	lhs, ok1 := b.lowerScalar(se.Left, wantFloat)
	rhs, ok2 := b.lowerScalar(se.Right, wantFloat)
	if !ok1 || !ok2 {
		return durableExprVal{}, false
	}
	b.hasArith = true
	if lhs.isFloat || rhs.isFloat {
		if lhs.isFloat != rhs.isFloat && (isUncastDecimalLit(se.Left) || isUncastDecimalLit(se.Right)) {
			return durableExprVal{}, false
		}
		var ok bool
		if lhs, ok = b.promoteToFloat(lhs); !ok {
			return durableExprVal{}, false
		}
		if rhs, ok = b.promoteToFloat(rhs); !ok {
			return durableExprVal{}, false
		}
		// Only allow finite non-zero constant divisor so x / 0.0 falls back
		// cleanly to SQL error 22012 instead of producing IEEE Inf.
		if se.Op == sqlast.ScalarDivide && (!rhs.isConst || rhs.constF == 0 || math.IsNaN(rhs.constF) || math.IsInf(rhs.constF, 0)) {
			return durableExprVal{}, false
		}
		op, okOp := scalarFloatOp(se.Op)
		if !okOp {
			return durableExprVal{}, false
		}
		ni, ok := b.push(exprjit.Binary(op, lhs.node, rhs.node))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundBinF64, op: se.Op, a: lhs.bound, b: rhs.bound})
		return durableExprVal{node: ni, bound: bi, isFloat: true}, ok
	}
	if se.Op == sqlast.ScalarDivide {
		// Only allow non-zero constant integer divisor so x / 0 falls back
		// cleanly to SQL error 22012 and OpDivConst stays valid.
		if !rhs.isConst || rhs.constI == 0 {
			return durableExprVal{}, false
		}
		ni, ok := b.push(exprjit.Node{Op: exprjit.OpDivConst, A: lhs.node, B: -1, C: -1, Imm: rhs.constI})
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundBinI64, op: se.Op, a: lhs.bound, b: rhs.bound, constI: rhs.constI})
		return durableExprVal{node: ni, bound: bi}, ok
	}
	op, okOp := scalarIntOp(se.Op)
	if !okOp {
		return durableExprVal{}, false
	}
	ni, ok := b.push(exprjit.Binary(op, lhs.node, rhs.node))
	if !ok {
		return durableExprVal{}, false
	}
	bi, ok := b.pushBound(durableBoundNode{kind: dBoundBinI64, op: se.Op, a: lhs.bound, b: rhs.bound})
	return durableExprVal{node: ni, bound: bi}, ok
}

func (b *durableWhereBuilder) lowerScalarCompare(ex *sqlast.Expr) (int32, bool) {
	if ex.ScalarLeft == nil && ex.ScalarRight == nil {
		return -1, false
	}
	if idx, ok := b.lowerJSONBScalarCompare(ex); ok {
		return idx, true
	}
	if idx, ok := b.lowerTemporalOrUUIDScalarCompare(ex); ok {
		return idx, true
	}
	if ex.ScalarLeft == nil || ex.ScalarRight == nil {
		return -1, false
	}
	if idx, ok := b.lowerLowerStrCompare(ex); ok {
		return idx, true
	}
	op, okOp := exprCompareOp(ex.Op)
	if !okOp {
		return -1, false
	}
	wantFloat := scalarIsFloatHint(ex.ScalarLeft, b.cSchema) || scalarIsFloatHint(ex.ScalarRight, b.cSchema)
	lhs, ok1 := b.lowerScalar(ex.ScalarLeft, wantFloat)
	rhs, ok2 := b.lowerScalar(ex.ScalarRight, wantFloat)
	if !ok1 || !ok2 {
		return -1, false
	}
	if lhs.isFloat || rhs.isFloat {
		var ok bool
		if !lhs.isFloat && !lhs.isConst {
			b.maxI64Prec = true
		}
		if !rhs.isFloat && !rhs.isConst {
			b.maxI64Prec = true
		}
		if lhs, ok = b.promoteToFloat(lhs); !ok {
			return -1, false
		}
		if rhs, ok = b.promoteToFloat(rhs); !ok {
			return -1, false
		}
		op = exprjit.OpF64Eq + (op - exprjit.OpEq)
	}
	idx, ok := b.push(exprjit.Binary(op, lhs.node, rhs.node))
	return b.negateIf(idx, ok, ex.Negated)
}

func remapIndices(src []int, scanCols []int) []int {
	if len(src) == 0 {
		return nil
	}
	out := make([]int, len(src))
	for i, phys := range src {
		out[i] = slices.Index(scanCols, phys)
	}
	return out
}

func remapBounds(bounds []durableBoundNode, scanCols []int) []durableBoundNode {
	for i := range bounds {
		if bounds[i].kind == dBoundColI64 || bounds[i].kind == dBoundColF64 {
			bounds[i].colPos = slices.Index(scanCols, bounds[i].colPos)
		}
	}
	return bounds
}

func remapDecBinds(decs []durableDecimalBind, scanCols []int) []durableDecimalBind {
	for i := range decs {
		decs[i].colPos = slices.Index(scanCols, decs[i].colPos)
	}
	return decs
}

func scaleDecimalLiteralToInt64Exact(num string, scale int) (int64, bool) {
	if scale < 0 || len(num) == 0 {
		return 0, false
	}
	neg := false
	i := 0
	switch num[0] {
	case '-':
		neg = true
		i = 1
	case '+':
		i = 1
	}
	if i >= len(num) {
		return 0, false
	}
	maxMag := uint64(math.MaxInt64)
	if neg {
		maxMag = uint64(1) << 63
	}
	var acc uint64
	seenDot := false
	fracUsed := 0
	seenDigit := false
	for ; i < len(num); i++ {
		c := num[i]
		if c == '.' {
			if seenDot {
				return 0, false
			}
			seenDot = true
			continue
		}
		if c < '0' || c > '9' {
			return 0, false
		}
		seenDigit = true
		d := uint64(c - '0')
		if seenDot {
			if fracUsed >= scale {
				if d != 0 {
					return 0, false
				}
				continue
			}
			fracUsed++
		}
		if acc > (maxMag-d)/10 {
			return 0, false
		}
		acc = acc*10 + d
	}
	if !seenDigit {
		return 0, false
	}
	for fracUsed < scale {
		if acc > maxMag/10 {
			return 0, false
		}
		acc *= 10
		fracUsed++
	}
	if neg {
		if acc == uint64(1)<<63 {
			return math.MinInt64, true
		}
		return -int64(acc), true
	}
	return int64(acc), true
}

func coerceDurableDecimalArg(raw any, scale int) (int64, bool) {
	switch x := raw.(type) {
	case string:
		return scaleDecimalLiteralToInt64Exact(x, scale)
	case []byte:
		return scaleDecimalLiteralToInt64Exact(string(x), scale)
	case *string:
		if x != nil {
			return scaleDecimalLiteralToInt64Exact(*x, scale)
		}
	case *[]byte:
		if x != nil {
			return scaleDecimalLiteralToInt64Exact(string(*x), scale)
		}
	default:
		v, ok := coerceDurableIntArg(raw)
		if !ok || scale < 0 {
			return 0, false
		}
		for range scale {
			if v > math.MaxInt64/10 || v < math.MinInt64/10 {
				return 0, false
			}
			v *= 10
		}
		return v, true
	}
	return 0, false
}

func bindDurableDecimals(decs []durableDecimalBind, cc *directColumnarCache, args []any, in *exprjit.EvalInput) bool {
	for _, db := range decs {
		scale := int(cc.cols[db.colPos].scale)
		var v int64
		var ok bool
		if db.argIdx < 0 {
			v, ok = scaleDecimalLiteralToInt64Exact(db.litText, scale)
		} else if db.argIdx < len(args) {
			v, ok = coerceDurableDecimalArg(args[db.argIdx], scale)
		}
		if !ok {
			return false
		}
		in.ParamsI64[db.slot] = v
	}
	return true
}

func evalBoundUnionI64(a, b, iv *durableBoundInterval) {
	switch {
	case a.isNull && b.isNull:
		iv.loI, iv.hiI, iv.isNull = 0, 0, true
	case a.isNull:
		iv.loI, iv.hiI, iv.isNull = b.loI, b.hiI, false
	case b.isNull:
		iv.loI, iv.hiI, iv.isNull = a.loI, a.hiI, false
	default:
		iv.loI, iv.hiI, iv.isNull = min(a.loI, b.loI), max(a.hiI, b.hiI), false
	}
}

func evalBoundUnionF64(a, b, iv *durableBoundInterval) {
	switch {
	case a.isNull && b.isNull:
		iv.loF, iv.hiF, iv.isNull = 0, 0, true
	case a.isNull:
		iv.loF, iv.hiF, iv.isNull = b.loF, b.hiF, false
	case b.isNull:
		iv.loF, iv.hiF, iv.isNull = a.loF, a.hiF, false
	default:
		iv.loF, iv.hiF, iv.isNull = min(a.loF, b.loF), max(a.hiF, b.hiF), false
	}
}

func modIntervalBounds(aLo, aHi, d int64) (int64, int64, bool) {
	if d == 0 {
		return 0, 0, false
	}
	if d == 1 || d == -1 {
		return 0, 0, true
	}
	if d == math.MinInt64 {
		return math.MinInt64 + 1, math.MaxInt64, true
	}
	ad := d
	if ad < 0 {
		ad = -ad
	}
	lim := ad - 1
	switch {
	case aLo >= 0:
		return 0, min(aHi, lim), true
	case aHi <= 0:
		return max(aLo, -lim), 0, true
	default:
		return -lim, lim, true
	}
}

func evalBoundNodes(bounds []durableBoundNode, cc *directColumnarCache, in *exprjit.EvalInput, ivs []durableBoundInterval) bool {
	for i := range bounds {
		bn := &bounds[i]
		iv := &ivs[i]
		iv.isNull = false
		switch bn.kind {
		case dBoundJSONBMeta:
			continue
		case dBoundNullI64:
			iv.loI, iv.hiI, iv.isNull = 0, 0, true
		case dBoundNullF64:
			iv.loF, iv.hiF, iv.isNull = 0, 0, true
		case dBoundSelectI64, dBoundCoalesceI64, dBoundMinMaxI64:
			evalBoundUnionI64(&ivs[bn.a], &ivs[bn.b], iv)
		case dBoundSelectF64, dBoundCoalesceF64, dBoundMinMaxF64:
			evalBoundUnionF64(&ivs[bn.a], &ivs[bn.b], iv)
		case dBoundNullIfI64:
			a := &ivs[bn.a]
			iv.loI, iv.hiI, iv.isNull = a.loI, a.hiI, a.isNull
		case dBoundColI64:
			col := cc.cols[bn.colPos]
			if col.hasMinMax {
				iv.loI, iv.hiI = col.loI64, col.hiI64
			} else {
				iv.loI, iv.hiI = 0, 0
			}
		case dBoundColF64:
			col := cc.cols[bn.colPos]
			if col.hasNaN || col.hasInf {
				return false
			}
			if col.hasMinMax {
				iv.loF, iv.hiF = col.loF64, col.hiF64
			} else {
				iv.loF, iv.hiF = 0, 0
			}
		case dBoundConstI64:
			iv.loI, iv.hiI = bn.constI, bn.constI
		case dBoundConstF64:
			iv.loF, iv.hiF = bn.constF, bn.constF
		case dBoundParamI64:
			v := in.ParamsI64[bn.pSlot]
			iv.loI, iv.hiI = v, v
		case dBoundParamF64:
			f := in.ParamsF64[bn.pSlot]
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return false
			}
			iv.loF, iv.hiF = f, f
		case dBoundI64ToF64:
			a := &ivs[bn.a]
			iv.loF, iv.hiF, iv.isNull = float64(a.loI), float64(a.hiI), a.isNull
		case dBoundNegI64:
			a := &ivs[bn.a]
			if a.isNull {
				iv.loI, iv.hiI, iv.isNull = 0, 0, true
				continue
			}
			if a.loI == math.MinInt64 {
				return false
			}
			iv.loI, iv.hiI = -a.hiI, -a.loI
		case dBoundNegF64:
			a := &ivs[bn.a]
			if a.isNull {
				iv.loF, iv.hiF, iv.isNull = 0, 0, true
				continue
			}
			iv.loF, iv.hiF = -a.hiF, -a.loF
		case dBoundAbsI64:
			a := &ivs[bn.a]
			if a.isNull {
				iv.loI, iv.hiI, iv.isNull = 0, 0, true
				continue
			}
			if a.loI == math.MinInt64 {
				return false
			}
			switch {
			case a.loI >= 0:
				iv.loI, iv.hiI = a.loI, a.hiI
			case a.hiI <= 0:
				iv.loI, iv.hiI = -a.hiI, -a.loI
			default:
				iv.loI, iv.hiI = 0, max(-a.loI, a.hiI)
			}
		case dBoundAbsF64:
			a := &ivs[bn.a]
			if a.isNull {
				iv.loF, iv.hiF, iv.isNull = 0, 0, true
				continue
			}
			switch {
			case a.loF >= 0:
				iv.loF, iv.hiF = a.loF, a.hiF
			case a.hiF <= 0:
				iv.loF, iv.hiF = -a.hiF, -a.loF
			default:
				iv.loF, iv.hiF = 0, max(-a.loF, a.hiF)
			}
		case dBoundSqrtF64:
			a := &ivs[bn.a]
			if a.isNull {
				iv.loF, iv.hiF, iv.isNull = 0, 0, true
				continue
			}
			if a.loF < 0 {
				return false
			}
			lo, hi := math.Sqrt(a.loF), math.Sqrt(a.hiF)
			if math.IsNaN(lo) || math.IsNaN(hi) || math.IsInf(lo, 0) || math.IsInf(hi, 0) {
				return false
			}
			iv.loF, iv.hiF = lo, hi
		case dBoundModI64:
			a := &ivs[bn.a]
			if a.isNull {
				iv.loI, iv.hiI, iv.isNull = 0, 0, true
				continue
			}
			lo, hi, ok := modIntervalBounds(a.loI, a.hiI, bn.constI)
			if !ok {
				return false
			}
			iv.loI, iv.hiI = lo, hi
		case dBoundBitwiseI64:
			a := &ivs[bn.a]
			if bn.op == sqlast.ScalarBitNot {
				if a.isNull {
					iv.loI, iv.hiI, iv.isNull = 0, 0, true
					continue
				}
				iv.loI, iv.hiI = ^a.hiI, ^a.loI
				continue
			}
			b := &ivs[bn.b]
			if a.isNull || b.isNull {
				iv.loI, iv.hiI, iv.isNull = 0, 0, true
				continue
			}
			if bn.op == sqlast.ScalarBitAnd {
				switch {
				case a.loI >= 0 && b.loI >= 0:
					iv.loI, iv.hiI = 0, min(a.hiI, b.hiI)
				case a.loI >= 0:
					iv.loI, iv.hiI = 0, a.hiI
				case b.loI >= 0:
					iv.loI, iv.hiI = 0, b.hiI
				default:
					iv.loI, iv.hiI = math.MinInt64, math.MaxInt64
				}
			} else {
				iv.loI, iv.hiI = math.MinInt64, math.MaxInt64
			}
		case dBoundShiftI64:
			a := &ivs[bn.a]
			if a.isNull {
				iv.loI, iv.hiI, iv.isNull = 0, 0, true
				continue
			}
			if bn.op == sqlast.ScalarShiftRight {
				iv.loI, iv.hiI = a.loI>>uint(bn.constI), a.hiI>>uint(bn.constI)
				continue
			}
			lo, hi, ok := shiftLeftIntervalBounds(a.loI, a.hiI, bn.constI, bn.widthBits)
			if !ok {
				return false
			}
			iv.loI, iv.hiI = lo, hi
		case dBoundBinI64:
			a, b := &ivs[bn.a], &ivs[bn.b]
			if a.isNull || b.isNull {
				iv.loI, iv.hiI, iv.isNull = 0, 0, true
				continue
			}
			switch bn.op {
			case sqlast.ScalarAdd:
				lo, ok1 := addI64Exact(a.loI, b.loI)
				hi, ok2 := addI64Exact(a.hiI, b.hiI)
				if !ok1 || !ok2 {
					return false
				}
				iv.loI, iv.hiI = lo, hi
			case sqlast.ScalarSubtract:
				lo, ok1 := subI64Exact(a.loI, b.hiI)
				hi, ok2 := subI64Exact(a.hiI, b.loI)
				if !ok1 || !ok2 {
					return false
				}
				iv.loI, iv.hiI = lo, hi
			case sqlast.ScalarMultiply:
				lo, hi, ok := mulIntervalExact(a.loI, a.hiI, b.loI, b.hiI)
				if !ok {
					return false
				}
				iv.loI, iv.hiI = lo, hi
			case sqlast.ScalarDivide:
				d := bn.constI
				if d == 0 || (d == -1 && a.loI == math.MinInt64) {
					return false
				}
				q0, q1 := a.loI/d, a.hiI/d
				iv.loI, iv.hiI = min(q0, q1), max(q0, q1)
			default:
				return false
			}
		case dBoundBinF64:
			a, b := &ivs[bn.a], &ivs[bn.b]
			if a.isNull || b.isNull {
				iv.loF, iv.hiF, iv.isNull = 0, 0, true
				continue
			}
			var c0, c1, c2, c3 float64
			switch bn.op {
			case sqlast.ScalarAdd:
				c0, c1, c2, c3 = a.loF+b.loF, a.loF+b.hiF, a.hiF+b.loF, a.hiF+b.hiF
			case sqlast.ScalarSubtract:
				c0, c1, c2, c3 = a.loF-b.loF, a.loF-b.hiF, a.hiF-b.loF, a.hiF-b.hiF
			case sqlast.ScalarMultiply:
				c0, c1, c2, c3 = a.loF*b.loF, a.loF*b.hiF, a.hiF*b.loF, a.hiF*b.hiF
			case sqlast.ScalarDivide:
				if b.loF <= 0 && b.hiF >= 0 {
					return false
				}
				c0, c1, c2, c3 = a.loF/b.loF, a.loF/b.hiF, a.hiF/b.loF, a.hiF/b.hiF
			default:
				return false
			}
			lo := min(min(c0, c1), min(c2, c3))
			hi := max(max(c0, c1), max(c2, c3))
			if math.IsNaN(lo) || math.IsNaN(hi) || math.IsInf(lo, 0) || math.IsInf(hi, 0) {
				return false
			}
			iv.loF, iv.hiF = lo, hi
		}
	}
	return true
}

func isExactNumericParam(raw any) bool {
	switch x := raw.(type) {
	case int:
		return absU64(int64(x)) <= uint64(1)<<53
	case int8, int16, int32, uint8, uint16, uint32:
		return true
	case int64:
		return absU64(x) <= uint64(1)<<53
	case uint64:
		return x <= uint64(1)<<53
	case uint:
		return uint64(x) <= uint64(1)<<53
	case float32:
		return !math.IsNaN(float64(x)) && !math.IsInf(float64(x), 0)
	case float64:
		return !math.IsNaN(x) && !math.IsInf(x, 0)
	case string:
		_, _, _, ok := parsePGExactFloat64(strings.TrimSpace(x))
		return ok
	case []byte:
		_, _, _, ok := parsePGExactFloat64(strings.TrimSpace(string(x)))
		return ok
	default:
		return false
	}
}

func bindDurableParams(params []durableParamBind, args []any, in *exprjit.EvalInput) bool {
	for _, pb := range params {
		if pb.exactNumeric && !isExactNumericParam(args[pb.argIdx]) {
			return false
		}
		if pb.isFloat {
			f, ok := coerceDurableFloatArg(args[pb.argIdx])
			if !ok || math.IsInf(f, 0) {
				return false
			}
			in.ParamsF64[pb.slot] = f
		} else {
			v, ok := coerceDurableIntArg(args[pb.argIdx])
			if !ok {
				return false
			}
			in.ParamsI64[pb.slot] = v
		}
	}
	return true
}

func floatColsClean(cc *directColumnarCache, floatCols []int) bool {
	for _, pos := range floatCols {
		if cc.cols[pos].hasNaN || cc.cols[pos].hasInf {
			return false
		}
	}
	return true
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

func coerceDurableUUIDArg(raw any) (hi, lo int64, ok bool) {
	switch x := raw.(type) {
	case string:
		return parseUUIDAnyBiased(x)
	case []byte:
		if len(x) == 16 {
			var u [16]byte
			copy(u[:], x)
			hi, lo = uuidBytesToBiased(&u)
			return hi, lo, true
		}
		return parseUUIDAnyBiased(string(x))
	case [16]byte:
		hi, lo = uuidBytesToBiased(&x)
		return hi, lo, true
	case *string:
		if x != nil {
			return parseUUIDAnyBiased(*x)
		}
	case *[]byte:
		if x != nil {
			return coerceDurableUUIDArg(*x)
		}
	}
	return 0, 0, false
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

func bindDurableUUIDParams(binds []durableUUIDBind, args []any, in *exprjit.EvalInput) bool {
	for _, ub := range binds {
		if ub.argIdx >= len(args) {
			return false
		}
		hi, lo, ok := coerceDurableUUIDArg(args[ub.argIdx])
		if !ok {
			return false
		}
		in.ParamsI64[ub.slotHi] = hi
		in.ParamsI64[ub.slotLo] = lo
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

func prepareDurableEvalInput(
	cc *directColumnarCache,
	cols, floatCols []int,
	usesFloat, maxPrec bool,
	params []durableParamBind,
	decs []durableDecimalBind,
	strCols []int,
	strTgts []durableStrTargetBind,
	bounds []durableBoundNode,
	boundBuf *[]durableBoundInterval,
	strTargetBuf *[exprjit.MaxStrViewCols][]byte,
	args []any,
	in *exprjit.EvalInput,
) bool {
	return prepareDurableEvalInputTyped(
		cc, cols, nil, floatCols, usesFloat, maxPrec,
		params, decs, nil, nil, nil, 0, 0,
		strCols, strTgts, bounds, boundBuf, strTargetBuf, args, in,
	)
}

func intColsWithinF64Prec(cc *directColumnarCache, cols []int) bool {
	for _, pos := range cols {
		if pos < 0 {
			continue
		}
		col := cc.cols[pos]
		if col.typ == columnbatch.TypeInt64 && col.hasMinMax {
			if absU64(col.loI64) > 1<<53 || absU64(col.hiI64) > 1<<53 {
				return false
			}
		}
	}
	return true
}

func isUncastDecimalLit(se *sqlast.ScalarExpr) bool {
	for se != nil && se.Kind == sqlast.ScalarUnary && (se.Op == sqlast.ScalarPositive || se.Op == sqlast.ScalarNegative) {
		se = se.Left
	}
	if se == nil || se.Kind != sqlast.ScalarLiteral || se.Value.Kind != sqlast.OperandNumber {
		return false
	}
	if se.Value.Type == sqlast.SQLTypeFloat8 {
		return false
	}
	return strings.ContainsAny(se.Value.Text, ".eE")
}

func prepareDurableEvalInputTyped(
	cc *directColumnarCache,
	cols []int,
	colKinds []durableColKind,
	floatCols []int,
	usesFloat, maxPrec bool,
	params []durableParamBind,
	decs []durableDecimalBind,
	tempBinds []durableTemporalBind,
	uuidBinds []durableUUIDBind,
	nowBinds []durableNowBind,
	maxTruncUnit int64,
	nowMicros int64,
	strCols []int,
	strTgts []durableStrTargetBind,
	bounds []durableBoundNode,
	boundBuf *[]durableBoundInterval,
	strTargetBuf *[exprjit.MaxStrViewCols][]byte,
	args []any,
	in *exprjit.EvalInput,
) bool {
	if usesFloat && !floatColsClean(cc, floatCols) {
		return false
	}
	if maxPrec && !intColsWithinF64Prec(cc, cols) {
		return false
	}
	if !bindDurableParams(params, args, in) || !bindDurableDecimals(decs, cc, args, in) {
		return false
	}
	if !bindDurableTemporalParams(tempBinds, args, in) ||
		!bindDurableUUIDParams(uuidBinds, args, in) ||
		!bindDurableNowParams(nowBinds, nowMicros, in) {
		return false
	}
	if !bindDurableStrViewsWithJSONB(cc, strCols, strTgts, bounds, args, in, strTargetBuf) {
		return false
	}
	if len(bounds) > 0 {
		if cap(*boundBuf) < len(bounds) {
			*boundBuf = make([]durableBoundInterval, len(bounds))
		} else {
			*boundBuf = (*boundBuf)[:len(bounds)]
		}
		if !evalBoundNodes(bounds, cc, in, *boundBuf) {
			return false
		}
	}
	in.RowCount = cc.rows
	_, ok := bindDurableInputColsFull(cc, cols, colKinds, maxTruncUnit, bounds, args, in)
	return ok
}

func validateMultiAggFloatResults(aggs []sqlast.AggKind, isFloat []bool, res *exprjit.EvalResult) bool {
	for ai, agg := range aggs {
		if !isFloat[ai] {
			continue
		}
		ar := &res.AggResults[ai]
		if ar.Count == 0 {
			continue
		}
		if agg == sqlast.AggSum || agg == sqlast.AggAvg {
			if math.IsInf(ar.SumF64, 0) || math.IsNaN(ar.SumF64) {
				return false
			}
			if agg == sqlast.AggAvg {
				avg := ar.SumF64 / float64(ar.Count)
				if math.IsInf(avg, 0) || math.IsNaN(avg) {
					return false
				}
			}
		}
	}
	return true
}

func appendPGDirectMultiAggCell(
	dst []byte, agg sqlast.AggKind, isFloat, isDecimal bool, scale int8,
	ar *exprjit.AggResult, oid int32, fmtCode int16,
) ([]byte, bool) {
	if agg == sqlast.AggCount {
		return appendPGDirectInt64(dst, int64(ar.Count), oid, fmtCode)
	}
	if ar.Count == 0 {
		return pgv3enc.AppendNull(dst), true
	}
	switch agg {
	case sqlast.AggSum:
		if isFloat {
			return appendPGDirectFloat64(dst, ar.SumF64, oid, fmtCode)
		}
		if isDecimal {
			return appendPGDirectDecimal(dst, ar.SumI64, scale, oid, fmtCode)
		}
		return appendPGDirectInt64(dst, ar.SumI64, oid, fmtCode)
	case sqlast.AggAvg:
		if isFloat {
			return appendPGDirectFloat64(dst, ar.SumF64/float64(ar.Count), oid, fmtCode)
		}
		return appendPGDirectFloat64(dst, float64(ar.SumI64)/float64(ar.Count), oid, fmtCode)
	case sqlast.AggMin:
		if isFloat {
			return appendPGDirectFloat64(dst, ar.MinF64, oid, fmtCode)
		}
		if isDecimal {
			return appendPGDirectDecimal(dst, ar.MinI64, scale, oid, fmtCode)
		}
		return appendPGDirectInt64(dst, ar.MinI64, oid, fmtCode)
	case sqlast.AggMax:
		if isFloat {
			return appendPGDirectFloat64(dst, ar.MaxF64, oid, fmtCode)
		}
		if isDecimal {
			return appendPGDirectDecimal(dst, ar.MaxI64, scale, oid, fmtCode)
		}
		return appendPGDirectInt64(dst, ar.MaxI64, oid, fmtCode)
	default:
		return dst, false
	}
}

func bindDurableInputCols(cc *directColumnarCache, exprCols []int, in *exprjit.EvalInput) (anyNulls bool, ok bool) {
	return bindDurableInputColsTyped(cc, exprCols, nil, 0, in)
}

func bindDurableInputColsTyped(cc *directColumnarCache, exprCols []int, colKinds []durableColKind, maxTruncUnit int64, in *exprjit.EvalInput) (anyNulls bool, ok bool) {
	return bindDurableInputColsFull(cc, exprCols, colKinds, maxTruncUnit, nil, nil, in)
}

func bindDurableInputColsFull(cc *directColumnarCache, exprCols []int, colKinds []durableColKind, maxTruncUnit int64, bounds []durableBoundNode, args []any, in *exprjit.EvalInput) (anyNulls bool, ok bool) {
	for i, pos := range exprCols {
		if pos < 0 {
			continue
		}
		col := cc.cols[pos]
		ck := dColDefault
		if i < len(colKinds) {
			ck = colKinds[i]
		}
		switch ck {
		case dColJSONB:
			jNull, okJ := bindJSONBExprInputCol(cc, pos, i, bounds, args, in)
			if !okJ {
				return false, false
			}
			if jNull {
				anyNulls = true
			}
			continue
		case dColTemporal:
			if !col.ensureTemporal(cc.colKind(pos), cc.rows) {
				return false, false
			}
			if maxTruncUnit > 0 && col.tsKind != typedDate && col.hasMinMaxTS && col.loTS < math.MinInt64+maxTruncUnit {
				return false, false
			}
			in.Cols[i] = col.tsMicros[:cc.rows]
		case dColTemporalTrunc:
			if !col.ensureTemporal(cc.colKind(pos), cc.rows) {
				return false, false
			}
			// Actual truncated slice is bound after prepareDurableEvalInputTyped.
		case dColUUIDHi:
			if !col.ensureUUID(cc.rows) {
				return false, false
			}
			in.Cols[i] = col.uuidHi[:cc.rows]
		case dColUUIDLo:
			if !col.ensureUUID(cc.rows) {
				return false, false
			}
			in.Cols[i] = col.uuidLo[:cc.rows]
		default:
			switch col.typ {
			case columnbatch.TypeFloat64:
				in.F64Cols[i] = col.floats[:cc.rows]
			case columnbatch.TypeBool:
				if !col.ensureBoolInts(cc.rows) {
					return false, false
				}
				in.Cols[i] = col.boolInts[:cc.rows]
			case columnbatch.TypeBytes:
				codes, _, dok := col.ensureGroupDict(cc.rows)
				if !dok {
					return false, false
				}
				in.Cols[i] = codes
			default:
				in.Cols[i] = col.ints[:cc.rows]
			}
		}
		if col.hasNulls {
			in.ColNulls[i] = col.nulls
			anyNulls = true
		}
	}
	return anyNulls, true
}

func (sc *directColumnarScan) planProjections(s *stmt, cSchema *query.ColumnarSchema, sel *sqlast.SelectStmt, scanCols []int) ([]int, bool) {
	var projs []durableProjPlan
	for colIdx, c := range sel.Columns {
		if c.Scalar == nil {
			continue
		}
		if c.Agg != sqlast.AggNone || c.Window != nil || c.Scalar.Kind == sqlast.ScalarAggregate {
			return nil, false
		}
		wb := durableWhereBuilder{s: s, cSchema: cSchema, scanCols: scanCols}
		ev, ok := wb.lowerScalar(c.Scalar, false)
		if !ok || len(wb.strPhys) > 0 || len(wb.decs) > 0 || len(wb.probeSets) > 0 || len(wb.bitsets) > 0 ||
			len(wb.exprKinds) > 0 || len(wb.temporalBinds) > 0 || len(wb.uuidBinds) > 0 || len(wb.nowBinds) > 0 ||
			len(wb.extStrProbes()) > 0 {
			return nil, false
		}
		sink := exprjit.SinkProjectI64
		if ev.isFloat {
			sink = exprjit.SinkProjectF64
		}
		var prog durableExprProg
		if !prog.init(exprjit.Program{
			Nodes: wb.nodes, NumCols: len(wb.exprPhys),
			FilterNode: -1, ValueNode: int(ev.node), GroupCol: -1,
			Sink: sink, FloatMode: exprjit.FloatStrict,
		}) {
			return nil, false
		}
		scanCols = wb.scanCols
		outTyp := columnbatch.TypeInt64
		if ev.isFloat {
			outTyp = columnbatch.TypeFloat64
		}
		projs = append(projs, durableProjPlan{
			outColIdx:    colIdx,
			isFloat:      ev.isFloat,
			hasNullSynth: wb.hasNullSynth,
			maxPrec:      wb.maxI64Prec,
			prog:         prog,
			cols:         wb.exprPhys,  // remapped after final sort
			floatCols:    wb.floatPhys, // remapped after final sort
			params:       wb.params,
			bounds:       wb.bounds, // remapped after final sort
			checkRoot:    ev.bound,
			out:          directColumnarCol{typ: outTyp},
		})
	}
	sc.projs = projs
	return scanCols, true
}

func multiAggColSpec(c *sqlast.ResultColumn) (agg sqlast.AggKind, path *sqlast.PathExpr, scalar *sqlast.ScalarExpr, filter *sqlast.Expr, ok bool) {
	if c.Scalar != nil {
		if c.Scalar.Kind != sqlast.ScalarAggregate || c.Scalar.TypedConstant || len(c.Scalar.Whens) != 0 {
			return sqlast.AggNone, nil, nil, nil, false
		}
		if c.Scalar.Right != nil {
			if c.Scalar.Right.Kind != sqlast.ScalarPredicate {
				return sqlast.AggNone, nil, nil, nil, false
			}
			filter = c.Scalar.Right.Predicate()
			if filter == nil {
				return sqlast.AggNone, nil, nil, nil, false
			}
		}
		return c.Scalar.Agg, c.Scalar.Path, c.Scalar.Left, filter, true
	}
	return c.Agg, c.Path, nil, c.AggFilter, c.Agg != sqlast.AggNone
}

func isDirectAggSelect(sel *sqlast.SelectStmt) bool {
	for i := range sel.Columns {
		if _, _, _, _, ok := multiAggColSpec(&sel.Columns[i]); ok {
			return true
		}
	}
	return false
}

func lowerMultiAggItem(wb *durableWhereBuilder, c *sqlast.ResultColumn) (exprjit.AggSpec, durableMultiAggCol, int, bool) {
	if c.AggDistinct || c.Window != nil {
		return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
	}
	agg, path, scalar, filter, isAgg := multiAggColSpec(c)
	if !isAgg {
		return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
	}
	var filtCond int32 = -1
	if filter != nil {
		var okF bool
		filtCond, okF = wb.lowerWithJSONB(filter)
		if !okF {
			return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
		}
	}
	if agg == sqlast.AggCount && path == nil && scalar == nil {
		if filter == nil {
			return exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1}, durableMultiAggCol{agg: agg, isStar: true}, -1, true
		}
		one, ok1 := wb.push(exprjit.ConstI64(1))
		zero, ok2 := wb.push(exprjit.ConstI64(0))
		if !ok1 || !ok2 {
			return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
		}
		b1, okB1 := wb.pushBound(durableBoundNode{kind: dBoundConstI64, constI: 1})
		b0, okB0 := wb.pushBound(durableBoundNode{kind: dBoundConstI64, constI: 0})
		selNode, okS := wb.push(exprjit.Ternary(exprjit.OpSelect, filtCond, one, zero))
		selBound, okSB := wb.pushBound(durableBoundNode{kind: dBoundSelectI64, a: b1, b: b0})
		if !okB1 || !okB0 || !okS || !okSB {
			return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
		}
		return exprjit.AggSpec{Op: exprjit.AggSumI64, ValueNode: selNode},
			durableMultiAggCol{agg: agg, isStar: true, isFilteredCount: true}, selBound, true
	}
	var ev durableExprVal
	var ok bool
	var isDecimal bool
	var colPhys int
	if scalar != nil {
		ev, ok = wb.lowerScalar(scalar, false)
	} else {
		var typ columnbatch.ColType
		ev.node, ev.bound, colPhys, typ, ok = wb.colNodeWithPhys(path)
		if ok {
			switch typ {
			case columnbatch.TypeFloat64:
				ev.isFloat = true
			case columnbatch.TypeDecimal:
				if agg == sqlast.AggAvg {
					return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
				}
				isDecimal = true
			case columnbatch.TypeInt64:
			case columnbatch.TypeBool:
				if agg != sqlast.AggCount {
					return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
				}
			default:
				return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
			}
		}
	}
	if !ok {
		return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
	}
	if filter != nil {
		nv, okN := wb.nullVal(ev.isFloat)
		if !okN {
			return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
		}
		op, bk := exprjit.OpSelect, dBoundSelectI64
		if ev.isFloat {
			op, bk = exprjit.OpF64Select, dBoundSelectF64
		}
		sn, okS := wb.push(exprjit.Ternary(op, filtCond, ev.node, nv.node))
		sb, okSB := wb.pushBound(durableBoundNode{kind: bk, a: ev.bound, b: nv.bound})
		if !okS || !okSB {
			return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
		}
		ev.node, ev.bound = sn, sb
	}
	op, okOp := aggOpForKind(agg, ev.isFloat)
	if !okOp {
		return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
	}
	return exprjit.AggSpec{Op: op, ValueNode: ev.node},
		durableMultiAggCol{agg: agg, isFloat: ev.isFloat, isDecimal: isDecimal, colPos: colPhys}, ev.bound, true
}

func (sc *directColumnarScan) planMultiAgg(s *stmt, cSchema *query.ColumnarSchema, colKinds []typedColumnKind, sel *sqlast.SelectStmt, headers []string) ([]int, bool) {
	width := len(sel.Columns)
	if width == 0 || width > exprjit.MaxAggs || width != len(headers) {
		return nil, false
	}
	wb := durableWhereBuilder{s: s, cSchema: cSchema, colKinds: colKinds, allowInSets: true, ext: durableWhereExtForSelect(s, cSchema, sel)}
	filtNode := -1
	if sel.Where != nil {
		fn, ok := wb.lowerWithJSONB(sel.Where)
		if !ok {
			return nil, false
		}
		filtNode = int(fn)
	}
	jitAggs := make([]exprjit.AggSpec, width)
	aggSpecs := make([]durableMultiAggCol, width)
	aggBounds := make([]int, width)
	for i := range width {
		var ok bool
		jitAggs[i], aggSpecs[i], aggBounds[i], ok = lowerMultiAggItem(&wb, &sel.Columns[i])
		if !ok {
			return nil, false
		}
	}
	if !wb.extValid() {
		return nil, false
	}
	// SinkMultiAgg requires at least one column in NumCols and at least one
	// physical column in scanCols so ensureCols loads cc.rows.
	if len(wb.exprPhys) == 0 || len(wb.scanCols) == 0 {
		dummy := -1
		for i, typ := range cSchema.Types {
			if typ == columnbatch.TypeInt64 || typ == columnbatch.TypeFloat64 {
				dummy = i
				break
			}
		}
		if dummy < 0 {
			return nil, false
		}
		if len(wb.exprPhys) == 0 {
			wb.exprPhys = append(wb.exprPhys, dummy)
		}
		if len(wb.scanCols) == 0 {
			wb.scanCols = append(wb.scanCols, dummy)
		}
	}
	var prog durableExprProg
	if !prog.init(exprjit.Program{
		Nodes: wb.nodes, NumCols: len(wb.exprPhys),
		FilterNode: filtNode, ValueNode: -1, GroupCol: -1,
		Sink: exprjit.SinkMultiAgg, FloatMode: exprjit.FloatStrict,
		Aggs: jitAggs,
	}) {
		return nil, false
	}
	scanCols := wb.scanCols
	slices.Sort(scanCols)
	for i := range aggSpecs {
		if aggSpecs[i].isDecimal {
			aggSpecs[i].colPos = slices.Index(scanCols, aggSpecs[i].colPos)
		}
	}
	aggCols := remapIndices(wb.exprPhys, scanCols)
	if len(wb.extArrays()) > 0 {
		aggCols = remapWhereArrayCols(wb.exprPhys, scanCols)
	}
	sc.multiAgg = &durableMultiAggPlan{
		prog:          prog,
		cols:          aggCols,
		colKinds:      wb.exprKinds,
		floatCols:     remapIndices(wb.floatPhys, scanCols),
		maxPrec:       wb.maxI64Prec,
		params:        wb.params,
		decs:          remapDecBinds(wb.decs, scanCols),
		temporalBinds: wb.temporalBinds,
		uuidBinds:     wb.uuidBinds,
		nowBinds:      wb.nowBinds,
		maxTruncUnit:  wb.maxTruncUnit,
		strCols:       remapIndices(wb.strPhys, scanCols),
		strTgts:       wb.strTgts,
		probeSets:     remapProbeSets(wb.probeSets, scanCols),
		bitsets:       remapBitsets(wb.bitsets, scanCols),
		arrays:        wb.extArrays(),
		strProbes:     wb.extStrProbes(),
		bounds:        remapBounds(wb.bounds, scanCols),
		aggBounds:     aggBounds,
		aggSpecs:      aggSpecs,
		usesFilter:    sel.Where != nil,
	}
	return scanCols, true
}

func (sc *directColumnarScan) evalProjections(args []any, colOIDs []int32, nRows int) bool {
	cc := &sc.cache
	nWords := columnbatch.NullWords(nRows)
	for j := range sc.projs {
		pp := &sc.projs[j]
		oid := colOIDs[pp.outColIdx]
		if pp.isFloat {
			if oid != pgDirectOIDFloat8 {
				return false
			}
		} else if oid != pgDirectOIDInt8 && oid != pgDirectOIDInt4 && oid != pgDirectOIDInt2 && oid != pgDirectOIDFloat8 {
			return false
		}
		if !floatColsClean(cc, pp.floatCols) || (pp.maxPrec && !intColsWithinF64Prec(cc, pp.cols)) {
			return false
		}
		in := durableWhereInputPool.Get()
		ok := bindDurableParams(pp.params, args, in)
		if ok && len(pp.bounds) > 0 {
			if cap(sc.boundBuf) < len(pp.bounds) {
				sc.boundBuf = make([]durableBoundInterval, len(pp.bounds))
			}
			sc.boundBuf = sc.boundBuf[:len(pp.bounds)]
			ok = evalBoundNodes(pp.bounds, cc, in, sc.boundBuf)
		}
		if !ok {
			durableWhereInputPool.Put(in)
			return false
		}
		in.RowCount = nRows
		anyNulls, okCols := bindDurableInputCols(cc, pp.cols, in)
		if !okCols {
			durableWhereInputPool.Put(in)
			return false
		}
		out := &pp.out
		if pp.isFloat {
			if cap(out.floats) < nRows {
				out.floats = make([]float64, nRows)
			}
			out.floats = out.floats[:nRows]
			in.OutF64 = out.floats
		} else {
			if cap(out.ints) < nRows {
				out.ints = make([]int64, nRows)
			}
			out.ints = out.ints[:nRows]
			in.OutI64 = out.ints
		}
		needNulls := anyNulls || pp.hasNullSynth
		if needNulls {
			if cap(out.nulls) < nWords {
				out.nulls = make([]uint64, nWords)
			}
			out.nulls = out.nulls[:nWords]
			in.OutNulls = out.nulls
		}
		var res exprjit.EvalResult
		pp.prog.applyColRanges(cc, pp.cols)
		err := pp.prog.eval(in, &res)
		durableWhereInputPool.Put(in)
		if err != nil {
			return false
		}
		out.hasNulls = needNulls && res.Count < uint64(nRows)
		if !pp.isFloat && pp.checkRoot >= 0 && pp.checkRoot < len(pp.bounds) && pp.checkRoot < len(sc.boundBuf) {
			iv := sc.boundBuf[pp.checkRoot]
			if !iv.isNull {
				out.loI64, out.hiI64, out.hasMinMax = iv.loI, iv.hiI, true
			} else {
				out.loI64, out.hiI64, out.hasMinMax = 0, 0, false
			}
		} else {
			out.hasMinMax = false
		}
	}
	return true
}

func (sc *directColumnarScan) execMultiAgg(dst []byte, colOIDs []int32, formats []int16, args []any) ([]byte, int64, bool) {
	mp := sc.multiAgg
	cc := &sc.cache
	var res exprjit.EvalResult
	if sc.table != nil {
		if !cc.ensureCols(sc.table, false) {
			return dst, 0, false
		}
	} else {
		cc.rows = 0
	}
	if cc.rows > 0 {
		in := durableWhereInputPool.Get()
		ok := prepareDurableEvalInputTyped(
			cc, mp.cols, mp.colKinds, mp.floatCols, true, mp.maxPrec,
			mp.params, mp.decs, mp.temporalBinds, mp.uuidBinds, mp.nowBinds, mp.maxTruncUnit, sc.curNowMicros,
			mp.strCols, mp.strTgts, mp.bounds,
			&sc.boundBuf, &sc.strTargetBuf, args, in,
		) && bindDurableInSets(mp.probeSets, mp.bitsets, cc, args, in) &&
			bindDurableArrayWhere(sc.table, mp.arrays, cc, args, in, &sc.arrayNeedsReplan) &&
			bindDurableStrProbes(mp.strProbes, args, in)
		if ok {
			for ai, sp := range mp.aggSpecs {
				if ((sp.agg == sqlast.AggSum || sp.agg == sqlast.AggAvg) && !sp.isFloat) || sp.isFilteredCount {
					iv := &sc.boundBuf[mp.aggBounds[ai]]
					if !iv.isNull && !sumFitsInt64(iv.loI, iv.hiI, cc.rows) {
						ok = false
						break
					}
				}
			}
		}
		if !ok {
			durableWhereInputPool.Put(in)
			return dst, 0, false
		}
		mp.prog.applyColRanges(cc, mp.cols)
		err := mp.prog.eval(in, &res)
		durableWhereInputPool.Put(in)
		if err != nil {
			return dst, 0, false
		}
	}
	var aggKinds [exprjit.MaxAggs]sqlast.AggKind
	var aggFloats [exprjit.MaxAggs]bool
	for ai, sp := range mp.aggSpecs {
		aggKinds[ai], aggFloats[ai] = sp.agg, sp.isFloat
	}
	if !validateMultiAggFloatResults(aggKinds[:len(mp.aggSpecs)], aggFloats[:len(mp.aggSpecs)], &res) {
		return dst, 0, false
	}
	baseLen := len(dst)
	out, rowStart := pgv3enc.BeginDataRow(dst, uint16(len(colOIDs)))
	for i, sp := range mp.aggSpecs {
		var scale int8
		if sp.isDecimal {
			scale = cc.cols[sp.colPos].scale
		}
		var ok bool
		if sp.isFilteredCount {
			out, ok = appendPGDirectInt64(out, res.AggResults[i].SumI64, colOIDs[i], pgDirectFormatFor(formats, i))
		} else {
			out, ok = appendPGDirectMultiAggCell(out, sp.agg, sp.isFloat, sp.isDecimal, scale, &res.AggResults[i], colOIDs[i], pgDirectFormatFor(formats, i))
		}
		if !ok {
			return dst[:baseLen], 0, false
		}
	}
	return pgv3enc.FinishDataRow(out, rowStart), 1, true
}
