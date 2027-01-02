package driver

import (
	"math"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	exprjit "github.com/thesyncim/vibeexpr"
)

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

func evalBoundBitwiseI64(bn *durableBoundNode, ivs []durableBoundInterval, iv *durableBoundInterval) {
	a := &ivs[bn.a]
	if bn.op == sqlast.ScalarBitNot {
		if a.isNull {
			iv.loI, iv.hiI, iv.isNull = 0, 0, true
			return
		}
		iv.loI, iv.hiI = ^a.hiI, ^a.loI
		return
	}
	b := &ivs[bn.b]
	if a.isNull || b.isNull {
		iv.loI, iv.hiI, iv.isNull = 0, 0, true
		return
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
}

func evalBoundBinI64(bn *durableBoundNode, ivs []durableBoundInterval, iv *durableBoundInterval) bool {
	a, b := &ivs[bn.a], &ivs[bn.b]
	if a.isNull || b.isNull {
		iv.loI, iv.hiI, iv.isNull = 0, 0, true
		return true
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
	return true
}

func evalBoundBinF64(bn *durableBoundNode, ivs []durableBoundInterval, iv *durableBoundInterval) bool {
	a, b := &ivs[bn.a], &ivs[bn.b]
	if a.isNull || b.isNull {
		iv.loF, iv.hiF, iv.isNull = 0, 0, true
		return true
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
	return true
}

func evalBoundUnary(bn *durableBoundNode, ivs []durableBoundInterval, iv *durableBoundInterval) bool {
	a := &ivs[bn.a]
	switch bn.kind {
	case dBoundNegI64:
		if a.isNull {
			iv.loI, iv.hiI, iv.isNull = 0, 0, true
			return true
		}
		if a.loI == math.MinInt64 {
			return false
		}
		iv.loI, iv.hiI = -a.hiI, -a.loI
	case dBoundNegF64:
		if a.isNull {
			iv.loF, iv.hiF, iv.isNull = 0, 0, true
			return true
		}
		iv.loF, iv.hiF = -a.hiF, -a.loF
	case dBoundAbsI64:
		if a.isNull {
			iv.loI, iv.hiI, iv.isNull = 0, 0, true
			return true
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
		if a.isNull {
			iv.loF, iv.hiF, iv.isNull = 0, 0, true
			return true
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
		if a.isNull {
			iv.loF, iv.hiF, iv.isNull = 0, 0, true
			return true
		}
		if a.loF < 0 {
			return false
		}
		lo, hi := math.Sqrt(a.loF), math.Sqrt(a.hiF)
		if math.IsNaN(lo) || math.IsNaN(hi) || math.IsInf(lo, 0) || math.IsInf(hi, 0) {
			return false
		}
		iv.loF, iv.hiF = lo, hi
	}
	return true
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
		case dBoundNegI64, dBoundNegF64, dBoundAbsI64, dBoundAbsF64, dBoundSqrtF64:
			if !evalBoundUnary(bn, ivs, iv) {
				return false
			}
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
			evalBoundBitwiseI64(bn, ivs, iv)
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
			if !evalBoundBinI64(bn, ivs, iv) {
				return false
			}
		case dBoundBinF64:
			if !evalBoundBinF64(bn, ivs, iv) {
				return false
			}
		}
	}
	return true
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
