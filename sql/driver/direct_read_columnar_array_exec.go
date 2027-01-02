package driver

import (
	"math"
	"strconv"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (sc *directColumnarScan) evalWhereExt(args []any) ([]uint32, bool) {
	cc := &sc.cache
	in := durableWhereInputPool.Get()
	defer durableWhereInputPool.Put(in)
	if sc.usesFloatWhere && !floatColsClean(cc, sc.whereFloatCols) {
		return nil, false
	}
	if sc.whereMaxPrec {
		for _, pos := range sc.whereCols {
			if pos < 0 {
				continue
			}
			col := cc.cols[pos]
			if col.typ == columnbatch.TypeInt64 && col.hasMinMax {
				if absU64(col.loI64) > 1<<53 || absU64(col.hiI64) > 1<<53 {
					return nil, false
				}
			}
		}
	}
	if !bindDurableParams(sc.whereParams, args, in) || !bindDurableDecimals(sc.whereDecs, cc, args, in) ||
		!bindDurableTemporalParams(sc.whereTemporalBinds, args, in) ||
		!bindDurableUUIDParams(sc.whereUUIDBinds, args, in) ||
		!bindDurableNowParams(sc.whereNowBinds, sc.curNowMicros, in) ||
		!bindDurableStrViewsWithJSONB(cc, sc.whereStrCols, sc.whereStrTgts, sc.whereBounds, args, in, &sc.strTargetBuf) {
		return nil, false
	}
	if len(sc.whereBounds) > 0 {
		if cap(sc.boundBuf) < len(sc.whereBounds) {
			sc.boundBuf = make([]durableBoundInterval, len(sc.whereBounds))
		}
		if !evalBoundNodes(sc.whereBounds, cc, in, sc.boundBuf[:len(sc.whereBounds)]) {
			return nil, false
		}
	}
	in.RowCount = cc.rows
	if !bindDurableColsSkippingArrays(cc, sc.whereCols, sc.whereColKinds, sc.whereMaxTruncUnit, sc.whereBounds, args, in) ||
		!bindDurableInSets(sc.whereProbeSets, sc.whereBitsets, cc, args, in) ||
		!bindDurableArrayWhere(sc.table, sc.whereArrays, cc, args, in, &sc.arrayNeedsReplan) ||
		!bindDurableStrProbes(sc.whereStrProbes, args, in) {
		return nil, false
	}
	if cap(sc.selBuf) < cc.rows {
		sc.selBuf = make([]uint32, cc.rows)
	}
	in.OutIndices = sc.selBuf[:cc.rows]
	var res exprjit.EvalResult
	sc.whereProg.applyColRanges(cc, sc.whereCols)
	if err := sc.whereProg.eval(in, &res); err != nil {
		return nil, false
	}
	return sc.selBuf[:res.Count], true
}

func bindDurableColsSkippingArrays(cc *directColumnarCache, exprCols []int, colKinds []durableColKind, maxTruncUnit int64, bounds []durableBoundNode, args []any, in *exprjit.EvalInput) bool {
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
			if _, okJ := bindJSONBExprInputCol(cc, pos, i, bounds, args, in); !okJ {
				return false
			}
			continue
		case dColTemporal:
			if !col.ensureTemporal(cc.colKind(pos), cc.rows) {
				return false
			}
			if maxTruncUnit > 0 && col.tsKind != typedDate && col.hasMinMaxTS && col.loTS < math.MinInt64+maxTruncUnit {
				return false
			}
			in.Cols[i] = col.tsMicros[:cc.rows]
		case dColUUIDHi:
			if !col.ensureUUID(cc.rows) {
				return false
			}
			in.Cols[i] = col.uuidHi[:cc.rows]
		case dColUUIDLo:
			if !col.ensureUUID(cc.rows) {
				return false
			}
			in.Cols[i] = col.uuidLo[:cc.rows]
		default:
			switch col.typ {
			case columnbatch.TypeFloat64:
				in.F64Cols[i] = col.floats[:cc.rows]
			case columnbatch.TypeBool:
				if !col.ensureBoolInts(cc.rows) {
					return false
				}
				in.Cols[i] = col.boolInts[:cc.rows]
			case columnbatch.TypeBytes:
				codes, _, dok := col.ensureGroupDict(cc.rows)
				if !dok {
					return false
				}
				in.Cols[i] = codes
			default:
				in.Cols[i] = col.ints[:cc.rows]
			}
		}
		if col.hasNulls {
			in.ColNulls[i] = col.nulls
		} else {
			in.ColNoNullMask |= uint32(1) << uint(i)
		}
	}
	return true
}

func resolveEmptyArrayQueryCodes(ab *durableArrayBind, args []any) (codes []uint32, hasAbsent, hasNullElem, ok bool) {
	if ab.op == arrPredAnyEq || ab.op == arrPredAllNe {
		if ab.argIdx >= 0 && (ab.argIdx >= len(args) || args[ab.argIdx] == nil) {
			return nil, false, false, false
		}
		return ab.tmpCodes, true, false, true
	}
	var raw any
	if ab.argIdx >= 0 {
		if ab.argIdx >= len(args) || args[ab.argIdx] == nil {
			return nil, false, false, false
		}
		raw = args[ab.argIdx]
	} else {
		raw = ab.litRaw
	}
	if !coerceArrayTextArg(raw, &ab.tmpStr, &hasNullElem) {
		return nil, false, false, false
	}
	return ab.tmpCodes, len(ab.tmpStr) > 0, hasNullElem, true
}

func resolveArrayScalarQueryCode(ab *durableArrayBind, sidecar *arrayColSidecar, args []any) (codes []uint32, hasAbsent, ok bool) {
	var raw any
	if ab.argIdx >= 0 {
		if ab.argIdx >= len(args) || args[ab.argIdx] == nil {
			return nil, false, false
		}
		raw = args[ab.argIdx]
	}
	switch sidecar.elemKind {
	case arrElemText:
		var s string
		if ab.argIdx >= 0 {
			if sArg, isStr := raw.(string); isStr {
				s = sArg
			} else {
				var buf [128]byte
				b, okS := coerceDurableStringArg(raw, buf[:0])
				if !okS {
					return nil, false, false
				}
				s = byteview.String(b)
			}
		} else {
			if ab.litIsInt {
				return nil, false, false
			}
			s = ab.litRaw
		}
		if c, hit := sidecar.lookupCodeStr(s); hit {
			ab.tmpCodes = append(ab.tmpCodes, c)
		} else {
			hasAbsent = true
		}
	case arrElemInt:
		var v int64
		if ab.argIdx >= 0 {
			var okI bool
			v, okI = coerceDurableIntArg(raw)
			if !okI {
				return nil, false, false
			}
		} else if ab.litIsInt {
			v = ab.litInt
		} else {
			var err error
			v, err = strconv.ParseInt(ab.litRaw, 10, 64)
			if err != nil {
				return nil, false, false
			}
		}
		if c, hit := sidecar.lookupCodeInt(v); hit {
			ab.tmpCodes = append(ab.tmpCodes, c)
		} else {
			hasAbsent = true
		}
	case arrElemUUID:
		var hi, lo int64
		var okU bool
		if ab.argIdx >= 0 {
			hi, lo, okU = coerceDurableUUIDArg(raw)
		} else {
			if ab.litIsInt {
				return nil, false, false
			}
			hi, lo, okU = parseUUIDAnyBiased(ab.litRaw)
		}
		if !okU {
			return nil, false, false
		}
		if c, hit := sidecar.lookupCodeUUID(hi, lo); hit {
			ab.tmpCodes = append(ab.tmpCodes, c)
		} else {
			hasAbsent = true
		}
	default:
		return nil, false, false
	}
	return ab.tmpCodes, hasAbsent, true
}

func resolveArrayListQueryCodes(ab *durableArrayBind, sidecar *arrayColSidecar, args []any) (codes []uint32, hasAbsent, hasNullElem, ok bool) {
	var raw any
	if ab.argIdx >= 0 {
		if ab.argIdx >= len(args) || args[ab.argIdx] == nil {
			return nil, false, false, false
		}
		raw = args[ab.argIdx]
	} else {
		raw = ab.litRaw
	}
	switch sidecar.elemKind {
	case arrElemText:
		if !coerceArrayTextArg(raw, &ab.tmpStr, &hasNullElem) {
			return nil, false, false, false
		}
		for _, s := range ab.tmpStr {
			if c, hit := sidecar.lookupCodeStr(s); hit {
				ab.tmpCodes = append(ab.tmpCodes, c)
			} else {
				hasAbsent = true
			}
		}
	case arrElemInt:
		if !coerceArrayIntArg(raw, &ab.tmpInt, &hasNullElem) {
			return nil, false, false, false
		}
		for _, v := range ab.tmpInt {
			if c, hit := sidecar.lookupCodeInt(v); hit {
				ab.tmpCodes = append(ab.tmpCodes, c)
			} else {
				hasAbsent = true
			}
		}
	case arrElemUUID:
		if !coerceArrayUUIDArg(raw, &ab.tmpUUID, &ab.tmpStr, &hasNullElem) {
			return nil, false, false, false
		}
		for _, u := range ab.tmpUUID {
			if c, hit := sidecar.lookupCodeUUID(u.hi, u.lo); hit {
				ab.tmpCodes = append(ab.tmpCodes, c)
			} else {
				hasAbsent = true
			}
		}
	default:
		return nil, false, false, false
	}
	return ab.tmpCodes, hasAbsent, hasNullElem, true
}

func resolveArrayQueryCodes(ab *durableArrayBind, sidecar *arrayColSidecar, args []any) (codes []uint32, hasAbsent, hasNullElem, ok bool) {
	ab.tmpCodes = ab.tmpCodes[:0]
	if sidecar.elemKind == arrElemEmpty {
		return resolveEmptyArrayQueryCodes(ab, args)
	}
	if ab.op == arrPredAnyEq || ab.op == arrPredAllNe {
		codes, hasAbsent, ok = resolveArrayScalarQueryCode(ab, sidecar, args)
		return codes, hasAbsent, false, ok
	}
	return resolveArrayListQueryCodes(ab, sidecar, args)
}

func setArrayColNulls(in *exprjit.EvalInput, slot uint8, nulls []uint64) {
	if nulls != nil {
		in.ColNulls[slot] = nulls
	} else {
		in.ColNoNullMask |= uint32(1) << slot
	}
}

func bindArrayMaskInput(ab *durableArrayBind, sidecar *arrayColSidecar, codes []uint32, hasAbsent, hasNullElem bool, in *exprjit.EvalInput) {
	var qMask uint64
	for _, c := range codes {
		qMask |= uint64(1) << c
	}
	in.Cols[ab.exprSlot] = sidecar.masks
	setArrayColNulls(in, ab.exprSlot, sidecar.rowNulls)
	if ab.op == arrPredContains {
		if hasNullElem || hasAbsent {
			in.ParamsI64[ab.paramSlot] = 0
			in.ParamsI64[ab.expectSlot] = 1
		} else {
			in.ParamsI64[ab.paramSlot] = int64(qMask)
			in.ParamsI64[ab.expectSlot] = int64(qMask)
		}
	} else {
		in.ParamsI64[ab.paramSlot] = int64(qMask)
	}
}

func bindArrayBitmapInput(ab *durableArrayBind, sidecar *arrayColSidecar, rows int, codes []uint32, hasAbsent, hasNullElem bool, in *exprjit.EvalInput) {
	in.Cols[ab.exprSlot] = getSharedArrayRowIdx(rows)
	setArrayColNulls(in, ab.exprSlot, sidecar.rowNulls)
	words := sidecar.words
	in.BitsetSlotsBits[ab.bitsetSlot] = uint64(rows)
	if ab.op == arrPredContains {
		switch {
		case hasNullElem || hasAbsent:
			if cap(ab.bitsBuf) < words {
				ab.bitsBuf = make([]uint64, words)
			}
			bits := ab.bitsBuf[:words]
			clear(bits)
			in.Bitsets[ab.bitsetSlot] = bits
		case len(codes) == 0:
			in.Bitsets[ab.bitsetSlot] = getSharedArrayAllOnes(words)
		case len(codes) == 1:
			in.Bitsets[ab.bitsetSlot] = sidecar.bitmaps[codes[0]]
		default:
			if cap(ab.bitsBuf) < words {
				ab.bitsBuf = make([]uint64, words)
			}
			bits := ab.bitsBuf[:words]
			copy(bits, sidecar.bitmaps[codes[0]])
			for _, c := range codes[1:] {
				bm := sidecar.bitmaps[c]
				if words > 0 {
					_ = bits[words-1]
					_ = bm[words-1]
				}
				for w := range words {
					bits[w] &= bm[w]
				}
			}
			in.Bitsets[ab.bitsetSlot] = bits
		}
		return
	}
	switch len(codes) {
	case 0:
		if cap(ab.bitsBuf) < words {
			ab.bitsBuf = make([]uint64, words)
		}
		bits := ab.bitsBuf[:words]
		clear(bits)
		in.Bitsets[ab.bitsetSlot] = bits
	case 1:
		in.Bitsets[ab.bitsetSlot] = sidecar.bitmaps[codes[0]]
	default:
		if cap(ab.bitsBuf) < words {
			ab.bitsBuf = make([]uint64, words)
		}
		bits := ab.bitsBuf[:words]
		copy(bits, sidecar.bitmaps[codes[0]])
		for _, c := range codes[1:] {
			bm := sidecar.bitmaps[c]
			if words > 0 {
				_ = bits[words-1]
				_ = bm[words-1]
			}
			for w := range words {
				bits[w] |= bm[w]
			}
		}
		in.Bitsets[ab.bitsetSlot] = bits
	}
}

func bindDurableArrayWhere(table *durable.Table, arrays []durableArrayBind, cc *directColumnarCache, args []any, in *exprjit.EvalInput, needsReplan *bool) bool {
	if len(arrays) == 0 {
		return true
	}
	for i := range arrays {
		ab := &arrays[i]
		sidecar := ab.sidecar
		if sidecar == nil || sidecar.gen != cc.gen || sidecar.rows != cc.rows {
			sidecar = buildArraySidecar(table, ab.colPhys, ab.elemKind, cc.gen, cc.rows)
			if sidecar == nil {
				return false
			}
			ab.sidecar = sidecar
		}
		if sidecar.maskMode != ab.maskMode ||
			((ab.op == arrPredAnyEq || ab.op == arrPredAllNe) && sidecar.hasNullElem != nil && !ab.hasNullSlot) {
			if needsReplan != nil {
				*needsReplan = true
			}
			return false
		}
		codes, hasAbsent, hasNullElem, ok := resolveArrayQueryCodes(ab, sidecar, args)
		if !ok {
			return false
		}
		// JSON containment/overlap with null elements in the RHS needle delegates to QueryScan.
		if hasNullElem && (ab.op == arrPredContains || ab.op == arrPredOverlap) {
			return false
		}
		if sidecar.maskMode {
			bindArrayMaskInput(ab, sidecar, codes, hasAbsent, hasNullElem, in)
		} else {
			bindArrayBitmapInput(ab, sidecar, cc.rows, codes, hasAbsent, hasNullElem, in)
		}
		if ab.hasNullSlot {
			in.Cols[ab.nullElemSlot] = getSharedArrayZeroI64(cc.rows)
			setArrayColNulls(in, ab.nullElemSlot, sidecar.hasNullElem)
		}
	}
	return true
}

func (ps *durableStrProbeSet) matchesCached(strs []string) bool {
	if len(strs) != len(ps.cacheOffs)-1 {
		return false
	}
	for i, s := range strs {
		lo, hi := ps.cacheOffs[i], ps.cacheOffs[i+1]
		if int(hi-lo) != len(s) {
			return false
		}
		if len(s) > 0 && string(ps.cacheArena[lo:hi]) != s {
			return false
		}
	}
	return true
}

func (ps *durableStrProbeSet) rebuildFromStrings(strs []string) {
	total := 0
	for _, s := range strs {
		total += len(s)
	}
	if cap(ps.cacheArena) < total {
		ps.cacheArena = make([]byte, 0, total)
	}
	arena := ps.cacheArena[:0]
	if cap(ps.cacheOffs) < len(strs)+1 {
		ps.cacheOffs = make([]uint32, 0, len(strs)+1)
	}
	offs := ps.cacheOffs[:0]
	offs = append(offs, 0)
	for _, s := range strs {
		arena = append(arena, s...)
		offs = append(offs, uint32(len(arena)))
	}
	ps.cacheArena = arena
	ps.cacheOffs = offs
	exprjit.BuildStrProbeTableStringsInto(&ps.tbl, strs)
}

func bindDurableStrProbes(sets []durableStrProbeSet, args []any, in *exprjit.EvalInput) bool {
	for i := range sets {
		ps := &sets[i]
		if ps.argIdx >= 0 {
			if ps.argIdx >= len(args) || args[ps.argIdx] == nil {
				return false
			}
			var hasNull bool
			if !coerceArrayTextArg(args[ps.argIdx], &ps.tmpStrs, &hasNull) {
				return false
			}
			// Empty array and dynamic NULL elements fall back to QueryScan for exact PG 3VL.
			if len(ps.tmpStrs) == 0 || hasNull || len(ps.tmpStrs) > maxStrProbeLits {
				return false
			}
			if !ps.matchesCached(ps.tmpStrs) {
				ps.rebuildFromStrings(ps.tmpStrs)
			}
		}
		in.StrProbeTables[ps.slot] = ps.tbl
	}
	return true
}
