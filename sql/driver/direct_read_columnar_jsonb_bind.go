package driver

import (
	"bytes"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibeexpr/jsonb"
)

func columnarJSONBCols(meta *tableMeta, cSchema *query.ColumnarSchema) []bool {
	if meta == nil || meta.Schema == nil || cSchema == nil || len(cSchema.Columns) == 0 {
		return nil
	}
	var out []bool
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		if len(f.Path) < 2 || f.Path[0] != '/' || !eqFoldASCII(f.SQLType, "JSONB") {
			continue
		}
		idx := cSchema.IndexOf(f.Path[1:])
		if idx < 0 || idx >= len(cSchema.Types) || cSchema.Types[idx] != columnbatch.TypeDynamic {
			continue
		}
		if out == nil {
			out = make([]bool, len(cSchema.Columns))
		}
		out[idx] = true
	}
	return out
}

func isASCIIIntString(s string) bool {
	if len(s) == 0 {
		return false
	}
	i := 0
	if s[0] == '-' || s[0] == '+' {
		if len(s) == 1 {
			return false
		}
		i = 1
	}
	for ; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func parsePGExactFloat64(txt string) (f float64, iv int64, isInt, ok bool) {
	if len(txt) == 0 {
		return 0, 0, false, false
	}
	i := 0
	if txt[i] == '+' || txt[i] == '-' {
		i++
		if i >= len(txt) {
			return 0, 0, false, false
		}
	}
	hasDot := false
	hasExp := false
	hasDigit := false
	sig := 0
	started := false
	for i < len(txt) {
		ch := txt[i]
		switch {
		case ch >= '0' && ch <= '9':
			hasDigit = true
			if ch != '0' {
				started = true
			}
			if started {
				sig++
			}
			i++
		case ch == '.' && !hasDot:
			hasDot = true
			i++
		case ch == 'e' || ch == 'E':
			if !hasDigit {
				return 0, 0, false, false
			}
			hasExp = true
			i++
			if i < len(txt) && (txt[i] == '+' || txt[i] == '-') {
				i++
			}
			expDigits := 0
			for i < len(txt) && txt[i] >= '0' && txt[i] <= '9' {
				expDigits++
				i++
			}
			if expDigits == 0 || i != len(txt) {
				return 0, 0, false, false
			}
		default:
			return 0, 0, false, false
		}
	}
	if !hasDigit || sig > 15 {
		return 0, 0, false, false
	}
	if !hasDot && !hasExp {
		if v, err := strconv.ParseInt(txt, 10, 64); err == nil {
			if absU64(v) > uint64(1)<<53 {
				return 0, 0, false, false
			}
			return float64(v), v, true, true
		}
		return 0, 0, false, false
	}
	fv, err := strconv.ParseFloat(txt, 64)
	if err != nil || math.IsNaN(fv) || math.IsInf(fv, 0) {
		return 0, 0, false, false
	}
	return fv, 0, false, true
}

func (b *durableWhereBuilder) isValidJSONBDynamicPhys(phys int) bool {
	return b.ext != nil && phys >= 0 && phys < len(b.ext.jsonbCols) && b.ext.jsonbCols[phys] &&
		phys < len(b.cSchema.Types) && b.cSchema.Types[phys] == columnbatch.TypeDynamic
}

func (b *durableWhereBuilder) jsonbColPhys(path *sqlast.PathExpr) (int, bool) {
	if path == nil || path.JSONStep || len(path.Segments) != 1 || path.Segments[0].IsIndex {
		return -1, false
	}
	phys := b.cSchema.IndexOf(path.Segments[0].Key)
	if !b.isValidJSONBDynamicPhys(phys) {
		return -1, false
	}
	return phys, true
}

func (b *durableWhereBuilder) jsonbExtractKey(path *sqlast.PathExpr, wantJSONStep bool) (phys int, key string, ok bool) {
	if path == nil || path.JSONStep != wantJSONStep || len(path.Segments) != 2 {
		return -1, "", false
	}
	if path.Segments[0].IsIndex || path.Segments[1].IsIndex {
		return -1, "", false
	}
	phys = b.cSchema.IndexOf(path.Segments[0].Key)
	if !b.isValidJSONBDynamicPhys(phys) {
		return -1, "", false
	}
	return phys, path.Segments[1].Key, true
}

func findJSONBMetaByExprCol(bounds []durableBoundNode, exprCol uint8) *jsonbBindMeta {
	for i := range bounds {
		if m := bounds[i].jsonb; m != nil && m.hasExprCol && m.exprCol == exprCol {
			return m
		}
	}
	return nil
}

func findJSONBMetaByStrCol(bounds []durableBoundNode, strCol uint8) *jsonbBindMeta {
	for i := range bounds {
		if m := bounds[i].jsonb; m != nil && m.hasStrCol && m.strCol == strCol {
			return m
		}
	}
	return nil
}

func (b *durableWhereBuilder) appendJSONBExprCol(phys int) (uint8, bool) {
	if len(b.exprPhys) >= exprjit.MaxCols {
		return 0, false
	}
	idx := len(b.exprPhys)
	for len(b.exprKinds) < idx {
		b.exprKinds = append(b.exprKinds, dColDefault)
	}
	b.exprPhys = append(b.exprPhys, phys)
	b.exprKinds = append(b.exprKinds, dColJSONB)
	if !slices.Contains(b.scanCols, phys) {
		b.scanCols = append(b.scanCols, phys)
	}
	return uint8(idx), true
}

func (b *durableWhereBuilder) bindJSONBExprCol(phys int, mode jsonbKeyMode, key string) (uint8, bool) {
	for i, p := range b.exprPhys {
		k := dColDefault
		if i < len(b.exprKinds) {
			k = b.exprKinds[i]
		}
		if p == phys && k == dColJSONB {
			if m := findJSONBMetaByExprCol(b.bounds, uint8(i)); m != nil && m.mode == mode && m.key == key && m.argIdx < 0 && len(m.needleRaw) == 0 {
				return uint8(i), true
			}
		}
	}
	idx, ok := b.appendJSONBExprCol(phys)
	if !ok {
		return 0, false
	}
	meta := &jsonbBindMeta{mode: mode, key: key, exprCol: idx, hasExprCol: true, argIdx: -1}
	if _, ok := b.pushBound(durableBoundNode{kind: dBoundJSONBMeta, jsonb: meta}); !ok {
		return 0, false
	}
	b.hasArith = true
	return idx, true
}

func (b *durableWhereBuilder) bindJSONBStrCol(phys int, key string, isRawStr bool) (uint8, bool) {
	for i, p := range b.strPhys {
		if p != phys {
			continue
		}
		if m := findJSONBMetaByStrCol(b.bounds, uint8(i)); m != nil && m.key == key && m.isRawStr == isRawStr {
			return uint8(i), true
		}
	}
	if len(b.strPhys) >= exprjit.MaxStrViewCols {
		return 0, false
	}
	idx := len(b.strPhys)
	b.strPhys = append(b.strPhys, phys)
	if !slices.Contains(b.scanCols, phys) {
		b.scanCols = append(b.scanCols, phys)
	}
	mode := jsonbModeStr
	if isRawStr {
		mode = jsonbModeStrRaw
	}
	meta := &jsonbBindMeta{mode: mode, key: key, strCol: uint8(idx), hasStrCol: true, isRawStr: isRawStr, argIdx: -1}
	if _, ok := b.pushBound(durableBoundNode{kind: dBoundJSONBMeta, jsonb: meta}); !ok {
		return 0, false
	}
	b.hasArith = true
	return uint8(idx), true
}

func (b *durableWhereBuilder) emitJSONBBitmapPred(phys int, meta *jsonbBindMeta) (int32, bool) {
	slot, ok := b.allocTopBitsetSlot()
	if !ok {
		return -1, false
	}
	idx, ok := b.appendJSONBExprCol(phys)
	if !ok {
		return -1, false
	}
	meta.mode = jsonbModeBitmap
	meta.exprCol = idx
	meta.hasExprCol = true
	meta.bitsetSlot = slot
	if _, ok := b.pushBound(durableBoundNode{kind: dBoundJSONBMeta, jsonb: meta}); !ok {
		return -1, false
	}
	b.hasArith = true
	rowIDNode, ok := b.push(exprjit.ColRef(idx))
	if !ok {
		return -1, false
	}
	return b.push(exprjit.BitsetSlot(slot, rowIDNode))
}

func (b *durableWhereBuilder) jsonbNode(phys int, mode jsonbKeyMode, key string) (int32, bool) {
	slot, ok := b.bindJSONBExprCol(phys, mode, key)
	if !ok {
		return -1, false
	}
	if mode == jsonbModeF64 {
		b.usesFloat = true
		return b.push(exprjit.F64ColRef(slot))
	}
	return b.push(exprjit.ColRef(slot))
}

// --- Runtime binding helpers called from direct_read_columnar_expr.go ---

func bindJSONBExprInputCol(
	cc *directColumnarCache, pos int, exprCol int, bounds []durableBoundNode, args []any, in *exprjit.EvalInput,
) (anyNulls bool, ok bool) {
	meta := findJSONBMetaByExprCol(bounds, uint8(exprCol))
	if meta == nil {
		return false, false
	}
	j, okJ := cc.cols[pos].ensureJSONB(cc.rows)
	if !okJ {
		return false, false
	}
	setRowNulls := func() bool {
		if len(j.rowNulls) > 0 {
			in.ColNulls[exprCol] = j.rowNulls
			return true
		}
		return false
	}
	switch meta.mode {
	case jsonbModeTag:
		tags, okT := j.ensureTags(j.getKeyData(meta.key))
		if !okT {
			return false, false
		}
		in.Cols[exprCol] = tags
		return setRowNulls(), true
	case jsonbModePresent:
		pres, okP := j.ensurePresent(j.getKeyData(meta.key))
		if !okP {
			return false, false
		}
		in.Cols[exprCol] = pres
		return setRowNulls(), true
	case jsonbModeI64:
		vals, nulls, okI := j.ensureI64(j.getKeyData(meta.key))
		if !okI {
			return false, false
		}
		in.Cols[exprCol] = vals
		in.ColNulls[exprCol] = nulls
		return true, true
	case jsonbModeF64:
		vals, nulls, okF := j.ensureF64(j.getKeyData(meta.key))
		if !okF {
			return false, false
		}
		in.F64Cols[exprCol] = vals
		in.ColNulls[exprCol] = nulls
		return true, true
	case jsonbModeBool:
		vals, nulls, okB := j.ensureBool(j.getKeyData(meta.key))
		if !okB {
			return false, false
		}
		in.Cols[exprCol] = vals
		in.ColNulls[exprCol] = nulls
		return true, true
	case jsonbModeStrPrefixBE:
		pfx, _, _, nulls, okP := j.ensureStrPrefixBE(j.getKeyData(meta.key))
		if !okP {
			return false, false
		}
		in.Cols[exprCol] = pfx
		in.ColNulls[exprCol] = nulls
		return true, true
	case jsonbModeBitmap:
		bits, okM := resolveJSONBBitmap(j, meta, args)
		if !okM {
			return false, false
		}
		in.Bitsets[meta.bitsetSlot] = bits
		in.BitsetSlotsBits[meta.bitsetSlot] = uint64(cc.rows)
		in.Cols[exprCol] = j.rowIDs[:cc.rows]
		return setRowNulls(), true
	default:
		return false, false
	}
}

func resolveJSONBBitmap(j *directJSONBCol, meta *jsonbBindMeta, args []any) ([]uint64, bool) {
	if meta.argIdx < 0 {
		return j.ensureContainsCached(meta.needleRaw), true
	}
	if meta.argIdx >= len(args) {
		return nil, false
	}
	raw, ok := coerceDurableStringArg(args[meta.argIdx], meta.dynArgBuf)
	if !ok {
		return nil, false
	}
	meta.dynArgBuf = raw
	if meta.dynOwner == j && bytes.Equal(meta.dynParam, raw) && len(meta.dynBits) > 0 {
		return meta.dynBits, true
	}
	meta.dynParam = append(meta.dynParam[:0], raw...)
	if meta.isExistsParam {
		// Dynamic attrs ? $1
		meta.dynBits = j.evalExistsBitmap(raw, meta.dynBits)
	} else {
		// Dynamic attrs @> $1
		var err error
		meta.dynNeedle, err = meta.dynEnc.Encode(meta.dynNeedle[:0], raw)
		if err != nil {
			return nil, false
		}
		meta.dynBits = j.evalContainsBitmap(jsonb.Value(meta.dynNeedle), meta.dynBits)
	}
	meta.dynOwner = j
	return meta.dynBits, true
}

func bindJSONBStrViewCol(
	cc *directColumnarCache, pos int, bounds []durableBoundNode, strCol int,
) (views []exprjit.StringView16, arena []byte, nulls []uint64, allASCII, isJSONB, ok bool) {
	meta := findJSONBMetaByStrCol(bounds, uint8(strCol))
	if meta == nil {
		return nil, nil, nil, false, false, false
	}
	j, okJ := cc.cols[pos].ensureJSONB(cc.rows)
	if !okJ {
		return nil, nil, nil, false, true, false
	}
	kd := j.getKeyData(meta.key)
	views, arena, nulls, allASCII, ok = j.ensureStrViews(kd, meta.isRawStr)
	return views, arena, nulls, allASCII, true, ok
}
