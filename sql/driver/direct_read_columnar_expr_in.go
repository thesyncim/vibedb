package driver

import (
	"strconv"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	exprjit "github.com/thesyncim/vibeexpr"
)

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
