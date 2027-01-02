package query

import (
	"bytes"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (b *vcsdExprBuilder) lowerInTS(w *compiledPredicate, idx int) (int32, bool) {
	if b.cachedCols == nil || b.bytesMode == nil || idx < 0 || idx >= len(b.cachedCols) {
		return -1, false
	}
	var minV, maxV int64
	var isDate bool
	nonNullCount := 0
	hasNullLit := false
	for _, l := range w.lits {
		if l.kind == kindNull {
			hasNullLit = true
			continue
		}
		if l.kind != kindString {
			return -1, false
		}
		v, rowDate, ok := parseVCSDTemporalBytes(byteview.Bytes(l.sval))
		if !ok || (nonNullCount > 0 && rowDate != isDate) {
			return -1, false
		}
		if nonNullCount == 0 {
			isDate, minV, maxV = rowDate, v, v
		} else {
			minV, maxV = min(minV, v), max(maxV, v)
		}
		nonNullCount++
	}
	if nonNullCount == 0 {
		return -1, false
	}
	cn, okC := b.bindTSCol(idx, isDate)
	if !okC {
		return -1, false
	}
	if uint64(maxV)-uint64(minV) < 64 {
		var mask uint64
		for _, l := range w.lits {
			if l.kind == kindNull {
				continue
			}
			v, _, _ := parseVCSDTemporalBytes(byteview.Bytes(l.sval))
			mask |= 1 << (uint64(v) - uint64(minV))
		}
		node, ok := b.push(exprjit.InBitset64(cn, minV, mask))
		if !ok {
			return -1, false
		}
		return b.finishInWithNullLit(node, hasNullLit)
	}
	if nonNullCount <= 8 && !hasNullLit {
		acc := int32(-1)
		for _, l := range w.lits {
			v, _, _ := parseVCSDTemporalBytes(byteview.Bytes(l.sval))
			pn, okP := b.paramVal(false, v, 0)
			if !okP {
				return -1, false
			}
			eq, okE := b.push(exprjit.Binary(exprjit.OpEq, cn, pn))
			if !okE {
				return -1, false
			}
			if acc < 0 {
				acc = eq
			} else if acc, okE = b.push(exprjit.Binary(exprjit.OpOr, acc, eq)); !okE {
				return -1, false
			}
		}
		return acc, true
	}
	probeKeys, probeOcc, slot, ok := b.allocProbeBufs(nonNullCount)
	if !ok {
		return -1, false
	}
	mask := uint64(len(probeKeys) - 1)
	for _, l := range w.lits {
		if l.kind == kindNull {
			continue
		}
		v, _, _ := parseVCSDTemporalBytes(byteview.Bytes(l.sval))
		insertVCSDProbeKey(probeKeys, probeOcc, mask, v)
	}
	b.nProbe++
	b.in.ProbeSlotKeys[slot] = probeKeys
	b.in.ProbeSlotOccupied[slot] = probeOcc
	node, ok := b.push(exprjit.HashProbeSlotExists(uint8(slot), cn))
	if !ok {
		return -1, false
	}
	return b.finishInWithNullLit(node, hasNullLit)
}

const (
	vcsdMaxInHashLits = 16384
	vcsdMaxInHashCap  = vcsdMaxInHashLits * 2 // 32768 slots
)

func insertVCSDProbeKey(probeKeys []int64, probeOcc []uint64, mask uint64, k int64) {
	slot := exprjit.HashMix64(uint64(k)) & mask
	for {
		w := slot >> 6
		bit := uint64(1) << (slot & 63)
		if probeOcc[w]&bit == 0 {
			probeOcc[w] |= bit
			probeKeys[slot] = k
			return
		}
		if probeKeys[slot] == k {
			return
		}
		slot = (slot + 1) & mask
	}
}

func (b *vcsdExprBuilder) allocProbeBufs(nKeys int) (probeKeys []int64, probeOcc []uint64, slot int, ok bool) {
	if b.probeKeys == nil || b.probeOcc == nil || b.nProbe >= exprjit.MaxProbeTables || nKeys <= 0 || nKeys > vcsdMaxInHashLits {
		return nil, nil, -1, false
	}
	want := nKeys * 2
	capPow2 := 1
	for capPow2 < want {
		capPow2 <<= 1
	}
	if capPow2 > vcsdMaxInHashCap {
		return nil, nil, -1, false
	}
	occWords := (capPow2 + 63) >> 6
	slot = b.nProbe
	if cap(b.probeKeys[slot]) < capPow2 {
		b.probeKeys[slot] = make([]int64, capPow2)
	}
	if cap(b.probeOcc[slot]) < occWords {
		b.probeOcc[slot] = make([]uint64, occWords)
	}
	probeKeys = b.probeKeys[slot][:capPow2]
	probeOcc = b.probeOcc[slot][:occWords]
	clear(probeOcc)
	return probeKeys, probeOcc, slot, true
}

func (b *vcsdExprBuilder) finishInWithNullLit(probeNode int32, hasNullLit bool) (int32, bool) {
	if !hasNullLit {
		return probeNode, true
	}
	// SQL 3VL: x IN (non-null..., NULL) is TRUE on match, NULL otherwise.
	// Build a typed-NULL bool via OpEq(OpNullIf(1, 1), 1) so OpOr propagates
	// TRUE OR NULL = TRUE and FALSE/NULL OR NULL = NULL.
	c1, ok := b.push(exprjit.ConstI64(1))
	if !ok {
		return -1, false
	}
	nullI64, ok := b.push(exprjit.Binary(exprjit.OpNullIf, c1, c1))
	if !ok {
		return -1, false
	}
	nullBool, ok := b.push(exprjit.Binary(exprjit.OpEq, nullI64, c1))
	if !ok {
		return -1, false
	}
	return b.push(exprjit.Binary(exprjit.OpOr, probeNode, nullBool))
}

func (b *vcsdExprBuilder) lowerInI64OrDecimal(w *compiledPredicate, cn int32, t columnbatch.ColType) (int32, bool) {
	isDec := t == columnbatch.TypeDecimal
	var scale int8
	if isDec {
		var okS bool
		if scale, okS = b.colScale(slices.Index(b.slots[:b.nCols], b.valToBatch[w.col])); !okS {
			return -1, false
		}
	}
	var minV, maxV int64
	nonNullCount := 0
	hasNullLit := false
	for _, l := range w.lits {
		if l.kind == kindNull {
			hasNullLit = true
			continue
		}
		var v int64
		if isDec {
			var opE exprjit.Op
			var okD bool
			if v, opE, okD = decimalLitToScaledI64(l, scale, Eq); !okD || opE != exprjit.OpEq {
				return -1, false
			}
		} else {
			if l.kind != kindNumber || !l.isInt {
				return -1, false
			}
			v = l.ival
		}
		if nonNullCount == 0 || v < minV {
			minV = v
		}
		if nonNullCount == 0 || v > maxV {
			maxV = v
		}
		nonNullCount++
	}
	if nonNullCount == 0 {
		return -1, false
	}
	if uint64(maxV)-uint64(minV) < 64 {
		var mask uint64
		for _, l := range w.lits {
			if l.kind == kindNull {
				continue
			}
			v := l.ival
			if isDec {
				v, _, _ = decimalLitToScaledI64(l, scale, Eq)
			}
			mask |= 1 << (uint64(v) - uint64(minV))
		}
		node, ok := b.push(exprjit.InBitset64(cn, minV, mask))
		if !ok {
			return -1, false
		}
		return b.finishInWithNullLit(node, hasNullLit)
	}
	if nonNullCount <= 8 && !hasNullLit {
		acc := int32(-1)
		for _, l := range w.lits {
			eq, ok := b.lowerCmpLit(w.col, Eq, l)
			if !ok {
				return -1, false
			}
			if acc < 0 {
				acc = eq
			} else if acc, ok = b.push(exprjit.Binary(exprjit.OpOr, acc, eq)); !ok {
				return -1, false
			}
		}
		return acc, true
	}
	probeKeys, probeOcc, slot, ok := b.allocProbeBufs(nonNullCount)
	if !ok {
		return -1, false
	}
	mask := uint64(len(probeKeys) - 1)
	for _, l := range w.lits {
		if l.kind == kindNull {
			continue
		}
		v := l.ival
		if isDec {
			v, _, _ = decimalLitToScaledI64(l, scale, Eq)
		}
		insertVCSDProbeKey(probeKeys, probeOcc, mask, v)
	}
	b.nProbe++
	b.in.ProbeSlotKeys[slot] = probeKeys
	b.in.ProbeSlotOccupied[slot] = probeOcc
	node, ok := b.push(exprjit.HashProbeSlotExists(uint8(slot), cn))
	if !ok {
		return -1, false
	}
	return b.finishInWithNullLit(node, hasNullLit)
}

func (b *vcsdExprBuilder) lowerInStrHashProbe(w *compiledPredicate, idx int) (int32, bool) {
	if b.strProbes == nil || b.nStrProbe >= exprjit.MaxStrProbeTables || b.strColSlot == nil || idx >= len(b.strColSlot) {
		return -1, false
	}
	strSlot := b.strColSlot[idx]
	if strSlot < 0 || int(strSlot) >= exprjit.MaxStrViewCols {
		return -1, false
	}
	// Reserve tail spill slots MaxOps-3..MaxOps-1 when using StrView nodes.
	if len(b.nodes) >= exprjit.MaxOps-4 {
		return -1, false
	}
	hasNullLit := false
	nonNullCount := 0
	for _, l := range w.lits {
		if l.kind == kindNull {
			hasNullLit = true
			continue
		}
		if l.kind != kindString {
			return -1, false
		}
		nonNullCount++
	}
	if nonNullCount == 0 || nonNullCount > vcsdMaxStrProbeLits {
		return -1, false
	}
	slot := b.nStrProbe
	pc := &b.strProbes[slot]
	if !pc.matches(w.lits, nonNullCount) {
		pc.rebuild(w.lits, nonNullCount)
	}
	b.nStrProbe++
	b.in.StrProbeTables[slot] = pc.tbl
	b.usesStrView = true
	node, ok := b.push(exprjit.StrViewHashProbe(uint8(strSlot), slot))
	if !ok {
		return -1, false
	}
	return b.finishInWithNullLit(node, hasNullLit)
}

func (b *vcsdExprBuilder) lowerInBytes(w *compiledPredicate, idx int) (int32, bool) {
	if node, ok := b.lowerInTS(w, idx); ok {
		return node, true
	}
	if b.bytesMode != nil && b.bytesMode[idx] != vcsdBytesUnbound && b.bytesMode[idx] != vcsdBytesDict {
		return -1, false
	}
	dictOnly := b.bytesMode != nil && b.bytesMode[idx] == vcsdBytesDict
	if !dictOnly && len(w.lits) > 8 && b.cachedCols != nil && idx < len(b.cachedCols) && b.cachedCols[idx].hasNulls {
		return b.lowerInStrHashProbe(w, idx)
	}
	if b.cachedCols == nil || b.bitsets == nil || b.nBitset >= exprjit.MaxBitsets || idx >= len(b.cachedCols) {
		if dictOnly {
			return -1, false
		}
		return b.lowerInStrHashProbe(w, idx)
	}
	hasNullLit := false
	strStart := -1
	for i, l := range w.lits {
		if l.kind == kindNull {
			if strStart >= 0 {
				if dictOnly {
					return -1, false
				}
				return b.lowerInStrHashProbe(w, idx)
			}
			hasNullLit = true
			continue
		}
		if l.kind != kindString {
			return -1, false
		}
		if strStart < 0 {
			strStart = i
		}
	}
	if strStart < 0 {
		return -1, false
	}
	strLits := w.lits[strStart:]
	c := b.cachedCols[idx]
	codes, views, ok := c.ensureGroupDict()
	if !ok {
		if dictOnly {
			return -1, false
		}
		return b.lowerInStrHashProbe(w, idx)
	}
	words := (len(views) + 63) >> 6
	slot := b.nBitset
	if cap(b.bitsets[slot]) < words {
		b.bitsets[slot] = make([]uint64, words)
	}
	bs := b.bitsets[slot][:words]
	clear(bs)
	var inlineBuf [exprjit.StringView16MaxInline]byte
	for code, sv := range views {
		raw := vcsdStrViewBytes(sv, c.strArena, &inlineBuf)
		lo, hi := 0, len(strLits)
		found := false
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			d := bytes.Compare(byteview.Bytes(strLits[mid].sval), raw)
			if d < 0 {
				lo = mid + 1
			} else if d > 0 {
				hi = mid
			} else {
				found = true
				break
			}
		}
		if found {
			bs[code>>6] |= uint64(1) << uint(code&63)
		}
	}
	b.in.Cols[idx] = codes
	b.in.ColNoNullMask |= uint32(1) << uint(idx)
	if b.bytesMode != nil {
		b.bytesMode[idx] = vcsdBytesDict
	}
	codeNode := b.colNodeIdx[idx]
	if codeNode < 0 {
		var okC bool
		codeNode, okC = b.push(exprjit.ColRef(uint8(idx)))
		if !okC {
			return -1, false
		}
		b.colNodeIdx[idx] = codeNode
	}
	b.nBitset++
	b.in.Bitsets[slot] = bs
	b.in.BitsetSlotsBits[slot] = uint64(len(views))
	node, ok := b.push(exprjit.BitsetSlot(uint8(slot), codeNode))
	if !ok {
		return -1, false
	}
	return b.finishInWithNullLit(node, hasNullLit)
}

func (b *vcsdExprBuilder) lowerInPredicate(w *compiledPredicate) (int32, bool) {
	if len(w.lits) == 0 || w.col < 0 || w.col >= len(b.valToBatch) {
		return -1, false
	}
	idx := slices.Index(b.slots[:b.nCols], b.valToBatch[w.col])
	if idx < 0 {
		return -1, false
	}
	t := b.types[idx]
	if t == columnbatch.TypeBytes {
		return b.lowerInBytes(w, idx)
	}
	cn, _, ok := b.colRef(w.col)
	if !ok {
		return -1, false
	}
	if t == columnbatch.TypeInt64 || t == columnbatch.TypeDecimal {
		return b.lowerInI64OrDecimal(w, cn, t)
	}
	if len(w.lits) > 8 {
		return -1, false
	}
	acc := int32(-1)
	for _, l := range w.lits {
		eq, ok := b.lowerCmpLit(w.col, Eq, l)
		if !ok {
			return -1, false
		}
		if acc < 0 {
			acc = eq
		} else if acc, ok = b.push(exprjit.Binary(exprjit.OpOr, acc, eq)); !ok {
			return -1, false
		}
	}
	return acc, true
}
