package storeio

import (
	"bytes"
	"math/bits"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// LeafAggOp identifies a zero-materialization compressed-domain aggregate.
type LeafAggOp uint8

const (
	LeafAggCountStar LeafAggOp = iota
	LeafAggCount
	LeafAggSumInt
	LeafAggMinInt
	LeafAggMaxInt
	LeafAggSumDecimal
	LeafAggMinDecimal
	LeafAggMaxDecimal
)

// LeafAggSpec describes one aggregate evaluated directly over surviving rows of
// a CompactPrimaryStripeView without materializing output rows.
type LeafAggSpec struct {
	Op    LeafAggOp
	Key   []byte
	Scale uint8 // target scale for Decimal aggregates (0..18)
}

// LeafAggAcc accumulates one aggregate result across one or more leaves.
// Callers must zero-initialize acc before starting a query.
type LeafAggAcc struct {
	Count    int64
	HasValue bool
	IntVal   int64
	Scale    uint8
}

// WithTableDict returns a shallow copy of v bound to dict so callers holding an
// external TableDict can drive ExecuteLateMat and ExecuteLateMatAgg over
// VTD1/VFD1/VFC1 stripes.
func (v *CompactPrimaryStripeView) WithTableDict(dict *TableDict) CompactPrimaryStripeView {
	if v == nil {
		return CompactPrimaryStripeView{}
	}
	out := *v
	out.dict = dict
	return out
}

const maxLeafAggs = 32

type leafAggBinding struct {
	col     int // >=0: hole/union col, -1: absent, -2: constant (stored in constBuf[off:off+ln])
	always  bool
	varIdx  int
	stream  compactStreamView
	constOf int32
	constLn int32
}

// ExecuteLateMatAgg evaluates query over v in compressed space and accumulates
// specs into acc with zero row materialization and zero heap allocations warm.
// Returns (matched, supported, err). If supported is false (e.g., overflow rows,
// non-numeric values in numeric aggregates, int64 sum overflow, or decimal
// scale mismatch), callers must fall back to generic execution; acc is only
// modified when supported is true (caller should snapshot acc across multi-leaf
// scans if atomic fallback is needed).
func (v *CompactPrimaryStripeView) ExecuteLateMatAgg(
	query *LeafQuery,
	specs []LeafAggSpec,
	acc []LeafAggAcc,
	sc *LateMatScratch,
) (matched int, supported bool, err error) {
	if v == nil || sc == nil || len(specs) != len(acc) || len(specs) > maxLeafAggs {
		return 0, false, nil
	}
	sc.SkippedByTemplate = false
	sc.ShortCircuited = false
	sc.vccRefValid = false
	sc.vccRefCount = 0
	if query != nil && (len(query.Preds) > len(sc.predCols) || len(query.OrPreds) > len(sc.orCols)) {
		return 0, false, nil
	}
	if v.rows == 0 {
		return 0, true, nil
	}
	if len(v.overflow) != 0 {
		return 0, false, nil
	}
	if len(specs) == 0 {
		return 0, true, nil
	}

	// Step 1: O(1) template/static key-presence short-circuit.
	var preds, orPreds []LeafPredicate
	if query != nil {
		preds = query.Preds
		orPreds = query.OrPreds
	}
	for i := range preds {
		p := &preds[i]
		if !p.Negate && p.Op.requiresPresence() && !leafStaticMayHaveKey(v, p.Key) {
			sc.SkippedByTemplate = true
			return 0, true, nil
		}
	}
	if len(orPreds) > 0 {
		anyPossible := false
		for i := range orPreds {
			p := &orPreds[i]
			if p.Negate || !p.Op.requiresPresence() || leafStaticMayHaveKey(v, p.Key) {
				anyPossible = true
				break
			}
		}
		if !anyPossible {
			sc.SkippedByTemplate = true
			return 0, true, nil
		}
	}

	var saved [maxLeafAggs]LeafAggAcc
	copy(saved[:len(acc)], acc)
	var bindings [maxLeafAggs]leafAggBinding

	restore := func() {
		copy(acc, saved[:len(acc)])
	}

	// Fast single-shape standard leaf.
	if !v.hasUnion && v.shapeCount == 1 {
		m, ok := v.execLateMatAggStandard(preds, orPreds, specs, acc, sc)
		if !ok {
			restore()
			return 0, false, nil
		}
		return m, true, nil
	}
	// Fast single-shape union leaf.
	if v.hasUnion && v.shapeCount == 1 {
		m, ok := v.execLateMatAggUnion(preds, orPreds, specs, acc, bindings[:len(specs)], sc)
		if !ok {
			restore()
			return 0, false, nil
		}
		return m, true, nil
	}
	// Multi-shape fallback.
	m, ok := v.execLateMatAggMultiShape(preds, orPreds, specs, acc, sc)
	if !ok {
		restore()
		return 0, false, nil
	}
	return m, true, nil
}

func aggKeyListSig(preds []LeafPredicate) uint64 {
	var h uint64 = 14695981039346656037
	h = (h ^ uint64(len(preds))) * 1099511628211
	for i := range preds {
		for _, b := range preds[i].Key {
			h = (h ^ uint64(b)) * 1099511628211
		}
		h = (h ^ 0xff) * 1099511628211
	}
	return h
}

func aggSpecListSig(specs []LeafAggSpec) uint64 {
	var h uint64 = 14695981039346656037
	h = (h ^ uint64(len(specs))) * 1099511628211
	for i := range specs {
		h = (h ^ uint64(specs[i].Op)) * 1099511628211
		for _, b := range specs[i].Key {
			h = (h ^ uint64(b)) * 1099511628211
		}
		h = (h ^ 0xff) * 1099511628211
	}
	return h
}

func resolveStandardAggHolesCached(
	entry compactPrimaryShapeView,
	preds, orPreds []LeafPredicate,
	specs []LeafAggSpec,
	sc *LateMatScratch,
) bool {
	pSig := aggKeyListSig(preds)
	oSig := aggKeyListSig(orPreds)
	aSig := aggSpecListSig(specs)
	if sc.tplHasCache &&
		sc.tplPredSig == pSig && sc.tplOrSig == oSig && sc.tplAggSig == aSig &&
		bytes.Equal(sc.tplStatic, entry.template.static) &&
		bytes.Equal(sc.tplEnds, entry.template.ends) {
		return !sc.tplHasNested
	}
	sc.tplStatic = append(sc.tplStatic[:0], entry.template.static...)
	sc.tplEnds = append(sc.tplEnds[:0], entry.template.ends...)
	sc.tplPredSig = pSig
	sc.tplOrSig = oSig
	sc.tplAggSig = aSig
	sc.tplHasCache = true
	sc.tplHasNested = false
	sc.tplConstBuf = sc.tplConstBuf[:0]

	var skel [4096]byte
	var tape [512]vibejson.IndexEntry
	src, index, ok := compactProjectionTemplateIndex(entry.template, skel[:], tape[:])
	if !ok || len(index.Entries) == 0 || index.Entries[0].Kind() != document.Object {
		sc.tplHasNested = true
		return false
	}
	for i := range preds {
		sc.tplPredHoles[i] = -1
	}
	for i := range orPreds {
		sc.tplOrHoles[i] = -1
	}
	for a := range specs {
		sc.tplAggHoles[a] = -1
	}
	entries := index.Entries
	child, hole := 1, 0
	for range int(entries[0].Count()) {
		value := child + 1
		if value >= len(entries) || entries[child].Flags()&document.TapeFlagKey == 0 {
			sc.tplHasNested = true
			return false
		}
		key, ok := compactProjectionKeyBytes(src, &entries[child], sc.unqBuf[:0])
		if !ok {
			sc.tplHasNested = true
			return false
		}
		holes, ok := compactProjectionSubtreeHoles(entries, value)
		if !ok {
			sc.tplHasNested = true
			return false
		}
		switch {
		case holes == 0:
			rawConst := src[entries[value].Start:entries[value].End]
			var off int32
			copied := false
			copyConst := func() int32 {
				if !copied {
					off = int32(len(sc.tplConstBuf))
					sc.tplConstBuf = append(sc.tplConstBuf, rawConst...)
					copied = true
				}
				return off
			}
			for i := range preds {
				if bytes.Equal(key, preds[i].Key) {
					sc.tplPredHoles[i] = -2
					sc.tplConstOff[64+i] = copyConst()
					sc.tplConstLen[64+i] = int32(len(rawConst))
				}
			}
			for i := range orPreds {
				if bytes.Equal(key, orPreds[i].Key) {
					sc.tplOrHoles[i] = -2
					sc.tplConstOff[96+i] = copyConst()
					sc.tplConstLen[96+i] = int32(len(rawConst))
				}
			}
			for a := range specs {
				if specs[a].Op != LeafAggCountStar && bytes.Equal(key, specs[a].Key) {
					sc.tplAggHoles[a] = -2
					sc.tplConstOff[a] = copyConst()
					sc.tplConstLen[a] = int32(len(rawConst))
				}
			}
		case holes == 1:
			for i := range preds {
				if bytes.Equal(key, preds[i].Key) {
					sc.tplPredHoles[i] = hole
				}
			}
			for i := range orPreds {
				if bytes.Equal(key, orPreds[i].Key) {
					sc.tplOrHoles[i] = hole
				}
			}
			for a := range specs {
				if specs[a].Op != LeafAggCountStar && bytes.Equal(key, specs[a].Key) {
					sc.tplAggHoles[a] = hole
				}
			}
		default:
			for i := range preds {
				if bytes.Equal(key, preds[i].Key) {
					sc.tplHasNested = true
					return false
				}
			}
			for i := range orPreds {
				if bytes.Equal(key, orPreds[i].Key) {
					sc.tplHasNested = true
					return false
				}
			}
			for a := range specs {
				if specs[a].Op != LeafAggCountStar && bytes.Equal(key, specs[a].Key) {
					sc.tplHasNested = true
					return false
				}
			}
		}
		hole += holes
		step := int(entries[value].Next)
		if step <= 0 || step > len(entries)-value {
			sc.tplHasNested = true
			return false
		}
		child = value + step
	}
	return true
}

func (v *CompactPrimaryStripeView) execLateMatAggStandard(
	preds, orPreds []LeafPredicate,
	specs []LeafAggSpec,
	acc []LeafAggAcc,
	sc *LateMatScratch,
) (int, bool) {
	entry, ok := v.shapeEntry(0)
	if !ok {
		return 0, false
	}
	if vcc1HasFlag(v) {
		if !loadVCC1RefStreams(entry, v.rows, &sc.vccRefs, &sc.vccRefCount) {
			return 0, false
		}
		sc.vccRefValid = true
	}
	if !resolveStandardAggHolesCached(entry, preds, orPreds, specs, sc) {
		return 0, false
	}
	for i := range preds {
		p := &preds[i]
		if !p.Negate && p.Op.requiresPresence() && sc.tplPredHoles[i] == -1 {
			sc.SkippedByTemplate = true
			return 0, true
		}
	}
	costOrderPreds(preds, sc.order[:len(preds)])

	// Open predicate/aggregate streams lazily ONLY as needed!
	var predOpened uint32
	var orOpened uint32
	var aggOpened uint32
	var aggStreams [maxLeafAggs]compactStreamView

	// Fast full-leaf path when there are no predicates: skip chunking & bitmasks
	// and fuse aggregates sharing the same hole into one SIMD/vectorized pass.
	if len(preds) == 0 && len(orPreds) == 0 {
		var doneAgg uint32
		for a := range specs {
			bit := uint32(1) << uint(a)
			if doneAgg&bit != 0 {
				continue
			}
			sp := &specs[a]
			if sp.Op == LeafAggCountStar {
				acc[a].Count += int64(v.rows)
				doneAgg |= bit
				continue
			}
			hole := sc.tplAggHoles[a]
			if hole == -1 {
				doneAgg |= bit
				continue
			}
			if hole == -2 {
				off, ln := sc.tplConstOff[a], sc.tplConstLen[a]
				if !aggConstantValue(sp, sc.tplConstBuf[off:off+ln], v.rows, &acc[a]) {
					return 0, false
				}
				doneAgg |= bit
				continue
			}
			if aggOpened&bit == 0 {
				s, ok := compactProjectionStreamAt(entry, hole, entry.rows)
				if !ok {
					return 0, false
				}
				aggStreams[a] = s
				aggOpened |= bit
			}
			groupMask := bit
			for b := a + 1; b < len(specs); b++ {
				if specs[b].Op != LeafAggCountStar && sc.tplAggHoles[b] == hole {
					groupMask |= uint32(1) << uint(b)
				}
			}
			if !aggStreamGroupOnRange(&aggStreams[a], specs, acc, a, groupMask, 0, v.rows, v.rows, true, sc) {
				return 0, false
			}
			doneAgg |= groupMask
		}
		return v.rows, true
	}

	// Fused single-pass predicate + aggregate on a single bare FOR column
	// (eliminates mask materialization and second column scan).
	if len(preds) == 1 && len(orPreds) == 0 {
		p := &preds[0]
		pHole := sc.tplPredHoles[0]
		if !p.Negate && (p.Op == LeafPredEqInt || p.Op == LeafPredRangeInt) && pHole >= 0 {
			allSameOrTrivial := true
			var groupMask uint32
			for a := range specs {
				if specs[a].Op == LeafAggCountStar {
					continue
				}
				ah := sc.tplAggHoles[a]
				if ah == -1 || ah == -2 {
					continue
				}
				if ah == pHole && (specs[a].Op == LeafAggCount || specs[a].Op == LeafAggSumInt || specs[a].Op == LeafAggMinInt || specs[a].Op == LeafAggMaxInt) {
					groupMask |= uint32(1) << uint(a)
					continue
				}
				allSameOrTrivial = false
				break
			}
			if allSameOrTrivial && groupMask != 0 {
				s, ok := compactProjectionStreamAt(entry, pHole, entry.rows)
				if !ok {
					return 0, false
				}
				if s.kind == compactStreamFOR && s.dictCount == 0 && len(s.dictDir) == 0 && len(s.dictData) == 0 && s.validIntegerFORData() {
					surv, handled, ok := fusedFORPredAgg(&s, p, specs, acc, groupMask)
					if handled {
						if !ok {
							return 0, false
						}
						for a := range specs {
							if specs[a].Op == LeafAggCountStar {
								acc[a].Count += int64(surv)
							} else if sc.tplAggHoles[a] == -2 {
								off, ln := sc.tplConstOff[a], sc.tplConstLen[a]
								if !aggConstantValue(&specs[a], sc.tplConstBuf[off:off+ln], surv, &acc[a]) {
									return 0, false
								}
							}
						}
						return surv, true
					}
				}
			}
		}
	}

	matched := 0
	for base := 0; base < v.rows; base += 256 {
		chunkRows := min(256, v.rows-base)
		var mask leafSelMask
		mask.setAll(chunkRows)

		for _, pi := range sc.order[:len(preds)] {
			p := &preds[pi]
			hole := sc.tplPredHoles[pi]
			if hole == -1 {
				var pm leafSelMask
				evalMissingPredicate(p, chunkRows, &pm)
				mask.andWith(&pm)
			} else if hole == -2 {
				off, ln := sc.tplConstOff[64+pi], sc.tplConstLen[64+pi]
				if !evalPredicateOnValue(p, sc.tplConstBuf[off:off+ln], true) {
					mask.clear(chunkRows)
				}
			} else {
				bit := uint32(1) << uint(pi)
				if predOpened&bit == 0 {
					s, ok := compactProjectionStreamAt(entry, hole, entry.rows)
					if !ok {
						return 0, false
					}
					sc.predStream[pi] = s
					predOpened |= bit
				}
				v.evalStreamPredicateOnChunk(&sc.predStream[pi], p, base, chunkRows, &mask, sc)
			}
			if mask.isZero() {
				sc.ShortCircuited = true
				break
			}
		}
		if mask.isZero() {
			continue
		}
		if len(orPreds) > 0 {
			var orMask leafSelMask
			orMask.clear(chunkRows)
			for oi := range orPreds {
				p := &orPreds[oi]
				rem := mask
				rem.words[0] &^= orMask.words[0]
				rem.words[1] &^= orMask.words[1]
				rem.words[2] &^= orMask.words[2]
				rem.words[3] &^= orMask.words[3]
				if rem.isZero() {
					break
				}
				hole := sc.tplOrHoles[oi]
				if hole == -1 {
					var pm leafSelMask
					evalMissingPredicate(p, chunkRows, &pm)
					rem.andWith(&pm)
				} else if hole == -2 {
					off, ln := sc.tplConstOff[96+oi], sc.tplConstLen[96+oi]
					if !evalPredicateOnValue(p, sc.tplConstBuf[off:off+ln], true) {
						rem.clear(chunkRows)
					}
				} else {
					bit := uint32(1) << uint(oi)
					if orOpened&bit == 0 {
						s, ok := compactProjectionStreamAt(entry, hole, entry.rows)
						if !ok {
							return 0, false
						}
						sc.orStream[oi] = s
						orOpened |= bit
					}
					v.evalStreamPredicateOnChunk(&sc.orStream[oi], p, base, chunkRows, &rem, sc)
				}
				orMask.orWith(&rem)
			}
			mask.andWith(&orMask)
			if mask.isZero() {
				sc.ShortCircuited = true
				continue
			}
		}

		surv := mask.count()
		matched += surv
		fullChunk := surv == chunkRows
		fullLeaf := base == 0 && chunkRows == v.rows && fullChunk

		var doneAgg uint32
		for a := range specs {
			bit := uint32(1) << uint(a)
			if doneAgg&bit != 0 {
				continue
			}
			sp := &specs[a]
			if sp.Op == LeafAggCountStar {
				acc[a].Count += int64(surv)
				doneAgg |= bit
				continue
			}
			hole := sc.tplAggHoles[a]
			if hole == -1 {
				doneAgg |= bit
				continue
			}
			if hole == -2 {
				off, ln := sc.tplConstOff[a], sc.tplConstLen[a]
				if !aggConstantValue(sp, sc.tplConstBuf[off:off+ln], surv, &acc[a]) {
					return 0, false
				}
				doneAgg |= bit
				continue
			}
			if aggOpened&bit == 0 {
				s, ok := compactProjectionStreamAt(entry, hole, entry.rows)
				if !ok {
					return 0, false
				}
				aggStreams[a] = s
				aggOpened |= bit
			}
			groupMask := bit
			for b := a + 1; b < len(specs); b++ {
				if specs[b].Op != LeafAggCountStar && sc.tplAggHoles[b] == hole {
					groupMask |= uint32(1) << uint(b)
				}
			}
			if fullChunk {
				if !aggStreamGroupOnRange(&aggStreams[a], specs, acc, a, groupMask, base, chunkRows, surv, fullLeaf, sc) {
					return 0, false
				}
			} else if !aggStreamGroupOnChunk(&aggStreams[a], specs, acc, a, groupMask, base, chunkRows, &mask, surv, sc) {
				return 0, false
			}
			doneAgg |= groupMask
		}
	}
	return matched, true
}

func (v *CompactPrimaryStripeView) execLateMatAggUnion(
	preds, orPreds []LeafPredicate,
	specs []LeafAggSpec,
	acc []LeafAggAcc,
	bindings []leafAggBinding,
	sc *LateMatScratch,
) (int, bool) {
	u, ok := v.unionShapeEntry(0)
	if !ok {
		return 0, false
	}
	for i := range preds {
		col, always, varIdx, st, kv, ok := resolveUnionKey(&u, v.dict, preds[i].Key, sc.unqBuf[:0])
		if !ok {
			return 0, false
		}
		if kv {
			return v.execLateMatAggMultiShape(preds, orPreds, specs, acc, sc)
		}
		sc.predCols[i] = col
		sc.predAlways[i] = always
		sc.predVarIdx[i] = varIdx
		sc.predStream[i] = st
	}
	for i := range orPreds {
		col, always, varIdx, st, kv, ok := resolveUnionKey(&u, v.dict, orPreds[i].Key, sc.unqBuf[:0])
		if !ok {
			return 0, false
		}
		if kv {
			return v.execLateMatAggMultiShape(preds, orPreds, specs, acc, sc)
		}
		sc.orCols[i] = col
		sc.orAlways[i] = always
		sc.orVarIdx[i] = varIdx
		sc.orStream[i] = st
	}
	for a := range specs {
		if specs[a].Op == LeafAggCountStar {
			bindings[a] = leafAggBinding{col: -1}
			continue
		}
		col, always, varIdx, st, kv, ok := resolveUnionKey(&u, v.dict, specs[a].Key, sc.unqBuf[:0])
		if !ok {
			return 0, false
		}
		if kv {
			return v.execLateMatAggMultiShape(preds, orPreds, specs, acc, sc)
		}
		bindings[a] = leafAggBinding{col: col, always: always, varIdx: varIdx, stream: st}
	}
	for i := range preds {
		p := &preds[i]
		if !p.Negate && p.Op.requiresPresence() && sc.predCols[i] == -1 {
			sc.SkippedByTemplate = true
			return 0, true
		}
	}
	costOrderPreds(preds, sc.order[:len(preds)])

	matched := 0
	for base := 0; base < u.rows; base += 256 {
		chunkRows := min(256, u.rows-base)
		var mask leafSelMask
		mask.setAll(chunkRows)

		for _, pi := range sc.order[:len(preds)] {
			p := &preds[pi]
			if sc.predCols[pi] < 0 {
				var pm leafSelMask
				evalMissingPredicate(p, chunkRows, &pm)
				mask.andWith(&pm)
			} else {
				v.evalUnionStreamPredicateOnChunk(&u, &sc.predStream[pi], sc.predAlways[pi], sc.predVarIdx[pi], p, base, chunkRows, &mask, sc)
			}
			if mask.isZero() {
				sc.ShortCircuited = true
				break
			}
		}
		if mask.isZero() {
			continue
		}
		if len(orPreds) > 0 {
			var orMask leafSelMask
			orMask.clear(chunkRows)
			for oi := range orPreds {
				p := &orPreds[oi]
				rem := mask
				rem.words[0] &^= orMask.words[0]
				rem.words[1] &^= orMask.words[1]
				rem.words[2] &^= orMask.words[2]
				rem.words[3] &^= orMask.words[3]
				if rem.isZero() {
					break
				}
				if sc.orCols[oi] < 0 {
					var pm leafSelMask
					evalMissingPredicate(p, chunkRows, &pm)
					rem.andWith(&pm)
				} else {
					v.evalUnionStreamPredicateOnChunk(&u, &sc.orStream[oi], sc.orAlways[oi], sc.orVarIdx[oi], p, base, chunkRows, &rem, sc)
				}
				orMask.orWith(&rem)
			}
			mask.andWith(&orMask)
			if mask.isZero() {
				sc.ShortCircuited = true
				continue
			}
		}

		surv := mask.count()
		matched += surv
		fullLeaf := base == 0 && chunkRows == u.rows && surv == u.rows

		for a := range specs {
			sp := &specs[a]
			b := &bindings[a]
			if sp.Op == LeafAggCountStar {
				acc[a].Count += int64(surv)
				continue
			}
			if b.col < 0 {
				continue
			}
			if b.always {
				if !aggStreamOnChunk(&b.stream, sp, base, chunkRows, &mask, surv, fullLeaf, &acc[a], sc) {
					return 0, false
				}
				continue
			}
			aw := mask.activeWords()
			for wi := range aw {
				w := mask.words[wi]
				for w != 0 {
					bit := bits.TrailingZeros64(w)
					w &= w - 1
					row := base + wi*64 + bit
					rm := u.rowMask(row)
					if !u.bitAt(rm, b.varIdx) {
						continue
					}
					ord := u.denseOrdinal(row, b.varIdx)
					if !aggStreamRow(&b.stream, sp, ord, &acc[a], sc) {
						return 0, false
					}
				}
			}
		}
	}
	return matched, true
}

func (v *CompactPrimaryStripeView) execLateMatAggMultiShape(
	preds, orPreds []LeafPredicate,
	specs []LeafAggSpec,
	acc []LeafAggAcc,
	sc *LateMatScratch,
) (int, bool) {
	costOrderPreds(preds, sc.order[:len(preds)])
	matched := 0
	for row := range v.rows {
		okRow := true
		for _, pi := range sc.order[:len(preds)] {
			val, present, supported := v.readRowField(row, preds[pi].Key, sc)
			if !supported {
				return 0, false
			}
			if !evalPredicateOnValue(&preds[pi], val, present) {
				okRow = false
				break
			}
		}
		if !okRow {
			continue
		}
		if len(orPreds) > 0 {
			orHit := false
			for oi := range orPreds {
				val, present, supported := v.readRowField(row, orPreds[oi].Key, sc)
				if !supported {
					return 0, false
				}
				if evalPredicateOnValue(&orPreds[oi], val, present) {
					orHit = true
					break
				}
			}
			if !orHit {
				continue
			}
		}
		matched++
		for a := range specs {
			sp := &specs[a]
			if sp.Op == LeafAggCountStar {
				acc[a].Count++
				continue
			}
			val, present, supported := v.readRowField(row, sp.Key, sc)
			if !supported {
				return 0, false
			}
			if !present {
				continue
			}
			if !aggRawValue(sp, val, &acc[a]) {
				return 0, false
			}
		}
	}
	return matched, true
}
