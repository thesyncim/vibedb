package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/columnbatch"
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

func resolveStandardAggQuery(
	entry compactPrimaryShapeView,
	preds, orPreds []LeafPredicate,
	specs []LeafAggSpec,
	bindings []leafAggBinding,
	sc *LateMatScratch,
) bool {
	var skel [4096]byte
	var tape [512]vibejson.IndexEntry
	src, index, ok := compactProjectionTemplateIndex(entry.template, skel[:], tape[:])
	if !ok || len(index.Entries) == 0 || index.Entries[0].Kind() != document.Object {
		return false
	}
	sc.constBuf = sc.constBuf[:0]
	for i := range preds {
		sc.predCols[i] = -1
	}
	for i := range orPreds {
		sc.orCols[i] = -1
	}
	for a := range specs {
		bindings[a] = leafAggBinding{col: -1}
	}
	entries := index.Entries
	child, hole := 1, 0
	for range int(entries[0].Count()) {
		value := child + 1
		if value >= len(entries) || entries[child].Flags()&document.TapeFlagKey == 0 {
			return false
		}
		key, ok := compactProjectionKeyBytes(src, &entries[child], sc.unqBuf[:0])
		if !ok {
			return false
		}
		holes, ok := compactProjectionSubtreeHoles(entries, value)
		if !ok {
			return false
		}
		switch {
		case holes == 0:
			rawConst := src[entries[value].Start:entries[value].End]
			var off int32
			copied := false
			copyConst := func() int32 {
				if !copied {
					off = int32(len(sc.constBuf))
					sc.constBuf = append(sc.constBuf, rawConst...)
					copied = true
				}
				return off
			}
			for i := range preds {
				if bytes.Equal(key, preds[i].Key) {
					sc.predCols[i] = -2
					sc.constOff[64+i] = copyConst()
					sc.constLen[64+i] = int32(len(rawConst))
				}
			}
			for i := range orPreds {
				if bytes.Equal(key, orPreds[i].Key) {
					sc.orCols[i] = -2
					sc.constOff[96+i] = copyConst()
					sc.constLen[96+i] = int32(len(rawConst))
				}
			}
			for a := range specs {
				if specs[a].Op != LeafAggCountStar && bytes.Equal(key, specs[a].Key) {
					bindings[a] = leafAggBinding{col: -2, constOf: copyConst(), constLn: int32(len(rawConst))}
				}
			}
		case holes == 1:
			var st compactStreamView
			loaded := false
			ensureStream := func() bool {
				if loaded {
					return true
				}
				s, ok := compactProjectionStreamAt(entry, hole, entry.rows)
				if !ok {
					return false
				}
				st = s
				loaded = true
				return true
			}
			for i := range preds {
				if bytes.Equal(key, preds[i].Key) {
					if !ensureStream() {
						return false
					}
					sc.predCols[i] = hole
					sc.predStream[i] = st
				}
			}
			for i := range orPreds {
				if bytes.Equal(key, orPreds[i].Key) {
					if !ensureStream() {
						return false
					}
					sc.orCols[i] = hole
					sc.orStream[i] = st
				}
			}
			for a := range specs {
				if specs[a].Op != LeafAggCountStar && bytes.Equal(key, specs[a].Key) {
					if !ensureStream() {
						return false
					}
					bindings[a] = leafAggBinding{col: hole, stream: st}
				}
			}
		default:
			for i := range preds {
				if bytes.Equal(key, preds[i].Key) {
					return false
				}
			}
			for i := range orPreds {
				if bytes.Equal(key, orPreds[i].Key) {
					return false
				}
			}
			for a := range specs {
				if specs[a].Op != LeafAggCountStar && bytes.Equal(key, specs[a].Key) {
					return false
				}
			}
		}
		hole += holes
		step := int(entries[value].Next)
		if step <= 0 || step > len(entries)-value {
			return false
		}
		child = value + step
	}
	return true
}

func checkedAddInt64(a, b int64) (int64, bool) {
	c := a + b
	if (c^a)&(c^b) < 0 {
		return 0, false
	}
	return c, true
}

func checkedMulAddInt64(acc, val int64, count int) (int64, bool) {
	if count == 0 || val == 0 {
		return acc, true
	}
	hi, lo := bits.Mul64(uint64(val), uint64(count))
	// Signed check via sign-extended high word.
	sign := uint64(0)
	if val < 0 {
		sign = ^uint64(0)
		// unsigned Mul64 gave (val + 2^64) * count = val*count + count*2^64
		hi -= uint64(count)
	}
	if hi != sign || (val < 0 && lo < uint64(1<<63)) || (val >= 0 && lo >= uint64(1<<63)) {
		return 0, false
	}
	return checkedAddInt64(acc, int64(lo))
}

func aggAddInt(acc *LeafAggAcc, val int64, op LeafAggOp) bool {
	switch op {
	case LeafAggCount:
		acc.Count++
		return true
	case LeafAggSumInt, LeafAggSumDecimal:
		if !acc.HasValue {
			acc.HasValue = true
			acc.IntVal = val
			return true
		}
		sum, ok := checkedAddInt64(acc.IntVal, val)
		if !ok {
			return false
		}
		acc.IntVal = sum
		return true
	case LeafAggMinInt, LeafAggMinDecimal:
		if !acc.HasValue || val < acc.IntVal {
			acc.HasValue = true
			acc.IntVal = val
		}
		return true
	case LeafAggMaxInt, LeafAggMaxDecimal:
		if !acc.HasValue || val > acc.IntVal {
			acc.HasValue = true
			acc.IntVal = val
		}
		return true
	default:
		return false
	}
}

func aggConstantValue(sp *LeafAggSpec, raw []byte, count int, acc *LeafAggAcc) bool {
	if count == 0 || bytes.Equal(raw, []byte("null")) {
		return true
	}
	switch sp.Op {
	case LeafAggCount:
		acc.Count += int64(count)
		return true
	case LeafAggSumInt:
		iv, ok := CanonicalIntValue(raw)
		if !ok {
			return false
		}
		cur := int64(0)
		if acc.HasValue {
			cur = acc.IntVal
		}
		sum, ok := checkedMulAddInt64(cur, iv, count)
		if !ok {
			return false
		}
		acc.HasValue = true
		acc.IntVal = sum
		return true
	case LeafAggMinInt, LeafAggMaxInt:
		iv, ok := CanonicalIntValue(raw)
		if !ok {
			return false
		}
		return aggAddInt(acc, iv, sp.Op)
	case LeafAggSumDecimal:
		m, ok := parseDecimalAtScale(raw, sp.Scale)
		if !ok {
			return false
		}
		acc.Scale = sp.Scale
		cur := int64(0)
		if acc.HasValue {
			cur = acc.IntVal
		}
		sum, ok := checkedMulAddInt64(cur, m, count)
		if !ok {
			return false
		}
		acc.HasValue = true
		acc.IntVal = sum
		return true
	case LeafAggMinDecimal, LeafAggMaxDecimal:
		m, ok := parseDecimalAtScale(raw, sp.Scale)
		if !ok {
			return false
		}
		acc.Scale = sp.Scale
		return aggAddInt(acc, m, sp.Op)
	default:
		return false
	}
}

func aggRawValue(sp *LeafAggSpec, raw []byte, acc *LeafAggAcc) bool {
	return aggConstantValue(sp, raw, 1, acc)
}

func sumMinMaxPacked32Scalar(data []byte, count int) (sum uint64, mn, mx uint64) {
	if count <= 0 || len(data) < count*4 {
		return 0, 0, 0
	}
	mn = math.MaxUint32
	for i := range count {
		v := uint64(binary.LittleEndian.Uint32(data[i*4 : i*4+4]))
		sum += v
		if v < mn {
			mn = v
		}
		if v > mx {
			mx = v
		}
	}
	return sum, mn, mx
}

// fusedFORPredAgg evaluates a single non-negated int equality/range predicate
// and accumulates all int aggs in groupMask on the exact same bare FOR column
// in one branch-lean pass with zero intermediate bitmasks.
func fusedFORPredAgg(
	st *compactStreamView,
	p *LeafPredicate,
	specs []LeafAggSpec,
	acc []LeafAggAcc,
	groupMask uint32,
) (matched int, handled bool, ok bool) {
	fBase := int64(binary.LittleEndian.Uint64(st.data))
	width := int(st.width)
	packed := st.data[8:]
	n := st.count
	if width >= 64 {
		return 0, false, false
	}
	var lo, hi int64
	if p.Op == LeafPredEqInt {
		lo, hi = p.IntLo, p.IntLo
	} else {
		lo, hi = p.IntLo, p.IntHi
		if !p.LoIncl {
			if lo == math.MaxInt64 {
				return 0, true, true
			}
			lo++
		}
		if !p.HiIncl {
			if hi == math.MinInt64 {
				return 0, true, true
			}
			hi--
		}
		if lo > hi {
			return 0, true, true
		}
	}
	var maxD uint64
	if width > 0 {
		maxD = (uint64(1) << uint(width)) - 1
	}
	// Translate [lo, hi] into unsigned delta range [loD, hiD] relative to fBase.
	var loD, hiD uint64
	if lo <= fBase {
		loD = 0
	} else {
		d := uint64(lo) - uint64(fBase)
		if d > maxD {
			return 0, true, true
		}
		loD = d
	}
	if hi < fBase {
		return 0, true, true
	}
	dHi := uint64(hi) - uint64(fBase)
	if dHi >= maxD {
		hiD = maxD
	} else {
		hiD = dHi
	}
	if loD > hiD {
		return 0, true, true
	}
	span := hiD - loD

	var needSum, needMin, needMax bool
	for gm := groupMask; gm != 0; {
		idx := bits.TrailingZeros32(gm)
		gm &= gm - 1
		switch specs[idx].Op {
		case LeafAggSumInt:
			needSum = true
		case LeafAggMinInt:
			needMin = true
		case LeafAggMaxInt:
			needMax = true
		}
	}
	// Only accumulate delta sums without per-row overflow checks when max sum fits in uint64 safely.
	safeBatchSum := width <= 32 && uint64(n) <= (1<<24)
	var sumD uint64
	minD := uint64(math.MaxUint64)
	var maxHit uint64
	var checkedSum int64
	hasVal := false

	switch width {
	case 0:
		matched = n
		sumD = 0
		minD = 0
		maxHit = 0
		hasVal = n > 0
	case 8:
		src := packed[:n]
		for i := range n {
			d := uint64(src[i])
			if d-loD <= span {
				matched++
				sumD += d
				if d < minD {
					minD = d
				}
				if d > maxHit {
					maxHit = d
				}
			}
		}
		hasVal = matched > 0
	case 16:
		for i := range n {
			d := uint64(binary.LittleEndian.Uint16(packed[i*2 : i*2+2]))
			if d-loD <= span {
				matched++
				sumD += d
				if d < minD {
					minD = d
				}
				if d > maxHit {
					maxHit = d
				}
			}
		}
		hasVal = matched > 0
	case 32:
		for i := range n {
			d := uint64(binary.LittleEndian.Uint32(packed[i*4 : i*4+4]))
			if d-loD <= span {
				matched++
				sumD += d
				if d < minD {
					minD = d
				}
				if d > maxHit {
					maxHit = d
				}
			}
		}
		hasVal = matched > 0
	default:
		for i := range n {
			d := compactReadBits(packed, i*width, width)
			if d-loD <= span {
				matched++
				if needSum {
					if safeBatchSum {
						sumD += d
					} else {
						iv := int64(uint64(fBase) + d)
						if !hasVal {
							checkedSum = iv
						} else {
							var good bool
							checkedSum, good = checkedAddInt64(checkedSum, iv)
							if !good {
								return 0, true, false
							}
						}
					}
				}
				if needMin && d < minD {
					minD = d
				}
				if needMax && d > maxHit {
					maxHit = d
				}
				hasVal = true
			}
		}
	}

	if !hasVal {
		return 0, true, true
	}
	var finalSum int64
	if needSum {
		if safeBatchSum || width == 0 {
			if sumD > math.MaxInt64 {
				return 0, true, false
			}
			var good bool
			finalSum, good = checkedMulAddInt64(0, fBase, matched)
			if !good {
				return 0, true, false
			}
			finalSum, good = checkedAddInt64(finalSum, int64(sumD))
			if !good {
				return 0, true, false
			}
		} else {
			finalSum = checkedSum
		}
	}
	minVal := int64(uint64(fBase) + minD)
	maxVal := int64(uint64(fBase) + maxHit)
	for gm := groupMask; gm != 0; {
		idx := bits.TrailingZeros32(gm)
		gm &= gm - 1
		switch specs[idx].Op {
		case LeafAggCount:
			acc[idx].Count += int64(matched)
		case LeafAggSumInt:
			if !acc[idx].HasValue {
				acc[idx].HasValue = true
				acc[idx].IntVal = finalSum
			} else {
				s, good := checkedAddInt64(acc[idx].IntVal, finalSum)
				if !good {
					return 0, true, false
				}
				acc[idx].IntVal = s
			}
		case LeafAggMinInt:
			if !acc[idx].HasValue || minVal < acc[idx].IntVal {
				acc[idx].HasValue = true
				acc[idx].IntVal = minVal
			}
		case LeafAggMaxInt:
			if !acc[idx].HasValue || maxVal > acc[idx].IntVal {
				acc[idx].HasValue = true
				acc[idx].IntVal = maxVal
			}
		}
	}
	return matched, true, true
}

func aggStreamGroupOnRange(
	st *compactStreamView,
	specs []LeafAggSpec,
	acc []LeafAggAcc,
	firstIdx int,
	groupMask uint32,
	base, count, surv int,
	fullLeaf bool,
	sc *LateMatScratch,
) bool {
	// Single-spec shortcut when only one aggregate targets this column.
	if groupMask&(groupMask-1) == 0 {
		var mask leafSelMask
		if count <= 256 {
			mask.setAll(count)
			return aggStreamOnChunk(st, &specs[firstIdx], base, count, &mask, surv, fullLeaf, &acc[firstIdx], sc)
		}
	}

	// Fast fused FOR SIMD path for any contiguous range (128, 256, 512, ... rows).
	if st.kind == compactStreamFOR && st.dictCount == 0 && len(st.dictDir) == 0 && len(st.dictData) == 0 && st.validIntegerFORData() {
		allInt := true
		needSum := false
		for gm := groupMask; gm != 0; {
			idx := bits.TrailingZeros32(gm)
			gm &= gm - 1
			switch specs[idx].Op {
			case LeafAggCount:
			case LeafAggSumInt:
				needSum = true
			case LeafAggMinInt, LeafAggMaxInt:
			default:
				allInt = false
			}
		}
		if allInt && (st.width == 0 || st.width == 8 || st.width == 16 || st.width == 32) {
			fBase := int64(binary.LittleEndian.Uint64(st.data))
			var sumD, mnD, mxD uint64
			switch st.width {
			case 0:
			case 8:
				sumD, mnD, mxD = sumMinMaxPacked8SIMD(st.data[8+base:8+base+count], count)
			case 16:
				sumD, mnD, mxD = sumMinMaxPacked16SIMD(st.data[8+base*2:8+(base+count)*2], count)
			case 32:
				sumD, mnD, mxD = sumMinMaxPacked32SIMD(st.data[8+base*4:8+(base+count)*4], count)
			}
			var finalSum int64
			if needSum {
				if sumD > math.MaxInt64 {
					return false
				}
				var good bool
				finalSum, good = checkedMulAddInt64(0, fBase, count)
				if !good {
					return false
				}
				finalSum, good = checkedAddInt64(finalSum, int64(sumD))
				if !good {
					return false
				}
			}
			minVal := int64(uint64(fBase) + mnD)
			maxVal := int64(uint64(fBase) + mxD)
			for gm := groupMask; gm != 0; {
				idx := bits.TrailingZeros32(gm)
				gm &= gm - 1
				switch specs[idx].Op {
				case LeafAggCount:
					acc[idx].Count += int64(count)
				case LeafAggSumInt:
					if !acc[idx].HasValue {
						acc[idx].HasValue = true
						acc[idx].IntVal = finalSum
					} else {
						s, good := checkedAddInt64(acc[idx].IntVal, finalSum)
						if !good {
							return false
						}
						acc[idx].IntVal = s
					}
				case LeafAggMinInt:
					if !acc[idx].HasValue || minVal < acc[idx].IntVal {
						acc[idx].HasValue = true
						acc[idx].IntVal = minVal
					}
				case LeafAggMaxInt:
					if !acc[idx].HasValue || maxVal > acc[idx].IntVal {
						acc[idx].HasValue = true
						acc[idx].IntVal = maxVal
					}
				}
			}
			return true
		}
	}

	// Full-range ALP DecimalFOR / DecimalDelta fused single-pass path.
	if st.kind == compactStreamStructural && openStructuralColumnInto(&sc.colCache, st.data, false) == nil &&
		sc.colCache.kind == StructuralALP {
		var mask leafSelMask
		if count <= 256 {
			mask.setAll(count)
			if aggALPDecimalGroupOnChunk(&sc.colCache.alp, specs, acc, groupMask, base, count, &mask, count, true, sc) {
				return true
			}
		} else {
			for b := base; b < base+count; b += 256 {
				n := min(256, base+count-b)
				mask.setAll(n)
				if !aggALPDecimalGroupOnChunk(&sc.colCache.alp, specs, acc, groupMask, b, n, &mask, n, true, sc) {
					goto fallbackChunks
				}
			}
			return true
		}
	}

fallbackChunks:
	// Process in 256-row chunks with fused per-column aggregation.
	for b := base; b < base+count; b += 256 {
		n := min(256, base+count-b)
		var mask leafSelMask
		mask.setAll(n)
		if !aggStreamGroupOnChunk(st, specs, acc, firstIdx, groupMask, b, n, &mask, n, sc) {
			return false
		}
	}
	return true
}

func aggStreamGroupOnChunk(
	st *compactStreamView,
	specs []LeafAggSpec,
	acc []LeafAggAcc,
	firstIdx int,
	groupMask uint32,
	base, chunkRows int,
	mask *leafSelMask,
	surv int,
	sc *LateMatScratch,
) bool {
	// Fused FOR masked integer group (single pass over surviving rows, zero per-row overflow checks for width<=32).
	if st.kind == compactStreamFOR && st.dictCount == 0 && len(st.dictDir) == 0 && len(st.dictData) == 0 && st.validIntegerFORData() {
		allInt := true
		needSum := false
		for gm := groupMask; gm != 0; {
			idx := bits.TrailingZeros32(gm)
			gm &= gm - 1
			switch specs[idx].Op {
			case LeafAggCount, LeafAggMinInt, LeafAggMaxInt:
			case LeafAggSumInt:
				needSum = true
			default:
				allInt = false
			}
		}
		if allInt && st.width < 64 {
			fBase := int64(binary.LittleEndian.Uint64(st.data))
			width := int(st.width)
			packed := st.data[8:]
			if width == 0 {
				var finalSum int64
				if needSum {
					var good bool
					finalSum, good = checkedMulAddInt64(0, fBase, surv)
					if !good {
						return false
					}
				}
				return commitFORGroupAggs(specs, acc, groupMask, surv, fBase, fBase, finalSum, needSum)
			}
			safeSum := width <= 32
			var sumD uint64
			minD := uint64(math.MaxUint64)
			var maxD uint64
			var checkedSum int64
			hasVal := false
			aw := mask.activeWords()
			switch width {
			case 8:
				for wi := range aw {
					w := mask.words[wi]
					off := base + wi*64
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						d := uint64(packed[off+bit])
						sumD += d
						if d < minD {
							minD = d
						}
						if d > maxD {
							maxD = d
						}
					}
				}
				hasVal = surv > 0
			case 16:
				for wi := range aw {
					w := mask.words[wi]
					off := base + wi*64
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						p := (off + bit) * 2
						d := uint64(binary.LittleEndian.Uint16(packed[p : p+2]))
						sumD += d
						if d < minD {
							minD = d
						}
						if d > maxD {
							maxD = d
						}
					}
				}
				hasVal = surv > 0
			case 32:
				for wi := range aw {
					w := mask.words[wi]
					off := base + wi*64
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						p := (off + bit) * 4
						d := uint64(binary.LittleEndian.Uint32(packed[p : p+4]))
						sumD += d
						if d < minD {
							minD = d
						}
						if d > maxD {
							maxD = d
						}
					}
				}
				hasVal = surv > 0
			default:
				for wi := range aw {
					w := mask.words[wi]
					off := base + wi*64
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						d := compactReadBits(packed, (off+bit)*width, width)
						if needSum {
							if safeSum {
								sumD += d
							} else {
								iv := int64(uint64(fBase) + d)
								if !hasVal {
									checkedSum = iv
								} else {
									var good bool
									checkedSum, good = checkedAddInt64(checkedSum, iv)
									if !good {
										return false
									}
								}
							}
						}
						if d < minD {
							minD = d
						}
						if d > maxD {
							maxD = d
						}
						hasVal = true
					}
				}
			}
			if !hasVal {
				return true
			}
			var finalSum int64
			if needSum {
				if safeSum {
					if sumD > math.MaxInt64 {
						return false
					}
					var good bool
					finalSum, good = checkedMulAddInt64(0, fBase, surv)
					if !good {
						return false
					}
					finalSum, good = checkedAddInt64(finalSum, int64(sumD))
					if !good {
						return false
					}
				} else {
					finalSum = checkedSum
				}
			}
			return commitFORGroupAggs(specs, acc, groupMask, surv, int64(uint64(fBase)+minD), int64(uint64(fBase)+maxD), finalSum, needSum)
		}
	}

	// Fused ALP1 DecimalFOR / DecimalDelta masked group (O(N) sequential delta walk, block unpack, advancing exc cursor).
	if st.kind == compactStreamStructural && openStructuralColumnInto(&sc.colCache, st.data, false) == nil &&
		sc.colCache.kind == StructuralALP {
		if aggALPDecimalGroupOnChunk(&sc.colCache.alp, specs, acc, groupMask, base, chunkRows, mask, surv, surv == chunkRows, sc) {
			return true
		}
	}

	// Fused VCC1 CrossDelta / CrossFD group.
	if st.kind == compactStreamCrossDelta {
		if aggCrossDeltaGroupOnChunk(st, specs, acc, groupMask, base, chunkRows, mask, surv, sc) {
			return true
		}
	}
	if st.kind == compactStreamCrossFD {
		if aggCrossFDGroupOnChunk(st, specs, acc, groupMask, base, chunkRows, mask, surv, sc) {
			return true
		}
	}

	// Fallback: invoke single-agg path for each spec in groupMask.
	fullLeaf := base == 0 && chunkRows == st.count && surv == chunkRows
	for gm := groupMask; gm != 0; {
		idx := bits.TrailingZeros32(gm)
		gm &= gm - 1
		if !aggStreamOnChunk(st, &specs[idx], base, chunkRows, mask, surv, fullLeaf, &acc[idx], sc) {
			return false
		}
	}
	return true
}

func commitFORGroupAggs(
	specs []LeafAggSpec,
	acc []LeafAggAcc,
	groupMask uint32,
	surv int,
	minVal, maxVal, finalSum int64,
	needSum bool,
) bool {
	for gm := groupMask; gm != 0; {
		idx := bits.TrailingZeros32(gm)
		gm &= gm - 1
		switch specs[idx].Op {
		case LeafAggCount:
			acc[idx].Count += int64(surv)
		case LeafAggSumInt:
			if needSum {
				if !acc[idx].HasValue {
					acc[idx].HasValue = true
					acc[idx].IntVal = finalSum
				} else {
					s, good := checkedAddInt64(acc[idx].IntVal, finalSum)
					if !good {
						return false
					}
					acc[idx].IntVal = s
				}
			}
		case LeafAggMinInt:
			if !acc[idx].HasValue || minVal < acc[idx].IntVal {
				acc[idx].HasValue = true
				acc[idx].IntVal = minVal
			}
		case LeafAggMaxInt:
			if !acc[idx].HasValue || maxVal > acc[idx].IntVal {
				acc[idx].HasValue = true
				acc[idx].IntVal = maxVal
			}
		}
	}
	return true
}

// aggALPDecimalGroupOnChunk evaluates one or more decimal aggregates over an
// ALP DecimalFOR or DecimalDelta stream in a single O(chunk) pass using block
// unpacking, an advancing exception cursor, and zero ASCII formatting for
// non-exception rows. Returns false only to signal fallback (e.g., raw mode or
// scale mismatch / overflow).
func aggALPDecimalGroupOnChunk(
	alp *ALPView,
	specs []LeafAggSpec,
	acc []LeafAggAcc,
	groupMask uint32,
	base, chunkRows int,
	mask *leafSelMask,
	surv int,
	fullChunk bool,
	sc *LateMatScratch,
) bool {
	if alp.mode != ALPModeDecimalFOR && alp.mode != ALPModeDecimalDelta {
		return false
	}
	if surv == 0 {
		return true
	}
	var targetScale uint8
	scaleSet := false
	needSum, needMin, needMax := false, false, false
	for gm := groupMask; gm != 0; {
		idx := bits.TrailingZeros32(gm)
		gm &= gm - 1
		sp := &specs[idx]
		switch sp.Op {
		case LeafAggCount:
		case LeafAggSumDecimal:
			needSum = true
			if !scaleSet {
				targetScale = sp.Scale
				scaleSet = true
			} else if sp.Scale != targetScale {
				return false
			}
		case LeafAggMinDecimal:
			needMin = true
			if !scaleSet {
				targetScale = sp.Scale
				scaleSet = true
			} else if sp.Scale != targetScale {
				return false
			}
		case LeafAggMaxDecimal:
			needMax = true
			if !scaleSet {
				targetScale = sp.Scale
				scaleSet = true
			} else if sp.Scale != targetScale {
				return false
			}
		default:
			return false
		}
	}
	if !scaleSet {
		// Count-only group.
		for gm := groupMask; gm != 0; {
			idx := bits.TrailingZeros32(gm)
			gm &= gm - 1
			acc[idx].Count += int64(surv)
		}
		return true
	}
	if alp.scale > targetScale {
		return false
	}
	factor, ok := pow10Int64(int(targetScale - alp.scale))
	if !ok {
		return false
	}
	// Seek exception cursor to first exception >= base once per chunk.
	excAt := 0
	nextExc := uint32(math.MaxUint32)
	if alp.excCount > 0 {
		lo, hi := 0, alp.excCount
		target := uint32(base)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if alp.excPosAt(mid) < target {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		excAt = lo
		if excAt < alp.excCount {
			nextExc = alp.excPosAt(excAt)
		}
	}

	var rawSum int64
	var rawMin, rawMax int64
	rawHas := false
	var excSum int64
	var excMin, excMax int64
	excHas := false

	processRowVal := func(m int64) bool {
		if needSum {
			if !rawHas {
				rawSum = m
			} else {
				s, good := checkedAddInt64(rawSum, m)
				if !good {
					return false
				}
				rawSum = s
			}
		}
		if needMin && (!rawHas || m < rawMin) {
			rawMin = m
		}
		if needMax && (!rawHas || m > rawMax) {
			rawMax = m
		}
		rawHas = true
		return true
	}
	processExcRow := func(row int) bool {
		raw, err := alp.DecodeALPDecimalStringInto(sc.rawBuf[:0], row)
		if err != nil {
			return false
		}
		sc.rawBuf = raw
		m, good := parseDecimalAtScale(raw, targetScale)
		if !good {
			return false
		}
		if needSum {
			if !excHas {
				excSum = m
			} else {
				s, g := checkedAddInt64(excSum, m)
				if !g {
					return false
				}
				excSum = s
			}
		}
		if needMin && (!excHas || m < excMin) {
			excMin = m
		}
		if needMax && (!excHas || m > excMax) {
			excMax = m
		}
		excHas = true
		return true
	}

	var buf [264]int64
	w := int(alp.width)
	if alp.mode == ALPModeDecimalFOR {
		// Chunk rows are <= 256; unpack 8-aligned start covering [base, base+chunkRows).
		alignedStart := (base / 8) * 8
		skip := base - alignedStart
		total := skip + chunkRows
		if total <= len(buf) {
			at := (alignedStart / 8) * w
			bn := columnbatch.PackedByteLen(total, w)
			columnbatch.UnpackFORInt64(buf[:total], alp.packed[at:at+bn], alp.base, w)
			vals := buf[skip:total]
			noExc := nextExc >= uint32(base+chunkRows)
			if fullChunk && noExc {
				for i := range chunkRows {
					if !processRowVal(vals[i]) {
						return false
					}
				}
			} else if noExc {
				aw := mask.activeWords()
				for wi := range aw {
					mw := mask.words[wi]
					off := wi * 64
					for mw != 0 {
						bit := bits.TrailingZeros64(mw)
						mw &= mw - 1
						if !processRowVal(vals[off+bit]) {
							return false
						}
					}
				}
			} else {
				aw := mask.activeWords()
				for wi := range aw {
					mw := mask.words[wi]
					off := wi * 64
					for mw != 0 {
						bit := bits.TrailingZeros64(mw)
						mw &= mw - 1
						local := off + bit
						row := uint32(base + local)
						for nextExc < row {
							excAt++
							if excAt < alp.excCount {
								nextExc = alp.excPosAt(excAt)
							} else {
								nextExc = math.MaxUint32
							}
						}
						if row == nextExc {
							if !processExcRow(int(row)) {
								return false
							}
							excAt++
							if excAt < alp.excCount {
								nextExc = alp.excPosAt(excAt)
							} else {
								nextExc = math.MaxUint32
							}
							continue
						}
						if !processRowVal(vals[local]) {
							return false
						}
					}
				}
			}
		} else {
			return false
		}
	} else {
		// ALPModeDecimalDelta: single forward pass over [0..base+chunkRows) in 256-row blocks.
		endRow := base + chunkRows
		running := alp.base
		if base == 0 {
			if nextExc == 0 {
				if mask.hasBit(0) {
					if !processExcRow(0) {
						return false
					}
				}
				excAt++
				if excAt < alp.excCount {
					nextExc = alp.excPosAt(excAt)
				} else {
					nextExc = math.MaxUint32
				}
			} else if mask.hasBit(0) {
				if !processRowVal(running) {
					return false
				}
			}
		}
		// Advance running state up to base-1 if base > 0 (using block unpack, zero per-row calls).
		for dStart := 0; dStart < base-1; dStart += len(buf) {
			n := min(len(buf), base-1-dStart)
			at := (dStart / 8) * w
			bn := columnbatch.PackedByteLen(n, w)
			columnbatch.UnpackFORInt64(buf[:n], alp.packed[at:at+bn], alp.dBase, w)
			for i := range n {
				running += buf[i]
			}
		}
		// Decode chunk [max(base,1)..endRow) sequentially.
		startDelta := base - 1
		if startDelta < 0 {
			startDelta = 0
		}
		deltaCount := (endRow - 1) - startDelta
		if deltaCount > 0 {
			alignedStart := (startDelta / 8) * 8
			skip := startDelta - alignedStart
			total := skip + deltaCount
			if total <= len(buf) {
				at := (alignedStart / 8) * w
				bn := columnbatch.PackedByteLen(total, w)
				columnbatch.UnpackFORInt64(buf[:total], alp.packed[at:at+bn], alp.dBase, w)
				deltas := buf[skip:total]
				noExc := nextExc >= uint32(endRow)
				if fullChunk && noExc {
					for i := range deltaCount {
						running += deltas[i]
						if !processRowVal(running) {
							return false
						}
					}
				} else if noExc {
					for i := range deltaCount {
						running += deltas[i]
						row := startDelta + i + 1
						local := row - base
						if mask.hasBit(local) {
							if !processRowVal(running) {
								return false
							}
						}
					}
				} else {
					for i := range deltaCount {
						running += deltas[i]
						row := uint32(startDelta + i + 1)
						local := int(row) - base
						if !mask.hasBit(local) {
							continue
						}
						for nextExc < row {
							excAt++
							if excAt < alp.excCount {
								nextExc = alp.excPosAt(excAt)
							} else {
								nextExc = math.MaxUint32
							}
						}
						if row == nextExc {
							if !processExcRow(int(row)) {
								return false
							}
							excAt++
							if excAt < alp.excCount {
								nextExc = alp.excPosAt(excAt)
							} else {
								nextExc = math.MaxUint32
							}
							continue
						}
						if !processRowVal(running) {
							return false
						}
					}
				}
			} else {
				return false
			}
		}
	}

	// Merge scaled raw values + already-scaled exception values into acc.
	var chunkSum, chunkMin, chunkMax int64
	chunkHas := false
	if rawHas {
		if needSum {
			s, good := checkedScaleInt64(rawSum, factor)
			if !good {
				return false
			}
			chunkSum = s
		}
		if needMin {
			m, good := checkedScaleInt64(rawMin, factor)
			if !good {
				return false
			}
			chunkMin = m
		}
		if needMax {
			m, good := checkedScaleInt64(rawMax, factor)
			if !good {
				return false
			}
			chunkMax = m
		}
		chunkHas = true
	}
	if excHas {
		if !chunkHas {
			chunkSum, chunkMin, chunkMax = excSum, excMin, excMax
			chunkHas = true
		} else {
			if needSum {
				s, good := checkedAddInt64(chunkSum, excSum)
				if !good {
					return false
				}
				chunkSum = s
			}
			if needMin && excMin < chunkMin {
				chunkMin = excMin
			}
			if needMax && excMax > chunkMax {
				chunkMax = excMax
			}
		}
	}
	for gm := groupMask; gm != 0; {
		idx := bits.TrailingZeros32(gm)
		gm &= gm - 1
		sp := &specs[idx]
		if sp.Op == LeafAggCount {
			acc[idx].Count += int64(surv)
			continue
		}
		acc[idx].Scale = targetScale
		if !chunkHas {
			continue
		}
		switch sp.Op {
		case LeafAggSumDecimal:
			if !acc[idx].HasValue {
				acc[idx].HasValue = true
				acc[idx].IntVal = chunkSum
			} else {
				s, good := checkedAddInt64(acc[idx].IntVal, chunkSum)
				if !good {
					return false
				}
				acc[idx].IntVal = s
			}
		case LeafAggMinDecimal:
			if !acc[idx].HasValue || chunkMin < acc[idx].IntVal {
				acc[idx].HasValue = true
				acc[idx].IntVal = chunkMin
			}
		case LeafAggMaxDecimal:
			if !acc[idx].HasValue || chunkMax > acc[idx].IntVal {
				acc[idx].HasValue = true
				acc[idx].IntVal = chunkMax
			}
		}
	}
	return true
}

func aggStreamOnChunk(
	st *compactStreamView,
	sp *LeafAggSpec,
	base, chunkRows int,
	mask *leafSelMask,
	surv int,
	fullLeaf bool,
	acc *LeafAggAcc,
	sc *LateMatScratch,
) bool {
	// O(1) full-leaf shortcuts using compressed stream metadata.
	if fullLeaf {
		switch st.kind {
		case compactStreamPrefixInt:
			if first, step, ok := st.barePrefixIntegerArithmetic(); ok {
				n := int64(st.count)
				switch sp.Op {
				case LeafAggCount:
					acc.Count += n
					return true
				case LeafAggMinInt, LeafAggMaxInt:
					if mn, mx, found, sup := st.countIntegerExtrema(); sup && found {
						if sp.Op == LeafAggMinInt {
							return aggAddInt(acc, mn, sp.Op)
						}
						return aggAddInt(acc, mx, sp.Op)
					}
				case LeafAggSumInt:
					if sum, ok := closedFormLinearSum(first, step, n); ok {
						return aggAddInt(acc, sum, sp.Op)
					}
					return false
				}
			}
		case compactStreamFOR:
			if st.dictCount == 0 && len(st.dictDir) == 0 && len(st.dictData) == 0 && st.validIntegerFORData() {
				switch sp.Op {
				case LeafAggCount:
					acc.Count += int64(st.count)
					return true
				case LeafAggMinInt, LeafAggMaxInt:
					if mn, mx, found, sup := st.countIntegerExtrema(); sup && found {
						if sp.Op == LeafAggMinInt {
							return aggAddInt(acc, mn, sp.Op)
						}
						return aggAddInt(acc, mx, sp.Op)
					}
				case LeafAggSumInt:
					if st.width == 8 || st.width == 16 || st.width == 32 {
						fBase := int64(binary.LittleEndian.Uint64(st.data))
						var sumD uint64
						switch st.width {
						case 8:
							sumD, _, _ = sumMinMaxPacked8SIMD(st.data[8:], st.count)
						case 16:
							sumD, _, _ = sumMinMaxPacked16SIMD(st.data[8:], st.count)
						case 32:
							sumD, _, _ = sumMinMaxPacked32SIMD(st.data[8:], st.count)
						}
						if sumD > math.MaxInt64 {
							return false
						}
						cur := int64(0)
						if acc.HasValue {
							cur = acc.IntVal
						}
						baseTotal, ok := checkedMulAddInt64(cur, fBase, st.count)
						if !ok {
							return false
						}
						total, ok := checkedAddInt64(baseTotal, int64(sumD))
						if !ok {
							return false
						}
						acc.HasValue = true
						acc.IntVal = total
						return true
					}
				}
			}
		case compactStreamDictionary:
			if sp.Op == LeafAggCount && st.width == 1 && st.dictCount == 2 {
				e0, ok0 := st.dictionaryEntry(0)
				e1, ok1 := st.dictionaryEntry(1)
				if ok0 && ok1 {
					n0 := bytes.Equal(e0, []byte("null"))
					n1 := bytes.Equal(e1, []byte("null"))
					switch {
					case !n0 && !n1:
						acc.Count += int64(st.count)
					case n0 && n1:
					default:
						ones := int64(popcountBytesMasked(st.data, st.count))
						if n0 {
							acc.Count += ones
						} else {
							acc.Count += int64(st.count) - ones
						}
					}
					return true
				}
			}
		case compactStreamStructural:
			if openStructuralColumnInto(&sc.colCache, st.data, false) == nil && sc.colCache.kind == StructuralALP {
				alp := &sc.colCache.alp
				if (alp.mode == ALPModeDecimalFOR || alp.mode == ALPModeDecimalDelta) && alp.excCount == 0 && alp.scale <= sp.Scale {
					switch sp.Op {
					case LeafAggCount:
						acc.Count += int64(alp.rows)
						return true
					case LeafAggMinDecimal, LeafAggMaxDecimal:
						factor, ok := pow10Int64(int(sp.Scale - alp.scale))
						if ok {
							val := alp.minVal
							if sp.Op == LeafAggMaxDecimal {
								val = alp.maxVal
							}
							if scaled, ok := checkedScaleInt64(val, factor); ok {
								acc.Scale = sp.Scale
								return aggAddInt(acc, scaled, sp.Op)
							}
						}
						return false
					}
				}
			}
		}
	}

	// Fast integer streams (FOR / Delta / DeltaPack / bare PrefixInt / RankAffine).
	if sp.Op == LeafAggCount || sp.Op == LeafAggSumInt || sp.Op == LeafAggMinInt || sp.Op == LeafAggMaxInt {
		switch st.kind {
		case compactStreamFOR:
			if st.dictCount == 0 && len(st.dictDir) == 0 && len(st.dictData) == 0 && len(st.data) >= 8 {
				if sp.Op == LeafAggCount {
					acc.Count += int64(surv)
					return true
				}
				fBase := int64(binary.LittleEndian.Uint64(st.data))
				width := int(st.width)
				packed := st.data[8:]
				aw := mask.activeWords()
				for wi := range aw {
					w := mask.words[wi]
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						local := wi*64 + bit
						var iv int64
						if width == 0 {
							iv = fBase
						} else {
							iv = int64(uint64(fBase) + compactReadBits(packed, (base+local)*width, width))
						}
						if !aggAddInt(acc, iv, sp.Op) {
							return false
						}
					}
				}
				return true
			}
		case compactStreamDelta, compactStreamDeltaPack, compactStreamPrefixInt, compactStreamRankAffine:
			bare := st.kind == compactStreamDelta || st.kind == compactStreamDeltaPack ||
				(len(st.data) >= 2 && st.data[0]&1 == 0 && st.dictCount == 2 && len(st.dictDir) == 4 &&
					binary.LittleEndian.Uint32(st.dictDir) == 0 && len(st.dictData) == 0)
			if bare {
				if sp.Op == LeafAggCount {
					acc.Count += int64(surv)
					return true
				}
				aw := mask.activeWords()
				for wi := range aw {
					w := mask.words[wi]
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						local := wi*64 + bit
						iv, ok := compactStreamIntegerValue(st, base+local)
						if !ok || !aggAddInt(acc, iv, sp.Op) {
							return false
						}
					}
				}
				return true
			}
		}
	}

	// Fast ALP1 exact decimal stream (FOR & Delta, block unpack, advancing exc cursor).
	if (sp.Op == LeafAggCount || sp.Op == LeafAggSumDecimal || sp.Op == LeafAggMinDecimal || sp.Op == LeafAggMaxDecimal) &&
		st.kind == compactStreamStructural && openStructuralColumnInto(&sc.colCache, st.data, false) == nil &&
		sc.colCache.kind == StructuralALP {
		alp := &sc.colCache.alp
		if sp.Op == LeafAggCount {
			acc.Count += int64(surv)
			return true
		}
		// Find slot index inside specs? Use single-element local slice wrapper.
		oneSpec := [1]LeafAggSpec{*sp}
		oneAcc := [1]LeafAggAcc{*acc}
		if aggALPDecimalGroupOnChunk(alp, oneSpec[:], oneAcc[:], 1, base, chunkRows, mask, surv, surv == chunkRows, sc) {
			*acc = oneAcc[0]
			return true
		}
	}

	// Fast 1-bit dictionary COUNT via word-wide POPCNT (zero row-by-row bit extraction!).
	if sp.Op == LeafAggCount && st.kind == compactStreamDictionary && st.width == 1 && st.dictCount == 2 && (base&63) == 0 {
		e0, ok0 := st.dictionaryEntry(0)
		e1, ok1 := st.dictionaryEntry(1)
		if ok0 && ok1 {
			n0 := bytes.Equal(e0, []byte("null"))
			n1 := bytes.Equal(e1, []byte("null"))
			switch {
			case !n0 && !n1:
				acc.Count += int64(surv)
			case n0 && n1:
			default:
				aw := mask.activeWords()
				baseByte := base >> 3
				for wi := range aw {
					w := mask.words[wi]
					if w == 0 {
						continue
					}
					off := baseByte + wi*8
					var dw uint64
					if off+8 <= len(st.data) {
						dw = binary.LittleEndian.Uint64(st.data[off : off+8])
					} else {
						for b := 0; off+b < len(st.data) && b < 8; b++ {
							dw |= uint64(st.data[off+b]) << uint(b*8)
						}
					}
					if !n0 {
						dw = ^dw
					}
					acc.Count += int64(bits.OnesCount64(w & dw))
				}
			}
			return true
		}
	}

	// Fast dictionary stream: pre-parse <=256 dictionary entries once per chunk.
	if st.kind == compactStreamDictionary && st.dictCount <= 256 {
		var isNonNull [256]bool
		var vals [256]int64
		for id := range st.dictCount {
			entry, ok := st.dictionaryEntry(id)
			if !ok {
				return false
			}
			if bytes.Equal(entry, []byte("null")) {
				continue
			}
			isNonNull[id] = true
			switch sp.Op {
			case LeafAggCount:
			case LeafAggSumInt, LeafAggMinInt, LeafAggMaxInt:
				iv, ok := CanonicalIntValue(entry)
				if !ok {
					return false
				}
				vals[id] = iv
			case LeafAggSumDecimal, LeafAggMinDecimal, LeafAggMaxDecimal:
				m, ok := parseDecimalAtScale(entry, sp.Scale)
				if !ok {
					return false
				}
				vals[id] = m
			default:
				return false
			}
		}
		if sp.Op == LeafAggSumDecimal || sp.Op == LeafAggMinDecimal || sp.Op == LeafAggMaxDecimal {
			acc.Scale = sp.Scale
		}
		aw := mask.activeWords()
		for wi := range aw {
			w := mask.words[wi]
			for w != 0 {
				bit := bits.TrailingZeros64(w)
				w &= w - 1
				local := wi*64 + bit
				id := int(compactReadBits(st.data, (base+local)*int(st.width), int(st.width)))
				if !isNonNull[id] {
					continue
				}
				if sp.Op == LeafAggCount {
					acc.Count++
				} else if !aggAddInt(acc, vals[id], sp.Op) {
					return false
				}
			}
		}
		return true
	}

	// Generic masked stream row fallback.
	aw := mask.activeWords()
	for wi := range aw {
		w := mask.words[wi]
		for w != 0 {
			bit := bits.TrailingZeros64(w)
			w &= w - 1
			row := base + wi*64 + bit
			if !aggStreamRow(st, sp, row, acc, sc) {
				return false
			}
		}
	}
	return true
}

func aggStreamRow(st *compactStreamView, sp *LeafAggSpec, row int, acc *LeafAggAcc, sc *LateMatScratch) bool {
	if st.kind == compactStreamCrossDelta || st.kind == compactStreamCrossFD {
		return vcc1AggStreamRow(st, sp, row, acc, sc)
	}
	if sp.Op == LeafAggSumInt || sp.Op == LeafAggMinInt || sp.Op == LeafAggMaxInt {
		if iv, ok := compactStreamIntegerValue(st, row); ok {
			return aggAddInt(acc, iv, sp.Op)
		}
	}
	raw, ok := st.appendValue(sc.rawBuf[:0], row)
	if !ok {
		return false
	}
	sc.rawBuf = raw
	return aggRawValue(sp, raw, acc)
}

func closedFormLinearSum(first, step, n int64) (int64, bool) {
	if n <= 0 {
		return 0, true
	}
	// Exact sum = first*n + step*(n*(n-1)/2) with overflow check via float-free 128-bit math.
	t1, ok := checkedMulAddInt64(0, first, int(n))
	if !ok {
		return 0, false
	}
	pairs := (uint64(n) * uint64(n-1)) / 2
	if step == 0 || pairs == 0 {
		return t1, true
	}
	neg := step < 0
	absStep := uint64(step)
	if neg {
		absStep = uint64(-step)
	}
	hi, lo := bits.Mul64(absStep, pairs)
	if hi != 0 || lo > math.MaxInt64 {
		if neg && hi == 0 && lo == uint64(1)<<63 {
			return checkedAddInt64(t1, math.MinInt64)
		}
		return 0, false
	}
	t2 := int64(lo)
	if neg {
		t2 = -t2
	}
	return checkedAddInt64(t1, t2)
}

func pow10Int64(exp int) (int64, bool) {
	if exp < 0 || exp > 18 {
		return 0, false
	}
	v := int64(1)
	for range exp {
		v *= 10
	}
	return v, true
}

func checkedScaleInt64(v, factor int64) (int64, bool) {
	if factor == 1 || v == 0 {
		return v, true
	}
	hi, lo := bits.Mul64(uint64(v), uint64(factor))
	sign := uint64(0)
	if v < 0 {
		sign = ^uint64(0)
		hi -= uint64(factor)
	}
	if hi != sign || (v < 0 && lo < uint64(1<<63)) || (v >= 0 && lo >= uint64(1<<63)) {
		return 0, false
	}
	return int64(lo), true
}

func parseDecimalAtScale(raw []byte, targetScale uint8) (int64, bool) {
	if len(raw) == 0 || targetScale > 18 {
		return 0, false
	}
	neg := false
	i := 0
	if raw[0] == '-' {
		neg = true
		i = 1
	} else if raw[0] == '+' {
		i = 1
	}
	if i >= len(raw) {
		return 0, false
	}
	var mant uint64
	const limit uint64 = math.MaxInt64
	seenDigit := false
	seenDot := false
	frac := uint8(0)
	for i < len(raw) {
		ch := raw[i]
		if ch == '.' && !seenDot {
			seenDot = true
			i++
			continue
		}
		if ch < '0' || ch > '9' {
			// Scientific notation / non-decimal spelling declines cleanly.
			return 0, false
		}
		seenDigit = true
		if seenDot {
			frac++
			if frac > targetScale {
				if ch != '0' {
					return 0, false
				}
				i++
				continue
			}
		}
		if mant > (limit-uint64(ch-'0'))/10 {
			return 0, false
		}
		mant = mant*10 + uint64(ch-'0')
		i++
	}
	if !seenDigit {
		return 0, false
	}
	for frac < targetScale {
		if mant > limit/10 {
			return 0, false
		}
		mant *= 10
		frac++
	}
	if neg {
		return -int64(mant), true
	}
	return int64(mant), true
}

func popcountBytesMasked(data []byte, bitCount int) uint64 {
	if bitCount <= 0 {
		return 0
	}
	fullBytes := bitCount >> 3
	remBits := bitCount & 7
	total := popcountBytesSIMD(data[:fullBytes])
	if remBits != 0 && fullBytes < len(data) {
		m := byte((1 << uint(remBits)) - 1)
		total += uint64(bits.OnesCount8(data[fullBytes] & m))
	}
	return total
}
