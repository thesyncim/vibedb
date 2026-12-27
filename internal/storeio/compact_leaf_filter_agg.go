package storeio

import (
	"bytes"
	"math/bits"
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
	col    int // >=0: hole/union col, -1: absent, -2: constant (stored in constBuf[off:off+ln])
	always bool
	varIdx int
	stream compactStreamView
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
	if !sc.begin(query) {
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

	var preds, orPreds []LeafPredicate
	if query != nil {
		preds = query.Preds
		orPreds = query.OrPreds
	}
	if !v.templateMayMatch(preds, orPreds) {
		sc.SkippedByTemplate = true
		return 0, true, nil
	}

	var saved [maxLeafAggs]LeafAggAcc
	copy(saved[:len(acc)], acc)
	var m int
	var ok bool
	switch {
	case v.shapeCount != 1:
		m, ok = v.execLateMatAggMultiShape(preds, orPreds, specs, acc, sc)
	case v.hasUnion:
		var bindings [maxLeafAggs]leafAggBinding
		m, ok = v.execLateMatAggUnion(preds, orPreds, specs, acc, bindings[:len(specs)], sc)
	default:
		m, ok = v.execLateMatAggStandard(preds, orPreds, specs, acc, sc)
	}
	if !ok {
		copy(acc, saved[:len(acc)])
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
		return sc.tplSupported
	}
	sc.tplStatic = append(sc.tplStatic[:0], entry.template.static...)
	sc.tplEnds = append(sc.tplEnds[:0], entry.template.ends...)
	sc.tplPredSig = pSig
	sc.tplOrSig = oSig
	sc.tplAggSig = aSig
	sc.tplHasCache = true
	sc.tplSupported = sc.resolveStandardColumns(entry, preds, orPreds, nil, specs)
	return sc.tplSupported
}

func (v *CompactPrimaryStripeView) execLateMatAggStandard(
	preds, orPreds []LeafPredicate,
	specs []LeafAggSpec,
	acc []LeafAggAcc,
	sc *LateMatScratch,
) (int, bool) {
	entry, ok := v.standardFilterShape(sc)
	if !ok {
		return 0, false
	}
	if !resolveStandardAggHolesCached(entry, preds, orPreds, specs, sc) {
		return 0, false
	}
	if !sc.orderPredicates(preds, &sc.pred.aggHoles) {
		return 0, true
	}

	// Fused single-pass predicate + aggregate on a single bare FOR column
	// (eliminates mask materialization and second column scan).
	if len(preds) == 1 && len(orPreds) == 0 {
		p := &preds[0]
		pHole := sc.pred.aggHoles[0]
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
								if !aggConstantValue(&specs[a], sc.tplConstants.value(a), surv, &acc[a]) {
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

	// Without predicates the entire leaf is one range. The selection mask
	// is only needed for filtered chunks of at most 256 rows.
	filtered := len(preds) != 0 || len(orPreds) != 0
	step := v.rows
	if filtered {
		step = 256
	}
	var aggOpened uint32
	var aggStreams [maxLeafAggs]compactStreamView
	selection := leafSelection{view: v, sc: sc, lazy: &entry}
	matched := 0
	for base := 0; base < v.rows; base += step {
		chunkRows := min(step, v.rows-base)
		surv := chunkRows
		var mask leafSelMask
		if filtered {
			if !selection.selectChunk(preds, orPreds, base, chunkRows, &mask) {
				return 0, false
			}
			if mask.isZero() {
				continue
			}
			surv = mask.count()
		}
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
				if !aggConstantValue(sp, sc.tplConstants.value(a), surv, &acc[a]) {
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
	kv, ok := sc.resolveUnionPredicates(&u, v.dict, preds, orPreds)
	if !ok {
		return 0, false
	}
	if kv {
		return v.execLateMatAggMultiShape(preds, orPreds, specs, acc, sc)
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
	if !sc.orderPredicates(preds, &sc.pred.index) {
		return 0, true
	}

	matched := 0
	selection := leafSelection{view: v, sc: sc, union: &u}
	for base := 0; base < u.rows; base += 256 {
		chunkRows := min(256, u.rows-base)
		var mask leafSelMask
		if !selection.selectChunk(preds, orPreds, base, chunkRows, &mask) {
			return 0, false
		}
		if mask.isZero() {
			continue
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
		match, supported := v.matchesLeafRow(row, preds, orPreds, sc)
		if !supported {
			return 0, false
		}
		if !match {
			continue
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
