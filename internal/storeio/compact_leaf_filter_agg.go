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
		fullLeaf := base == 0 && chunkRows == v.rows && surv == v.rows

		for a := range specs {
			sp := &specs[a]
			if sp.Op == LeafAggCountStar {
				acc[a].Count += int64(surv)
				continue
			}
			hole := sc.tplAggHoles[a]
			if hole == -1 {
				continue
			}
			if hole == -2 {
				off, ln := sc.tplConstOff[a], sc.tplConstLen[a]
				if !aggConstantValue(sp, sc.tplConstBuf[off:off+ln], surv, &acc[a]) {
					return 0, false
				}
				continue
			}
			bit := uint32(1) << uint(a)
			if aggOpened&bit == 0 {
				s, ok := compactProjectionStreamAt(entry, hole, entry.rows)
				if !ok {
					return 0, false
				}
				aggStreams[a] = s
				aggOpened |= bit
			}
			if !aggStreamOnChunk(&aggStreams[a], sp, base, chunkRows, &mask, surv, fullLeaf, &acc[a], sc) {
				return 0, false
			}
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
					if st.width == 8 || st.width == 16 {
						fBase := int64(binary.LittleEndian.Uint64(st.data))
						var sumD uint64
						if st.width == 8 {
							sumD, _, _ = sumMinMaxPacked8SIMD(st.data[8:], st.count)
						} else {
							sumD, _, _ = sumMinMaxPacked16SIMD(st.data[8:], st.count)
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

	// Fast ALP1 exact decimal stream (zero ASCII formatting when excCount == 0).
	if (sp.Op == LeafAggCount || sp.Op == LeafAggSumDecimal || sp.Op == LeafAggMinDecimal || sp.Op == LeafAggMaxDecimal) &&
		st.kind == compactStreamStructural && openStructuralColumnInto(&sc.colCache, st.data, false) == nil &&
		sc.colCache.kind == StructuralALP {
		alp := &sc.colCache.alp
		if sp.Op == LeafAggCount {
			acc.Count += int64(surv)
			return true
		}
		if (alp.mode == ALPModeDecimalFOR || alp.mode == ALPModeDecimalDelta) && alp.scale <= sp.Scale {
			factor, ok := pow10Int64(int(sp.Scale - alp.scale))
			if !ok {
				return false
			}
			acc.Scale = sp.Scale
			if alp.mode == ALPModeDecimalFOR {
				aw := mask.activeWords()
				wBits := int(alp.width)
				var tmp [8]int64
				for wi := range aw {
					w := mask.words[wi]
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						row := base + wi*64 + bit
						if alp.excCount > 0 && alp.findExcIndex(uint32(row)) >= 0 {
							raw, err := alp.DecodeALPDecimalStringInto(sc.rawBuf[:0], row)
							if err != nil {
								return false
							}
							sc.rawBuf = raw
							m, ok := parseDecimalAtScale(raw, sp.Scale)
							if !ok || !aggAddInt(acc, m, sp.Op) {
								return false
							}
							continue
						}
						at := (row / 8) * wBits
						skip := row & 7
						bn := columnbatch.PackedByteLen(skip+1, wBits)
						columnbatch.UnpackFORInt64(tmp[:skip+1], alp.packed[at:at+bn], alp.base, wBits)
						scaled, ok := checkedScaleInt64(tmp[skip], factor)
						if !ok || !aggAddInt(acc, scaled, sp.Op) {
							return false
						}
					}
				}
				return true
			}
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
