package planner

import "slices"

// Fold simplifies boolean constants, double negations, De Morgan's
// laws, comparison inversions, duplicate conjuncts/disjuncts, common-factor OR
// extraction, and same-column bound tightening while strictly preserving
// SQL 3-valued (TRUE/FALSE/UNKNOWN) logic even under enclosing NOT.
func (p *Pred) Fold() *Pred {
	if p == nil {
		return nil
	}
	f, changed := p.foldChanged()
	if !changed {
		return p
	}
	return &f
}

func invertPredKind(k PredKind) (PredKind, bool) {
	switch k {
	case PredIsNull:
		return PredIsNotNull, true
	case PredIsNotNull:
		return PredIsNull, true
	case PredEq:
		return PredNeq, true
	case PredNeq:
		return PredEq, true
	case PredLt:
		return PredGte, true
	case PredLte:
		return PredGt, true
	case PredGt:
		return PredLte, true
	case PredGte:
		return PredLt, true
	default:
		return 0, false
	}
}

func (p *Pred) foldChanged() (Pred, bool) {
	switch p.Kind {
	case PredNot:
		if len(p.Kids) != 1 {
			return *p, false
		}
		inner, _ := p.Kids[0].foldChanged()
		if inv, ok := invertPredKind(inner.Kind); ok {
			return Pred{Kind: inv, Col: inner.Col, ValueJSON: inner.ValueJSON}, true
		}
		switch inner.Kind {
		case PredTrue:
			return Pred{Kind: PredFalse}, true
		case PredFalse:
			return Pred{Kind: PredTrue}, true
		case PredNot:
			if len(inner.Kids) == 1 {
				return inner.Kids[0], true
			}
		case PredColEq:
			return Pred{Kind: PredColCmp, Col: inner.Col, RightCol: inner.RightCol, RightOp: PredNeq}, true
		case PredColCmp:
			if inv, ok := invertPredKind(inner.RightOp); ok {
				if inv == PredEq {
					return Pred{Kind: PredColEq, Col: inner.Col, RightCol: inner.RightCol}, true
				}
				return Pred{Kind: PredColCmp, Col: inner.Col, RightCol: inner.RightCol, RightOp: inv}, true
			}
		case PredAnd, PredOr:
			// De Morgan: exact in 3-valued Kleene logic.
			var kidsBuf [16]Pred
			kids := kidsBuf[:0]
			if len(inner.Kids) <= len(kidsBuf) {
				kids = kidsBuf[:len(inner.Kids)]
			} else {
				kids = make([]Pred, len(inner.Kids))
			}
			for i := range inner.Kids {
				kids[i] = Pred{Kind: PredNot, Kids: inner.Kids[i : i+1]}
			}
			outKind := PredOr
			if inner.Kind == PredOr {
				outKind = PredAnd
			}
			tmp := Pred{Kind: outKind, Kids: kids}
			res, _ := tmp.foldChanged()
			return res, true
		}
		return Pred{Kind: PredNot, Kids: []Pred{inner}}, true

	case PredAnd:
		var keptBuf [16]Pred
		kept := keptBuf[:0]
		changed := false
		for i := range p.Kids {
			f, kChanged := p.Kids[i].foldChanged()
			if kChanged {
				changed = true
			}
			if f.Kind == PredTrue {
				changed = true
				continue
			}
			if f.Kind == PredFalse {
				return Pred{Kind: PredFalse}, true
			}
			if f.Kind == PredAnd {
				changed = true
				for j := range f.Kids {
					kept, _ = appendUniquePred(kept, &f.Kids[j])
				}
			} else {
				var added bool
				if kept, added = appendUniquePred(kept, &f); !added {
					changed = true
				}
			}
		}
		var simplified bool
		kept, simplified = simplifyAndThreeValued(kept)
		if simplified {
			changed = true
		}
		if len(kept) == 0 {
			return Pred{Kind: PredTrue}, true
		}
		if len(kept) == 1 {
			return kept[0], true
		}
		if !changed && len(kept) == len(p.Kids) {
			return *p, false
		}
		out := make([]Pred, len(kept))
		copy(out, kept)
		return Pred{Kind: PredAnd, Kids: out}, true

	case PredOr:
		var keptBuf [16]Pred
		kept := keptBuf[:0]
		for i := range p.Kids {
			f, _ := p.Kids[i].foldChanged()
			if f.Kind == PredFalse {
				continue
			}
			if f.Kind == PredTrue {
				return Pred{Kind: PredTrue}, true
			}
			if f.Kind == PredOr {
				for j := range f.Kids {
					kept, _ = appendUniquePred(kept, &f.Kids[j])
				}
			} else {
				kept, _ = appendUniquePred(kept, &f)
			}
		}
		if len(kept) == 0 {
			return Pred{Kind: PredFalse}, true
		}
		if len(kept) == 1 {
			return kept[0], true
		}
		return simplifyOrThreeValued(kept), true

	case PredIn:
		if len(p.ValuesJSON) == 0 {
			return Pred{Kind: PredFalse}, true
		}
		dedup := deduplicateCanonicalValues(p.ValuesJSON)
		if len(dedup) == 1 {
			return Pred{Kind: PredEq, Col: p.Col, ValueJSON: canonicalScalarOrRaw(dedup[0])}, true
		}
		if len(dedup) != len(p.ValuesJSON) {
			return Pred{Kind: PredIn, Col: p.Col, ValuesJSON: dedup}, true
		}
		return *p, false

	default:
		return *p, false
	}
}

// FoldForFilter simplifies p in a top-level filter context (WHERE,
// HAVING, or JOIN ON) where SQL UNKNOWN rejects rows identically to FALSE.
// It applies all 3-valued simplifications from Fold plus positive
// NULL-comparison folding and same-column contradiction / subsumption detection.
func (p *Pred) FoldForFilter() *Pred {
	if p == nil {
		return nil
	}
	return p.Fold().foldPositiveFilter()
}

func (p *Pred) foldPositiveFilter() *Pred {
	if p == nil {
		return nil
	}
	switch p.Kind {
	case PredEq, PredNeq, PredLt, PredLte, PredGt, PredGte, PredLike:
		if isNullScalarJSON(p.ValueJSON) {
			return FalsePred()
		}
		return p
	case PredIn:
		nonNull := canonicalizeNonNullScalars(p.ValuesJSON)
		if len(nonNull) == 0 {
			return FalsePred()
		}
		if len(nonNull) == 1 {
			return ColEqConst(p.Col, nonNull[0])
		}
		if len(nonNull) != len(p.ValuesJSON) {
			return &Pred{Kind: PredIn, Col: p.Col, ValuesJSON: nonNull}
		}
		return p
	case PredOr:
		var kidsBuf [16]Pred
		kids := kidsBuf[:0]
		for i := range p.Kids {
			fk := p.Kids[i].foldPositiveFilter()
			if fk == nil || fk.Kind == PredFalse {
				continue
			}
			if fk.Kind == PredTrue {
				return TruePred()
			}
			kids, _ = appendUniquePred(kids, fk)
		}
		if len(kids) == 0 {
			return FalsePred()
		}
		if len(kids) == 1 {
			cp := kids[0]
			return &cp
		}
		tmp := Pred{Kind: PredOr, Kids: kids}
		res, _ := tmp.foldChanged()
		return &res
	case PredAnd:
		var kidsBuf [16]Pred
		kids := kidsBuf[:0]
		for i := range p.Kids {
			fk := p.Kids[i].foldPositiveFilter()
			if fk == nil || fk.Kind == PredTrue {
				continue
			}
			if fk.Kind == PredFalse {
				return FalsePred()
			}
			if fk.Kind == PredAnd {
				for j := range fk.Kids {
					kids, _ = appendUniquePred(kids, &fk.Kids[j])
				}
			} else {
				kids, _ = appendUniquePred(kids, fk)
			}
		}
		return simplifyAndPositiveFilter(kids)
	default:
		// Do not enter PredNot: UNKNOWN inside NOT differs from FALSE.
		return p
	}
}

func appendUniquePred(dst []Pred, p *Pred) ([]Pred, bool) {
	if predSliceContains(dst, p) {
		return dst, false
	}
	return append(dst, *p), true
}

func predSliceContains(preds []Pred, target *Pred) bool {
	for i := range preds {
		if preds[i].Equal(target) {
			return true
		}
	}
	return false
}

func deduplicateCanonicalValues(vals []string) []string {
	if len(vals) <= 1 {
		return vals
	}
	var out []string
	for i, v := range vals {
		dup := false
		for j := 0; j < i; j++ {
			if equalCanonicalScalars(vals[j], v) {
				dup = true
				break
			}
		}
		if dup {
			if out == nil {
				out = make([]string, 0, len(vals)-1)
				out = append(out, vals[:i]...)
			}
			continue
		}
		if out != nil {
			out = append(out, v)
		}
	}
	if out == nil {
		return vals
	}
	return out
}

// simplifyAndThreeValued applies strictly 3-valued-exact conjunction rules:
//   - x IS NULL AND x IS NOT NULL => FALSE (both 2-valued)
//   - tighten redundant lower/upper bounds on the same column (x > 5 AND x > 10 => x > 10)
//   - collapse x >= v AND x <= v => x = v
func simplifyAndThreeValued(kids []Pred) ([]Pred, bool) {
	if len(kids) < 2 {
		return kids, false
	}
	var isNullCols, isNotNullCols ColSet
	for i := range kids {
		k := &kids[i]
		if k.Kind == PredIsNull {
			isNullCols.Add(k.Col)
		} else if k.Kind == PredIsNotNull {
			isNotNullCols.Add(k.Col)
		}
	}
	if isNullCols.Overlaps(isNotNullCols) {
		kids[0] = Pred{Kind: PredFalse}
		return kids[:1], true
	}

	// Tighten multiple lower bounds or multiple upper bounds on the same column.
	type colBounds struct {
		col          ColumnID
		loIdx, hiIdx int
		scalarRange
	}
	var boundsBuf [8]colBounds
	bounds := boundsBuf[:0]
	findBound := func(col ColumnID) *colBounds {
		var b *colBounds
		bounds, b = findOrAddCol(bounds,
			func(x *colBounds) bool { return x.col == col },
			func() colBounds { return colBounds{col: col, loIdx: -1, hiIdx: -1} },
		)
		return b
	}

	var dropBuf [16]bool
	var drop []bool
	if len(kids) <= len(dropBuf) {
		drop = dropBuf[:len(kids)]
	} else {
		drop = make([]bool, len(kids))
	}
	anyDrop := false
	for i := range kids {
		k := &kids[i]
		if k.ValueJSON == "" || isNullScalarJSON(k.ValueJSON) {
			continue
		}
		switch k.Kind {
		case PredGt, PredGte:
			b := findBound(k.Col)
			inc := k.Kind == PredGte
			if !b.hasLo {
				b.hasLo, b.loIdx, b.loVal, b.loInc = true, i, k.ValueJSON, inc
			} else if cmp, err := compareScalarJSON(k.ValueJSON, b.loVal); err == nil {
				if cmp > 0 || (cmp == 0 && !inc) {
					drop[b.loIdx], anyDrop = true, true
					b.loIdx, b.loVal, b.loInc = i, k.ValueJSON, inc
				} else {
					drop[i], anyDrop = true, true
				}
			}
		case PredLt, PredLte:
			b := findBound(k.Col)
			inc := k.Kind == PredLte
			if !b.hasHi {
				b.hasHi, b.hiIdx, b.hiVal, b.hiInc = true, i, k.ValueJSON, inc
			} else if cmp, err := compareScalarJSON(k.ValueJSON, b.hiVal); err == nil {
				if cmp < 0 || (cmp == 0 && !inc) {
					drop[b.hiIdx], anyDrop = true, true
					b.hiIdx, b.hiVal, b.hiInc = i, k.ValueJSON, inc
				} else {
					drop[i], anyDrop = true, true
				}
			}
		}
	}

	// Collapse x >= v AND x <= v into x = v (3-valued exact: both UNKNOWN when x is NULL).
	var extraBuf [4]Pred
	extra := extraBuf[:0]
	for i := range bounds {
		b := &bounds[i]
		if b.hasLo && b.hasHi && b.loInc && b.hiInc {
			if cmp, err := compareScalarJSON(b.loVal, b.hiVal); err == nil && cmp == 0 {
				drop[b.loIdx] = true
				drop[b.hiIdx] = true
				anyDrop = true
				eq := Pred{Kind: PredEq, Col: b.col, ValueJSON: canonicalScalarOrRaw(b.loVal)}
				if !predSliceContains(kids, &eq) {
					extra = append(extra, eq)
				}
			}
		}
	}
	if !anyDrop && len(extra) == 0 {
		return kids, false
	}
	dst := 0
	for i := range kids {
		if !drop[i] {
			kids[dst] = kids[i]
			dst++
		}
	}
	kids = kids[:dst]
	for i := range extra {
		if !predSliceContains(kids, &extra[i]) {
			kids = append(kids, extra[i])
		}
	}
	return kids, true
}

// simplifyOrThreeValued applies strictly 3-valued-exact disjunction rules:
//   - x IS NULL OR x IS NOT NULL => TRUE (both 2-valued)
//   - merge same-column equalities/INs: x = 1 OR x = 2 => x IN (1, 2)
//   - common-factor extraction: (A AND B) OR (A AND C) => A AND (B OR C)
//     (and absorption: A OR (A AND B) => A)
func simplifyOrThreeValued(kids []Pred) Pred {
	var isNullCols, isNotNullCols ColSet
	for i := range kids {
		k := &kids[i]
		if k.Kind == PredIsNull {
			isNullCols.Add(k.Col)
		} else if k.Kind == PredIsNotNull {
			isNotNullCols.Add(k.Col)
		}
	}
	if isNullCols.Overlaps(isNotNullCols) {
		return Pred{Kind: PredTrue}
	}

	// Merge same-column Eq/In disjuncts into a single PredIn.
	type colEqGroup struct {
		col    ColumnID
		first  int
		count  int
		values []string
	}
	var eqGroups []colEqGroup
	addEqVal := func(col ColumnID, idx int, vals ...string) bool {
		var g *colEqGroup
		eqGroups, g = findOrAddCol(eqGroups,
			func(x *colEqGroup) bool { return x.col == col },
			func() colEqGroup { return colEqGroup{col: col, first: idx} },
		)
		g.count++
		for _, v := range vals {
			if !slices.Contains(g.values, v) {
				g.values = append(g.values, v)
			}
		}
		return g.count >= 2
	}
	mergedEq := false
	for i := range kids {
		k := &kids[i]
		if k.Kind == PredEq && k.ValueJSON != "" {
			mergedEq = addEqVal(k.Col, i, k.ValueJSON) || mergedEq
		} else if k.Kind == PredIn && len(k.ValuesJSON) > 0 {
			mergedEq = addEqVal(k.Col, i, k.ValuesJSON...) || mergedEq
		}
	}
	if mergedEq {
		out := make([]Pred, 0, len(kids))
		for i := range kids {
			k := &kids[i]
			if (k.Kind == PredEq && k.ValueJSON != "") || (k.Kind == PredIn && len(k.ValuesJSON) > 0) {
				var g *colEqGroup
				for gi := range eqGroups {
					if eqGroups[gi].col == k.Col {
						g = &eqGroups[gi]
						break
					}
				}
				if g != nil && g.count >= 2 {
					if g.first == i {
						if len(g.values) == 1 {
							out = append(out, Pred{Kind: PredEq, Col: g.col, ValueJSON: canonicalScalarOrRaw(g.values[0])})
						} else {
							out = append(out, Pred{Kind: PredIn, Col: g.col, ValuesJSON: g.values})
						}
					}
					continue
				}
			}
			out = append(out, *k)
		}
		if len(out) == 1 {
			return out[0]
		}
		kids = out
	}

	// Common-factor extraction across all disjuncts:
	// (A AND B) OR (A AND C) => A AND (B OR C); A OR (A AND B) => A.
	hasAnd := false
	for i := range kids {
		if kids[i].Kind == PredAnd {
			hasAnd = true
			break
		}
	}
	if hasAnd && len(kids) >= 2 {
		type branchSpan struct{ off, ln int }
		var spanBuf [8]branchSpan
		spans := spanBuf[:0]
		if len(kids) > len(spanBuf) {
			spans = make([]branchSpan, 0, len(kids))
		}
		var flatBuf [32]Pred
		flat := flatBuf[:0]
		for i := range kids {
			off := len(flat)
			flat = AppendConjuncts(flat, &kids[i])
			spans = append(spans, branchSpan{off: off, ln: len(flat) - off})
		}
		var commonBuf [8]Pred
		common := commonBuf[:0]
		first := flat[spans[0].off : spans[0].off+spans[0].ln]
		for i := range first {
			cand := &first[i]
			inAll := true
			for bi := 1; bi < len(spans); bi++ {
				sp := spans[bi]
				if !predSliceContains(flat[sp.off:sp.off+sp.ln], cand) {
					inAll = false
					break
				}
			}
			if inAll && !predSliceContains(common, cand) {
				common = append(common, *cand)
			}
		}
		if len(common) > 0 {
			remBranches := make([]Pred, 0, len(spans))
			absorbed := false
			for _, sp := range spans {
				conj := flat[sp.off : sp.off+sp.ln]
				var rem []Pred
				for j := range conj {
					if !predSliceContains(common, &conj[j]) {
						rem = append(rem, conj[j])
					}
				}
				if len(rem) == 0 {
					// One branch was identically `common`: A OR (A AND B) == A!
					absorbed = true
					break
				}
				if len(rem) == 1 {
					remBranches = append(remBranches, rem[0])
				} else {
					remBranches = append(remBranches, Pred{Kind: PredAnd, Kids: rem})
				}
			}
			if absorbed {
				res, _ := (&Pred{Kind: PredAnd, Kids: slices.Clone(common)}).foldChanged()
				return res
			}
			orPart, _ := (&Pred{Kind: PredOr, Kids: remBranches}).foldChanged()
			all := append(slices.Clone(common), orPart)
			res, _ := (&Pred{Kind: PredAnd, Kids: all}).foldChanged()
			return res
		}
	}

	if len(kids) == 1 {
		return kids[0]
	}
	outKids := make([]Pred, len(kids))
	copy(outKids, kids)
	return Pred{Kind: PredOr, Kids: outKids}
}

// filterDomain tracks the values a single column can still take in an AND.
type filterDomain struct {
	scalarDomain
	col       ColumnID
	hasIsNull bool
	hasStrict bool
	emitted   bool
}

// simplifyAndPositiveFilter detects same-column contradictions (returning
// PredFalse) and drops subsumed redundant predicates in a positive filter
// context (where SQL UNKNOWN rejects rows identically to FALSE).
func simplifyAndPositiveFilter(kids []Pred) *Pred {
	if len(kids) == 0 {
		return TruePred()
	}
	if len(kids) == 1 {
		cp := kids[0]
		return &cp
	}

	var statesBuf [8]filterDomain
	states := statesBuf[:0]
	findState := func(col ColumnID) *filterDomain {
		var st *filterDomain
		states, st = findOrAddCol(states,
			func(s *filterDomain) bool { return s.col == col },
			func() filterDomain { return filterDomain{col: col} },
		)
		return st
	}
	for i := range kids {
		k := &kids[i]
		switch k.Kind {
		case PredIsNull:
			findState(k.Col).hasIsNull = true
		case PredEq:
			st := findState(k.Col)
			st.hasStrict = true
			if k.ValueJSON != "" && !st.addEqSingle(k.ValueJSON) {
				return FalsePred()
			}
		case PredIn:
			st := findState(k.Col)
			st.hasStrict = true
			if !st.addEqValues(k.ValuesJSON) {
				return FalsePred()
			}
		case PredGt, PredGte, PredLt, PredLte:
			st := findState(k.Col)
			st.hasStrict = true
			if k.ValueJSON != "" {
				if isNullScalarJSON(k.ValueJSON) {
					return FalsePred()
				}
				st.addComparison(k)
			}
		case PredNeq:
			st := findState(k.Col)
			st.hasStrict = true
			if k.ValueJSON != "" && !st.addNeq(k.ValueJSON) {
				return FalsePred()
			}
		case PredLike:
			st := findState(k.Col)
			st.hasStrict = true
			if k.ValueJSON != "" && !st.addLike(k.ValueJSON) {
				return FalsePred()
			}
		case PredColEq, PredColCmp:
			findState(k.Col).hasStrict = true
			if k.RightCol != k.Col {
				findState(k.RightCol).hasStrict = true
			}
		}
	}

	// Validate contradictions per column and narrow finite Eq/In sets.
	for i := range states {
		st := &states[i]
		if (st.hasIsNull && st.hasStrict) || st.empty() || (st.hasEq && !st.narrowEq()) {
			return FalsePred()
		}
	}

	// Build final deduplicated, subsumption-pruned conjunct list.
	var outBuf [16]Pred
	out := outBuf[:0]
	for i := range kids {
		k := &kids[i]
		var st *filterDomain
		switch k.Kind {
		case PredEq, PredIn, PredLt, PredLte, PredGt, PredGte, PredNeq, PredLike, PredIsNotNull, PredIsNull:
			for si := range states {
				if states[si].col == k.Col {
					st = &states[si]
					break
				}
			}
		}
		if st != nil {
			// Drop IS NOT NULL when any strict predicate already rejects NULL on k.Col.
			if k.Kind == PredIsNotNull && st.hasStrict {
				continue
			}
			// When a finite Eq/In domain exists on k.Col, emit the narrowed Eq/In once
			// and drop subsumed range/Neq/Like predicates on the same column.
			if st.hasEq {
				switch k.Kind {
				case PredEq, PredIn:
					if !st.emitted {
						st.emitted = true
						var p Pred
						if len(st.eqVals) == 0 {
							p = Pred{Kind: PredEq, Col: st.col, ValueJSON: canonicalScalarOrRaw(st.eqSingle)}
						} else if len(st.eqVals) == 1 {
							p = Pred{Kind: PredEq, Col: st.col, ValueJSON: canonicalScalarOrRaw(st.eqVals[0])}
						} else {
							p = Pred{Kind: PredIn, Col: st.col, ValuesJSON: slices.Clone(st.eqVals)}
						}
						if !predSliceContains(out, &p) {
							out = append(out, p)
						}
					}
					continue
				case PredLt, PredLte, PredGt, PredGte, PredNeq, PredLike:
					if k.ValueJSON != "" {
						continue
					}
				}
			}
		}
		out, _ = appendUniquePred(out, k)
	}
	if len(out) == 0 {
		return TruePred()
	}
	if len(out) == 1 {
		cp := out[0]
		return &cp
	}
	res := make([]Pred, len(out))
	copy(res, out)
	return &Pred{Kind: PredAnd, Kids: res}
}
