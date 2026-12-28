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

func (p *Pred) foldChanged() (Pred, bool) {
	switch p.Kind {
	case PredNot:
		if len(p.Kids) != 1 {
			return *p, false
		}
		inner, _ := p.Kids[0].foldChanged()
		switch inner.Kind {
		case PredTrue:
			return Pred{Kind: PredFalse}, true
		case PredFalse:
			return Pred{Kind: PredTrue}, true
		case PredNot:
			if len(inner.Kids) == 1 {
				return inner.Kids[0], true
			}
		case PredIsNull:
			return Pred{Kind: PredIsNotNull, Col: inner.Col}, true
		case PredIsNotNull:
			return Pred{Kind: PredIsNull, Col: inner.Col}, true
		case PredEq:
			return Pred{Kind: PredNeq, Col: inner.Col, ValueJSON: inner.ValueJSON}, true
		case PredNeq:
			return Pred{Kind: PredEq, Col: inner.Col, ValueJSON: inner.ValueJSON}, true
		case PredLt:
			return Pred{Kind: PredGte, Col: inner.Col, ValueJSON: inner.ValueJSON}, true
		case PredLte:
			return Pred{Kind: PredGt, Col: inner.Col, ValueJSON: inner.ValueJSON}, true
		case PredGt:
			return Pred{Kind: PredLte, Col: inner.Col, ValueJSON: inner.ValueJSON}, true
		case PredGte:
			return Pred{Kind: PredLt, Col: inner.Col, ValueJSON: inner.ValueJSON}, true
		case PredColEq:
			return Pred{Kind: PredColCmp, Col: inner.Col, RightCol: inner.RightCol, RightOp: PredNeq}, true
		case PredColCmp:
			switch inner.RightOp {
			case PredNeq:
				return Pred{Kind: PredColEq, Col: inner.Col, RightCol: inner.RightCol}, true
			case PredLt:
				return Pred{Kind: PredColCmp, Col: inner.Col, RightCol: inner.RightCol, RightOp: PredGte}, true
			case PredLte:
				return Pred{Kind: PredColCmp, Col: inner.Col, RightCol: inner.RightCol, RightOp: PredGt}, true
			case PredGt:
				return Pred{Kind: PredColCmp, Col: inner.Col, RightCol: inner.RightCol, RightOp: PredLte}, true
			case PredGte:
				return Pred{Kind: PredColCmp, Col: inner.Col, RightCol: inner.RightCol, RightOp: PredLt}, true
			}
		case PredAnd:
			// De Morgan: NOT (a AND b) == (NOT a) OR (NOT b) (exact in 3-valued Kleene logic).
			var kidsBuf [16]Pred
			var kids []Pred
			if len(inner.Kids) <= len(kidsBuf) {
				kids = kidsBuf[:len(inner.Kids)]
			} else {
				kids = make([]Pred, len(inner.Kids))
			}
			for i := range inner.Kids {
				kids[i] = Pred{Kind: PredNot, Kids: inner.Kids[i : i+1]}
			}
			tmp := Pred{Kind: PredOr, Kids: kids}
			res, _ := tmp.foldChanged()
			return res, true
		case PredOr:
			// De Morgan: NOT (a OR b) == (NOT a) AND (NOT b) (exact in 3-valued Kleene logic).
			var kidsBuf [16]Pred
			var kids []Pred
			if len(inner.Kids) <= len(kidsBuf) {
				kids = kidsBuf[:len(inner.Kids)]
			} else {
				kids = make([]Pred, len(inner.Kids))
			}
			for i := range inner.Kids {
				kids[i] = Pred{Kind: PredNot, Kids: inner.Kids[i : i+1]}
			}
			tmp := Pred{Kind: PredAnd, Kids: kids}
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
					sub := &f.Kids[j]
					if !predSliceContains(kept, sub) {
						kept = append(kept, *sub)
					}
				}
			} else if !predSliceContains(kept, &f) {
				kept = append(kept, f)
			} else {
				changed = true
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
					sub := &f.Kids[j]
					if !predSliceContains(kept, sub) {
						kept = append(kept, *sub)
					}
				}
			} else if !predSliceContains(kept, &f) {
				kept = append(kept, f)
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
			if !predSliceContains(kids, fk) {
				kids = append(kids, *fk)
			}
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
					sub := &fk.Kids[j]
					if !predSliceContains(kids, sub) {
						kids = append(kids, *sub)
					}
				}
			} else if !predSliceContains(kids, fk) {
				kids = append(kids, *fk)
			}
		}
		return simplifyAndPositiveFilter(kids)
	default:
		// Do not enter PredNot: UNKNOWN inside NOT differs from FALSE.
		return p
	}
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
		col   ColumnID
		hasLo bool
		loIdx int
		loVal string
		loInc bool
		hasHi bool
		hiIdx int
		hiVal string
		hiInc bool
	}
	var boundsBuf [8]colBounds
	bounds := boundsBuf[:0]
	findBoundIdx := func(col ColumnID) int {
		for i := range bounds {
			if bounds[i].col == col {
				return i
			}
		}
		bounds = append(bounds, colBounds{col: col, loIdx: -1, hiIdx: -1})
		return len(bounds) - 1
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
		switch k.Kind {
		case PredGt, PredGte:
			if k.ValueJSON == "" || isNullScalarJSON(k.ValueJSON) {
				continue
			}
			b := &bounds[findBoundIdx(k.Col)]
			inc := k.Kind == PredGte
			if !b.hasLo {
				b.hasLo, b.loIdx, b.loVal, b.loInc = true, i, k.ValueJSON, inc
			} else if cmp, err := compareScalarJSON(k.ValueJSON, b.loVal); err == nil {
				if cmp > 0 || (cmp == 0 && !inc) {
					drop[b.loIdx] = true
					anyDrop = true
					b.loIdx, b.loVal, b.loInc = i, k.ValueJSON, inc
				} else {
					drop[i] = true
					anyDrop = true
				}
			}
		case PredLt, PredLte:
			if k.ValueJSON == "" || isNullScalarJSON(k.ValueJSON) {
				continue
			}
			b := &bounds[findBoundIdx(k.Col)]
			inc := k.Kind == PredLte
			if !b.hasHi {
				b.hasHi, b.hiIdx, b.hiVal, b.hiInc = true, i, k.ValueJSON, inc
			} else if cmp, err := compareScalarJSON(k.ValueJSON, b.hiVal); err == nil {
				if cmp < 0 || (cmp == 0 && !inc) {
					drop[b.hiIdx] = true
					anyDrop = true
					b.hiIdx, b.hiVal, b.hiInc = i, k.ValueJSON, inc
				} else {
					drop[i] = true
					anyDrop = true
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
	findEqGroup := func(col ColumnID, idx int) *colEqGroup {
		for i := range eqGroups {
			if eqGroups[i].col == col {
				return &eqGroups[i]
			}
		}
		eqGroups = append(eqGroups, colEqGroup{col: col, first: idx})
		return &eqGroups[len(eqGroups)-1]
	}
	mergedEq := false
	for i := range kids {
		k := &kids[i]
		switch k.Kind {
		case PredEq:
			if k.ValueJSON != "" {
				g := findEqGroup(k.Col, i)
				g.count++
				if !slices.Contains(g.values, k.ValueJSON) {
					g.values = append(g.values, k.ValueJSON)
				}
				if g.count >= 2 {
					mergedEq = true
				}
			}
		case PredIn:
			if len(k.ValuesJSON) > 0 {
				g := findEqGroup(k.Col, i)
				g.count++
				for _, v := range k.ValuesJSON {
					if !slices.Contains(g.values, v) {
						g.values = append(g.values, v)
					}
				}
				if g.count >= 2 {
					mergedEq = true
				}
			}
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
				commonCopy := make([]Pred, len(common))
				copy(commonCopy, common)
				tmp := Pred{Kind: PredAnd, Kids: commonCopy}
				res, _ := tmp.foldChanged()
				return res
			}
			orTmp := Pred{Kind: PredOr, Kids: remBranches}
			orPart, _ := orTmp.foldChanged()
			all := make([]Pred, len(common)+1)
			copy(all, common)
			all[len(common)] = orPart
			andTmp := Pred{Kind: PredAnd, Kids: all}
			res, _ := andTmp.foldChanged()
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
	singleVal string
	vals      []string
	neqVals   []string
	likePats  []string
	scalarRange
	col          ColumnID
	hasIsNull    bool
	hasStrict    bool
	hasFiniteSet bool
	hasSingle    bool
	emitted      bool
}

func (d *filterDomain) allows(v string) bool {
	if !d.contains(v) {
		return false
	}
	for _, excluded := range d.neqVals {
		if equalCanonicalScalars(v, excluded) {
			return false
		}
	}
	if len(d.likePats) > 0 {
		if decoded, ok := decodeCanonicalJSONString(v); ok {
			for _, pattern := range d.likePats {
				if !sqlLikeMatch(decoded, rawLikePattern(pattern)) {
					return false
				}
			}
		}
	}
	return true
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
	for i := range kids {
		k := &kids[i]
		var st *filterDomain
		switch k.Kind {
		case PredIsNull, PredEq, PredIn, PredNeq, PredLt, PredLte, PredGt, PredGte, PredLike:
			conjIdx := -1
			for j := range states {
				if states[j].col == k.Col {
					conjIdx = j
					break
				}
			}
			if conjIdx < 0 {
				conjIdx = len(states)
				states = append(states, filterDomain{col: k.Col})
			}
			st = &states[conjIdx]
		}
		switch k.Kind {
		case PredIsNull:
			st.hasIsNull = true
		case PredIsNotNull:
			// Does not set hasStrict for itself alone, but conflicts with IS NULL.
		case PredEq:
			st.hasStrict = true
			if k.ValueJSON == "" {
				continue
			}
			if isNullScalarJSON(k.ValueJSON) {
				return FalsePred()
			}
			if !st.hasFiniteSet {
				st.hasFiniteSet = true
				st.hasSingle = true
				st.singleVal = k.ValueJSON
			} else if st.hasSingle {
				if !equalCanonicalScalars(st.singleVal, k.ValueJSON) {
					return FalsePred()
				}
			} else {
				var eqOne [1]string
				eqOne[0] = k.ValueJSON
				st.vals = intersectCanonicalScalars(st.vals, eqOne[:])
				if len(st.vals) == 0 {
					return FalsePred()
				}
			}
		case PredIn:
			st.hasStrict = true
			nonNull := canonicalizeNonNullScalars(k.ValuesJSON)
			if len(nonNull) == 0 {
				return FalsePred()
			}
			if !st.hasFiniteSet {
				st.hasFiniteSet = true
				st.vals = nonNull
			} else if st.hasSingle {
				var eqOne [1]string
				eqOne[0] = st.singleVal
				st.vals = intersectCanonicalScalars(eqOne[:], nonNull)
				st.hasSingle = false
				if len(st.vals) == 0 {
					return FalsePred()
				}
			} else {
				st.vals = intersectCanonicalScalars(st.vals, nonNull)
				if len(st.vals) == 0 {
					return FalsePred()
				}
			}
		case PredGt, PredGte, PredLt, PredLte:
			st.hasStrict = true
			if k.ValueJSON == "" {
				continue
			}
			if isNullScalarJSON(k.ValueJSON) {
				return FalsePred()
			}
			st.addComparison(k)
		case PredNeq:
			st.hasStrict = true
			if k.ValueJSON != "" {
				if isNullScalarJSON(k.ValueJSON) {
					return FalsePred()
				}
				st.neqVals = append(st.neqVals, k.ValueJSON)
			}
		case PredLike:
			st.hasStrict = true
			if k.ValueJSON != "" {
				if isNullScalarJSON(k.ValueJSON) {
					return FalsePred()
				}
				st.likePats = append(st.likePats, k.ValueJSON)
			}
		case PredColEq, PredColCmp:
			li := -1
			ri := -1
			for j := range states {
				if states[j].col == k.Col {
					li = j
				}
				if states[j].col == k.RightCol {
					ri = j
				}
			}
			if li < 0 {
				li = len(states)
				states = append(states, filterDomain{col: k.Col})
			}
			states[li].hasStrict = true
			if ri < 0 {
				if k.RightCol == k.Col {
					ri = li
				} else {
					ri = len(states)
					states = append(states, filterDomain{col: k.RightCol})
				}
			}
			states[ri].hasStrict = true
		}
	}

	// Validate contradictions per column and narrow finite Eq/In sets.
	for i := range states {
		st := &states[i]
		if st.hasIsNull && st.hasStrict {
			return FalsePred()
		}
		if st.empty() {
			return FalsePred()
		}
		if !st.hasFiniteSet {
			continue
		}
		if st.hasSingle {
			if !st.allows(st.singleVal) {
				return FalsePred()
			}
			continue
		}
		filtered := st.vals[:0]
		for _, v := range st.vals {
			if st.allows(v) {
				filtered = append(filtered, v)
			}
		}
		st.vals = filtered
		if len(st.vals) == 0 {
			return FalsePred()
		}
	}

	// Build final deduplicated, subsumption-pruned conjunct list.
	var outBuf [16]Pred
	out := outBuf[:0]
	for i := range kids {
		k := &kids[i]
		var st *filterDomain
		if k.Kind == PredEq || k.Kind == PredIn || k.Kind == PredLt || k.Kind == PredLte ||
			k.Kind == PredGt || k.Kind == PredGte || k.Kind == PredNeq || k.Kind == PredLike ||
			k.Kind == PredIsNotNull || k.Kind == PredIsNull {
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
			if st.hasFiniteSet {
				switch k.Kind {
				case PredEq, PredIn:
					if !st.emitted {
						st.emitted = true
						var p Pred
						if st.hasSingle {
							p = Pred{Kind: PredEq, Col: st.col, ValueJSON: canonicalScalarOrRaw(st.singleVal)}
						} else if len(st.vals) == 1 {
							p = Pred{Kind: PredEq, Col: st.col, ValueJSON: canonicalScalarOrRaw(st.vals[0])}
						} else {
							p = Pred{Kind: PredIn, Col: st.col, ValuesJSON: slices.Clone(st.vals)}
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
		if !predSliceContains(out, k) {
			out = append(out, *k)
		}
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
