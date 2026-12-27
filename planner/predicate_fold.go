package planner

import "slices"

// FoldPredicate simplifies boolean constants, double negations, De Morgan's
// laws, comparison inversions, duplicate conjuncts/disjuncts, common-factor OR
// extraction, and same-column bound tightening while strictly preserving
// SQL 3-valued (TRUE/FALSE/UNKNOWN) logic even under enclosing NOT.
func FoldPredicate(p *Pred) *Pred {
	if p == nil {
		return nil
	}
	switch p.Kind {
	case PredNot:
		if len(p.Kids) != 1 {
			return p
		}
		inner := FoldPredicate(p.Kids[0])
		if inner == nil {
			return p
		}
		switch inner.Kind {
		case PredTrue:
			return FalsePred()
		case PredFalse:
			return TruePred()
		case PredNot:
			if len(inner.Kids) == 1 {
				return inner.Kids[0]
			}
		case PredIsNull:
			return ColIsNotNull(inner.Col)
		case PredIsNotNull:
			return ColIsNull(inner.Col)
		case PredEq:
			return &Pred{Kind: PredNeq, Col: inner.Col, ValueJSON: inner.ValueJSON}
		case PredNeq:
			return &Pred{Kind: PredEq, Col: inner.Col, ValueJSON: inner.ValueJSON}
		case PredLt:
			return &Pred{Kind: PredGte, Col: inner.Col, ValueJSON: inner.ValueJSON}
		case PredLte:
			return &Pred{Kind: PredGt, Col: inner.Col, ValueJSON: inner.ValueJSON}
		case PredGt:
			return &Pred{Kind: PredLte, Col: inner.Col, ValueJSON: inner.ValueJSON}
		case PredGte:
			return &Pred{Kind: PredLt, Col: inner.Col, ValueJSON: inner.ValueJSON}
		case PredColEq:
			return &Pred{Kind: PredColCmp, Col: inner.Col, RightCol: inner.RightCol, RightOp: PredNeq}
		case PredColCmp:
			switch inner.RightOp {
			case PredNeq:
				return ColEqCol(inner.Col, inner.RightCol)
			case PredLt:
				return &Pred{Kind: PredColCmp, Col: inner.Col, RightCol: inner.RightCol, RightOp: PredGte}
			case PredLte:
				return &Pred{Kind: PredColCmp, Col: inner.Col, RightCol: inner.RightCol, RightOp: PredGt}
			case PredGt:
				return &Pred{Kind: PredColCmp, Col: inner.Col, RightCol: inner.RightCol, RightOp: PredLte}
			case PredGte:
				return &Pred{Kind: PredColCmp, Col: inner.Col, RightCol: inner.RightCol, RightOp: PredLt}
			}
		case PredAnd:
			// De Morgan: NOT (a AND b) == (NOT a) OR (NOT b) (exact in 3-valued Kleene logic).
			kids := make([]*Pred, len(inner.Kids))
			for i, k := range inner.Kids {
				kids[i] = NotPred(k)
			}
			return FoldPredicate(&Pred{Kind: PredOr, Kids: kids})
		case PredOr:
			// De Morgan: NOT (a OR b) == (NOT a) AND (NOT b) (exact in 3-valued Kleene logic).
			kids := make([]*Pred, len(inner.Kids))
			for i, k := range inner.Kids {
				kids[i] = NotPred(k)
			}
			return FoldPredicate(&Pred{Kind: PredAnd, Kids: kids})
		}
		return NotPred(inner)

	case PredAnd:
		var keptBuf [16]*Pred
		kept := keptBuf[:0]
		changed := false
		for _, kid := range p.Kids {
			f := FoldPredicate(kid)
			if f != kid {
				changed = true
			}
			if f == nil || f.Kind == PredTrue {
				changed = true
				continue
			}
			if f.Kind == PredFalse {
				return FalsePred()
			}
			if f.Kind == PredAnd {
				changed = true
				for _, sub := range f.Kids {
					if !predSliceContains(kept, sub) {
						kept = append(kept, sub)
					}
				}
			} else if !predSliceContains(kept, f) {
				kept = append(kept, f)
			} else {
				changed = true
			}
		}
		kept = simplifyAndThreeValued(kept)
		if len(kept) == 0 {
			return TruePred()
		}
		if len(kept) == 1 {
			return kept[0]
		}
		if !changed && len(kept) == len(p.Kids) {
			same := true
			for i := range kept {
				if kept[i] != p.Kids[i] {
					same = false
					break
				}
			}
			if same {
				return p
			}
		}
		out := make([]*Pred, len(kept))
		copy(out, kept)
		return &Pred{Kind: PredAnd, Kids: out}

	case PredOr:
		var keptBuf [16]*Pred
		kept := keptBuf[:0]
		for _, kid := range p.Kids {
			f := FoldPredicate(kid)
			if f == nil || f.Kind == PredFalse {
				continue
			}
			if f.Kind == PredTrue {
				return TruePred()
			}
			if f.Kind == PredOr {
				for _, sub := range f.Kids {
					if !predSliceContains(kept, sub) {
						kept = append(kept, sub)
					}
				}
			} else if !predSliceContains(kept, f) {
				kept = append(kept, f)
			}
		}
		if len(kept) == 0 {
			return FalsePred()
		}
		if len(kept) == 1 {
			return kept[0]
		}
		return simplifyOrThreeValued(kept)

	case PredIn:
		if len(p.ValuesJSON) == 0 {
			return FalsePred()
		}
		dedup := deduplicateCanonicalValues(p.ValuesJSON)
		if len(dedup) == 1 {
			return ColEqConst(p.Col, dedup[0])
		}
		if len(dedup) != len(p.ValuesJSON) {
			return &Pred{Kind: PredIn, Col: p.Col, ValuesJSON: dedup}
		}
		return p

	default:
		return p
	}
}

// FoldPredicateForFilter simplifies p in a top-level filter context (WHERE,
// HAVING, or JOIN ON) where SQL UNKNOWN rejects rows identically to FALSE.
// It applies all 3-valued simplifications from FoldPredicate plus positive
// NULL-comparison folding and same-column contradiction / subsumption detection.
func FoldPredicateForFilter(p *Pred) *Pred {
	if p == nil {
		return nil
	}
	return foldPositiveFilter(FoldPredicate(p))
}

func foldPositiveFilter(p *Pred) *Pred {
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
		var kidsBuf [16]*Pred
		kids := kidsBuf[:0]
		for _, k := range p.Kids {
			fk := foldPositiveFilter(k)
			if fk == nil || fk.Kind == PredFalse {
				continue
			}
			if fk.Kind == PredTrue {
				return TruePred()
			}
			if !predSliceContains(kids, fk) {
				kids = append(kids, fk)
			}
		}
		if len(kids) == 0 {
			return FalsePred()
		}
		if len(kids) == 1 {
			return kids[0]
		}
		out := make([]*Pred, len(kids))
		copy(out, kids)
		return FoldPredicate(&Pred{Kind: PredOr, Kids: out})
	case PredAnd:
		var kidsBuf [16]*Pred
		kids := kidsBuf[:0]
		for _, k := range p.Kids {
			fk := foldPositiveFilter(k)
			if fk == nil || fk.Kind == PredTrue {
				continue
			}
			if fk.Kind == PredFalse {
				return FalsePred()
			}
			if fk.Kind == PredAnd {
				for _, sub := range fk.Kids {
					if !predSliceContains(kids, sub) {
						kids = append(kids, sub)
					}
				}
			} else if !predSliceContains(kids, fk) {
				kids = append(kids, fk)
			}
		}
		return simplifyAndPositiveFilter(kids)
	default:
		// Do not enter PredNot: UNKNOWN inside NOT differs from FALSE.
		return p
	}
}

func predSliceContains(preds []*Pred, target *Pred) bool {
	for _, p := range preds {
		if p.Equal(target) {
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
func simplifyAndThreeValued(kids []*Pred) []*Pred {
	if len(kids) < 2 {
		return kids
	}
	var isNullCols, isNotNullCols ColSet
	for _, k := range kids {
		if k.Kind == PredIsNull {
			isNullCols.Add(k.Col)
		} else if k.Kind == PredIsNotNull {
			isNotNullCols.Add(k.Col)
		}
	}
	if isNullCols.Overlaps(isNotNullCols) {
		return []*Pred{FalsePred()}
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
	for i, k := range kids {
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
	var extra []*Pred
	for i := range bounds {
		b := &bounds[i]
		if b.hasLo && b.hasHi && b.loInc && b.hiInc {
			if cmp, err := compareScalarJSON(b.loVal, b.hiVal); err == nil && cmp == 0 {
				drop[b.loIdx] = true
				drop[b.hiIdx] = true
				anyDrop = true
				eq := ColEqConst(b.col, b.loVal)
				if !predSliceContains(kids, eq) {
					extra = append(extra, eq)
				}
			}
		}
	}
	if !anyDrop && len(extra) == 0 {
		return kids
	}
	var outBuf [16]*Pred
	var out []*Pred
	if len(kids)+len(extra) <= len(outBuf) {
		out = outBuf[:0]
	} else {
		out = make([]*Pred, 0, len(kids)+len(extra))
	}
	for i, k := range kids {
		if !drop[i] {
			out = append(out, k)
		}
	}
	for _, e := range extra {
		if !predSliceContains(out, e) {
			out = append(out, e)
		}
	}
	return out
}

// simplifyOrThreeValued applies strictly 3-valued-exact disjunction rules:
//   - x IS NULL OR x IS NOT NULL => TRUE (both 2-valued)
//   - merge same-column equalities/INs: x = 1 OR x = 2 => x IN (1, 2)
//   - common-factor extraction: (A AND B) OR (A AND C) => A AND (B OR C)
//     (and absorption: A OR (A AND B) => A)
func simplifyOrThreeValued(kids []*Pred) *Pred {
	var isNullCols, isNotNullCols ColSet
	for _, k := range kids {
		if k.Kind == PredIsNull {
			isNullCols.Add(k.Col)
		} else if k.Kind == PredIsNotNull {
			isNotNullCols.Add(k.Col)
		}
	}
	if isNullCols.Overlaps(isNotNullCols) {
		return TruePred()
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
	for i, k := range kids {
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
		out := make([]*Pred, 0, len(kids))
		for i, k := range kids {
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
							out = append(out, ColEqConst(g.col, g.values[0]))
						} else {
							out = append(out, &Pred{Kind: PredIn, Col: g.col, ValuesJSON: g.values})
						}
					}
					continue
				}
			}
			out = append(out, k)
		}
		if len(out) == 1 {
			return out[0]
		}
		kids = out
	}

	// Common-factor extraction across all disjuncts:
	// (A AND B) OR (A AND C) => A AND (B OR C); A OR (A AND B) => A.
	hasAnd := false
	for _, k := range kids {
		if k.Kind == PredAnd {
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
		var flatBuf [32]*Pred
		flat := flatBuf[:0]
		for _, k := range kids {
			off := len(flat)
			flat = AppendConjuncts(flat, k)
			spans = append(spans, branchSpan{off: off, ln: len(flat) - off})
		}
		var commonBuf [8]*Pred
		common := commonBuf[:0]
		first := flat[spans[0].off : spans[0].off+spans[0].ln]
		for _, cand := range first {
			inAll := true
			for bi := 1; bi < len(spans); bi++ {
				sp := spans[bi]
				if !predSliceContains(flat[sp.off:sp.off+sp.ln], cand) {
					inAll = false
					break
				}
			}
			if inAll && !predSliceContains(common, cand) {
				common = append(common, cand)
			}
		}
		if len(common) > 0 {
			var remBranches []*Pred
			absorbed := false
			for _, sp := range spans {
				conj := flat[sp.off : sp.off+sp.ln]
				var rem []*Pred
				for _, c := range conj {
					if !predSliceContains(common, c) {
						rem = append(rem, c)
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
					remBranches = append(remBranches, &Pred{Kind: PredAnd, Kids: rem})
				}
			}
			if absorbed {
				commonCopy := make([]*Pred, len(common))
				copy(commonCopy, common)
				return FoldPredicate(&Pred{Kind: PredAnd, Kids: commonCopy})
			}
			orPart := FoldPredicate(&Pred{Kind: PredOr, Kids: remBranches})
			all := make([]*Pred, len(common)+1)
			copy(all, common)
			all[len(common)] = orPart
			return FoldPredicate(&Pred{Kind: PredAnd, Kids: all})
		}
	}

	if len(kids) == 1 {
		return kids[0]
	}
	outKids := make([]*Pred, len(kids))
	copy(outKids, kids)
	return &Pred{Kind: PredOr, Kids: outKids}
}

// simplifyAndPositiveFilter detects same-column contradictions (returning
// PredFalse) and drops subsumed redundant predicates in a positive filter
// context (where SQL UNKNOWN rejects rows identically to FALSE).
func simplifyAndPositiveFilter(kids []*Pred) *Pred {
	if len(kids) == 0 {
		return TruePred()
	}
	if len(kids) == 1 {
		return kids[0]
	}

	type colState struct {
		col          ColumnID
		hasIsNull    bool
		hasStrict    bool
		hasFiniteSet bool
		hasSingle    bool
		singleVal    string
		vals         []string
		hasLo        bool
		loVal        string
		loInc        bool
		hasHi        bool
		hiVal        string
		hiInc        bool
		neqVals      []string
		likePats     []string
		finiteIdx    int
	}
	var statesBuf [8]colState
	states := statesBuf[:0]
	var conjIdx int
	for i, k := range kids {
		var st *colState
		switch k.Kind {
		case PredIsNull, PredEq, PredIn, PredNeq, PredLt, PredLte, PredGt, PredGte, PredLike:
			conjIdx = -1
			for j := range states {
				if states[j].col == k.Col {
					conjIdx = j
					break
				}
			}
			if conjIdx < 0 {
				conjIdx = len(states)
				states = append(states, colState{col: k.Col, finiteIdx: -1})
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
				st.finiteIdx = i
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
				st.finiteIdx = i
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
		case PredGt, PredGte:
			st.hasStrict = true
			if k.ValueJSON == "" {
				continue
			}
			if isNullScalarJSON(k.ValueJSON) {
				return FalsePred()
			}
			inc := k.Kind == PredGte
			if !st.hasLo {
				st.hasLo, st.loVal, st.loInc = true, k.ValueJSON, inc
			} else if cmp, err := compareScalarJSON(k.ValueJSON, st.loVal); err == nil {
				if cmp > 0 || (cmp == 0 && !inc) {
					st.loVal, st.loInc = k.ValueJSON, inc
				}
			}
		case PredLt, PredLte:
			st.hasStrict = true
			if k.ValueJSON == "" {
				continue
			}
			if isNullScalarJSON(k.ValueJSON) {
				return FalsePred()
			}
			inc := k.Kind == PredLte
			if !st.hasHi {
				st.hasHi, st.hiVal, st.hiInc = true, k.ValueJSON, inc
			} else if cmp, err := compareScalarJSON(k.ValueJSON, st.hiVal); err == nil {
				if cmp < 0 || (cmp == 0 && !inc) {
					st.hiVal, st.hiInc = k.ValueJSON, inc
				}
			}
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
				states = append(states, colState{col: k.Col, finiteIdx: -1})
			}
			states[li].hasStrict = true
			if ri < 0 {
				if k.RightCol == k.Col {
					ri = li
				} else {
					ri = len(states)
					states = append(states, colState{col: k.RightCol, finiteIdx: -1})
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
		if st.hasLo && st.hasHi {
			if cmp, err := compareScalarJSON(st.loVal, st.hiVal); err == nil {
				if cmp > 0 || (cmp == 0 && (!st.loInc || !st.hiInc)) {
					return FalsePred()
				}
			}
		}
		if st.hasFiniteSet {
			if st.hasSingle {
				v := st.singleVal
				if !scalarSatisfiesRange(v, st.hasLo, st.loVal, st.loInc, st.hasHi, st.hiVal, st.hiInc) {
					return FalsePred()
				}
				for _, nv := range st.neqVals {
					if equalCanonicalScalars(v, nv) {
						return FalsePred()
					}
				}
				if len(st.likePats) > 0 {
					if decoded, ok := decodeCanonicalJSONString(v); ok {
						for _, pat := range st.likePats {
							rawPat := pat
							if dp, okP := decodeCanonicalJSONString(pat); okP {
								rawPat = dp
							}
							if !sqlLikeMatch(decoded, rawPat) {
								return FalsePred()
							}
						}
					}
				}
				continue
			}
			filtered := st.vals[:0]
			for _, v := range st.vals {
				if !scalarSatisfiesRange(v, st.hasLo, st.loVal, st.loInc, st.hasHi, st.hiVal, st.hiInc) {
					continue
				}
				excluded := false
				for _, nv := range st.neqVals {
					if equalCanonicalScalars(v, nv) {
						excluded = true
						break
					}
				}
				if excluded {
					continue
				}
				if len(st.likePats) > 0 {
					if decoded, ok := decodeCanonicalJSONString(v); ok {
						likeOK := true
						for _, pat := range st.likePats {
							rawPat := pat
							if dp, okP := decodeCanonicalJSONString(pat); okP {
								rawPat = dp
							}
							if !sqlLikeMatch(decoded, rawPat) {
								likeOK = false
								break
							}
						}
						if !likeOK {
							continue
						}
					}
				}
				filtered = append(filtered, v)
			}
			st.vals = filtered
			if len(st.vals) == 0 {
				return FalsePred()
			}
		}
	}

	// Build final deduplicated, subsumption-pruned conjunct list.
	var outBuf [16]*Pred
	out := outBuf[:0]
	var emittedBuf [8]bool
	var emittedFinite []bool
	if len(states) <= len(emittedBuf) {
		emittedFinite = emittedBuf[:len(states)]
	} else {
		emittedFinite = make([]bool, len(states))
	}
	for _, k := range kids {
		var st *colState
		stIdx := -1
		if k.Kind == PredEq || k.Kind == PredIn || k.Kind == PredLt || k.Kind == PredLte ||
			k.Kind == PredGt || k.Kind == PredGte || k.Kind == PredNeq || k.Kind == PredLike ||
			k.Kind == PredIsNotNull || k.Kind == PredIsNull {
			for si := range states {
				if states[si].col == k.Col {
					st = &states[si]
					stIdx = si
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
					if !emittedFinite[stIdx] {
						emittedFinite[stIdx] = true
						var p *Pred
						if st.hasSingle {
							p = ColEqConst(st.col, st.singleVal)
						} else if len(st.vals) == 1 {
							p = ColEqConst(st.col, st.vals[0])
						} else {
							p = &Pred{Kind: PredIn, Col: st.col, ValuesJSON: slices.Clone(st.vals)}
						}
						if !predSliceContains(out, p) {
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
			out = append(out, k)
		}
	}
	if len(out) == 0 {
		return TruePred()
	}
	if len(out) == 1 {
		return out[0]
	}
	res := make([]*Pred, len(out))
	copy(res, out)
	return &Pred{Kind: PredAnd, Kids: res}
}
