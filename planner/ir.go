package planner

import (
	"fmt"
	"math"
	"slices"
	"strings"
)

// JoinType classifies logical and physical join semantics.
type JoinType uint8

const (
	JoinInner JoinType = iota
	JoinLeft
	JoinRight
	JoinFull
	JoinSemi
	JoinAnti
	JoinMark
	JoinCross
)

func (j JoinType) String() string {
	switch j {
	case JoinInner:
		return "inner"
	case JoinLeft:
		return "left"
	case JoinRight:
		return "right"
	case JoinFull:
		return "full"
	case JoinSemi:
		return "semi"
	case JoinAnti:
		return "anti"
	case JoinMark:
		return "mark"
	case JoinCross:
		return "cross"
	default:
		return "unknown"
	}
}

// AggFunc classifies aggregate functions for decomposability and pushdown.
type AggFunc uint8

const (
	AggCount AggFunc = iota
	AggSum
	AggMin
	AggMax
	AggAvg
	AggCountDistinct
	AggCustom
)

// Decomposable reports whether the aggregate can be split into two-phase
// partial + final aggregation across distributed partitions.
func (a AggFunc) Decomposable() bool {
	switch a {
	case AggCount, AggSum, AggMin, AggMax, AggAvg:
		return true
	default:
		return false
	}
}

// PredKind identifies a logical predicate node kind.
type PredKind uint8

const (
	PredTrue PredKind = iota
	PredFalse
	PredAnd
	PredOr
	PredNot
	PredEq
	PredNeq
	PredLt
	PredLte
	PredGt
	PredGte
	PredIn
	PredIsNull
	PredIsNotNull
	PredColEq
	PredColCmp
	PredExists
	PredNotExists
	PredInSubquery
	PredNotInSubquery
	PredCustom
	PredLike
)

// Pred is a structured logical predicate used by the Cascades transformation
// suite for constant folding, equivalence-class derivation, predicate pushdown,
// and subquery decorrelation.
type Pred struct {
	Kind PredKind
	// Kids holds operands for PredAnd, PredOr, PredNot.
	Kids []*Pred
	// Col and RightCol name bound columns.
	Col      ColumnID
	RightCol ColumnID
	// RightOp is the comparison operator for PredColCmp (PredLt/Lte/Gt/Gte/Neq).
	RightOp PredKind
	// ValueJSON is the canonical JSON scalar for single-value comparisons.
	ValueJSON string
	// ValuesJSON holds canonical JSON scalars for PredIn.
	ValuesJSON []string
	// Subquery is set for PredExists / PredNotExists / PredInSubquery / PredNotInSubquery.
	Subquery *RelNode
	// InnerCol is the subquery's output column for IN / NOT IN subqueries.
	InnerCol ColumnID
	// CustomCols records referenced columns for opaque PredCustom expressions.
	CustomCols ColSet
	// CustomStrict indicates whether PredCustom returns NULL/FALSE when any
	// referenced column is NULL (enabling outer-to-inner join simplification).
	CustomStrict bool
	// Label is an optional human-readable description for PredCustom.
	Label string
}

// Constructors for ergonomic predicate building.
func TruePred() *Pred             { return &Pred{Kind: PredTrue} }
func FalsePred() *Pred            { return &Pred{Kind: PredFalse} }
func AndPred(kids ...*Pred) *Pred { return &Pred{Kind: PredAnd, Kids: kids} }
func OrPred(kids ...*Pred) *Pred  { return &Pred{Kind: PredOr, Kids: kids} }
func NotPred(kid *Pred) *Pred     { return &Pred{Kind: PredNot, Kids: []*Pred{kid}} }
func ColEqConst(col ColumnID, val string) *Pred {
	if c, err := CanonicalScalarJSON(val); err == nil {
		val = c
	}
	return &Pred{Kind: PredEq, Col: col, ValueJSON: val}
}
func ColCmpConst(kind PredKind, col ColumnID, val string) *Pred {
	if c, err := CanonicalScalarJSON(val); err == nil {
		val = c
	}
	return &Pred{Kind: kind, Col: col, ValueJSON: val}
}
func ColInConsts(col ColumnID, vals ...string) *Pred {
	norm := make([]string, len(vals))
	for i, v := range vals {
		if c, err := CanonicalScalarJSON(v); err == nil {
			norm[i] = c
		} else {
			norm[i] = v
		}
	}
	return &Pred{Kind: PredIn, Col: col, ValuesJSON: norm}
}
func ColEqCol(left, right ColumnID) *Pred {
	return &Pred{Kind: PredColEq, Col: left, RightCol: right}
}
func ColIsNull(col ColumnID) *Pred    { return &Pred{Kind: PredIsNull, Col: col} }
func ColIsNotNull(col ColumnID) *Pred { return &Pred{Kind: PredIsNotNull, Col: col} }
func ColLikeConst(col ColumnID, pattern string) *Pred {
	if pattern == "null" {
		return &Pred{Kind: PredLike, Col: col, ValueJSON: "null"}
	}
	if len(pattern) >= 2 && pattern[0] == '"' && pattern[len(pattern)-1] == '"' {
		if c, err := CanonicalScalarJSON(pattern); err == nil {
			return &Pred{Kind: PredLike, Col: col, ValueJSON: c}
		}
	}
	if c, err := CanonicalStatisticString(pattern); err == nil {
		pattern = c
	}
	return &Pred{Kind: PredLike, Col: col, ValueJSON: pattern}
}

// Clone returns a deep copy of p.
func (p *Pred) Clone() *Pred {
	if p == nil {
		return nil
	}
	cp := *p
	if len(p.Kids) > 0 {
		cp.Kids = make([]*Pred, len(p.Kids))
		for i, k := range p.Kids {
			cp.Kids[i] = k.Clone()
		}
	}
	cp.ValuesJSON = slices.Clone(p.ValuesJSON)
	cp.CustomCols = p.CustomCols.Clone()
	if p.Subquery != nil {
		cp.Subquery = p.Subquery.Clone()
	}
	return &cp
}

// UsedCols returns all columns referenced directly by p (excluding inner-only
// columns of nested subqueries, but including outer correlations).
func (p *Pred) UsedCols() ColSet {
	var out ColSet
	if p == nil {
		return out
	}
	switch p.Kind {
	case PredTrue, PredFalse:
	case PredAnd, PredOr, PredNot:
		for _, k := range p.Kids {
			out.UnionWith(k.UsedCols())
		}
	case PredEq, PredNeq, PredLt, PredLte, PredGt, PredGte, PredIn, PredIsNull, PredIsNotNull, PredLike:
		out.Add(p.Col)
	case PredColEq, PredColCmp:
		out.Add(p.Col)
		out.Add(p.RightCol)
	case PredInSubquery, PredNotInSubquery:
		out.Add(p.Col)
		if p.Subquery != nil {
			out.UnionWith(p.Subquery.OuterRefs())
		}
	case PredExists, PredNotExists:
		if p.Subquery != nil {
			out.UnionWith(p.Subquery.OuterRefs())
		}
	case PredCustom:
		out.UnionWith(p.CustomCols)
	}
	return out
}

// HasSubquery reports whether p contains any subquery predicate.
func (p *Pred) HasSubquery() bool {
	if p == nil {
		return false
	}
	switch p.Kind {
	case PredExists, PredNotExists, PredInSubquery, PredNotInSubquery:
		return true
	case PredAnd, PredOr, PredNot:
		for _, k := range p.Kids {
			if k.HasSubquery() {
				return true
			}
		}
	}
	return false
}

// RejectsNulls reports whether p definitely evaluates to FALSE or UNKNOWN
// whenever every column in cols is NULL (used for outer-to-inner join
// simplification: e.g. LEFT JOIN followed by WHERE right.x = 5 => INNER JOIN).
func (p *Pred) RejectsNulls(cols ColSet) bool {
	if p == nil || cols.Empty() {
		return false
	}
	switch p.Kind {
	case PredAnd:
		for _, k := range p.Kids {
			if k.RejectsNulls(cols) {
				return true
			}
		}
		return false
	case PredOr:
		if len(p.Kids) == 0 {
			return false
		}
		for _, k := range p.Kids {
			if !k.RejectsNulls(cols) {
				return false
			}
		}
		return true
	case PredEq, PredNeq, PredLt, PredLte, PredGt, PredGte, PredIn, PredIsNotNull, PredLike:
		return cols.Contains(p.Col)
	case PredColEq, PredColCmp:
		return cols.Contains(p.Col) || cols.Contains(p.RightCol)
	case PredInSubquery:
		return cols.Contains(p.Col)
	case PredCustom:
		return p.CustomStrict && p.CustomCols.Overlaps(cols)
	default:
		return false
	}
}

// RemapCols rewrites column references in p according to mapping. Returns nil
// if any referenced column is not in mapping.
func (p *Pred) RemapCols(mapping map[ColumnID]ColumnID) *Pred {
	if p == nil {
		return nil
	}
	switch p.Kind {
	case PredTrue, PredFalse:
		return p.Clone()
	case PredAnd, PredOr, PredNot:
		kids := make([]*Pred, len(p.Kids))
		for i, k := range p.Kids {
			mapped := k.RemapCols(mapping)
			if mapped == nil {
				return nil
			}
			kids[i] = mapped
		}
		return &Pred{Kind: p.Kind, Kids: kids}
	case PredEq, PredNeq, PredLt, PredLte, PredGt, PredGte, PredIn, PredIsNull, PredIsNotNull, PredLike:
		dst, ok := mapping[p.Col]
		if !ok {
			return nil
		}
		cp := p.Clone()
		cp.Col = dst
		return cp
	case PredColEq, PredColCmp:
		l, okL := mapping[p.Col]
		r, okR := mapping[p.RightCol]
		if !okL || !okR {
			return nil
		}
		cp := p.Clone()
		cp.Col = l
		cp.RightCol = r
		return cp
	case PredCustom:
		if p.CustomCols.Empty() {
			return p.Clone()
		}
		var newCols ColSet
		okAll := true
		p.CustomCols.ForEach(func(c ColumnID) bool {
			dst, ok := mapping[c]
			if !ok {
				okAll = false
				return false
			}
			newCols.Add(dst)
			return true
		})
		if !okAll {
			return nil
		}
		cp := p.Clone()
		cp.CustomCols = newCols
		return cp
	default:
		return nil
	}
}

// Equal reports exact structural equality of two predicates.
func (p *Pred) Equal(other *Pred) bool {
	if p == nil && other == nil {
		return true
	}
	if p == nil || other == nil {
		return false
	}
	if p.Kind != other.Kind || p.Col != other.Col || p.RightCol != other.RightCol ||
		p.RightOp != other.RightOp || p.ValueJSON != other.ValueJSON ||
		p.InnerCol != other.InnerCol || p.Label != other.Label ||
		p.CustomStrict != other.CustomStrict || !p.CustomCols.Equal(other.CustomCols) ||
		!slices.Equal(p.ValuesJSON, other.ValuesJSON) || len(p.Kids) != len(other.Kids) {
		return false
	}
	for i := range p.Kids {
		if !p.Kids[i].Equal(other.Kids[i]) {
			return false
		}
	}
	return p.Subquery == other.Subquery
}

// remapColsPairs rewrites column references in p according to pairs. Returns
// nil if any referenced column is not present in pairs.
func (p *Pred) remapColsPairs(pairs []colMapPair) *Pred {
	if p == nil {
		return nil
	}
	lookup := func(c ColumnID) (ColumnID, bool) {
		for i := range pairs {
			if pairs[i].src == c {
				return pairs[i].dst, true
			}
		}
		return 0, false
	}
	switch p.Kind {
	case PredTrue, PredFalse:
		return p.Clone()
	case PredAnd, PredOr, PredNot:
		kids := make([]*Pred, len(p.Kids))
		for i, k := range p.Kids {
			mapped := k.remapColsPairs(pairs)
			if mapped == nil {
				return nil
			}
			kids[i] = mapped
		}
		return &Pred{Kind: p.Kind, Kids: kids}
	case PredEq, PredNeq, PredLt, PredLte, PredGt, PredGte, PredIn, PredIsNull, PredIsNotNull, PredLike:
		dst, ok := lookup(p.Col)
		if !ok {
			return nil
		}
		cp := p.Clone()
		cp.Col = dst
		return cp
	case PredColEq, PredColCmp:
		l, okL := lookup(p.Col)
		r, okR := lookup(p.RightCol)
		if !okL || !okR {
			return nil
		}
		cp := p.Clone()
		cp.Col = l
		cp.RightCol = r
		return cp
	case PredCustom:
		if p.CustomCols.Empty() {
			return p.Clone()
		}
		var newCols ColSet
		okAll := true
		p.CustomCols.ForEach(func(c ColumnID) bool {
			dst, ok := lookup(c)
			if !ok {
				okAll = false
				return false
			}
			newCols.Add(dst)
			return true
		})
		if !okAll {
			return nil
		}
		cp := p.Clone()
		cp.CustomCols = newCols
		return cp
	default:
		return nil
	}
}

type colMapPair struct {
	src ColumnID
	dst ColumnID
}

// AppendConjuncts appends the flattened conjuncts of p onto dst without
// allocating intermediate slices for nested PredAnd trees.
func AppendConjuncts(dst []*Pred, p *Pred) []*Pred {
	if p == nil || p.Kind == PredTrue {
		return dst
	}
	if p.Kind != PredAnd {
		return append(dst, p)
	}
	for _, k := range p.Kids {
		dst = AppendConjuncts(dst, k)
	}
	return dst
}

// SplitConjuncts decomposes nested AND predicates into a flat slice of
// conjuncts. A nil or PredTrue predicate returns nil.
func SplitConjuncts(p *Pred) []*Pred {
	if p == nil || p.Kind == PredTrue {
		return nil
	}
	if p.Kind != PredAnd {
		return []*Pred{p}
	}
	return AppendConjuncts(make([]*Pred, 0, len(p.Kids)), p)
}

// CombineConjuncts builds a canonical conjunction from preds, deduplicating
// identical conjuncts and folding TRUE / FALSE constants.
func CombineConjuncts(preds []*Pred) *Pred {
	if len(preds) == 0 {
		return TruePred()
	}
	if len(preds) == 1 {
		p := preds[0]
		if p == nil || p.Kind == PredTrue {
			return TruePred()
		}
		if p.Kind == PredFalse {
			return FalsePred()
		}
		if p.Kind != PredAnd {
			return FoldPredicate(p)
		}
	}
	var rawBuf [16]*Pred
	var uniqBuf [16]*Pred
	unique := uniqBuf[:0]
	for _, raw := range preds {
		flat := AppendConjuncts(rawBuf[:0], raw)
		for _, p := range flat {
			p = FoldPredicate(p)
			if p == nil || p.Kind == PredTrue {
				continue
			}
			if p.Kind == PredFalse {
				return FalsePred()
			}
			if p.Kind == PredAnd {
				for _, sub := range p.Kids {
					if !predSliceContains(unique, sub) {
						unique = append(unique, sub)
					}
				}
				continue
			}
			if !predSliceContains(unique, p) {
				unique = append(unique, p)
			}
		}
	}
	switch len(unique) {
	case 0:
		return TruePred()
	case 1:
		return unique[0]
	default:
		out := make([]*Pred, len(unique))
		copy(out, unique)
		return &Pred{Kind: PredAnd, Kids: out}
	}
}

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

// ProjectItem describes one output column produced by OpLogicalProject.
type ProjectItem struct {
	OutputCol     ColumnID
	InputCol      ColumnID
	IsPassThrough bool
	ExprCols      ColSet
	IsConstant    bool
	ConstantJSON  string
}

// AggItem describes one aggregate function in OpLogicalAggregate.
type AggItem struct {
	OutputCol ColumnID
	Func      AggFunc
	InputCol  ColumnID
	HasInput  bool
	Distinct  bool
}

// RelIndex describes an index available on a base table scan.
type RelIndex struct {
	Name       string
	Columns    []ColumnID
	Unique     bool
	Ordering   []OrderingColumn
	IsCovering bool
}

// RelNode is a structured relational algebra node that carries logical
// operator payloads, derives full Cascades LogicalProperties, supports
// algebraic transformations, and lowers cleanly into a Cascades Memo.
type RelNode struct {
	Op       Operator
	Children []*RelNode

	// Scan metadata.
	Table         string
	Alias         string
	Columns       []ColumnID
	ColNames      map[ColumnID]string
	UniqueKeys    [][]ColumnID
	NotNullCols   ColSet
	Distribution  Distribution
	Ordering      []OrderingColumn
	Indexes       []RelIndex
	TableStats    TableStatistic
	HasTableStats bool
	EstRows       float64
	RowBytes      float64
	PushedFilters []*Pred
	PushedLimit   int64
	HasPushedLim  bool

	// Filter / Join / Apply metadata.
	Predicate       *Pred
	JoinType        JoinType
	MarkCol         ColumnID
	CorrelatedPreds []*Pred
	IsLateral       bool

	// Project metadata.
	Projections []ProjectItem

	// Aggregate / Distinct metadata.
	GroupKeys     []ColumnID
	Aggs          []AggItem
	IsPartial     bool
	IsFinal       bool
	IsSinglePhase bool

	// Sort / Limit / TopN metadata.
	OrderBy  []OrderingColumn
	Limit    int64
	Offset   int64
	HasLimit bool

	// Union metadata: BranchColMaps[branchIdx][outColIdx] is the column ID in
	// branchIdx that maps to Columns[outColIdx].
	BranchColMaps [][]ColumnID

	// Derived logical properties populated by DeriveProperties.
	Props LogicalProperties
}

// Clone creates a deep structural copy of n.
func (n *RelNode) Clone() *RelNode {
	if n == nil {
		return nil
	}
	cp := *n
	if len(n.Children) > 0 {
		cp.Children = make([]*RelNode, len(n.Children))
		for i, c := range n.Children {
			cp.Children[i] = c.Clone()
		}
	}
	cp.Columns = slices.Clone(n.Columns)
	if len(n.ColNames) > 0 {
		cp.ColNames = make(map[ColumnID]string, len(n.ColNames))
		for k, v := range n.ColNames {
			cp.ColNames[k] = v
		}
	}
	if len(n.UniqueKeys) > 0 {
		cp.UniqueKeys = make([][]ColumnID, len(n.UniqueKeys))
		for i, k := range n.UniqueKeys {
			cp.UniqueKeys[i] = slices.Clone(k)
		}
	}
	cp.NotNullCols = n.NotNullCols.Clone()
	cp.Distribution.Keys = slices.Clone(n.Distribution.Keys)
	cp.Ordering = slices.Clone(n.Ordering)
	cp.Indexes = slices.Clone(n.Indexes)
	if len(n.PushedFilters) > 0 {
		cp.PushedFilters = make([]*Pred, len(n.PushedFilters))
		for i, f := range n.PushedFilters {
			cp.PushedFilters[i] = f.Clone()
		}
	}
	cp.Predicate = n.Predicate.Clone()
	if len(n.CorrelatedPreds) > 0 {
		cp.CorrelatedPreds = make([]*Pred, len(n.CorrelatedPreds))
		for i, f := range n.CorrelatedPreds {
			cp.CorrelatedPreds[i] = f.Clone()
		}
	}
	if len(n.Projections) > 0 {
		cp.Projections = make([]ProjectItem, len(n.Projections))
		for i, p := range n.Projections {
			p.ExprCols = p.ExprCols.Clone()
			cp.Projections[i] = p
		}
	}
	cp.GroupKeys = slices.Clone(n.GroupKeys)
	cp.Aggs = slices.Clone(n.Aggs)
	cp.OrderBy = slices.Clone(n.OrderBy)
	if len(n.BranchColMaps) > 0 {
		cp.BranchColMaps = make([][]ColumnID, len(n.BranchColMaps))
		for i, m := range n.BranchColMaps {
			cp.BranchColMaps[i] = slices.Clone(m)
		}
	}
	cp.Props = cloneLogicalProperties(n.Props)
	return &cp
}

// OuterRefs computes all columns referenced inside n that are not provided by
// n's own inputs (i.e. correlated outer references).
func (n *RelNode) OuterRefs() ColSet {
	if n == nil {
		return ColSet{}
	}
	n.DeriveProperties()
	return n.Props.OuterRefs
}

// DeriveProperties computes bottom-up LogicalProperties (OutputCols,
// NotNullCols, OuterRefs, UniqueKeys, FDs, EquivClasses, Rows, RowBytes) for n
// and its entire subtree.
func (n *RelNode) DeriveProperties() LogicalProperties {
	if n == nil {
		return LogicalProperties{}
	}
	for _, c := range n.Children {
		c.DeriveProperties()
	}
	var p LogicalProperties
	switch n.Op {
	case OpLogicalEmpty:
		p.Columns = slices.Clone(n.Columns)
		p.OutputCols = NewColSet(n.Columns...)
		p.Rows = ExactEstimate(0)
		p.RowBytes = ExactEstimate(max(1, n.RowBytes))
		p.Equiv = NewEquivClasses()

	case OpLogicalScan, OpTableScan, OpIndexScan, OpRemoteQuery, OpLogicalRemoteQuery:
		p.Columns = slices.Clone(n.Columns)
		p.OutputCols = NewColSet(n.Columns...)
		p.NotNullCols = n.NotNullCols.Clone()
		p.UniqueKeys = cloneUniqueKeys(n.UniqueKeys)
		rows := n.EstRows
		if rows <= 0 && n.HasTableStats {
			rows = n.TableStats.Rows().Normalize(1000).Value
		}
		if rows <= 0 {
			rows = 1000
		}
		width := n.RowBytes
		if width <= 0 && n.HasTableStats {
			width = n.TableStats.RowBytes().Normalize(128).Value
		}
		if width <= 0 {
			width = max(16, float64(len(n.Columns))*16)
		}
		p.Equiv = NewEquivClasses()
		sel := 1.0
		if len(n.PushedFilters) > 0 {
			sel = estimatePredListSelectivity(n, n.PushedFilters, p.Equiv, &p.NotNullCols)
			if p.Equiv.Contradictory() || sel == 0 {
				rows = 0
			} else {
				rows = max(1, rows*sel)
			}
		}
		if n.HasPushedLim && float64(n.PushedLimit) < rows {
			rows = float64(n.PushedLimit)
		}
		p.Rows = ExactEstimate(rows)
		p.RowBytes = ExactEstimate(width)
		p.populateEffectiveFDs()

	case OpLogicalFilter:
		if len(n.Children) == 0 {
			break
		}
		cp := n.Children[0].Props
		p = cloneLogicalProperties(cp)
		if p.Equiv == nil {
			p.Equiv = NewEquivClasses()
		}
		var conjBuf [16]*Pred
		conjuncts := AppendConjuncts(conjBuf[:0], n.Predicate)
		sel := estimatePredListSelectivity(n.Children[0], conjuncts, p.Equiv, &p.NotNullCols)
		if p.Equiv.Contradictory() || sel == 0 || (n.Predicate != nil && n.Predicate.Kind == PredFalse) {
			p.Rows = ExactEstimate(0)
		} else {
			p.Rows = ExactEstimate(max(1, cp.Rows.Value*sel))
		}
		// Compute outer references: columns used in predicate that are not in child output.
		used := n.Predicate.UsedCols()
		p.OuterRefs = cp.OuterRefs.Union(used.Difference(cp.EffectiveOutputCols()))
		p.populateEffectiveFDs()

	case OpLogicalProject:
		if len(n.Children) == 0 {
			break
		}
		cp := n.Children[0].Props
		p.Rows = cp.Rows
		p.Columns = make([]ColumnID, len(n.Projections))
		var outCols ColSet
		var notNull ColSet
		var usedFromChild ColSet
		var pairBuf [16]colMapPair
		inToOut := pairBuf[:0]
		setInToOut := func(src, dst ColumnID) {
			for i := range inToOut {
				if inToOut[i].src == src {
					inToOut[i].dst = dst
					return
				}
			}
			inToOut = append(inToOut, colMapPair{src: src, dst: dst})
		}
		getInToOut := func(src ColumnID) (ColumnID, bool) {
			for i := range inToOut {
				if inToOut[i].src == src {
					return inToOut[i].dst, true
				}
			}
			return 0, false
		}
		var fds FDSet
		equiv := NewEquivClasses()
		for i, item := range n.Projections {
			p.Columns[i] = item.OutputCol
			outCols.Add(item.OutputCol)
			if item.IsConstant {
				fds.AddConstant(item.OutputCol)
				equiv.AddConstant(item.OutputCol, item.ConstantJSON)
				if item.ConstantJSON != "null" {
					notNull.Add(item.OutputCol)
				}
			} else if item.IsPassThrough {
				usedFromChild.Add(item.InputCol)
				setInToOut(item.InputCol, item.OutputCol)
				if cp.NotNullCols.Contains(item.InputCol) {
					notNull.Add(item.OutputCol)
				}
			} else {
				usedFromChild.UnionWith(item.ExprCols)
			}
		}
		// Propagate unique keys whose columns are all preserved via pass-through.
		for _, key := range cp.UniqueKeys {
			remapped := make([]ColumnID, 0, len(key))
			ok := true
			for _, k := range key {
				if outC, exists := getInToOut(k); exists {
					remapped = append(remapped, outC)
				} else {
					ok = false
					break
				}
			}
			if ok && len(remapped) > 0 {
				p.UniqueKeys = append(p.UniqueKeys, remapped)
			}
		}
		if cp.Equiv != nil {
			projected := cp.Equiv.Project(usedFromChild)
			if projected != nil {
				for i := range projected.classes {
					cls := &projected.classes[i]
					var first ColumnID
					hasFirst := false
					cls.Members.ForEach(func(inC ColumnID) bool {
						if outC, ok := getInToOut(inC); ok {
							if !hasFirst {
								first = outC
								hasFirst = true
								if cls.HasConstant {
									equiv.AddConstant(outC, cls.ConstantJSON)
								}
							} else {
								equiv.AddEquality(first, outC)
							}
						}
						return true
					})
				}
			}
		}
		childColCount := max(1, cp.EffectiveOutputCols().Len())
		widthRatio := float64(max(1, len(n.Projections))) / float64(childColCount)
		if widthRatio > 1 {
			widthRatio = 1
		}
		p.RowBytes = ExactEstimate(max(8, cp.RowBytes.Value*widthRatio))
		p.OutputCols = outCols
		p.NotNullCols = notNull
		p.OuterRefs = cp.OuterRefs.Union(usedFromChild.Difference(cp.EffectiveOutputCols()))
		p.Equiv = equiv
		p.FDs = fds
		p.populateEffectiveFDs()

	case OpLogicalJoin, OpLogicalSemiJoin, OpLogicalAntiJoin, OpLogicalMarkJoin, OpLogicalApply:
		if len(n.Children) < 2 {
			break
		}
		lp, rp := n.Children[0].Props, n.Children[1].Props
		lCols := lp.EffectiveOutputCols()
		rCols := rp.EffectiveOutputCols()
		jt := n.JoinType
		if n.Op == OpLogicalSemiJoin {
			jt = JoinSemi
		} else if n.Op == OpLogicalAntiJoin {
			jt = JoinAnti
		} else if n.Op == OpLogicalMarkJoin {
			jt = JoinMark
		}
		p.Equiv = NewEquivClasses()
		switch jt {
		case JoinSemi, JoinAnti:
			p.Columns = slices.Clone(lp.Columns)
			p.OutputCols = lCols.Clone()
			p.NotNullCols = lp.NotNullCols.Clone()
			p.UniqueKeys = cloneUniqueKeys(lp.UniqueKeys)
			p.RowBytes = lp.RowBytes
			p.Equiv.Merge(lp.Equiv)
			if jt == JoinSemi {
				p.Rows = ExactEstimate(min(lp.Rows.Value, max(1, lp.Rows.Value*0.5)))
			} else {
				p.Rows = ExactEstimate(max(1, lp.Rows.Value*0.5))
			}
		case JoinMark:
			cols := make([]ColumnID, len(lp.Columns)+1)
			copy(cols, lp.Columns)
			cols[len(lp.Columns)] = n.MarkCol
			p.Columns = cols
			p.OutputCols = lCols.Union(NewColSet(n.MarkCol))
			p.NotNullCols = lp.NotNullCols.Clone()
			p.UniqueKeys = cloneUniqueKeys(lp.UniqueKeys)
			p.RowBytes = ExactEstimate(lp.RowBytes.Value + 8)
			p.Equiv.Merge(lp.Equiv)
			p.Rows = lp.Rows
		default:
			cols := make([]ColumnID, len(lp.Columns)+len(rp.Columns))
			copy(cols, lp.Columns)
			copy(cols[len(lp.Columns):], rp.Columns)
			p.Columns = cols
			p.OutputCols = lCols.Union(rCols)
			p.RowBytes = ExactEstimate(lp.RowBytes.Value + rp.RowBytes.Value)
			switch jt {
			case JoinInner, JoinCross:
				p.NotNullCols = lp.NotNullCols.Union(rp.NotNullCols)
				p.Equiv.Merge(lp.Equiv)
				p.Equiv.Merge(rp.Equiv)
				extractEquivalencesFromPred(n.Predicate, p.Equiv, &p.NotNullCols)
			case JoinLeft:
				p.NotNullCols = lp.NotNullCols.Clone()
				p.Equiv.Merge(lp.Equiv)
			case JoinRight:
				p.NotNullCols = rp.NotNullCols.Clone()
				p.Equiv.Merge(rp.Equiv)
			case JoinFull:
				// Neither side is guaranteed non-null or equivalent.
			}
			// Unique key propagation through joins:
			// If right join key is unique on right, left's unique keys remain unique!
			leftJoinCols, rightJoinCols := extractJoinKeyCols(n.Predicate, lCols, rCols)
			rightKeyUnique := rp.HasUniqueKey(rightJoinCols)
			leftKeyUnique := lp.HasUniqueKey(leftJoinCols)
			if rightKeyUnique && (jt == JoinInner || jt == JoinLeft) {
				p.UniqueKeys = append(p.UniqueKeys, cloneUniqueKeys(lp.UniqueKeys)...)
			}
			if leftKeyUnique && (jt == JoinInner || jt == JoinRight) {
				p.UniqueKeys = append(p.UniqueKeys, cloneUniqueKeys(rp.UniqueKeys)...)
			}
			if len(p.UniqueKeys) == 0 && len(lp.UniqueKeys) > 0 && len(rp.UniqueKeys) > 0 && jt == JoinInner {
				// Composite key (leftKey ∪ rightKey) is always a unique key of inner join.
				combined := append(slices.Clone(lp.UniqueKeys[0]), rp.UniqueKeys[0]...)
				p.UniqueKeys = append(p.UniqueKeys, combined)
			}
			// Cardinality estimation respecting PK-FK unique keys.
			estRows := lp.Rows.Value * rp.Rows.Value
			if jt == JoinInner || jt == JoinLeft || jt == JoinRight || jt == JoinFull {
				switch {
				case rightKeyUnique && !leftJoinCols.Empty():
					estRows = lp.Rows.Value
				case leftKeyUnique && !rightJoinCols.Empty():
					estRows = rp.Rows.Value
				case !leftJoinCols.Empty() && !rightJoinCols.Empty():
					estRows = max(1, (lp.Rows.Value*rp.Rows.Value)/max(1, max(lp.Rows.Value, rp.Rows.Value)))
				}
				if jt == JoinLeft {
					estRows = max(lp.Rows.Value, estRows)
				} else if jt == JoinRight {
					estRows = max(rp.Rows.Value, estRows)
				} else if jt == JoinFull {
					estRows = max(lp.Rows.Value+rp.Rows.Value-min(lp.Rows.Value, rp.Rows.Value), estRows)
				}
			}
			if p.Equiv.Contradictory() && jt == JoinInner {
				estRows = 0
			}
			p.Rows = ExactEstimate(estRows)
		}
		used := n.Predicate.UsedCols()
		for _, cpPred := range n.CorrelatedPreds {
			used.UnionWith(cpPred.UsedCols())
		}
		avail := lCols.Union(rCols)
		p.OuterRefs = lp.OuterRefs.Union(rp.OuterRefs).Union(used.Difference(avail))
		if n.Op == OpLogicalApply {
			// Apply binds left columns for the right child's outer references.
			p.OuterRefs = p.OuterRefs.Difference(lCols)
		}
		p.populateEffectiveFDs()

	case OpLogicalAggregate:
		if len(n.Children) == 0 {
			break
		}
		cp := n.Children[0].Props
		p.Columns = make([]ColumnID, 0, len(n.GroupKeys)+len(n.Aggs))
		for _, gk := range n.GroupKeys {
			p.Columns = append(p.Columns, gk)
			p.OutputCols.Add(gk)
			if cp.NotNullCols.Contains(gk) {
				p.NotNullCols.Add(gk)
			}
		}
		for _, agg := range n.Aggs {
			p.Columns = append(p.Columns, agg.OutputCol)
			p.OutputCols.Add(agg.OutputCol)
			if agg.Func == AggCount || agg.Func == AggCountDistinct {
				p.NotNullCols.Add(agg.OutputCol)
			}
		}
		if len(n.GroupKeys) == 0 {
			p.Rows = ExactEstimate(1)
		} else {
			p.UniqueKeys = [][]ColumnID{slices.Clone(n.GroupKeys)}
			estGroups := cp.Rows.Value
			if !cp.HasUniqueKey(NewColSet(n.GroupKeys...)) {
				estGroups = max(1, cp.Rows.Value*0.2)
			}
			p.Rows = ExactEstimate(estGroups)
		}
		p.RowBytes = ExactEstimate(max(16, float64(len(p.Columns))*16))
		if cp.Equiv != nil {
			p.Equiv = cp.Equiv.Project(NewColSet(n.GroupKeys...))
		}
		p.OuterRefs = cp.OuterRefs.Clone()
		p.populateEffectiveFDs()

	case OpLogicalDistinct:
		if len(n.Children) == 0 {
			break
		}
		cp := n.Children[0].Props
		p = cloneLogicalProperties(cp)
		cols := n.Columns
		if len(cols) == 0 {
			cols = cp.Columns
		}
		p.Columns = slices.Clone(cols)
		p.OutputCols = NewColSet(cols...)
		if !cp.HasUniqueKey(p.OutputCols) {
			p.UniqueKeys = append(p.UniqueKeys, slices.Clone(cols))
			p.Rows = ExactEstimate(max(1, cp.Rows.Value*0.5))
		}
		p.populateEffectiveFDs()

	case OpLogicalSort, OpGather, OpMergeGather, OpRepartition, OpBroadcast, OpExchange:
		if len(n.Children) > 0 {
			p = cloneLogicalProperties(n.Children[0].Props)
		}

	case OpLogicalLimit, OpLogicalTopN, OpLimit, OpTopK:
		if len(n.Children) > 0 {
			p = cloneLogicalProperties(n.Children[0].Props)
			if n.HasLimit || n.Op == OpLogicalTopN || n.Op == OpTopK {
				if float64(n.Limit) < p.Rows.Value {
					p.Rows = ExactEstimate(float64(n.Limit))
				}
			}
		}

	case OpLogicalUnion, OpLogicalUnionAll, OpUnionAll:
		if len(n.Children) == 0 {
			break
		}
		p.Columns = slices.Clone(n.Columns)
		if len(p.Columns) == 0 {
			p.Columns = slices.Clone(n.Children[0].Props.Columns)
		}
		p.OutputCols = NewColSet(p.Columns...)
		totalRows := 0.0
		maxBytes := 0.0
		for i, c := range n.Children {
			totalRows += c.Props.Rows.Value
			if c.Props.RowBytes.Value > maxBytes {
				maxBytes = c.Props.RowBytes.Value
			}
			p.OuterRefs.UnionWith(c.Props.OuterRefs)
			if i == 0 {
				p.NotNullCols = c.Props.NotNullCols.Intersect(p.OutputCols)
			} else {
				p.NotNullCols = p.NotNullCols.Intersect(c.Props.NotNullCols)
			}
		}
		if n.Op == OpLogicalUnion {
			totalRows = max(1, totalRows*0.8)
			p.UniqueKeys = [][]ColumnID{slices.Clone(p.Columns)}
		}
		p.Rows = ExactEstimate(totalRows)
		p.RowBytes = ExactEstimate(max(16, maxBytes))
		p.populateEffectiveFDs()
	}
	n.Props = p
	return p
}

func cloneUniqueKeys(keys [][]ColumnID) [][]ColumnID {
	if len(keys) == 0 {
		return nil
	}
	out := make([][]ColumnID, len(keys))
	for i, k := range keys {
		out[i] = slices.Clone(k)
	}
	return out
}

func isNullScalarJSON(val string) bool {
	if val == "null" {
		return true
	}
	if val == "" {
		return false
	}
	c, err := CanonicalScalarJSON(val)
	return err == nil && c == "null"
}

func extractEquivalencesFromPred(p *Pred, eq *EquivClasses, notNull *ColSet) {
	if p == nil {
		return
	}
	var conjBuf [16]*Pred
	for _, c := range AppendConjuncts(conjBuf[:0], p) {
		switch c.Kind {
		case PredEq:
			if !isNullScalarJSON(c.ValueJSON) {
				if c.ValueJSON != "" {
					eq.AddConstant(c.Col, c.ValueJSON)
				}
				notNull.Add(c.Col)
			}
		case PredColEq:
			eq.AddEquality(c.Col, c.RightCol)
			notNull.Add(c.Col)
			notNull.Add(c.RightCol)
		case PredIsNotNull:
			notNull.Add(c.Col)
		case PredNeq, PredLt, PredLte, PredGt, PredGte, PredLike:
			if !isNullScalarJSON(c.ValueJSON) {
				notNull.Add(c.Col)
			}
		case PredIn:
			notNull.Add(c.Col)
		case PredColCmp:
			notNull.Add(c.Col)
			notNull.Add(c.RightCol)
		}
	}
}

func extractJoinKeyCols(p *Pred, lCols, rCols ColSet) (ColSet, ColSet) {
	var leftKeys, rightKeys ColSet
	if p == nil {
		return leftKeys, rightKeys
	}
	var conjBuf [16]*Pred
	for _, c := range AppendConjuncts(conjBuf[:0], p) {
		if c.Kind != PredColEq {
			continue
		}
		if lCols.Contains(c.Col) && rCols.Contains(c.RightCol) {
			leftKeys.Add(c.Col)
			rightKeys.Add(c.RightCol)
		} else if rCols.Contains(c.Col) && lCols.Contains(c.RightCol) {
			rightKeys.Add(c.Col)
			leftKeys.Add(c.RightCol)
		}
	}
	return leftKeys, rightKeys
}

func lookupTableStatCol(ts TableStatistic, name string) (ColumnStatistic, bool) {
	if cs, ok := ts.Column(name); ok {
		return cs, true
	}
	if name != "" {
		if name[0] != '/' {
			if cs, ok := ts.Column("/" + name); ok {
				return cs, true
			}
		} else if len(name) > 1 {
			if cs, ok := ts.Column(name[1:]); ok {
				return cs, true
			}
		}
	}
	return ColumnStatistic{}, false
}

func resolveRelColStat(node *RelNode, col ColumnID) (ColumnStatistic, bool) {
	for cur := node; cur != nil; {
		if cur.HasTableStats {
			if name, ok := cur.ColNames[col]; ok {
				if cs, exists := lookupTableStatCol(cur.TableStats, name); exists {
					return cs, true
				}
			}
		}
		switch cur.Op {
		case OpLogicalFilter, OpLogicalSort, OpLogicalLimit, OpLogicalTopN, OpLogicalDistinct:
			if len(cur.Children) == 1 {
				cur = cur.Children[0]
				continue
			}
		case OpLogicalProject:
			if len(cur.Children) == 1 {
				mapped := false
				for _, item := range cur.Projections {
					if item.OutputCol == col && item.IsPassThrough {
						col = item.InputCol
						mapped = true
						break
					}
				}
				if mapped {
					cur = cur.Children[0]
					continue
				}
			}
		}
		break
	}
	return ColumnStatistic{}, false
}

func estimatePredListSelectivity(child *RelNode, conjuncts []*Pred, eq *EquivClasses, notNull *ColSet) float64 {
	if len(conjuncts) == 0 {
		return 1.0
	}
	priorNotNull := *notNull
	if child != nil {
		priorNotNull = priorNotNull.Union(child.Props.NotNullCols)
	}

	// Fold in positive filter context to catch contradictions (e.g. x > 10 AND x < 5,
	// x = 5 AND x != 5, x IS NULL AND x = 5) and normalize NOT/IN/OR.
	var folded *Pred
	if len(conjuncts) == 1 {
		folded = FoldPredicateForFilter(conjuncts[0])
	} else {
		folded = FoldPredicateForFilter(CombineConjuncts(conjuncts))
	}
	if folded == nil || folded.Kind == PredTrue {
		return 1.0
	}
	if folded.Kind == PredFalse {
		return 0
	}
	var flatBuf [16]*Pred
	flat := AppendConjuncts(flatBuf[:0], folded)
	for _, c := range flat {
		extractEquivalencesFromPred(c, eq, notNull)
	}
	if eq.Contradictory() {
		return 0
	}

	// Merge paired same-column range bounds (e.g. x >= lo AND x <= hi) into one
	// range selectivity factor rather than treating bounds independently.
	type predRange struct {
		col   ColumnID
		hasLo bool
		loVal string
		loInc bool
		hasHi bool
		hiVal string
		hiInc bool
	}
	var rangesBuf [8]predRange
	ranges := rangesBuf[:0]
	findRange := func(col ColumnID) *predRange {
		for i := range ranges {
			if ranges[i].col == col {
				return &ranges[i]
			}
		}
		ranges = append(ranges, predRange{col: col})
		return &ranges[len(ranges)-1]
	}

	var selsBuf [8]float64
	sels := selsBuf[:0]
	for _, c := range flat {
		switch c.Kind {
		case PredTrue:
			continue
		case PredFalse:
			return 0
		case PredLt, PredLte:
			if isNullScalarJSON(c.ValueJSON) {
				return 0
			}
			if c.ValueJSON != "" {
				r := findRange(c.Col)
				inc := c.Kind == PredLte
				if !r.hasHi {
					r.hasHi, r.hiVal, r.hiInc = true, c.ValueJSON, inc
				} else if cmp, err := compareScalarJSON(c.ValueJSON, r.hiVal); err == nil {
					if cmp < 0 || (cmp == 0 && !inc) {
						r.hiVal, r.hiInc = c.ValueJSON, inc
					}
				}
				continue
			}
			sels = append(sels, 0.33)
		case PredGt, PredGte:
			if isNullScalarJSON(c.ValueJSON) {
				return 0
			}
			if c.ValueJSON != "" {
				r := findRange(c.Col)
				inc := c.Kind == PredGte
				if !r.hasLo {
					r.hasLo, r.loVal, r.loInc = true, c.ValueJSON, inc
				} else if cmp, err := compareScalarJSON(c.ValueJSON, r.loVal); err == nil {
					if cmp > 0 || (cmp == 0 && !inc) {
						r.loVal, r.loInc = c.ValueJSON, inc
					}
				}
				continue
			}
			sels = append(sels, 0.33)
		default:
			s := estimateSinglePredSelectivity(child, c, priorNotNull)
			if s <= 0 {
				return 0
			}
			sels = append(sels, s)
		}
	}

	for i := range ranges {
		r := &ranges[i]
		if r.hasLo && r.hasHi {
			if cmp, err := compareScalarJSON(r.loVal, r.hiVal); err == nil {
				if cmp > 0 || (cmp == 0 && (!r.loInc || !r.hiInc)) {
					return 0
				}
			}
		}
		cs, hasCol := resolveRelColStat(child, r.col)
		est := estimateHistogramRange(cs, hasCol, r.hasLo, r.loVal, r.loInc, r.hasHi, r.hiVal, r.hiInc)
		if est.Value <= 0 {
			return 0
		}
		sels = append(sels, clampSelectivity(est.Value, 1e-6, 1.0))
	}

	return CombineSelectivitiesBackoff(sels)
}

func estimateSinglePredSelectivity(child *RelNode, c *Pred, priorNotNull ColSet) float64 {
	if c == nil || c.Kind == PredTrue {
		return 1.0
	}
	switch c.Kind {
	case PredFalse:
		return 0
	case PredAnd:
		eq := NewEquivClasses()
		nn := priorNotNull.Clone()
		return estimatePredListSelectivity(child, c.Kids, eq, &nn)
	case PredOr:
		if len(c.Kids) == 0 {
			return 0
		}
		// Inclusion-exclusion under independence: 1 - Π(1 - s_i).
		// (Same-column equalities were already merged into PredIn by FoldPredicate.)
		missProb := 1.0
		for _, k := range c.Kids {
			sk := estimateSinglePredSelectivity(child, k, priorNotNull)
			if sk >= 1.0 {
				return 1.0
			}
			if sk > 0 {
				missProb *= (1.0 - sk)
			}
		}
		return clampSelectivity(1.0-missProb, 0, 1.0)
	case PredNot:
		if len(c.Kids) != 1 {
			return 0.5
		}
		inner := c.Kids[0]
		if inner.Kind == PredIsNull {
			return estimateSinglePredSelectivity(child, ColIsNotNull(inner.Col), priorNotNull)
		}
		if inner.Kind == PredIsNotNull {
			return estimateSinglePredSelectivity(child, ColIsNull(inner.Col), priorNotNull)
		}
		innerSel := estimateSinglePredSelectivity(child, inner, priorNotNull)
		// For strict single-column predicates, NULL rows remain UNKNOWN under NOT.
		used := inner.UsedCols()
		if used.Len() == 1 {
			if col, ok := used.First(); ok && inner.RejectsNulls(NewColSet(col)) {
				nonNull := 1.0
				if !priorNotNull.Contains(col) {
					if cs, hasCol := resolveRelColStat(child, col); hasCol {
						nonNull = max(0, 1.0-cs.NullFraction())
					}
				}
				return clampSelectivity(max(0, nonNull-innerSel), 0, nonNull)
			}
		}
		return clampSelectivity(1.0-innerSel, 0, 1.0)
	case PredEq:
		if isNullScalarJSON(c.ValueJSON) {
			return 0
		}
		s := 0.1
		if cs, exists := resolveRelColStat(child, c.Col); exists {
			if c.ValueJSON == "" {
				s = max(0, 1-cs.NullFraction()) / max(1, cs.Distinct().Value)
			} else {
				s = cs.EqualitySelectivity(c.ValueJSON)
			}
		}
		return clampSelectivity(s, 1e-6, 1.0)
	case PredIn:
		nonNull := canonicalizeNonNullScalars(c.ValuesJSON)
		if len(nonNull) == 0 {
			return 0
		}
		s := min(0.9, 0.1*float64(len(nonNull)))
		if cs, exists := resolveRelColStat(child, c.Col); exists {
			sum := 0.0
			for _, v := range nonNull {
				sum += cs.EqualitySelectivity(v)
			}
			s = min(max(0, 1-cs.NullFraction()), sum)
		}
		return clampSelectivity(s, 1e-6, 1.0)
	case PredNeq:
		if isNullScalarJSON(c.ValueJSON) {
			return 0
		}
		if cs, exists := resolveRelColStat(child, c.Col); exists {
			nonNull := max(0, 1-cs.NullFraction())
			eqSel := nonNull / max(1, cs.Distinct().Value)
			if c.ValueJSON != "" {
				eqSel = cs.EqualitySelectivity(c.ValueJSON)
			}
			return clampSelectivity(max(0, nonNull-eqSel), 1e-6, nonNull)
		}
		return 0.9
	case PredLike:
		if isNullScalarJSON(c.ValueJSON) {
			return 0
		}
		if cs, exists := resolveRelColStat(child, c.Col); exists {
			if c.ValueJSON == "" {
				nonNull := max(0, 1-cs.NullFraction())
				return clampSelectivity(0.15*nonNull, 1e-6, nonNull)
			}
			return clampSelectivity(cs.LikeSelectivityEstimate(c.ValueJSON).Value, 1e-6, 1.0)
		}
		if c.ValueJSON == "" {
			return 0.15
		}
		rawPat := c.ValueJSON
		if decoded, ok := decodeCanonicalJSONString(c.ValueJSON); ok {
			rawPat = decoded
		}
		kind, _, litRunes := classifyLikePattern(rawPat)
		return clampSelectivity(unknownLikeSelectivity(kind, litRunes).Value, 1e-6, 1.0)
	case PredLt, PredLte:
		if isNullScalarJSON(c.ValueJSON) {
			return 0
		}
		cs, hasCol := resolveRelColStat(child, c.Col)
		est := estimateHistogramRange(cs, hasCol, false, "", false, c.ValueJSON != "", c.ValueJSON, c.Kind == PredLte)
		return clampSelectivity(est.Value, 1e-6, 1.0)
	case PredGt, PredGte:
		if isNullScalarJSON(c.ValueJSON) {
			return 0
		}
		cs, hasCol := resolveRelColStat(child, c.Col)
		est := estimateHistogramRange(cs, hasCol, c.ValueJSON != "", c.ValueJSON, c.Kind == PredGte, false, "", false)
		return clampSelectivity(est.Value, 1e-6, 1.0)
	case PredIsNull:
		if priorNotNull.Contains(c.Col) {
			return 0
		}
		if cs, exists := resolveRelColStat(child, c.Col); exists {
			nf := cs.NullFraction()
			if nf <= 0 {
				return 1e-6
			}
			return clampSelectivity(nf, 1e-6, 1.0)
		}
		return 0.05
	case PredIsNotNull:
		if priorNotNull.Contains(c.Col) {
			return 1.0
		}
		if cs, exists := resolveRelColStat(child, c.Col); exists {
			nonNull := max(0, 1-cs.NullFraction())
			if nonNull <= 0 {
				return 0
			}
			return clampSelectivity(nonNull, 1e-6, 1.0)
		}
		return 0.95
	default:
		return 0.5
	}
}

// CombineSelectivitiesBackoff combines independent/partially-correlated
// predicate selectivities using exponential backoff (s_1 * s_2^(1/2) * s_3^(1/4)...)
// sorted from most selective to least selective to prevent cardinality collapse.
func CombineSelectivitiesBackoff(selectivities []float64) float64 {
	if len(selectivities) == 0 {
		return 1.0
	}
	if len(selectivities) == 1 {
		s := selectivities[0]
		if s <= 0 {
			return 0
		}
		if s >= 1 {
			return 1.0
		}
		return s
	}
	var stackBuf [8]float64
	var sorted []float64
	if len(selectivities) <= len(stackBuf) {
		sorted = stackBuf[:len(selectivities)]
		copy(sorted, selectivities)
	} else {
		sorted = slices.Clone(selectivities)
	}
	slices.Sort(sorted)
	combined := 1.0
	exp := 1.0
	for _, s := range sorted {
		if s <= 0 {
			return 0
		}
		if s >= 1 {
			continue
		}
		combined *= powApprox(s, exp)
		exp *= 0.5
	}
	return combined
}

func powApprox(base, exp float64) float64 {
	if exp == 1.0 {
		return base
	}
	if exp <= 0 {
		return 1.0
	}
	if base <= 0 {
		return 0
	}
	// Fast exact powers for 0.5, 0.25, 0.125 using hardware math.Sqrt.
	res := base
	for e := exp; e < 1.0; e *= 2.0 {
		res = math.Sqrt(res)
	}
	return res
}

// FormatTree renders a concise multi-line representation of n for EXPLAIN and tests.
func (n *RelNode) FormatTree() string {
	var b strings.Builder
	n.formatTree(&b, 0)
	return b.String()
}

func (n *RelNode) formatTree(b *strings.Builder, depth int) {
	if n == nil {
		return
	}
	b.WriteString(strings.Repeat("  ", depth))
	b.WriteString(n.Op.String())
	switch n.Op {
	case OpLogicalScan:
		fmt.Fprintf(b, " %s cols=%v filters=%d", n.Table, n.Columns, len(n.PushedFilters))
		if n.HasPushedLim {
			fmt.Fprintf(b, " limit=%d", n.PushedLimit)
		}
	case OpLogicalJoin, OpLogicalSemiJoin, OpLogicalAntiJoin, OpLogicalMarkJoin, OpLogicalApply:
		fmt.Fprintf(b, " (%s)", n.JoinType)
	case OpLogicalAggregate:
		fmt.Fprintf(b, " keys=%v aggs=%d", n.GroupKeys, len(n.Aggs))
		if n.IsSinglePhase {
			b.WriteString(" [single-phase]")
		} else if n.IsPartial {
			b.WriteString(" [partial]")
		} else if n.IsFinal {
			b.WriteString(" [final]")
		}
	case OpLogicalTopN:
		fmt.Fprintf(b, " limit=%d offset=%d order=%d", n.Limit, n.Offset, len(n.OrderBy))
	case OpLogicalLimit:
		fmt.Fprintf(b, " limit=%d offset=%d", n.Limit, n.Offset)
	}
	for _, c := range n.Children {
		b.WriteByte('\n')
		c.formatTree(b, depth+1)
	}
}

const relCatalogChunkSize = 8

// RelMemoCatalog owns immutable operator payloads keyed by PrivateID when
// lowering a RelNode tree into a Cascades Memo.
type RelMemoCatalog struct {
	chunks []*[relCatalogChunkSize]RelNode
	next   PrivateID
}

// NewRelMemoCatalog creates an empty catalog for memo lowering.
func NewRelMemoCatalog() *RelMemoCatalog {
	return &RelMemoCatalog{
		next: 1,
	}
}

// Register stores a copy of node metadata and returns its PrivateID.
func (c *RelMemoCatalog) Register(node *RelNode) PrivateID {
	id := c.next
	c.next++
	idx := int(id - 1)
	chunkIdx := idx / relCatalogChunkSize
	slotIdx := idx % relCatalogChunkSize
	if chunkIdx >= len(c.chunks) {
		c.chunks = append(c.chunks, new([relCatalogChunkSize]RelNode))
	}
	cp := *node
	cp.Children = nil
	c.chunks[chunkIdx][slotIdx] = cp
	return id
}

// Get returns the metadata associated with id.
func (c *RelMemoCatalog) Get(id PrivateID) (*RelNode, bool) {
	if c == nil || id == 0 || id >= c.next {
		return nil, false
	}
	idx := int(id - 1)
	return &c.chunks[idx/relCatalogChunkSize][idx%relCatalogChunkSize], true
}

// LowerToMemo converts a RelNode tree into hash-consed equivalence groups in memo.
func LowerToMemo(root *RelNode, memo *Memo, catalog *RelMemoCatalog) (GroupID, error) {
	if root == nil || memo == nil {
		return NoGroup, ErrInvalidMemo
	}
	root.DeriveProperties()
	return lowerNodeToMemo(root, memo, catalog)
}

func lowerNodeToMemo(node *RelNode, memo *Memo, catalog *RelMemoCatalog) (GroupID, error) {
	var groupBuf [4]GroupID
	var childGroups []GroupID
	if len(node.Children) <= len(groupBuf) {
		childGroups = groupBuf[:len(node.Children)]
	} else {
		childGroups = make([]GroupID, len(node.Children))
	}
	for i, c := range node.Children {
		gid, err := lowerNodeToMemo(c, memo, catalog)
		if err != nil {
			return NoGroup, err
		}
		childGroups[i] = gid
	}
	var priv PrivateID
	if catalog != nil {
		priv = catalog.Register(node)
	}
	expr := Expression{
		Op:       node.Op,
		Children: childGroups,
		Private:  priv,
	}
	gid, _, err := memo.Intern(expr, node.Props)
	return gid, err
}
