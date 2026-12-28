package planner

import "slices"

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
	// Kids holds operands for PredAnd, PredOr, PredNot.
	Kids []Pred
	// ValuesJSON holds canonical JSON scalars for PredIn.
	ValuesJSON []string
	// ValueJSON is the canonical JSON scalar for single-value comparisons.
	ValueJSON string
	// Label is an optional human-readable description for PredCustom.
	Label string
	// CustomCols records referenced columns for opaque PredCustom expressions.
	CustomCols ColSet
	// Subquery is set for PredExists / PredNotExists / PredInSubquery / PredNotInSubquery.
	Subquery *RelNode
	// Col and RightCol name bound columns.
	Col      ColumnID
	RightCol ColumnID
	// InnerCol is the subquery's output column for IN / NOT IN subqueries.
	InnerCol ColumnID
	Kind     PredKind
	// RightOp is the comparison operator for PredColCmp (PredLt/Lte/Gt/Gte/Neq).
	RightOp PredKind
	// CustomStrict indicates whether PredCustom returns NULL/FALSE when any
	// referenced column is NULL (enabling outer-to-inner join simplification).
	CustomStrict bool
}

// Constructors for ergonomic predicate building.
func TruePred() *Pred  { return &Pred{Kind: PredTrue} }
func FalsePred() *Pred { return &Pred{Kind: PredFalse} }

func AndPred(kids ...*Pred) *Pred {
	if len(kids) == 0 {
		return &Pred{Kind: PredAnd}
	}
	packed := make([]Pred, 0, len(kids))
	for _, k := range kids {
		if k != nil {
			packed = append(packed, *k)
		}
	}
	return &Pred{Kind: PredAnd, Kids: packed}
}

func OrPred(kids ...*Pred) *Pred {
	if len(kids) == 0 {
		return &Pred{Kind: PredOr}
	}
	packed := make([]Pred, 0, len(kids))
	for _, k := range kids {
		if k != nil {
			packed = append(packed, *k)
		}
	}
	return &Pred{Kind: PredOr, Kids: packed}
}

func NotPred(kid *Pred) *Pred {
	if kid == nil {
		return &Pred{Kind: PredNot}
	}
	return &Pred{Kind: PredNot, Kids: []Pred{*kid}}
}

func ColEqConst(col ColumnID, val string) *Pred {
	return ColCmpConst(PredEq, col, val)
}

func ColCmpConst(kind PredKind, col ColumnID, val string) *Pred {
	return &Pred{Kind: kind, Col: col, ValueJSON: canonicalScalarOrRaw(val)}
}

func ColInConsts(col ColumnID, vals ...string) *Pred {
	norm := make([]string, len(vals))
	for i, v := range vals {
		norm[i] = canonicalScalarOrRaw(v)
	}
	return &Pred{Kind: PredIn, Col: col, ValuesJSON: norm}
}

func canonicalScalarOrRaw(value string) string {
	if c, err := CanonicalScalarJSON(value); err == nil {
		return c
	}
	return value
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
	cp := p.cloneValue()
	return &cp
}

func (p *Pred) cloneValue() Pred {
	cp := *p
	cp.Kids = clonePredicates(p.Kids)
	cp.ValuesJSON = slices.Clone(p.ValuesJSON)
	cp.CustomCols = p.CustomCols.Clone()
	if p.Subquery != nil {
		cp.Subquery = p.Subquery.Clone()
	}
	return cp
}

func clonePredicates(preds []Pred) []Pred {
	if len(preds) == 0 {
		return preds
	}
	out := make([]Pred, len(preds))
	for i := range preds {
		out[i] = preds[i].cloneValue()
	}
	return out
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
		for i := range p.Kids {
			out.UnionWith(p.Kids[i].UsedCols())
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
		for i := range p.Kids {
			if p.Kids[i].HasSubquery() {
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
		for i := range p.Kids {
			if p.Kids[i].RejectsNulls(cols) {
				return true
			}
		}
		return false
	case PredOr:
		if len(p.Kids) == 0 {
			return false
		}
		for i := range p.Kids {
			if !p.Kids[i].RejectsNulls(cols) {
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
		kids := make([]Pred, len(p.Kids))
		for i := range p.Kids {
			mapped := p.Kids[i].RemapCols(mapping)
			if mapped == nil {
				return nil
			}
			kids[i] = *mapped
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
	if p == nil || other == nil {
		return p == other
	}
	if p.Kind != other.Kind || p.Col != other.Col || p.RightCol != other.RightCol ||
		p.RightOp != other.RightOp || p.ValueJSON != other.ValueJSON ||
		p.InnerCol != other.InnerCol || p.Label != other.Label ||
		p.CustomStrict != other.CustomStrict || !p.CustomCols.Equal(other.CustomCols) ||
		!slices.Equal(p.ValuesJSON, other.ValuesJSON) || len(p.Kids) != len(other.Kids) {
		return false
	}
	for i := range p.Kids {
		if !p.Kids[i].Equal(&other.Kids[i]) {
			return false
		}
	}
	return p.Subquery == other.Subquery
}

// AppendConjuncts appends the flattened conjuncts of p onto dst without
// allocating intermediate slices for nested PredAnd trees.
func AppendConjuncts(dst []Pred, p *Pred) []Pred {
	if p == nil || p.Kind == PredTrue {
		return dst
	}
	if p.Kind != PredAnd {
		return append(dst, *p)
	}
	for i := range p.Kids {
		dst = AppendConjuncts(dst, &p.Kids[i])
	}
	return dst
}

// CombineConjuncts builds a canonical conjunction from preds, deduplicating
// identical conjuncts and folding TRUE / FALSE constants.
func CombineConjuncts(preds []Pred) *Pred {
	if len(preds) == 0 {
		return TruePred()
	}
	if len(preds) == 1 {
		p := &preds[0]
		if p.Kind == PredTrue {
			return TruePred()
		}
		if p.Kind == PredFalse {
			return FalsePred()
		}
		if p.Kind != PredAnd {
			return p.Fold()
		}
	}
	var rawBuf [16]Pred
	var uniqBuf [16]Pred
	unique := uniqBuf[:0]
	for i := range preds {
		flat := AppendConjuncts(rawBuf[:0], &preds[i])
		for j := range flat {
			p, _ := flat[j].foldChanged()
			if p.Kind == PredTrue {
				continue
			}
			if p.Kind == PredFalse {
				return FalsePred()
			}
			if p.Kind == PredAnd {
				for k := range p.Kids {
					sub := &p.Kids[k]
					if !predSliceContains(unique, sub) {
						unique = append(unique, *sub)
					}
				}
				continue
			}
			if !predSliceContains(unique, &p) {
				unique = append(unique, p)
			}
		}
	}
	switch len(unique) {
	case 0:
		return TruePred()
	case 1:
		cp := unique[0]
		return &cp
	default:
		out := make([]Pred, len(unique))
		copy(out, unique)
		return &Pred{Kind: PredAnd, Kids: out}
	}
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
