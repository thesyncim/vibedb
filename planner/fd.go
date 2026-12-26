package planner

import (
	"slices"
	"strings"
)

// EquivClass represents one equivalence class of columns known to hold equal
// values (via equality predicates such as a = b AND b = c), plus an optional
// bound canonical constant scalar (e.g., b = 5 => a = 5, c = 5).
type EquivClass struct {
	Members      ColSet
	HasConstant  bool
	ConstantJSON string
}

// EquivClasses tracks column equivalence classes and implied constants for an
// equivalence group or relational subtree. It supports transitive closure,
// implied predicate derivation, and contradiction detection (a = 1 AND a = 2).
type EquivClasses struct {
	classes       []EquivClass
	contradictory bool
}

// NewEquivClasses creates an empty equivalence-class tracker.
func NewEquivClasses() *EquivClasses {
	return &EquivClasses{}
}

// Contradictory reports whether conflicting constants were equated (e.g. a = 1
// AND a = 2, or a = b AND a = 1 AND b = 2), proving the relation is empty.
func (e *EquivClasses) Contradictory() bool {
	return e != nil && e.contradictory
}

// Empty reports whether no equivalences or constants are recorded.
func (e *EquivClasses) Empty() bool {
	return e == nil || (!e.contradictory && len(e.classes) == 0)
}

// Classes returns a copy of all non-empty equivalence classes in canonical order.
func (e *EquivClasses) Classes() []EquivClass {
	if e == nil || len(e.classes) == 0 {
		return nil
	}
	out := make([]EquivClass, len(e.classes))
	for i, c := range e.classes {
		out[i] = EquivClass{
			Members:      c.Members.Clone(),
			HasConstant:  c.HasConstant,
			ConstantJSON: c.ConstantJSON,
		}
	}
	return out
}

func (e *EquivClasses) findClass(col ColumnID) int {
	for i := range e.classes {
		if e.classes[i].Members.Contains(col) {
			return i
		}
	}
	return -1
}

// AddEquality records colA = colB, merging their equivalence classes and
// checking constant consistency.
func (e *EquivClasses) AddEquality(colA, colB ColumnID) {
	if e == nil {
		return
	}
	if colA == colB {
		return
	}
	ia := e.findClass(colA)
	ib := e.findClass(colB)
	switch {
	case ia < 0 && ib < 0:
		var s ColSet
		s.Add(colA)
		s.Add(colB)
		e.classes = append(e.classes, EquivClass{Members: s})
	case ia >= 0 && ib < 0:
		e.classes[ia].Members.Add(colB)
	case ia < 0 && ib >= 0:
		e.classes[ib].Members.Add(colA)
	case ia == ib:
		return
	default:
		if ia > ib {
			ia, ib = ib, ia
		}
		a := &e.classes[ia]
		b := &e.classes[ib]
		a.Members.UnionWith(b.Members)
		if b.HasConstant {
			if a.HasConstant {
				if !equalCanonicalScalars(a.ConstantJSON, b.ConstantJSON) {
					e.contradictory = true
				}
			} else {
				a.HasConstant = true
				a.ConstantJSON = b.ConstantJSON
			}
		}
		e.classes = slices.Delete(e.classes, ib, ib+1)
	}
	if len(e.classes) > 1 {
		e.canonicalize()
	}
}

// AddConstant records col = canonicalJSON. If col's equivalence class already
// has a different constant, the equivalence set becomes contradictory.
func (e *EquivClasses) AddConstant(col ColumnID, canonicalJSON string) {
	if e == nil {
		return
	}
	if normalized, err := CanonicalScalarJSON(canonicalJSON); err == nil {
		canonicalJSON = normalized
	}
	idx := e.findClass(col)
	if idx < 0 {
		var s ColSet
		s.Add(col)
		e.classes = append(e.classes, EquivClass{
			Members:      s,
			HasConstant:  true,
			ConstantJSON: canonicalJSON,
		})
		if len(e.classes) > 1 {
			e.canonicalize()
		}
		return
	}
	c := &e.classes[idx]
	if c.HasConstant {
		if !equalCanonicalScalars(c.ConstantJSON, canonicalJSON) {
			e.contradictory = true
		}
		return
	}
	c.HasConstant = true
	c.ConstantJSON = canonicalJSON
}

func compareScalarJSON(a, b string) (int, error) {
	if cmp, err := CompareCanonicalScalarJSON(a, b); err == nil {
		return cmp, nil
	}
	ca, err := CanonicalScalarJSON(a)
	if err != nil {
		return 0, err
	}
	cb, err := CanonicalScalarJSON(b)
	if err != nil {
		return 0, err
	}
	return CompareCanonicalScalarJSON(ca, cb)
}

func equalCanonicalScalars(a, b string) bool {
	if a == b {
		return true
	}
	cmp, err := compareScalarJSON(a, b)
	return err == nil && cmp == 0
}

// Equivalent reports whether colA and colB belong to the same equivalence class.
func (e *EquivClasses) Equivalent(colA, colB ColumnID) bool {
	if colA == colB {
		return true
	}
	if e == nil {
		return false
	}
	ia := e.findClass(colA)
	return ia >= 0 && e.classes[ia].Members.Contains(colB)
}

// Canonical returns the canonical representative (lowest ColumnID) for col.
func (e *EquivClasses) Canonical(col ColumnID) ColumnID {
	if e == nil {
		return col
	}
	idx := e.findClass(col)
	if idx < 0 {
		return col
	}
	first, ok := e.classes[idx].Members.First()
	if !ok {
		return col
	}
	return first
}

// ClassMembers returns all columns equivalent to col (including col itself).
func (e *EquivClasses) ClassMembers(col ColumnID) ColSet {
	if e == nil {
		return NewColSet(col)
	}
	idx := e.findClass(col)
	if idx < 0 {
		return NewColSet(col)
	}
	return e.classes[idx].Members.Clone()
}

// ConstantOf returns the constant scalar bound to col's equivalence class, if any.
func (e *EquivClasses) ConstantOf(col ColumnID) (string, bool) {
	if e == nil {
		return "", false
	}
	idx := e.findClass(col)
	if idx < 0 || !e.classes[idx].HasConstant {
		return "", false
	}
	return e.classes[idx].ConstantJSON, true
}

// Merge merges all equalities and constants from other into e.
func (e *EquivClasses) Merge(other *EquivClasses) {
	if e == nil || other == nil {
		return
	}
	if other.contradictory {
		e.contradictory = true
	}
	for _, c := range other.classes {
		first, ok := c.Members.First()
		if !ok {
			continue
		}
		if c.HasConstant {
			e.AddConstant(first, c.ConstantJSON)
		}
		c.Members.ForEach(func(col ColumnID) bool {
			if col != first {
				e.AddEquality(first, col)
			}
			return true
		})
	}
}

// Project restricts equivalence classes to columns in keep.
func (e *EquivClasses) Project(keep ColSet) *EquivClasses {
	if e == nil {
		return nil
	}
	out := &EquivClasses{contradictory: e.contradictory}
	for _, c := range e.classes {
		members := c.Members.Intersect(keep)
		if members.Empty() {
			continue
		}
		if members.Len() == 1 && !c.HasConstant {
			continue
		}
		out.classes = append(out.classes, EquivClass{
			Members:      members,
			HasConstant:  c.HasConstant,
			ConstantJSON: c.ConstantJSON,
		})
	}
	if len(out.classes) > 1 {
		out.canonicalize()
	}
	return out
}

// ImpliedEquality represents a derived column-to-column equality a = b.
type ImpliedEquality struct {
	Left  ColumnID
	Right ColumnID
}

// ImpliedConstant represents a derived column-to-constant equality col = val.
type ImpliedConstant struct {
	Column       ColumnID
	ConstantJSON string
}

// DeriveImpliedPredicates computes the transitive closure of column equalities
// (a = b AND b = c => a = c) and constant propagations (a = b AND b = 5 => a = 5)
// across all equivalence classes.
func (e *EquivClasses) DeriveImpliedPredicates() ([]ImpliedEquality, []ImpliedConstant) {
	if e == nil || len(e.classes) == 0 {
		return nil, nil
	}
	var eqs []ImpliedEquality
	var consts []ImpliedConstant
	for _, c := range e.classes {
		cols := c.Members.ToSlice()
		if c.HasConstant {
			for _, col := range cols {
				consts = append(consts, ImpliedConstant{
					Column:       col,
					ConstantJSON: c.ConstantJSON,
				})
			}
		}
		for i := 0; i < len(cols); i++ {
			for j := i + 1; j < len(cols); j++ {
				eqs = append(eqs, ImpliedEquality{Left: cols[i], Right: cols[j]})
			}
		}
	}
	return eqs, consts
}

// Clone returns a deep copy of e.
func (e *EquivClasses) Clone() *EquivClasses {
	if e == nil {
		return nil
	}
	out := &EquivClasses{
		contradictory: e.contradictory,
		classes:       e.Classes(),
	}
	return out
}

// Equal reports whether e and other represent the same equivalence relation.
func (e *EquivClasses) Equal(other *EquivClasses) bool {
	if e.Empty() && other.Empty() {
		return true
	}
	if e == nil || other == nil {
		return false
	}
	if e.contradictory != other.contradictory || len(e.classes) != len(other.classes) {
		return false
	}
	for i := range e.classes {
		a, b := e.classes[i], other.classes[i]
		if a.HasConstant != b.HasConstant || a.ConstantJSON != b.ConstantJSON || !a.Members.Equal(b.Members) {
			return false
		}
	}
	return true
}

func (e *EquivClasses) canonicalize() {
	slices.SortFunc(e.classes, func(a, b EquivClass) int {
		fa, oka := a.Members.First()
		fb, okb := b.Members.First()
		if !oka && !okb {
			return strings.Compare(a.ConstantJSON, b.ConstantJSON)
		}
		if !oka {
			return -1
		}
		if !okb {
			return 1
		}
		if fa < fb {
			return -1
		}
		if fa > fb {
			return 1
		}
		return strings.Compare(a.ConstantJSON, b.ConstantJSON)
	})
}

func (e *EquivClasses) hash(h, salt uint64) uint64 {
	if e == nil || e.Empty() {
		return h
	}
	h = indexHashAdd(h, salt, uint64(boolByte(e.contradictory)))
	h = indexHashAdd(h, salt, uint64(len(e.classes)))
	for _, c := range e.classes {
		h = c.Members.hash(h, salt)
		h = indexHashAdd(h, salt, uint64(boolByte(c.HasConstant)))
		for i := 0; i < len(c.ConstantJSON); i++ {
			h = indexHashAdd(h, salt, uint64(c.ConstantJSON[i]))
		}
	}
	return h
}

// FunctionalDep states that Determinant functionally determines Dependent
// (Determinant -> Dependent). When Lax is true, NULL values in Determinant may
// not uniquely determine Dependent (SQL UNIQUE constraint with NULLs); when
// Lax is false (strict FD, e.g. NOT NULL PRIMARY KEY, equality, or constancy),
// Determinant strictly determines Dependent.
type FunctionalDep struct {
	Determinant ColSet
	Dependent   ColSet
	Lax         bool
}

// FDSet stores a set of functional dependencies, constant columns, and column
// equivalences for a relational expression or memo group. It enables key
// inference, ordering simplification, redundant Sort elimination, and
// redundant GROUP BY / DISTINCT elimination.
type FDSet struct {
	Deps      []FunctionalDep
	Constants ColSet
}

// Empty reports whether the FDSet has no dependencies or constants.
func (f FDSet) Empty() bool {
	return len(f.Deps) == 0 && f.Constants.Empty()
}

// AddStrictKey records a strict key functional dependency: key -> allCols.
func (f *FDSet) AddStrictKey(key, allCols ColSet) {
	f.AddDep(key, allCols, false)
}

// AddLaxKey records a lax (NULL-permitting) key FD: key -> allCols.
func (f *FDSet) AddLaxKey(key, allCols ColSet) {
	f.AddDep(key, allCols, true)
}

// AddDep adds a functional dependency det -> dep, coalescing with any existing
// entry having the same determinant and strictness.
func (f *FDSet) AddDep(det, dep ColSet, lax bool) {
	diff := dep.Difference(det)
	if diff.Empty() {
		return
	}
	for i := range f.Deps {
		if f.Deps[i].Lax == lax && f.Deps[i].Determinant.Equal(det) {
			f.Deps[i].Dependent.UnionWith(diff)
			return
		}
	}
	f.Deps = append(f.Deps, FunctionalDep{Determinant: det.Clone(), Dependent: diff, Lax: lax})
}

// AddConstant records that col is constant (∅ -> {col}).
func (f *FDSet) AddConstant(col ColumnID) {
	f.Constants.Add(col)
}

// AddEquivalence records bidirectional strict dependencies {a} -> {b} and {b} -> {a}.
func (f *FDSet) AddEquivalence(a, b ColumnID) {
	if a == b {
		return
	}
	f.AddDep(NewColSet(a), NewColSet(b), false)
	f.AddDep(NewColSet(b), NewColSet(a), false)
}

// AddFromEquivClasses incorporates all equivalences and constants from eq.
func (f *FDSet) AddFromEquivClasses(eq *EquivClasses) {
	if eq == nil {
		return
	}
	for _, c := range eq.classes {
		if c.HasConstant {
			f.Constants.UnionWith(c.Members)
		}
		first, ok := c.Members.First()
		if !ok {
			continue
		}
		c.Members.ForEach(func(col ColumnID) bool {
			if col != first {
				f.AddEquivalence(first, col)
			}
			return true
		})
	}
}

// Closure computes the Armstrong closure of cols under f (including constants
// and optional notNull constraints to promote lax FDs whose determinants are
// all NOT NULL).
func (f FDSet) Closure(cols ColSet, notNull ColSet) ColSet {
	closure := cols.Union(f.Constants)
	changed := true
	for changed {
		changed = false
		for _, dep := range f.Deps {
			if dep.Lax && !dep.Determinant.SubsetOf(notNull) {
				continue
			}
			if dep.Determinant.SubsetOf(closure) && !dep.Dependent.SubsetOf(closure) {
				closure.UnionWith(dep.Dependent)
				changed = true
			}
		}
	}
	return closure
}

// ImpliesKey reports whether cols functionally determines allCols (i.e., cols
// is a superkey of the relation).
func (f FDSet) ImpliesKey(cols, allCols, notNull ColSet) bool {
	if allCols.Empty() {
		return true
	}
	return allCols.SubsetOf(f.Closure(cols, notNull))
}

// SimplifyOrdering removes ordering columns that are constant or already
// functionally determined by an earlier prefix of the ordering.
// For example, if pk -> {a, b}, then ORDER BY pk, a simplifies to ORDER BY pk;
// if c is constant, ORDER BY c, d simplifies to ORDER BY d.
func (f FDSet) SimplifyOrdering(order []OrderingColumn, notNull ColSet) []OrderingColumn {
	if len(order) == 0 {
		return nil
	}
	determined := f.Closure(ColSet{}, notNull)
	out := make([]OrderingColumn, 0, len(order))
	for _, term := range order {
		if determined.Contains(term.Column) {
			continue
		}
		out = append(out, term)
		determined.Add(term.Column)
		determined = f.Closure(determined, notNull)
	}
	return out
}

// SimplifyGroupBy prunes grouping keys that are constant or functionally
// determined by other grouping keys, and reports whether groupKeys already
// uniquely identify every input row (isKey == true), which allows eliminating
// duplicate-only GROUP BY / DISTINCT operators.
func (f FDSet) SimplifyGroupBy(groupKeys, allCols, notNull ColSet) (minimal ColSet, isKey bool) {
	isKey = f.ImpliesKey(groupKeys, allCols, notNull)
	minimal = groupKeys.Clone()
	// Try dropping redundant keys that remain implied by the remaining keys.
	cols := groupKeys.ToSlice()
	for _, col := range cols {
		// Never drop the last remaining grouping key (even if constant):
		// dropping the final key turns GROUP BY into a scalar aggregate,
		// which changes empty-input results from 0 rows to 1 row!
		if minimal.Len() <= 1 {
			break
		}
		candidate := minimal.Clone()
		candidate.Remove(col)
		if f.Closure(candidate, notNull).Contains(col) {
			minimal = candidate
		}
	}
	return minimal, isKey
}

// Project retains dependencies relevant to keepCols.
func (f FDSet) Project(keepCols ColSet) FDSet {
	out := FDSet{Constants: f.Constants.Intersect(keepCols)}
	for _, dep := range f.Deps {
		if dep.Determinant.SubsetOf(keepCols) {
			rem := dep.Dependent.Intersect(keepCols)
			if !rem.Empty() {
				out.Deps = append(out.Deps, FunctionalDep{
					Determinant: dep.Determinant.Clone(),
					Dependent:   rem,
					Lax:         dep.Lax,
				})
			}
		}
	}
	return out
}

// Clone returns a deep copy of f.
func (f FDSet) Clone() FDSet {
	if f.Empty() {
		return FDSet{}
	}
	out := FDSet{
		Constants: f.Constants.Clone(),
		Deps:      make([]FunctionalDep, len(f.Deps)),
	}
	for i, d := range f.Deps {
		out.Deps[i] = FunctionalDep{
			Determinant: d.Determinant.Clone(),
			Dependent:   d.Dependent.Clone(),
			Lax:         d.Lax,
		}
	}
	return out
}

// Equal reports exact structural equality of two FDSets.
func (f FDSet) Equal(other FDSet) bool {
	if !f.Constants.Equal(other.Constants) || len(f.Deps) != len(other.Deps) {
		return false
	}
	for i := range f.Deps {
		a, b := f.Deps[i], other.Deps[i]
		if a.Lax != b.Lax || !a.Determinant.Equal(b.Determinant) || !a.Dependent.Equal(b.Dependent) {
			return false
		}
	}
	return true
}

func (f FDSet) hash(h, salt uint64) uint64 {
	if f.Empty() {
		return h
	}
	h = f.Constants.hash(h, salt)
	h = indexHashAdd(h, salt, uint64(len(f.Deps)))
	for _, d := range f.Deps {
		h = d.Determinant.hash(h, salt)
		h = d.Dependent.hash(h, salt)
		h = indexHashAdd(h, salt, uint64(boolByte(d.Lax)))
	}
	return h
}
