package gateway

import (
	"strconv"

	queryplanner "github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/distribution"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

type coordinatorPredicate struct {
	expr *sqlast.Expr
	base int
}

type coordinatorConstraintTable struct {
	idx  bytemap.Table[uint32]
	vals []distribution.BoundConstraints
}

func (t *coordinatorConstraintTable) get(table string) (distribution.BoundConstraints, bool) {
	if t == nil {
		return nil, false
	}
	i, ok := t.idx.GetString(table)
	if !ok {
		return nil, false
	}
	return t.vals[i], true
}

func (t *coordinatorConstraintTable) set(table string, c distribution.BoundConstraints) {
	if i, ok := t.idx.GetString(table); ok {
		t.vals[i] = c
		return
	}
	t.idx.PutString(table, uint32(len(t.vals)))
	t.vals = append(t.vals, c)
}

// coordinatorConstraints tracks each physical occurrence independently. Reused
// relations require the union of their consumers' domains; an unconstrained
// consumer therefore prevents pruning that table. Inherited predicates cross
// only plain path projections, never LIMIT, window, aggregate, or recursive
// boundaries that would change which rows the inner statement selects.
func (snap *Snapshot) coordinatorConstraints(root *sqlast.SelectStmt, args []any) (coordinatorConstraintTable, error) {
	var result coordinatorConstraintTable
	type baseEntry struct {
		stmt *sqlast.SelectStmt
		base int
	}
	type aliasEntry struct {
		stmt *sqlast.SelectStmt
		cols []string
	}
	var bases []baseEntry
	var aliases []aliasEntry
	lookupBase := func(s *sqlast.SelectStmt) (int, bool) {
		for i := range bases {
			if bases[i].stmt == s {
				return bases[i].base, true
			}
		}
		return 0, false
	}
	lookupAlias := func(s *sqlast.SelectStmt) []string {
		for i := range aliases {
			if aliases[i].stmt == s {
				return aliases[i].cols
			}
		}
		return nil
	}
	var index func(*sqlast.SelectStmt, int)
	index = func(s *sqlast.SelectStmt, base int) {
		if s == nil {
			return
		}
		if _, ok := lookupBase(s); ok {
			return
		}
		bases = append(bases, baseEntry{stmt: s, base: base})
		if s.With != nil {
			for _, cte := range s.With.CTEs {
				updated := false
				for i := range aliases {
					if aliases[i].stmt == cte.Query {
						aliases[i].cols = cte.Columns
						updated = true
						break
					}
				}
				if !updated {
					aliases = append(aliases, aliasEntry{stmt: cte.Query, cols: cte.Columns})
				}
				index(cte.Query, base+cte.Query.ParamBase)
			}
		}
		for _, ref := range s.From {
			if ref.Query != nil {
				index(ref.Query, base+ref.Query.ParamBase)
			}
		}
	}
	index(root, 0)
	var visit func(*sqlast.SelectStmt, []coordinatorPredicate, []*sqlast.SelectStmt) error
	add := func(table string, predicates []coordinatorPredicate) error {
		placement, _, _, ok := snap.plannerTableFor(table)
		if !ok {
			return ErrTableNotPlaced
		}
		var expression *sqlast.Expr
		for _, p := range predicates {
			leaf := coordinatorMapPredicate(p.expr, p.base, func(path *sqlast.PathExpr) *sqlast.PathExpr { return path })
			expression = coordinatorAnd(expression, leaf)
		}
		constraints, err := coordinatorBindConstraints(placement.Columns, expression, args)
		if err != nil {
			return err
		}
		prior, seen := result.get(table)
		if !seen {
			result.set(table, constraints)
			return nil
		}
		for i := range prior {
			prior[i], err = coordinatorCombineDomain(prior[i], constraints[i], true)
			if err != nil {
				return err
			}
		}
		return nil
	}
	visit = func(s *sqlast.SelectStmt, inherited []coordinatorPredicate, active []*sqlast.SelectStmt) error {
		if s == nil {
			return nil
		}
		for _, prev := range active {
			if prev == s {
				// Set leaves and recursive iterations can require different source sets.
				// Keep their union complete until a leaf-specific lineage proof is present.
				for _, table := range coordinatorPhysicalTables(s) {
					if err := add(table, nil); err != nil {
						return err
					}
				}
				return nil
			}
		}
		nextActive := append(active, s)
		if s.Set != nil {
			var walk func(*sqlast.SetExpr) error
			walk = func(e *sqlast.SetExpr) error {
				if e == nil {
					return nil
				}
				if e.Select != nil {
					sb, _ := lookupBase(s)
					index(e.Select, sb+e.Select.ParamBase)
					if err := visit(e.Select, nil, nextActive); err != nil {
						return err
					}
				}
				if err := walk(e.Left); err != nil {
					return err
				}
				if err := walk(e.Right); err != nil {
					return err
				}
				return walk(e.Child)
			}
			return walk(s.Set.Root)
		}
		sb, _ := lookupBase(s)
		predicates := append([]coordinatorPredicate(nil), inherited...)
		predicates = append(predicates, coordinatorPredicate{s.Where, sb})
		if s.Correlation != nil {
			predicates = nil
		} else if implied := coordinatorImpliedConstantPredicates(s, predicates, args); len(implied) > 0 {
			predicates = append(predicates, implied...)
		}
		for source, ref := range s.From {
			var mapped []coordinatorPredicate
			for _, p := range predicates {
				translated := coordinatorMapPredicate(p.expr, p.base, func(path *sqlast.PathExpr) *sqlast.PathExpr {
					path = coordinatorEquivalentPath(s, source, path)
					if path == nil || path.MergedUsing != 0 {
						return nil
					}
					clone := *path
					clone.Source = 0
					return &clone
				})
				if translated != nil {
					mapped = append(mapped, coordinatorPredicate{translated, 0})
				}
			}
			if ref.Kind == sqlast.RelationTable {
				if err := add(ref.Name, mapped); err != nil {
					return err
				}
				continue
			}
			var pushed []coordinatorPredicate
			if coordinatorTransparentProjection(ref.Query) {
				refAliases := lookupAlias(ref.Query)
				for _, p := range mapped {
					translated := coordinatorMapPredicate(p.expr, 0, func(path *sqlast.PathExpr) *sqlast.PathExpr {
						return coordinatorProjectionPath(ref.Query, refAliases, path)
					})
					if translated != nil {
						pushed = append(pushed, coordinatorPredicate{translated, 0})
					}
				}
			}
			if err := visit(ref.Query, pushed, nextActive); err != nil {
				return err
			}
		}
		// Subqueries, in any clause, may read tables not present in FROM, or
		// read those of FROM whole. They retain their own WHERE predicates;
		// outer correlations remain unbound.
		return sqlast.EachSubquery(s, func(q *sqlast.SelectStmt) error {
			index(q, sb+q.ParamBase)
			return visit(q, nil, nextActive)
		})
	}
	var activeBuf [8]*sqlast.SelectStmt
	if err := visit(root, nil, activeBuf[:0]); err != nil {
		return coordinatorConstraintTable{}, err
	}
	// A table that was not visited above is widened; missing proof must never
	// become an empty set.
	for _, table := range coordinatorPhysicalTables(root) {
		if _, ok := result.get(table); !ok {
			if err := add(table, nil); err != nil {
				return coordinatorConstraintTable{}, err
			}
		}
	}
	return result, nil
}

func coordinatorTransparentProjection(s *sqlast.SelectStmt) bool {
	if s == nil || s.Set != nil || s.Limit != nil || s.Offset != nil || len(s.GroupBy) != 0 || s.Having != nil || len(s.Windows) != 0 || s.Correlation != nil {
		return false
	}
	if coordinatorExpressionBarrier(s.Where) {
		return false
	}
	for _, order := range s.OrderBy {
		if order.Scalar != nil {
			return false
		}
	}
	for _, c := range s.Columns {
		if c.Agg != sqlast.AggNone || c.Scalar != nil || c.Window != nil {
			return false
		}
	}
	return true
}
func coordinatorProjectionPath(s *sqlast.SelectStmt, aliases []string, path *sqlast.PathExpr) *sqlast.PathExpr {
	if path == nil || len(path.Segments) == 0 {
		return nil
	}
	for ordinal, c := range s.Columns {
		if c.Path == nil {
			continue
		}
		if len(c.Path.Segments) == 0 {
			if len(aliases) != 0 {
				return nil
			}
			clone := *path
			clone.Source = c.Path.Source
			return &clone
		}
		name := c.Alias
		if ordinal < len(aliases) {
			name = aliases[ordinal]
		}
		if name == "" && len(c.Path.Segments) == 1 {
			name = c.Path.Segments[0].Key
		}
		if path.Segments[0].Key != name {
			continue
		}
		clone := *c.Path
		clone.Segments = append(append([]sqlast.Segment(nil), c.Path.Segments...), path.Segments[1:]...)
		return &clone
	}
	return nil
}
func coordinatorAnd(a, b *sqlast.Expr) *sqlast.Expr {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return &sqlast.Expr{Kind: sqlast.ExprAnd, Kids: []*sqlast.Expr{a, b}}
}
func coordinatorMapPredicate(e *sqlast.Expr, base int, path func(*sqlast.PathExpr) *sqlast.PathExpr) *sqlast.Expr {
	if e == nil {
		return nil
	}
	if _, known := sqlast.BooleanPredicateConstant(e); known {
		// A Boolean literal has no source paths or bind ordinals to remap.
		// The traversal still enforces projection/evaluation boundaries.
		return e
	}
	if key, value, ok := sqlast.NullSafeEqualityPathOperand(e); ok {
		e = &sqlast.Expr{Kind: sqlast.ExprCompare, Op: sqlast.OpEq, Path: key, Value: value, Pos: e.Pos, Column: -1}
	}
	if e.Kind == sqlast.ExprAnd || e.Kind == sqlast.ExprOr {
		clone := *e
		clone.Kids = nil
		for _, kid := range e.Kids {
			mapped := coordinatorMapPredicate(kid, base, path)
			if mapped == nil {
				if e.Kind == sqlast.ExprOr {
					return nil
				}
				continue
			}
			clone.Kids = append(clone.Kids, mapped)
		}
		if len(clone.Kids) == 0 {
			return nil
		}
		return &clone
	}
	if e.Kind != sqlast.ExprCompare && e.Kind != sqlast.ExprIn ||
		e.Subquery != nil || e.RightPath != nil || e.ScalarLeft != nil || e.ScalarRight != nil ||
		e.Negated || e.Kind == sqlast.ExprCompare && e.Op != sqlast.OpEq {
		return nil
	}
	mapped := path(e.Path)
	if mapped == nil || requiresSemanticComparison(e.Path.Type) {
		return nil
	}
	clone := *e
	clone.Path = mapped
	if clone.Value.Kind == sqlast.OperandParam {
		clone.Value.Ordinal += base
	}
	if e.List != nil {
		clone.List = append([]sqlast.Operand(nil), e.List...)
		for i := range clone.List {
			if clone.List[i].Kind == sqlast.OperandParam {
				clone.List[i].Ordinal += base
			}
		}
	}
	return &clone
}
func coordinatorBindConstraints(columns []string, e *sqlast.Expr, args []any) (distribution.BoundConstraints, error) {
	return sqldriver.CompileConstraintProgram(columns, e).Bind(args)
}
func coordinatorCombineDomain(a, b distribution.ValueDomain, union bool) (distribution.ValueDomain, error) {
	if union {
		return distribution.UnionDomains(a, b)
	}
	return distribution.IntersectDomains(a, b)
}

// coordinatorImpliedConstantPredicates uses planner.EquivClasses to propagate
// conjunctive column-equality constants across sources (for example
// `WHERE a.id = b.id AND a.id = 42` => `b.id = 42`) so both sides prune shards.
// Only top-level AND conjuncts and INNER JOIN ON equalities enter the
// undirected equivalence graph; outer-join ON keys remain directional through
// coordinatorEquivalentPath.
func coordinatorImpliedConstantPredicates(
	s *sqlast.SelectStmt,
	predicates []coordinatorPredicate,
	args []any,
) []coordinatorPredicate {
	if s == nil || len(s.From) == 0 || len(predicates) == 0 {
		return nil
	}
	eq := queryplanner.NewEquivClasses()
	var colIDs bytemap.Table[queryplanner.ColumnID]
	var stackKey [128]byte
	keyBuf := stackKey[:0]
	var pathsBuf [8]*sqlast.PathExpr
	pathsByID := append(pathsBuf[:0], nil)
	internCol := func(path *sqlast.PathExpr) (queryplanner.ColumnID, bool) {
		if path == nil || path.MergedUsing != 0 || len(path.Segments) == 0 ||
			path.Source < 0 || path.Source >= len(s.From) {
			return 0, false
		}
		keyBuf = strconv.AppendInt(keyBuf[:0], int64(path.Source), 10)
		keyBuf = append(keyBuf, ':')
		keyBuf = path.AppendPointer(keyBuf)
		if id, ok := colIDs.Get(keyBuf); ok {
			return id, true
		}
		id := queryplanner.ColumnID(len(pathsByID))
		pathsByID = append(pathsByID, path)
		colIDs.Put(keyBuf, id)
		return id, true
	}

	hasEquality := false
	for i := 1; i < len(s.From); i++ {
		if s.From[i].Join != sqlast.JoinInner || s.From[i].On == nil {
			continue
		}
		for _, k := range s.From[i].On.Keys {
			if (k.Left != nil && requiresSemanticComparison(k.Left.Type)) ||
				(k.Right != nil && requiresSemanticComparison(k.Right.Type)) {
				continue
			}
			l, okL := internCol(k.Left)
			r, okR := internCol(k.Right)
			if okL && okR && l != r {
				eq.AddEquality(l, r)
				hasEquality = true
			}
		}
	}

	hasConstant := false
	var walk func(*sqlast.Expr, int)
	walk = func(e *sqlast.Expr, base int) {
		if e == nil {
			return
		}
		if e.Kind == sqlast.ExprAnd {
			for _, kid := range e.Kids {
				walk(kid, base)
			}
			return
		}
		if key, val, ok := sqlast.NullSafeEqualityPathOperand(e); ok {
			if val.Kind == sqlast.OperandNull || requiresSemanticComparison(key.Type) {
				return
			}
			id, ok := internCol(key)
			if !ok {
				return
			}
			if val.Kind == sqlast.OperandParam {
				val.Ordinal += base
			}
			if valJSON, ok := operandCanonicalJSON(val, args); ok {
				eq.AddConstant(id, valJSON)
				hasConstant = true
			}
			return
		}
		if e.Kind != sqlast.ExprCompare || e.Op != sqlast.OpEq || e.Negated ||
			e.Subquery != nil || e.ScalarLeft != nil || e.ScalarRight != nil {
			return
		}
		if (e.Path != nil && requiresSemanticComparison(e.Path.Type)) ||
			(e.RightPath != nil && requiresSemanticComparison(e.RightPath.Type)) {
			return
		}
		if e.RightPath != nil {
			l, okL := internCol(e.Path)
			r, okR := internCol(e.RightPath)
			if okL && okR && l != r {
				eq.AddEquality(l, r)
				hasEquality = true
			}
			return
		}
		id, ok := internCol(e.Path)
		if !ok {
			return
		}
		val := e.Value
		if val.Kind == sqlast.OperandParam {
			val.Ordinal += base
		}
		if valJSON, ok := operandCanonicalJSON(val, args); ok {
			eq.AddConstant(id, valJSON)
			hasConstant = true
		}
	}
	for _, p := range predicates {
		walk(p.expr, p.base)
	}
	if !hasEquality || !hasConstant {
		return nil
	}

	_, consts := eq.DeriveImpliedPredicates()
	if len(consts) == 0 {
		return nil
	}
	implied := make([]coordinatorPredicate, 0, len(consts))
	for _, ic := range consts {
		colIdx := int(ic.Column)
		if colIdx <= 0 || colIdx >= len(pathsByID) || pathsByID[colIdx] == nil {
			continue
		}
		operand, ok := canonicalJSONToOperand(ic.ConstantJSON)
		if !ok {
			continue
		}
		implied = append(implied, coordinatorPredicate{
			expr: &sqlast.Expr{
				Kind:   sqlast.ExprCompare,
				Op:     sqlast.OpEq,
				Path:   pathsByID[colIdx],
				Value:  operand,
				Column: -1,
			},
			base: 0,
		})
	}
	return implied
}

func canonicalJSONToOperand(canonical string) (sqlast.Operand, bool) {
	if len(canonical) == 0 || canonical == "null" {
		return sqlast.Operand{}, false
	}
	switch canonical {
	case "true":
		return sqlast.Operand{Kind: sqlast.OperandBool, Bool: true}, true
	case "false":
		return sqlast.Operand{Kind: sqlast.OperandBool, Bool: false}, true
	}
	if canonical[0] == '"' {
		var text string
		if err := vibejson.Unmarshal(byteview.Bytes(canonical), &text); err != nil {
			return sqlast.Operand{}, false
		}
		return sqlast.Operand{Kind: sqlast.OperandString, Text: text}, true
	}
	return sqlast.Operand{Kind: sqlast.OperandNumber, Text: canonical}, true
}

// Join equalities transfer finite key domains along legal null-preserving
// directions. LEFT JOIN can narrow its right input from the preserved left;
// the reverse would discard unmatched left rows. FULL JOIN transfers neither.
func coordinatorEquivalentPath(s *sqlast.SelectStmt, source int, path *sqlast.PathExpr) *sqlast.PathExpr {
	if path == nil || path.MergedUsing != 0 {
		return nil
	}
	if path.Source == source {
		return path
	}
	var pathsBuf [4]*sqlast.PathExpr
	paths := pathsBuf[:1]
	paths[0] = path
	tryCandidate := func(candidate *sqlast.PathExpr) *sqlast.PathExpr {
		if candidate == nil {
			return nil
		}
		if candidate.Source == source {
			return candidate
		}
		for _, prior := range paths {
			if samePlanPath(prior, candidate) {
				return nil
			}
		}
		paths = append(paths, candidate)
		return nil
	}
	for next := 0; next < len(paths); next++ {
		for _, ref := range s.From {
			if ref.On == nil {
				continue
			}
			for _, key := range ref.On.Keys {
				if (ref.Join == sqlast.JoinInner || ref.Join == sqlast.JoinLeft) && samePlanPath(paths[next], key.Left) {
					if hit := tryCandidate(key.Right); hit != nil {
						return hit
					}
				}
				if (ref.Join == sqlast.JoinInner || ref.Join == sqlast.JoinRight) && samePlanPath(paths[next], key.Right) {
					if hit := tryCandidate(key.Left); hit != nil {
						return hit
					}
				}
			}
		}
	}
	return nil
}

// Scalar predicates and subqueries can fail or materialize before an outer
// filter runs. Their relation boundary must retain all of its own input rows.
func coordinatorExpressionBarrier(e *sqlast.Expr) bool {
	if e == nil {
		return false
	}
	if e.ScalarLeft != nil || e.ScalarRight != nil || e.RightPath != nil || e.Subquery != nil {
		return true
	}
	for _, kid := range e.Kids {
		if coordinatorExpressionBarrier(kid) {
			return true
		}
	}
	return false
}
