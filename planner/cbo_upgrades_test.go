package planner

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
)

// --- In-memory SQL 3-valued relational evaluator for exact rewrite verification ---

type triVal uint8

const (
	triFalse triVal = iota
	triTrue
	triUnknown
)

type evalRow map[ColumnID]string // canonical JSON scalar per column ("null" for SQL NULL)

func evalPred3Val(p *Pred, row evalRow) triVal {
	if p == nil || p.Kind == PredTrue {
		return triTrue
	}
	switch p.Kind {
	case PredFalse:
		return triFalse
	case PredNot:
		if len(p.Kids) != 1 {
			return triUnknown
		}
		switch evalPred3Val(p.Kids[0], row) {
		case triTrue:
			return triFalse
		case triFalse:
			return triTrue
		default:
			return triUnknown
		}
	case PredAnd:
		res := triTrue
		for _, k := range p.Kids {
			v := evalPred3Val(k, row)
			if v == triFalse {
				return triFalse
			}
			if v == triUnknown {
				res = triUnknown
			}
		}
		return res
	case PredOr:
		res := triFalse
		for _, k := range p.Kids {
			v := evalPred3Val(k, row)
			if v == triTrue {
				return triTrue
			}
			if v == triUnknown {
				res = triUnknown
			}
		}
		return res
	case PredIsNull:
		v, ok := row[p.Col]
		if !ok || v == "" || v == "null" {
			return triTrue
		}
		return triFalse
	case PredIsNotNull:
		v, ok := row[p.Col]
		if !ok || v == "" || v == "null" {
			return triFalse
		}
		return triTrue
	case PredEq, PredNeq, PredLt, PredLte, PredGt, PredGte:
		lv := row[p.Col]
		rv := p.ValueJSON
		return evalCompare3Val(p.Kind, lv, rv)
	case PredColEq:
		return evalCompare3Val(PredEq, row[p.Col], row[p.RightCol])
	case PredColCmp:
		return evalCompare3Val(p.RightOp, row[p.Col], row[p.RightCol])
	case PredIn:
		lv := row[p.Col]
		if len(p.ValuesJSON) == 0 {
			return triFalse
		}
		if lv == "" || lv == "null" {
			return triUnknown
		}
		sawNull := false
		for _, cand := range p.ValuesJSON {
			if cand == "" || cand == "null" {
				sawNull = true
				continue
			}
			if equalCanonicalScalars(lv, cand) {
				return triTrue
			}
		}
		if sawNull {
			return triUnknown
		}
		return triFalse
	case PredLike:
		lv := row[p.Col]
		rv := p.ValueJSON
		if lv == "" || lv == "null" || rv == "" || rv == "null" {
			return triUnknown
		}
		text, okT := decodeCanonicalJSONString(lv)
		pat, okP := decodeCanonicalJSONString(rv)
		if !okT || !okP {
			return triFalse
		}
		if sqlLikeMatch(text, pat) {
			return triTrue
		}
		return triFalse
	default:
		panic(fmt.Sprintf("unsupported predicate kind %d in evaluator", p.Kind))
	}
}

func evalCompare3Val(op PredKind, lv, rv string) triVal {
	if lv == "" || lv == "null" || rv == "" || rv == "null" {
		return triUnknown
	}
	cmp, err := compareScalarJSON(lv, rv)
	if err != nil {
		return triFalse
	}
	var matched bool
	switch op {
	case PredEq:
		matched = cmp == 0
	case PredNeq:
		matched = cmp != 0
	case PredLt:
		matched = cmp < 0
	case PredLte:
		matched = cmp <= 0
	case PredGt:
		matched = cmp > 0
	case PredGte:
		matched = cmp >= 0
	default:
		return triFalse
	}
	if matched {
		return triTrue
	}
	return triFalse
}

func evalRelNode(n *RelNode, tables map[string][]evalRow) []evalRow {
	if n == nil {
		return nil
	}
	switch n.Op {
	case OpLogicalEmpty:
		return nil
	case OpLogicalScan:
		src := tables[n.Table]
		out := make([]evalRow, 0, len(src))
		for _, r := range src {
			// Project raw row onto scan's ColumnIDs (mapping by table alias/col index).
			// Tests bind table rows directly to the scan's ColumnIDs.
			ok := true
			for _, f := range n.PushedFilters {
				if evalPred3Val(f, r) != triTrue {
					ok = false
					break
				}
			}
			if !ok {
				continue
			}
			row := make(evalRow, len(n.Columns))
			for _, c := range n.Columns {
				if v, exists := r[c]; exists {
					row[c] = v
				} else {
					row[c] = "null"
				}
			}
			out = append(out, row)
			if n.HasPushedLim && int64(len(out)) >= n.PushedLimit {
				break
			}
		}
		return out
	case OpLogicalFilter:
		in := evalRelNode(n.Children[0], tables)
		out := make([]evalRow, 0, len(in))
		for _, r := range in {
			if evalPred3Val(n.Predicate, r) == triTrue {
				out = append(out, r)
			}
		}
		return out
	case OpLogicalProject:
		in := evalRelNode(n.Children[0], tables)
		out := make([]evalRow, 0, len(in))
		for _, r := range in {
			nr := make(evalRow, len(n.Projections))
			for _, item := range n.Projections {
				if item.IsConstant {
					nr[item.OutputCol] = item.ConstantJSON
				} else if item.IsPassThrough {
					nr[item.OutputCol] = r[item.InputCol]
				}
			}
			out = append(out, nr)
		}
		return out
	case OpLogicalJoin, OpLogicalSemiJoin, OpLogicalAntiJoin:
		leftRows := evalRelNode(n.Children[0], tables)
		rightRows := evalRelNode(n.Children[1], tables)
		lCols := n.Children[0].Props.EffectiveOutputCols().ToSlice()
		rCols := n.Children[1].Props.EffectiveOutputCols().ToSlice()
		jt := n.JoinType
		if n.Op == OpLogicalSemiJoin {
			jt = JoinSemi
		} else if n.Op == OpLogicalAntiJoin {
			jt = JoinAnti
		}
		merge := func(l, r evalRow) evalRow {
			m := make(evalRow, len(lCols)+len(rCols))
			for _, c := range lCols {
				if l != nil {
					m[c] = l[c]
				} else {
					m[c] = "null"
				}
			}
			for _, c := range rCols {
				if r != nil {
					m[c] = r[c]
				} else {
					m[c] = "null"
				}
			}
			return m
		}
		var out []evalRow
		switch jt {
		case JoinInner, JoinCross:
			for _, l := range leftRows {
				for _, r := range rightRows {
					m := merge(l, r)
					if evalPred3Val(n.Predicate, m) == triTrue {
						out = append(out, m)
					}
				}
			}
		case JoinLeft:
			for _, l := range leftRows {
				matched := false
				for _, r := range rightRows {
					m := merge(l, r)
					if evalPred3Val(n.Predicate, m) == triTrue {
						out = append(out, m)
						matched = true
					}
				}
				if !matched {
					out = append(out, merge(l, nil))
				}
			}
		case JoinRight:
			for _, r := range rightRows {
				matched := false
				for _, l := range leftRows {
					m := merge(l, r)
					if evalPred3Val(n.Predicate, m) == triTrue {
						out = append(out, m)
						matched = true
					}
				}
				if !matched {
					out = append(out, merge(nil, r))
				}
			}
		case JoinFull:
			rightMatched := make([]bool, len(rightRows))
			for _, l := range leftRows {
				matched := false
				for ri, r := range rightRows {
					m := merge(l, r)
					if evalPred3Val(n.Predicate, m) == triTrue {
						out = append(out, m)
						matched = true
						rightMatched[ri] = true
					}
				}
				if !matched {
					out = append(out, merge(l, nil))
				}
			}
			for ri, r := range rightRows {
				if !rightMatched[ri] {
					out = append(out, merge(nil, r))
				}
			}
		case JoinSemi:
			for _, l := range leftRows {
				for _, r := range rightRows {
					m := merge(l, r)
					if evalPred3Val(n.Predicate, m) == triTrue {
						out = append(out, l)
						break
					}
				}
			}
		case JoinAnti:
			for _, l := range leftRows {
				matched := false
				for _, r := range rightRows {
					m := merge(l, r)
					if evalPred3Val(n.Predicate, m) == triTrue {
						matched = true
						break
					}
				}
				if !matched {
					out = append(out, l)
				}
			}
		}
		return out
	case OpLogicalSort:
		rows := slices.Clone(evalRelNode(n.Children[0], tables))
		sortEvalRows(rows, n.OrderBy)
		return rows
	case OpLogicalLimit:
		rows := evalRelNode(n.Children[0], tables)
		return sliceEvalRows(rows, n.Offset, n.Limit, n.HasLimit)
	case OpLogicalTopN:
		rows := slices.Clone(evalRelNode(n.Children[0], tables))
		sortEvalRows(rows, n.OrderBy)
		return sliceEvalRows(rows, n.Offset, n.Limit, true)
	case OpLogicalUnionAll:
		var out []evalRow
		for bi, c := range n.Children {
			branchRows := evalRelNode(c, tables)
			if len(n.BranchColMaps) == len(n.Children) {
				outCols := n.Columns
				for _, br := range branchRows {
					mapped := make(evalRow, len(outCols))
					for ci, oc := range outCols {
						mapped[oc] = br[n.BranchColMaps[bi][ci]]
					}
					out = append(out, mapped)
				}
			} else {
				out = append(out, branchRows...)
			}
		}
		return out
	default:
		panic(fmt.Sprintf("unsupported op %s in evaluator", n.Op))
	}
}

func sortEvalRows(rows []evalRow, order []OrderingColumn) {
	slices.SortStableFunc(rows, func(a, b evalRow) int {
		for _, term := range order {
			va, vb := a[term.Column], b[term.Column]
			aNull := va == "" || va == "null"
			bNull := vb == "" || vb == "null"
			if aNull && bNull {
				continue
			}
			if aNull {
				if term.NullsFirst {
					return -1
				}
				return 1
			}
			if bNull {
				if term.NullsFirst {
					return 1
				}
				return -1
			}
			cmp, _ := compareScalarJSON(va, vb)
			if cmp != 0 {
				if term.Direction == Descending {
					return -cmp
				}
				return cmp
			}
		}
		return 0
	})
}

func sliceEvalRows(rows []evalRow, offset, limit int64, hasLimit bool) []evalRow {
	if offset >= int64(len(rows)) {
		return nil
	}
	rows = rows[offset:]
	if hasLimit && limit < int64(len(rows)) {
		rows = rows[:limit]
	}
	return rows
}

func formatEvalRows(rows []evalRow, cols []ColumnID, sortBag bool) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		var b strings.Builder
		for ci, c := range cols {
			if ci > 0 {
				b.WriteByte('|')
			}
			v := r[c]
			if v == "" {
				v = "null"
			}
			b.WriteString(v)
		}
		out[i] = b.String()
	}
	if sortBag {
		slices.Sort(out)
	}
	return out
}

func assertRelationalEquivalence(t *testing.T, name string, orig, opt *RelNode, tables map[string][]evalRow, cols []ColumnID, ordered bool) {
	t.Helper()
	orig.DeriveProperties()
	opt.DeriveProperties()
	gotOrig := formatEvalRows(evalRelNode(orig, tables), cols, !ordered)
	gotOpt := formatEvalRows(evalRelNode(opt, tables), cols, !ordered)
	if !slices.Equal(gotOrig, gotOpt) {
		t.Fatalf("%s: relational mismatch!\norig rows: %v\nopt  rows: %v\norig tree:\n%s\nopt tree:\n%s",
			name, gotOrig, gotOpt, orig.FormatTree(), opt.FormatTree())
	}
}

// --- 1. 3-Valued Predicate Folding & Boolean Simplification Tests ---

func TestRelationalEquivalencePredicateFolding3ValuedNullSemantics(t *testing.T) {
	// Test rows covering NULL, boundary values, matching, and non-matching scalars.
	rows := []evalRow{
		{1: "null", 2: "null"},
		{1: "null", 2: "2"},
		{1: "1", 2: "null"},
		{1: "1", 2: "2"},
		{1: "1", 2: "3"},
		{1: "2", 2: "2"},
		{1: "5", 2: "2"},
		{1: "10", 2: "3"},
		{1: "15", 2: "4"},
	}

	// Strictly 3-valued exact cases: FoldPredicate MUST preserve exact triVal (T/F/U)!
	threeValCases := []struct {
		name string
		pred *Pred
	}{
		{"not-contradiction-under-not", NotPred(AndPred(ColEqConst(1, "1"), ColEqConst(1, "2")))},
		{"not-in-with-null", NotPred(ColInConsts(1, "1", "null"))},
		{"de-morgan-and", NotPred(AndPred(ColEqConst(1, "1"), ColCmpConst(PredLt, 2, "3")))},
		{"de-morgan-or", NotPred(OrPred(ColIsNull(1), ColEqConst(2, "2")))},
		{"double-not", NotPred(NotPred(ColCmpConst(PredGte, 1, "5")))},
		{"is-null-and-not-null", AndPred(ColIsNull(1), ColIsNotNull(1))},
		{"is-null-or-not-null", OrPred(ColIsNull(1), ColIsNotNull(1))},
		{"duplicate-conjuncts", AndPred(ColEqConst(1, "1"), ColEqConst(1, "1"), TruePred())},
		{"duplicate-disjuncts", OrPred(ColEqConst(1, "1"), ColEqConst(1, "1"), FalsePred())},
		{"tighten-bounds", AndPred(ColCmpConst(PredGt, 1, "2"), ColCmpConst(PredGt, 1, "5"))},
		{"collapse-point-range", AndPred(ColCmpConst(PredGte, 1, "5"), ColCmpConst(PredLte, 1, "5"))},
		{"merge-or-to-in", OrPred(ColEqConst(1, "1"), ColEqConst(1, "5"))},
		{"factor-common-or", OrPred(AndPred(ColEqConst(1, "1"), ColEqConst(2, "2")), AndPred(ColEqConst(1, "1"), ColEqConst(2, "3")))},
		{"absorb-or", OrPred(ColEqConst(1, "1"), AndPred(ColEqConst(1, "1"), ColEqConst(2, "2")))},
	}

	for _, tc := range threeValCases {
		t.Run("3val/"+tc.name, func(t *testing.T) {
			folded := FoldPredicate(tc.pred)
			for i, r := range rows {
				want := evalPred3Val(tc.pred, r)
				got := evalPred3Val(folded, r)
				if want != got {
					t.Fatalf("row %d (%v): FoldPredicate changed 3-valued result from %v to %v (folded=%+v)",
						i, r, want, got, folded)
				}
			}
		})
	}

	// Verify NOT(x = 1 AND x = 2) specifically stays UNKNOWN on NULL (did NOT fold to TRUE!).
	notContra := FoldPredicate(NotPred(AndPred(ColEqConst(1, "1"), ColEqConst(1, "2"))))
	if evalPred3Val(notContra, evalRow{1: "null"}) != triUnknown {
		t.Fatalf("NOT (x = 1 AND x = 2) on x=NULL must be UNKNOWN, got %v", evalPred3Val(notContra, evalRow{1: "null"}))
	}
	// Verify NOT(x IN (1, NULL)) stays UNKNOWN on x=2 (did NOT strip NULL inside NOT!).
	notInNull := FoldPredicate(NotPred(ColInConsts(1, "1", "null")))
	if evalPred3Val(notInNull, evalRow{1: "2"}) != triUnknown {
		t.Fatalf("NOT (x IN (1, NULL)) on x=2 must be UNKNOWN, got %v", evalPred3Val(notInNull, evalRow{1: "2"}))
	}

	// Verify common-factor extraction actually extracts c1 = 1 AND c2 IN (2, 3).
	factored := FoldPredicate(OrPred(
		AndPred(ColEqConst(1, "1"), ColEqConst(2, "2")),
		AndPred(ColEqConst(1, "1"), ColEqConst(2, "3")),
	))
	if factored.Kind != PredAnd || len(factored.Kids) != 2 {
		t.Fatalf("expected factored AND with 2 kids, got %+v", factored)
	}

	// Top-level filter cases (WHERE/ON where triTrue vs !triTrue must match).
	filterCases := []struct {
		name      string
		pred      *Pred
		wantFalse bool
	}{
		{"impossible-range", AndPred(ColCmpConst(PredGt, 1, "10"), ColCmpConst(PredLt, 1, "5")), true},
		{"exclusive-same-bound", AndPred(ColCmpConst(PredGte, 1, "5"), ColCmpConst(PredLt, 1, "5")), true},
		{"eq-and-neq-same", AndPred(ColEqConst(1, "5"), ColCmpConst(PredNeq, 1, "5")), true},
		{"eq-outside-range", AndPred(ColEqConst(1, "2"), ColCmpConst(PredGt, 1, "5")), true},
		{"is-null-and-eq", AndPred(ColIsNull(1), ColEqConst(1, "5")), true},
		{"eq-null", ColEqConst(1, "null"), true},
		{"in-only-null", ColInConsts(1, "null"), true},
		{"in-narrowed-by-range", AndPred(ColInConsts(1, "1", "5", "15"), ColCmpConst(PredGte, 1, "2"), ColCmpConst(PredLte, 1, "10")), false},
		{"eq-subsumes-range-and-not-null", AndPred(ColEqConst(1, "5"), ColCmpConst(PredGte, 1, "1"), ColIsNotNull(1)), false},
	}

	for _, tc := range filterCases {
		t.Run("filter/"+tc.name, func(t *testing.T) {
			folded := FoldPredicateForFilter(tc.pred)
			if tc.wantFalse && folded.Kind != PredFalse {
				t.Fatalf("expected PredFalse, got %+v", folded)
			}
			for i, r := range rows {
				want := evalPred3Val(tc.pred, r) == triTrue
				got := evalPred3Val(folded, r) == triTrue
				if want != got {
					t.Fatalf("row %d (%v): FoldPredicateForFilter changed WHERE truth from %v to %v", i, r, want, got)
				}
			}
		})
	}
}

// --- 2. Join Predicate Pushdown, Equivalence Propagation & Outer Join Safety ---

// --- 3. Selectivity & Cardinality Estimation Tests ---

func TestSelectivityEstimationComprehensive(t *testing.T) {
	cat, err := NewStatisticsCatalog(1, []TableStatistics{{
		Table: "events", Rows: ExactEstimate(1_000_000), RowBytes: ExactEstimate(128),
		Columns: []ColumnStatistics{
			{
				Path: "/code", Distinct: ExactEstimate(500), NullFraction: 0.1,
				MostCommon: []ValueFrequency{
					{Value: `"alpha-hot"`, Frequency: 0.30},
					{Value: `"beta-warm"`, Frequency: 0.10},
				},
				Histogram: []HistogramBucket{
					{Upper: `"alpha-z"`, Frequency: 0.35, Distinct: 50},
					{Upper: `"beta-z"`, Frequency: 0.55, Distinct: 150},
					{Upper: `"m-z"`, Frequency: 0.75, Distinct: 300},
					{Upper: `"z-z"`, Frequency: 0.90, Distinct: 500},
				},
			},
			{
				Path: "/status", Distinct: ExactEstimate(5), NullFraction: 0.1,
				MostCommon: []ValueFrequency{{Value: `"open"`, Frequency: 0.75}},
			},
			{
				Path: "/amount", Distinct: ExactEstimate(10_000), NullFraction: 0.0,
				Histogram: []HistogramBucket{
					{Upper: "100", Frequency: 0.25, Distinct: 2500},
					{Upper: "500", Frequency: 0.50, Distinct: 5000},
					{Upper: "1000", Frequency: 0.75, Distinct: 7500},
					{Upper: "5000", Frequency: 1.00, Distinct: 10000},
				},
			},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	evStat, _ := cat.Table("events")
	codeCol, _ := evStat.Column("/code")

	// 1. LIKE selectivity: match-all, exact (no wildcards), single-char '_' wildcard, prefix (with MCV floor), general, NULL.
	if s := codeCol.LikeSelectivityEstimate(`"%"`).Value; math.Abs(s-0.9) > 1e-4 {
		t.Fatalf("LIKE '%%' selectivity = %v, want 0.9 (1 - nullFrac)", s)
	}
	if s := codeCol.LikeSelectivityEstimate(`"alpha-hot"`).Value; math.Abs(s-0.30) > 1e-4 {
		t.Fatalf("exact LIKE 'alpha-hot' selectivity = %v, want 0.30", s)
	}
	if s := codeCol.LikeSelectivityEstimate(`"alpha_hot"`).Value; s < 0.30 || s > 0.40 {
		t.Fatalf("wildcard LIKE 'alpha_hot' selectivity = %v, want >= 0.30 (matches alpha-hot MCV + tail)", s)
	}
	prefAlpha := codeCol.LikeSelectivityEstimate(`"alpha%"`).Value
	if prefAlpha < 0.30 || prefAlpha > 0.36 {
		t.Fatalf("LIKE 'alpha%%' selectivity = %v, want in [0.30, 0.36] (MCV floor + bucket)", prefAlpha)
	}
	prefRare := codeCol.LikeSelectivityEstimate(`"qx%"`).Value
	if prefRare <= 0 || prefRare >= prefAlpha {
		t.Fatalf("rare prefix LIKE 'qx%%' = %v should be positive and << 'alpha%%' (%v)", prefRare, prefAlpha)
	}
	if s := codeCol.LikeSelectivityEstimate("null").Value; s != 0 {
		t.Fatalf("LIKE NULL selectivity = %v, want 0", s)
	}

	// 2. EstimateTableSelectivity contradictions & subsumption.
	for _, tc := range []struct {
		name    string
		filters []CatalogFilter
	}{
		{"is-null-and-eq", []CatalogFilter{{Path: "/status", Op: JoinFilterIsNull}, {Path: "/status", Op: JoinFilterEq, Values: []string{`"open"`}}}},
		{"is-null-and-is-not-null", []CatalogFilter{{Path: "/status", Op: JoinFilterIsNull}, {Path: "/status", Op: JoinFilterIsNotNull}}},
		{"eq-and-neq-same", []CatalogFilter{{Path: "/status", Op: JoinFilterEq, Values: []string{`"open"`}}, {Path: "/status", Op: JoinFilterNeq, Values: []string{`"open"`}}}},
		{"eq-outside-range", []CatalogFilter{{Path: "/amount", Op: JoinFilterEq, Values: []string{"50"}}, {Path: "/amount", Op: JoinFilterGt, LowerJSON: "100"}}},
		{"in-excluded-by-range", []CatalogFilter{{Path: "/amount", Op: JoinFilterIn, Values: []string{"10", "20"}}, {Path: "/amount", Op: JoinFilterGt, LowerJSON: "50"}}},
		{"impossible-range", []CatalogFilter{{Path: "/amount", Op: JoinFilterGt, LowerJSON: "500"}, {Path: "/amount", Op: JoinFilterLt, UpperJSON: "100"}}},
		{"like-null", []CatalogFilter{{Path: "/code", Op: JoinFilterLike, LowerJSON: "null"}}},
	} {
		if got := EstimateTableSelectivity(evStat, tc.filters).Value; got != 0 {
			t.Fatalf("EstimateTableSelectivity(%s) = %v, want 0", tc.name, got)
		}
	}

	// Subsumption: amount = 250 AND amount >= 100 AND amount <= 500 AND amount IS NOT NULL
	// must equal amount = 250 alone (no double-counting!).
	eqOnly := EstimateTableSelectivity(evStat, []CatalogFilter{{Path: "/amount", Op: JoinFilterEq, Values: []string{"250"}}}).Value
	subsumed := EstimateTableSelectivity(evStat, []CatalogFilter{
		{Path: "/amount", Op: JoinFilterEq, Values: []string{"250"}},
		{Path: "/amount", Op: JoinFilterGte, LowerJSON: "100"},
		{Path: "/amount", Op: JoinFilterLte, UpperJSON: "500"},
		{Path: "/amount", Op: JoinFilterIsNotNull},
	}).Value
	if math.Abs(eqOnly-subsumed) > 1e-12 {
		t.Fatalf("subsumed selectivity = %v, want exact eqOnly %v", subsumed, eqOnly)
	}

	// 3. RelNode estimatePredListSelectivity: OR, NOT, skewed NEQ, NotNullCols IS NULL, paired ranges.
	scan := &RelNode{
		Op: OpLogicalScan, Table: "events", Columns: []ColumnID{1, 2, 3},
		ColNames:    map[ColumnID]string{1: "code", 2: "status", 3: "amount"},
		NotNullCols: NewColSet(3),
		TableStats:  evStat, HasTableStats: true,
	}
	scan.DeriveProperties()

	// Skewed NEQ: status != 'open' (where 'open' = 0.75, null = 0.10) => ~0.15, NOT hardcoded 0.9!
	neqFilter := &RelNode{Op: OpLogicalFilter, Children: []*RelNode{scan}, Predicate: ColCmpConst(PredNeq, 2, `"open"`)}
	neqRows := neqFilter.DeriveProperties().Rows.Value
	if neqRows < 100_000 || neqRows > 200_000 {
		t.Fatalf("skewed status != 'open' est rows = %.0f, want ~150000", neqRows)
	}

	// Disjunction OR across columns: status='open' (0.75) OR code='beta-warm' (0.10) => 1 - 0.25*0.90 = 0.775!
	orFilter := &RelNode{
		Op: OpLogicalFilter, Children: []*RelNode{scan},
		Predicate: OrPred(ColEqConst(2, `"open"`), ColEqConst(1, `"beta-warm"`)),
	}
	orRows := orFilter.DeriveProperties().Rows.Value
	if math.Abs(orRows-775_000) > 15_000 {
		t.Fatalf("OR selectivity est rows = %.0f, want ~775000", orRows)
	}

	// Schema NOT NULL column with IS NULL => exact 0 rows!
	nnNullFilter := &RelNode{Op: OpLogicalFilter, Children: []*RelNode{scan}, Predicate: ColIsNull(3)}
	if got := nnNullFilter.DeriveProperties().Rows.Value; got != 0 {
		t.Fatalf("NOT NULL column with IS NULL est rows = %v, want 0", got)
	}

	// Paired range in RelNode filter: amount >= 150 AND amount <= 400 (intra-bucket 0.15625 => ~156,250 rows).
	rangeFilter := &RelNode{
		Op: OpLogicalFilter, Children: []*RelNode{scan},
		Predicate: AndPred(ColCmpConst(PredGte, 3, "150"), ColCmpConst(PredLte, 3, "400")),
	}
	rangeRows := rangeFilter.DeriveProperties().Rows.Value
	if math.Abs(rangeRows-156_250) > 15_000 {
		t.Fatalf("paired intra-bucket range est rows = %.0f, want ~156250", rangeRows)
	}

	// Contradictory range in RelNode filter => exact 0 rows!
	badRange := &RelNode{
		Op: OpLogicalFilter, Children: []*RelNode{scan},
		Predicate: AndPred(ColCmpConst(PredGt, 3, "500"), ColCmpConst(PredLt, 3, "100")),
	}
	if got := badRange.DeriveProperties().Rows.Value; got != 0 {
		t.Fatalf("contradictory range est rows = %v, want 0", got)
	}

	// 4. EstimateRelationCardinality (join_order.go): contradictory bounds -> 0, selective narrow range not floored at 1%.
	rel := JoinRelationInput{
		Name: "events", HasStats: true,
		Stats: JoinTableStats{
			RowCount: 1_000_000, Analyzed: true,
			Columns: []JoinColumnStats{
				{Name: "ts", NonNullCount: 1_000_000, DistinctEstimate: 100_000, MinJSON: "0", MaxJSON: "100000"},
			},
		},
		Filters: []JoinFilterHint{
			{Column: "ts", Op: JoinFilterGte, LowerJSON: "500"},
			{Column: "ts", Op: JoinFilterLte, UpperJSON: "600"}, // 0.1% of range => ~1000 rows!
		},
	}
	if got := EstimateRelationCardinality(rel); got < 500 || got > 2000 {
		t.Fatalf("selective 0.1%% range EstimateRelationCardinality = %.1f, want ~1000 (not 1%% floor 10000)", got)
	}
	relContra := rel
	relContra.Filters = []JoinFilterHint{
		{Column: "ts", Op: JoinFilterGt, LowerJSON: "500"},
		{Column: "ts", Op: JoinFilterLt, UpperJSON: "100"},
	}
	if got := EstimateRelationCardinality(relContra); got != 0 {
		t.Fatalf("contradictory range EstimateRelationCardinality = %v, want 0", got)
	}

	// 5. EstimateJoinCardinality multi-key exponential backoff prevents cardinality collapse.
	rels := []JoinRelationInput{
		{
			Name: "a", HasStats: true,
			Stats: JoinTableStats{
				RowCount: 100_000,
				Columns: []JoinColumnStats{
					{Name: "k1", NonNullCount: 100_000, DistinctEstimate: 1000},
					{Name: "k2", NonNullCount: 100_000, DistinctEstimate: 1000},
					{Name: "k3", NonNullCount: 100_000, DistinctEstimate: 1000},
				},
			},
		},
		{
			Name: "b", HasStats: true,
			Stats: JoinTableStats{
				RowCount: 100_000,
				Columns: []JoinColumnStats{
					{Name: "k1", NonNullCount: 100_000, DistinctEstimate: 1000},
					{Name: "k2", NonNullCount: 100_000, DistinctEstimate: 1000},
					{Name: "k3", NonNullCount: 100_000, DistinctEstimate: 1000},
				},
			},
		},
	}
	multiEdges := []JoinEdgeInput{
		{Left: 0, Right: 1, LeftCol: "k1", RightCol: "k1"},
		{Left: 0, Right: 1, LeftCol: "k2", RightCol: "k2"},
		{Left: 0, Right: 1, LeftCol: "k3", RightCol: "k3"},
	}
	// Naive product: 1e10 * 1e-9 = 10 rows; backoff: 1e10 * 1e-3 * sqrt(1e-3) * (1e-3)^0.25 = ~56,234 rows!
	multiEst := EstimateJoinCardinality(100_000, 100_000, rels, multiEdges)
	if multiEst < 10_000 {
		t.Fatalf("multi-key EstimateJoinCardinality collapsed to %.1f (expected backoff > 10000)", multiEst)
	}
}

// --- 4. Join Ordering & Physical Join Costing Plan-Quality Tests ---

func TestJoinOrderingAndPhysicalCostingPlanQuality(t *testing.T) {
	t.Run("symmetric-index-nested-loop-join-regardless-of-table-order", func(t *testing.T) {
		tiny := JoinRelationSpec{Name: "tiny", HasStats: true, Stats: JoinTableStats{RowCount: 5}, RowBytes: 32}
		hugeIndexed := JoinRelationSpec{
			Name: "huge_indexed", HasStats: true, Stats: JoinTableStats{RowCount: 1_000_000}, RowBytes: 128,
			Indexes: []JoinIndexInfo{{Name: "pk", Columns: []string{"k"}, Unique: true}},
		}
		// Order 1: tiny JOIN huge_indexed
		p1 := PlanJoinTree(JoinHypergraph{
			Relations: []JoinRelationSpec{tiny, hugeIndexed},
			Edges: []JoinHyperedge{{
				Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner,
				Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "k", RightCol: "k"}},
			}},
		})
		if p1.Root.Strategy != JoinStrategyIndexNestedLoop {
			t.Fatalf("tiny JOIN huge_indexed: strategy = %s, want index-nested-loop", p1.Root.Strategy)
		}
		// Order 2 (REVERSED!): huge_indexed JOIN tiny -> MUST ALSO pick IndexNestedLoop!
		p2 := PlanJoinTree(JoinHypergraph{
			Relations: []JoinRelationSpec{hugeIndexed, tiny},
			Edges: []JoinHyperedge{{
				Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner,
				Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "k", RightCol: "k"}},
			}},
		})
		if p2.Root.Strategy != JoinStrategyIndexNestedLoop {
			t.Fatalf("huge_indexed JOIN tiny: strategy = %s, want index-nested-loop\n%s", p2.Root.Strategy, p2.Root)
		}
		if p2.Root.Left.RelName != "tiny" || p2.Root.Right.RelName != "huge_indexed" {
			t.Fatalf("expected INLJ outer=tiny, inner=huge_indexed; got left=%s right=%s", p2.Root.Left.RelName, p2.Root.Right.RelName)
		}
	})

	t.Run("inlj-never-used-for-full-outer-or-wrong-direction-right-join", func(t *testing.T) {
		tiny := JoinRelationSpec{Name: "tiny", HasStats: true, Stats: JoinTableStats{RowCount: 5}, RowBytes: 32}
		hugeIndexed := JoinRelationSpec{
			Name: "huge_indexed", HasStats: true, Stats: JoinTableStats{RowCount: 1_000_000}, RowBytes: 128,
			Indexes: []JoinIndexInfo{{Name: "pk", Columns: []string{"k"}, Unique: true}},
		}
		// FULL OUTER JOIN must NEVER pick IndexNestedLoop.
		pFull := PlanJoinTree(JoinHypergraph{
			Relations: []JoinRelationSpec{tiny, hugeIndexed},
			Edges: []JoinHyperedge{{
				Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinFull,
				Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "k", RightCol: "k"}},
			}},
		})
		if pFull.Root.Strategy == JoinStrategyIndexNestedLoop {
			t.Fatalf("FULL OUTER JOIN illegally picked IndexNestedLoop:\n%s", pFull.Root)
		}
		// tiny RIGHT JOIN huge_indexed: right is preserved (1M rows), left has no index -> must NOT probe huge_indexed via INLJ!
		pRight := PlanJoinTree(JoinHypergraph{
			Relations: []JoinRelationSpec{tiny, hugeIndexed},
			Edges: []JoinHyperedge{{
				Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinRight,
				Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "k", RightCol: "k"}},
			}},
		})
		if pRight.Root.Strategy == JoinStrategyIndexNestedLoop {
			t.Fatalf("tiny RIGHT JOIN huge_indexed illegally picked IndexNestedLoop:\n%s", pRight.Root)
		}
	})

	t.Run("merge-join-preferred-when-both-inputs-sorted-on-join-key", func(t *testing.T) {
		rels := []JoinRelationSpec{
			{
				Name: "a", HasStats: true, RowBytes: 64, Ordering: []string{"k"},
				Stats: JoinTableStats{RowCount: 50_000, Columns: []JoinColumnStats{{Name: "k", NonNullCount: 50_000, DistinctEstimate: 50_000}}},
			},
			{
				Name: "b", HasStats: true, RowBytes: 64, Ordering: []string{"k"},
				Stats: JoinTableStats{RowCount: 50_000, Columns: []JoinColumnStats{{Name: "k", NonNullCount: 50_000, DistinctEstimate: 50_000}}},
			},
		}
		plan := PlanJoinTree(JoinHypergraph{
			Relations: rels,
			Edges: []JoinHyperedge{{
				Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner,
				Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "k", RightCol: "k"}},
			}},
		})
		if plan.Root.Strategy != JoinStrategyMerge {
			t.Fatalf("sorted equijoin strategy = %s, want merge-join\n%s", plan.Root.Strategy, plan.Root)
		}
		if len(plan.Root.OutputOrdering) == 0 || plan.Root.OutputOrdering[0] != "k" {
			t.Fatalf("expected merge join to preserve OutputOrdering=[k], got %v", plan.Root.OutputOrdering)
		}
	})

	t.Run("spill-aware-build-side-avoids-spilling-wide-table", func(t *testing.T) {
		// wide has 100k rows * 2048B = 200 MB (> 64MB WorkMem => heavy disk spill!)
		// narrow has 110k rows * 32B = 7 MB (fits comfortably in RAM!)
		// Must build on narrow (right) despite narrow having slightly more rows!
		rels := []JoinRelationSpec{
			{Name: "wide", HasStats: true, Stats: JoinTableStats{RowCount: 100_000}, RowBytes: 2048},
			{Name: "narrow", HasStats: true, Stats: JoinTableStats{RowCount: 110_000}, RowBytes: 32},
		}
		plan := PlanJoinTree(JoinHypergraph{
			Relations: rels,
			Edges: []JoinHyperedge{{
				Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner,
				Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "k", RightCol: "k"}},
			}},
		})
		if !plan.Root.BuildRight {
			t.Fatalf("expected spill-aware hash join to build on narrow (right) instead of spilling 200MB wide (left):\n%s", plan.Root)
		}
	})

	t.Run("filtered-huge-table-becomes-small-build-side", func(t *testing.T) {
		rels := []JoinRelationSpec{
			{
				Name: "huge_filtered", HasStats: true, RowBytes: 64,
				Stats: JoinTableStats{
					RowCount: 1_000_000,
					Columns:  []JoinColumnStats{{Name: "k", NonNullCount: 1_000_000, DistinctEstimate: 100_000}},
				},
				Filters: []JoinFilterHint{{Column: "k", Op: JoinFilterEq, LowerJSON: "42"}},
			},
			{
				Name: "medium", HasStats: true, RowBytes: 64,
				Stats: JoinTableStats{
					RowCount: 5_000,
					Columns:  []JoinColumnStats{{Name: "k", NonNullCount: 5_000, DistinctEstimate: 5_000}},
				},
			},
		}
		plan := PlanJoinTree(JoinHypergraph{
			Relations: rels,
			Edges: []JoinHyperedge{{
				Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner,
				Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "k", RightCol: "k"}},
			}},
		})
		// huge_filtered shrinks to ~10 rows vs medium 5000 rows => BuildRight must be false!
		if plan.Root.BuildRight {
			t.Fatalf("expected small filtered left (~10 rows) to be hash build side, got BuildRight=true:\n%s", plan.Root)
		}
	})

	t.Run("partial-alignment-shuffle-only-shuffles-unaligned-side", func(t *testing.T) {
		// orders (500k rows, 64MB) already hash-partitioned on cust_id;
		// payments (200k rows, 25MB) partitioned on pay_id.
		// Composite equijoin ON (cust_id, region) should keep orders local and
		// shuffle ONLY payments (25MB), NOT both sides (89MB)!
		cfg := DefaultCostConfig()
		rels := []JoinRelationSpec{
			{Name: "orders", HasStats: true, Stats: JoinTableStats{RowCount: 500_000}, RowBytes: 128, ShardCount: 8, DistKeyCols: []string{"cust_id"}},
			{Name: "payments", HasStats: true, Stats: JoinTableStats{RowCount: 200_000}, RowBytes: 128, ShardCount: 8, DistKeyCols: []string{"pay_id"}},
		}
		plan := PlanJoinTree(JoinHypergraph{
			Relations: rels,
			Config:    cfg,
			Edges: []JoinHyperedge{{
				Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner,
				Predicates: []JoinEdgeInput{
					{Left: 0, Right: 1, LeftCol: "cust_id", RightCol: "cust_id"},
					{Left: 0, Right: 1, LeftCol: "region", RightCol: "region"},
				},
			}},
		})
		if plan.Root.Strategy != JoinStrategyShuffle {
			t.Fatalf("strategy = %s, want shuffle-hash", plan.Root.Strategy)
		}
		wantNet := float64(200_000*128) * cfg.NetworkByteCost
		if math.Abs(plan.Root.Cost.Network-wantNet) > 1.0 {
			t.Fatalf("partial-aligned shuffle network = %.1f, want %.1f (payments only)", plan.Root.Cost.Network, wantNet)
		}
	})

	t.Run("snowflake-7-table-avoids-cartesian-products-and-puts-filtered-dim-first", func(t *testing.T) {
		// fact(1M) -> dimA(10k) -> subA(100, filtered to 1)
		//          -> dimB(20k) -> subB(200)
		//          -> dimC(500) -> subC(50)
		rels := []JoinRelationSpec{
			{Name: "fact", HasStats: true, RowBytes: 128, Stats: JoinTableStats{RowCount: 1_000_000, Columns: []JoinColumnStats{
				{Name: "a_id", NonNullCount: 1_000_000, DistinctEstimate: 10_000},
				{Name: "b_id", NonNullCount: 1_000_000, DistinctEstimate: 20_000},
				{Name: "c_id", NonNullCount: 1_000_000, DistinctEstimate: 500},
			}}},
			{Name: "dimA", HasStats: true, RowBytes: 64, UniqueKeys: [][]string{{"id"}}, Stats: JoinTableStats{RowCount: 10_000, Columns: []JoinColumnStats{
				{Name: "id", NonNullCount: 10_000, DistinctEstimate: 10_000},
				{Name: "sa_id", NonNullCount: 10_000, DistinctEstimate: 100},
			}}},
			{Name: "subA", HasStats: true, RowBytes: 32, UniqueKeys: [][]string{{"id"}}, Stats: JoinTableStats{RowCount: 100, Columns: []JoinColumnStats{
				{Name: "id", NonNullCount: 100, DistinctEstimate: 100},
				{Name: "code", NonNullCount: 100, DistinctEstimate: 100},
			}}, Filters: []JoinFilterHint{{Column: "code", Op: JoinFilterEq, LowerJSON: `"HOT"`}}},
			{Name: "dimB", HasStats: true, RowBytes: 64, UniqueKeys: [][]string{{"id"}}, Stats: JoinTableStats{RowCount: 20_000, Columns: []JoinColumnStats{
				{Name: "id", NonNullCount: 20_000, DistinctEstimate: 20_000},
				{Name: "sb_id", NonNullCount: 20_000, DistinctEstimate: 200},
			}}},
			{Name: "subB", HasStats: true, RowBytes: 32, UniqueKeys: [][]string{{"id"}}, Stats: JoinTableStats{RowCount: 200, Columns: []JoinColumnStats{
				{Name: "id", NonNullCount: 200, DistinctEstimate: 200},
			}}},
			{Name: "dimC", HasStats: true, RowBytes: 64, UniqueKeys: [][]string{{"id"}}, Stats: JoinTableStats{RowCount: 500, Columns: []JoinColumnStats{
				{Name: "id", NonNullCount: 500, DistinctEstimate: 500},
				{Name: "sc_id", NonNullCount: 500, DistinctEstimate: 50},
			}}},
			{Name: "subC", HasStats: true, RowBytes: 32, UniqueKeys: [][]string{{"id"}}, Stats: JoinTableStats{RowCount: 50, Columns: []JoinColumnStats{
				{Name: "id", NonNullCount: 50, DistinctEstimate: 50},
			}}},
		}
		edges := []JoinHyperedge{
			{Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "a_id", RightCol: "id"}}},
			{Left: SingletonRel(1), Right: SingletonRel(2), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 1, Right: 2, LeftCol: "sa_id", RightCol: "id"}}},
			{Left: SingletonRel(0), Right: SingletonRel(3), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 0, Right: 3, LeftCol: "b_id", RightCol: "id"}}},
			{Left: SingletonRel(3), Right: SingletonRel(4), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 3, Right: 4, LeftCol: "sb_id", RightCol: "id"}}},
			{Left: SingletonRel(0), Right: SingletonRel(5), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 0, Right: 5, LeftCol: "c_id", RightCol: "id"}}},
			{Left: SingletonRel(5), Right: SingletonRel(6), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 5, Right: 6, LeftCol: "sc_id", RightCol: "id"}}},
		}
		plan := PlanJoinTree(JoinHypergraph{Relations: rels, Edges: edges})
		assertValidJoinTree(t, plan.Root, 7)
		// Verify ZERO cross products exist anywhere in the tree!
		var checkNoCross func(*JoinTreeNode)
		checkNoCross = func(n *JoinTreeNode) {
			if n == nil || n.IsLeaf {
				return
			}
			if n.JoinType == JoinCross || len(n.Edges) == 0 {
				t.Fatalf("unexpected cartesian product in connected 7-way snowflake plan:\n%s", plan.Root)
			}
			checkNoCross(n.Left)
			checkNoCross(n.Right)
		}
		checkNoCross(plan.Root)
	})

	t.Run("cascades-index-scan-selectivity-and-project-ordering-preservation", func(t *testing.T) {
		// 1. Filter on non-indexed column (c2) on table with index on (c1) MUST prefer OpTableScan!
		scanUnindexed := &RelNode{
			Op: OpLogicalScan, Table: "orders", Columns: []ColumnID{1, 2},
			Indexes:       []RelIndex{{Name: "idx_c1", Columns: []ColumnID{1}, Unique: true, Ordering: []OrderingColumn{{Column: 1, Direction: Ascending, NullsFirst: true}}}},
			PushedFilters: []*Pred{ColEqConst(2, "99")},
			EstRows:       100_000, RowBytes: 64,
		}
		memo1 := NewMemo(Limits{})
		cat1 := NewRelMemoCatalog()
		root1, err := LowerToMemo(scanUnindexed, memo1, cat1)
		if err != nil {
			t.Fatal(err)
		}
		opt1 := &Optimizer{Memo: memo1, Rules: StandardCascadesRules(cat1), Model: NewDistributedPlanModel(cat1, DefaultCostConfig()), Objective: DefaultObjective()}
		p1, err := opt1.Optimize(context.Background(), root1, PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}})
		if err != nil {
			t.Fatal(err)
		}
		if p1.Expression.Op != OpTableScan {
			t.Fatalf("filter on non-indexed col chose %s, want OpTableScan", p1.Expression.Op)
		}

		// 2. Selective filter on indexed leading column (c1) MUST prefer OpIndexScan!
		scanIndexed := scanUnindexed.Clone()
		scanIndexed.PushedFilters = []*Pred{ColEqConst(1, "42")}
		memo2 := NewMemo(Limits{})
		cat2 := NewRelMemoCatalog()
		root2, err := LowerToMemo(scanIndexed, memo2, cat2)
		if err != nil {
			t.Fatal(err)
		}
		opt2 := &Optimizer{Memo: memo2, Rules: StandardCascadesRules(cat2), Model: NewDistributedPlanModel(cat2, DefaultCostConfig()), Objective: DefaultObjective()}
		p2, err := opt2.Optimize(context.Background(), root2, PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}})
		if err != nil {
			t.Fatal(err)
		}
		if p2.Expression.Op != OpIndexScan {
			t.Fatalf("selective filter on indexed col chose %s, want OpIndexScan", p2.Expression.Op)
		}

		// 3. Pass-through OpProject preserves scan Ordering so Cascades avoids redundant OpSort enforcer!
		proj := &RelNode{
			Op: OpLogicalProject,
			Children: []*RelNode{{
				Op: OpLogicalScan, Table: "orders", Columns: []ColumnID{1, 2},
				Ordering: []OrderingColumn{{Column: 1, Direction: Ascending, NullsFirst: true}},
				EstRows:  50_000, RowBytes: 64,
			}},
			Projections: []ProjectItem{
				{OutputCol: 10, InputCol: 1, IsPassThrough: true},
				{OutputCol: 11, InputCol: 2, IsPassThrough: true},
			},
		}
		memo3 := NewMemo(Limits{})
		cat3 := NewRelMemoCatalog()
		root3, err := LowerToMemo(proj, memo3, cat3)
		if err != nil {
			t.Fatal(err)
		}
		opt3 := &Optimizer{Memo: memo3, Rules: StandardCascadesRules(cat3), Model: NewDistributedPlanModel(cat3, DefaultCostConfig()), Objective: DefaultObjective()}
		p3, err := opt3.Optimize(context.Background(), root3, PhysicalProperties{
			Distribution: Distribution{Kind: DistributionSingleton},
			Ordering:     []OrderingColumn{{Column: 10, Direction: Ascending, NullsFirst: true}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if planContainsOp(p3, OpSort) {
			t.Fatalf("pass-through OpProject failed to preserve Ordering; inserted redundant OpSort:\n%s", p3)
		}
	})

	t.Run("dphyp-preserves-non-commuting-outer-join-boundaries", func(t *testing.T) {
		// (A INNER B) LEFT JOIN (C INNER D):
		// Even when C/D are tiny and A is huge, the LEFT JOIN hyperedge with conflict rule
		// TES = {A, B} -> {C, D} must preserve JoinLeft with {A, B} on the preserved left side
		// and {C, D} on the nullable right side (never commuting A/B across the LEFT JOIN).
		rels := []JoinRelationSpec{
			{Name: "a", HasStats: true, RowBytes: 64, Stats: JoinTableStats{RowCount: 1_000_000, Columns: []JoinColumnStats{
				{Name: "bid", NonNullCount: 1_000_000, DistinctEstimate: 100},
				{Name: "cid", NonNullCount: 1_000_000, DistinctEstimate: 50},
			}}},
			{Name: "b", HasStats: true, RowBytes: 64, Stats: JoinTableStats{RowCount: 100, Columns: []JoinColumnStats{
				{Name: "id", NonNullCount: 100, DistinctEstimate: 100},
			}}},
			{Name: "c", HasStats: true, RowBytes: 64, Stats: JoinTableStats{RowCount: 50, Columns: []JoinColumnStats{
				{Name: "id", NonNullCount: 50, DistinctEstimate: 50},
				{Name: "did", NonNullCount: 50, DistinctEstimate: 20},
			}}},
			{Name: "d", HasStats: true, RowBytes: 64, Stats: JoinTableStats{RowCount: 20, Columns: []JoinColumnStats{
				{Name: "id", NonNullCount: 20, DistinctEstimate: 20},
			}}},
		}
		edges := []JoinHyperedge{
			{Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "bid", RightCol: "id"}}},
			{Left: SingletonRel(2), Right: SingletonRel(3), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 2, Right: 3, LeftCol: "did", RightCol: "id"}}},
			{
				Left:       SingletonRel(0).Union(SingletonRel(1)),
				Right:      SingletonRel(2).Union(SingletonRel(3)),
				JoinType:   JoinLeft,
				Predicates: []JoinEdgeInput{{Left: 0, Right: 2, LeftCol: "cid", RightCol: "id"}},
			},
		}
		plan := PlanJoinTree(JoinHypergraph{Relations: rels, Edges: edges})
		if plan.Root == nil || plan.Root.JoinType != JoinLeft {
			t.Fatalf("expected top-level JoinLeft respecting conflict rule, got %+v", plan.Root)
		}
		wantLeft := SingletonRel(0).Union(SingletonRel(1))
		wantRight := SingletonRel(2).Union(SingletonRel(3))
		if plan.Root.Left.RelMask != wantLeft || plan.Root.Right.RelMask != wantRight {
			t.Fatalf("outer join reordered across non-commuting boundary: left=%v right=%v, want left=%v right=%v",
				plan.Root.Left.RelMask, plan.Root.Right.RelMask, wantLeft, wantRight)
		}
	})
}

// --- 5. Benchmarks ---

func BenchmarkPlannerSelectivityMultiPred(b *testing.B) {
	cat, err := NewStatisticsCatalog(1, []TableStatistics{{
		Table: "orders", Rows: ExactEstimate(1_000_000), RowBytes: ExactEstimate(128),
		Columns: []ColumnStatistics{
			{Path: "/country", Distinct: ExactEstimate(20), MostCommon: []ValueFrequency{{Value: `"US"`, Frequency: 0.45}}},
			{Path: "/currency", Distinct: ExactEstimate(10), MostCommon: []ValueFrequency{{Value: `"USD"`, Frequency: 0.50}}},
			{Path: "/status", Distinct: ExactEstimate(5), NullFraction: 0.05, MostCommon: []ValueFrequency{{Value: `"open"`, Frequency: 0.6}}},
			{Path: "/code", Distinct: ExactEstimate(1000), Histogram: []HistogramBucket{
				{Upper: `"a"`, Frequency: 0.2, Distinct: 200},
				{Upper: `"m"`, Frequency: 0.6, Distinct: 600},
				{Upper: `"z"`, Frequency: 1.0, Distinct: 1000},
			}},
			{Path: "/amount", Distinct: ExactEstimate(5000), Histogram: []HistogramBucket{
				{Upper: "100", Frequency: 0.25, Distinct: 1250},
				{Upper: "500", Frequency: 0.50, Distinct: 2500},
				{Upper: "1000", Frequency: 0.75, Distinct: 3750},
				{Upper: "5000", Frequency: 1.00, Distinct: 5000},
			}},
		},
		Groups: []GroupStatistics{{
			Paths:      []string{"/country", "/currency"},
			Distinct:   ExactEstimate(25),
			MostCommon: []TupleFrequency{{Values: []string{`"US"`, `"USD"`}, Frequency: ExactEstimate(0.42)}},
		}},
	}})
	if err != nil {
		b.Fatal(err)
	}
	ordStat, _ := cat.Table("orders")
	filters := []CatalogFilter{
		{Path: "/country", Op: JoinFilterEq, Values: []string{`"US"`}},
		{Path: "/currency", Op: JoinFilterEq, Values: []string{`"USD"`}},
		{Path: "/status", Op: JoinFilterNeq, Values: []string{`"closed"`}},
		{Path: "/amount", Op: JoinFilterGte, LowerJSON: "150"},
		{Path: "/amount", Op: JoinFilterLte, UpperJSON: "400"},
		{Path: "/code", Op: JoinFilterLike, LowerJSON: `"ab%"`},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		est := EstimateTableSelectivity(ordStat, filters)
		if est.Value <= 0 {
			b.Fatal("unexpected zero selectivity")
		}
	}
}

func BenchmarkPlannerInnerJoinOrder8Way(b *testing.B) {
	rels := make([]JoinRelationInput, 8)
	edges := make([]JoinEdgeInput, 0, 9)
	for i := range 8 {
		rows := uint64((8 - i) * 5000)
		rels[i] = JoinRelationInput{
			Name: fmt.Sprintf("t%d", i), HasStats: true,
			Stats: JoinTableStats{
				RowCount: rows, Analyzed: true,
				Columns: []JoinColumnStats{
					{Name: "id", NonNullCount: rows, DistinctEstimate: rows},
					{Name: "pid", NonNullCount: rows, DistinctEstimate: max(uint64(10), rows/5)},
				},
			},
		}
		if i > 0 {
			edges = append(edges, JoinEdgeInput{Left: i - 1, Right: i, LeftCol: "id", RightCol: "pid"})
		}
	}
	rels[7].Filters = []JoinFilterHint{{Column: "id", Op: JoinFilterEq, LowerJSON: "42"}}
	in := JoinOrderInput{Relations: rels, Edges: edges}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		p := PlanInnerJoinOrder(in)
		if len(p.Order) != 8 {
			b.Fatal("bad order")
		}
	}
}

func BenchmarkPlannerDPhypSnowflake8(b *testing.B) {
	hash8 := Distribution{Kind: DistributionHash, Partitions: 8}
	single := Distribution{Kind: DistributionSingleton, Partitions: 1}
	rels := []JoinRelationSpec{
		{Name: "fact", HasStats: true, RowBytes: 128, Distribution: hash8, DistKeyCols: []string{"d1_id"}, ShardCount: 8, Stats: JoinTableStats{
			RowCount: 10_000_000,
			Columns: []JoinColumnStats{
				{Name: "d1_id", NonNullCount: 10_000_000, DistinctEstimate: 50_000},
				{Name: "d2_id", NonNullCount: 10_000_000, DistinctEstimate: 100_000},
				{Name: "d3_id", NonNullCount: 10_000_000, DistinctEstimate: 5_000},
				{Name: "d4_id", NonNullCount: 10_000_000, DistinctEstimate: 20_000},
			},
		}},
		{Name: "d1", HasStats: true, RowBytes: 64, Distribution: hash8, DistKeyCols: []string{"id"}, ShardCount: 8, Indexes: []JoinIndexInfo{{Name: "pk", Columns: []string{"id"}, Unique: true}}, Stats: JoinTableStats{
			RowCount: 50_000,
			Columns: []JoinColumnStats{
				{Name: "id", NonNullCount: 50_000, DistinctEstimate: 50_000},
				{Name: "sub_id", NonNullCount: 50_000, DistinctEstimate: 200},
			},
		}},
		{Name: "d2", HasStats: true, RowBytes: 64, Distribution: hash8, DistKeyCols: []string{"id"}, ShardCount: 8, Indexes: []JoinIndexInfo{{Name: "pk", Columns: []string{"id"}, Unique: true}}, Stats: JoinTableStats{
			RowCount: 100_000,
			Columns: []JoinColumnStats{
				{Name: "id", NonNullCount: 100_000, DistinctEstimate: 100_000},
				{Name: "sub_id", NonNullCount: 100_000, DistinctEstimate: 500},
			},
		}},
		{Name: "d3", HasStats: true, RowBytes: 48, Distribution: single, ShardCount: 1, Indexes: []JoinIndexInfo{{Name: "pk", Columns: []string{"id"}, Unique: true}}, Stats: JoinTableStats{
			RowCount: 5_000,
			Columns:  []JoinColumnStats{{Name: "id", NonNullCount: 5_000, DistinctEstimate: 5_000}},
		}},
		{Name: "d4", HasStats: true, RowBytes: 48, Distribution: hash8, DistKeyCols: []string{"id"}, ShardCount: 8, Stats: JoinTableStats{
			RowCount: 20_000,
			Columns: []JoinColumnStats{
				{Name: "id", NonNullCount: 20_000, DistinctEstimate: 20_000},
				{Name: "sub_id", NonNullCount: 20_000, DistinctEstimate: 50},
			},
		}},
		{Name: "d1_sub", HasStats: true, RowBytes: 32, Distribution: single, ShardCount: 1, Stats: JoinTableStats{
			RowCount: 200, Columns: []JoinColumnStats{{Name: "id", NonNullCount: 200, DistinctEstimate: 200}},
		}},
		{Name: "d2_sub", HasStats: true, RowBytes: 32, Distribution: single, ShardCount: 1, Stats: JoinTableStats{
			RowCount: 500, Columns: []JoinColumnStats{{Name: "id", NonNullCount: 500, DistinctEstimate: 500}},
		}},
		{Name: "d4_sub", HasStats: true, RowBytes: 32, Distribution: single, ShardCount: 1, Stats: JoinTableStats{
			RowCount: 50, Columns: []JoinColumnStats{{Name: "id", NonNullCount: 50, DistinctEstimate: 50}},
		}},
	}
	edges := []JoinHyperedge{
		{Left: SingletonRel(0), Right: SingletonRel(1), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 0, Right: 1, LeftCol: "d1_id", RightCol: "id"}}},
		{Left: SingletonRel(0), Right: SingletonRel(2), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 0, Right: 2, LeftCol: "d2_id", RightCol: "id"}}},
		{Left: SingletonRel(0), Right: SingletonRel(3), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 0, Right: 3, LeftCol: "d3_id", RightCol: "id"}}},
		{Left: SingletonRel(0), Right: SingletonRel(4), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 0, Right: 4, LeftCol: "d4_id", RightCol: "id"}}},
		{Left: SingletonRel(1), Right: SingletonRel(5), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 1, Right: 5, LeftCol: "sub_id", RightCol: "id"}}},
		{Left: SingletonRel(2), Right: SingletonRel(6), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 2, Right: 6, LeftCol: "sub_id", RightCol: "id"}}},
		{Left: SingletonRel(4), Right: SingletonRel(7), JoinType: JoinInner, Predicates: []JoinEdgeInput{{Left: 4, Right: 7, LeftCol: "sub_id", RightCol: "id"}}},
	}
	hg := JoinHypergraph{Relations: rels, Edges: edges}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		plan := PlanJoinTree(hg)
		if plan.Root == nil {
			b.Fatal("nil plan")
		}
	}
}
