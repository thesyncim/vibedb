package planner

import (
	"context"
	"testing"
)

func TestColSetInlineZeroAllocAndWideOperations(t *testing.T) {
	// Inline <= 64 columns must allocate zero bytes.
	allocs := testing.AllocsPerRun(500, func() {
		var a, b ColSet
		a.Add(1)
		a.Add(7)
		a.Add(63)
		b.Add(7)
		b.Add(42)
		u := a.Union(b)
		inter := a.Intersect(b)
		diff := a.Difference(b)
		if u.Len() != 4 || inter.Len() != 1 || !inter.Contains(7) || diff.Len() != 2 {
			t.Fatal("unexpected inline ColSet result")
		}
	})
	if allocs != 0 {
		t.Fatalf("inline ColSet ops allocs = %v, want 0", allocs)
	}

	// Wide (> 64 columns) must support arbitrary column IDs cleanly.
	wideA := NewColSet(0, 63, 64, 130, 255)
	wideB := NewColSet(64, 130, 300)
	if !wideA.Contains(255) || wideA.Contains(300) {
		t.Fatal("wide Contains mismatch")
	}
	if !wideA.Overlaps(wideB) || wideA.SubsetOf(wideB) {
		t.Fatal("wide Overlaps/SubsetOf mismatch")
	}
	inter := wideA.Intersect(wideB)
	if inter.Len() != 2 || !inter.Contains(64) || !inter.Contains(130) {
		t.Fatalf("wide Intersect = %s, want {c64,c130}", inter)
	}
	wideA.Remove(255)
	if wideA.Contains(255) || wideA.Len() != 4 {
		t.Fatalf("after Remove(255): %s", wideA)
	}
}

func TestEquivClassesTransitiveDerivationAndContradiction(t *testing.T) {
	eq := NewEquivClasses()
	eq.AddEquality(1, 2)
	eq.AddEquality(2, 3)
	eq.AddConstant(3, "5")

	if eq.Contradictory() {
		t.Fatal("unexpected contradiction")
	}
	if !eq.Equivalent(1, 3) {
		t.Fatal("expected 1 and 3 to be transitively equivalent")
	}
	if c, ok := eq.ConstantOf(1); !ok || c != "5" {
		t.Fatalf("ConstantOf(1) = (%q, %v), want (5, true)", c, ok)
	}

	eqs, consts := eq.DeriveImpliedPredicates()
	foundAC := false
	for _, e := range eqs {
		if (e.Left == 1 && e.Right == 3) || (e.Left == 3 && e.Right == 1) {
			foundAC = true
		}
	}
	if !foundAC {
		t.Fatalf("missing implied transitive equality 1 = 3: %+v", eqs)
	}
	foundConst1 := false
	for _, ic := range consts {
		if ic.Column == 1 && ic.ConstantJSON == "5" {
			foundConst1 = true
		}
	}
	if !foundConst1 {
		t.Fatalf("missing implied constant 1 = 5: %+v", consts)
	}

	// Conflicting constant through transitivity triggers contradiction.
	eq.AddConstant(1, "9")
	if !eq.Contradictory() {
		t.Fatal("expected contradiction after equating 1 = 9 and 3 = 5")
	}
}

func TestFDSetClosureOrderingAndGroupBySimplification(t *testing.T) {
	allCols := NewColSet(1, 2, 3, 4)
	var fds FDSet
	fds.AddStrictKey(NewColSet(1), allCols) // c1 is PK -> {c2, c3, c4}
	fds.AddConstant(4)                      // c4 is constant

	if !fds.ImpliesKey(NewColSet(1), allCols, allCols) {
		t.Fatal("c1 should imply superkey")
	}
	if fds.ImpliesKey(NewColSet(2), allCols, allCols) {
		t.Fatal("c2 should not be a superkey")
	}

	// ORDER BY c4 (const), c1 (pk), c2, c3 => simplifies to ORDER BY c1!
	order := []OrderingColumn{
		{Column: 4, Direction: Ascending, NullsFirst: true},
		{Column: 1, Direction: Ascending, NullsFirst: true},
		{Column: 2, Direction: Descending, NullsFirst: false},
		{Column: 3, Direction: Ascending, NullsFirst: true},
	}
	simplified := fds.SimplifyOrdering(order, allCols)
	if len(simplified) != 1 || simplified[0].Column != 1 {
		t.Fatalf("SimplifyOrdering = %+v, want [c1]", simplified)
	}

	// GROUP BY c1, c2 => minimal {c1}, isKey = true.
	minimal, isKey := fds.SimplifyGroupBy(NewColSet(1, 2), allCols, allCols)
	if !isKey || !minimal.Equal(NewColSet(1)) {
		t.Fatalf("SimplifyGroupBy = (%s, %v), want ({c1}, true)", minimal, isKey)
	}

	// SatisfiesWithLogical: sorted by c1 satisfies ORDER BY c1, c2 via PK FD
	// and sorted by c10 satisfies ORDER BY c11 via equivalence c10 = c11!
	eq := NewEquivClasses()
	eq.AddEquality(10, 11)
	lp := LogicalProperties{
		Columns:     []ColumnID{1, 2, 3, 10, 11},
		OutputCols:  NewColSet(1, 2, 3, 10, 11),
		NotNullCols: NewColSet(1, 10, 11),
		UniqueKeys:  [][]ColumnID{{1}},
		Equiv:       eq,
	}
	provided := PhysicalProperties{
		Distribution: Distribution{Kind: DistributionHash, Keys: []ColumnID{10}, Partitions: 4},
		Ordering:     []OrderingColumn{{Column: 1, Direction: Ascending, NullsFirst: true}},
	}
	required := PhysicalProperties{
		Distribution: Distribution{Kind: DistributionHash, Keys: []ColumnID{11}, Partitions: 4},
		Ordering: []OrderingColumn{
			{Column: 1, Direction: Ascending, NullsFirst: true},
			{Column: 2, Direction: Descending, NullsFirst: false},
		},
	}
	if !provided.SatisfiesWithLogical(required, lp) {
		t.Fatal("expected SatisfiesWithLogical to prove hash equiv + FD ordering satisfaction")
	}
}

func TestCascadesRuleAppliedBitsetAndPromisingRule(t *testing.T) {
	memo := NewMemo(Limits{})
	g, err := memo.NewGroup(LogicalProperties{Rows: ExactEstimate(100)})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := memo.Add(g, Expression{Op: OpLogicalScan, Private: 1}); err != nil {
		t.Fatal(err)
	}

	firedSkipped := 0
	var fireOrder []string
	skipRule := testPromisingRule{
		name:     "zero-promise",
		phase:    ImplementPhase,
		priority: 100,
		promise:  0, // skipped without consuming budget
		apply: func(*RuleCall) error {
			firedSkipped++
			return nil
		},
	}
	highPromise := testPromisingRule{
		name:     "high-promise",
		phase:    ImplementPhase,
		priority: 10,
		promise:  50,
		apply: func(c *RuleCall) error {
			fireOrder = append(fireOrder, "high-promise")
			_, _, err := c.Yield(Expression{Op: OpIndexScan, Private: 2})
			return err
		},
	}
	lowPromise := testPromisingRule{
		name:     "low-promise",
		phase:    ImplementPhase,
		priority: 90,
		promise:  5,
		apply: func(c *RuleCall) error {
			fireOrder = append(fireOrder, "low-promise")
			_, _, err := c.Yield(Expression{Op: OpTableScan, Private: 1})
			return err
		},
	}

	if err := memo.Explore(context.Background(), []Rule{skipRule, lowPromise, highPromise}); err != nil {
		t.Fatal(err)
	}
	if firedSkipped != 0 {
		t.Fatalf("zero-promise rule fired %d times", firedSkipped)
	}
	if len(fireOrder) != 2 || fireOrder[0] != "high-promise" || fireOrder[1] != "low-promise" {
		t.Fatalf("promise firing order = %v, want [high-promise low-promise]", fireOrder)
	}
	// Rule applications must only count the two positive-promise rules.
	if memo.Statistics().RuleApplications != 2 {
		t.Fatalf("RuleApplications = %d, want 2", memo.Statistics().RuleApplications)
	}
}

type testPromisingRule struct {
	name     string
	phase    RulePhase
	priority int
	promise  int
	apply    func(*RuleCall) error
}

func (r testPromisingRule) Name() string     { return r.name }
func (r testPromisingRule) Phase() RulePhase { return r.phase }
func (r testPromisingRule) Priority() int    { return r.priority }
func (r testPromisingRule) Match(_ *Memo, _ GroupID, _ ExprID, e Expression) bool {
	return e.Op == OpLogicalScan
}
func (r testPromisingRule) Promise(_ *Memo, _ GroupID, _ ExprID, _ Expression) int { return r.promise }
func (r testPromisingRule) Apply(call *RuleCall) error                             { return r.apply(call) }

func TestCascadesBranchAndBoundPruningMatchesExactWinner(t *testing.T) {
	// Build a 2-child join memo with one cheap alternative (cost ~20) and one
	// expensive alternative (left child alone costs 5000, right child costs 5000).
	// Branch-and-bound pruning should prune the expensive alternative after
	// seeing the expensive left child, while still finding the exact optimal plan.
	memo := NewMemo(Limits{})
	cheapL, _ := memo.NewGroup(LogicalProperties{Rows: ExactEstimate(10), RowBytes: ExactEstimate(32)})
	_, _, _ = memo.Add(cheapL, Expression{Op: OpTableScan, Private: 1})
	cheapR, _ := memo.NewGroup(LogicalProperties{Rows: ExactEstimate(10), RowBytes: ExactEstimate(32)})
	_, _, _ = memo.Add(cheapR, Expression{Op: OpTableScan, Private: 2})
	expL, _ := memo.NewGroup(LogicalProperties{Rows: ExactEstimate(5000), RowBytes: ExactEstimate(64)})
	_, _, _ = memo.Add(expL, Expression{Op: OpTableScan, Private: 3})
	expR, _ := memo.NewGroup(LogicalProperties{Rows: ExactEstimate(5000), RowBytes: ExactEstimate(64)})
	_, _, _ = memo.Add(expR, Expression{Op: OpTableScan, Private: 4})

	root, _ := memo.NewGroup(LogicalProperties{Rows: ExactEstimate(10), RowBytes: ExactEstimate(64)})
	_, _, _ = memo.Add(root, Expression{Op: OpHashJoin, Private: 10, Children: []GroupID{cheapL, cheapR}})
	_, _, _ = memo.Add(root, Expression{Op: OpHashJoin, Private: 11, Children: []GroupID{expL, expR}})

	model := branchPruneModel{
		costs: map[PrivateID]Cost{
			1:  {CPU: 5},
			2:  {CPU: 5},
			3:  {CPU: 5000},
			4:  {CPU: 5000},
			10: {CPU: 10},
			11: {CPU: 10},
		},
	}
	opt := &Optimizer{
		Memo:      memo,
		Model:     model,
		Objective: Objective{CPUWeight: 1},
	}
	plan, err := opt.Optimize(context.Background(), root, PhysicalProperties{
		Distribution: Distribution{Kind: DistributionSingleton},
	})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Expression.Private != 10 || plan.Cost.CPU != 20 {
		t.Fatalf("winner = private %d cost %+v, want private 10 CPU 20", plan.Expression.Private, plan.Cost)
	}
	if opt.Statistics().PrunedBranches == 0 {
		t.Fatalf("expected branch-and-bound pruning to fire, stats = %+v", opt.Statistics())
	}
}

type branchPruneModel struct {
	costs map[PrivateID]Cost
}

func (m branchPruneModel) IsPhysical(e Expression) bool {
	return e.Op == OpTableScan || e.Op == OpHashJoin
}
func (m branchPruneModel) ChildPropertyAlternatives(_ *Memo, _ GroupID, _ ExprID, e Expression, _ PhysicalProperties) ([][]PhysicalProperties, error) {
	if len(e.Children) == 0 {
		return [][]PhysicalProperties{nil}, nil
	}
	s := PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}}
	return [][]PhysicalProperties{{s, s}}, nil
}
func (m branchPruneModel) Provided(_ *Memo, _ GroupID, _ ExprID, _ Expression, _ []*Plan) (PhysicalProperties, error) {
	return PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}}, nil
}
func (m branchPruneModel) LocalCost(_ *Memo, _ GroupID, _ ExprID, e Expression, _ []*Plan) (Cost, error) {
	return m.costs[e.Private], nil
}
func (m branchPruneModel) Enforcers(_ *Memo, _ GroupID, _, _ PhysicalProperties) ([]EnforcerChain, error) {
	return nil, nil
}

func TestLogicalTransformEquivalencePushdownAndContradiction(t *testing.T) {
	// Query: (A JOIN B ON a.k = b.k) JOIN C ON b.k = c.k WHERE c.k = 42
	// Expect: equivalence classes derive a.k = 42, b.k = 42, c.k = 42 and push
	// the constant predicate onto ALL THREE base scans!
	scanA := &RelNode{
		Op: OpLogicalScan, Table: "a", Columns: []ColumnID{1, 2},
		EstRows: 10000, RowBytes: 64,
	}
	scanB := &RelNode{
		Op: OpLogicalScan, Table: "b", Columns: []ColumnID{3, 4},
		EstRows: 10000, RowBytes: 64,
	}
	scanC := &RelNode{
		Op: OpLogicalScan, Table: "c", Columns: []ColumnID{5, 6},
		EstRows: 10000, RowBytes: 64,
	}
	ab := &RelNode{
		Op: OpLogicalJoin, JoinType: JoinInner,
		Children:  []*RelNode{scanA, scanB},
		Predicate: ColEqCol(1, 3),
	}
	abc := &RelNode{
		Op: OpLogicalJoin, JoinType: JoinInner,
		Children:  []*RelNode{ab, scanC},
		Predicate: ColEqCol(3, 5),
	}
	root := &RelNode{
		Op: OpLogicalFilter, Children: []*RelNode{abc},
		Predicate: ColEqConst(5, "42"),
	}

	opt := OptimizeLogical(root, NewColSet(1, 2, 3, 4, 5, 6))
	scans := collectScans(opt)
	if len(scans) != 3 {
		t.Fatalf("expected 3 scans, got %d:\n%s", len(scans), opt.FormatTree())
	}
	for _, s := range scans {
		has42 := false
		for _, f := range s.PushedFilters {
			if f.Kind == PredEq {
				if cmp, err := CompareCanonicalScalarJSON(f.ValueJSON, "4.2e1"); err == nil && cmp == 0 {
					has42 = true
				}
			}
		}
		if !has42 {
			t.Fatalf("scan %q missing derived constant predicate = 42 (filters=%+v)", s.Table, s.PushedFilters)
		}
	}

	// Contradiction: a.k = 1 AND c.k = 2 with a.k = b.k = c.k => OpLogicalEmpty!
	badRoot := &RelNode{
		Op: OpLogicalFilter, Children: []*RelNode{abc.Clone()},
		Predicate: AndPred(ColEqConst(1, "1"), ColEqConst(5, "2")),
	}
	optBad := OptimizeLogical(badRoot, NewColSet(1, 5))
	if optBad.Op != OpLogicalEmpty {
		t.Fatalf("expected OpLogicalEmpty on contradiction, got:\n%s", optBad.FormatTree())
	}
}

func TestLogicalTransformOuterToInnerAndAggregateAndUnionPushdown(t *testing.T) {
	// 1. LEFT JOIN + NULL-rejecting WHERE on right side -> converted to INNER JOIN
	// and predicate pushed into right scan!
	left := &RelNode{Op: OpLogicalScan, Table: "orders", Columns: []ColumnID{1, 2}, EstRows: 1000, RowBytes: 64}
	right := &RelNode{Op: OpLogicalScan, Table: "customers", Columns: []ColumnID{3, 4}, EstRows: 500, RowBytes: 64}
	lj := &RelNode{Op: OpLogicalJoin, JoinType: JoinLeft, Children: []*RelNode{left, right}, Predicate: ColEqCol(1, 3)}
	filter := &RelNode{Op: OpLogicalFilter, Children: []*RelNode{lj}, Predicate: ColEqConst(4, `"VIP"`)}
	opt := OptimizeLogical(filter, NewColSet(1, 2, 3, 4))
	if opt.Op != OpLogicalJoin || opt.JoinType != JoinInner {
		t.Fatalf("expected LEFT JOIN simplified to INNER JOIN, got:\n%s", opt.FormatTree())
	}
	if len(opt.Children[1].PushedFilters) == 0 {
		t.Fatalf("expected right predicate pushed into right scan:\n%s", opt.FormatTree())
	}

	// 2. Predicate on grouping key pushed below Aggregate into WHERE/Scan.
	scan := &RelNode{Op: OpLogicalScan, Table: "sales", Columns: []ColumnID{1, 2}, EstRows: 10000, RowBytes: 64}
	agg := &RelNode{
		Op: OpLogicalAggregate, Children: []*RelNode{scan},
		GroupKeys: []ColumnID{1},
		Aggs:      []AggItem{{OutputCol: 10, Func: AggSum, InputCol: 2, HasInput: true}},
	}
	having := &RelNode{Op: OpLogicalFilter, Children: []*RelNode{agg}, Predicate: ColEqConst(1, `"US"`)}
	optAgg := OptimizeLogical(having, NewColSet(1, 10))
	if optAgg.Op != OpLogicalAggregate {
		t.Fatalf("expected filter pushed below Aggregate, got:\n%s", optAgg.FormatTree())
	}
	if len(optAgg.Children[0].PushedFilters) == 0 {
		t.Fatalf("expected grouping key filter pushed to scan:\n%s", optAgg.FormatTree())
	}

	// 3. Predicate pushed through UnionAll into every branch.
	b1 := &RelNode{Op: OpLogicalScan, Table: "s1", Columns: []ColumnID{1, 2}, EstRows: 1000, RowBytes: 32}
	b2 := &RelNode{Op: OpLogicalScan, Table: "s2", Columns: []ColumnID{1, 2}, EstRows: 1000, RowBytes: 32}
	u := &RelNode{Op: OpLogicalUnionAll, Columns: []ColumnID{1, 2}, Children: []*RelNode{b1, b2}}
	uf := &RelNode{Op: OpLogicalFilter, Children: []*RelNode{u}, Predicate: ColEqConst(1, "7")}
	optU := OptimizeLogical(uf, NewColSet(1, 2))
	if optU.Op != OpLogicalUnionAll || len(optU.Children[0].PushedFilters) == 0 || len(optU.Children[1].PushedFilters) == 0 {
		t.Fatalf("expected predicate pushed into both UnionAll branches:\n%s", optU.FormatTree())
	}
}

func TestLogicalTransformColumnPruningAndTopNPushdown(t *testing.T) {
	// 10-column table scanned for only 2 required columns -> pruned to 2 cols & 80% smaller RowBytes.
	cols := []ColumnID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	scan := &RelNode{
		Op: OpLogicalScan, Table: "wide_events", Columns: cols,
		EstRows: 100_000, RowBytes: 1000,
		Distribution: Distribution{Kind: DistributionHash, Keys: []ColumnID{1}, Partitions: 8},
	}
	gather := &RelNode{Op: OpGather, Children: []*RelNode{scan}}
	sortNode := &RelNode{
		Op: OpLogicalSort, Children: []*RelNode{gather},
		OrderBy: []OrderingColumn{{Column: 2, Direction: Descending, NullsFirst: false}},
	}
	limitNode := &RelNode{
		Op: OpLogicalLimit, Children: []*RelNode{sortNode},
		Limit: 10, Offset: 5, HasLimit: true,
	}

	opt := OptimizeLogical(limitNode, NewColSet(1, 2))
	// Verify Limit(Sort(Gather(Scan))) -> Limit(MergeGather(TopN(Scan, 15, 0)), 10, 5)!
	if opt.Op != OpLogicalLimit || opt.Limit != 10 || opt.Offset != 5 ||
		len(opt.Children) != 1 || opt.Children[0].Op != OpMergeGather ||
		len(opt.Children[0].Children) != 1 || opt.Children[0].Children[0].Op != OpLogicalTopN {
		t.Fatalf("expected Limit -> MergeGather -> TopN pushdown, got:\n%s", opt.FormatTree())
	}
	localTopN := opt.Children[0].Children[0]
	if localTopN.Limit != 15 || localTopN.Offset != 0 {
		t.Fatalf("local TopN limit/offset = %d/%d, want 15/0", localTopN.Limit, localTopN.Offset)
	}
	prunedScan := localTopN.Children[0]
	if len(prunedScan.Columns) != 2 || prunedScan.RowBytes != 200 {
		t.Fatalf("expected scan pruned to 2 cols & 200 RowBytes, got cols=%v width=%.0f",
			prunedScan.Columns, prunedScan.RowBytes)
	}
}

func TestLogicalTransformAggregateLocalityTwoPhaseAndFDElimination(t *testing.T) {
	// 1. Locality-aware single-phase aggregate: table hash-partitioned on c1,
	// GROUP BY c1, c2 => distKeys ⊆ groupKeys => IsSinglePhase = true!
	scanLocal := &RelNode{
		Op: OpLogicalScan, Table: "orders", Columns: []ColumnID{1, 2, 3},
		EstRows: 100_000, RowBytes: 64,
		Distribution: Distribution{Kind: DistributionHash, Keys: []ColumnID{1}, Partitions: 8},
	}
	aggLocal := &RelNode{
		Op: OpLogicalAggregate, Children: []*RelNode{scanLocal},
		GroupKeys: []ColumnID{1, 2},
		Aggs:      []AggItem{{OutputCol: 10, Func: AggSum, InputCol: 3, HasInput: true}},
	}
	optLocal := OptimizeLogical(aggLocal, NewColSet(1, 2, 10))
	if optLocal.Op != OpLogicalAggregate || !optLocal.IsSinglePhase {
		t.Fatalf("expected single-phase local aggregate, got:\n%s", optLocal.FormatTree())
	}

	// 2. Non-local decomposable aggregate: table hash-partitioned on c1,
	// GROUP BY c2 => split into FinalAggregate(Repartition(PartialAggregate(Scan)))!
	aggNonLocal := &RelNode{
		Op: OpLogicalAggregate, Children: []*RelNode{scanLocal.Clone()},
		GroupKeys: []ColumnID{2},
		Aggs:      []AggItem{{OutputCol: 10, Func: AggSum, InputCol: 3, HasInput: true}},
	}
	optSplit := OptimizeLogical(aggNonLocal, NewColSet(2, 10))
	if optSplit.Op != OpLogicalAggregate || !optSplit.IsFinal ||
		len(optSplit.Children) != 1 || optSplit.Children[0].Op != OpRepartition ||
		len(optSplit.Children[0].Children) != 1 || !optSplit.Children[0].Children[0].IsPartial {
		t.Fatalf("expected Final -> Repartition -> Partial aggregate split, got:\n%s", optSplit.FormatTree())
	}

	// 3. FD / Unique-key elimination: DISTINCT on table with unique key c1 => eliminated!
	scanPK := &RelNode{
		Op: OpLogicalScan, Table: "users", Columns: []ColumnID{1, 2},
		UniqueKeys: [][]ColumnID{{1}}, NotNullCols: NewColSet(1),
		EstRows: 5000, RowBytes: 64,
	}
	distinct := &RelNode{Op: OpLogicalDistinct, Columns: []ColumnID{1, 2}, Children: []*RelNode{scanPK}}
	optDist := OptimizeLogical(distinct, NewColSet(1, 2))
	if optDist.Op != OpLogicalScan {
		t.Fatalf("expected DISTINCT over PK eliminated, got:\n%s", optDist.FormatTree())
	}
}

func TestLogicalTransformSubqueryDecorrelationAndSelfJoinAndSortElimination(t *testing.T) {
	// 1. EXISTS -> OpLogicalSemiJoin
	outer := &RelNode{Op: OpLogicalScan, Table: "customers", Columns: []ColumnID{1, 2}, NotNullCols: NewColSet(1), EstRows: 1000, RowBytes: 64}
	inner := &RelNode{Op: OpLogicalScan, Table: "orders", Columns: []ColumnID{3, 4}, NotNullCols: NewColSet(3), EstRows: 5000, RowBytes: 64}
	corrSub := &RelNode{Op: OpLogicalFilter, Children: []*RelNode{inner}, Predicate: ColEqCol(1, 3)}
	existsFilter := &RelNode{Op: OpLogicalFilter, Children: []*RelNode{outer}, Predicate: &Pred{Kind: PredExists, Subquery: corrSub}}
	optSemi := OptimizeLogical(existsFilter, NewColSet(1, 2))
	if optSemi.Op != OpLogicalSemiJoin {
		t.Fatalf("expected EXISTS decorrelated to OpLogicalSemiJoin, got:\n%s", optSemi.FormatTree())
	}

	// 2. NOT IN with nullable inner col -> OpLogicalMarkJoin (preserving 3-valued NULL semantics!)
	nullableInner := &RelNode{Op: OpLogicalScan, Table: "blacklist", Columns: []ColumnID{3}, EstRows: 500, RowBytes: 32}
	notInFilter := &RelNode{
		Op: OpLogicalFilter, Children: []*RelNode{outer.Clone()},
		Predicate: &Pred{Kind: PredNotInSubquery, Col: 1, InnerCol: 3, Subquery: nullableInner},
	}
	optMark := OptimizeLogical(notInFilter, NewColSet(1, 2))
	if optMark.Op != OpLogicalFilter || optMark.Children[0].Op != OpLogicalMarkJoin {
		t.Fatalf("expected nullable NOT IN rewritten to Filter(MarkJoin), got:\n%s", optMark.FormatTree())
	}

	// 3. Correlated LATERAL Apply with inner aggregate -> grouped LeftJoin!
	latInner := &RelNode{
		Op: OpLogicalAggregate,
		Children: []*RelNode{{
			Op: OpLogicalFilter, Children: []*RelNode{inner.Clone()},
			Predicate: ColEqCol(1, 3),
		}},
		Aggs: []AggItem{{OutputCol: 10, Func: AggSum, InputCol: 4, HasInput: true}},
	}
	apply := &RelNode{
		Op: OpLogicalApply, JoinType: JoinLeft, IsLateral: true,
		Children: []*RelNode{outer.Clone(), latInner},
	}
	optLat := OptimizeLogical(apply, NewColSet(1, 2, 10))
	if optLat.Op != OpLogicalJoin || optLat.JoinType != JoinLeft || optLat.Children[1].Op != OpLogicalAggregate {
		t.Fatalf("expected LATERAL aggregate unnested to LeftJoin(Outer, GroupBy(Inner)), got:\n%s", optLat.FormatTree())
	}

	// 4. Redundant Sort elimination using delivered ordering + PK FD.
	sortedPKScan := &RelNode{
		Op: OpLogicalScan, Table: "items", Columns: []ColumnID{1, 2},
		UniqueKeys: [][]ColumnID{{1}}, NotNullCols: NewColSet(1),
		Ordering: []OrderingColumn{{Column: 1, Direction: Ascending, NullsFirst: true}},
		EstRows:  1000, RowBytes: 32,
	}
	redundantSort := &RelNode{
		Op: OpLogicalSort, Children: []*RelNode{sortedPKScan},
		OrderBy: []OrderingColumn{
			{Column: 1, Direction: Ascending, NullsFirst: true},
			{Column: 2, Direction: Descending, NullsFirst: false},
		},
	}
	optSort := OptimizeLogical(redundantSort, NewColSet(1, 2))
	if optSort.Op != OpLogicalScan {
		t.Fatalf("expected redundant Sort eliminated via delivered ordering + PK FD, got:\n%s", optSort.FormatTree())
	}

	// 5. Redundant PK self-join elimination.
	s1 := &RelNode{
		Op: OpLogicalScan, Table: "users", Columns: []ColumnID{1, 2},
		ColNames:   map[ColumnID]string{1: "id", 2: "name"},
		UniqueKeys: [][]ColumnID{{1}}, NotNullCols: NewColSet(1),
		EstRows: 1000, RowBytes: 64,
	}
	s2 := &RelNode{
		Op: OpLogicalScan, Table: "users", Columns: []ColumnID{3, 4},
		ColNames:   map[ColumnID]string{3: "id", 4: "name"},
		UniqueKeys: [][]ColumnID{{3}}, NotNullCols: NewColSet(3),
		EstRows: 1000, RowBytes: 64,
	}
	selfJoin := &RelNode{
		Op: OpLogicalJoin, JoinType: JoinInner,
		Children: []*RelNode{s1, s2}, Predicate: ColEqCol(1, 3),
	}
	optSelf := OptimizeLogical(selfJoin, NewColSet(1, 2, 4))
	if len(collectScans(optSelf)) != 1 {
		t.Fatalf("expected PK self-join eliminated to 1 scan, got:\n%s", optSelf.FormatTree())
	}
}

func TestEndToEndCascadesMemoWithDistributedPlanModel(t *testing.T) {
	// Lower a distributed join + sort query into Memo, run Cascades rules +
	// DistributedPlanModel, and verify automatic enforcers and cost improvement!
	scanSmall := &RelNode{
		Op: OpLogicalScan, Table: "dim_nation", Columns: []ColumnID{1, 2},
		UniqueKeys: [][]ColumnID{{1}}, NotNullCols: NewColSet(1),
		Distribution: Distribution{Kind: DistributionHash, Keys: []ColumnID{1}, Partitions: 4},
		EstRows:      25, RowBytes: 64,
	}
	scanLarge := &RelNode{
		Op: OpLogicalScan, Table: "fact_orders", Columns: []ColumnID{3, 4},
		Distribution: Distribution{Kind: DistributionHash, Keys: []ColumnID{4}, Partitions: 4},
		EstRows:      100_000, RowBytes: 128,
	}
	join := &RelNode{
		Op: OpLogicalJoin, JoinType: JoinInner,
		Children:  []*RelNode{scanLarge, scanSmall},
		Predicate: ColEqCol(3, 1),
	}

	optRel := OptimizeLogical(join, NewColSet(1, 2, 3, 4))
	memo := NewMemo(Limits{})
	cat := NewRelMemoCatalog()
	rootGroup, err := LowerToMemo(optRel, memo, cat)
	if err != nil {
		t.Fatal(err)
	}
	model := NewDistributedPlanModel(cat, DefaultCostConfig())
	opt := &Optimizer{
		Memo:      memo,
		Rules:     StandardCascadesRules(cat),
		Model:     model,
		Objective: DefaultObjective(),
	}
	// Request distributed output (DistributionAny) or selective join so
	// BroadcastJoin executes on shards without shuffling 100k rows of fact_orders!
	plan, err := opt.Optimize(context.Background(), rootGroup, PhysicalProperties{
		Distribution: Distribution{Kind: DistributionAny},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Because dim_nation is tiny (25 rows) and fact_orders is huge (100k rows)
	// partitioned on a different key, Cascades must pick BroadcastJoin (with
	// OpBroadcast enforcer on dim_nation) rather than shuffling 100k rows!
	if !planContainsOp(plan, OpBroadcastJoin) || !planContainsOp(plan, OpBroadcast) {
		t.Fatalf("expected BroadcastJoin + Broadcast enforcer, got:\n%s", plan)
	}
}

func collectScans(n *RelNode) []*RelNode {
	if n == nil {
		return nil
	}
	var out []*RelNode
	if n.Op == OpLogicalScan {
		out = append(out, n)
	}
	for _, c := range n.Children {
		out = append(out, collectScans(c)...)
	}
	return out
}

func planContainsOp(p *Plan, op Operator) bool {
	if p == nil {
		return false
	}
	if p.Expression.Op == op {
		return true
	}
	for _, c := range p.Children {
		if planContainsOp(c, op) {
			return true
		}
	}
	return false
}
