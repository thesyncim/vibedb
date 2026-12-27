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

	join.DeriveProperties()
	memo := NewMemo(Limits{})
	cat := NewRelMemoCatalog()
	rootGroup, err := LowerToMemo(join, memo, cat)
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
