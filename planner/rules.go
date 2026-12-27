package planner

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

// RulePhase separates equivalence exploration from physical implementation.
type RulePhase uint8

const (
	ExplorePhase RulePhase = iota
	ImplementPhase
)

// Rule adds equivalent logical or physical expressions to a Memo. Priority is
// descending; Name breaks ties and makes scheduling independent of registration
// order.
type Rule interface {
	Name() string
	Phase() RulePhase
	Priority() int
	Match(*Memo, GroupID, ExprID, Expression) bool
	Apply(*RuleCall) error
}

// PromisingRule is an optional Rule extension (Columbia/Cascades style) that
// scores how promising a rule is for a matched expression. A promise <= 0
// skips the rule without consuming rule-application budget; higher promise
// values fire first within the same phase.
type PromisingRule interface {
	Rule
	Promise(*Memo, GroupID, ExprID, Expression) int
}

// RuleCall is the bounded mutation surface available to one rule invocation.
type RuleCall struct {
	memo  *Memo
	group GroupID
	id    ExprID
	expr  Expression
}

func (c *RuleCall) Memo() *Memo      { return c.memo }
func (c *RuleCall) Group() GroupID   { return c.group }
func (c *RuleCall) ExprID() ExprID   { return c.id }
func (c *RuleCall) Expr() Expression { return cloneExpression(c.expr) }
func (c *RuleCall) Logical() LogicalProperties {
	return cloneLogicalProperties(c.memo.logical(c.group))
}

// Yield inserts another expression equivalent to the matched group.
func (c *RuleCall) Yield(expr Expression) (ExprID, bool, error) {
	return c.memo.Add(c.group, expr)
}

// NewGroup creates a child equivalence group and inserts its first expression.
func (c *RuleCall) NewGroup(logical LogicalProperties, expr Expression) (GroupID, ExprID, error) {
	group, err := c.memo.NewGroup(logical)
	if err != nil {
		return NoGroup, NoExpr, err
	}
	id, _, err := c.memo.Add(group, expr)
	if err != nil {
		c.memo.rollbackLastGroup()
		return NoGroup, NoExpr, err
	}
	return group, id, err
}

// Intern creates or reuses a child equivalence group with hash-consing
// deduplication for expr and logical properties.
func (c *RuleCall) Intern(logical LogicalProperties, expr Expression) (GroupID, ExprID, error) {
	return c.memo.Intern(expr, logical)
}

// FuncRule is the compact rule form for rules that do not need their own type.
type FuncRule struct {
	RuleName     string
	RulePhase    RulePhase
	RulePriority int
	MatchFunc    func(*Memo, GroupID, ExprID, Expression) bool
	ApplyFunc    func(*RuleCall) error
}

func (r FuncRule) Name() string     { return r.RuleName }
func (r FuncRule) Phase() RulePhase { return r.RulePhase }
func (r FuncRule) Priority() int    { return r.RulePriority }
func (r FuncRule) Match(m *Memo, g GroupID, id ExprID, e Expression) bool {
	return r.MatchFunc == nil || r.MatchFunc(m, g, id, e)
}
func (r FuncRule) Apply(call *RuleCall) error {
	if r.ApplyFunc == nil {
		return nil
	}
	return r.ApplyFunc(call)
}

// Explore applies each matching rule once to each expression, including
// expressions yielded during the run, until a fixed point or a hard budget.
func (m *Memo) Explore(ctx context.Context, rules []Rule) error {
	if m == nil {
		return ErrInvalidMemo
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.state == memoSealed {
		return ErrMemoSealed
	}
	if m.state == memoExploring {
		return fmt.Errorf("%w: recursive rule exploration", ErrInvalidMemo)
	}
	ordered := slices.Clone(rules)
	for i := range ordered {
		if ordered[i] == nil || ordered[i].Name() == "" {
			return errors.New("planner: every rule requires a name")
		}
		if ordered[i].Phase() != ExplorePhase && ordered[i].Phase() != ImplementPhase {
			return fmt.Errorf("planner: rule %q has invalid phase %d", ordered[i].Name(), ordered[i].Phase())
		}
		for previous := 0; previous < i; previous++ {
			if ordered[previous].Name() == ordered[i].Name() {
				return fmt.Errorf("planner: duplicate rule %q", ordered[i].Name())
			}
		}
	}
	slices.SortStableFunc(ordered, func(a, b Rule) int {
		if a.Phase() != b.Phase() {
			return int(a.Phase()) - int(b.Phase())
		}
		if a.Priority() != b.Priority() {
			return b.Priority() - a.Priority()
		}
		if a.Name() < b.Name() {
			return -1
		}
		if a.Name() > b.Name() {
			return 1
		}
		return 0
	})
	startGroups, startExpressions := len(m.groups), len(m.expressions)
	startPayload, startRuleApps := m.payloadBytes, m.ruleApps
	m.state = memoExploring
	err := m.exploreRules(ctx, ordered)
	if err != nil {
		m.rollbackExploration(startGroups, startExpressions, startPayload, startRuleApps)
		m.state = memoBuilding
		return err
	}
	m.state = memoSealed
	return nil
}

func (m *Memo) childGroupExprCount(children []GroupID) uint32 {
	var total uint32
	for _, g := range children {
		total += m.groups[g].expressionCount
	}
	return total
}

type exploreCandidateRule struct {
	ruleIdx int
	promise int
}

func (m *Memo) runExpressionPhase(
	cursor int,
	phase RulePhase,
	ordered []Rule,
	candidates []exploreCandidateRule,
	call *RuleCall,
) ([]exploreCandidateRule, error) {
	record := m.expressions[cursor]
	id := ExprID(cursor)
	hasPromising := false
	candidates = candidates[:0]
	for ruleIdx, rule := range ordered {
		if rule.Phase() != phase {
			continue
		}
		if m.expressions[cursor].isRuleApplied(ruleIdx) {
			continue
		}
		if !rule.Match(m, record.group, id, record.expr) {
			// Do NOT mark applied when Match returns false: a later
			// exploration pass may add expressions to this or a child group
			// that satisfy Match.
			continue
		}
		promise := rule.Priority()
		if pr, ok := rule.(PromisingRule); ok {
			hasPromising = true
			promise = pr.Promise(m, record.group, id, record.expr)
			if promise <= 0 {
				m.expressions[cursor].markRuleApplied(ruleIdx)
				continue
			}
		}
		candidates = append(candidates, exploreCandidateRule{ruleIdx: ruleIdx, promise: promise})
	}
	if hasPromising && len(candidates) > 1 {
		slices.SortStableFunc(candidates, func(a, b exploreCandidateRule) int {
			if a.promise != b.promise {
				return b.promise - a.promise
			}
			return a.ruleIdx - b.ruleIdx
		})
	}
	for _, cand := range candidates {
		if m.expressions[cursor].isRuleApplied(cand.ruleIdx) {
			continue
		}
		m.expressions[cursor].markRuleApplied(cand.ruleIdx)
		if m.ruleApps >= m.limits.MaxRuleApplications {
			return candidates, fmt.Errorf("%w: rule applications reached %d", ErrSearchBudget, m.limits.MaxRuleApplications)
		}
		m.ruleApps++
		rule := ordered[cand.ruleIdx]
		call.group = record.group
		call.id = id
		call.expr = record.expr
		if err := rule.Apply(call); err != nil {
			return candidates, fmt.Errorf("planner: rule %s: %w", rule.Name(), err)
		}
	}
	return candidates, nil
}

func (m *Memo) exploreRules(ctx context.Context, ordered []Rule) error {
	// Reach an exploration fixed point before any implementation rule runs.
	// Otherwise an implementation rule attached to an earlier expression can
	// miss a logical equivalent yielded later in the same group.
	// Per-expression rule-applied bitsets prevent redundant re-firing within a
	// pass, while bounded fixed-point passes re-arm expressions whose child
	// groups grew (and never mark a rule applied when Match returned false), so
	// multi-level bushy joins like (B ⋈ C) ⋈ (A ⋈ D) are discovered.
	var candidatesBuf [8]exploreCandidateRule
	candidates := candidatesBuf[:0]
	call := &RuleCall{memo: m}

	hasExploreRules := false
	hasImplementRules := false
	for _, rule := range ordered {
		if rule.Phase() == ExplorePhase {
			hasExploreRules = true
		} else if rule.Phase() == ImplementPhase {
			hasImplementRules = true
		}
	}

	if hasExploreRules {
		const maxExplorePasses = 6
		var lastChildTotal []uint32
		for pass := 0; pass < maxExplorePasses; pass++ {
			passStartExprs := len(m.expressions)
			if pass > 0 {
				// Re-arm exploration rules on expressions whose child groups grew
				// after they were explored, enabling multi-level join rewrites.
				for i := range passStartExprs {
					if len(m.expressions[i].expr.Children) == 0 {
						continue
					}
					total := m.childGroupExprCount(m.expressions[i].expr.Children)
					if i < len(lastChildTotal) && total > lastChildTotal[i] {
						m.expressions[i].appliedRules = 0
						clear(m.expressions[i].appliedExtra)
					}
				}
			}
			for cursor := 0; cursor < len(m.expressions); cursor++ {
				if cursor&63 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				childTotal := m.childGroupExprCount(m.expressions[cursor].expr.Children)
				for len(lastChildTotal) <= cursor {
					lastChildTotal = append(lastChildTotal, 0)
				}
				lastChildTotal[cursor] = childTotal
				var err error
				candidates, err = m.runExpressionPhase(cursor, ExplorePhase, ordered, candidates, call)
				if err != nil {
					return err
				}
			}
			if len(m.expressions) == passStartExprs {
				break
			}
		}
	}

	if hasImplementRules {
		for cursor := 0; cursor < len(m.expressions); cursor++ {
			if cursor&63 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			var err error
			candidates, err = m.runExpressionPhase(cursor, ImplementPhase, ordered, candidates, call)
			if err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

// StandardCascadesRules returns a complete set of Cascades Exploration and
// Implementation rules for Memo-based distributed query optimization.
func StandardCascadesRules(catalog *RelMemoCatalog) []Rule {
	return []Rule{
		// Exploration: Inner join commutativity (A ⋈ B => B ⋈ A).
		joinCommutativityRule{catalog: catalog},
		// Exploration: Inner join right-associativity ((A ⋈ B) ⋈ C => A ⋈ (B ⋈ C)).
		joinAssociativityRule{catalog: catalog},
		// Implementation rules with priority/promise ordering.
		implScanRule{catalog: catalog},
		implFilterRule{},
		implProjectRule{},
		implJoinRule{catalog: catalog},
		implSemiAntiJoinRule{},
		implAggregateRule{catalog: catalog},
		implSortTopKLimitRule{},
		implUnionEmptyRule{},
	}
}

type joinCommutativityRule struct{ catalog *RelMemoCatalog }

func (joinCommutativityRule) Name() string     { return "explore-join-commutativity" }
func (joinCommutativityRule) Phase() RulePhase { return ExplorePhase }
func (joinCommutativityRule) Priority() int    { return 50 }
func (r joinCommutativityRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	if expr.Op != OpLogicalJoin || len(expr.Children) != 2 {
		return false
	}
	if meta, ok := r.catalog.Get(expr.Private); ok {
		return meta.JoinType == JoinInner || meta.JoinType == JoinCross || meta.JoinType == JoinFull
	}
	return true
}
func (r joinCommutativityRule) Apply(call *RuleCall) error {
	expr := call.Expr()
	if expr.Children[0] == expr.Children[1] {
		return nil
	}
	var children [2]GroupID
	children[0] = expr.Children[1]
	children[1] = expr.Children[0]
	swapped := Expression{
		Op:       expr.Op,
		Private:  expr.Private,
		Children: children[:],
	}
	_, _, err := call.Yield(swapped)
	return err
}

type joinAssociativityRule struct{ catalog *RelMemoCatalog }

func (joinAssociativityRule) Name() string     { return "explore-join-associativity" }
func (joinAssociativityRule) Phase() RulePhase { return ExplorePhase }
func (joinAssociativityRule) Priority() int    { return 40 }
func (r joinAssociativityRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	if expr.Op != OpLogicalJoin || len(expr.Children) != 2 {
		return false
	}
	if meta, ok := r.catalog.Get(expr.Private); ok {
		return meta.JoinType == JoinInner
	}
	return true
}
func (r joinAssociativityRule) Apply(call *RuleCall) error {
	memo := call.Memo()
	top := call.Expr()
	leftGroup := top.Children[0]
	cGroup := top.Children[1]
	topMeta, hasTopMeta := r.catalog.Get(top.Private)
	cLog, okC := memo.logicalOK(cGroup)
	if !okC {
		return nil
	}
	cCols := cLog.EffectiveOutputCols()
	cRows := cLog.Rows.Normalize(1000).Value
	cWidth := cLog.RowBytes.Normalize(128).Value

	for childID := memo.groups[leftGroup].firstExpression; childID != NoExpr; {
		nextChildID := memo.expressions[childID].next
		childExpr := memo.expressions[childID].expr
		childID = nextChildID
		if childExpr.Op != OpLogicalJoin || len(childExpr.Children) != 2 {
			continue
		}
		if meta, ok := r.catalog.Get(childExpr.Private); ok && meta.JoinType != JoinInner {
			continue
		}
		aGroup := childExpr.Children[0]
		bGroup := childExpr.Children[1]
		if aGroup == cGroup || bGroup == cGroup {
			continue
		}
		bLog, okB := memo.logicalOK(bGroup)
		if !okB {
			continue
		}
		bCols := bLog.EffectiveOutputCols()
		bcCols := bCols.Union(cCols)
		// Verify predicate p2 (topMeta.Predicate) references ONLY columns in B ∪ C
		// before pushing p2 down into B ⋈ C!
		var p2 *Pred
		if hasTopMeta && topMeta.Predicate != nil {
			p2 = topMeta.Predicate
			if !p2.UsedCols().SubsetOf(bcCols) {
				continue
			}
		}

		// Estimate realistic B ⋈ C cardinality without collapsing disconnected cross products.
		bRows := bLog.Rows.Normalize(1000).Value
		bJoinCols, cJoinCols := extractJoinKeyCols(p2, bCols, cCols)
		var bcRows float64
		if bRows <= 0 || cRows <= 0 {
			bcRows = 0
		} else {
			switch {
			case cLog.HasUniqueKey(cJoinCols) && !bJoinCols.Empty():
				bcRows = bRows
			case bLog.HasUniqueKey(bJoinCols) && !cJoinCols.Empty():
				bcRows = cRows
			case !bJoinCols.Empty() && !cJoinCols.Empty():
				bcRows = max(1, (bRows*cRows)/max(1, max(bRows, cRows)))
			default:
				bcRows = bRows * cRows
				if p2 != nil && p2.Kind != PredTrue {
					bcRows = max(1, bcRows*0.33)
				}
			}
		}

		bcNotNull := bLog.NotNullCols.Union(cLog.NotNullCols)
		bcEquiv := NewEquivClasses()
		bcEquiv.Merge(bLog.Equiv)
		bcEquiv.Merge(cLog.Equiv)
		extractEquivalencesFromPred(p2, bcEquiv, &bcNotNull)
		if bcEquiv.Contradictory() {
			bcRows = 0
		}
		var bcUnique [][]ColumnID
		if cLog.HasUniqueKey(cJoinCols) {
			bcUnique = append(bcUnique, cloneUniqueKeys(bLog.UniqueKeys)...)
		}
		if bLog.HasUniqueKey(bJoinCols) {
			bcUnique = append(bcUnique, cloneUniqueKeys(cLog.UniqueKeys)...)
		}
		if len(bcUnique) == 0 && len(bLog.UniqueKeys) > 0 && len(cLog.UniqueKeys) > 0 {
			combined := append(slices.Clone(bLog.UniqueKeys[0]), cLog.UniqueKeys[0]...)
			bcUnique = append(bcUnique, combined)
		}

		bcLogical := LogicalProperties{
			Rows:        ExactEstimate(bcRows),
			RowBytes:    ExactEstimate(bLog.RowBytes.Normalize(128).Value + cWidth),
			Columns:     append(slices.Clone(bLog.Columns), cLog.Columns...),
			UniqueKeys:  bcUnique,
			OutputCols:  bcCols,
			NotNullCols: bcNotNull,
			Equiv:       bcEquiv,
		}
		bcLogical.FDs = bcLogical.EffectiveFDs()
		var bcChildren [2]GroupID
		bcChildren[0] = bGroup
		bcChildren[1] = cGroup
		bcGroup, _, err := call.Intern(bcLogical, Expression{
			Op:       OpLogicalJoin,
			Private:  top.Private,
			Children: bcChildren[:],
		})
		if err != nil {
			return err
		}
		var topChildren [2]GroupID
		topChildren[0] = aGroup
		topChildren[1] = bcGroup
		if _, _, err := call.Yield(Expression{
			Op:       OpLogicalJoin,
			Private:  childExpr.Private,
			Children: topChildren[:],
		}); err != nil {
			return err
		}
		// Refresh cLog in case call.Intern grew memo.groups slice.
		cLog, _ = memo.logicalOK(cGroup)
	}
	return nil
}

type implScanRule struct{ catalog *RelMemoCatalog }

func (implScanRule) Name() string     { return "impl-scan" }
func (implScanRule) Phase() RulePhase { return ImplementPhase }
func (implScanRule) Priority() int    { return 100 }
func (implScanRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	return expr.Op == OpLogicalScan || expr.Op == OpLogicalRemoteQuery
}
func (r implScanRule) Apply(call *RuleCall) error {
	expr := call.Expr()
	if expr.Op == OpLogicalRemoteQuery {
		if _, _, err := call.Yield(Expression{Op: OpRemoteQuery, Private: expr.Private}); err != nil {
			return err
		}
		return nil
	}
	if _, _, err := call.Yield(Expression{Op: OpTableScan, Private: expr.Private}); err != nil {
		return err
	}
	if meta, ok := r.catalog.Get(expr.Private); ok && len(meta.Indexes) > 0 {
		if _, _, err := call.Yield(Expression{Op: OpIndexScan, Private: expr.Private}); err != nil {
			return err
		}
	}
	return nil
}

type implFilterRule struct{}

func (implFilterRule) Name() string     { return "impl-filter" }
func (implFilterRule) Phase() RulePhase { return ImplementPhase }
func (implFilterRule) Priority() int    { return 90 }
func (implFilterRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	return expr.Op == OpLogicalFilter
}
func (implFilterRule) Apply(call *RuleCall) error {
	expr := call.Expr()
	expr.Op = OpFilter
	_, _, err := call.Yield(expr)
	return err
}

type implProjectRule struct{}

func (implProjectRule) Name() string     { return "impl-project" }
func (implProjectRule) Phase() RulePhase { return ImplementPhase }
func (implProjectRule) Priority() int    { return 90 }
func (implProjectRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	return expr.Op == OpLogicalProject
}
func (implProjectRule) Apply(call *RuleCall) error {
	expr := call.Expr()
	expr.Op = OpProject
	_, _, err := call.Yield(expr)
	return err
}

var implJoinOps = [...]Operator{OpColocatedJoin, OpBroadcastJoin, OpShuffleJoin, OpHashJoin, OpMergeJoin, OpIndexNestedLoopJoin}

type implJoinRule struct{ catalog *RelMemoCatalog }

func (implJoinRule) Name() string     { return "impl-join" }
func (implJoinRule) Phase() RulePhase { return ImplementPhase }
func (implJoinRule) Priority() int    { return 80 }
func (implJoinRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	return expr.Op == OpLogicalJoin && len(expr.Children) == 2
}
func (r implJoinRule) Apply(call *RuleCall) error {
	expr := call.Expr()
	for _, op := range implJoinOps {
		if _, _, err := call.Yield(Expression{Op: op, Private: expr.Private, Children: expr.Children}); err != nil {
			return err
		}
	}
	return nil
}

type implSemiAntiJoinRule struct{}

func (implSemiAntiJoinRule) Name() string     { return "impl-semi-anti-join" }
func (implSemiAntiJoinRule) Phase() RulePhase { return ImplementPhase }
func (implSemiAntiJoinRule) Priority() int    { return 80 }
func (implSemiAntiJoinRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	return (expr.Op == OpLogicalSemiJoin || expr.Op == OpLogicalAntiJoin) && len(expr.Children) == 2
}
func (implSemiAntiJoinRule) Apply(call *RuleCall) error {
	expr := call.Expr()
	if expr.Op == OpLogicalSemiJoin {
		expr.Op = OpSemiHashJoin
	} else {
		expr.Op = OpAntiHashJoin
	}
	_, _, err := call.Yield(expr)
	return err
}

type implAggregateRule struct{ catalog *RelMemoCatalog }

func (implAggregateRule) Name() string     { return "impl-aggregate" }
func (implAggregateRule) Phase() RulePhase { return ImplementPhase }
func (implAggregateRule) Priority() int    { return 85 }
func (implAggregateRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	return expr.Op == OpLogicalAggregate && len(expr.Children) == 1
}
func (r implAggregateRule) Apply(call *RuleCall) error {
	expr := call.Expr()
	if meta, ok := r.catalog.Get(expr.Private); ok {
		if meta.IsPartial {
			expr.Op = OpPartialAggregate
			_, _, err := call.Yield(expr)
			return err
		}
		if meta.IsFinal {
			expr.Op = OpFinalAggregate
			_, _, err := call.Yield(expr)
			return err
		}
		if meta.IsSinglePhase {
			expr.Op = OpSinglePhaseAggregate
			_, _, err := call.Yield(expr)
			return err
		}
	}
	if _, _, err := call.Yield(Expression{Op: OpSinglePhaseAggregate, Private: expr.Private, Children: expr.Children}); err != nil {
		return err
	}
	_, _, err := call.Yield(Expression{Op: OpFinalAggregate, Private: expr.Private, Children: expr.Children})
	return err
}

type implSortTopKLimitRule struct{}

func (implSortTopKLimitRule) Name() string     { return "impl-sort-topk-limit" }
func (implSortTopKLimitRule) Phase() RulePhase { return ImplementPhase }
func (implSortTopKLimitRule) Priority() int    { return 85 }
func (implSortTopKLimitRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	return expr.Op == OpLogicalSort || expr.Op == OpLogicalTopN || expr.Op == OpLogicalLimit
}
func (implSortTopKLimitRule) Apply(call *RuleCall) error {
	expr := call.Expr()
	switch expr.Op {
	case OpLogicalSort:
		expr.Op = OpSort
	case OpLogicalTopN:
		expr.Op = OpTopK
	case OpLogicalLimit:
		expr.Op = OpLimit
	}
	_, _, err := call.Yield(expr)
	return err
}

type implUnionEmptyRule struct{}

func (implUnionEmptyRule) Name() string     { return "impl-union-empty" }
func (implUnionEmptyRule) Phase() RulePhase { return ImplementPhase }
func (implUnionEmptyRule) Priority() int    { return 95 }
func (implUnionEmptyRule) Match(_ *Memo, _ GroupID, _ ExprID, expr Expression) bool {
	return expr.Op == OpLogicalUnionAll || expr.Op == OpLogicalEmpty || expr.Op == OpLogicalValues
}
func (implUnionEmptyRule) Apply(call *RuleCall) error {
	expr := call.Expr()
	switch expr.Op {
	case OpLogicalUnionAll:
		expr.Op = OpUnionAll
	case OpLogicalEmpty:
		expr.Op = OpEmpty
	case OpLogicalValues:
		expr.Op = OpValues
	}
	_, _, err := call.Yield(expr)
	return err
}
