package planner

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"unsafe"
)

var (
	// ErrNoPlan reports that no physical expression and enforcer chain can
	// satisfy the requested properties under the active objective.
	ErrNoPlan = errors.New("planner: no physical plan satisfies the required properties")
	// ErrInvalidCost reports a model that returned NaN, infinity, or a negative
	// cost component.
	ErrInvalidCost = errors.New("planner: model returned an invalid cost")
	// ErrInvalidObjective reports negative, NaN, or infinite weights or memory.
	ErrInvalidObjective = errors.New("planner: invalid cost objective")
)

// Enforcer is one physical glue operator applied above an otherwise valid
// physical plan. Chains are applied in slice order.
type Enforcer struct {
	Op       Operator
	Private  PrivateID
	Provided PhysicalProperties
	Cost     Cost
}

type EnforcerChain []Enforcer

// Model supplies engine-specific physical semantics and costs. Returning no
// child-property alternatives makes an expression ineligible. A leaf normally
// returns one empty alternative: [][]PhysicalProperties{nil}.
type Model interface {
	IsPhysical(Expression) bool
	ChildPropertyAlternatives(*Memo, GroupID, ExprID, Expression, PhysicalProperties) ([][]PhysicalProperties, error)
	Provided(*Memo, GroupID, ExprID, Expression, []*Plan) (PhysicalProperties, error)
	LocalCost(*Memo, GroupID, ExprID, Expression, []*Plan) (Cost, error)
	Enforcers(*Memo, GroupID, PhysicalProperties, PhysicalProperties) ([]EnforcerChain, error)
}

// CostComposer is an optional Model extension for operators whose children are
// live concurrently or whose latency/resource composition is not sequential.
// Without it, the optimizer combines LocalCost and child costs with [Cost.Plus].
// ComposeCost must include local and every child cost exactly once.
type CostComposer interface {
	ComposeCost(*Memo, GroupID, ExprID, Expression, Cost, []*Plan) (Cost, error)
}

// PropertySatisfier is an optional Model extension that enables functional-
// dependency and equivalence-class aware satisfaction checks during top-down
// Cascades search.
type PropertySatisfier interface {
	Satisfies(*Memo, GroupID, PhysicalProperties, PhysicalProperties) bool
}

// Plan is one immutable winning physical tree.
type Plan struct {
	Group           GroupID
	Expr            ExprID
	Expression      Expression
	Children        []*Plan
	Provided        PhysicalProperties
	Cost            Cost
	fingerprint     planDigest
	fingerprintText string

	inlineChildren     [2]*Plan
	inlineExprChildren [2]GroupID
	inlineDistKeys     [2]ColumnID
}

func (o *Optimizer) allocPlan() *Plan {
	if o.planSlabIdx >= len(o.planSlab) {
		sz := o.planSlabSize
		if sz == 0 {
			sz = 4
		} else if sz < 64 {
			sz *= 2
		}
		o.planSlab = make([]Plan, sz)
		o.planSlabSize = sz
		o.planSlabIdx = 0
	}
	p := &o.planSlab[o.planSlabIdx]
	o.planSlabIdx++
	return p
}

func (o *Optimizer) newPlan(group GroupID, exprID ExprID, expr Expression, children []*Plan, provided PhysicalProperties, cost Cost) *Plan {
	p := o.allocPlan()
	p.Group = group
	p.Expr = exprID
	p.Cost = cost
	if len(children) <= len(p.inlineChildren) {
		copy(p.inlineChildren[:], children)
		p.Children = p.inlineChildren[:len(children)]
	} else {
		p.Children = slices.Clone(children)
	}
	p.Expression = Expression{Op: expr.Op, Private: expr.Private}
	if len(expr.Children) <= len(p.inlineExprChildren) {
		copy(p.inlineExprChildren[:], expr.Children)
		if len(expr.Children) > 0 {
			p.Expression.Children = p.inlineExprChildren[:len(expr.Children)]
		}
	} else {
		p.Expression.Children = slices.Clone(expr.Children)
	}
	p.Provided.Distribution.Kind = provided.Distribution.Kind
	p.Provided.Distribution.Partitions = provided.Distribution.Partitions
	if len(provided.Distribution.Keys) <= len(p.inlineDistKeys) {
		copy(p.inlineDistKeys[:], provided.Distribution.Keys)
		if len(provided.Distribution.Keys) > 0 {
			p.Provided.Distribution.Keys = p.inlineDistKeys[:len(provided.Distribution.Keys)]
		}
	} else {
		p.Provided.Distribution.Keys = slices.Clone(provided.Distribution.Keys)
	}
	if len(provided.Ordering) > 0 {
		p.Provided.Ordering = slices.Clone(provided.Ordering)
	}
	p.fingerprint = p.digest()
	return p
}

type planDigest struct {
	high uint64
	low  uint64
}

func (p *Plan) formatFingerprint() string {
	var text [32]byte
	encodeHex64(text[:16], p.fingerprint.high)
	encodeHex64(text[16:], p.fingerprint.low)
	return string(text[:])
}

// Fingerprint is a stable structural tie-breaker and diagnostic identity.
func (p *Plan) Fingerprint() string {
	if p == nil {
		return ""
	}
	if p.fingerprintText != "" {
		return p.fingerprintText
	}
	return p.formatFingerprint()
}

// String renders a compact, deterministic physical tree.
func (p *Plan) String() string {
	if p == nil {
		return "<nil>"
	}
	var b strings.Builder
	p.appendText(&b, 0)
	return b.String()
}

func (p *Plan) appendText(b *strings.Builder, depth int) {
	b.WriteString(strings.Repeat("  ", depth))
	b.WriteString(p.Expression.Op.String())
	if p.Expression.Private != 0 {
		fmt.Fprintf(b, " private=%d", p.Expression.Private)
	}
	fmt.Fprintf(b, " [%s] score-cost={startup=%.3f cpu=%.3f io=%.3f net=%.3f memory=%.0f}",
		p.Provided.String(), p.Cost.Startup, p.Cost.CPU, p.Cost.IO, p.Cost.Network, p.Cost.Memory)
	for _, child := range p.Children {
		b.WriteByte('\n')
		child.appendText(b, depth+1)
	}
}

// Optimizer performs one bounded rule exploration followed by top-down
// property-aware dynamic programming.
type Optimizer struct {
	Memo      *Memo
	Rules     []Rule
	Model     Model
	Objective Objective

	cacheSlots      []cacheSlot
	cacheGen        uint32
	cacheCount      int
	cacheEntries    []bestEntry
	cacheKeyArena   []ColumnID
	cacheOrdArena   []OrderingColumn
	activeSlots     []activeSlot
	activeGen       uint32
	activeCount     int
	activeInTable   bool
	activeEntries   []activeEntry
	childAltScratch []childAltScratch
	enfScratch      enforcerScratch
	planSlab        []Plan
	planSlabIdx     int
	planSlabSize    int
	childScratch    []*Plan
	plans           uint32
	ctx             context.Context
	stats           OptimizerStatistics
	depth           uint32
	composer        CostComposer
	satisfier       PropertySatisfier
	dpm             *DistributedPlanModel
	// exploredMemo makes rule exploration a one-time transition while allowing
	// this optimizer to search the sealed memo for multiple root requirements.
	exploredMemo  *Memo
	searchPayload uint64
}

// OptimizerStatistics makes planning work and space directly benchmarkable.
// It contains no wall-clock timing; callers can time Optimize without making a
// deterministic planner depend on a clock.
type OptimizerStatistics struct {
	Memo                 MemoStatistics
	PhysicalAlternatives uint32
	PropertyStates       uint32
	PropertyCacheHits    uint32
	PropertyCacheEntries uint32
	EnforcerPlans        uint32
	EnforcerSteps        uint32
	PlanNodes            uint32
	SearchPayloadBytes   uint64
	MemoryRejected       uint32
	PrunedBranches       uint32
	PeakSearchDepth      uint32
}

// Statistics returns the completed or most recent optimization counters.
func (o *Optimizer) Statistics() OptimizerStatistics {
	if o == nil {
		return OptimizerStatistics{}
	}
	return o.stats
}

type cacheSlot struct {
	hash  uint64
	group GroupID
	index uint32
	gen   uint32
}

type bestKey struct {
	group GroupID
	hash  uint64
}

type bestEntry struct {
	required    PhysicalProperties
	plan        *Plan
	prunedBound float64
	next        uint32
}

type activeSlot struct {
	key  bestKey
	head uint32
	gen  uint32
}

type activeEntry struct {
	key      bestKey
	required PhysicalProperties
	next     uint32
}

const (
	noPropertyEntry      = ^uint32(0)
	activeStackThreshold = 16
)

// Optimize explores rules, then returns the cheapest plan satisfying required.
func (o *Optimizer) Optimize(ctx context.Context, root GroupID, required PhysicalProperties) (*Plan, error) {
	if o == nil || o.Memo == nil || o.Model == nil || int(root) >= o.Memo.GroupCount() {
		return nil, ErrInvalidMemo
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := required.Validate(); err != nil {
		return nil, err
	}
	o.stats = OptimizerStatistics{}
	o.plans = 0
	o.searchPayload = 0
	defer func() {
		o.stats.Memo = o.Memo.Statistics()
		o.stats.PhysicalAlternatives = o.plans
		o.stats.SearchPayloadBytes = o.searchPayload
	}()
	if o.exploredMemo != nil && o.exploredMemo != o.Memo {
		return nil, fmt.Errorf("%w: optimizer cannot change memos after exploration", ErrInvalidMemo)
	}
	if o.exploredMemo == nil {
		switch o.Memo.state {
		case memoBuilding:
			if err := o.Memo.Explore(ctx, o.Rules); err != nil {
				return nil, err
			}
		case memoSealed:
			if len(o.Rules) != 0 {
				return nil, fmt.Errorf("%w: cannot apply rules to an already explored memo", ErrMemoSealed)
			}
		default:
			return nil, fmt.Errorf("%w: memo is already being explored", ErrInvalidMemo)
		}
		o.exploredMemo = o.Memo
	}
	o.ctx = ctx
	o.Objective = o.Objective.withDefaults()
	if !o.Objective.valid() {
		return nil, ErrInvalidObjective
	}
	o.cacheGen++
	if o.cacheGen == 0 {
		clear(o.cacheSlots)
		o.cacheGen = 1
	}
	o.cacheCount = 0
	if len(o.cacheSlots) == 0 {
		o.growCache(max(32, nextIndexPow2(o.Memo.GroupCount()*2)))
	}
	clear(o.cacheEntries)
	o.cacheEntries = o.cacheEntries[:0]
	o.cacheKeyArena = o.cacheKeyArena[:0]
	o.cacheOrdArena = o.cacheOrdArena[:0]
	o.activeGen++
	if o.activeGen == 0 {
		clear(o.activeSlots)
		o.activeGen = 1
	}
	o.activeCount = 0
	o.activeInTable = false
	clear(o.activeEntries)
	o.activeEntries = o.activeEntries[:0]
	o.planSlab = nil
	o.planSlabIdx = 0
	o.planSlabSize = 0
	clear(o.childScratch)
	o.childScratch = o.childScratch[:0]
	o.composer, _ = o.Model.(CostComposer)
	o.satisfier, _ = o.Model.(PropertySatisfier)
	o.dpm, _ = o.Model.(*DistributedPlanModel)
	o.depth = 0
	plan, err := o.optimizeGroup(root, required, math.Inf(1))
	if err != nil {
		return nil, err
	}
	if plan != nil && plan.fingerprintText == "" {
		plan.fingerprintText = plan.formatFingerprint()
	}
	return plan, nil
}

var errBranchPruned = errors.New("planner: branch pruned by cost upper bound")

func (o *Optimizer) satisfiesProperties(group GroupID, provided, required PhysicalProperties) bool {
	if o.satisfier != nil {
		return o.satisfier.Satisfies(o.Memo, group, provided, required)
	}
	return provided.Satisfies(required)
}

func (o *Optimizer) optimizeGroup(group GroupID, required PhysicalProperties, upperBound float64) (*Plan, error) {
	if o.depth >= o.Memo.limits.MaxSearchDepth {
		return nil, fmt.Errorf("%w: search depth reached %d", ErrSearchBudget, o.Memo.limits.MaxSearchDepth)
	}
	o.depth++
	o.stats.PeakSearchDepth = max(o.stats.PeakSearchDepth, o.depth)
	plan, err := o.optimizeGroupBody(group, required, upperBound)
	o.depth--
	return plan, err
}

func (o *Optimizer) lookupCache(key bestKey) (uint32, bool) {
	if len(o.cacheSlots) == 0 {
		return noPropertyEntry, false
	}
	mask := uint64(len(o.cacheSlots) - 1)
	for pos := key.hash & mask; ; pos = (pos + 1) & mask {
		slot := o.cacheSlots[pos]
		if slot.gen != o.cacheGen {
			return noPropertyEntry, false
		}
		if slot.hash == key.hash && slot.group == key.group {
			return slot.index, true
		}
	}
}

func (o *Optimizer) setCacheHead(key bestKey, index uint32) {
	if len(o.cacheSlots) == 0 {
		o.growCache(32)
	} else if (o.cacheCount+1)*10 > len(o.cacheSlots)*7 {
		o.growCache(len(o.cacheSlots) * 2)
	}
	mask := uint64(len(o.cacheSlots) - 1)
	for pos := key.hash & mask; ; pos = (pos + 1) & mask {
		slot := &o.cacheSlots[pos]
		if slot.gen != o.cacheGen {
			*slot = cacheSlot{hash: key.hash, group: key.group, index: index, gen: o.cacheGen}
			o.cacheCount++
			return
		}
		if slot.hash == key.hash && slot.group == key.group {
			slot.index = index
			return
		}
	}
}

func (o *Optimizer) growCache(size int) {
	old := o.cacheSlots
	next := make([]cacheSlot, size)
	gen := o.cacheGen
	if gen == 0 {
		gen = 1
		o.cacheGen = 1
	}
	mask := uint64(size - 1)
	for _, slot := range old {
		if slot.gen != gen {
			continue
		}
		pos := slot.hash & mask
		for next[pos].gen == gen {
			pos = (pos + 1) & mask
		}
		next[pos] = slot
	}
	o.cacheSlots = next
}

func (o *Optimizer) lookupActive(key bestKey) (uint32, bool) {
	if len(o.activeSlots) == 0 {
		return noPropertyEntry, false
	}
	mask := uint64(len(o.activeSlots) - 1)
	for pos := key.hash & mask; ; pos = (pos + 1) & mask {
		slot := o.activeSlots[pos]
		if slot.gen != o.activeGen {
			return noPropertyEntry, false
		}
		if slot.key == key {
			return slot.head, true
		}
	}
}

func (o *Optimizer) setActiveHead(key bestKey, head uint32) {
	if len(o.activeSlots) == 0 {
		o.growActiveTable(activeStackThreshold * 2)
	} else if (o.activeCount+1)*10 > len(o.activeSlots)*7 {
		o.growActiveTable(len(o.activeSlots) * 2)
	}
	mask := uint64(len(o.activeSlots) - 1)
	for pos := key.hash & mask; ; pos = (pos + 1) & mask {
		slot := &o.activeSlots[pos]
		if slot.gen != o.activeGen {
			*slot = activeSlot{key: key, head: head, gen: o.activeGen}
			o.activeCount++
			return
		}
		if slot.key == key {
			slot.head = head
			return
		}
	}
}

func (o *Optimizer) growActiveTable(size int) {
	old := o.activeSlots
	next := make([]activeSlot, size)
	gen := o.activeGen
	if gen == 0 {
		gen = 1
		o.activeGen = 1
	}
	mask := uint64(size - 1)
	for _, slot := range old {
		if slot.gen != gen {
			continue
		}
		pos := slot.key.hash & mask
		for next[pos].gen == gen {
			pos = (pos + 1) & mask
		}
		next[pos] = slot
	}
	o.activeSlots = next
}

func (o *Optimizer) pushActive(key bestKey, required PhysicalProperties) uint32 {
	activeIndex := uint32(len(o.activeEntries))
	if !o.activeInTable && len(o.activeEntries) < activeStackThreshold {
		o.activeEntries = append(o.activeEntries, activeEntry{
			key: key, required: required, next: noPropertyEntry,
		})
		return activeIndex
	}
	if !o.activeInTable {
		o.activeGen++
		if o.activeGen == 0 {
			clear(o.activeSlots)
			o.activeGen = 1
		}
		o.activeCount = 0
		if len(o.activeSlots) < activeStackThreshold*2 {
			o.growActiveTable(activeStackThreshold * 2)
		}
		for i := range o.activeEntries {
			e := &o.activeEntries[i]
			if head, exists := o.lookupActive(e.key); exists {
				e.next = head
			} else {
				e.next = noPropertyEntry
			}
			o.setActiveHead(e.key, uint32(i))
		}
		o.activeInTable = true
	}
	activeNext := noPropertyEntry
	if head, exists := o.lookupActive(key); exists {
		activeNext = head
	}
	o.activeEntries = append(o.activeEntries, activeEntry{
		key: key, required: required, next: activeNext,
	})
	o.setActiveHead(key, activeIndex)
	return activeIndex
}

func (o *Optimizer) popActive(activeIndex uint32, key bestKey) {
	if o.activeInTable {
		entry := o.activeEntries[activeIndex]
		o.setActiveHead(key, entry.next)
	}
	o.activeEntries[activeIndex] = activeEntry{}
	o.activeEntries = o.activeEntries[:activeIndex]
	if o.activeInTable && len(o.activeEntries) == 0 {
		o.activeInTable = false
	}
}

func (o *Optimizer) optimizeGroupBody(group GroupID, required PhysicalProperties, upperBound float64) (*Plan, error) {
	if err := o.ctx.Err(); err != nil {
		return nil, err
	}
	key := bestKey{group: group, hash: required.hash(o.Memo.indexSalt)}
	for index, exists := o.lookupCache(key); exists; {
		entry := &o.cacheEntries[index]
		if entry.required.Equal(required) {
			if entry.plan != nil {
				o.stats.PropertyCacheHits++
				return entry.plan, nil
			}
			// Permanent failure (searched at +Inf) or previously pruned at a
			// higher-or-equal upper bound.
			if math.IsInf(entry.prunedBound, 1) {
				o.stats.PropertyCacheHits++
				return nil, noPlanFor(group, required)
			}
			if upperBound <= entry.prunedBound {
				o.stats.PropertyCacheHits++
				o.stats.PrunedBranches++
				return nil, errBranchPruned
			}
			// Need to re-explore with a looser upper bound.
			break
		}
		if entry.next == noPropertyEntry {
			break
		}
		index = entry.next
	}
	if !o.activeInTable {
		for i := range o.activeEntries {
			active := &o.activeEntries[i]
			if active.key.hash == key.hash && active.key.group == key.group && active.required.Equal(required) {
				return nil, fmt.Errorf("%w: cyclic dependency at group %d requiring %s", ErrInvalidMemo, group, required.String())
			}
		}
	} else {
		for index, exists := o.lookupActive(key); exists && index != noPropertyEntry; {
			active := &o.activeEntries[index]
			if active.required.Equal(required) {
				return nil, fmt.Errorf("%w: cyclic dependency at group %d requiring %s", ErrInvalidMemo, group, required.String())
			}
			index = active.next
		}
	}
	if o.stats.PropertyStates >= o.Memo.limits.MaxPropertyStates {
		return nil, fmt.Errorf("%w: property states reached %d", ErrSearchBudget, o.Memo.limits.MaxPropertyStates)
	}
	statePayload, ok := propertyStatePayloadBytes(required)
	if !ok {
		return nil, fmt.Errorf("%w: property-state payload overflow", ErrSearchBudget)
	}
	if err := o.reserveSearchPayload(statePayload); err != nil {
		return nil, err
	}
	o.stats.PropertyStates++
	activeIndex := o.pushActive(key, required)
	best, err := o.searchGroup(group, required, upperBound, key)
	o.popActive(activeIndex, key)
	return best, err
}

func (o *Optimizer) searchGroup(group GroupID, required PhysicalProperties, upperBound float64, key bestKey) (*Plan, error) {

	var best *Plan
	localBound := upperBound
	anyPruned := false
	// Additive monotonic cost composition (Cost.Plus with non-negative weights)
	// guarantees that sum of child scores is a sound lower bound on total score.
	canPrune := o.composer == nil
	for id := o.Memo.groups[group].firstExpression; id != NoExpr; id = o.Memo.expressions[id].next {
		record := o.Memo.expression(id)
		if !o.Model.IsPhysical(record.expr) {
			continue
		}
		var alternatives [][]PhysicalProperties
		var err error
		if o.dpm != nil {
			d := int(o.depth)
			for len(o.childAltScratch) <= d {
				o.childAltScratch = append(o.childAltScratch, childAltScratch{})
			}
			alternatives, err = o.dpm.childPropertyAlternativesInto(o.Memo, group, id, record.expr, required, &o.childAltScratch[d])
		} else {
			alternatives, err = o.Model.ChildPropertyAlternatives(o.Memo, group, id, record.expr, required)
		}
		if err != nil {
			return nil, fmt.Errorf("planner: child properties for %s: %w", record.expr.Op, err)
		}
		for _, childRequired := range alternatives {
			if o.plans >= o.Memo.limits.MaxPlans {
				return nil, fmt.Errorf("%w: physical alternatives reached %d", ErrSearchBudget, o.Memo.limits.MaxPlans)
			}
			o.plans++
			if o.plans&63 == 0 {
				if err := o.ctx.Err(); err != nil {
					return nil, err
				}
			}
			if len(childRequired) != len(record.expr.Children) {
				return nil, fmt.Errorf("%w: %s has %d children but model returned %d requirements",
					ErrInvalidMemo, record.expr.Op, len(record.expr.Children), len(childRequired))
			}
			for _, properties := range childRequired {
				if err := properties.Validate(); err != nil {
					return nil, fmt.Errorf("planner: child requirement for %s: %w", record.expr.Op, err)
				}
			}
			childWorkspace, ok := addMemoRun(0, len(record.expr.Children), unsafe.Sizeof((*Plan)(nil)))
			if !ok {
				return nil, fmt.Errorf("%w: child-plan workspace overflow", ErrSearchBudget)
			}
			if err := o.reserveSearchPayload(childWorkspace); err != nil {
				return nil, err
			}
			childBase := len(o.childScratch)
			var children []*Plan
			if nChildren := len(record.expr.Children); nChildren > 0 {
				o.childScratch = slices.Grow(o.childScratch, nChildren)[:childBase+nChildren]
				children = o.childScratch[childBase : childBase+nChildren]
			}
			eligible := true
			accumCost := Cost{}
			for i, childGroup := range record.expr.Children {
				childBound := math.Inf(1)
				if canPrune && !math.IsInf(localBound, 1) {
					// Keep a small epsilon above exact localBound so exact ties
					// still reach deterministic fingerprint/structure tie-breaking.
					accumNonMem := o.nonMemoryScore(accumCost)
					rem := localBound - accumNonMem
					if rem < 0 {
						eligible = false
						anyPruned = true
						o.stats.PrunedBranches++
						break
					}
					childBound = rem + math.Max(1e-9, math.Abs(localBound)*1e-12)
				}
				child, childErr := o.optimizeGroup(childGroup, childRequired[i], childBound)
				if childErr != nil {
					if errors.Is(childErr, errBranchPruned) {
						eligible = false
						anyPruned = true
						break
					}
					if errors.Is(childErr, ErrNoPlan) {
						eligible = false
						break
					}
					clear(o.childScratch[childBase:])
					o.childScratch = o.childScratch[:childBase]
					return nil, childErr
				}
				// Re-slice in case recursive optimizeGroup grew o.childScratch backing array.
				children = o.childScratch[childBase : childBase+len(record.expr.Children)]
				children[i] = child
				accumCost = accumCost.Plus(child.Cost)
				if canPrune && !math.IsInf(localBound, 1) {
					if o.Objective.scoreNormalized(accumCost) > localBound+math.Max(1e-9, math.Abs(localBound)*1e-12) {
						eligible = false
						anyPruned = true
						o.stats.PrunedBranches++
						break
					}
				}
			}
			if !eligible {
				clear(o.childScratch[childBase:])
				o.childScratch = o.childScratch[:childBase]
				continue
			}
			candidate, pruned, err := o.buildCandidate(group, id, record.expr, children, required, best, localBound, canPrune)
			clear(o.childScratch[childBase:])
			o.childScratch = o.childScratch[:childBase]
			if err != nil {
				return nil, err
			}
			if pruned {
				anyPruned = true
			}
			if candidate == nil {
				continue
			}
			if betterPlan(candidate, best, o.Objective) {
				best = candidate
				if canPrune {
					score := o.Objective.scoreNormalized(best.Cost)
					if score < localBound {
						localBound = score
					}
				}
			}
		}
	}
	if best == nil {
		if anyPruned && !math.IsInf(upperBound, 1) {
			o.upsertCacheEntry(key, required, nil, upperBound)
			return nil, errBranchPruned
		}
		o.upsertCacheEntry(key, required, nil, math.Inf(1))
		return nil, noPlanFor(group, required)
	}
	o.upsertCacheEntry(key, required, best, math.Inf(1))
	return best, nil
}

func (o *Optimizer) nonMemoryScore(cost Cost) float64 {
	return cost.Startup*o.Objective.StartupWeight +
		cost.CPU*o.Objective.CPUWeight +
		cost.IO*o.Objective.IOWeight +
		cost.Network*o.Objective.NetworkWeight
}

func (o *Optimizer) upsertCacheEntry(key bestKey, required PhysicalProperties, plan *Plan, prunedBound float64) {
	head, exists := o.lookupCache(key)
	for index := head; exists; {
		entry := &o.cacheEntries[index]
		if entry.required.Equal(required) {
			if plan != nil {
				entry.plan = plan
				entry.prunedBound = math.Inf(1)
			} else if prunedBound > entry.prunedBound {
				entry.prunedBound = prunedBound
			}
			return
		}
		if entry.next == noPropertyEntry {
			break
		}
		index = entry.next
	}
	next := noPropertyEntry
	if exists {
		next = head
	}
	reqCopy := required
	if len(required.Distribution.Keys) > 0 {
		base := len(o.cacheKeyArena)
		o.cacheKeyArena = append(o.cacheKeyArena, required.Distribution.Keys...)
		reqCopy.Distribution.Keys = o.cacheKeyArena[base : base+len(required.Distribution.Keys) : base+len(required.Distribution.Keys)]
	} else {
		reqCopy.Distribution.Keys = nil
	}
	if len(required.Ordering) > 0 {
		base := len(o.cacheOrdArena)
		o.cacheOrdArena = append(o.cacheOrdArena, required.Ordering...)
		reqCopy.Ordering = o.cacheOrdArena[base : base+len(required.Ordering) : base+len(required.Ordering)]
	} else {
		reqCopy.Ordering = nil
	}
	index := uint32(len(o.cacheEntries))
	o.cacheEntries = append(o.cacheEntries, bestEntry{
		required: reqCopy, plan: plan, prunedBound: prunedBound, next: next,
	})
	o.setCacheHead(key, index)
	o.stats.PropertyCacheEntries++
}

func noPlanFor(group GroupID, required PhysicalProperties) error {
	return fmt.Errorf("%w: group %d requires %s", ErrNoPlan, group, required.String())
}

func (o *Optimizer) buildCandidate(
	group GroupID,
	id ExprID,
	expr Expression,
	children []*Plan,
	required PhysicalProperties,
	best *Plan,
	localBound float64,
	canPrune bool,
) (*Plan, bool, error) {
	provided, err := o.Model.Provided(o.Memo, group, id, expr, children)
	if err != nil {
		return nil, false, fmt.Errorf("planner: properties for %s: %w", expr.Op, err)
	}
	if err := provided.validateProvided(); err != nil {
		return nil, false, fmt.Errorf("planner: properties for %s: %w", expr.Op, err)
	}
	local, err := o.Model.LocalCost(o.Memo, group, id, expr, children)
	if err != nil {
		return nil, false, fmt.Errorf("planner: cost for %s: %w", expr.Op, err)
	}
	if !local.valid() {
		return nil, false, fmt.Errorf("%w: %s returned %+v", ErrInvalidCost, expr.Op, local)
	}
	cost := local
	if o.composer != nil {
		cost, err = o.composer.ComposeCost(o.Memo, group, id, expr, local, children)
		if err != nil {
			return nil, false, fmt.Errorf("planner: compose cost for %s: %w", expr.Op, err)
		}
	} else {
		for _, child := range children {
			cost = cost.Plus(child.Cost)
		}
	}
	if !cost.valid() {
		return nil, false, fmt.Errorf("%w: composed %s returned %+v", ErrInvalidCost, expr.Op, cost)
	}

	boundLimit := math.Inf(1)
	if canPrune && !math.IsInf(localBound, 1) {
		boundLimit = localBound + math.Max(1e-9, math.Abs(localBound)*1e-12)
	}

	// Check feasibility, branch-and-bound pruning, and dominance BEFORE
	// allocating &Plan{}, cloning Expression/Children/Provided, or computing
	// the plan fingerprint.
	if o.satisfiesProperties(group, provided, required) {
		if !o.Objective.feasible(cost) {
			o.stats.MemoryRejected++
			return nil, false, nil
		}
		if canPrune && !math.IsInf(localBound, 1) && o.Objective.scoreNormalized(cost) > boundLimit {
			o.stats.PrunedBranches++
			return nil, true, nil
		}
		if best != nil && costStrictlyWorse(cost, best.Cost, o.Objective) {
			return nil, false, nil
		}
		if err := o.reservePlanNode(planPayloadBytes(len(expr.Children), len(children), provided)); err != nil {
			return nil, false, err
		}
		base := o.newPlan(group, id, expr, children, provided, cost)
		return base, false, nil
	}

	// Enforcers compose monotonically via Cost.Plus; if base already exceeds
	// MaxMemory, localBound, or best, no enforcer chain can win.
	if !o.Objective.feasible(cost) {
		o.stats.MemoryRejected++
		return nil, false, nil
	}
	if canPrune && !math.IsInf(localBound, 1) && o.Objective.scoreNormalized(cost) > boundLimit {
		o.stats.PrunedBranches++
		return nil, true, nil
	}
	if best != nil && costStrictlyWorse(cost, best.Cost, o.Objective) {
		return nil, false, nil
	}

	var chains []EnforcerChain
	if o.dpm != nil {
		chains, err = o.dpm.enforcersInto(o.Memo, group, provided, required, &o.enfScratch)
	} else {
		chains, err = o.Model.Enforcers(o.Memo, group, provided, required)
	}
	if err != nil {
		return nil, false, fmt.Errorf("planner: enforcers for group %d: %w", group, err)
	}
	if len(chains) == 0 {
		return nil, false, nil
	}

	var base *Plan
	var chainBest *Plan
	effectiveBest := best
	pruned := false
	for _, chain := range chains {
		if o.stats.EnforcerPlans >= o.Memo.limits.MaxPlans {
			return nil, false, fmt.Errorf("%w: enforcer alternatives reached %d", ErrSearchBudget, o.Memo.limits.MaxPlans)
		}
		o.stats.EnforcerPlans++
		if o.stats.EnforcerPlans&63 == 0 {
			if err := o.ctx.Err(); err != nil {
				return nil, false, err
			}
		}
		composedCost := cost
		finalProvided := provided
		for _, step := range chain {
			if o.stats.EnforcerSteps >= o.Memo.limits.MaxEnforcerSteps {
				return nil, false, fmt.Errorf("%w: enforcer steps reached %d", ErrSearchBudget, o.Memo.limits.MaxEnforcerSteps)
			}
			o.stats.EnforcerSteps++
			if o.stats.EnforcerSteps&63 == 0 {
				if err := o.ctx.Err(); err != nil {
					return nil, false, err
				}
			}
			if step.Op == OpInvalid || !step.Cost.valid() {
				return nil, false, fmt.Errorf("%w: invalid enforcer for group %d", ErrInvalidCost, group)
			}
			if err := step.Provided.validateProvided(); err != nil {
				return nil, false, fmt.Errorf("planner: enforcer properties for group %d: %w", group, err)
			}
			composedCost = composedCost.Plus(step.Cost)
			if !composedCost.valid() {
				return nil, false, fmt.Errorf("%w: enforcer %s produced %+v", ErrInvalidCost, step.Op, composedCost)
			}
			finalProvided = step.Provided
		}
		if !o.Objective.feasible(composedCost) {
			o.stats.MemoryRejected++
			continue
		}
		if !o.satisfiesProperties(group, finalProvided, required) {
			continue
		}
		if canPrune && !math.IsInf(localBound, 1) && o.Objective.scoreNormalized(composedCost) > boundLimit {
			pruned = true
			o.stats.PrunedBranches++
			continue
		}
		if effectiveBest != nil && costStrictlyWorse(composedCost, effectiveBest.Cost, o.Objective) {
			continue
		}
		if base == nil {
			if err := o.reservePlanNode(planPayloadBytes(len(expr.Children), len(children), provided)); err != nil {
				return nil, false, err
			}
			base = o.newPlan(group, id, expr, children, provided, cost)
		}
		candidate := base
		stepCost := cost
		for _, step := range chain {
			if err := o.reservePlanNode(planPayloadBytes(1, 1, step.Provided)); err != nil {
				return nil, false, err
			}
			stepCost = stepCost.Plus(step.Cost)
			var childOne [1]*Plan
			childOne[0] = candidate
			var groupOne [1]GroupID
			groupOne[0] = group
			enforcerExpr := Expression{Op: step.Op, Private: step.Private, Children: groupOne[:]}
			candidate = o.newPlan(group, NoExpr, enforcerExpr, childOne[:], step.Provided, stepCost)
		}
		if betterPlan(candidate, chainBest, o.Objective) {
			chainBest = candidate
			if betterPlan(chainBest, effectiveBest, o.Objective) {
				effectiveBest = chainBest
				if canPrune {
					score := o.Objective.scoreNormalized(effectiveBest.Cost)
					if score < localBound {
						localBound = score
						boundLimit = localBound + math.Max(1e-9, math.Abs(localBound)*1e-12)
					}
				}
			}
		}
	}
	return chainBest, pruned, nil
}

func costStrictlyWorse(candidate, current Cost, objective Objective) bool {
	a, b := objective.scoreNormalized(candidate), objective.scoreNormalized(current)
	if a != b {
		return a > b
	}
	if candidate.Network != current.Network {
		return candidate.Network > current.Network
	}
	if candidate.IO != current.IO {
		return candidate.IO > current.IO
	}
	if candidate.CPU != current.CPU {
		return candidate.CPU > current.CPU
	}
	if candidate.Startup != current.Startup {
		return candidate.Startup > current.Startup
	}
	return candidate.Memory > current.Memory
}

func betterPlan(candidate, current *Plan, objective Objective) bool {
	if candidate == nil {
		return false
	}
	if current == nil {
		return true
	}
	a, b := objective.Score(candidate.Cost), objective.Score(current.Cost)
	if a != b {
		return a < b
	}
	// Stable dimension comparisons avoid a platform-dependent winner if two
	// weighted sums round to the same float.
	if candidate.Cost.Network != current.Cost.Network {
		return candidate.Cost.Network < current.Cost.Network
	}
	if candidate.Cost.IO != current.Cost.IO {
		return candidate.Cost.IO < current.Cost.IO
	}
	if candidate.Cost.CPU != current.Cost.CPU {
		return candidate.Cost.CPU < current.Cost.CPU
	}
	if candidate.Cost.Startup != current.Cost.Startup {
		return candidate.Cost.Startup < current.Cost.Startup
	}
	if candidate.Cost.Memory != current.Cost.Memory {
		return candidate.Cost.Memory < current.Cost.Memory
	}
	if candidate.fingerprint.high != current.fingerprint.high {
		return candidate.fingerprint.high < current.fingerprint.high
	}
	if candidate.fingerprint.low != current.fingerprint.low {
		return candidate.fingerprint.low < current.fingerprint.low
	}
	// The digest only accelerates the common path. Exact structure remains the
	// authority, so even a constructed 128-bit collision cannot make the winner
	// depend on rule or enforcer registration order.
	return comparePlanStructure(candidate, current) < 0
}

func (o *Optimizer) reserveSearchPayload(bytes uint64) error {
	if bytes > o.Memo.limits.MaxSearchPayloadBytes ||
		o.searchPayload > o.Memo.limits.MaxSearchPayloadBytes-bytes {
		return fmt.Errorf("%w: search payload exceeds %d bytes", ErrSearchBudget, o.Memo.limits.MaxSearchPayloadBytes)
	}
	o.searchPayload += bytes
	return nil
}

func (o *Optimizer) reservePlanNode(bytes uint64, ok bool) error {
	if !ok {
		return fmt.Errorf("%w: physical-plan payload overflow", ErrSearchBudget)
	}
	if err := o.reserveSearchPayload(bytes); err != nil {
		return err
	}
	o.stats.PlanNodes++
	return nil
}

func propertyStatePayloadBytes(required PhysicalProperties) (uint64, bool) {
	// One active property and one completed cache entry can coexist while a
	// recursive state unwinds. Charge both records and both owned runs.
	total := uint64(unsafe.Sizeof(activeEntry{})) + uint64(unsafe.Sizeof(bestEntry{}))
	var ok bool
	if total, ok = addMemoRun(total, len(required.Distribution.Keys), unsafe.Sizeof(ColumnID(0))); !ok {
		return 0, false
	}
	if total, ok = addMemoRun(total, len(required.Distribution.Keys), unsafe.Sizeof(ColumnID(0))); !ok {
		return 0, false
	}
	if total, ok = addMemoRun(total, len(required.Ordering), unsafe.Sizeof(OrderingColumn{})); !ok {
		return 0, false
	}
	return addMemoRun(total, len(required.Ordering), unsafe.Sizeof(OrderingColumn{}))
}

func planPayloadBytes(expressionChildren, planChildren int, provided PhysicalProperties) (uint64, bool) {
	total := uint64(unsafe.Sizeof(Plan{}))
	var ok bool
	if total, ok = addMemoRun(total, expressionChildren, unsafe.Sizeof(GroupID(0))); !ok {
		return 0, false
	}
	if total, ok = addMemoRun(total, planChildren, unsafe.Sizeof((*Plan)(nil))); !ok {
		return 0, false
	}
	if total, ok = addMemoRun(total, len(provided.Distribution.Keys), unsafe.Sizeof(ColumnID(0))); !ok {
		return 0, false
	}
	return addMemoRun(total, len(provided.Ordering), unsafe.Sizeof(OrderingColumn{}))
}

func (p *Plan) digest() planDigest {
	digest := planDigest{high: fnv64Offset, low: 0x6c62272e07bb0142}
	digest.add(uint64(p.Expression.Op))
	digest.add(uint64(p.Expression.Private))
	digest.add(uint64(p.Provided.Distribution.Kind))
	digest.add(uint64(p.Provided.Distribution.Partitions))
	digest.add(uint64(len(p.Provided.Distribution.Keys)))
	for _, key := range p.Provided.Distribution.Keys {
		digest.add(uint64(key))
	}
	digest.add(uint64(len(p.Provided.Ordering)))
	for _, term := range p.Provided.Ordering {
		digest.add(uint64(term.Column))
		digest.add(uint64(term.Direction))
		digest.add(uint64(boolByte(term.NullsFirst)))
	}
	digest.add(uint64(len(p.Children)))
	for _, child := range p.Children {
		digest.add(child.fingerprint.high)
		digest.add(child.fingerprint.low)
	}
	return digest
}

func (d *planDigest) add(value uint64) {
	for range 8 {
		d.high = hashByte(d.high, byte(value))
		d.low ^= uint64(byte(value))
		d.low *= 0x9e3779b185ebca87
		value >>= 8
	}
}

func encodeHex64(dst []byte, value uint64) {
	const digits = "0123456789abcdef"
	for i := 15; i >= 0; i-- {
		dst[i] = digits[value&0xf]
		value >>= 4
	}
}

func comparePlanStructure(a, b *Plan) int {
	if result := compareUint64(uint64(a.Expression.Op), uint64(b.Expression.Op)); result != 0 {
		return result
	}
	if result := compareUint64(uint64(a.Expression.Private), uint64(b.Expression.Private)); result != 0 {
		return result
	}
	if result := compareUint64(uint64(a.Provided.Distribution.Kind), uint64(b.Provided.Distribution.Kind)); result != 0 {
		return result
	}
	if result := compareUint64(uint64(a.Provided.Distribution.Partitions), uint64(b.Provided.Distribution.Partitions)); result != 0 {
		return result
	}
	if result := compareColumnRun(a.Provided.Distribution.Keys, b.Provided.Distribution.Keys); result != 0 {
		return result
	}
	if result := compareOrderingRun(a.Provided.Ordering, b.Provided.Ordering); result != 0 {
		return result
	}
	if result := compareUint64(uint64(len(a.Children)), uint64(len(b.Children))); result != 0 {
		return result
	}
	for i := range a.Children {
		if result := comparePlanStructure(a.Children[i], b.Children[i]); result != 0 {
			return result
		}
	}
	return 0
}

func compareColumnRun(a, b []ColumnID) int {
	for i := 0; i < min(len(a), len(b)); i++ {
		if result := compareUint64(uint64(a[i]), uint64(b[i])); result != 0 {
			return result
		}
	}
	return compareUint64(uint64(len(a)), uint64(len(b)))
}

func compareOrderingRun(a, b []OrderingColumn) int {
	for i := 0; i < min(len(a), len(b)); i++ {
		if result := compareUint64(uint64(a[i].Column), uint64(b[i].Column)); result != 0 {
			return result
		}
		if result := compareUint64(uint64(a[i].Direction), uint64(b[i].Direction)); result != 0 {
			return result
		}
		if result := compareUint64(uint64(boolByte(a[i].NullsFirst)), uint64(boolByte(b[i].NullsFirst))); result != 0 {
			return result
		}
	}
	return compareUint64(uint64(len(a)), uint64(len(b)))
}

func compareUint64(a, b uint64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

// Score reports a plan's objective score.
