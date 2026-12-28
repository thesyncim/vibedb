package planner

import (
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"math/bits"
	"reflect"
	"slices"
)

var (
	// ErrSearchBudget reports that a hard memo, rule, or plan-search bound was
	// reached. The optimizer never silently returns the best plan seen so far.
	ErrSearchBudget = errors.New("planner: search budget exceeded")
	// ErrInvalidMemo reports a malformed group or expression reference.
	ErrInvalidMemo = errors.New("planner: invalid memo")
	// ErrMemoSealed reports a mutation or second rule exploration after a memo
	// has become the immutable input to physical search.
	ErrMemoSealed = errors.New("planner: memo is sealed")
)

// Limits bound optimizer work and retained search state. Zero selects a
// conservative default; negative values are not representable.
type Limits struct {
	MaxGroups           uint32
	MaxExpressions      uint32
	MaxRuleApplications uint32
	MaxPlans            uint32
	MaxPropertyStates   uint32
	MaxEnforcerSteps    uint32
	MaxSearchDepth      uint32
	// MaxMemoPayloadBytes bounds deterministic memo-owned records and slice
	// elements. Runtime map buckets and allocator capacity are bounded
	// indirectly by the cardinality limits and reported separately where stable.
	MaxMemoPayloadBytes uint64
	// MaxSearchPayloadBytes bounds deterministic property-state and physical
	// plan records allocated during one top-down search. Runtime map buckets,
	// model-owned alternatives, and allocator slack are bounded indirectly by
	// cardinality limits and are not charged here.
	MaxSearchPayloadBytes uint64
}

func (l Limits) withDefaults() Limits {
	if l.MaxGroups == 0 {
		l.MaxGroups = 4096
	}
	if l.MaxExpressions == 0 {
		l.MaxExpressions = 32768
	}
	if l.MaxRuleApplications == 0 {
		l.MaxRuleApplications = 131072
	}
	if l.MaxPlans == 0 {
		l.MaxPlans = 65536
	}
	if l.MaxPropertyStates == 0 {
		l.MaxPropertyStates = 65536
	}
	if l.MaxEnforcerSteps == 0 {
		l.MaxEnforcerSteps = 65536
	}
	if l.MaxSearchDepth == 0 {
		l.MaxSearchDepth = 1024
	}
	if l.MaxMemoPayloadBytes == 0 {
		l.MaxMemoPayloadBytes = 64 << 20
	}
	if l.MaxSearchPayloadBytes == 0 {
		l.MaxSearchPayloadBytes = 256 << 20
	}
	return l
}

type memoState uint8

const (
	memoBuilding memoState = iota
	memoExploring
	memoSealed
)

type memoGroup struct {
	logical         LogicalProperties
	firstExpression ExprID
	lastExpression  ExprID
	expressionCount uint32
}

type memoExpression struct {
	group        GroupID
	expr         Expression
	next         ExprID
	appliedRules uint64
	appliedExtra []uint64
}

func (e *memoExpression) isRuleApplied(ruleIdx int) bool {
	if ruleIdx < 64 {
		return e.appliedRules&(uint64(1)<<uint(ruleIdx)) != 0
	}
	w := ruleIdx/64 - 1
	if w >= len(e.appliedExtra) {
		return false
	}
	return e.appliedExtra[w]&(uint64(1)<<uint(ruleIdx&63)) != 0
}

func (e *memoExpression) markRuleApplied(ruleIdx int) {
	if ruleIdx < 64 {
		e.appliedRules |= uint64(1) << uint(ruleIdx)
		return
	}
	w := ruleIdx/64 - 1
	if w >= len(e.appliedExtra) {
		grown := make([]uint64, w+1)
		copy(grown, e.appliedExtra)
		e.appliedExtra = grown
	}
	e.appliedExtra[w] |= uint64(1) << uint(ruleIdx&63)
}

type memoIndexSlot struct {
	hash uint32
	id   ExprID
}

func foldIndexHash(h uint64) uint32 {
	return uint32(h ^ (h >> 32))
}

// Memo compactly stores equivalent relational expressions. It is mutable only
// while being built and during its single atomic rule exploration. Successful
// exploration seals it for physical search. Memo is not safe for concurrent
// use.
type Memo struct {
	limits       Limits
	groups       []memoGroup
	expressions  []memoExpression
	childArena   []GroupID
	indexSalt    uint64
	index        []memoIndexSlot
	indexCount   int
	ruleApps     uint32
	payloadBytes uint64
	state        memoState
}

// MemoStatistics reports bounded optimizer state. RetainedBytes covers the
// memo's owned flat slices and nested logical-property/child runs; Go map bucket
// implementation overhead is deliberately excluded because it is runtime
// version-specific.
type MemoStatistics struct {
	Groups                 uint32
	Expressions            uint32
	ExpressionIndexEntries uint64
	RuleApplications       uint32
	PayloadBytes           uint64
	RetainedBytes          uint64
}

var (
	plannerMemoGroupBytes       = uint64(reflect.TypeFor[memoGroup]().Size())
	plannerMemoExpressionBytes  = uint64(reflect.TypeFor[memoExpression]().Size())
	plannerColumnIDBytes        = reflect.TypeFor[ColumnID]().Size()
	plannerGroupIDBytes         = reflect.TypeFor[GroupID]().Size()
	plannerColumnIDSliceBytes   = reflect.TypeFor[[]ColumnID]().Size()
	plannerFunctionalDepBytes   = reflect.TypeFor[FunctionalDep]().Size()
	plannerEquivClassBytes      = reflect.TypeFor[EquivClass]().Size()
	plannerColumnGroupStatBytes = reflect.TypeFor[ColumnGroupStat]().Size()
	plannerActiveEntryBytes     = uint64(reflect.TypeFor[activeEntry]().Size())
	plannerBestEntryBytes       = uint64(reflect.TypeFor[bestEntry]().Size())
	plannerOrderingColumnBytes  = reflect.TypeFor[OrderingColumn]().Size()
	plannerPlanBytes            = uint64(reflect.TypeFor[Plan]().Size())
	plannerPlanPtrBytes         = reflect.TypeFor[*Plan]().Size()
)

// Statistics returns an instantaneous search-space snapshot.
func (m *Memo) Statistics() MemoStatistics {
	if m == nil {
		return MemoStatistics{}
	}
	stats := MemoStatistics{
		Groups: uint32(len(m.groups)), Expressions: uint32(len(m.expressions)),
		ExpressionIndexEntries: uint64(len(m.expressions)) * 2,
		RuleApplications:       m.ruleApps, PayloadBytes: m.payloadBytes,
		RetainedBytes: uint64(cap(m.groups))*plannerMemoGroupBytes +
			uint64(cap(m.expressions))*plannerMemoExpressionBytes,
	}
	for i := range m.groups {
		group := &m.groups[i]
		stats.RetainedBytes += uint64(cap(group.logical.Columns)) * uint64(plannerColumnIDBytes)
		stats.RetainedBytes += uint64(cap(group.logical.UniqueKeys)) * uint64(plannerColumnIDSliceBytes)
		for _, key := range group.logical.UniqueKeys {
			stats.RetainedBytes += uint64(cap(key)) * uint64(plannerColumnIDBytes)
		}
	}
	for i := range m.expressions {
		stats.RetainedBytes += uint64(cap(m.expressions[i].expr.Children)) * uint64(plannerGroupIDBytes)
	}
	return stats
}

func NewMemo(limits Limits) *Memo {
	seed := maphash.MakeSeed()
	return &Memo{
		limits: limits.withDefaults(), indexSalt: maphash.Comparable(seed, uint64(0x766962656462)),
	}
}

// NewGroup creates an empty equivalence group with immutable logical facts.
func (m *Memo) NewGroup(logical LogicalProperties) (GroupID, error) {
	if m == nil {
		return NoGroup, ErrInvalidMemo
	}
	if m.state == memoSealed {
		return NoGroup, ErrMemoSealed
	}
	if uint64(len(m.groups)) >= uint64(m.limits.MaxGroups) {
		return NoGroup, fmt.Errorf("%w: groups reached %d", ErrSearchBudget, m.limits.MaxGroups)
	}
	payload, ok := groupPayloadBytes(logical)
	if !ok || m.payloadBytes > m.limits.MaxMemoPayloadBytes ||
		payload > m.limits.MaxMemoPayloadBytes-m.payloadBytes {
		return NoGroup, fmt.Errorf("%w: memo payload exceeds %d bytes", ErrSearchBudget, m.limits.MaxMemoPayloadBytes)
	}
	group := GroupID(len(m.groups))
	m.groups = append(m.groups, memoGroup{
		logical: cloneLogicalProperties(logical), firstExpression: NoExpr, lastExpression: NoExpr,
	})
	m.payloadBytes += payload
	return group, nil
}

// Intern creates a group for expr, or reuses a group holding an identical root
// expression and identical logical properties.
func (m *Memo) Intern(expr Expression, logical LogicalProperties) (GroupID, ExprID, error) {
	if m == nil {
		return NoGroup, NoExpr, ErrInvalidMemo
	}
	if m.state == memoSealed {
		return NoGroup, NoExpr, ErrMemoSealed
	}
	hash := internExpressionHash(m.indexSalt, expr, logical)
	h32 := foldIndexHash(hash)
	if len(m.index) != 0 {
		mask := uint64(len(m.index) - 1)
		for pos := uint64(h32) & mask; ; pos = (pos + 1) & mask {
			slot := m.index[pos]
			if slot.id == NoExpr {
				break
			}
			if slot.hash == h32 {
				record := &m.expressions[slot.id]
				if expressionEqual(record.expr, expr) && logicalEqual(m.groups[record.group].logical, logical) {
					return record.group, slot.id, nil
				}
			}
		}
	}
	if expr.Op == OpInvalid {
		return NoGroup, NoExpr, ErrInvalidMemo
	}
	for _, child := range expr.Children {
		if int(child) >= len(m.groups) {
			return NoGroup, NoExpr, fmt.Errorf("%w: expression child group %d does not exist", ErrInvalidMemo, child)
		}
	}
	if uint64(len(m.expressions)) >= uint64(m.limits.MaxExpressions) {
		return NoGroup, NoExpr, fmt.Errorf("%w: expressions reached %d", ErrSearchBudget, m.limits.MaxExpressions)
	}
	group, err := m.NewGroup(logical)
	if err != nil {
		return NoGroup, NoExpr, err
	}
	id, err := m.addNewGroupExpr(group, expr, h32)
	if err != nil {
		// Rolling back the last group keeps Intern atomic on any error.
		m.rollbackLastGroup()
		return NoGroup, NoExpr, err
	}
	return group, id, nil
}

func (m *Memo) cloneExprIntoMemo(e Expression) Expression {
	if len(e.Children) == 0 {
		e.Children = nil
		return e
	}
	base := len(m.childArena)
	m.childArena = append(m.childArena, e.Children...)
	e.Children = m.childArena[base : base+len(e.Children) : base+len(e.Children)]
	return e
}

// addNewGroupExpr inserts expr into a freshly created empty group, reusing the
// caller's already-computed intern hash and skipping the guaranteed-miss
// group-expression table probe.
func (m *Memo) addNewGroupExpr(group GroupID, expr Expression, internHash uint32) (ExprID, error) {
	if uint64(len(m.expressions)) >= uint64(m.limits.MaxExpressions) {
		return NoExpr, fmt.Errorf("%w: expressions reached %d", ErrSearchBudget, m.limits.MaxExpressions)
	}
	payload, ok := expressionPayloadBytes(expr)
	if !ok || m.payloadBytes > m.limits.MaxMemoPayloadBytes ||
		payload > m.limits.MaxMemoPayloadBytes-m.payloadBytes {
		return NoExpr, fmt.Errorf("%w: memo payload exceeds %d bytes", ErrSearchBudget, m.limits.MaxMemoPayloadBytes)
	}
	id := ExprID(len(m.expressions))
	m.expressions = append(m.expressions, memoExpression{group: group, expr: m.cloneExprIntoMemo(expr), next: NoExpr})
	owner := &m.groups[group]
	owner.firstExpression = id
	owner.lastExpression = id
	owner.expressionCount = 1
	gh32 := foldIndexHash(groupExpressionHash(m.indexSalt, group, expr))
	m.addIndexEntry(gh32, id)
	m.addIndexEntry(internHash, id)
	m.payloadBytes += payload
	return id, nil
}

// Add inserts an expression equivalent to group. added is false for an exact
// duplicate already in that group.
func (m *Memo) Add(group GroupID, expr Expression) (id ExprID, added bool, err error) {
	if m == nil || int(group) >= len(m.groups) || expr.Op == OpInvalid {
		return NoExpr, false, ErrInvalidMemo
	}
	if m.state == memoSealed {
		return NoExpr, false, ErrMemoSealed
	}
	for _, child := range expr.Children {
		if int(child) >= len(m.groups) {
			return NoExpr, false, fmt.Errorf("%w: expression child group %d does not exist", ErrInvalidMemo, child)
		}
	}
	groupHash := groupExpressionHash(m.indexSalt, group, expr)
	gh32 := foldIndexHash(groupHash)
	if len(m.index) != 0 {
		mask := uint64(len(m.index) - 1)
		for pos := uint64(gh32) & mask; ; pos = (pos + 1) & mask {
			slot := m.index[pos]
			if slot.id == NoExpr {
				break
			}
			if slot.hash == gh32 {
				record := &m.expressions[slot.id]
				if record.group == group && expressionEqual(record.expr, expr) {
					return slot.id, false, nil
				}
			}
		}
	}
	if uint64(len(m.expressions)) >= uint64(m.limits.MaxExpressions) {
		return NoExpr, false, fmt.Errorf("%w: expressions reached %d", ErrSearchBudget, m.limits.MaxExpressions)
	}
	payload, ok := expressionPayloadBytes(expr)
	if !ok || m.payloadBytes > m.limits.MaxMemoPayloadBytes ||
		payload > m.limits.MaxMemoPayloadBytes-m.payloadBytes {
		return NoExpr, false, fmt.Errorf("%w: memo payload exceeds %d bytes", ErrSearchBudget, m.limits.MaxMemoPayloadBytes)
	}
	id = ExprID(len(m.expressions))
	m.expressions = append(m.expressions, memoExpression{group: group, expr: m.cloneExprIntoMemo(expr), next: NoExpr})
	owner := &m.groups[group]
	if owner.firstExpression == NoExpr {
		owner.firstExpression = id
	} else {
		m.expressions[owner.lastExpression].next = id
	}
	owner.lastExpression = id
	owner.expressionCount++
	m.addIndexEntry(gh32, id)
	internHash := foldIndexHash(internExpressionHash(m.indexSalt, expr, owner.logical))
	m.addIndexEntry(internHash, id)
	m.payloadBytes += payload
	return id, true, nil
}

func (m *Memo) rollbackLastGroup() {
	if m == nil || len(m.groups) == 0 {
		return
	}
	last := &m.groups[len(m.groups)-1]
	payload, ok := groupPayloadBytes(last.logical)
	if !ok || payload > m.payloadBytes {
		panic("planner: corrupt memo payload accounting")
	}
	m.payloadBytes -= payload
	lastIndex := len(m.groups) - 1
	m.groups[lastIndex] = memoGroup{}
	m.groups = m.groups[:lastIndex]
}

// rollbackExploration restores the exact build-state boundary that preceded a
// failed or canceled rule run. Rules can only append groups and expressions,
// so rebuilding the compact links and hash directory is sufficient.
func (m *Memo) rollbackExploration(groups, expressions int, payload uint64, ruleApps uint32) {
	clear(m.groups[groups:])
	clear(m.expressions[expressions:])
	m.groups = m.groups[:groups]
	m.expressions = m.expressions[:expressions]
	m.payloadBytes = payload
	m.ruleApps = ruleApps
	m.resetIndex(max(64, nextIndexPow2((expressions*2*10)/7+1)))
	for i := range m.groups {
		m.groups[i].firstExpression = NoExpr
		m.groups[i].lastExpression = NoExpr
		m.groups[i].expressionCount = 0
	}
	for i := range m.expressions {
		id := ExprID(i)
		record := &m.expressions[i]
		record.next = NoExpr
		record.appliedRules = 0
		record.appliedExtra = nil
		owner := &m.groups[record.group]
		if owner.firstExpression == NoExpr {
			owner.firstExpression = id
		} else {
			m.expressions[owner.lastExpression].next = id
		}
		owner.lastExpression = id
		owner.expressionCount++
		groupHash := foldIndexHash(groupExpressionHash(m.indexSalt, record.group, record.expr))
		m.addIndexEntry(groupHash, id)
		internHash := foldIndexHash(internExpressionHash(m.indexSalt, record.expr, owner.logical))
		m.addIndexEntry(internHash, id)
	}
}

func (m *Memo) addIndexEntry(hash uint32, id ExprID) {
	if len(m.index) == 0 {
		m.growIndex(64)
	} else if (m.indexCount+1)*10 > len(m.index)*7 {
		m.growIndex(len(m.index) * 2)
	}
	mask := uint64(len(m.index) - 1)
	pos := uint64(hash) & mask
	for m.index[pos].id != NoExpr {
		pos = (pos + 1) & mask
	}
	m.index[pos] = memoIndexSlot{hash: hash, id: id}
	m.indexCount++
}

func (m *Memo) resetIndex(size int) {
	if len(m.index) < size {
		m.index = make([]memoIndexSlot, size)
	}
	for i := range m.index {
		m.index[i] = memoIndexSlot{id: NoExpr}
	}
	m.indexCount = 0
}

func (m *Memo) growIndex(size int) {
	old := m.index
	next := make([]memoIndexSlot, size)
	for i := range next {
		next[i].id = NoExpr
	}
	mask := uint64(size - 1)
	for _, slot := range old {
		if slot.id == NoExpr {
			continue
		}
		pos := uint64(slot.hash) & mask
		for next[pos].id != NoExpr {
			pos = (pos + 1) & mask
		}
		next[pos] = slot
	}
	m.index = next
}

func nextIndexPow2(n int) int {
	if n <= 1 {
		return 1
	}
	return 1 << bits.Len(uint(n-1))
}

func groupPayloadBytes(logical LogicalProperties) (uint64, bool) {
	total := plannerMemoGroupBytes
	var ok bool
	if total, ok = addMemoRun(total, len(logical.Columns), plannerColumnIDBytes); !ok {
		return 0, false
	}
	if total, ok = addMemoRun(total, len(logical.UniqueKeys), plannerColumnIDSliceBytes); !ok {
		return 0, false
	}
	for _, key := range logical.UniqueKeys {
		if total, ok = addMemoRun(total, len(key), plannerColumnIDBytes); !ok {
			return 0, false
		}
	}
	if len(logical.OutputCols.extra) > 0 {
		if total, ok = addMemoRun(total, len(logical.OutputCols.extra), 8); !ok {
			return 0, false
		}
	}
	if len(logical.NotNullCols.extra) > 0 {
		if total, ok = addMemoRun(total, len(logical.NotNullCols.extra), 8); !ok {
			return 0, false
		}
	}
	if len(logical.OuterRefs.extra) > 0 {
		if total, ok = addMemoRun(total, len(logical.OuterRefs.extra), 8); !ok {
			return 0, false
		}
	}
	if len(logical.FDs.Deps) > 0 {
		if total, ok = addMemoRun(total, len(logical.FDs.Deps), plannerFunctionalDepBytes); !ok {
			return 0, false
		}
	}
	if logical.Equiv != nil && len(logical.Equiv.classes) > 0 {
		if total, ok = addMemoRun(total, len(logical.Equiv.classes), plannerEquivClassBytes); !ok {
			return 0, false
		}
	}
	if logical.Stats != nil && len(logical.Stats.Columns) > 0 {
		if total, ok = addMemoRun(total, len(logical.Stats.Columns), plannerColumnGroupStatBytes); !ok {
			return 0, false
		}
	}
	return total, true
}

func expressionPayloadBytes(expr Expression) (uint64, bool) {
	total := plannerMemoExpressionBytes
	return addMemoRun(total, len(expr.Children), plannerGroupIDBytes)
}

func addMemoRun(total uint64, count int, elementBytes uintptr) (uint64, bool) {
	if count < 0 || elementBytes == 0 || uint64(count) > ^uint64(0)/uint64(elementBytes) {
		return 0, false
	}
	run := uint64(count) * uint64(elementBytes)
	if run > ^uint64(0)-total {
		return 0, false
	}
	return total + run, true
}

// GroupCount and ExpressionCount expose bounded search-state cardinalities.
func (m *Memo) GroupCount() int {
	if m == nil {
		return 0
	}
	return len(m.groups)
}

func (m *Memo) ExpressionCount() int {
	if m == nil {
		return 0
	}
	return len(m.expressions)
}

// Logical returns a defensive copy of a group's logical properties.
func (m *Memo) Logical(group GroupID) (LogicalProperties, bool) {
	if m == nil || int(group) >= len(m.groups) {
		return LogicalProperties{}, false
	}
	return cloneLogicalProperties(m.groups[group].logical), true
}

func (m *Memo) logical(group GroupID) LogicalProperties { return m.groups[group].logical }

func (m *Memo) logicalOK(group GroupID) (LogicalProperties, bool) {
	if m == nil || int(group) >= len(m.groups) {
		return LogicalProperties{}, false
	}
	return m.groups[group].logical, true
}

// Expression returns an expression and its owning equivalence group. The
// returned expression owns its Children slice.
func (m *Memo) Expression(id ExprID) (GroupID, Expression, bool) {
	if m == nil || int(id) >= len(m.expressions) {
		return NoGroup, Expression{}, false
	}
	record := m.expressions[id]
	return record.group, cloneExpression(record.expr), true
}

func (m *Memo) expression(id ExprID) memoExpression { return m.expressions[id] }

// Expressions returns the stable insertion-order expression run for group.
func (m *Memo) Expressions(group GroupID) []ExprID {
	if m == nil || int(group) >= len(m.groups) {
		return nil
	}
	record := &m.groups[group]
	if record.expressionCount == 0 {
		return nil
	}
	out := make([]ExprID, 0, record.expressionCount)
	for id := record.firstExpression; id != NoExpr; id = m.expressions[id].next {
		out = append(out, id)
	}
	return out
}

func expressionEqual(a, b Expression) bool {
	return a.Op == b.Op && a.Private == b.Private && slices.Equal(a.Children, b.Children)
}

func groupExpressionHash(salt uint64, group GroupID, expr Expression) uint64 {
	hash := indexHashAdd(salt^1, salt, uint64(group))
	return writeExpressionHash(hash, salt, expr)
}

func internExpressionHash(salt uint64, expr Expression, logical LogicalProperties) uint64 {
	hash := writeExpressionHash(salt^2, salt, expr)
	hash = writeEstimateHash(hash, salt, logical.Rows)
	hash = writeEstimateHash(hash, salt, logical.RowBytes)
	hash = indexHashAdd(hash, salt, uint64(len(logical.Columns)))
	for _, column := range logical.Columns {
		hash = indexHashAdd(hash, salt, uint64(column))
	}
	hash = indexHashAdd(hash, salt, uint64(len(logical.UniqueKeys)))
	for _, key := range logical.UniqueKeys {
		hash = indexHashAdd(hash, salt, uint64(len(key)))
		for _, column := range key {
			hash = indexHashAdd(hash, salt, uint64(column))
		}
	}
	if !logical.OutputCols.Empty() || !logical.NotNullCols.Empty() || !logical.OuterRefs.Empty() ||
		!logical.FDs.Empty() || !logical.Equiv.Empty() {
		hash = logical.OutputCols.hash(hash, salt)
		hash = logical.NotNullCols.hash(hash, salt)
		hash = logical.OuterRefs.hash(hash, salt)
		hash = logical.FDs.hash(hash, salt)
		hash = logical.Equiv.hash(hash, salt)
	}
	return indexHashFinish(hash)
}

func writeExpressionHash(hash, salt uint64, expr Expression) uint64 {
	hash = indexHashAdd(hash, salt, uint64(expr.Op))
	hash = indexHashAdd(hash, salt, uint64(expr.Private))
	hash = indexHashAdd(hash, salt, uint64(len(expr.Children)))
	for _, child := range expr.Children {
		hash = indexHashAdd(hash, salt, uint64(child))
	}
	return indexHashFinish(hash)
}

func writeEstimateHash(hash, salt uint64, estimate Estimate) uint64 {
	hash = indexHashAdd(hash, salt, comparableFloatBits(estimate.Value))
	hash = indexHashAdd(hash, salt, comparableFloatBits(estimate.Lower))
	hash = indexHashAdd(hash, salt, comparableFloatBits(estimate.Upper))
	return indexHashAdd(hash, salt, comparableFloatBits(estimate.Confidence))
}

func comparableFloatBits(value float64) uint64 {
	if value == 0 {
		return 0
	}
	return math.Float64bits(value)
}

func indexHashAdd(hash, salt, value uint64) uint64 {
	z := (value ^ salt) + 0x9e3779b97f4a7c15
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	hash ^= z
	return bits.RotateLeft64(hash, 27)*0x3c79ac492ba7b653 + 0x1c69b3f74ac4ae35
}

func indexHashFinish(hash uint64) uint64 {
	hash ^= hash >> 33
	hash *= 0xff51afd7ed558ccd
	hash ^= hash >> 33
	return hash
}

func logicalEqual(a, b LogicalProperties) bool {
	if a.Rows != b.Rows || a.RowBytes != b.RowBytes || !slices.Equal(a.Columns, b.Columns) ||
		len(a.UniqueKeys) != len(b.UniqueKeys) {
		return false
	}
	for i := range a.UniqueKeys {
		if !slices.Equal(a.UniqueKeys[i], b.UniqueKeys[i]) {
			return false
		}
	}
	if !a.OutputCols.Equal(b.OutputCols) || !a.NotNullCols.Equal(b.NotNullCols) ||
		!a.OuterRefs.Equal(b.OuterRefs) || !a.FDs.Equal(b.FDs) ||
		!a.Equiv.Equal(b.Equiv) || !a.Stats.Equal(b.Stats) {
		return false
	}
	return true
}
