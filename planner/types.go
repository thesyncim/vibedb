package planner

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
)

// ErrInvalidPhysicalProperties reports a malformed required or provided
// distribution/order contract.
var ErrInvalidPhysicalProperties = errors.New("planner: invalid physical properties")

// GroupID identifies an equivalence class in a Memo.
type GroupID uint32

// ExprID identifies one expression in a Memo.
type ExprID uint32

// PrivateID is a caller-owned reference to immutable operator metadata. The
// optimizer compares it as part of expression identity but never interprets it.
type PrivateID uint32

const (
	NoGroup GroupID = ^GroupID(0)
	NoExpr  ExprID  = ^ExprID(0)
)

// Operator identifies a logical or physical relational operator. The built-in
// vocabulary is intentionally small; FirstUserOperator leaves most of the
// domain available to a caller without changing the memo representation.
type Operator uint16

const (
	OpInvalid Operator = iota

	// Logical operators.
	OpLogicalScan
	OpLogicalFilter
	OpLogicalProject
	OpLogicalJoin
	OpLogicalAggregate
	OpLogicalSort
	OpLogicalLimit
	OpLogicalRemoteQuery

	// Physical operators.
	OpTableScan
	OpIndexScan
	OpFilter
	OpProject
	OpHashJoin
	OpMergeJoin
	OpNestedLoopJoin
	OpPartialAggregate
	OpFinalAggregate
	OpSort
	OpTopK
	OpRemoteQuery
	OpGather
	OpMergeGather
	OpRepartition
	OpBroadcast

	// Extended logical operators.
	OpLogicalUnion
	OpLogicalUnionAll
	OpLogicalSemiJoin
	OpLogicalAntiJoin
	OpLogicalMarkJoin
	OpLogicalApply
	OpLogicalTopN
	OpLogicalValues
	OpLogicalEmpty
	OpLogicalDistinct

	// Extended physical operators.
	OpIndexNestedLoopJoin
	OpBroadcastJoin
	OpShuffleJoin
	OpColocatedJoin
	OpUnionAll
	OpSemiHashJoin
	OpAntiHashJoin
	OpLimit
	OpSinglePhaseAggregate
	OpExchange
	OpEmpty
	OpValues

	FirstUserOperator Operator = 1024
)

// IsLogical reports whether o is a built-in logical operator.
func (o Operator) IsLogical() bool {
	switch o {
	case OpLogicalScan, OpLogicalFilter, OpLogicalProject, OpLogicalJoin,
		OpLogicalAggregate, OpLogicalSort, OpLogicalLimit, OpLogicalRemoteQuery,
		OpLogicalUnion, OpLogicalUnionAll, OpLogicalSemiJoin, OpLogicalAntiJoin,
		OpLogicalMarkJoin, OpLogicalApply, OpLogicalTopN, OpLogicalValues,
		OpLogicalEmpty, OpLogicalDistinct:
		return true
	default:
		return false
	}
}

// IsBuiltInPhysical reports whether o is a built-in physical operator.
func (o Operator) IsBuiltInPhysical() bool {
	switch o {
	case OpTableScan, OpIndexScan, OpFilter, OpProject, OpHashJoin, OpMergeJoin,
		OpNestedLoopJoin, OpPartialAggregate, OpFinalAggregate, OpSort, OpTopK,
		OpRemoteQuery, OpGather, OpMergeGather, OpRepartition, OpBroadcast,
		OpIndexNestedLoopJoin, OpBroadcastJoin, OpShuffleJoin, OpColocatedJoin,
		OpUnionAll, OpSemiHashJoin, OpAntiHashJoin, OpLimit,
		OpSinglePhaseAggregate, OpExchange, OpEmpty, OpValues:
		return true
	default:
		return false
	}
}

func (o Operator) String() string {
	switch o {
	case OpLogicalScan:
		return "logical-scan"
	case OpLogicalFilter:
		return "logical-filter"
	case OpLogicalProject:
		return "logical-project"
	case OpLogicalJoin:
		return "logical-join"
	case OpLogicalAggregate:
		return "logical-aggregate"
	case OpLogicalSort:
		return "logical-sort"
	case OpLogicalLimit:
		return "logical-limit"
	case OpLogicalRemoteQuery:
		return "logical-remote-query"
	case OpTableScan:
		return "table-scan"
	case OpIndexScan:
		return "index-scan"
	case OpFilter:
		return "filter"
	case OpProject:
		return "project"
	case OpHashJoin:
		return "hash-join"
	case OpMergeJoin:
		return "merge-join"
	case OpNestedLoopJoin:
		return "nested-loop-join"
	case OpPartialAggregate:
		return "partial-aggregate"
	case OpFinalAggregate:
		return "final-aggregate"
	case OpSort:
		return "sort"
	case OpTopK:
		return "top-k"
	case OpRemoteQuery:
		return "remote-query"
	case OpGather:
		return "gather"
	case OpMergeGather:
		return "merge-gather"
	case OpRepartition:
		return "repartition"
	case OpBroadcast:
		return "broadcast"
	case OpLogicalUnion:
		return "logical-union"
	case OpLogicalUnionAll:
		return "logical-union-all"
	case OpLogicalSemiJoin:
		return "logical-semi-join"
	case OpLogicalAntiJoin:
		return "logical-anti-join"
	case OpLogicalMarkJoin:
		return "logical-mark-join"
	case OpLogicalApply:
		return "logical-apply"
	case OpLogicalTopN:
		return "logical-top-n"
	case OpLogicalValues:
		return "logical-values"
	case OpLogicalEmpty:
		return "logical-empty"
	case OpLogicalDistinct:
		return "logical-distinct"
	case OpIndexNestedLoopJoin:
		return "index-nested-loop-join"
	case OpBroadcastJoin:
		return "broadcast-join"
	case OpShuffleJoin:
		return "shuffle-join"
	case OpColocatedJoin:
		return "colocated-join"
	case OpUnionAll:
		return "union-all"
	case OpSemiHashJoin:
		return "semi-hash-join"
	case OpAntiHashJoin:
		return "anti-hash-join"
	case OpLimit:
		return "limit"
	case OpSinglePhaseAggregate:
		return "single-phase-aggregate"
	case OpExchange:
		return "exchange"
	case OpEmpty:
		return "empty"
	case OpValues:
		return "values"
	default:
		return "operator(" + strconv.FormatUint(uint64(o), 10) + ")"
	}
}

// Expression is one memo alternative. Children name equivalence groups rather
// than concrete expressions; physical optimization chooses each child under
// the properties required by its parent.
type Expression struct {
	Op       Operator
	Children []GroupID
	Private  PrivateID
}

func cloneExpression(e Expression) Expression {
	e.Children = slices.Clone(e.Children)
	return e
}

// ColumnID is a stable column identity assigned by the caller's binder.
type ColumnID uint32

// Estimate carries a central estimate and an uncertainty interval. Cost models
// can use Upper for risk-aware planning instead of pretending guessed
// cardinalities are exact.
type Estimate struct {
	Value      float64 `json:"value"`
	Lower      float64 `json:"lower"`
	Upper      float64 `json:"upper"`
	Confidence float64 `json:"confidence"`
}

// ExactEstimate returns a certain non-negative estimate.
func ExactEstimate(value float64) Estimate {
	if value < 0 || math.IsNaN(value) || math.IsInf(value, 0) {
		value = 0
	}
	return Estimate{Value: value, Lower: value, Upper: value, Confidence: 1}
}

// Normalize returns a finite, ordered uncertainty interval. Unknown or invalid
// inputs become a conservative non-negative estimate rather than NaN poison in
// cost comparisons.
func (e Estimate) Normalize(fallback float64) Estimate {
	if fallback < 0 || math.IsNaN(fallback) || math.IsInf(fallback, 0) {
		fallback = 0
	}
	if e.Value < 0 || math.IsNaN(e.Value) || math.IsInf(e.Value, 0) {
		e.Value = fallback
	}
	if e.Lower < 0 || math.IsNaN(e.Lower) || math.IsInf(e.Lower, 0) {
		e.Lower = 0
	}
	if e.Upper < e.Value || math.IsNaN(e.Upper) || math.IsInf(e.Upper, 0) {
		e.Upper = max(e.Value, fallback)
	}
	if e.Lower > e.Value {
		e.Lower = e.Value
	}
	if e.Confidence < 0 || math.IsNaN(e.Confidence) || math.IsInf(e.Confidence, 0) {
		e.Confidence = 0
	} else if e.Confidence > 1 {
		e.Confidence = 1
	}
	return e
}

// ColumnGroupStat holds compact per-column NDV, null fraction, and optional
// MCV/histogram summary attached to a memo group.
type ColumnGroupStat struct {
	Column        ColumnID
	Distinct      Estimate
	NullFraction  float64
	AvgValueBytes float64
	MostCommon    []ValueFrequency
}

// GroupStats holds optional column-level statistics carried by a memo group.
type GroupStats struct {
	Columns []ColumnGroupStat
}

// Column looks up stats for col.
func (g *GroupStats) Column(col ColumnID) (ColumnGroupStat, bool) {
	if g == nil {
		return ColumnGroupStat{}, false
	}
	for i := range g.Columns {
		if g.Columns[i].Column == col {
			return g.Columns[i], true
		}
	}
	return ColumnGroupStat{}, false
}

// Clone returns a deep copy of g.
func (g *GroupStats) Clone() *GroupStats {
	if g == nil {
		return nil
	}
	out := &GroupStats{Columns: make([]ColumnGroupStat, len(g.Columns))}
	for i, c := range g.Columns {
		c.MostCommon = slices.Clone(c.MostCommon)
		out.Columns[i] = c
	}
	return out
}

// Equal reports whether g and other hold identical column statistics.
func (g *GroupStats) Equal(other *GroupStats) bool {
	if (g == nil || len(g.Columns) == 0) && (other == nil || len(other.Columns) == 0) {
		return true
	}
	if g == nil || other == nil || len(g.Columns) != len(other.Columns) {
		return false
	}
	for i := range g.Columns {
		a, b := g.Columns[i], other.Columns[i]
		if a.Column != b.Column || a.Distinct != b.Distinct ||
			a.NullFraction != b.NullFraction || a.AvgValueBytes != b.AvgValueBytes ||
			!slices.Equal(a.MostCommon, b.MostCommon) {
			return false
		}
	}
	return true
}

// LogicalProperties are facts shared by every expression in one equivalence
// group. Columns and UniqueKeys use binder identities, not display names.
// Extended Cascades properties (OutputCols, NotNullCols, OuterRefs, FDs,
// Equiv, Stats) are optional and zero-cost when omitted.
type LogicalProperties struct {
	Rows        Estimate
	RowBytes    Estimate
	Columns     []ColumnID
	UniqueKeys  [][]ColumnID
	OutputCols  ColSet
	NotNullCols ColSet
	OuterRefs   ColSet
	FDs         FDSet
	Equiv       *EquivClasses
	Stats       *GroupStats
}

// EffectiveOutputCols returns the output column bitset, synthesizing it from
// Columns when OutputCols was not explicitly populated.
func (p LogicalProperties) EffectiveOutputCols() ColSet {
	if !p.OutputCols.Empty() {
		return p.OutputCols
	}
	return NewColSet(p.Columns...)
}

// EffectiveFDs returns the complete functional dependency set combining FDs,
// UniqueKeys, and Equiv.
func (p LogicalProperties) EffectiveFDs() FDSet {
	out := p.FDs.Clone()
	allCols := p.EffectiveOutputCols()
	extraCap := len(p.UniqueKeys)
	if p.Equiv != nil {
		for i := range p.Equiv.classes {
			if n := p.Equiv.classes[i].Members.Len(); n > 1 {
				extraCap += (n - 1) * 2
			}
		}
	}
	if extraCap > 0 && cap(out.Deps)-len(out.Deps) < extraCap {
		grown := make([]FunctionalDep, len(out.Deps), len(out.Deps)+extraCap)
		copy(grown, out.Deps)
		out.Deps = grown
	}
	for _, key := range p.UniqueKeys {
		if len(key) == 0 {
			continue
		}
		ks := NewColSet(key...)
		if ks.SubsetOf(p.NotNullCols) {
			out.AddStrictKey(ks, allCols)
		} else {
			out.AddLaxKey(ks, allCols)
		}
	}
	out.AddFromEquivClasses(p.Equiv)
	return out
}

// populateEffectiveFDs augments p.FDs in place with p.UniqueKeys and p.Equiv.
// Callers must ensure p.FDs is already exclusively owned by p.
func (p *LogicalProperties) populateEffectiveFDs() {
	allCols := p.EffectiveOutputCols()
	extraCap := len(p.UniqueKeys)
	if p.Equiv != nil {
		for i := range p.Equiv.classes {
			if n := p.Equiv.classes[i].Members.Len(); n > 1 {
				extraCap += (n - 1) * 2
			}
		}
	}
	if extraCap > 0 && cap(p.FDs.Deps)-len(p.FDs.Deps) < extraCap {
		grown := make([]FunctionalDep, len(p.FDs.Deps), len(p.FDs.Deps)+extraCap)
		copy(grown, p.FDs.Deps)
		p.FDs.Deps = grown
	}
	for _, key := range p.UniqueKeys {
		if len(key) == 0 {
			continue
		}
		ks := NewColSet(key...)
		if ks.SubsetOf(p.NotNullCols) {
			p.FDs.AddStrictKey(ks, allCols)
		} else {
			p.FDs.AddLaxKey(ks, allCols)
		}
	}
	p.FDs.AddFromEquivClasses(p.Equiv)
}

// HasUniqueKey reports whether cols is a strict superkey of the group's output
// under SQL bag semantics: at least one proven NOT NULL unique key must be
// contained in cols (directly or via functional-dependency / equivalence closure).
func (p LogicalProperties) HasUniqueKey(cols ColSet) bool {
	if len(p.UniqueKeys) == 0 || cols.Empty() || p.NotNullCols.Empty() {
		return false
	}
	hasStrictKey := false
	for _, key := range p.UniqueKeys {
		if len(key) == 0 {
			continue
		}
		ks := NewColSet(key...)
		if !ks.SubsetOf(p.NotNullCols) {
			continue
		}
		hasStrictKey = true
		if ks.SubsetOf(cols) {
			return true
		}
	}
	if !hasStrictKey || (p.FDs.Empty() && p.Equiv.Empty()) {
		return false
	}
	closure := p.EffectiveFDs().Closure(cols, p.NotNullCols)
	for _, key := range p.UniqueKeys {
		if len(key) == 0 {
			continue
		}
		ks := NewColSet(key...)
		if ks.SubsetOf(p.NotNullCols) && ks.SubsetOf(closure) {
			return true
		}
	}
	return false
}

func cloneLogicalProperties(p LogicalProperties) LogicalProperties {
	p.Columns = slices.Clone(p.Columns)
	p.UniqueKeys = slices.Clone(p.UniqueKeys)
	for i := range p.UniqueKeys {
		p.UniqueKeys[i] = slices.Clone(p.UniqueKeys[i])
	}
	p.OutputCols = p.OutputCols.Clone()
	p.NotNullCols = p.NotNullCols.Clone()
	p.OuterRefs = p.OuterRefs.Clone()
	p.FDs = p.FDs.Clone()
	p.Equiv = p.Equiv.Clone()
	p.Stats = p.Stats.Clone()
	return p
}

// DistributionKind describes how rows are placed across execution workers.
type DistributionKind uint8

const (
	DistributionAny DistributionKind = iota
	DistributionSingleton
	DistributionRandom
	DistributionHash
	DistributionRange
	DistributionReplicated
)

func (k DistributionKind) String() string {
	switch k {
	case DistributionAny:
		return "any"
	case DistributionSingleton:
		return "singleton"
	case DistributionRandom:
		return "random"
	case DistributionHash:
		return "hash"
	case DistributionRange:
		return "range"
	case DistributionReplicated:
		return "replicated"
	default:
		return "invalid"
	}
}

// Distribution is a physical partitioning property. Partitions zero means the
// consumer does not require an exact degree of parallelism.
type Distribution struct {
	Kind       DistributionKind
	Keys       []ColumnID
	Partitions uint32
}

// Direction is one ordering direction.
type Direction uint8

const (
	Ascending Direction = iota
	Descending
)

// OrderingColumn is one term in a physical ordering. NullsFirst is explicit so
// an enforcer never treats two observably different SQL orders as equivalent.
type OrderingColumn struct {
	Column     ColumnID
	Direction  Direction
	NullsFirst bool
}

// PhysicalProperties are required from or provided by a physical expression.
// Ordering is local within each partition unless Distribution is Singleton;
// MergeGather is the usual enforcer that turns locally ordered partitions into
// one globally ordered stream.
type PhysicalProperties struct {
	Distribution Distribution
	Ordering     []OrderingColumn
}

// Validate rejects property shapes whose meaning would be ambiguous to search
// or satisfaction checks.
func (p PhysicalProperties) Validate() error {
	switch p.Distribution.Kind {
	case DistributionAny:
		if len(p.Distribution.Keys) != 0 || p.Distribution.Partitions != 0 {
			return fmt.Errorf("%w: any distribution cannot carry keys or a partition count", ErrInvalidPhysicalProperties)
		}
	case DistributionSingleton:
		if len(p.Distribution.Keys) != 0 || p.Distribution.Partitions > 1 {
			return fmt.Errorf("%w: singleton distribution has keys or more than one partition", ErrInvalidPhysicalProperties)
		}
	case DistributionRandom, DistributionReplicated:
		if len(p.Distribution.Keys) != 0 {
			return fmt.Errorf("%w: %s distribution cannot carry keys", ErrInvalidPhysicalProperties, p.Distribution.Kind)
		}
	case DistributionHash, DistributionRange:
		if len(p.Distribution.Keys) == 0 {
			return fmt.Errorf("%w: %s distribution requires at least one key", ErrInvalidPhysicalProperties, p.Distribution.Kind)
		}
		for i, key := range p.Distribution.Keys {
			if slices.Contains(p.Distribution.Keys[:i], key) {
				return fmt.Errorf("%w: %s distribution repeats key c%d", ErrInvalidPhysicalProperties, p.Distribution.Kind, key)
			}
		}
	default:
		return fmt.Errorf("%w: unknown distribution kind %d", ErrInvalidPhysicalProperties, p.Distribution.Kind)
	}
	for _, term := range p.Ordering {
		if term.Direction != Ascending && term.Direction != Descending {
			return fmt.Errorf("%w: ordering for c%d has direction %d", ErrInvalidPhysicalProperties, term.Column, term.Direction)
		}
	}
	return nil
}

func (p PhysicalProperties) validateProvided() error {
	if err := p.Validate(); err != nil {
		return err
	}
	if p.Distribution.Kind == DistributionAny {
		return fmt.Errorf("%w: a physical expression must provide a concrete distribution", ErrInvalidPhysicalProperties)
	}
	return nil
}

func clonePhysicalProperties(p PhysicalProperties) PhysicalProperties {
	p.Distribution.Keys = slices.Clone(p.Distribution.Keys)
	p.Ordering = slices.Clone(p.Ordering)
	return p
}

// Equal reports exact physical-property identity.
func (p PhysicalProperties) Equal(other PhysicalProperties) bool {
	return p.Distribution.Kind == other.Distribution.Kind &&
		p.Distribution.Partitions == other.Distribution.Partitions &&
		slices.Equal(p.Distribution.Keys, other.Distribution.Keys) &&
		slices.Equal(p.Ordering, other.Ordering)
}

// Satisfies reports whether provided is strong enough for required.
func (provided PhysicalProperties) Satisfies(required PhysicalProperties) bool {
	if !distributionSatisfies(provided.Distribution, required.Distribution) {
		return false
	}
	if len(required.Ordering) > len(provided.Ordering) {
		return false
	}
	return slices.Equal(provided.Ordering[:len(required.Ordering)], required.Ordering)
}

// SatisfiesWithLogical reports whether provided satisfies required when taking
// functional dependencies, constant columns, and column equivalence classes
// from logical into account.
func (provided PhysicalProperties) SatisfiesWithLogical(required PhysicalProperties, logical LogicalProperties) bool {
	if !distributionSatisfiesEquiv(provided.Distribution, required.Distribution, logical.Equiv) {
		return false
	}
	if len(required.Ordering) == 0 {
		return true
	}
	if len(required.Ordering) <= len(provided.Ordering) &&
		slices.Equal(provided.Ordering[:len(required.Ordering)], required.Ordering) {
		return true
	}
	if logical.FDs.Empty() && len(logical.UniqueKeys) == 0 && logical.Equiv.Empty() {
		return false
	}
	// Fast path: if provided has NO ordering and logical has no constant columns,
	// required.Ordering (non-empty) can never simplify to empty.
	if len(provided.Ordering) == 0 && !logicalHasConstants(logical) {
		return false
	}
	// Fast path: single-column equivalent prefix check without allocating FDs.
	if len(required.Ordering) <= len(provided.Ordering) {
		equivMatch := true
		for i, req := range required.Ordering {
			prov := provided.Ordering[i]
			if prov.Direction != req.Direction || prov.NullsFirst != req.NullsFirst ||
				(prov.Column != req.Column && !logical.Equiv.Equivalent(prov.Column, req.Column)) {
				equivMatch = false
				break
			}
		}
		if equivMatch {
			return true
		}
	}
	fds := logical.EffectiveFDs()
	simplifiedReq := fds.SimplifyOrdering(required.Ordering, logical.NotNullCols)
	if len(simplifiedReq) == 0 {
		return true
	}
	simplifiedProv := fds.SimplifyOrdering(provided.Ordering, logical.NotNullCols)
	if len(simplifiedReq) > len(simplifiedProv) {
		return false
	}
	for i, req := range simplifiedReq {
		prov := simplifiedProv[i]
		if prov.Direction != req.Direction || prov.NullsFirst != req.NullsFirst {
			return false
		}
		if prov.Column != req.Column && !logical.Equiv.Equivalent(prov.Column, req.Column) {
			return false
		}
	}
	return true
}

func logicalHasConstants(logical LogicalProperties) bool {
	if !logical.FDs.Constants.Empty() {
		return true
	}
	if logical.Equiv != nil {
		for i := range logical.Equiv.classes {
			if logical.Equiv.classes[i].HasConstant {
				return true
			}
		}
	}
	return false
}

// CoversGroupKeys reports whether a distributed stream with this Distribution
// guarantees that all rows sharing the same groupKeys reside on the same
// partition, allowing single-phase local aggregation without final re-agg.
func (d Distribution) CoversGroupKeys(groupKeys []ColumnID, equiv *EquivClasses) bool {
	switch d.Kind {
	case DistributionSingleton:
		return true
	case DistributionHash, DistributionRange:
		if len(d.Keys) == 0 {
			return false
		}
		// Every distribution key must be covered by groupKeys (distKeys ⊆ groupKeys).
		for _, dk := range d.Keys {
			covered := false
			for _, gk := range groupKeys {
				if dk == gk || equiv.Equivalent(dk, gk) {
					covered = true
					break
				}
			}
			if !covered {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func distributionSatisfies(provided, required Distribution) bool {
	if required.Kind == DistributionAny {
		return true
	}
	if provided.Kind != required.Kind {
		return false
	}
	if required.Partitions != 0 && provided.Partitions != required.Partitions {
		return false
	}
	return slices.Equal(provided.Keys, required.Keys)
}

func distributionSatisfiesEquiv(provided, required Distribution, equiv *EquivClasses) bool {
	if required.Kind == DistributionAny {
		return true
	}
	if provided.Kind != required.Kind {
		return false
	}
	if required.Partitions != 0 && provided.Partitions != required.Partitions {
		return false
	}
	if len(provided.Keys) != len(required.Keys) {
		return false
	}
	for i := range provided.Keys {
		if provided.Keys[i] != required.Keys[i] && !equiv.Equivalent(provided.Keys[i], required.Keys[i]) {
			return false
		}
	}
	return true
}

func (p PhysicalProperties) hash(salt uint64) uint64 {
	h := indexHashAdd(salt^3, salt, uint64(p.Distribution.Kind))
	h = indexHashAdd(h, salt, uint64(p.Distribution.Partitions))
	h = indexHashAdd(h, salt, uint64(len(p.Distribution.Keys)))
	for _, key := range p.Distribution.Keys {
		h = indexHashAdd(h, salt, uint64(key))
	}
	h = indexHashAdd(h, salt, uint64(len(p.Ordering)))
	for _, term := range p.Ordering {
		h = indexHashAdd(h, salt, uint64(term.Column))
		h = indexHashAdd(h, salt, uint64(term.Direction))
		h = indexHashAdd(h, salt, uint64(boolByte(term.NullsFirst)))
	}
	return indexHashFinish(h)
}

const (
	fnv64Offset = uint64(14695981039346656037)
	fnv64Prime  = uint64(1099511628211)
)

func hashByte(hash uint64, value byte) uint64 {
	return (hash ^ uint64(value)) * fnv64Prime
}

func boolByte(value bool) byte {
	if value {
		return 1
	}
	return 0
}

func (p PhysicalProperties) String() string {
	var b strings.Builder
	b.WriteString(p.Distribution.Kind.String())
	if len(p.Distribution.Keys) != 0 {
		b.WriteByte('(')
		for i, key := range p.Distribution.Keys {
			if i != 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "c%d", key)
		}
		b.WriteByte(')')
	}
	if p.Distribution.Partitions != 0 {
		fmt.Fprintf(&b, "/%d", p.Distribution.Partitions)
	}
	if len(p.Ordering) != 0 {
		b.WriteString(" order(")
		for i, term := range p.Ordering {
			if i != 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "c%d", term.Column)
			if term.Direction == Descending {
				b.WriteString(" desc")
			} else {
				b.WriteString(" asc")
			}
			if term.NullsFirst {
				b.WriteString(" nulls-first")
			} else {
				b.WriteString(" nulls-last")
			}
		}
		b.WriteByte(')')
	}
	return b.String()
}

// Cost is a multidimensional, non-negative physical cost. Memory is peak live
// bytes and composes with max; the other dimensions compose additively.
type Cost struct {
	Startup float64
	CPU     float64
	IO      float64
	Network float64
	Memory  float64
}

func (c Cost) valid() bool {
	return finiteNonNegative(c.Startup) && finiteNonNegative(c.CPU) &&
		finiteNonNegative(c.IO) && finiteNonNegative(c.Network) &&
		finiteNonNegative(c.Memory)
}

func finiteNonNegative(v float64) bool {
	return v >= 0 && !math.IsNaN(v) && !math.IsInf(v, 0)
}

// Plus composes sequential/operator costs without double-counting peak memory.
// A physical model uses CostComposer when children are concurrently live or
// other dimensions follow an operator-specific critical path.
func (c Cost) Plus(other Cost) Cost {
	return Cost{
		Startup: c.Startup + other.Startup,
		CPU:     c.CPU + other.CPU,
		IO:      c.IO + other.IO,
		Network: c.Network + other.Network,
		Memory:  max(c.Memory, other.Memory),
	}
}

// Objective turns the cost vector into a workload-specific score while
// retaining a hard memory feasibility bound.
type Objective struct {
	StartupWeight float64
	CPUWeight     float64
	IOWeight      float64
	NetworkWeight float64
	MemoryWeight  float64
	MaxMemory     float64
}

// DefaultObjective favors avoiding network movement and IO, then CPU. Memory
// remains visible but is primarily controlled by MaxMemory when configured.
func DefaultObjective() Objective {
	return Objective{
		StartupWeight: 2,
		CPUWeight:     1,
		IOWeight:      4,
		NetworkWeight: 8,
		MemoryWeight:  1.0 / (64 << 20),
	}
}

func (o Objective) withDefaults() Objective {
	if o.StartupWeight == 0 && o.CPUWeight == 0 && o.IOWeight == 0 &&
		o.NetworkWeight == 0 && o.MemoryWeight == 0 {
		defaults := DefaultObjective()
		defaults.MaxMemory = o.MaxMemory
		return defaults
	}
	return o
}

func (o Objective) valid() bool {
	return finiteNonNegative(o.StartupWeight) && finiteNonNegative(o.CPUWeight) &&
		finiteNonNegative(o.IOWeight) && finiteNonNegative(o.NetworkWeight) &&
		finiteNonNegative(o.MemoryWeight) && finiteNonNegative(o.MaxMemory)
}

func (o Objective) feasible(cost Cost) bool {
	return cost.valid() && (o.MaxMemory <= 0 || cost.Memory <= o.MaxMemory)
}

// Score returns the scalar objective value used to compare feasible plans.
func (o Objective) Score(cost Cost) float64 {
	o = o.withDefaults()
	return o.scoreNormalized(cost)
}

// scoreNormalized computes the weighted objective score assuming o has already
// been normalized via withDefaults().
func (o Objective) scoreNormalized(cost Cost) float64 {
	return cost.Startup*o.StartupWeight + cost.CPU*o.CPUWeight +
		cost.IO*o.IOWeight + cost.Network*o.NetworkWeight +
		cost.Memory*o.MemoryWeight
}
