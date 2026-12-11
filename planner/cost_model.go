package planner

import (
	"fmt"
	"math"
	"slices"
)

// CostConfig holds hardware-grounded distributed cost weights capturing CPU
// operator work, page IO, memory/spill penalties, and distributed network
// transfer + RPC round-trip overhead.
type CostConfig struct {
	// CPU per-row weights.
	SeqScanRowCPU   float64
	IndexProbeCPU   float64
	FilterEvalCPU   float64
	ProjectRowCPU   float64
	HashBuildRowCPU float64
	HashProbeRowCPU float64
	MergeJoinRowCPU float64
	SortCompareCPU  float64
	AggRowCPU       float64

	// IO weights.
	PageBytes    float64
	SeqPageIO    float64
	RandomPageIO float64

	// Network & distributed coordination weights.
	NetworkByteCost        float64
	NetworkRPCRoundTrip    float64
	BroadcastFanoutPenalty float64

	// Memory & spill thresholds.
	WorkMemBytes      float64
	SpillIOMultiplier float64
	MaxBroadcastBytes float64

	// Default shard count when distribution leaves Partitions unspecified.
	DefaultShards uint32
}

// DefaultCostConfig returns calibrated defaults for a distributed NVMe +
// 10GbE cluster.
func DefaultCostConfig() CostConfig {
	return CostConfig{
		SeqScanRowCPU:          1.0,
		IndexProbeCPU:          3.5,
		FilterEvalCPU:          0.25,
		ProjectRowCPU:          0.15,
		HashBuildRowCPU:        1.8,
		HashProbeRowCPU:        1.0,
		MergeJoinRowCPU:        1.1,
		SortCompareCPU:         0.6,
		AggRowCPU:              1.2,
		PageBytes:              8192,
		SeqPageIO:              1.0,
		RandomPageIO:           4.0,
		NetworkByteCost:        0.04,
		NetworkRPCRoundTrip:    250.0,
		BroadcastFanoutPenalty: 1.15,
		WorkMemBytes:           64 << 20,
		SpillIOMultiplier:      3.5,
		MaxBroadcastBytes:      16 << 20,
		DefaultShards:          4,
	}
}

func (c CostConfig) withDefaults() CostConfig {
	d := DefaultCostConfig()
	if c.SeqScanRowCPU <= 0 {
		c.SeqScanRowCPU = d.SeqScanRowCPU
	}
	if c.IndexProbeCPU <= 0 {
		c.IndexProbeCPU = d.IndexProbeCPU
	}
	if c.FilterEvalCPU <= 0 {
		c.FilterEvalCPU = d.FilterEvalCPU
	}
	if c.ProjectRowCPU <= 0 {
		c.ProjectRowCPU = d.ProjectRowCPU
	}
	if c.HashBuildRowCPU <= 0 {
		c.HashBuildRowCPU = d.HashBuildRowCPU
	}
	if c.HashProbeRowCPU <= 0 {
		c.HashProbeRowCPU = d.HashProbeRowCPU
	}
	if c.MergeJoinRowCPU <= 0 {
		c.MergeJoinRowCPU = d.MergeJoinRowCPU
	}
	if c.SortCompareCPU <= 0 {
		c.SortCompareCPU = d.SortCompareCPU
	}
	if c.AggRowCPU <= 0 {
		c.AggRowCPU = d.AggRowCPU
	}
	if c.PageBytes <= 0 {
		c.PageBytes = d.PageBytes
	}
	if c.SeqPageIO <= 0 {
		c.SeqPageIO = d.SeqPageIO
	}
	if c.RandomPageIO <= 0 {
		c.RandomPageIO = d.RandomPageIO
	}
	if c.NetworkByteCost <= 0 {
		c.NetworkByteCost = d.NetworkByteCost
	}
	if c.NetworkRPCRoundTrip <= 0 {
		c.NetworkRPCRoundTrip = d.NetworkRPCRoundTrip
	}
	if c.BroadcastFanoutPenalty <= 0 {
		c.BroadcastFanoutPenalty = d.BroadcastFanoutPenalty
	}
	if c.WorkMemBytes <= 0 {
		c.WorkMemBytes = d.WorkMemBytes
	}
	if c.SpillIOMultiplier <= 0 {
		c.SpillIOMultiplier = d.SpillIOMultiplier
	}
	if c.MaxBroadcastBytes <= 0 {
		c.MaxBroadcastBytes = d.MaxBroadcastBytes
	}
	if c.DefaultShards == 0 {
		c.DefaultShards = d.DefaultShards
	}
	return c
}

// spillPenalty returns extra IO and CPU cost when an operator's working state
// exceeds WorkMemBytes (modeling external hash / merge-sort disk spilling).
func (c CostConfig) spillPenalty(memBytes float64) (extraIO, extraCPU float64) {
	if memBytes <= c.WorkMemBytes || c.WorkMemBytes <= 0 {
		return 0, 0
	}
	overflowBytes := memBytes - c.WorkMemBytes
	pages := math.Ceil(overflowBytes / c.PageBytes)
	// Two passes (write partition/run + read back) scaled by SpillIOMultiplier.
	extraIO = pages * 2.0 * c.SeqPageIO * c.SpillIOMultiplier
	extraCPU = overflowBytes / 64.0 * 0.5
	return extraIO, extraCPU
}

// CatalogFilter describes one single-column predicate evaluated against a
// published TableStatistic.
type CatalogFilter struct {
	Path      string
	Op        JoinFilterOp
	Values    []string // canonical JSON scalars for Eq / In
	LowerJSON string   // canonical JSON scalar for Gt / Gte / Between
	UpperJSON string   // canonical JSON scalar for Lt / Lte / Between
}

type catalogRangeBound struct {
	hasLo     bool
	loVal     string
	loInc     bool
	hasHi     bool
	hiVal     string
	hiInc     bool
	otherList []CatalogFilter
}

// EstimateTableSelectivity estimates the combined selectivity of filters over
// stats using:
//  1. Published multi-column TableStatistics.Groups (exact tuple MCVs + joint NDV)
//  2. Merged single-column range bounds (e.g. x >= lo AND x < hi -> [lo, hi))
//  3. Equi-depth histograms & per-column heavy-hitter MCVs
//  4. Exponential backoff (s_1 * s_2^(1/2) * s_3^(1/4)...) across independent
//     or unmodeled column groups so multi-predicate queries do not collapse to 1 row.
func EstimateTableSelectivity(stats TableStatistic, filters []CatalogFilter) Estimate {
	if len(filters) == 0 {
		return ExactEstimate(1)
	}
	// Separate equality/IN predicates (candidates for multi-column Groups) from
	// range/null/inequality predicates.
	eqByPath := make(map[string][]string)
	var eqOrder []string
	ranges := make(map[string]*catalogRangeBound)
	var rangeOrder []string
	var misc []CatalogFilter

	for _, f := range filters {
		switch f.Op {
		case JoinFilterEq:
			// Unbound parameterized equality (e.g. col = $1): no literal bound at plan time.
			if len(f.Values) == 0 && f.LowerJSON == "" && f.UpperJSON == "" {
				misc = append(misc, f)
				continue
			}
			vals := f.Values
			if len(vals) == 0 && f.LowerJSON != "" {
				vals = []string{f.LowerJSON}
			} else if len(vals) == 0 && f.UpperJSON != "" {
				vals = []string{f.UpperJSON}
			}
			canon := canonicalizeNonNullScalars(vals)
			if len(canon) == 0 {
				// SQL `x = NULL` evaluates to UNKNOWN (never true).
				return ExactEstimate(0)
			}
			if _, seen := eqByPath[f.Path]; !seen {
				eqOrder = append(eqOrder, f.Path)
				eqByPath[f.Path] = canon
			} else {
				eqByPath[f.Path] = intersectCanonicalScalars(eqByPath[f.Path], canon)
				if len(eqByPath[f.Path]) == 0 {
					return ExactEstimate(0)
				}
			}
		case JoinFilterIn:
			vals := canonicalizeNonNullScalars(f.Values)
			if len(vals) == 0 {
				return ExactEstimate(0)
			}
			if _, seen := eqByPath[f.Path]; !seen {
				eqOrder = append(eqOrder, f.Path)
				eqByPath[f.Path] = vals
			} else {
				eqByPath[f.Path] = intersectCanonicalScalars(eqByPath[f.Path], vals)
				if len(eqByPath[f.Path]) == 0 {
					return ExactEstimate(0)
				}
			}
		case JoinFilterLt, JoinFilterLte, JoinFilterGt, JoinFilterGte, JoinFilterBetween:
			rb, ok := ranges[f.Path]
			if !ok {
				rb = &catalogRangeBound{}
				ranges[f.Path] = rb
				rangeOrder = append(rangeOrder, f.Path)
			}
			switch f.Op {
			case JoinFilterLt, JoinFilterLte:
				if c, err := CanonicalScalarJSON(f.UpperJSON); err == nil {
					if c == "null" {
						return ExactEstimate(0)
					}
					tightenUpper(rb, c, f.Op == JoinFilterLte)
				} else {
					rb.otherList = append(rb.otherList, f)
				}
			case JoinFilterGt, JoinFilterGte:
				if c, err := CanonicalScalarJSON(f.LowerJSON); err == nil {
					if c == "null" {
						return ExactEstimate(0)
					}
					tightenLower(rb, c, f.Op == JoinFilterGte)
				} else {
					rb.otherList = append(rb.otherList, f)
				}
			case JoinFilterBetween:
				cLo, errLo := CanonicalScalarJSON(f.LowerJSON)
				cHi, errHi := CanonicalScalarJSON(f.UpperJSON)
				if errLo == nil && errHi == nil {
					if cLo == "null" || cHi == "null" {
						return ExactEstimate(0)
					}
					tightenLower(rb, cLo, true)
					tightenUpper(rb, cHi, true)
				} else {
					rb.otherList = append(rb.otherList, f)
				}
			}
		default:
			misc = append(misc, f)
		}
	}

	var factors []Estimate

	// 1. Evaluate equality/IN constraints using TableStatistics.Groups when available.
	if len(eqOrder) > 0 {
		constraints := make([]EqualityConstraint, 0, len(eqOrder))
		for _, p := range eqOrder {
			constraints = append(constraints, EqualityConstraint{Path: p, Values: eqByPath[p]})
		}
		if stats.HasGroups() && len(constraints) <= MaxStatisticsGroupColumns {
			if joint, ok := stats.ConjunctionSelectivity(constraints); ok {
				factors = append(factors, joint)
				constraints = nil
			}
		}
		for _, q := range constraints {
			col, ok := stats.Column(q.Path)
			if !ok {
				factors = append(factors, unknownEqualitySelectivity())
				continue
			}
			e := ExactEstimate(0)
			e.Confidence = col.Distinct().Confidence
			for _, v := range q.Values {
				x := col.EqualitySelectivityEstimate(v)
				e.Value += x.Value
				e.Lower += x.Lower
				e.Upper += x.Upper
				e.Confidence = min(e.Confidence, x.Confidence)
			}
			e.Value = min(1, e.Value)
			e.Lower = min(e.Value, e.Lower)
			e.Upper = min(1, max(e.Value, e.Upper))
			factors = append(factors, e)
		}
	}

	// 2. Evaluate merged per-column range intervals using equi-depth histograms.
	for _, path := range rangeOrder {
		rb := ranges[path]
		if rb.hasLo && rb.hasHi {
			if cmp, err := CompareCanonicalScalarJSON(rb.loVal, rb.hiVal); err == nil {
				if cmp > 0 || (cmp == 0 && (!rb.loInc || !rb.hiInc)) {
					return ExactEstimate(0)
				}
			}
		}
		col, hasCol := stats.Column(path)
		if rb.hasLo || rb.hasHi {
			factors = append(factors, estimateHistogramRange(col, hasCol, rb.hasLo, rb.loVal, rb.loInc, rb.hasHi, rb.hiVal, rb.hiInc))
		}
		for range rb.otherList {
			factors = append(factors, Estimate{Value: 0.33, Lower: 0, Upper: 1, Confidence: 0})
		}
	}

	// 3. Evaluate remaining predicates (unbound Eq, Neq, IsNull, IsNotNull, Other).
	for _, f := range misc {
		col, hasCol := stats.Column(f.Path)
		switch f.Op {
		case JoinFilterEq:
			// Unbound parameterized equality: estimate as (1 - nullFrac) / max(1, distinct).
			if hasCol {
				nonNull := max(0.0, 1.0-col.NullFraction())
				d := col.Distinct()
				valDistinct := max(1.0, d.Value)
				upDistinct := max(1.0, d.Upper)
				loDistinct := max(1.0, d.Lower)
				factors = append(factors, Estimate{
					Value:      min(1.0, nonNull/valDistinct),
					Lower:      min(1.0, nonNull/upDistinct),
					Upper:      min(1.0, nonNull/loDistinct),
					Confidence: d.Confidence,
				}.Normalize(0.1))
			} else {
				factors = append(factors, unknownEqualitySelectivity())
			}
		case JoinFilterIsNull:
			if hasCol {
				nf := col.NullFraction()
				factors = append(factors, ExactEstimate(nf))
			} else {
				factors = append(factors, Estimate{Value: 0.05, Lower: 0, Upper: 1, Confidence: 0})
			}
		case JoinFilterIsNotNull:
			if hasCol {
				factors = append(factors, ExactEstimate(max(0, 1-col.NullFraction())))
			} else {
				factors = append(factors, Estimate{Value: 0.95, Lower: 0, Upper: 1, Confidence: 0})
			}
		case JoinFilterNeq:
			if len(f.Values) > 0 && isNullScalarJSON(f.Values[0]) {
				return ExactEstimate(0)
			}
			if hasCol && len(f.Values) > 0 {
				v := f.Values[0]
				if c, err := CanonicalScalarJSON(v); err == nil {
					v = c
				}
				eq := col.EqualitySelectivityEstimate(v)
				nonNull := max(0, 1-col.NullFraction())
				factors = append(factors, Estimate{
					Value:      max(0, nonNull-eq.Value),
					Lower:      max(0, nonNull-eq.Upper),
					Upper:      max(0, nonNull-eq.Lower),
					Confidence: eq.Confidence,
				}.Normalize(0.9))
			} else if hasCol {
				nonNull := max(0, 1-col.NullFraction())
				d := col.Distinct()
				eqVal := nonNull / max(1.0, d.Value)
				factors = append(factors, Estimate{
					Value:      max(0, nonNull-eqVal),
					Lower:      max(0, nonNull-nonNull/max(1.0, d.Lower)),
					Upper:      max(0, nonNull-nonNull/max(1.0, d.Upper)),
					Confidence: d.Confidence,
				}.Normalize(0.9))
			} else {
				factors = append(factors, Estimate{Value: 0.9, Lower: 0, Upper: 1, Confidence: 0})
			}
		default:
			factors = append(factors, Estimate{Value: 0.5, Lower: 0, Upper: 1, Confidence: 0})
		}
	}

	if len(factors) == 0 {
		return ExactEstimate(1)
	}
	// Exponential backoff: sort most selective first, apply s1 * s2^(1/2) * s3^(1/4)...
	slices.SortFunc(factors, func(a, b Estimate) int {
		if a.Value < b.Value {
			return -1
		}
		if a.Value > b.Value {
			return 1
		}
		return 0
	})
	result := ExactEstimate(1)
	exp := 1.0
	for _, e := range factors {
		result.Value *= math.Pow(max(0, e.Value), exp)
		result.Lower *= math.Pow(max(0, e.Lower), exp)
		result.Upper *= math.Pow(max(0, e.Upper), exp)
		result.Confidence = min(result.Confidence, e.Confidence)
		exp *= 0.5
	}
	return result.Normalize(result.Value)
}

type histBucketInfo struct {
	index          uint32
	hasPrevUpper   bool
	prevUpper      string
	hasCurUpper    bool
	curUpper       string
	bucketMass     float64
	bucketDistinct float64
}

func findHistogramBucket(s ColumnStatistic, canonicalVal string) (histBucketInfo, bool) {
	if s.catalog == nil || int(s.index) >= len(s.catalog.columns) {
		return histBucketInfo{}, false
	}
	entry := s.catalog.columns[s.index]
	if entry.histCount == 0 {
		return histBucketInfo{}, false
	}
	lo, hi := uint32(0), entry.histCount
	for lo < hi {
		mid := lo + (hi-lo)/2
		bucket := s.catalog.histogram[entry.histBase+mid]
		comparison, err := CompareCanonicalScalarJSON(s.catalog.string(bucket.upper), canonicalVal)
		if err != nil {
			return histBucketInfo{}, false
		}
		if comparison < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	var info histBucketInfo
	info.index = lo
	prevFreq, prevDist := 0.0, 0.0
	if lo != 0 {
		prev := s.catalog.histogram[entry.histBase+lo-1]
		prevFreq = prev.frequency
		prevDist = prev.distinct
		info.hasPrevUpper = true
		info.prevUpper = s.catalog.string(prev.upper)
	}
	if lo < entry.histCount {
		cur := s.catalog.histogram[entry.histBase+lo]
		info.hasCurUpper = true
		info.curUpper = s.catalog.string(cur.upper)
		info.bucketMass = max(0, cur.frequency-prevFreq)
		info.bucketDistinct = cur.distinct - prevDist
	} else {
		nonNull := max(prevFreq, 1-float64(entry.nullFraction))
		info.bucketMass = max(0, nonNull-prevFreq)
		info.bucketDistinct = entry.distinct.value - prevDist
	}
	if info.bucketDistinct <= 0 {
		if entry.distinct.value > 0 {
			info.bucketDistinct = max(1, entry.distinct.value/float64(max(1, entry.histCount)))
		} else {
			info.bucketDistinct = 10
		}
	}
	return info, true
}

func estimateHistogramRange(
	col ColumnStatistic,
	hasCol bool,
	hasLo bool, loVal string, loInc bool,
	hasHi bool, hiVal string, hiInc bool,
) Estimate {
	if (hasLo && isNullScalarJSON(loVal)) || (hasHi && isNullScalarJSON(hiVal)) {
		return ExactEstimate(0)
	}
	if !hasCol || col.HistogramCount() == 0 {
		if hasLo && hasHi {
			if cmp, err := CompareCanonicalScalarJSON(loVal, hiVal); err == nil {
				if cmp > 0 || (cmp == 0 && (!loInc || !hiInc)) {
					return ExactEstimate(0)
				}
				if cmp == 0 && loInc && hiInc && hasCol {
					return col.EqualitySelectivityEstimate(loVal)
				}
			}
			return Estimate{Value: 0.25, Lower: 0, Upper: 1, Confidence: 0}
		}
		return Estimate{Value: 1.0 / 3, Lower: 0, Upper: 1, Confidence: 0}
	}
	nonNull := max(0, 1-col.NullFraction())
	switch {
	case hasLo && hasHi:
		if cmp, err := CompareCanonicalScalarJSON(loVal, hiVal); err == nil {
			if cmp > 0 || (cmp == 0 && (!loInc || !hiInc)) {
				return ExactEstimate(0)
			}
			if cmp == 0 && loInc && hiInc {
				return col.EqualitySelectivityEstimate(loVal)
			}
		}
		hiEst := col.LessThanSelectivityEstimate(hiVal, hiInc)
		loEst := col.LessThanSelectivityEstimate(loVal, !loInc)
		diff := hiEst.Value - loEst.Value
		if diff <= 0 {
			// Intra-bucket range: both bounds land in the same histogram bucket
			// so midpoint subtraction cancels to 0. Estimate within-bucket mass
			// via linear interpolation (when bucket lower+upper bounds exist)
			// or fractional bucket mass, floored at one distinct value's share.
			if bInfo, ok := findHistogramBucket(col, hiVal); ok && bInfo.bucketMass > 0 {
				unit := min(bInfo.bucketMass, bInfo.bucketMass/max(1.0, bInfo.bucketDistinct))
				val := clampSelectivity(bInfo.bucketMass*0.25, unit, bInfo.bucketMass)
				if bInfo.hasPrevUpper && bInfo.hasCurUpper {
					if loFrac, okLo := interpolateRangeFraction(bInfo.prevUpper, bInfo.curUpper, loVal); okLo {
						if hiFrac, okHi := interpolateRangeFraction(bInfo.prevUpper, bInfo.curUpper, hiVal); okHi {
							span := max(0.0, hiFrac-loFrac)
							val = clampSelectivity(bInfo.bucketMass*span, unit, bInfo.bucketMass)
						}
					}
				}
				val = clampSelectivity(val, 0, nonNull)
				hi := clampSelectivity(bInfo.bucketMass, val, nonNull)
				return Estimate{
					Value: val, Lower: 0, Upper: hi,
					Confidence: min(hiEst.Confidence, loEst.Confidence),
				}.Normalize(val)
			}
		}
		val := clampSelectivity(diff, 0, nonNull)
		lo := clampSelectivity(hiEst.Lower-loEst.Upper, 0, val)
		hi := clampSelectivity(hiEst.Upper-loEst.Lower, val, nonNull)
		return Estimate{
			Value: val, Lower: lo, Upper: hi,
			Confidence: min(hiEst.Confidence, loEst.Confidence),
		}.Normalize(val)
	case hasHi:
		return col.LessThanSelectivityEstimate(hiVal, hiInc)
	default:
		ltEst := col.LessThanSelectivityEstimate(loVal, !loInc)
		val := clampSelectivity(nonNull-ltEst.Value, 0, nonNull)
		lo := clampSelectivity(nonNull-ltEst.Upper, 0, val)
		hi := clampSelectivity(nonNull-ltEst.Lower, val, nonNull)
		return Estimate{
			Value: val, Lower: lo, Upper: hi,
			Confidence: ltEst.Confidence,
		}.Normalize(val)
	}
}

func canonicalizeNonNullScalars(vals []string) []string {
	out := make([]string, 0, len(vals))
	for _, v := range vals {
		if c, err := CanonicalScalarJSON(v); err == nil {
			v = c
		}
		if v == "null" {
			continue
		}
		if !slices.Contains(out, v) {
			out = append(out, v)
		}
	}
	return out
}

func intersectCanonicalScalars(a, b []string) []string {
	var out []string
	for _, x := range a {
		if slices.Contains(b, x) {
			out = append(out, x)
		}
	}
	return out
}

func tightenLower(rb *catalogRangeBound, val string, inc bool) {
	if !rb.hasLo {
		rb.hasLo, rb.loVal, rb.loInc = true, val, inc
		return
	}
	cmp, err := CompareCanonicalScalarJSON(val, rb.loVal)
	if err != nil {
		return
	}
	if cmp > 0 || (cmp == 0 && !inc) {
		rb.loVal, rb.loInc = val, inc
	}
}

func tightenUpper(rb *catalogRangeBound, val string, inc bool) {
	if !rb.hasHi {
		rb.hasHi, rb.hiVal, rb.hiInc = true, val, inc
		return
	}
	cmp, err := CompareCanonicalScalarJSON(val, rb.hiVal)
	if err != nil {
		return
	}
	if cmp < 0 || (cmp == 0 && !inc) {
		rb.hiVal, rb.hiInc = val, inc
	}
}

// EstimateJoinCardinalityAdvanced computes skew-aware, PK-FK / unique-key
// aware join cardinality for any join type (Inner, Left, Right, Full, Semi,
// Anti, Cross) using MCV overlap + containment + exponential backoff for
// multi-key joins.
func EstimateJoinCardinalityAdvanced(
	leftRows, rightRows float64,
	relations []JoinRelationSpec,
	edges []JoinEdgeInput,
	joinType JoinType,
	leftMask, rightMask RelMask,
) float64 {
	return estimateJoinCardinalityAdvancedSets(
		leftRows, rightRows, relations, edges, joinType,
		ColSet{low: uint64(leftMask)}, ColSet{low: uint64(rightMask)},
	)
}

func estimateJoinCardinalityAdvancedSets(
	leftRows, rightRows float64,
	relations []JoinRelationSpec,
	edges []JoinEdgeInput,
	joinType JoinType,
	leftSet, rightSet ColSet,
) float64 {
	if leftRows <= 0 {
		if joinType == JoinRight || joinType == JoinFull {
			return max(0, rightRows)
		}
		return 0
	}
	if rightRows <= 0 {
		if joinType == JoinLeft || joinType == JoinFull || joinType == JoinAnti {
			return max(0, leftRows)
		}
		return 0
	}
	if len(edges) == 0 {
		switch joinType {
		case JoinSemi:
			return leftRows
		case JoinAnti:
			return 0
		default:
			return leftRows * rightRows
		}
	}

	// Only collect single-relation join key columns when that side is a single
	// relation with UniqueKeys (avoids per-step map allocations on the hot path).
	singleLIdx, singleRIdx := -1, -1
	if leftSet.Len() == 1 {
		if c, ok := leftSet.First(); ok && int(c) < len(relations) && len(relations[c].UniqueKeys) > 0 {
			singleLIdx = int(c)
		}
	}
	if rightSet.Len() == 1 {
		if c, ok := rightSet.First(); ok && int(c) < len(relations) && len(relations[c].UniqueKeys) > 0 {
			singleRIdx = int(c)
		}
	}
	var lSingleBuf, rSingleBuf [4]string
	lSingleCols, rSingleCols := lSingleBuf[:0], rSingleBuf[:0]
	var edgeSelsBuf [4]float64
	edgeSels := edgeSelsBuf[:0]
	maxLeftNullFrac := 0.0
	maxRightNullFrac := 0.0
	minSemiRatio := 1.0

	for _, e := range edges {
		lRelIdx, lColName, rRelIdx, rColName := e.Left, e.LeftCol, e.Right, e.RightCol
		if lRelIdx >= 0 && !leftSet.Contains(ColumnID(lRelIdx)) && rightSet.Contains(ColumnID(lRelIdx)) {
			lRelIdx, lColName, rRelIdx, rColName = rRelIdx, rColName, lRelIdx, lColName
		}
		if lRelIdx < 0 || lRelIdx >= len(relations) || rRelIdx < 0 || rRelIdx >= len(relations) {
			continue
		}
		if lRelIdx == singleLIdx {
			lSingleCols = append(lSingleCols, lColName)
		}
		if rRelIdx == singleRIdx {
			rSingleCols = append(rSingleCols, rColName)
		}

		lSpec := relations[lRelIdx]
		rSpec := relations[rRelIdx]

		// Prefer rich StatisticsCatalog MCV-aware equijoin selectivity when both sides have it.
		if lSpec.HasTableStat && rSpec.HasTableStat {
			lStatCol, okL := lSpec.TableStat.Column(lColName)
			rStatCol, okR := rSpec.TableStat.Column(rColName)
			if okL && okR {
				nfL := lStatCol.NullFraction()
				nfR := rStatCol.NullFraction()
				if nfL > maxLeftNullFrac {
					maxLeftNullFrac = nfL
				}
				if nfR > maxRightNullFrac {
					maxRightNullFrac = nfR
				}
				est := lStatCol.EquiJoinSelectivity(rStatCol)
				// Scale selectivity if local filters shrank either side below its base NDV.
				lNDV := min(max(1, lStatCol.Distinct().Value), max(1, leftRows))
				rNDV := min(max(1, rStatCol.Distinct().Value), max(1, rightRows))
				semiR := min(1.0, rNDV/max(1.0, lNDV)) * (1.0 - nfL)
				if semiR < minSemiRatio {
					minSemiRatio = semiR
				}
				edgeSels = append(edgeSels, clampSelectivity(est.Value, 1.0/max(leftRows*rightRows, 1.0), 1.0))
				continue
			}
		}

		// Fallback to JoinTableStats HLL NDV + null fraction + containment.
		lCol, hasL := lSpec.Stats.Column(lColName)
		rCol, hasR := rSpec.Stats.Column(rColName)
		var ndvL, ndvR, nfL, nfR float64
		if hasL && lCol.DistinctEstimate > 0 {
			ndvL = float64(lCol.DistinctEstimate)
			nfL = lCol.NullFraction()
		} else {
			ndvL = max(1.0, leftRows)
		}
		if hasR && rCol.DistinctEstimate > 0 {
			ndvR = float64(rCol.DistinctEstimate)
			nfR = rCol.NullFraction()
		} else {
			ndvR = max(1.0, rightRows)
		}
		if nfL > maxLeftNullFrac {
			maxLeftNullFrac = nfL
		}
		if nfR > maxRightNullFrac {
			maxRightNullFrac = nfR
		}
		if lSpec.HasStats && lSpec.Stats.RowCount > 0 && ndvL > leftRows {
			ndvL = max(1.0, leftRows)
		}
		if rSpec.HasStats && rSpec.Stats.RowCount > 0 && ndvR > rightRows {
			ndvR = max(1.0, rightRows)
		}
		semiR := min(1.0, ndvR/max(1.0, ndvL)) * (1.0 - nfL)
		if semiR < minSemiRatio {
			minSemiRatio = semiR
		}
		denom := max(1.0, max(ndvL, ndvR))
		sel := (1.0 - nfL) * (1.0 - nfR) / denom
		edgeSels = append(edgeSels, clampSelectivity(sel, 1.0/max(leftRows*rightRows, 1.0), 1.0))
	}

	// Combine multi-key equijoin selectivities with exponential backoff.
	combinedSel := CombineSelectivitiesBackoff(edgeSels)
	innerRows := leftRows * rightRows * combinedSel

	// Check PK-FK / unique-key cardinality bounds:
	// If right is a single relation whose unique key is covered by the equijoin
	// keys, each non-null left row matches at most ONE right row!
	if singleRIdx >= 0 && relationKeyCovered(relations[singleRIdx].UniqueKeys, rSingleCols) {
		pkBound := leftRows * max(0, 1-maxLeftNullFrac)
		if innerRows > pkBound {
			innerRows = pkBound
		}
	}
	if singleLIdx >= 0 && relationKeyCovered(relations[singleLIdx].UniqueKeys, lSingleCols) {
		pkBound := rightRows * max(0, 1-maxRightNullFrac)
		if innerRows > pkBound {
			innerRows = pkBound
		}
	}

	if innerRows < 1.0 && len(edges) > 0 {
		innerRows = 1.0
	}

	switch joinType {
	case JoinInner, JoinCross:
		return innerRows
	case JoinLeft:
		return max(leftRows, innerRows)
	case JoinRight:
		return max(rightRows, innerRows)
	case JoinFull:
		matched := min(innerRows, min(leftRows, rightRows))
		return max(max(leftRows, rightRows), leftRows+rightRows-matched)
	case JoinSemi:
		semi := min(leftRows, max(1.0, leftRows*minSemiRatio))
		return min(semi, innerRows)
	case JoinAnti:
		semi := min(leftRows, max(0, leftRows*minSemiRatio))
		return max(1.0, leftRows-semi)
	default:
		return innerRows
	}
}

func relationKeyCovered(uniqueKeys [][]string, joinCols []string) bool {
	if len(uniqueKeys) == 0 || len(joinCols) == 0 {
		return false
	}
	for _, uk := range uniqueKeys {
		if len(uk) == 0 {
			continue
		}
		allPresent := true
		for _, k := range uk {
			if !slices.Contains(joinCols, k) {
				allPresent = false
				break
			}
		}
		if allPresent {
			return true
		}
	}
	return false
}

// DistributedPlanModel is a complete Cascades planner.Model + PropertySatisfier
// built on CostConfig and RelMemoCatalog. It supports physical distribution and
// ordering requirements, FD/Equiv-aware property satisfaction, automatic
// Exchange/Broadcast/Gather/MergeGather/Sort/TopK enforcers, and hardware-
// grounded CPU + IO + Network + Memory/Spill costs.
type DistributedPlanModel struct {
	Catalog *RelMemoCatalog
	Config  CostConfig
}

// NewDistributedPlanModel creates a Cascades cost model backed by catalog.
func NewDistributedPlanModel(catalog *RelMemoCatalog, cfg CostConfig) *DistributedPlanModel {
	return &DistributedPlanModel{
		Catalog: catalog,
		Config:  cfg.withDefaults(),
	}
}

func (m *DistributedPlanModel) IsPhysical(expr Expression) bool {
	return expr.Op.IsBuiltInPhysical()
}

// Satisfies implements PropertySatisfier using functional dependencies and
// equivalence classes from the memo group's LogicalProperties.
func (m *DistributedPlanModel) Satisfies(
	memo *Memo,
	group GroupID,
	provided PhysicalProperties,
	required PhysicalProperties,
) bool {
	logical, ok := memo.logicalOK(group)
	if !ok {
		return provided.Satisfies(required)
	}
	return provided.SatisfiesWithLogical(required, logical)
}

func (m *DistributedPlanModel) ChildPropertyAlternatives(
	memo *Memo,
	_ GroupID,
	_ ExprID,
	expr Expression,
	required PhysicalProperties,
) ([][]PhysicalProperties, error) {
	meta, _ := m.Catalog.Get(expr.Private)
	shards := m.Config.DefaultShards
	if meta != nil && meta.Distribution.Partitions > 0 {
		shards = meta.Distribution.Partitions
	}
	anyProp := PhysicalProperties{Distribution: Distribution{Kind: DistributionAny}}

	switch expr.Op {
	case OpTableScan, OpIndexScan, OpRemoteQuery, OpEmpty, OpValues:
		return [][]PhysicalProperties{nil}, nil

	case OpFilter, OpProject, OpLimit:
		return [][]PhysicalProperties{{anyProp}}, nil

	case OpSort, OpTopK:
		return [][]PhysicalProperties{{anyProp}}, nil

	case OpSinglePhaseAggregate:
		if meta != nil && len(meta.GroupKeys) > 0 && shards > 1 {
			return [][]PhysicalProperties{
				{{Distribution: Distribution{Kind: DistributionSingleton}}},
				{{Distribution: Distribution{Kind: DistributionHash, Keys: slices.Clone(meta.GroupKeys), Partitions: shards}}},
			}, nil
		}
		return [][]PhysicalProperties{{{Distribution: Distribution{Kind: DistributionSingleton}}}}, nil

	case OpPartialAggregate:
		return [][]PhysicalProperties{{anyProp}}, nil

	case OpFinalAggregate:
		if meta != nil && len(meta.GroupKeys) > 0 && shards > 1 {
			return [][]PhysicalProperties{
				{{Distribution: Distribution{Kind: DistributionSingleton}}},
				{{Distribution: Distribution{Kind: DistributionHash, Keys: slices.Clone(meta.GroupKeys), Partitions: shards}}},
			}, nil
		}
		return [][]PhysicalProperties{{{Distribution: Distribution{Kind: DistributionSingleton}}}}, nil

	case OpColocatedJoin:
		if len(expr.Children) != 2 || meta == nil {
			return nil, nil
		}
		lKeys, rKeys := m.joinKeyColumns(memo, expr.Children[0], expr.Children[1], meta.Predicate)
		if len(lKeys) == 0 || len(lKeys) != len(rKeys) {
			return nil, nil
		}
		return [][]PhysicalProperties{
			{
				{Distribution: Distribution{Kind: DistributionHash, Keys: lKeys, Partitions: shards}},
				{Distribution: Distribution{Kind: DistributionHash, Keys: rKeys, Partitions: shards}},
			},
			{
				{Distribution: Distribution{Kind: DistributionSingleton}},
				{Distribution: Distribution{Kind: DistributionSingleton}},
			},
		}, nil

	case OpBroadcastJoin:
		if len(expr.Children) != 2 {
			return nil, nil
		}
		var alts [][]PhysicalProperties
		// Broadcasting right duplicates unmatched right rows on JoinRight and JoinFull.
		if meta == nil || (meta.JoinType != JoinRight && meta.JoinType != JoinFull) {
			alts = append(alts, []PhysicalProperties{
				anyProp, {Distribution: Distribution{Kind: DistributionReplicated}},
			})
		}
		// Broadcasting left is valid for Inner, Cross, and Right joins (never Left/Full/Semi/Anti).
		if meta == nil || meta.JoinType == JoinInner || meta.JoinType == JoinCross || meta.JoinType == JoinRight {
			alts = append(alts, []PhysicalProperties{
				{Distribution: Distribution{Kind: DistributionReplicated}}, anyProp,
			})
		}
		return alts, nil

	case OpShuffleJoin:
		if len(expr.Children) != 2 || meta == nil {
			return nil, nil
		}
		lKeys, rKeys := m.joinKeyColumns(memo, expr.Children[0], expr.Children[1], meta.Predicate)
		if len(lKeys) == 0 || len(lKeys) != len(rKeys) {
			return nil, nil
		}
		return [][]PhysicalProperties{{
			{Distribution: Distribution{Kind: DistributionHash, Keys: lKeys, Partitions: shards}},
			{Distribution: Distribution{Kind: DistributionHash, Keys: rKeys, Partitions: shards}},
		}}, nil

	case OpHashJoin, OpNestedLoopJoin, OpSemiHashJoin, OpAntiHashJoin:
		if len(expr.Children) != 2 {
			return nil, nil
		}
		return [][]PhysicalProperties{{
			{Distribution: Distribution{Kind: DistributionSingleton}},
			{Distribution: Distribution{Kind: DistributionSingleton}},
		}}, nil

	case OpMergeJoin:
		if len(expr.Children) != 2 || meta == nil {
			return nil, nil
		}
		lKeys, rKeys := m.joinKeyColumns(memo, expr.Children[0], expr.Children[1], meta.Predicate)
		if len(lKeys) == 0 || len(lKeys) != len(rKeys) {
			return nil, nil
		}
		lOrd := make([]OrderingColumn, len(lKeys))
		rOrd := make([]OrderingColumn, len(rKeys))
		for i := range lKeys {
			lOrd[i] = OrderingColumn{Column: lKeys[i], Direction: Ascending, NullsFirst: true}
			rOrd[i] = OrderingColumn{Column: rKeys[i], Direction: Ascending, NullsFirst: true}
		}
		return [][]PhysicalProperties{{
			{Distribution: Distribution{Kind: DistributionSingleton}, Ordering: lOrd},
			{Distribution: Distribution{Kind: DistributionSingleton}, Ordering: rOrd},
		}}, nil

	case OpIndexNestedLoopJoin:
		if len(expr.Children) != 2 || meta == nil {
			return nil, nil
		}
		// Inner (right) must be an indexed scan; request Any on outer & right.
		if !m.groupHasIndex(memo, expr.Children[1]) {
			return nil, nil
		}
		return [][]PhysicalProperties{{anyProp, anyProp}}, nil

	case OpUnionAll:
		reqs := make([]PhysicalProperties, len(expr.Children))
		for i := range reqs {
			reqs[i] = anyProp
		}
		return [][]PhysicalProperties{reqs}, nil

	default:
		_ = required
		return nil, nil
	}
}

func (m *DistributedPlanModel) Provided(
	_ *Memo,
	_ GroupID,
	_ ExprID,
	expr Expression,
	children []*Plan,
) (PhysicalProperties, error) {
	meta, _ := m.Catalog.Get(expr.Private)
	singleton := PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton, Partitions: 1}}

	switch expr.Op {
	case OpEmpty, OpValues:
		return singleton, nil
	case OpTableScan, OpRemoteQuery:
		dist := Distribution{Kind: DistributionSingleton, Partitions: 1}
		var ord []OrderingColumn
		if meta != nil {
			if meta.Distribution.Kind != DistributionAny {
				dist = meta.Distribution
			}
			ord = meta.Ordering
		}
		return PhysicalProperties{Distribution: dist, Ordering: ord}, nil
	case OpIndexScan:
		dist := Distribution{Kind: DistributionSingleton, Partitions: 1}
		var ord []OrderingColumn
		if meta != nil {
			if meta.Distribution.Kind != DistributionAny {
				dist = meta.Distribution
			}
			if len(meta.Indexes) > 0 {
				ord = meta.Indexes[0].Ordering
			} else {
				ord = meta.Ordering
			}
		}
		return PhysicalProperties{Distribution: dist, Ordering: ord}, nil
	case OpFilter, OpLimit:
		if len(children) == 1 {
			return children[0].Provided, nil
		}
		return singleton, nil
	case OpProject:
		if len(children) == 1 {
			return PhysicalProperties{Distribution: children[0].Provided.Distribution}, nil
		}
		return singleton, nil
	case OpSort, OpTopK:
		var ord []OrderingColumn
		if meta != nil {
			ord = meta.OrderBy
		}
		dist := Distribution{Kind: DistributionSingleton, Partitions: 1}
		if len(children) == 1 {
			dist = children[0].Provided.Distribution
		}
		return PhysicalProperties{Distribution: dist, Ordering: ord}, nil
	case OpSinglePhaseAggregate, OpPartialAggregate, OpFinalAggregate:
		if len(children) == 1 {
			return PhysicalProperties{Distribution: children[0].Provided.Distribution}, nil
		}
		return singleton, nil
	case OpColocatedJoin, OpShuffleJoin:
		if len(children) == 2 {
			return PhysicalProperties{Distribution: children[0].Provided.Distribution}, nil
		}
		return singleton, nil
	case OpBroadcastJoin:
		if len(children) == 2 {
			if children[1].Provided.Distribution.Kind == DistributionReplicated {
				return PhysicalProperties{Distribution: children[0].Provided.Distribution}, nil
			}
			return PhysicalProperties{Distribution: children[1].Provided.Distribution}, nil
		}
		return singleton, nil
	case OpMergeJoin:
		if len(children) == 2 {
			return PhysicalProperties{
				Distribution: children[0].Provided.Distribution,
				Ordering:     children[0].Provided.Ordering,
			}, nil
		}
		return singleton, nil
	case OpHashJoin, OpNestedLoopJoin, OpSemiHashJoin, OpAntiHashJoin:
		return singleton, nil
	case OpIndexNestedLoopJoin:
		if len(children) == 2 {
			return PhysicalProperties{
				Distribution: children[0].Provided.Distribution,
				Ordering:     children[0].Provided.Ordering,
			}, nil
		}
		return singleton, nil
	case OpUnionAll:
		if len(children) > 0 {
			allSingleton := true
			for _, c := range children {
				if c.Provided.Distribution.Kind != DistributionSingleton {
					allSingleton = false
					break
				}
			}
			if allSingleton {
				return singleton, nil
			}
			return PhysicalProperties{Distribution: Distribution{Kind: DistributionRandom, Partitions: m.Config.DefaultShards}}, nil
		}
		return singleton, nil
	default:
		return PhysicalProperties{}, fmt.Errorf("unknown physical operator %s", expr.Op)
	}
}

func (m *DistributedPlanModel) LocalCost(
	memo *Memo,
	group GroupID,
	_ ExprID,
	expr Expression,
	children []*Plan,
) (Cost, error) {
	cfg := m.Config
	logical, ok := memo.logicalOK(group)
	if !ok {
		return Cost{}, ErrInvalidMemo
	}
	outRows := logical.Rows.Normalize(1000).Value
	outWidth := max(8, logical.RowBytes.Normalize(128).Value)
	meta, _ := m.Catalog.Get(expr.Private)

	switch expr.Op {
	case OpEmpty, OpValues:
		return Cost{CPU: 0.1}, nil

	case OpTableScan, OpRemoteQuery:
		baseRows := outRows
		if meta != nil && meta.EstRows > baseRows {
			baseRows = meta.EstRows
		}
		pages := math.Ceil((baseRows * outWidth) / cfg.PageBytes)
		shards := max(1, float64(max(1, metaShards(meta))))
		return Cost{
			Startup: shards * cfg.NetworkRPCRoundTrip * 0.1,
			CPU:     baseRows * cfg.SeqScanRowCPU,
			IO:      pages * cfg.SeqPageIO,
			Memory:  min(baseRows*outWidth, 1<<20),
		}, nil

	case OpIndexScan:
		pages := math.Ceil((outRows * outWidth) / cfg.PageBytes)
		return Cost{
			Startup: cfg.RandomPageIO,
			CPU:     outRows * cfg.IndexProbeCPU,
			IO:      max(1, pages) * cfg.RandomPageIO * 0.5,
			Memory:  min(outRows*outWidth, 512<<10),
		}, nil

	case OpFilter:
		inRows := childRows(memo, children, 0, outRows)
		return Cost{CPU: inRows * cfg.FilterEvalCPU}, nil

	case OpProject:
		inRows := childRows(memo, children, 0, outRows)
		return Cost{CPU: inRows * cfg.ProjectRowCPU}, nil

	case OpLimit:
		return Cost{CPU: outRows * 0.05}, nil

	case OpSort:
		inRows := childRows(memo, children, 0, outRows)
		mem := inRows * outWidth
		spillIO, spillCPU := cfg.spillPenalty(mem)
		return Cost{
			Startup: inRows * math.Log2(max(2, inRows)) * cfg.SortCompareCPU,
			CPU:     inRows*math.Log2(max(2, inRows))*cfg.SortCompareCPU + spillCPU,
			IO:      spillIO,
			Memory:  mem,
		}, nil

	case OpTopK:
		inRows := childRows(memo, children, 0, outRows)
		k := max(1, outRows)
		if meta != nil && meta.Limit+meta.Offset > 0 {
			k = min(inRows, float64(meta.Limit+meta.Offset))
		}
		mem := k * outWidth
		return Cost{
			Startup: inRows * math.Log2(max(2, k)) * cfg.SortCompareCPU,
			CPU:     inRows * math.Log2(max(2, k)) * cfg.SortCompareCPU,
			Memory:  mem,
		}, nil

	case OpSinglePhaseAggregate, OpPartialAggregate, OpFinalAggregate:
		inRows := childRows(memo, children, 0, outRows)
		mem := outRows * (outWidth + 64)
		spillIO, spillCPU := cfg.spillPenalty(mem)
		return Cost{
			CPU:    inRows*cfg.AggRowCPU + spillCPU,
			IO:     spillIO,
			Memory: mem,
		}, nil

	case OpHashJoin, OpColocatedJoin, OpBroadcastJoin, OpShuffleJoin, OpSemiHashJoin, OpAntiHashJoin:
		lRows := childRows(memo, children, 0, 1000)
		rRows := childRows(memo, children, 1, 1000)
		lWidth := childWidth(memo, children, 0, 64)
		rWidth := childWidth(memo, children, 1, 64)
		buildRows, probeRows, buildWidth := rRows, lRows, rWidth
		if lRows < rRows && expr.Op != OpSemiHashJoin && expr.Op != OpAntiHashJoin {
			buildRows, probeRows, buildWidth = lRows, rRows, lWidth
		}
		hashMem := buildRows * (buildWidth + 32)
		spillIO, spillCPU := cfg.spillPenalty(hashMem)
		return Cost{
			Startup: buildRows * cfg.HashBuildRowCPU,
			CPU:     buildRows*cfg.HashBuildRowCPU + probeRows*cfg.HashProbeRowCPU + outRows*0.2 + spillCPU,
			IO:      spillIO,
			Memory:  hashMem,
		}, nil

	case OpMergeJoin:
		lRows := childRows(memo, children, 0, 1000)
		rRows := childRows(memo, children, 1, 1000)
		return Cost{
			CPU:    (lRows + rRows + outRows) * cfg.MergeJoinRowCPU,
			Memory: outWidth * 64,
		}, nil

	case OpNestedLoopJoin:
		lRows := childRows(memo, children, 0, 1000)
		rRows := childRows(memo, children, 1, 1000)
		return Cost{
			CPU:    lRows * rRows * cfg.FilterEvalCPU,
			Memory: outWidth * 16,
		}, nil

	case OpIndexNestedLoopJoin:
		lRows := childRows(memo, children, 0, 100)
		rWidth := childWidth(memo, children, 1, 64)
		return Cost{
			CPU:     lRows * cfg.IndexProbeCPU * 2.0,
			IO:      lRows * cfg.RandomPageIO * 0.25,
			Network: lRows * rWidth * cfg.NetworkByteCost * 0.1,
			Memory:  rWidth * 64,
		}, nil

	case OpUnionAll:
		return Cost{CPU: outRows * 0.1}, nil

	default:
		return Cost{}, fmt.Errorf("unknown physical operator %s", expr.Op)
	}
}

func (m *DistributedPlanModel) Enforcers(
	memo *Memo,
	group GroupID,
	provided PhysicalProperties,
	required PhysicalProperties,
) ([]EnforcerChain, error) {
	cfg := m.Config
	logical, ok := memo.logicalOK(group)
	if !ok {
		return nil, ErrInvalidMemo
	}
	rows := logical.Rows.Normalize(1000).Value
	width := max(8, logical.RowBytes.Normalize(128).Value)
	totalBytes := rows * width
	shards := float64(max(1, provided.Distribution.Partitions))
	if provided.Distribution.Partitions == 0 {
		shards = float64(cfg.DefaultShards)
	}

	var chains []EnforcerChain

	// Case 1: Distribution mismatch.
	distOK := distributionSatisfiesEquiv(provided.Distribution, required.Distribution, logical.Equiv)
	if !distOK {
		switch required.Distribution.Kind {
		case DistributionReplicated:
			if totalBytes <= cfg.MaxBroadcastBytes {
				fanout := max(1, shards-1)
				if provided.Distribution.Kind == DistributionSingleton {
					fanout = float64(cfg.DefaultShards)
				}
				netCost := totalBytes * fanout * cfg.NetworkByteCost * cfg.BroadcastFanoutPenalty
				var broadcastOrd []OrderingColumn
				if provided.Distribution.Kind == DistributionSingleton {
					broadcastOrd = provided.Ordering
				}
				broadcast := Enforcer{
					Op:       OpBroadcast,
					Provided: PhysicalProperties{Distribution: required.Distribution, Ordering: broadcastOrd},
					Cost: Cost{
						Startup: cfg.NetworkRPCRoundTrip,
						CPU:     rows * 0.2,
						Network: netCost,
						Memory:  totalBytes,
					},
				}
				if len(required.Ordering) == 0 || broadcast.Provided.SatisfiesWithLogical(required, logical) {
					chains = append(chains, EnforcerChain{broadcast})
				} else {
					sortEnf := m.makeSortEnforcer(rows, width, required)
					chains = append(chains, EnforcerChain{broadcast, sortEnf})
				}
			}

		case DistributionHash, DistributionRange:
			targetShards := float64(max(1, required.Distribution.Partitions))
			netCost := totalBytes * cfg.NetworkByteCost
			repart := Enforcer{
				Op:       OpRepartition,
				Provided: PhysicalProperties{Distribution: required.Distribution},
				Cost: Cost{
					Startup: cfg.NetworkRPCRoundTrip,
					CPU:     rows * 0.5,
					Network: netCost,
					Memory:  width * targetShards * 64,
				},
			}
			if len(required.Ordering) == 0 {
				chains = append(chains, EnforcerChain{repart})
			} else {
				sortEnf := m.makeSortEnforcer(rows, width, required)
				chains = append(chains, EnforcerChain{repart, sortEnf})
			}

		case DistributionSingleton:
			netCost := totalBytes * cfg.NetworkByteCost
			// If partitions are locally ordered on required.Ordering, MergeGather avoids full re-sort!
			orderOnlyProv := PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}, Ordering: provided.Ordering}
			orderOnlyReq := PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}, Ordering: required.Ordering}
			if len(required.Ordering) > 0 && orderOnlyProv.SatisfiesWithLogical(orderOnlyReq, logical) {
				chains = append(chains, EnforcerChain{{
					Op:       OpMergeGather,
					Provided: required,
					Cost: Cost{
						Startup: cfg.NetworkRPCRoundTrip,
						CPU:     rows * math.Log2(max(2, shards)) * cfg.SortCompareCPU,
						Network: netCost,
						Memory:  width * shards * 16,
					},
				}})
			}
			gather := Enforcer{
				Op:       OpGather,
				Provided: PhysicalProperties{Distribution: required.Distribution},
				Cost: Cost{
					Startup: cfg.NetworkRPCRoundTrip,
					CPU:     rows * 0.2,
					Network: netCost,
					Memory:  width * shards,
				},
			}
			if len(required.Ordering) == 0 {
				chains = append(chains, EnforcerChain{gather})
			} else {
				sortEnf := m.makeSortEnforcer(rows, width, required)
				chains = append(chains, EnforcerChain{gather, sortEnf})
			}
		}
		return chains, nil
	}

	// Case 2: Distribution already satisfied, only Ordering needs a Sort enforcer.
	if len(required.Ordering) > 0 {
		target := PhysicalProperties{
			Distribution: provided.Distribution,
			Ordering:     required.Ordering,
		}
		chains = append(chains, EnforcerChain{m.makeSortEnforcer(rows, width, target)})
	}
	return chains, nil
}

func (m *DistributedPlanModel) makeSortEnforcer(rows, width float64, target PhysicalProperties) Enforcer {
	mem := rows * width
	spillIO, spillCPU := m.Config.spillPenalty(mem)
	sortCPU := rows * math.Log2(max(2, rows)) * m.Config.SortCompareCPU
	return Enforcer{
		Op:       OpSort,
		Provided: target,
		Cost: Cost{
			Startup: sortCPU,
			CPU:     sortCPU + spillCPU,
			IO:      spillIO,
			Memory:  mem,
		},
	}
}

func (m *DistributedPlanModel) joinKeyColumns(memo *Memo, leftGroup, rightGroup GroupID, pred *Pred) ([]ColumnID, []ColumnID) {
	if pred == nil {
		return nil, nil
	}
	lLog, okL := memo.logicalOK(leftGroup)
	rLog, okR := memo.logicalOK(rightGroup)
	if !okL || !okR {
		return nil, nil
	}
	lCols := lLog.EffectiveOutputCols()
	rCols := rLog.EffectiveOutputCols()
	var lKeys, rKeys []ColumnID
	for _, c := range SplitConjuncts(pred) {
		if c.Kind != PredColEq {
			continue
		}
		if lCols.Contains(c.Col) && rCols.Contains(c.RightCol) {
			if !slices.Contains(lKeys, c.Col) && !slices.Contains(rKeys, c.RightCol) {
				lKeys = append(lKeys, c.Col)
				rKeys = append(rKeys, c.RightCol)
			}
		} else if rCols.Contains(c.Col) && lCols.Contains(c.RightCol) {
			if !slices.Contains(lKeys, c.RightCol) && !slices.Contains(rKeys, c.Col) {
				lKeys = append(lKeys, c.RightCol)
				rKeys = append(rKeys, c.Col)
			}
		}
	}
	return lKeys, rKeys
}

func (m *DistributedPlanModel) groupHasIndex(memo *Memo, group GroupID) bool {
	if memo == nil || int(group) >= len(memo.groups) {
		return false
	}
	for id := memo.groups[group].firstExpression; id != NoExpr; id = memo.expressions[id].next {
		e := memo.expressions[id].expr
		if e.Op == OpIndexScan {
			return true
		}
		if e.Op == OpLogicalScan {
			if meta, ok := m.Catalog.Get(e.Private); ok && len(meta.Indexes) > 0 {
				return true
			}
		}
	}
	return false
}

func childRows(memo *Memo, children []*Plan, idx int, fallback float64) float64 {
	if idx >= len(children) || children[idx] == nil {
		return fallback
	}
	if l, ok := memo.logicalOK(children[idx].Group); ok {
		return l.Rows.Normalize(fallback).Value
	}
	return fallback
}

func childWidth(memo *Memo, children []*Plan, idx int, fallback float64) float64 {
	if idx >= len(children) || children[idx] == nil {
		return fallback
	}
	if l, ok := memo.logicalOK(children[idx].Group); ok {
		return max(8, l.RowBytes.Normalize(fallback).Value)
	}
	return fallback
}

func metaShards(meta *RelNode) uint32 {
	if meta == nil {
		return 1
	}
	if meta.Distribution.Partitions > 0 {
		return meta.Distribution.Partitions
	}
	return 1
}
