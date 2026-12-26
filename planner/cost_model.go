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

type catalogColFilterState struct {
	path          string
	hasEq         bool
	eqSingle      string
	eqVals        []string // non-nil only for multi-value IN/intersected domains
	hasUnboundEq  bool
	hasLo         bool
	loVal         string
	loInc         bool
	hasHi         bool
	hiVal         string
	hiInc         bool
	hasIsNull     bool
	hasIsNotNull  bool
	hasStrict     bool
	hasNeqSingle  bool
	neqSingle     string
	neqVals       []string // extra NEQ values beyond neqSingle
	unboundNeq    int
	hasLikeSingle bool
	likeSingle    string
	likePats      []string // extra LIKE patterns beyond likeSingle
	unboundLike   int
	otherCount    int
	rangeOther    int
}

func (st *catalogColFilterState) excludedByNeq(v string) bool {
	if st.hasNeqSingle && equalCanonicalScalars(v, st.neqSingle) {
		return true
	}
	for _, nv := range st.neqVals {
		if equalCanonicalScalars(v, nv) {
			return true
		}
	}
	return false
}

func (st *catalogColFilterState) matchesAllLikes(v string) bool {
	if !st.hasLikeSingle {
		return true
	}
	decoded, ok := decodeCanonicalJSONString(v)
	if !ok {
		return true
	}
	matchOne := func(pat string) bool {
		rawPat := pat
		if dp, okP := decodeCanonicalJSONString(pat); okP {
			rawPat = dp
		}
		return sqlLikeMatch(decoded, rawPat)
	}
	if !matchOne(st.likeSingle) {
		return false
	}
	for _, pat := range st.likePats {
		if !matchOne(pat) {
			return false
		}
	}
	return true
}

// EstimateTableSelectivity estimates the combined selectivity of filters over
// stats using:
//  1. Published multi-column TableStatistics.Groups (exact tuple MCVs + joint NDV)
//  2. Same-column cross-predicate contradiction & subsumption detection
//     (e.g. IS NULL AND x = 5 => 0, x > 10 AND x < 5 => 0, x = 5 AND x >= 1 => x = 5)
//  3. Merged single-column range bounds (e.g. x >= lo AND x < hi -> [lo, hi))
//  4. Equi-depth histograms, per-column heavy-hitter MCVs, and LIKE prefix bounds
//  5. Exponential backoff (s_1 * s_2^(1/2) * s_3^(1/4)...) across independent
//     or unmodeled column groups so multi-predicate queries do not collapse to 1 row.
func EstimateTableSelectivity(stats TableStatistic, filters []CatalogFilter) Estimate {
	if len(filters) == 0 {
		return ExactEstimate(1)
	}

	var colsBuf [8]catalogColFilterState
	cols := colsBuf[:0]
	findOrAddCol := func(path string) *catalogColFilterState {
		for i := range cols {
			if cols[i].path == path {
				return &cols[i]
			}
		}
		cols = append(cols, catalogColFilterState{path: path})
		return &cols[len(cols)-1]
	}

	applySingleEq := func(st *catalogColFilterState, raw string) bool {
		c, err := CanonicalScalarJSON(raw)
		if err != nil {
			c = raw
		}
		if c == "null" {
			return false
		}
		if !st.hasEq {
			st.hasEq = true
			st.eqSingle = c
			return true
		}
		if len(st.eqVals) == 0 {
			return equalCanonicalScalars(st.eqSingle, c)
		}
		one := [1]string{c}
		st.eqVals = intersectCanonicalScalars(st.eqVals, one[:])
		return len(st.eqVals) > 0
	}

	for _, f := range filters {
		st := findOrAddCol(f.Path)
		switch f.Op {
		case JoinFilterEq:
			st.hasStrict = true
			if len(f.Values) == 0 && f.LowerJSON == "" && f.UpperJSON == "" {
				st.hasUnboundEq = true
				continue
			}
			if len(f.Values) == 1 {
				if !applySingleEq(st, f.Values[0]) {
					return ExactEstimate(0)
				}
				continue
			}
			if len(f.Values) == 0 {
				raw := f.LowerJSON
				if raw == "" {
					raw = f.UpperJSON
				}
				if !applySingleEq(st, raw) {
					return ExactEstimate(0)
				}
				continue
			}
			canon := canonicalizeNonNullScalars(f.Values)
			if len(canon) == 0 {
				// SQL `x = NULL` evaluates to UNKNOWN (never true).
				return ExactEstimate(0)
			}
			if len(canon) == 1 {
				if !applySingleEq(st, canon[0]) {
					return ExactEstimate(0)
				}
				continue
			}
			if !st.hasEq {
				st.hasEq = true
				st.eqVals = canon
			} else if len(st.eqVals) == 0 {
				one := [1]string{st.eqSingle}
				st.eqVals = intersectCanonicalScalars(canon, one[:])
				if len(st.eqVals) == 0 {
					return ExactEstimate(0)
				}
			} else {
				st.eqVals = intersectCanonicalScalars(st.eqVals, canon)
				if len(st.eqVals) == 0 {
					return ExactEstimate(0)
				}
			}
		case JoinFilterIn:
			st.hasStrict = true
			if len(f.Values) == 1 {
				if !applySingleEq(st, f.Values[0]) {
					return ExactEstimate(0)
				}
				continue
			}
			vals := canonicalizeNonNullScalars(f.Values)
			if len(vals) == 0 {
				return ExactEstimate(0)
			}
			if len(vals) == 1 {
				if !applySingleEq(st, vals[0]) {
					return ExactEstimate(0)
				}
				continue
			}
			if !st.hasEq {
				st.hasEq = true
				st.eqVals = vals
			} else if len(st.eqVals) == 0 {
				one := [1]string{st.eqSingle}
				st.eqVals = intersectCanonicalScalars(vals, one[:])
				if len(st.eqVals) == 0 {
					return ExactEstimate(0)
				}
			} else {
				st.eqVals = intersectCanonicalScalars(st.eqVals, vals)
				if len(st.eqVals) == 0 {
					return ExactEstimate(0)
				}
			}
		case JoinFilterLt, JoinFilterLte:
			st.hasStrict = true
			if c, err := CanonicalScalarJSON(f.UpperJSON); err == nil {
				if c == "null" {
					return ExactEstimate(0)
				}
				tightenColUpper(st, c, f.Op == JoinFilterLte)
			} else {
				st.rangeOther++
			}
		case JoinFilterGt, JoinFilterGte:
			st.hasStrict = true
			if c, err := CanonicalScalarJSON(f.LowerJSON); err == nil {
				if c == "null" {
					return ExactEstimate(0)
				}
				tightenColLower(st, c, f.Op == JoinFilterGte)
			} else {
				st.rangeOther++
			}
		case JoinFilterBetween:
			st.hasStrict = true
			cLo, errLo := CanonicalScalarJSON(f.LowerJSON)
			cHi, errHi := CanonicalScalarJSON(f.UpperJSON)
			if errLo == nil && errHi == nil {
				if cLo == "null" || cHi == "null" {
					return ExactEstimate(0)
				}
				tightenColLower(st, cLo, true)
				tightenColUpper(st, cHi, true)
			} else {
				st.rangeOther++
			}
		case JoinFilterIsNull:
			st.hasIsNull = true
		case JoinFilterIsNotNull:
			st.hasIsNotNull = true
		case JoinFilterNeq:
			st.hasStrict = true
			val := ""
			if len(f.Values) > 0 {
				val = f.Values[0]
			} else if f.LowerJSON != "" {
				val = f.LowerJSON
			} else if f.UpperJSON != "" {
				val = f.UpperJSON
			}
			if val != "" {
				if isNullScalarJSON(val) {
					return ExactEstimate(0)
				}
				if c, err := CanonicalScalarJSON(val); err == nil {
					val = c
				}
				if !st.hasNeqSingle {
					st.hasNeqSingle = true
					st.neqSingle = val
				} else if val != st.neqSingle && !slices.Contains(st.neqVals, val) {
					st.neqVals = append(st.neqVals, val)
				}
			} else {
				st.unboundNeq++
			}
		case JoinFilterLike:
			st.hasStrict = true
			pat := f.LowerJSON
			if pat == "" && len(f.Values) > 0 {
				pat = f.Values[0]
			}
			if pat == "" {
				st.unboundLike++
				continue
			}
			if isNullScalarJSON(pat) {
				return ExactEstimate(0)
			}
			if !st.hasLikeSingle {
				st.hasLikeSingle = true
				st.likeSingle = pat
			} else {
				st.likePats = append(st.likePats, pat)
			}
		default:
			st.otherCount++
		}
	}

	// Phase 1: Validate per-column contradictions, promote point ranges [v, v]
	// to Eq(v), filter Eq/In values against same-column range/Neq/Like, and
	// collect equality constraints for TableStatistics.Groups.
	var eqConstraintsBuf [MaxStatisticsGroupColumns]EqualityConstraint
	eqConstraints := eqConstraintsBuf[:0]
	var factorsBuf [8]Estimate
	factors := factorsBuf[:0]

	for i := range cols {
		st := &cols[i]
		if st.hasIsNull && (st.hasIsNotNull || st.hasStrict) {
			return ExactEstimate(0)
		}
		if st.hasLo && st.hasHi {
			if cmp, err := CompareCanonicalScalarJSON(st.loVal, st.hiVal); err == nil {
				if cmp > 0 || (cmp == 0 && (!st.loInc || !st.hiInc)) {
					return ExactEstimate(0)
				}
				if cmp == 0 && st.loInc && st.hiInc {
					if !applySingleEq(st, st.loVal) {
						return ExactEstimate(0)
					}
					st.hasLo, st.hasHi = false, false
				}
			}
		}
		if st.hasEq {
			var qVals []string
			if len(st.eqVals) == 0 {
				v := st.eqSingle
				if !scalarSatisfiesRange(v, st.hasLo, st.loVal, st.loInc, st.hasHi, st.hiVal, st.hiInc) ||
					st.excludedByNeq(v) || !st.matchesAllLikes(v) {
					return ExactEstimate(0)
				}
				qVals = []string{v}
			} else {
				// Filter finite equality/IN domain against same-column range, NEQ, and LIKE.
				filtered := st.eqVals[:0]
				for _, v := range st.eqVals {
					if !scalarSatisfiesRange(v, st.hasLo, st.loVal, st.loInc, st.hasHi, st.hiVal, st.hiInc) ||
						st.excludedByNeq(v) || !st.matchesAllLikes(v) {
						continue
					}
					filtered = append(filtered, v)
				}
				st.eqVals = filtered
				if len(st.eqVals) == 0 {
					return ExactEstimate(0)
				}
				qVals = st.eqVals
			}
			// Range, NEQ, LIKE, and IS NOT NULL on this column are now fully reflected in eqVals.
			st.hasLo, st.hasHi = false, false
			st.hasNeqSingle, st.neqVals = false, nil
			st.hasLikeSingle, st.likePats = false, nil
			eqConstraints = append(eqConstraints, EqualityConstraint{Path: st.path, Values: qVals})
		}
	}

	// Phase 2: Evaluate equality/IN constraints using TableStatistics.Groups when available.
	if len(eqConstraints) > 0 {
		if stats.HasGroups() && len(eqConstraints) <= MaxStatisticsGroupColumns {
			if joint, ok := stats.ConjunctionSelectivity(eqConstraints); ok {
				factors = append(factors, joint)
				eqConstraints = nil
			}
		}
		for _, q := range eqConstraints {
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

	// Phase 3: Evaluate remaining per-column range, unbound Eq, Neq, Like, IsNull, IsNotNull, Other.
	for i := range cols {
		st := &cols[i]
		col, hasCol := stats.Column(st.path)
		if st.hasIsNull {
			if hasCol {
				factors = append(factors, ExactEstimate(col.NullFraction()))
			} else {
				factors = append(factors, Estimate{Value: 0.05, Lower: 0, Upper: 1, Confidence: 0})
			}
			continue
		}
		if st.hasUnboundEq && !st.hasEq {
			if hasCol {
				nonNull := max(0.0, 1.0-col.NullFraction())
				d := col.Distinct()
				factors = append(factors, Estimate{
					Value:      min(1.0, nonNull/max(1.0, d.Value)),
					Lower:      min(1.0, nonNull/max(1.0, d.Upper)),
					Upper:      min(1.0, nonNull/max(1.0, d.Lower)),
					Confidence: d.Confidence,
				}.Normalize(0.1))
			} else {
				factors = append(factors, unknownEqualitySelectivity())
			}
		}
		if st.hasLo || st.hasHi {
			factors = append(factors, estimateHistogramRange(col, hasCol, st.hasLo, st.loVal, st.loInc, st.hasHi, st.hiVal, st.hiInc))
		}
		for range st.rangeOther {
			factors = append(factors, Estimate{Value: 0.33, Lower: 0, Upper: 1, Confidence: 0})
		}
		if st.hasLikeSingle {
			evalLike := func(pat string) {
				if hasCol {
					factors = append(factors, col.LikeSelectivityEstimate(pat))
				} else {
					rawPat := pat
					if dp, ok := decodeCanonicalJSONString(pat); ok {
						rawPat = dp
					}
					kind, _, litRunes := classifyLikePattern(rawPat)
					factors = append(factors, unknownLikeSelectivity(kind, litRunes))
				}
			}
			evalLike(st.likeSingle)
			for _, pat := range st.likePats {
				evalLike(pat)
			}
		}
		for range st.unboundLike {
			if hasCol {
				nonNull := max(0.0, 1.0-col.NullFraction())
				factors = append(factors, Estimate{Value: 0.15 * nonNull, Lower: 0, Upper: nonNull, Confidence: 0})
			} else {
				factors = append(factors, Estimate{Value: 0.15, Lower: 0, Upper: 1, Confidence: 0})
			}
		}
		if st.hasNeqSingle {
			if hasCol {
				nonNull := max(0, 1-col.NullFraction())
				exclVal, exclLo, exclHi := 0.0, 0.0, 0.0
				conf := col.Distinct().Confidence
				eq := col.EqualitySelectivityEstimate(st.neqSingle)
				exclVal += eq.Value
				exclLo += eq.Lower
				exclHi += eq.Upper
				conf = min(conf, eq.Confidence)
				for _, v := range st.neqVals {
					eq = col.EqualitySelectivityEstimate(v)
					exclVal += eq.Value
					exclLo += eq.Lower
					exclHi += eq.Upper
					conf = min(conf, eq.Confidence)
				}
				factors = append(factors, Estimate{
					Value:      max(0, nonNull-exclVal),
					Lower:      max(0, nonNull-exclHi),
					Upper:      max(0, nonNull-exclLo),
					Confidence: conf,
				}.Normalize(0.9))
			} else {
				nNeq := 1 + len(st.neqVals)
				factors = append(factors, Estimate{Value: max(0.1, 1.0-0.1*float64(nNeq)), Lower: 0, Upper: 1, Confidence: 0})
			}
		}
		for range st.unboundNeq {
			if hasCol {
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
		}
		if st.hasIsNotNull && !st.hasStrict {
			if hasCol {
				factors = append(factors, ExactEstimate(max(0, 1-col.NullFraction())))
			} else {
				factors = append(factors, Estimate{Value: 0.95, Lower: 0, Upper: 1, Confidence: 0})
			}
		}
		for range st.otherCount {
			factors = append(factors, Estimate{Value: 0.5, Lower: 0, Upper: 1, Confidence: 0})
		}
	}

	if len(factors) == 0 {
		return ExactEstimate(1)
	}
	if len(factors) == 1 {
		return factors[0].Normalize(factors[0].Value)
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
		result.Value *= powApprox(max(0, e.Value), exp)
		result.Lower *= powApprox(max(0, e.Lower), exp)
		result.Upper *= powApprox(max(0, e.Upper), exp)
		result.Confidence = min(result.Confidence, e.Confidence)
		exp *= 0.5
	}
	return result.Normalize(result.Value)
}

func scalarSatisfiesRange(val string, hasLo bool, loVal string, loInc bool, hasHi bool, hiVal string, hiInc bool) bool {
	if hasLo {
		if cmp, err := compareScalarJSON(val, loVal); err == nil {
			if cmp < 0 || (cmp == 0 && !loInc) {
				return false
			}
		}
	}
	if hasHi {
		if cmp, err := compareScalarJSON(val, hiVal); err == nil {
			if cmp > 0 || (cmp == 0 && !hiInc) {
				return false
			}
		}
	}
	return true
}

func tightenColLower(st *catalogColFilterState, val string, inc bool) {
	if !st.hasLo {
		st.hasLo, st.loVal, st.loInc = true, val, inc
		return
	}
	cmp, err := CompareCanonicalScalarJSON(val, st.loVal)
	if err != nil {
		return
	}
	if cmp > 0 || (cmp == 0 && !inc) {
		st.loVal, st.loInc = val, inc
	}
}

func tightenColUpper(st *catalogColFilterState, val string, inc bool) {
	if !st.hasHi {
		st.hasHi, st.hiVal, st.hiInc = true, val, inc
		return
	}
	cmp, err := CompareCanonicalScalarJSON(val, st.hiVal)
	if err != nil {
		return
	}
	if cmp < 0 || (cmp == 0 && !inc) {
		st.hiVal, st.hiInc = val, inc
	}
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
	return canonicalizeNonNullScalarsInto(make([]string, 0, len(vals)), vals)
}

func canonicalizeNonNullScalarsInto(dst, vals []string) []string {
	out := dst[:0]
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
	out := a[:0]
	for _, x := range a {
		if slices.Contains(b, x) {
			out = append(out, x)
		}
	}
	return out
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

var (
	staticLeafAlt            = [][]PhysicalProperties{nil}
	staticAnyProp            = PhysicalProperties{Distribution: Distribution{Kind: DistributionAny}}
	staticSingletonProp      = PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}}
	staticReplicatedProp     = PhysicalProperties{Distribution: Distribution{Kind: DistributionReplicated}}
	staticAnyOneAlt          = [][]PhysicalProperties{{staticAnyProp}}
	staticSingletonOneAlt    = [][]PhysicalProperties{{staticSingletonProp}}
	staticSingletonTwoAlt    = [][]PhysicalProperties{{staticSingletonProp, staticSingletonProp}}
	staticAnyTwoAlt          = [][]PhysicalProperties{{staticAnyProp, staticAnyProp}}
	staticBroadcastRightOnly = [][]PhysicalProperties{{staticAnyProp, staticReplicatedProp}}
	staticBroadcastLeftOnly  = [][]PhysicalProperties{{staticReplicatedProp, staticAnyProp}}
	staticBroadcastBoth      = [][]PhysicalProperties{{staticAnyProp, staticReplicatedProp}, {staticReplicatedProp, staticAnyProp}}
)

func (m *DistributedPlanModel) ChildPropertyAlternatives(
	memo *Memo,
	_ GroupID,
	_ ExprID,
	expr Expression,
	required PhysicalProperties,
) ([][]PhysicalProperties, error) {
	switch expr.Op {
	case OpTableScan, OpIndexScan, OpRemoteQuery, OpEmpty, OpValues:
		return staticLeafAlt, nil

	case OpFilter, OpProject, OpLimit, OpSort, OpTopK, OpPartialAggregate:
		return staticAnyOneAlt, nil

	case OpHashJoin, OpNestedLoopJoin, OpSemiHashJoin, OpAntiHashJoin:
		if len(expr.Children) != 2 {
			return nil, nil
		}
		return staticSingletonTwoAlt, nil

	case OpBroadcastJoin:
		if len(expr.Children) != 2 {
			return nil, nil
		}
		meta, _ := m.Catalog.Get(expr.Private)
		// Broadcasting right duplicates unmatched right rows on JoinRight and JoinFull.
		// Broadcasting left is valid for Inner, Cross, and Right joins (never Left/Full/Semi/Anti).
		if meta == nil {
			return staticBroadcastBoth, nil
		}
		switch meta.JoinType {
		case JoinInner, JoinCross:
			return staticBroadcastBoth, nil
		case JoinRight:
			return staticBroadcastLeftOnly, nil
		case JoinFull:
			return nil, nil
		default:
			return staticBroadcastRightOnly, nil
		}
	}

	meta, _ := m.Catalog.Get(expr.Private)
	shards := m.Config.DefaultShards
	if meta != nil && meta.Distribution.Partitions > 0 {
		shards = meta.Distribution.Partitions
	}

	switch expr.Op {
	case OpSinglePhaseAggregate, OpFinalAggregate:
		if meta != nil && len(meta.GroupKeys) > 0 && shards > 1 {
			return [][]PhysicalProperties{
				{staticSingletonProp},
				{{Distribution: Distribution{Kind: DistributionHash, Keys: meta.GroupKeys, Partitions: shards}}},
			}, nil
		}
		return staticSingletonOneAlt, nil

	case OpColocatedJoin:
		if len(expr.Children) != 2 || meta == nil {
			return nil, nil
		}
		return m.hashJoinPropertyAlternatives(memo, expr, meta, shards, true), nil

	case OpShuffleJoin:
		if len(expr.Children) != 2 || meta == nil {
			return nil, nil
		}
		return m.hashJoinPropertyAlternatives(memo, expr, meta, shards, false), nil

	case OpMergeJoin:
		if len(expr.Children) != 2 || meta == nil {
			return nil, nil
		}
		var lBuf, rBuf [4]ColumnID
		lKeys, rKeys := m.joinKeyColumnsInto(memo, expr.Children[0], expr.Children[1], meta.Predicate, lBuf[:0], rBuf[:0])
		n := len(lKeys)
		if n == 0 || n != len(rKeys) {
			return nil, nil
		}
		if n <= 2 {
			var pack struct {
				outer [1][]PhysicalProperties
				pair  [2]PhysicalProperties
				ords  [4]OrderingColumn
			}
			for i := range n {
				pack.ords[i] = OrderingColumn{Column: lKeys[i], Direction: Ascending, NullsFirst: true}
				pack.ords[n+i] = OrderingColumn{Column: rKeys[i], Direction: Ascending, NullsFirst: true}
			}
			pack.pair[0] = PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}, Ordering: pack.ords[:n:n]}
			pack.pair[1] = PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}, Ordering: pack.ords[n : n*2 : n*2]}
			pack.outer[0] = pack.pair[:]
			return pack.outer[:], nil
		}
		ords := make([]OrderingColumn, n*2)
		for i := range n {
			ords[i] = OrderingColumn{Column: lKeys[i], Direction: Ascending, NullsFirst: true}
			ords[n+i] = OrderingColumn{Column: rKeys[i], Direction: Ascending, NullsFirst: true}
		}
		var pack struct {
			outer [1][]PhysicalProperties
			pair  [2]PhysicalProperties
		}
		pack.pair[0] = PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}, Ordering: ords[:n:n]}
		pack.pair[1] = PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}, Ordering: ords[n:]}
		pack.outer[0] = pack.pair[:]
		return pack.outer[:], nil

	case OpIndexNestedLoopJoin:
		if len(expr.Children) != 2 || meta == nil {
			return nil, nil
		}
		// Right-probed INLJ is only valid for Inner, Left, Semi, Anti (never Right/Full).
		if meta.JoinType == JoinRight || meta.JoinType == JoinFull {
			return nil, nil
		}
		var lBuf, rBuf [4]ColumnID
		_, rKeys := m.joinKeyColumnsInto(memo, expr.Children[0], expr.Children[1], meta.Predicate, lBuf[:0], rBuf[:0])
		if len(rKeys) == 0 || !m.groupHasIndexForKeys(memo, expr.Children[1], rKeys) {
			return nil, nil
		}
		return staticAnyTwoAlt, nil

	case OpUnionAll:
		reqs := make([]PhysicalProperties, len(expr.Children))
		for i := range reqs {
			reqs[i] = staticAnyProp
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
			if idx, ok := selectBestScanIndex(meta); ok {
				ord = idx.Ordering
			} else if len(meta.Indexes) > 0 {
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
			prov := children[0].Provided
			if meta == nil || len(meta.Projections) == 0 {
				return PhysicalProperties{Distribution: prov.Distribution}, nil
			}
			// Preserve pass-through ordering and hash/range distribution keys across projection.
			var outOrd []OrderingColumn
			if len(prov.Ordering) > 0 {
				prefix := 0
				identity := true
				for _, term := range prov.Ordering {
					mappedCol, ok := mapPassThroughCol(meta.Projections, term.Column)
					if !ok {
						break
					}
					if mappedCol != term.Column {
						identity = false
					}
					prefix++
				}
				if prefix > 0 {
					if identity {
						outOrd = prov.Ordering[:prefix:prefix]
					} else {
						outOrd = make([]OrderingColumn, prefix)
						for i := range prefix {
							term := prov.Ordering[i]
							term.Column, _ = mapPassThroughCol(meta.Projections, term.Column)
							outOrd[i] = term
						}
					}
				}
			}
			outDist := prov.Distribution
			if len(outDist.Keys) > 0 {
				allMapped := true
				identity := true
				for _, k := range outDist.Keys {
					mk, ok := mapPassThroughCol(meta.Projections, k)
					if !ok {
						allMapped = false
						break
					}
					if mk != k {
						identity = false
					}
				}
				if allMapped {
					if !identity {
						mappedKeys := make([]ColumnID, len(outDist.Keys))
						for i, k := range outDist.Keys {
							mappedKeys[i], _ = mapPassThroughCol(meta.Projections, k)
						}
						outDist.Keys = mappedKeys
					}
				} else {
					outDist = Distribution{Kind: DistributionRandom, Partitions: outDist.Partitions}
				}
			}
			return PhysicalProperties{Distribution: outDist, Ordering: outOrd}, nil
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
		// Only apply selective index seek row count when pushed filters constrain
		// an index's leading column; otherwise the index must be scanned in full.
		scanRows := outRows
		if meta != nil {
			baseRows := outRows
			if meta.EstRows > baseRows {
				baseRows = meta.EstRows
			}
			if !scanFiltersMatchAnyIndex(meta) {
				scanRows = baseRows
			}
		}
		pages := math.Ceil((scanRows * outWidth) / cfg.PageBytes)
		return Cost{
			Startup: cfg.RandomPageIO,
			CPU:     scanRows * cfg.IndexProbeCPU,
			IO:      max(1, pages) * cfg.RandomPageIO * 0.5,
			Memory:  min(scanRows*outWidth, 512<<10),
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
		shards := uint32(1)
		if (expr.Op == OpColocatedJoin || expr.Op == OpShuffleJoin) && len(children) == 2 {
			shards = max(uint32(1), max(children[0].Provided.Distribution.Partitions, children[1].Provided.Distribution.Partitions))
		}
		var buildRows, probeRows, buildWidth float64
		if expr.Op == OpBroadcastJoin && len(children) == 2 {
			if children[1].Provided.Distribution.Kind == DistributionReplicated {
				buildRows, probeRows, buildWidth = rRows, lRows, rWidth
			} else if children[0].Provided.Distribution.Kind == DistributionReplicated {
				buildRows, probeRows, buildWidth = lRows, rRows, lWidth
			} else if lRows < rRows {
				buildRows, probeRows, buildWidth = lRows, rRows, lWidth
			} else {
				buildRows, probeRows, buildWidth = rRows, lRows, rWidth
			}
		} else if expr.Op == OpSemiHashJoin || expr.Op == OpAntiHashJoin {
			buildRows, probeRows, buildWidth = rRows, lRows, rWidth
		} else {
			br, _, _, _, _ := chooseHashBuildSide(lRows, lWidth, rRows, rWidth, outRows, JoinInner, shards, cfg, DefaultObjective())
			if br {
				buildRows, probeRows, buildWidth = rRows, lRows, rWidth
			} else {
				buildRows, probeRows, buildWidth = lRows, rRows, lWidth
			}
		}
		div := max(1.0, float64(shards))
		hashMem := buildRows * (buildWidth + 32) / div
		spillIO, spillCPU := cfg.spillPenalty(hashMem)
		return Cost{
			Startup: buildRows * cfg.HashBuildRowCPU / div,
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
					return singleEnforcerChain(broadcast), nil
				}
				return pairEnforcerChain(broadcast, m.makeSortEnforcer(rows, width, required)), nil
			}
			return nil, nil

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
				return singleEnforcerChain(repart), nil
			}
			return pairEnforcerChain(repart, m.makeSortEnforcer(rows, width, required)), nil

		case DistributionSingleton:
			netCost := totalBytes * cfg.NetworkByteCost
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
				return singleEnforcerChain(gather), nil
			}
			sortEnf := m.makeSortEnforcer(rows, width, required)
			orderOnlyProv := PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}, Ordering: provided.Ordering}
			orderOnlyReq := PhysicalProperties{Distribution: Distribution{Kind: DistributionSingleton}, Ordering: required.Ordering}
			if orderOnlyProv.SatisfiesWithLogical(orderOnlyReq, logical) {
				mergeGather := Enforcer{
					Op:       OpMergeGather,
					Provided: required,
					Cost: Cost{
						Startup: cfg.NetworkRPCRoundTrip,
						CPU:     rows * math.Log2(max(2, shards)) * cfg.SortCompareCPU,
						Network: netCost,
						Memory:  width * shards * 16,
					},
				}
				return pairAlternativeEnforcerChains(mergeGather, gather, sortEnf), nil
			}
			return pairEnforcerChain(gather, sortEnf), nil
		}
		return nil, nil
	}

	// Case 2: Distribution already satisfied, only Ordering needs a Sort enforcer.
	if len(required.Ordering) > 0 {
		target := PhysicalProperties{
			Distribution: provided.Distribution,
			Ordering:     required.Ordering,
		}
		return singleEnforcerChain(m.makeSortEnforcer(rows, width, target)), nil
	}
	return nil, nil
}

func (m *DistributedPlanModel) hashJoinPropertyAlternatives(
	memo *Memo,
	expr Expression,
	meta *RelNode,
	shards uint32,
	includeSingleton bool,
) [][]PhysicalProperties {
	var lBuf, rBuf [4]ColumnID
	lKeys, rKeys := m.joinKeyColumnsInto(memo, expr.Children[0], expr.Children[1], meta.Predicate, lBuf[:0], rBuf[:0])
	n := len(lKeys)
	if n == 0 || n != len(rKeys) {
		return nil
	}
	if n <= 2 {
		var pack struct {
			outer [2][]PhysicalProperties
			hash  [2]PhysicalProperties
			keys  [4]ColumnID
		}
		copy(pack.keys[:n], lKeys)
		copy(pack.keys[n:n*2], rKeys)
		pack.hash[0] = PhysicalProperties{Distribution: Distribution{Kind: DistributionHash, Keys: pack.keys[:n:n], Partitions: shards}}
		pack.hash[1] = PhysicalProperties{Distribution: Distribution{Kind: DistributionHash, Keys: pack.keys[n : n*2 : n*2], Partitions: shards}}
		pack.outer[0] = pack.hash[:]
		if includeSingleton {
			pack.outer[1] = staticSingletonTwoAlt[0]
			return pack.outer[:]
		}
		return pack.outer[:1]
	}
	combined := make([]ColumnID, n*2)
	copy(combined[:n], lKeys)
	copy(combined[n:], rKeys)
	var pack struct {
		outer [2][]PhysicalProperties
		hash  [2]PhysicalProperties
	}
	pack.hash[0] = PhysicalProperties{Distribution: Distribution{Kind: DistributionHash, Keys: combined[:n:n], Partitions: shards}}
	pack.hash[1] = PhysicalProperties{Distribution: Distribution{Kind: DistributionHash, Keys: combined[n:], Partitions: shards}}
	pack.outer[0] = pack.hash[:]
	if includeSingleton {
		pack.outer[1] = staticSingletonTwoAlt[0]
		return pack.outer[:]
	}
	return pack.outer[:1]
}

func singleEnforcerChain(e Enforcer) []EnforcerChain {
	var pack struct {
		outer [1]EnforcerChain
		step  [1]Enforcer
	}
	pack.step[0] = e
	pack.outer[0] = pack.step[:]
	return pack.outer[:]
}

func pairEnforcerChain(a, b Enforcer) []EnforcerChain {
	var pack struct {
		outer [1]EnforcerChain
		steps [2]Enforcer
	}
	pack.steps[0] = a
	pack.steps[1] = b
	pack.outer[0] = pack.steps[:]
	return pack.outer[:]
}

func pairAlternativeEnforcerChains(single, pairA, pairB Enforcer) []EnforcerChain {
	var pack struct {
		outer [2]EnforcerChain
		s1    [1]Enforcer
		s2    [2]Enforcer
	}
	pack.s1[0] = single
	pack.s2[0] = pairA
	pack.s2[1] = pairB
	pack.outer[0] = pack.s1[:]
	pack.outer[1] = pack.s2[:]
	return pack.outer[:]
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

func (m *DistributedPlanModel) joinKeyColumnsInto(memo *Memo, leftGroup, rightGroup GroupID, pred *Pred, lKeys, rKeys []ColumnID) ([]ColumnID, []ColumnID) {
	if pred == nil {
		return lKeys, rKeys
	}
	lLog, okL := memo.logicalOK(leftGroup)
	rLog, okR := memo.logicalOK(rightGroup)
	if !okL || !okR {
		return lKeys, rKeys
	}
	lCols := lLog.EffectiveOutputCols()
	rCols := rLog.EffectiveOutputCols()
	return collectJoinKeyColumns(pred, lCols, rCols, lKeys, rKeys)
}

func (m *DistributedPlanModel) joinKeyColumns(memo *Memo, leftGroup, rightGroup GroupID, pred *Pred) ([]ColumnID, []ColumnID) {
	var lBuf, rBuf [4]ColumnID
	lKeys, rKeys := m.joinKeyColumnsInto(memo, leftGroup, rightGroup, pred, lBuf[:0], rBuf[:0])
	n := len(lKeys)
	if n == 0 {
		return nil, nil
	}
	// Allocate a single combined slice for both left and right keys.
	combined := make([]ColumnID, n*2)
	copy(combined[:n], lKeys)
	copy(combined[n:], rKeys)
	return combined[:n:n], combined[n:]
}

func collectJoinKeyColumns(p *Pred, lCols, rCols ColSet, lKeys, rKeys []ColumnID) ([]ColumnID, []ColumnID) {
	if p == nil {
		return lKeys, rKeys
	}
	switch p.Kind {
	case PredAnd:
		for _, k := range p.Kids {
			lKeys, rKeys = collectJoinKeyColumns(k, lCols, rCols, lKeys, rKeys)
		}
	case PredColEq:
		if lCols.Contains(p.Col) && rCols.Contains(p.RightCol) {
			if !slices.Contains(lKeys, p.Col) && !slices.Contains(rKeys, p.RightCol) {
				lKeys = append(lKeys, p.Col)
				rKeys = append(rKeys, p.RightCol)
			}
		} else if rCols.Contains(p.Col) && lCols.Contains(p.RightCol) {
			if !slices.Contains(lKeys, p.RightCol) && !slices.Contains(rKeys, p.Col) {
				lKeys = append(lKeys, p.RightCol)
				rKeys = append(rKeys, p.Col)
			}
		}
	}
	return lKeys, rKeys
}

func (m *DistributedPlanModel) groupHasIndexForKeys(memo *Memo, group GroupID, keys []ColumnID) bool {
	if memo == nil || int(group) >= len(memo.groups) || len(keys) == 0 {
		return false
	}
	for id := memo.groups[group].firstExpression; id != NoExpr; id = memo.expressions[id].next {
		e := memo.expressions[id].expr
		if e.Op != OpIndexScan && e.Op != OpLogicalScan {
			continue
		}
		meta, ok := m.Catalog.Get(e.Private)
		if !ok || len(meta.Indexes) == 0 {
			continue
		}
		for _, idx := range meta.Indexes {
			if len(idx.Columns) > 0 && slices.Contains(keys, idx.Columns[0]) {
				return true
			}
		}
	}
	return false
}

func selectBestScanIndex(meta *RelNode) (RelIndex, bool) {
	if meta == nil || len(meta.Indexes) == 0 {
		return RelIndex{}, false
	}
	if len(meta.PushedFilters) > 0 {
		var filterCols ColSet
		for _, f := range meta.PushedFilters {
			switch f.Kind {
			case PredEq, PredIn, PredLt, PredLte, PredGt, PredGte, PredLike:
				filterCols.Add(f.Col)
			}
		}
		for _, idx := range meta.Indexes {
			if len(idx.Columns) > 0 && filterCols.Contains(idx.Columns[0]) {
				return idx, true
			}
		}
	}
	for _, idx := range meta.Indexes {
		if len(idx.Ordering) > 0 {
			return idx, true
		}
	}
	return meta.Indexes[0], true
}

func scanFiltersMatchAnyIndex(meta *RelNode) bool {
	if meta == nil || len(meta.Indexes) == 0 || len(meta.PushedFilters) == 0 {
		return false
	}
	var filterCols ColSet
	for _, f := range meta.PushedFilters {
		switch f.Kind {
		case PredEq, PredIn, PredLt, PredLte, PredGt, PredGte:
			filterCols.Add(f.Col)
		case PredLike:
			if f.ValueJSON != "" {
				rawPat := f.ValueJSON
				if decoded, ok := decodeCanonicalJSONString(f.ValueJSON); ok {
					rawPat = decoded
				}
				kind, _, _ := classifyLikePattern(rawPat)
				if kind == likePatternExact || kind == likePatternPrefix {
					filterCols.Add(f.Col)
				}
			}
		}
	}
	if filterCols.Empty() {
		return false
	}
	for _, idx := range meta.Indexes {
		if len(idx.Columns) > 0 && filterCols.Contains(idx.Columns[0]) {
			return true
		}
	}
	return false
}

func mapPassThroughCol(projs []ProjectItem, inputCol ColumnID) (ColumnID, bool) {
	for _, item := range projs {
		if item.IsPassThrough && item.InputCol == inputCol {
			return item.OutputCol, true
		}
	}
	return 0, false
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
