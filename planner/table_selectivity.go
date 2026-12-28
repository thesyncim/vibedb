package planner

import "slices"

// CatalogFilter describes one single-column predicate evaluated against a
// published TableStatistic.
type CatalogFilter struct {
	Path      string
	Op        JoinFilterOp
	Values    []string // canonical JSON scalars for Eq / In
	LowerJSON string   // canonical JSON scalar for Gt / Gte / Between
	UpperJSON string   // canonical JSON scalar for Lt / Lte / Between
}

// scalarRange is the intersection of the lower and upper bounds on a column.
// Predicates can carry raw JSON, while catalog and join filters arrive here
// already canonicalized. compareScalarJSON handles both representations.
type scalarRange struct {
	loVal, hiVal string
	hasLo, hasHi bool
	loInc, hiInc bool
}

type scalarDomain struct {
	eqSingle   string
	eqVals     []string // non-nil only for multi-value IN/intersected domains
	neqSingle  string
	neqVals    []string // extra NEQ values beyond neqSingle
	likeSingle string
	likePats   []string // extra LIKE patterns beyond likeSingle
	scalarRange
	hasEq         bool
	hasNeqSingle  bool
	hasLikeSingle bool
}

func (d *scalarDomain) addEqSingle(raw string) bool {
	c := canonicalScalarOrRaw(raw)
	if c == "null" {
		return false
	}
	if !d.hasEq {
		d.hasEq, d.eqSingle = true, c
		return true
	}
	if len(d.eqVals) == 0 {
		return equalCanonicalScalars(d.eqSingle, c)
	}
	one := [1]string{c}
	d.eqVals = intersectCanonicalScalars(d.eqVals, one[:])
	return len(d.eqVals) > 0
}

func (d *scalarDomain) addEqValues(rawVals []string) bool {
	if len(rawVals) == 1 {
		return d.addEqSingle(rawVals[0])
	}
	canon := canonicalizeNonNullScalars(rawVals)
	if len(canon) == 0 {
		// SQL `x = NULL` evaluates to UNKNOWN (never true).
		return false
	}
	if len(canon) == 1 {
		return d.addEqSingle(canon[0])
	}
	if !d.hasEq {
		d.hasEq, d.eqVals = true, canon
		return true
	}
	if len(d.eqVals) == 0 {
		one := [1]string{d.eqSingle}
		d.eqVals = intersectCanonicalScalars(canon, one[:])
	} else {
		d.eqVals = intersectCanonicalScalars(d.eqVals, canon)
	}
	return len(d.eqVals) > 0
}

func (d *scalarDomain) addNeq(val string) bool {
	if isNullScalarJSON(val) {
		return false
	}
	val = canonicalScalarOrRaw(val)
	if !d.hasNeqSingle {
		d.hasNeqSingle, d.neqSingle = true, val
	} else if val != d.neqSingle && !slices.Contains(d.neqVals, val) {
		d.neqVals = append(d.neqVals, val)
	}
	return true
}

func (d *scalarDomain) addLike(pat string) bool {
	if isNullScalarJSON(pat) {
		return false
	}
	if !d.hasLikeSingle {
		d.hasLikeSingle, d.likeSingle = true, pat
	} else {
		d.likePats = append(d.likePats, pat)
	}
	return true
}

func (d *scalarDomain) excludedByNeq(v string) bool {
	if d.hasNeqSingle && equalCanonicalScalars(v, d.neqSingle) {
		return true
	}
	for _, nv := range d.neqVals {
		if equalCanonicalScalars(v, nv) {
			return true
		}
	}
	return false
}

func (d *scalarDomain) matchesAllLikes(v string) bool {
	if !d.hasLikeSingle {
		return true
	}
	decoded, ok := decodeCanonicalJSONString(v)
	if !ok {
		return true
	}
	if !sqlLikeMatch(decoded, rawLikePattern(d.likeSingle)) {
		return false
	}
	for _, pat := range d.likePats {
		if !sqlLikeMatch(decoded, rawLikePattern(pat)) {
			return false
		}
	}
	return true
}

func (d *scalarDomain) allows(v string) bool {
	return d.contains(v) && !d.excludedByNeq(v) && d.matchesAllLikes(v)
}

func (d *scalarDomain) clearConstraints() {
	d.hasLo, d.hasHi = false, false
	d.hasNeqSingle, d.neqVals = false, nil
	d.hasLikeSingle, d.likePats = false, nil
}

// filterEqValues narrows the finite Eq/In domain against range, NEQ, and LIKE.
// Returns (remaining, false) when the domain becomes empty.
func (d *scalarDomain) narrowEq() bool {
	if len(d.eqVals) == 0 {
		return d.allows(d.eqSingle)
	}
	filtered := d.eqVals[:0]
	for _, v := range d.eqVals {
		if d.allows(v) {
			filtered = append(filtered, v)
		}
	}
	d.eqVals = filtered
	return len(d.eqVals) > 0
}

type catalogColFilterState struct {
	path string
	scalarDomain
	unboundNeq   int
	unboundLike  int
	otherCount   int
	rangeOther   int
	hasUnboundEq bool
	hasIsNull    bool
	hasIsNotNull bool
	hasStrict    bool
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func findOrAddCol[T any](cols []T, match func(*T) bool, makeNew func() T) ([]T, *T) {
	for i := range cols {
		if match(&cols[i]) {
			return cols, &cols[i]
		}
	}
	cols = append(cols, makeNew())
	return cols, &cols[len(cols)-1]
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
	for _, f := range filters {
		var st *catalogColFilterState
		cols, st = findOrAddCol(cols,
			func(c *catalogColFilterState) bool { return c.path == f.Path },
			func() catalogColFilterState { return catalogColFilterState{path: f.Path} },
		)
		switch f.Op {
		case JoinFilterEq:
			st.hasStrict = true
			if len(f.Values) == 0 {
				raw := firstNonEmpty(f.LowerJSON, f.UpperJSON)
				if raw == "" {
					st.hasUnboundEq = true
				} else if !st.addEqSingle(raw) {
					return ExactEstimate(0)
				}
			} else if !st.addEqValues(f.Values) {
				return ExactEstimate(0)
			}
		case JoinFilterIn:
			st.hasStrict = true
			if !st.addEqValues(f.Values) {
				return ExactEstimate(0)
			}
		case JoinFilterLt, JoinFilterLte:
			st.hasStrict = true
			if c, err := CanonicalScalarJSON(f.UpperJSON); err == nil {
				if c == "null" {
					return ExactEstimate(0)
				}
				st.tightenUpper(c, f.Op == JoinFilterLte)
			} else {
				st.rangeOther++
			}
		case JoinFilterGt, JoinFilterGte:
			st.hasStrict = true
			if c, err := CanonicalScalarJSON(f.LowerJSON); err == nil {
				if c == "null" {
					return ExactEstimate(0)
				}
				st.tightenLower(c, f.Op == JoinFilterGte)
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
				st.tightenLower(cLo, true)
				st.tightenUpper(cHi, true)
			} else {
				st.rangeOther++
			}
		case JoinFilterIsNull:
			st.hasIsNull = true
		case JoinFilterIsNotNull:
			st.hasIsNotNull = true
		case JoinFilterNeq:
			st.hasStrict = true
			val := firstNonEmpty(firstNonEmpty(f.Values...), f.LowerJSON, f.UpperJSON)
			if val == "" {
				st.unboundNeq++
			} else if !st.addNeq(val) {
				return ExactEstimate(0)
			}
		case JoinFilterLike:
			st.hasStrict = true
			pat := firstNonEmpty(f.LowerJSON, firstNonEmpty(f.Values...))
			if pat == "" {
				st.unboundLike++
			} else if !st.addLike(pat) {
				return ExactEstimate(0)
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
	var singleValsBuf [MaxStatisticsGroupColumns][1]string
	singleValsUsed := 0
	var factorsBuf [8]Estimate
	factors := factorsBuf[:0]

	for i := range cols {
		st := &cols[i]
		if st.hasIsNull && (st.hasIsNotNull || st.hasStrict) {
			return ExactEstimate(0)
		}
		if empty, point := st.canonicalBounds(); empty {
			return ExactEstimate(0)
		} else if point {
			if !st.addEqSingle(st.loVal) {
				return ExactEstimate(0)
			}
			st.hasLo, st.hasHi = false, false
		}
		if !st.hasEq {
			continue
		}
		if !st.narrowEq() {
			return ExactEstimate(0)
		}
		var qVals []string
		if len(st.eqVals) == 0 {
			if singleValsUsed < len(singleValsBuf) {
				singleValsBuf[singleValsUsed][0] = st.eqSingle
				qVals = singleValsBuf[singleValsUsed][:]
				singleValsUsed++
			} else {
				qVals = []string{st.eqSingle}
			}
		} else {
			qVals = st.eqVals
		}
		// Range, NEQ, LIKE, and IS NOT NULL on this column are now fully reflected in eqVals.
		st.clearConstraints()
		eqConstraints = append(eqConstraints, EqualityConstraint{Path: st.path, Values: qVals})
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
			factors = append(factors, tableColumnEqualitySetEstimate(stats, q))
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
				factors = append(factors, unknownEstimate(0.05))
			}
			continue
		}
		if st.hasUnboundEq && !st.hasEq {
			if hasCol {
				nonNull := max(0.0, 1.0-col.NullFraction())
				d := col.Distinct()
				factors = append(factors, Estimate{
					Value: min(1.0, nonNull/max(1.0, d.Value)), Lower: min(1.0, nonNull/max(1.0, d.Upper)),
					Upper: min(1.0, nonNull/max(1.0, d.Lower)), Confidence: d.Confidence,
				}.Normalize(0.1))
			} else {
				factors = append(factors, unknownEqualitySelectivity())
			}
		}
		if st.hasLo || st.hasHi {
			factors = append(factors, st.estimate(col, hasCol))
		}
		for range st.rangeOther {
			factors = append(factors, unknownEstimate(0.33))
		}
		if st.hasLikeSingle {
			evalLike := func(pat string) {
				if hasCol {
					factors = append(factors, col.LikeSelectivityEstimate(pat))
				} else {
					kind, _, litRunes := classifyLikePattern(rawLikePattern(pat))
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
				factors = append(factors, Estimate{Value: 0.15 * nonNull, Lower: 0, Upper: nonNull})
			} else {
				factors = append(factors, unknownEstimate(0.15))
			}
		}
		if st.hasNeqSingle {
			if hasCol {
				nonNull := max(0, 1-col.NullFraction())
				exclVal, exclLo, exclHi, conf := 0.0, 0.0, 0.0, col.Distinct().Confidence
				addExcl := func(v string) {
					eq := col.EqualitySelectivityEstimate(v)
					exclVal, exclLo, exclHi = exclVal+eq.Value, exclLo+eq.Lower, exclHi+eq.Upper
					conf = min(conf, eq.Confidence)
				}
				addExcl(st.neqSingle)
				for _, v := range st.neqVals {
					addExcl(v)
				}
				factors = append(factors, Estimate{
					Value: max(0, nonNull-exclVal), Lower: max(0, nonNull-exclHi),
					Upper: max(0, nonNull-exclLo), Confidence: conf,
				}.Normalize(0.9))
			} else {
				factors = append(factors, unknownEstimate(max(0.1, 1.0-0.1*float64(1+len(st.neqVals)))))
			}
		}
		for range st.unboundNeq {
			if hasCol {
				nonNull := max(0, 1-col.NullFraction())
				d := col.Distinct()
				factors = append(factors, Estimate{
					Value: max(0, nonNull-nonNull/max(1.0, d.Value)), Lower: max(0, nonNull-nonNull/max(1.0, d.Lower)),
					Upper: max(0, nonNull-nonNull/max(1.0, d.Upper)), Confidence: d.Confidence,
				}.Normalize(0.9))
			} else {
				factors = append(factors, unknownEstimate(0.9))
			}
		}
		if st.hasIsNotNull && !st.hasStrict {
			if hasCol {
				factors = append(factors, ExactEstimate(max(0, 1-col.NullFraction())))
			} else {
				factors = append(factors, unknownEstimate(0.95))
			}
		}
		for range st.otherCount {
			factors = append(factors, unknownEstimate(0.5))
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

func (r *scalarRange) contains(val string) bool {
	if r.hasLo {
		if cmp, err := compareScalarJSON(val, r.loVal); err == nil && (cmp < 0 || cmp == 0 && !r.loInc) {
			return false
		}
	}
	if r.hasHi {
		if cmp, err := compareScalarJSON(val, r.hiVal); err == nil && (cmp > 0 || cmp == 0 && !r.hiInc) {
			return false
		}
	}
	return true
}

func (r *scalarRange) tightenLower(val string, inc bool) {
	if r.hasLo {
		if cmp, err := compareScalarJSON(val, r.loVal); err != nil || cmp < 0 || cmp == 0 && inc {
			return
		}
	}
	r.hasLo, r.loVal, r.loInc = true, val, inc
}

func (r *scalarRange) tightenUpper(val string, inc bool) {
	if r.hasHi {
		if cmp, err := compareScalarJSON(val, r.hiVal); err != nil || cmp > 0 || cmp == 0 && inc {
			return
		}
	}
	r.hasHi, r.hiVal, r.hiInc = true, val, inc
}

func (r *scalarRange) addComparison(p *Pred) {
	switch p.Kind {
	case PredLt, PredLte:
		r.tightenUpper(p.ValueJSON, p.Kind == PredLte)
	case PredGt, PredGte:
		r.tightenLower(p.ValueJSON, p.Kind == PredGte)
	}
}

// empty also recognizes contradictory bounds written as noncanonical JSON.
func (r *scalarRange) empty() bool {
	if !r.hasLo || !r.hasHi {
		return false
	}
	cmp, err := compareScalarJSON(r.loVal, r.hiVal)
	return err == nil && (cmp > 0 || cmp == 0 && (!r.loInc || !r.hiInc))
}

// Only canonical endpoints can be used as a single statistics lookup key.
func (r *scalarRange) canonicalBounds() (empty, point bool) {
	if !r.hasLo || !r.hasHi {
		return false, false
	}
	cmp, err := CompareCanonicalScalarJSON(r.loVal, r.hiVal)
	if err != nil {
		return false, false
	}
	return cmp > 0 || cmp == 0 && (!r.loInc || !r.hiInc), cmp == 0 && r.loInc && r.hiInc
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
	entry, ok := s.colEntry()
	if !ok || entry.histCount == 0 {
		return histBucketInfo{}, false
	}
	lo, ok := s.histSearch(entry, canonicalVal)
	if !ok {
		return histBucketInfo{}, false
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

func (r *scalarRange) estimate(col ColumnStatistic, hasCol bool) Estimate {
	if (r.hasLo && isNullScalarJSON(r.loVal)) || (r.hasHi && isNullScalarJSON(r.hiVal)) {
		return ExactEstimate(0)
	}
	if empty, point := r.canonicalBounds(); empty {
		return ExactEstimate(0)
	} else if point && hasCol {
		return col.EqualitySelectivityEstimate(r.loVal)
	}
	if !hasCol || col.HistogramCount() == 0 {
		if r.hasLo && r.hasHi {
			return Estimate{Value: 0.25, Lower: 0, Upper: 1, Confidence: 0}
		}
		return Estimate{Value: 1.0 / 3, Lower: 0, Upper: 1, Confidence: 0}
	}
	nonNull := max(0, 1-col.NullFraction())
	switch {
	case r.hasLo && r.hasHi:
		hiEst := col.LessThanSelectivityEstimate(r.hiVal, r.hiInc)
		loEst := col.LessThanSelectivityEstimate(r.loVal, !r.loInc)
		diff := hiEst.Value - loEst.Value
		if diff <= 0 {
			// Intra-bucket range: both bounds land in the same histogram bucket
			// so midpoint subtraction cancels to 0. Estimate within-bucket mass
			// via linear interpolation (when bucket lower+upper bounds exist)
			// or fractional bucket mass, floored at one distinct value's share.
			if bInfo, ok := findHistogramBucket(col, r.hiVal); ok && bInfo.bucketMass > 0 {
				unit := min(bInfo.bucketMass, bInfo.bucketMass/max(1.0, bInfo.bucketDistinct))
				val := clampSelectivity(bInfo.bucketMass*0.25, unit, bInfo.bucketMass)
				if bInfo.hasPrevUpper && bInfo.hasCurUpper {
					if loFrac, okLo := interpolateRangeFraction(bInfo.prevUpper, bInfo.curUpper, r.loVal); okLo {
						if hiFrac, okHi := interpolateRangeFraction(bInfo.prevUpper, bInfo.curUpper, r.hiVal); okHi {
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
	case r.hasHi:
		return col.LessThanSelectivityEstimate(r.hiVal, r.hiInc)
	default:
		ltEst := col.LessThanSelectivityEstimate(r.loVal, !r.loInc)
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
		v = canonicalScalarOrRaw(v)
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
