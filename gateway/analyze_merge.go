package gateway

import (
	"bytes"
	"math"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	queryplanner "github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	analyzeMaxMostCommon    = 64
	analyzeHistogramBuckets = 32
)

func mergeShardTableAnalyses(
	table string,
	seedCols []string,
	shards []*shardTableAnalysis,
) TableStatistics {
	ordered := slices.Clone(shards)
	slices.SortFunc(ordered, func(a, b *shardTableAnalysis) int {
		return strings.Compare(a.partition, b.partition)
	})

	var totalRows uint64
	var weightedDocBytes float64
	allCensus := true
	colSet := bytemap.NewSet(len(seedCols))
	allCols := make([]string, 0, len(seedCols))
	addCol := func(name string) {
		if colSet.AddString(name) {
			allCols = append(allCols, name)
		}
	}
	for _, c := range seedCols {
		addCol(c)
	}
	for _, sh := range ordered {
		if sh == nil {
			continue
		}
		totalRows += sh.exactRows
		if !sh.census {
			allCensus = false
		}
		if sh.scannedRows > 0 && sh.exactRows > 0 {
			avg := float64(sh.scannedDocBytes) / float64(sh.scannedRows)
			weightedDocBytes += avg * float64(sh.exactRows)
		}
		for _, ca := range sh.columns {
			addCol(ca.name)
		}
	}
	slices.SortFunc(allCols, func(a, b string) int {
		return strings.Compare(columnToJSONPointer(a), columnToJSONPointer(b))
	})

	avgRowBytes := 0.0
	if totalRows > 0 {
		avgRowBytes = weightedDocBytes / float64(totalRows)
	}
	out := TableStatistics{
		Table:      table,
		Rows:       queryplanner.ExactEstimate(float64(totalRows)),
		RowBytes:   queryplanner.ExactEstimate(avgRowBytes),
		Partitions: make([]PartitionStatistics, 0, len(ordered)),
	}
	for _, sh := range ordered {
		if sh == nil {
			continue
		}
		part := PartitionStatistics{
			Partition: sh.partition,
			Rows:      queryplanner.ExactEstimate(float64(sh.exactRows)),
		}
		if sh.exactRows > 0 {
			for _, col := range allCols {
				ca := sh.column(col)
				if ca == nil {
					continue
				}
				nonNull := ca.scannedNonNull
				if ca.hasExactAgg {
					nonNull = ca.exactNonNull
				}
				localDistinct := ca.sketch.estimate(float64(max(nonNull, ca.scannedNonNull)))
				if !sh.census && ca.scannedNonNull > 0 && nonNull > ca.scannedNonNull {
					localDistinct = scaleSampledDistinct(localDistinct, float64(ca.scannedNonNull), float64(nonNull), countShardSingletons(ca))
				}
				hasNulls := sh.exactRows > nonNull
				if hasNulls {
					localDistinct.Value = min(float64(sh.exactRows), localDistinct.Value+1)
					localDistinct.Lower = min(localDistinct.Value, localDistinct.Lower+1)
					localDistinct.Upper = min(float64(sh.exactRows), localDistinct.Upper+1)
				}
				part.Groups = append(part.Groups, GroupStatistics{
					Paths:    []string{columnToJSONPointer(col)},
					Distinct: localDistinct,
				})
			}
		}
		out.Partitions = append(out.Partitions, part)
	}

	for _, col := range allCols {
		colPath := columnToJSONPointer(col)
		colStat, groupStat := mergeColumnAcrossShards(col, colPath, totalRows, allCensus, ordered)
		out.Columns = append(out.Columns, colStat)
		if totalRows > 0 {
			out.Groups = append(out.Groups, groupStat)
		}
	}
	return out
}

func mergeColumnAcrossShards(
	colName, colPath string,
	totalRows uint64,
	allCensus bool,
	shards []*shardTableAnalysis,
) (ColumnStatistics, GroupStatistics) {
	if totalRows == 0 {
		return ColumnStatistics{
			Path:     colPath,
			Distinct: queryplanner.ExactEstimate(0),
		}, GroupStatistics{
			Paths:    []string{colPath},
			Distinct: queryplanner.ExactEstimate(0),
		}
	}

	mergedSketch := newAnalyzeDistinctSketch(analyzeDistinctSketchCap)
	var (
		exactAggComplete = true
		exactNonNullSum  uint64
		weightedNonNull  float64
		totalScannedNN   uint64
		weightedValBytes float64
		hasMin, hasMax   bool
		minVal, maxVal   []byte
		weightedValues   = bytemap.NewTable[float64](64)
		rawSampleCounts  = bytemap.NewTable[uint64](64)
		anyValueCapped   bool
	)

	for _, sh := range shards {
		if sh == nil || sh.exactRows == 0 {
			continue
		}
		ca := sh.column(colName)
		if ca == nil {
			// Column absent on this shard -> all rows NULL on this shard.
			continue
		}
		if ca.hasExactAgg {
			exactNonNullSum += ca.exactNonNull
		} else {
			exactAggComplete = false
		}
		weight := 1.0
		if sh.scannedRows > 0 {
			weight = float64(sh.exactRows) / float64(sh.scannedRows)
		}
		shardNN := float64(ca.scannedNonNull) * weight
		if ca.hasExactAgg {
			shardNN = float64(ca.exactNonNull)
		}
		weightedNonNull += shardNN
		totalScannedNN += ca.scannedNonNull
		if ca.scannedNonNull > 0 {
			avgVal := float64(ca.valueBytes) / float64(ca.scannedNonNull)
			weightedValBytes += avgVal * shardNN
		}
		mergedSketch.merge(ca.sketch)
		if ca.hasMin {
			if !hasMin {
				minVal, hasMin = ca.minVal, true
			} else if cmp, err := queryplanner.CompareCanonicalScalarJSON(byteview.String(ca.minVal), byteview.String(minVal)); err == nil && cmp < 0 {
				minVal = ca.minVal
			}
		}
		if ca.hasMax {
			if !hasMax {
				maxVal, hasMax = ca.maxVal, true
			} else if cmp, err := queryplanner.CompareCanonicalScalarJSON(byteview.String(ca.maxVal), byteview.String(maxVal)); err == nil && cmp > 0 {
				maxVal = ca.maxVal
			}
		}
		if ca.valueMapCapped {
			anyValueCapped = true
		}
		ca.valueCounts.Iterate(func(val []byte, cnt uint64) bool {
			if wp, ok := weightedValues.GetPtr(val); ok {
				*wp += float64(cnt) * weight
			} else {
				weightedValues.Put(val, float64(cnt)*weight)
			}
			if rp, ok := rawSampleCounts.GetPtr(val); ok {
				*rp += cnt
			} else {
				rawSampleCounts.Put(val, cnt)
			}
			return true
		})
	}

	var totalNonNull uint64
	if exactAggComplete {
		totalNonNull = min(exactNonNullSum, totalRows)
	} else {
		totalNonNull = min(uint64(math.Round(weightedNonNull)), totalRows)
	}
	totalNulls := totalRows - totalNonNull
	nullFrac := float64(totalNulls) / float64(totalRows)
	nonNullFrac := max(0.0, 1.0-nullFrac)

	avgValBytes := 0.0
	if totalNonNull > 0 {
		avgValBytes = weightedValBytes / float64(totalNonNull)
		if avgValBytes > math.MaxFloat32 {
			avgValBytes = math.MaxFloat32
		}
	}

	var distinct Estimate
	if totalNonNull == 0 {
		distinct = queryplanner.ExactEstimate(0)
	} else if allCensus {
		distinct = mergedSketch.estimate(float64(totalNonNull))
	} else {
		sampleEst := mergedSketch.estimate(float64(max(totalScannedNN, 1)))
		singletons := 0.0
		rawSampleCounts.Iterate(func(_ []byte, cnt uint64) bool {
			if cnt == 1 {
				singletons++
			}
			return true
		})
		if anyValueCapped && sampleEst.Value > float64(rawSampleCounts.Len()) {
			singletons += sampleEst.Value - float64(rawSampleCounts.Len())
		}
		distinct = scaleSampledDistinct(sampleEst, float64(totalScannedNN), float64(totalNonNull), singletons)
	}

	// Build MostCommon and Histogram strictly respecting planner.StatisticsCatalog bounds.
	var mostCommon []ValueFrequency
	var histogram []HistogramBucket
	if totalNonNull > 0 && nonNullFrac > 0 {
		entries, totalWeight := collectWeightedScalarEntries(weightedValues)
		mostCommon = buildAnalyzeMostCommon(entries, totalWeight, nonNullFrac, float64(totalNonNull), distinct.Value, allCensus && !anyValueCapped)
		histogram = buildAnalyzeHistogram(entries, totalWeight, weightedValues, nonNullFrac, distinct.Value, hasMin, byteview.String(minVal), hasMax, byteview.String(maxVal))
	}

	// GroupStatistics distinct includes NULL as one group when NULLs exist.
	groupDistinct := distinct
	if totalNulls > 0 {
		groupDistinct.Value = min(float64(totalRows), groupDistinct.Value+1)
		groupDistinct.Lower = min(groupDistinct.Value, groupDistinct.Lower+1)
		groupDistinct.Upper = min(float64(totalRows), groupDistinct.Upper+1)
	}
	var groupMCV []TupleFrequency
	if allCensus && !anyValueCapped {
		var totalGroupFreq float64
		maxTuples := int(math.Floor(groupDistinct.Upper))
		for _, vf := range mostCommon {
			if len(groupMCV) >= maxTuples {
				break
			}
			if totalGroupFreq+vf.Frequency > 1.0-1e-9 {
				break
			}
			groupMCV = append(groupMCV, TupleFrequency{
				Values:    []string{vf.Value},
				Frequency: queryplanner.ExactEstimate(vf.Frequency),
			})
			totalGroupFreq += vf.Frequency
		}
		if totalNulls > 0 && nullFrac > 0 && len(groupMCV) < maxTuples && totalGroupFreq+nullFrac <= 1.0 {
			groupMCV = append(groupMCV, TupleFrequency{
				Values:    []string{"null"},
				Frequency: queryplanner.ExactEstimate(nullFrac),
			})
		}
	}

	return ColumnStatistics{
		Path:          colPath,
		Distinct:      distinct,
		NullFraction:  nullFrac,
		AvgValueBytes: avgValBytes,
		MostCommon:    mostCommon,
		Histogram:     histogram,
	}, GroupStatistics{
		Paths:      []string{colPath},
		Distinct:   groupDistinct,
		MostCommon: groupMCV,
	}
}

// scaleSampledDistinct applies the Haas-Stokes / PostgreSQL analyze.c
// Charikar-Chaudhuri estimator to extrapolate sample NDV to full population N:
//
//	D_hat = (S * d) / (S - f1 + f1 * (S / N))
//
// Exact at both extremes: low-cardinality (f1 == 0 => D_hat == d) and unique
// columns (f1 == S => D_hat == N).
func scaleSampledDistinct(sampleEst Estimate, sampledRows, totalRows, singletons float64) Estimate {
	if totalRows <= 0 {
		return queryplanner.ExactEstimate(0)
	}
	if sampledRows <= 0 || sampledRows >= totalRows {
		return Estimate{
			Value:      min(totalRows, sampleEst.Value),
			Lower:      min(totalRows, sampleEst.Lower),
			Upper:      min(totalRows, sampleEst.Upper),
			Confidence: sampleEst.Confidence,
		}.Normalize(min(totalRows, sampleEst.Value))
	}
	f1 := min(singletons, sampledRows)
	d := sampleEst.Value
	denom := sampledRows - f1 + f1*(sampledRows/totalRows)
	est := d
	if denom > 0 {
		est = (sampledRows * d) / denom
	}
	est = min(totalRows, max(d, est))
	lower := min(est, max(1.0, sampleEst.Lower))
	upper := min(totalRows, max(est, est*1.25))
	conf := min(0.95, sampleEst.Confidence)
	if f1 == 0 && !math.IsNaN(sampleEst.Confidence) {
		upper = min(totalRows, max(est, sampleEst.Upper))
	}
	return Estimate{
		Value:      est,
		Lower:      lower,
		Upper:      upper,
		Confidence: conf,
	}.Normalize(est)
}

func countShardSingletons(ca *shardColumnAnalysis) float64 {
	if ca == nil {
		return 0
	}
	var f1 float64
	ca.valueCounts.Iterate(func(_ []byte, cnt uint64) bool {
		if cnt == 1 {
			f1++
		}
		return true
	})
	return f1
}

type weightedScalarEntry struct {
	value  []byte
	weight float64
}

func collectWeightedScalarEntries(weightedValues *bytemap.Table[float64]) ([]weightedScalarEntry, float64) {
	if weightedValues == nil || weightedValues.Len() == 0 {
		return nil, 0
	}
	var totalWeight float64
	entries := make([]weightedScalarEntry, 0, weightedValues.Len())
	weightedValues.Iterate(func(val []byte, w float64) bool {
		if w <= 0 {
			return true
		}
		totalWeight += w
		entries = append(entries, weightedScalarEntry{value: val, weight: w})
		return true
	})
	return entries, totalWeight
}

func buildAnalyzeMostCommon(
	entries []weightedScalarEntry,
	totalWeight float64,
	nonNullFrac float64,
	totalNonNull float64,
	distinct float64,
	exactMap bool,
) []ValueFrequency {
	if len(entries) == 0 || totalWeight <= 0 || nonNullFrac <= 0 {
		return nil
	}
	slices.SortFunc(entries, func(a, b weightedScalarEntry) int {
		if a.weight != b.weight {
			if a.weight > b.weight {
				return -1
			}
			return 1
		}
		return bytes.Compare(a.value, b.value)
	})

	denom := totalWeight
	if !exactMap && totalNonNull > denom {
		denom = totalNonNull
	}

	// Reserve a tiny epsilon below nonNullFrac so floating-point summation can
	// never trip validateColumnStatistic's commonTotal <= 1 - NullFraction check.
	maxCommonSum := nonNullFrac * (1.0 - 1e-9)
	minThreshold := 0.0
	if !exactMap || distinct > float64(analyzeMaxMostCommon) {
		minThreshold = max(0.005, 1.5*nonNullFrac/max(distinct, 1.0))
	}

	limit := min(len(entries), analyzeMaxMostCommon)
	out := make([]ValueFrequency, 0, limit)
	var sum float64
	for i := 0; i < limit; i++ {
		freq := (entries[i].weight / denom) * nonNullFrac
		if freq <= 0 || freq < minThreshold {
			continue
		}
		if sum+freq > maxCommonSum {
			freq = maxCommonSum - sum
			if freq <= 1e-12 {
				break
			}
		}
		out = append(out, ValueFrequency{Value: string(entries[i].value), Frequency: freq})
		sum += freq
	}
	return out
}

func buildAnalyzeHistogram(
	entries []weightedScalarEntry,
	totalWeight float64,
	weightedValues *bytemap.Table[float64],
	nonNullFrac float64,
	distinct float64,
	hasMin bool,
	minVal string,
	hasMax bool,
	maxVal string,
) []HistogramBucket {
	if nonNullFrac <= 0 {
		return nil
	}
	// Anchor exact min/max if absent from the tracked value map.
	if hasMin && (weightedValues == nil || !weightedValues.HasString(minVal)) {
		entries = append(entries, weightedScalarEntry{value: byteview.Bytes(minVal)})
	}
	if hasMax && (!hasMin || maxVal != minVal) && (weightedValues == nil || !weightedValues.HasString(maxVal)) {
		entries = append(entries, weightedScalarEntry{value: byteview.Bytes(maxVal)})
	}
	if len(entries) == 0 {
		return nil
	}
	slices.SortFunc(entries, func(a, b weightedScalarEntry) int {
		av := byteview.String(a.value)
		bv := byteview.String(b.value)
		cmp, err := queryplanner.CompareCanonicalScalarJSON(av, bv)
		if err != nil {
			return bytes.Compare(a.value, b.value)
		}
		return cmp
	})
	// Deduplicate any equal canonical keys (should already be unique).
	deduped := entries[:0]
	for _, e := range entries {
		if len(deduped) > 0 {
			prev := byteview.String(deduped[len(deduped)-1].value)
			cur := byteview.String(e.value)
			if cmp, err := queryplanner.CompareCanonicalScalarJSON(prev, cur); err == nil && cmp == 0 {
				deduped[len(deduped)-1].weight += e.weight
				continue
			}
		}
		deduped = append(deduped, e)
	}
	entries = deduped

	maxFreq := min(1.0, nonNullFrac)
	if len(entries) == 1 {
		return []HistogramBucket{{
			Upper:     string(entries[0].value),
			Frequency: maxFreq,
			Distinct:  max(1.0, min(distinct, 1.0)),
		}}
	}

	// Build strictly increasing cumulative buckets anchored at entries[0] (exact min)
	// and entries[len-1] (exact max), with up to analyzeHistogramBuckets-2 interior
	// equi-depth quantile boundaries.
	totalDistinct := max(float64(len(entries)), distinct)
	buckets := make([]HistogramBucket, 0, min(len(entries), analyzeHistogramBuckets))

	minFreq := maxFreq / max(totalDistinct, 2.0) * 0.5
	if totalWeight > 0 && entries[0].weight > 0 {
		minFreq = (entries[0].weight / totalWeight) * maxFreq
	}
	// Guarantee strictly positive and strictly below maxFreq so the final bucket increases.
	minFreq = max(minFreq, maxFreq*1e-6)
	if minFreq >= maxFreq*(1.0-1e-6) {
		minFreq = maxFreq * 0.5
	}
	buckets = append(buckets, HistogramBucket{
		Upper:     string(entries[0].value),
		Frequency: minFreq,
		Distinct:  1,
	})

	interiorSlots := analyzeHistogramBuckets - 2
	if len(entries) > 2 && interiorSlots > 0 && totalWeight > 0 {
		cumWeight := entries[0].weight
		nextTarget := 1
		step := totalWeight / float64(interiorSlots+1)
		for i := 1; i < len(entries)-1; i++ {
			cumWeight += entries[i].weight
			if cumWeight < float64(nextTarget)*step {
				continue
			}
			for nextTarget <= interiorSlots && cumWeight >= float64(nextTarget)*step {
				nextTarget++
			}
			freq := (cumWeight / totalWeight) * maxFreq
			prev := buckets[len(buckets)-1]
			if freq <= prev.Frequency+1e-9 || freq >= maxFreq-1e-9 {
				continue
			}
			if cmp, err := queryplanner.CompareCanonicalScalarJSON(prev.Upper, byteview.String(entries[i].value)); err != nil || cmp >= 0 {
				continue
			}
			distAt := max(prev.Distinct, math.Round(totalDistinct*(freq/maxFreq)))
			buckets = append(buckets, HistogramBucket{
				Upper:     string(entries[i].value),
				Frequency: freq,
				Distinct:  distAt,
			})
			if len(buckets) >= analyzeHistogramBuckets-1 {
				break
			}
		}
	}

	last := entries[len(entries)-1]
	prev := buckets[len(buckets)-1]
	if cmp, err := queryplanner.CompareCanonicalScalarJSON(prev.Upper, byteview.String(last.value)); err == nil && cmp < 0 && maxFreq > prev.Frequency {
		buckets = append(buckets, HistogramBucket{
			Upper:     string(last.value),
			Frequency: maxFreq,
			Distinct:  max(prev.Distinct, totalDistinct),
		})
	} else {
		buckets[len(buckets)-1].Frequency = maxFreq
		buckets[len(buckets)-1].Distinct = max(buckets[len(buckets)-1].Distinct, totalDistinct)
	}
	return buckets
}
