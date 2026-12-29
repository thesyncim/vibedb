package gateway

import (
	"math"
	"slices"

	queryplanner "github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (snap *Snapshot) distributedEstimates(
	bound *BoundPlan,
	route distribution.Route,
) (scanRows, scanBytes, outputRows, rowBytes float64) {
	tableCount := len(bound.tables)
	if tableCount == 0 {
		tableCount = 1
	}
	var (
		drivingRows       float64
		drivingTableRows  float64
		joinExpansion     = 1.0
		drivingStatistics TableStatistic
		hasDrivingStats   bool
	)
	for tableIndex := 0; tableIndex < tableCount; tableIndex++ {
		table := bound.table
		if len(bound.tables) != 0 {
			table = bound.tables[tableIndex]
		}
		selectedRows, tableRows, width, statistics, hasStatistics :=
			snap.routedTableEstimates(table, route)
		scanRows = boundedAdd(scanRows, selectedRows)
		scanBytes = boundedAdd(scanBytes, boundedProduct(selectedRows, width))
		rowBytes = boundedAdd(rowBytes, width)
		if tableIndex == 0 {
			drivingRows, drivingTableRows = selectedRows, tableRows
			drivingStatistics, hasDrivingStats = statistics, hasStatistics
		} else {
			// Colocation proves where a join executes, not uniqueness. Without
			// published join-key correlation, product cardinality is the safe
			// upper bound; max(1, rows) also preserves LEFT-join output.
			joinExpansion = boundedProduct(joinExpansion, max(1, selectedRows))
		}
	}
	rowBytes = max(1, rowBytes)
	if len(route.Targets) == 0 {
		return 0, 0, 0, rowBytes
	}
	outputRows = boundedProduct(drivingRows, joinExpansion)
	if !hasDrivingStats {
		return scanRows, scanBytes, outputRows, rowBytes
	}

	placement, _, _, placed := snap.plannerTableFor(bound.table)
	if !placed {
		return scanRows, scanBytes, outputRows, rowBytes
	}
	var inlineSelectivities [8]float64
	selectivities := inlineSelectivities[:0]
	domains, paths := bound.constraints, placement.Columns
	if len(bound.statConstraints) != 0 {
		domains, paths = bound.statConstraints, bound.statPaths
	}
	if len(domains) > len(inlineSelectivities) {
		selectivities = make([]float64, 0, len(domains))
	}
	if joint, ok := boundJointSelectivity(drivingStatistics, paths, domains); ok {
		return scanRows, scanBytes, boundedProduct(min(drivingRows, boundedProduct(drivingTableRows, joint.Upper)), joinExpansion), rowBytes
	}
	var scalarScratch [256]byte
	for ordinal, domain := range domains {
		if domain.Kind == distribution.DomainEmpty {
			return scanRows, scanBytes, 0, rowBytes
		}
		if domain.Kind != distribution.DomainFinite || ordinal >= len(paths) {
			continue
		}
		column, exists := drivingStatistics.Column(paths[ordinal])
		if !exists {
			continue
		}
		selectivity := 0.0
		complete := true
		for _, value := range domain.Values {
			canonical, valid := appendBoundStatisticScalar(scalarScratch[:0], value)
			if !valid {
				complete = false
				break
			}
			selectivity += column.EqualitySelectivityEstimateBytes(canonical).Upper
		}
		if complete {
			selectivities = append(selectivities, min(1, selectivity))
		}
	}
	if len(selectivities) != 0 {
		// Exponential backoff applies the strongest predicate fully and reduces
		// the independence assumption for each additional key correlation.
		slices.Sort(selectivities)
		combined, exponent := 1.0, 1.0
		for _, selectivity := range selectivities {
			combined *= math.Pow(selectivity, exponent)
			exponent *= .5
		}
		drivingOutput := min(drivingRows, boundedProduct(drivingTableRows, combined))
		outputRows = boundedProduct(drivingOutput, joinExpansion)
	}
	return scanRows, scanBytes, outputRows, rowBytes
}

func (snap *Snapshot) routedTableEstimates(
	table string,
	route distribution.Route,
) (selectedRows, tableRows, rowBytes float64, statistics TableStatistic, ok bool) {
	fallbackRows := boundedProduct(1000, float64(len(route.Targets)))
	rowBytes = 128
	statistics, ok = snap.Statistics(table)
	if !ok {
		return fallbackRows, fallbackRows, rowBytes, TableStatistic{}, false
	}
	tableRows = statistics.Rows().Normalize(fallbackRows).Upper
	rowBytes = max(1, statistics.RowBytes().Normalize(rowBytes).Upper)
	if len(route.Targets) == 0 {
		return 0, tableRows, rowBytes, statistics, true
	}
	partitionRows, completePartitions := 0.0, true
	for _, target := range route.Targets {
		estimate, exists := statistics.PartitionRows(string(target.Shard))
		if !exists {
			completePartitions = false
			break
		}
		partitionRows = boundedAdd(partitionRows, estimate.Normalize(tableRows).Upper)
	}
	if completePartitions {
		selectedRows = min(tableRows, partitionRows)
	} else {
		// A whole-table upper bound cannot be divided by shard count under skew.
		selectedRows = tableRows
	}
	return selectedRows, tableRows, rowBytes, statistics, true
}

func boundedAdd(left, right float64) float64 {
	if left >= math.MaxFloat64-right {
		return math.MaxFloat64
	}
	return left + right
}

func boundedProduct(left, right float64) float64 {
	if left == 0 || right == 0 {
		return 0
	}
	if left >= math.MaxFloat64/right {
		return math.MaxFloat64
	}
	return left * right
}

func appendBoundStatisticScalar(dst []byte, value distribution.Scalar) ([]byte, bool) {
	switch value.Kind() {
	case distribution.KindString:
		raw, _ := value.StringValue()
		canonical, err := queryplanner.AppendCanonicalStatisticStringBytes(dst, byteview.Bytes(raw))
		return canonical, err == nil
	case distribution.KindNumber:
		spelling, _ := value.NumberSpelling()
		canonical, err := queryplanner.AppendCanonicalStatisticNumber(dst, byteview.Bytes(spelling))
		return canonical, err == nil
	default:
		return dst, false
	}
}
