package planner

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"unicode/utf8"
)

var ErrInvalidStatistics = errors.New("planner: invalid statistics")

// TableStatistics is the cold input for one ANALYZE/statistics publication.
// Rows and RowBytes include uncertainty; the optimizer may price their Upper
// bound for latency-sensitive queries. Columns are sparse: unobserved columns
// consume no directory entry.
type TableStatistics struct {
	Table      string                `json:"table"`
	Rows       Estimate              `json:"rows"`
	RowBytes   Estimate              `json:"row_bytes"`
	Columns    []ColumnStatistics    `json:"columns,omitempty"`
	Partitions []PartitionStatistics `json:"partitions,omitempty"`
	Groups     []GroupStatistics     `json:"groups,omitempty"`
}

// PartitionStatistics is an optional topology-pinned row estimate for one
// physical partition/shard. A distributed cost model can sum selected
// partitions without assuming table rows are uniformly distributed.
type PartitionStatistics struct {
	Partition string            `json:"partition"`
	Rows      Estimate          `json:"rows"`
	Groups    []GroupStatistics `json:"groups,omitempty"`
}

// ColumnStatistics contains the selectivity facts with the highest practical
// value per retained byte. MostCommon handles skewed equality predicates;
// Histogram is an equi-depth cumulative distribution for range predicates.
// Values are canonical JSON scalars supplied by the collector.
type ColumnStatistics struct {
	Path          string            `json:"path"`
	Distinct      Estimate          `json:"distinct"`
	NullFraction  float64           `json:"null_fraction"`
	AvgValueBytes float64           `json:"avg_value_bytes"`
	MostCommon    []ValueFrequency  `json:"most_common,omitempty"`
	Histogram     []HistogramBucket `json:"histogram,omitempty"`
}

// ValueFrequency is one heavy hitter and its fraction of all table rows.
type ValueFrequency struct {
	Value     string  `json:"value"`
	Frequency float64 `json:"frequency"`
}

// HistogramBucket is one increasing upper bound in an equi-depth histogram.
// Frequency is cumulative and therefore increases through (0, 1]. Distinct is
// the estimated number of distinct non-null values at or below Upper.
type HistogramBucket struct {
	Upper     string  `json:"upper"`
	Frequency float64 `json:"frequency"`
	Distinct  float64 `json:"distinct"`
}

type statisticStringRef struct {
	offset uint32
	length uint32
}

type compactEstimate struct {
	value      float64
	upper      float64
	lowerCode  float32
	confidence float32
}

func newCompactEstimate(estimate Estimate, fallback float64) compactEstimate {
	e := estimate.Normalize(fallback)
	lowerCode := conservativeFloat32(e.Lower)
	if e.Lower > math.MaxFloat32 && e.Value > 0 {
		// Negative codes store a scale-free ratio. Ordinary magnitudes retain
		// the previous absolute representation and its useful exact values. Both
		// encodings round down so a compact lower bound never becomes optimistic.
		lowerCode = -conservativeFloat32(min(1, e.Lower/e.Value))
	}
	return compactEstimate{
		value: e.Value, upper: e.Upper, lowerCode: lowerCode, confidence: conservativeFloat32(e.Confidence),
	}
}

func conservativeFloat32(value float64) float32 {
	encoded := float32(value)
	if float64(encoded) > value {
		encoded = math.Nextafter32(encoded, 0)
	}
	return encoded
}

func conservativeUpperFloat32(value float64) float32 {
	encoded := float32(value)
	if float64(encoded) < value {
		encoded = math.Nextafter32(encoded, float32(math.Inf(1)))
	}
	return encoded
}

func (e compactEstimate) lower() float64 {
	if e.lowerCode < 0 {
		return min(e.value, e.value*float64(-e.lowerCode))
	}
	return min(e.value, float64(e.lowerCode))
}

func (e compactEstimate) public() Estimate {
	return Estimate{
		Value: e.value, Lower: e.lower(), Upper: e.upper, Confidence: float64(e.confidence),
	}
}

// compactTableStatistic is exactly 64 bytes on supported targets: two compact
// estimates, one interned name, and one column run.
type compactTableStatistic struct {
	name        statisticStringRef
	rows        compactEstimate
	rowBytes    compactEstimate
	columnBase  uint32
	columnCount uint32
}

// compactColumnStatistic is a fixed 64-byte sparse record. Variable skew and
// histogram data live in flat shared runs, so a column with no such data pays
// no per-column slice headers or allocations.
type compactColumnStatistic struct {
	path          statisticStringRef
	distinct      compactEstimate
	nullFraction  float32
	avgValueBytes float32
	commonBase    uint32
	commonCount   uint32
	histBase      uint32
	histCount     uint32
	commonTotal   float64
}

type compactValueFrequency struct {
	value     statisticStringRef
	frequency float64
}

type compactHistogramBucket struct {
	upper     statisticStringRef
	frequency float64
	distinct  float64
}

// compactPartitionStatistic is a 40-byte composite-keyed row estimate. It is
// global rather than linked from the 64-byte table record, preserving that hot
// directory shape for catalogs that do not publish per-partition statistics.
type compactPartitionStatistic struct {
	table     statisticStringRef
	partition statisticStringRef
	rows      compactEstimate
}

// StatisticsCatalog is an immutable, compact statistics snapshot. Lookups are
// binary searches over sorted flat directories and allocate nothing. It can be
// pinned to the same generation as routing metadata without putting mutable
// feedback in the query path.
type StatisticsCatalog struct {
	generation  uint64
	tables      []compactTableStatistic
	columns     []compactColumnStatistic
	common      []compactValueFrequency
	histogram   []compactHistogramBucket
	partitions  []compactPartitionStatistic
	arena       string
	groups      []compactGroupStatistic
	groupPaths  []statisticStringRef
	tuples      []compactTupleFrequency
	tupleValues []statisticStringRef
	groupArena  string
}

// NewStatisticsCatalog validates and compacts one generation. A nil descriptor
// slice returns a usable empty catalog.
func NewStatisticsCatalog(generation uint64, descriptors []TableStatistics) (*StatisticsCatalog, error) {
	ordered := slices.Clone(descriptors)
	slices.SortFunc(ordered, func(a, b TableStatistics) int { return strings.Compare(a.Table, b.Table) })
	catalog := &StatisticsCatalog{generation: generation}
	if len(ordered) == 0 {
		return catalog, nil
	}
	stringBytes := uint64(0)
	columnCount, commonCount, histogramCount, partitionCount := uint64(0), uint64(0), uint64(0), uint64(0)
	for i := range ordered {
		table := &ordered[i]
		stringBytes += uint64(len(table.Table))
		columnCount += uint64(len(table.Columns))
		partitionCount += uint64(len(table.Partitions))
		for j := range table.Columns {
			column := &table.Columns[j]
			stringBytes += uint64(len(column.Path))
			commonCount += uint64(len(column.MostCommon))
			histogramCount += uint64(len(column.Histogram))
			for _, value := range column.MostCommon {
				stringBytes += uint64(len(value.Value))
			}
			for _, bucket := range column.Histogram {
				stringBytes += uint64(len(bucket.Upper))
			}
		}
		for partitionIndex := range table.Partitions {
			stringBytes += uint64(len(table.Partitions[partitionIndex].Partition))
		}
	}
	maxUint32 := uint64(^uint32(0))
	if columnCount > maxUint32 || commonCount > maxUint32 || histogramCount > maxUint32 ||
		partitionCount > maxUint32 || stringBytes > maxUint32 {
		return nil, fmt.Errorf("%w: compact statistics capacity exceeded", ErrInvalidStatistics)
	}
	catalog.tables = make([]compactTableStatistic, 0, len(ordered))
	catalog.columns = make([]compactColumnStatistic, 0, int(columnCount))
	catalog.common = make([]compactValueFrequency, 0, int(commonCount))
	catalog.histogram = make([]compactHistogramBucket, 0, int(histogramCount))
	catalog.partitions = make([]compactPartitionStatistic, 0, int(partitionCount))
	arena := make([]byte, 0, int(stringBytes))
	type internSlot struct {
		hash uint64
		ref  statisticStringRef
		used bool
	}
	internEst := max(64, nextIndexPow2((len(ordered)+int(columnCount)+int(commonCount)+int(histogramCount)+int(partitionCount))*2+1))
	internSlots := make([]internSlot, internEst)
	internCount := 0
	hashString := func(s string) uint64 {
		var h uint64 = 14695981039346656037
		for i := range len(s) {
			h ^= uint64(s[i])
			h *= 1099511628211
		}
		return h ^ (h >> 32)
	}
	intern := func(value string) statisticStringRef {
		h := hashString(value)
		m := uint64(len(internSlots) - 1)
		for pos := h & m; ; pos = (pos + 1) & m {
			sl := &internSlots[pos]
			if !sl.used {
				ref := statisticStringRef{offset: uint32(len(arena)), length: uint32(len(value))}
				arena = append(arena, value...)
				sl.hash = h
				sl.ref = ref
				sl.used = true
				internCount++
				if (internCount+1)*10 > len(internSlots)*7 {
					old := internSlots
					next := make([]internSlot, len(old)*2)
					nm := uint64(len(next) - 1)
					for _, os := range old {
						if !os.used {
							continue
						}
						np := os.hash & nm
						for next[np].used {
							np = (np + 1) & nm
						}
						next[np] = os
					}
					internSlots = next
				}
				return ref
			}
			if sl.hash == h && int(sl.ref.length) == len(value) && string(arena[sl.ref.offset:sl.ref.offset+sl.ref.length]) == value {
				return sl.ref
			}
		}
	}

	var (
		colBuf  []ColumnStatistics
		partBuf []PartitionStatistics
		mcBuf   []ValueFrequency
		histBuf []HistogramBucket
	)
	for i := range ordered {
		table := &ordered[i]
		if table.Table == "" || !utf8.ValidString(table.Table) {
			return nil, statisticsError(table.Table, "table name is empty or invalid UTF-8")
		}
		if i != 0 && ordered[i-1].Table == table.Table {
			return nil, statisticsError(table.Table, "duplicate table")
		}
		if err := validateEstimate(table.Rows, "row count"); err != nil {
			return nil, statisticsError(table.Table, err.Error())
		}
		if err := validateEstimate(table.RowBytes, "row width"); err != nil {
			return nil, statisticsError(table.Table, err.Error())
		}
		tableEntry := compactTableStatistic{
			name: intern(table.Table), rows: newCompactEstimate(table.Rows, 1000),
			rowBytes:   newCompactEstimate(table.RowBytes, 128),
			columnBase: uint32(len(catalog.columns)), columnCount: uint32(len(table.Columns)),
		}
		if nCols := len(table.Columns); nCols > 0 {
			if cap(colBuf) < nCols {
				colBuf = make([]ColumnStatistics, nCols)
			} else {
				colBuf = colBuf[:nCols]
			}
			copy(colBuf, table.Columns)
			slices.SortFunc(colBuf, func(a, b ColumnStatistics) int {
				return strings.Compare(a.Path, b.Path)
			})
			for j := range colBuf {
				column := &colBuf[j]
				if nMC := len(column.MostCommon); nMC > 0 {
					if cap(mcBuf) < nMC {
						mcBuf = make([]ValueFrequency, nMC)
					} else {
						mcBuf = mcBuf[:nMC]
					}
					copy(mcBuf, column.MostCommon)
					for valueIndex := range mcBuf {
						canonical, err := CanonicalScalarJSON(mcBuf[valueIndex].Value)
						if err != nil {
							return nil, statisticsError(table.Table, column.Path+": heavy hitter: "+err.Error())
						}
						mcBuf[valueIndex].Value = canonical
					}
					slices.SortFunc(mcBuf, func(a, b ValueFrequency) int {
						return strings.Compare(a.Value, b.Value)
					})
					column.MostCommon = mcBuf
				} else {
					column.MostCommon = nil
				}
				if nHist := len(column.Histogram); nHist > 0 {
					if cap(histBuf) < nHist {
						histBuf = make([]HistogramBucket, nHist)
					} else {
						histBuf = histBuf[:nHist]
					}
					copy(histBuf, column.Histogram)
					for bucketIndex := range histBuf {
						canonical, err := CanonicalScalarJSON(histBuf[bucketIndex].Upper)
						if err != nil {
							return nil, statisticsError(table.Table, column.Path+": histogram: "+err.Error())
						}
						histBuf[bucketIndex].Upper = canonical
					}
					column.Histogram = histBuf
				} else {
					column.Histogram = nil
				}
				if err := validateColumnStatistic(table.Table, colBuf, j); err != nil {
					return nil, err
				}
				entry := compactColumnStatistic{
					path: intern(column.Path), distinct: newCompactEstimate(column.Distinct, 100),
					nullFraction:  conservativeFloat32(column.NullFraction),
					avgValueBytes: conservativeUpperFloat32(column.AvgValueBytes),
					commonBase:    uint32(len(catalog.common)), commonCount: uint32(len(column.MostCommon)),
					histBase: uint32(len(catalog.histogram)), histCount: uint32(len(column.Histogram)),
					commonTotal: commonFrequencyTotal(column.MostCommon),
				}
				for _, value := range column.MostCommon {
					catalog.common = append(catalog.common, compactValueFrequency{
						value: intern(value.Value), frequency: value.Frequency,
					})
				}
				for _, bucket := range column.Histogram {
					catalog.histogram = append(catalog.histogram, compactHistogramBucket{
						upper: intern(bucket.Upper), frequency: bucket.Frequency, distinct: bucket.Distinct,
					})
				}
				catalog.columns = append(catalog.columns, entry)
			}
		}
		if nParts := len(table.Partitions); nParts > 0 {
			if cap(partBuf) < nParts {
				partBuf = make([]PartitionStatistics, nParts)
			} else {
				partBuf = partBuf[:nParts]
			}
			copy(partBuf, table.Partitions)
			slices.SortFunc(partBuf, func(a, b PartitionStatistics) int {
				return strings.Compare(a.Partition, b.Partition)
			})
			for partitionIndex := range partBuf {
				partition := &partBuf[partitionIndex]
				if partition.Partition == "" || !utf8.ValidString(partition.Partition) {
					return nil, statisticsError(table.Table, "partition name is empty or invalid UTF-8")
				}
				if partitionIndex != 0 && partBuf[partitionIndex-1].Partition == partition.Partition {
					return nil, statisticsError(table.Table, "duplicate partition "+partition.Partition)
				}
				if err := validateEstimate(partition.Rows, "partition row count"); err != nil {
					return nil, statisticsError(table.Table, partition.Partition+": "+err.Error())
				}
				catalog.partitions = append(catalog.partitions, compactPartitionStatistic{
					table: tableEntry.name, partition: intern(partition.Partition),
					rows: newCompactEstimate(partition.Rows, 0),
				})
			}
		}
		catalog.tables = append(catalog.tables, tableEntry)
	}
	if uint64(len(arena)) > maxUint32 {
		return nil, fmt.Errorf("%w: compact statistics capacity exceeded", ErrInvalidStatistics)
	}
	catalog.arena = string(arena)
	if err := catalog.buildGroups(ordered); err != nil {
		return nil, err
	}
	return catalog, nil
}

func validateColumnStatistic(table string, columns []ColumnStatistics, index int) error {
	column := &columns[index]
	if column.Path == "" || !utf8.ValidString(column.Path) {
		return statisticsError(table, "column path is empty or invalid UTF-8")
	}
	if index != 0 && columns[index-1].Path == column.Path {
		return statisticsError(table, "duplicate column path "+column.Path)
	}
	if err := validateEstimate(column.Distinct, "distinct count"); err != nil {
		return statisticsError(table, column.Path+": "+err.Error())
	}
	if !finiteFraction(column.NullFraction) {
		return statisticsError(table, column.Path+": null fraction is outside [0,1]")
	}
	if !finiteNonNegative(column.AvgValueBytes) || column.AvgValueBytes > math.MaxFloat32 {
		return statisticsError(table, column.Path+": average value width is invalid")
	}
	commonTotal := 0.0
	for valueIndex, value := range column.MostCommon {
		if valueIndex != 0 && column.MostCommon[valueIndex-1].Value == value.Value {
			return statisticsError(table, column.Path+": duplicate heavy hitter")
		}
		if !finiteFraction(value.Frequency) || value.Frequency == 0 {
			return statisticsError(table, column.Path+": heavy-hitter frequency is outside (0,1]")
		}
		commonTotal += value.Frequency
	}
	if commonTotal > 1-column.NullFraction+1e-6 {
		return statisticsError(table, column.Path+": heavy hitters exceed non-null frequency")
	}
	previousFrequency, previousDistinct := 0.0, 0.0
	previousUpper := ""
	for _, bucket := range column.Histogram {
		if !finiteFraction(bucket.Frequency) || bucket.Frequency <= previousFrequency {
			return statisticsError(table, column.Path+": histogram frequencies are not increasing")
		}
		if !finiteNonNegative(bucket.Distinct) || bucket.Distinct < previousDistinct {
			return statisticsError(table, column.Path+": histogram distinct counts regress")
		}
		if previousUpper != "" {
			comparison, err := CompareCanonicalScalarJSON(previousUpper, bucket.Upper)
			if err != nil || comparison >= 0 {
				return statisticsError(table, column.Path+": histogram upper bounds are not increasing")
			}
		}
		previousFrequency, previousDistinct = bucket.Frequency, bucket.Distinct
		previousUpper = bucket.Upper
	}
	if previousFrequency > 1-column.NullFraction+1e-6 {
		return statisticsError(table, column.Path+": histogram exceeds non-null frequency")
	}
	return nil
}

func commonFrequencyTotal(values []ValueFrequency) float64 {
	total := 0.0
	for _, value := range values {
		total += value.Frequency
	}
	return total
}

func validateEstimate(estimate Estimate, label string) error {
	values := [...]float64{estimate.Value, estimate.Lower, estimate.Upper, estimate.Confidence}
	for _, value := range values {
		if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
			return fmt.Errorf("%s estimate is invalid", label)
		}
	}
	if estimate.Lower > estimate.Value || estimate.Upper < estimate.Value || estimate.Confidence > 1 {
		return fmt.Errorf("%s estimate interval is invalid", label)
	}
	return nil
}

func finiteFraction(value float64) bool {
	return finiteNonNegative(value) && value <= 1
}

func statisticsError(table, reason string) error {
	if table == "" {
		return fmt.Errorf("%w: %s", ErrInvalidStatistics, reason)
	}
	return fmt.Errorf("%w: table %q: %s", ErrInvalidStatistics, table, reason)
}

func (c *StatisticsCatalog) Generation() uint64 {
	if c == nil {
		return 0
	}
	return c.generation
}

// Descriptors reconstructs an independently owned cold representation for
// persistence or publication. Query planning uses the compact views instead.
func (c *StatisticsCatalog) Descriptors() []TableStatistics {
	if c == nil || len(c.tables) == 0 {
		return nil
	}
	out := make([]TableStatistics, len(c.tables))
	partitionCursor := 0
	for tableIndex := range c.tables {
		table := c.tables[tableIndex]
		descriptor := &out[tableIndex]
		descriptor.Table = strings.Clone(c.string(table.name))
		descriptor.Rows = table.rows.public()
		descriptor.RowBytes = table.rowBytes.public()
		descriptor.Groups = c.groupDescriptors(uint32(tableIndex), "")
		partitionStart := partitionCursor
		for partitionCursor < len(c.partitions) && c.partitions[partitionCursor].table == table.name {
			partitionCursor++
		}
		descriptor.Partitions = make([]PartitionStatistics, partitionCursor-partitionStart)
		for i := partitionStart; i < partitionCursor; i++ {
			partition := c.partitions[i]
			descriptor.Partitions[i-partitionStart] = PartitionStatistics{
				Partition: strings.Clone(c.string(partition.partition)), Rows: partition.rows.public(),
				Groups: c.groupDescriptors(uint32(tableIndex), c.string(partition.partition)),
			}
		}
		descriptor.Columns = make([]ColumnStatistics, table.columnCount)
		for columnOffset := uint32(0); columnOffset < table.columnCount; columnOffset++ {
			entry := c.columns[table.columnBase+columnOffset]
			column := &descriptor.Columns[columnOffset]
			column.Path = strings.Clone(c.string(entry.path))
			column.Distinct = entry.distinct.public()
			column.NullFraction = float64(entry.nullFraction)
			column.AvgValueBytes = float64(entry.avgValueBytes)
			column.MostCommon = make([]ValueFrequency, entry.commonCount)
			for i := uint32(0); i < entry.commonCount; i++ {
				value := c.common[entry.commonBase+i]
				column.MostCommon[i] = ValueFrequency{
					Value: strings.Clone(c.string(value.value)), Frequency: value.frequency,
				}
			}
			column.Histogram = make([]HistogramBucket, entry.histCount)
			for i := uint32(0); i < entry.histCount; i++ {
				bucket := c.histogram[entry.histBase+i]
				column.Histogram[i] = HistogramBucket{
					Upper:     strings.Clone(c.string(bucket.upper)),
					Frequency: bucket.frequency, Distinct: bucket.distinct,
				}
			}
		}
	}
	return out
}

var (
	compactTableStatisticBytes     = uint64(reflect.TypeFor[compactTableStatistic]().Size())
	compactColumnStatisticBytes    = uint64(reflect.TypeFor[compactColumnStatistic]().Size())
	compactValueFrequencyBytes     = uint64(reflect.TypeFor[compactValueFrequency]().Size())
	compactHistogramBucketBytes    = uint64(reflect.TypeFor[compactHistogramBucket]().Size())
	compactPartitionStatisticBytes = uint64(reflect.TypeFor[compactPartitionStatistic]().Size())
)

// RetainedBytes reports the exact owned flat-directory capacities plus the
// interned string arena. It excludes one StatisticsCatalog header.
func (c *StatisticsCatalog) RetainedBytes() uint64 {
	if c == nil {
		return 0
	}
	return uint64(cap(c.tables))*compactTableStatisticBytes +
		uint64(cap(c.columns))*compactColumnStatisticBytes +
		uint64(cap(c.common))*compactValueFrequencyBytes +
		uint64(cap(c.histogram))*compactHistogramBucketBytes +
		uint64(cap(c.partitions))*compactPartitionStatisticBytes +
		uint64(len(c.arena)) + c.groupRetainedBytes()
}

// TableStatistic is an immutable allocation-free view into one catalog.
type TableStatistic struct {
	catalog *StatisticsCatalog
	index   uint32
}

func (c *StatisticsCatalog) Table(name string) (TableStatistic, bool) {
	if c == nil {
		return TableStatistic{}, false
	}
	lo, hi := 0, len(c.tables)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if c.string(c.tables[mid].name) < name {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == len(c.tables) || c.string(c.tables[lo].name) != name {
		return TableStatistic{}, false
	}
	return TableStatistic{catalog: c, index: uint32(lo)}, true
}

func (s TableStatistic) Name() string {
	if s.catalog == nil || int(s.index) >= len(s.catalog.tables) {
		return ""
	}
	return s.catalog.string(s.catalog.tables[s.index].name)
}

func (s TableStatistic) Rows() Estimate {
	if s.catalog == nil || int(s.index) >= len(s.catalog.tables) {
		return Estimate{}
	}
	return s.catalog.tables[s.index].rows.public()
}

func (s TableStatistic) RowBytes() Estimate {
	if s.catalog == nil || int(s.index) >= len(s.catalog.tables) {
		return Estimate{}
	}
	return s.catalog.tables[s.index].rowBytes.public()
}

// PartitionRows returns the immutable row estimate for one physical partition.
// The composite table/partition binary search allocates nothing.
func (s TableStatistic) PartitionRows(partition string) (Estimate, bool) {
	if s.catalog == nil || int(s.index) >= len(s.catalog.tables) {
		return Estimate{}, false
	}
	tableName := s.catalog.string(s.catalog.tables[s.index].name)
	lo, hi := 0, len(s.catalog.partitions)
	for lo < hi {
		mid := lo + (hi-lo)/2
		entry := s.catalog.partitions[mid]
		entryTable := s.catalog.string(entry.table)
		if entryTable < tableName ||
			(entryTable == tableName && s.catalog.string(entry.partition) < partition) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == len(s.catalog.partitions) {
		return Estimate{}, false
	}
	entry := s.catalog.partitions[lo]
	if s.catalog.string(entry.table) != tableName || s.catalog.string(entry.partition) != partition {
		return Estimate{}, false
	}
	return entry.rows.public(), true
}

func (s TableStatistic) Column(path string) (ColumnStatistic, bool) {
	if s.catalog == nil || int(s.index) >= len(s.catalog.tables) {
		return ColumnStatistic{}, false
	}
	table := s.catalog.tables[s.index]
	lo, hi := uint32(0), table.columnCount
	for lo < hi {
		mid := lo + (hi-lo)/2
		entry := s.catalog.columns[table.columnBase+mid]
		if s.catalog.string(entry.path) < path {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == table.columnCount {
		return ColumnStatistic{}, false
	}
	index := table.columnBase + lo
	if s.catalog.string(s.catalog.columns[index].path) != path {
		return ColumnStatistic{}, false
	}
	return ColumnStatistic{catalog: s.catalog, index: index}, true
}

type ColumnStatistic struct {
	catalog *StatisticsCatalog
	index   uint32
}

func (s ColumnStatistic) Path() string {
	if s.catalog == nil || int(s.index) >= len(s.catalog.columns) {
		return ""
	}
	return s.catalog.string(s.catalog.columns[s.index].path)
}

func (s ColumnStatistic) Distinct() Estimate {
	if s.catalog == nil || int(s.index) >= len(s.catalog.columns) {
		return Estimate{}
	}
	return s.catalog.columns[s.index].distinct.public()
}

func (s ColumnStatistic) NullFraction() float64 {
	if s.catalog == nil || int(s.index) >= len(s.catalog.columns) {
		return 0
	}
	return float64(s.catalog.columns[s.index].nullFraction)
}

func (s ColumnStatistic) AvgValueBytes() float64 {
	if s.catalog == nil || int(s.index) >= len(s.catalog.columns) {
		return 0
	}
	return float64(s.catalog.columns[s.index].avgValueBytes)
}

// EqualitySelectivity estimates path = canonicalScalar. It uses a heavy hitter
// exactly when present and distributes the remaining non-null mass over the
// remaining distinct values otherwise.
func (s ColumnStatistic) EqualitySelectivity(canonicalScalar string) float64 {
	return s.EqualitySelectivityEstimate(canonicalScalar).Value
}

// EqualitySelectivityEstimate returns a risk-aware selectivity interval. Tail
// bounds use the NDV interval inversely: a smaller possible NDV means a larger
// possible equality result. canonicalScalar must be the output of
// [CanonicalScalarJSON]; keeping canonicalization off this hot lookup preserves
// its zero-allocation contract.
func (s ColumnStatistic) EqualitySelectivityEstimate(canonicalScalar string) Estimate {
	if s.catalog == nil || int(s.index) >= len(s.catalog.columns) {
		return unknownEqualitySelectivity()
	}
	entry := s.catalog.columns[s.index]
	commonIndex := entry.commonCount
	if entry.commonCount <= 8 {
		for i := uint32(0); i < entry.commonCount; i++ {
			value := s.catalog.common[entry.commonBase+i]
			if s.catalog.string(value.value) == canonicalScalar {
				commonIndex = i
				break
			}
		}
	} else {
		lo, hi := uint32(0), entry.commonCount
		for lo < hi {
			mid := lo + (hi-lo)/2
			value := s.catalog.common[entry.commonBase+mid]
			if s.catalog.string(value.value) < canonicalScalar {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < entry.commonCount &&
			s.catalog.string(s.catalog.common[entry.commonBase+lo].value) == canonicalScalar {
			commonIndex = lo
		}
	}
	return s.equalitySelectivityAt(entry, commonIndex)
}

// EqualitySelectivityEstimateBytes is the scratch-buffer form of
// [ColumnStatistic.EqualitySelectivityEstimate]. canonicalScalar must contain
// one canonical JSON scalar and is borrowed only for this call.
func (s ColumnStatistic) EqualitySelectivityEstimateBytes(canonicalScalar []byte) Estimate {
	if s.catalog == nil || int(s.index) >= len(s.catalog.columns) {
		return unknownEqualitySelectivity()
	}
	entry := s.catalog.columns[s.index]
	commonIndex := entry.commonCount
	if entry.commonCount <= 8 {
		for i := uint32(0); i < entry.commonCount; i++ {
			value := s.catalog.common[entry.commonBase+i]
			if bytes.Equal([]byte(s.catalog.string(value.value)), canonicalScalar) {
				commonIndex = i
				break
			}
		}
	} else {
		lo, hi := uint32(0), entry.commonCount
		for lo < hi {
			mid := lo + (hi-lo)/2
			value := s.catalog.common[entry.commonBase+mid]
			if bytes.Compare([]byte(s.catalog.string(value.value)), canonicalScalar) < 0 {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < entry.commonCount &&
			bytes.Equal([]byte(s.catalog.string(s.catalog.common[entry.commonBase+lo].value)), canonicalScalar) {
			commonIndex = lo
		}
	}
	return s.equalitySelectivityAt(entry, commonIndex)
}

func unknownEqualitySelectivity() Estimate {
	return Estimate{Value: 0.1, Lower: 0, Upper: 1, Confidence: 0}
}

func (s ColumnStatistic) equalitySelectivityAt(entry compactColumnStatistic, commonIndex uint32) Estimate {
	if commonIndex < entry.commonCount {
		value := s.catalog.common[entry.commonBase+commonIndex]
		return Estimate{
			Value: value.frequency, Lower: value.frequency, Upper: value.frequency,
			Confidence: float64(entry.distinct.confidence),
		}
	}
	tail := max(0, 1-float64(entry.nullFraction)-entry.commonTotal)
	common := float64(entry.commonCount)
	valueDistinct := max(1, entry.distinct.value-common)
	upperDistinct := max(1, entry.distinct.upper-common)
	lowerDistinct := entry.distinct.lower() - common
	upper := tail
	if lowerDistinct > 1 {
		upper = tail / lowerDistinct
	}
	return Estimate{
		Value:      min(1, tail/valueDistinct),
		Lower:      min(1, tail/upperDistinct),
		Upper:      min(1, upper),
		Confidence: float64(entry.distinct.confidence),
	}.Normalize(0.1)
}

// LessThanSelectivityEstimate estimates path < upper (or <= upper when
// inclusive) from cumulative equi-depth buckets. The returned interval spans
// the containing bucket because no within-bucket distribution is invented.
func (s ColumnStatistic) LessThanSelectivityEstimate(canonicalUpper string, inclusive bool) Estimate {
	if s.catalog == nil || int(s.index) >= len(s.catalog.columns) {
		return Estimate{Value: 1.0 / 3, Lower: 0, Upper: 1, Confidence: 0}
	}
	entry := s.catalog.columns[s.index]
	if entry.histCount == 0 {
		return Estimate{Value: 1.0 / 3, Lower: 0, Upper: 1, Confidence: 0}
	}
	lo, hi := uint32(0), entry.histCount
	for lo < hi {
		mid := lo + (hi-lo)/2
		bucket := s.catalog.histogram[entry.histBase+mid]
		comparison, err := CompareCanonicalScalarJSON(s.catalog.string(bucket.upper), canonicalUpper)
		if err != nil {
			return Estimate{Value: 1.0 / 3, Lower: 0, Upper: 1, Confidence: 0}
		}
		if comparison < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	previous := 0.0
	if lo != 0 {
		previous = s.catalog.histogram[entry.histBase+lo-1].frequency
	}
	if lo < entry.histCount {
		bucket := s.catalog.histogram[entry.histBase+lo]
		comparison, err := CompareCanonicalScalarJSON(s.catalog.string(bucket.upper), canonicalUpper)
		if err != nil {
			return Estimate{Value: 1.0 / 3, Lower: 0, Upper: 1, Confidence: 0}
		}
		value := (previous + bucket.frequency) / 2
		if comparison == 0 && inclusive {
			value = bucket.frequency
		}
		return Estimate{
			Value: value, Lower: previous, Upper: bucket.frequency,
			Confidence: float64(entry.distinct.confidence),
		}.Normalize(value)
	}
	nonNull := max(previous, 1-float64(entry.nullFraction))
	return Estimate{
		Value: (previous + nonNull) / 2, Lower: previous, Upper: nonNull,
		Confidence: float64(entry.distinct.confidence),
	}.Normalize(nonNull)
}

// MostCommonCount returns the number of heavy hitters published for this column.
func (s ColumnStatistic) MostCommonCount() int {
	if s.catalog == nil || int(s.index) >= len(s.catalog.columns) {
		return 0
	}
	return int(s.catalog.columns[s.index].commonCount)
}

// MostCommonAt returns the i-th heavy hitter value and frequency without allocating.
func (s ColumnStatistic) MostCommonAt(i int) (value string, frequency float64, ok bool) {
	if s.catalog == nil || int(s.index) >= len(s.catalog.columns) {
		return "", 0, false
	}
	entry := s.catalog.columns[s.index]
	if i < 0 || uint32(i) >= entry.commonCount {
		return "", 0, false
	}
	vf := s.catalog.common[entry.commonBase+uint32(i)]
	return s.catalog.string(vf.value), vf.frequency, true
}

// MostCommonTotal returns the summed frequency of all published heavy hitters.
func (s ColumnStatistic) MostCommonTotal() float64 {
	if s.catalog == nil || int(s.index) >= len(s.catalog.columns) {
		return 0
	}
	return s.catalog.columns[s.index].commonTotal
}

// HistogramCount returns the number of equi-depth histogram buckets for this column.
func (s ColumnStatistic) HistogramCount() int {
	if s.catalog == nil || int(s.index) >= len(s.catalog.columns) {
		return 0
	}
	return int(s.catalog.columns[s.index].histCount)
}

// HistogramAt returns the i-th cumulative histogram bucket without allocating.
func (s ColumnStatistic) HistogramAt(i int) (upper string, frequency, distinct float64, ok bool) {
	if s.catalog == nil || int(s.index) >= len(s.catalog.columns) {
		return "", 0, 0, false
	}
	entry := s.catalog.columns[s.index]
	if i < 0 || uint32(i) >= entry.histCount {
		return "", 0, 0, false
	}
	bucket := s.catalog.histogram[entry.histBase+uint32(i)]
	return s.catalog.string(bucket.upper), bucket.frequency, bucket.distinct, true
}

// EquiJoinSelectivity computes skew-aware equijoin selectivity between s and
// other in zero allocations using sorted MCV matching + containment assumption
// on the residual non-MCV tails.
func (s ColumnStatistic) EquiJoinSelectivity(other ColumnStatistic) Estimate {
	if s.catalog == nil || other.catalog == nil ||
		int(s.index) >= len(s.catalog.columns) || int(other.index) >= len(other.catalog.columns) {
		return unknownEqualitySelectivity()
	}
	le := s.catalog.columns[s.index]
	re := other.catalog.columns[other.index]

	lNonNull := max(0, 1-float64(le.nullFraction))
	rNonNull := max(0, 1-float64(re.nullFraction))
	if lNonNull == 0 || rNonNull == 0 {
		return ExactEstimate(0)
	}

	lTailMass := max(0, lNonNull-le.commonTotal)
	rTailMass := max(0, rNonNull-re.commonTotal)
	lTailNDV := max(1, le.distinct.value-float64(le.commonCount))
	rTailNDV := max(1, re.distinct.value-float64(re.commonCount))

	// Two-pointer merge over sorted heavy-hitter lists (0 allocations).
	mcvMatch := 0.0
	lUnmatchedMass := 0.0
	rUnmatchedMass := 0.0
	i, j := uint32(0), uint32(0)
	for i < le.commonCount && j < re.commonCount {
		lv := s.catalog.common[le.commonBase+i]
		rv := other.catalog.common[re.commonBase+j]
		ls := s.catalog.string(lv.value)
		rs := other.catalog.string(rv.value)
		switch {
		case ls == rs:
			mcvMatch += lv.frequency * rv.frequency
			i++
			j++
		case ls < rs:
			lUnmatchedMass += lv.frequency
			i++
		default:
			rUnmatchedMass += rv.frequency
			j++
		}
	}
	for ; i < le.commonCount; i++ {
		lUnmatchedMass += s.catalog.common[le.commonBase+i].frequency
	}
	for ; j < re.commonCount; j++ {
		rUnmatchedMass += other.catalog.common[re.commonBase+j].frequency
	}

	// Cross terms: unmatched heavy hitters from one side can still match the
	// residual non-MCV tail of the other side under uniform tail distribution.
	crossLR := lUnmatchedMass * (rTailMass / rTailNDV)
	crossRL := rUnmatchedMass * (lTailMass / lTailNDV)

	// Tail-to-tail containment assumption: smaller NDV domain is contained in larger.
	tailTerm := (lTailMass * rTailMass) / max(lTailNDV, rTailNDV)

	sel := min(1.0, mcvMatch+crossLR+crossRL+tailTerm)
	// Conservative uncertainty bounds using NDV upper/lower bounds.
	lTailNDVLo := max(1, le.distinct.lower()-float64(le.commonCount))
	rTailNDVLo := max(1, re.distinct.lower()-float64(re.commonCount))
	lTailNDVHi := max(1, le.distinct.upper-float64(le.commonCount))
	rTailNDVHi := max(1, re.distinct.upper-float64(re.commonCount))
	lo := min(sel, mcvMatch+(lTailMass*rTailMass)/max(lTailNDVHi, rTailNDVHi))
	hi := min(1.0, mcvMatch+lUnmatchedMass*(rTailMass/rTailNDVLo)+rUnmatchedMass*(lTailMass/lTailNDVLo)+(lTailMass*rTailMass)/max(lTailNDVLo, rTailNDVLo))
	conf := min(float64(le.distinct.confidence), float64(re.distinct.confidence))
	return Estimate{
		Value:      sel,
		Lower:      lo,
		Upper:      max(sel, hi),
		Confidence: conf,
	}.Normalize(sel)
}

func (c *StatisticsCatalog) string(ref statisticStringRef) string {
	end := ref.offset + ref.length
	if end < ref.offset || int(end) > len(c.arena) {
		return ""
	}
	return c.arena[ref.offset:end]
}
