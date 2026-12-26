package planner

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
	"unsafe"

	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibejson/x/jsoncmp"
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
		table.Columns = slices.Clone(table.Columns)
		table.Partitions = slices.Clone(table.Partitions)
		slices.SortFunc(table.Columns, func(a, b ColumnStatistics) int {
			return strings.Compare(a.Path, b.Path)
		})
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
		stringBytes += uint64(len(table.Table))
		columnCount += uint64(len(table.Columns))
		for j := range table.Columns {
			column := &table.Columns[j]
			column.MostCommon = slices.Clone(column.MostCommon)
			column.Histogram = slices.Clone(column.Histogram)
			for valueIndex := range column.MostCommon {
				canonical, err := CanonicalScalarJSON(column.MostCommon[valueIndex].Value)
				if err != nil {
					return nil, statisticsError(table.Table, column.Path+": heavy hitter: "+err.Error())
				}
				column.MostCommon[valueIndex].Value = canonical
			}
			slices.SortFunc(column.MostCommon, func(a, b ValueFrequency) int {
				return strings.Compare(a.Value, b.Value)
			})
			for bucketIndex := range column.Histogram {
				canonical, err := CanonicalScalarJSON(column.Histogram[bucketIndex].Upper)
				if err != nil {
					return nil, statisticsError(table.Table, column.Path+": histogram: "+err.Error())
				}
				column.Histogram[bucketIndex].Upper = canonical
			}
			if err := validateColumnStatistic(table.Table, table.Columns, j); err != nil {
				return nil, err
			}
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
		slices.SortFunc(table.Partitions, func(a, b PartitionStatistics) int {
			return strings.Compare(a.Partition, b.Partition)
		})
		partitionCount += uint64(len(table.Partitions))
		for partitionIndex := range table.Partitions {
			partition := &table.Partitions[partitionIndex]
			if partition.Partition == "" || !utf8.ValidString(partition.Partition) {
				return nil, statisticsError(table.Table, "partition name is empty or invalid UTF-8")
			}
			if partitionIndex != 0 && table.Partitions[partitionIndex-1].Partition == partition.Partition {
				return nil, statisticsError(table.Table, "duplicate partition "+partition.Partition)
			}
			if err := validateEstimate(partition.Rows, "partition row count"); err != nil {
				return nil, statisticsError(table.Table, partition.Partition+": "+err.Error())
			}
			stringBytes += uint64(len(partition.Partition))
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
	for i := range ordered {
		table := &ordered[i]
		tableEntry := compactTableStatistic{
			name: intern(table.Table), rows: newCompactEstimate(table.Rows, 1000),
			rowBytes:   newCompactEstimate(table.RowBytes, 128),
			columnBase: uint32(len(catalog.columns)), columnCount: uint32(len(table.Columns)),
		}
		for partitionIndex := range table.Partitions {
			partition := &table.Partitions[partitionIndex]
			catalog.partitions = append(catalog.partitions, compactPartitionStatistic{
				table: tableEntry.name, partition: intern(partition.Partition),
				rows: newCompactEstimate(partition.Rows, 0),
			})
		}
		for columnIndex := range table.Columns {
			column := &table.Columns[columnIndex]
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
		catalog.tables = append(catalog.tables, tableEntry)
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

// CanonicalScalarJSON is the string compatibility boundary for
// [AppendCanonicalScalarJSON]. New request paths should retain byte ownership
// and call the append form directly.
func CanonicalScalarJSON(value string) (string, error) {
	var buf [64]byte
	encoded, err := AppendCanonicalScalarJSON(buf[:0], byteview.Bytes(value))
	if err != nil {
		return "", err
	}
	if len(encoded) == len(value) && string(encoded) == value {
		return value, nil
	}
	return string(encoded), nil
}

// AppendCanonicalScalarJSON validates one JSON scalar and appends its stable
// spelling to dst. Equal numbers share one normalized scientific spelling and
// strings are decoded and re-escaped directly from vibejson's validated byte
// stream, without an intermediate Go string.
func AppendCanonicalScalarJSON(dst, value []byte) ([]byte, error) {
	value = trimJSONSpaceBytes(value)
	if len(value) == 0 {
		return dst, errors.New("value is empty JSON")
	}
	switch value[0] {
	case 'n':
		if !bytes.Equal(value, []byte("null")) {
			return dst, errors.New("value is not JSON null")
		}
		return append(dst, "null"...), nil
	case 't', 'f':
		if !bytes.Equal(value, []byte("true")) && !bytes.Equal(value, []byte("false")) {
			return dst, errors.New("value is not a JSON boolean")
		}
		return append(dst, value...), nil
	case '"':
		if !vibejson.Valid(value) || len(value) < 2 || value[len(value)-1] != '"' {
			return dst, errors.New("value is not a JSON string")
		}
		return appendCanonicalStatisticJSONString(dst, value[1:len(value)-1]), nil
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return AppendCanonicalStatisticNumber(dst, value)
	default:
		return dst, errors.New("value is not a scalar")
	}
}

// CanonicalStatisticString returns the canonical JSON spelling of one raw
// UTF-8 string without reparsing an intermediate quoted representation.
func CanonicalStatisticString(value string) (string, error) {
	var buf [64]byte
	encoded, err := AppendCanonicalStatisticStringBytes(buf[:0], byteview.Bytes(value))
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

// AppendCanonicalStatisticString appends the canonical JSON spelling of raw to
// dst. Callers with request-local scratch can perform a skew lookup without a
// transient heap string.
func AppendCanonicalStatisticString(dst []byte, value string) ([]byte, error) {
	return AppendCanonicalStatisticStringBytes(dst, byteview.Bytes(value))
}

// AppendCanonicalStatisticStringBytes appends the canonical JSON spelling of
// raw UTF-8 bytes to dst. The source is borrowed and never retained.
func AppendCanonicalStatisticStringBytes(dst, value []byte) ([]byte, error) {
	if !utf8.Valid(value) {
		return dst, errors.New("string is invalid UTF-8")
	}
	dst = append(dst, '"')
	for index := 0; index < len(value); index++ {
		char := value[index]
		if char == 0xe2 && index+2 < len(value) && value[index+1] == 0x80 &&
			(value[index+2] == 0xa8 || value[index+2] == 0xa9) {
			dst = appendCanonicalStatisticLineSeparator(dst, value[index+2])
			index += 2
			continue
		}
		dst = appendCanonicalStatisticByte(dst, char)
	}
	return append(dst, '"'), nil
}

func appendCanonicalStatisticJSONString(dst, interior []byte) []byte {
	dst = append(dst, '"')
	iterator := jsoncmp.StringByteIter{Raw: interior}
	for {
		char, ok := iterator.Next()
		if !ok {
			break
		}
		if char == 0xe2 {
			second, _ := iterator.Next()
			third, _ := iterator.Next()
			if second == 0x80 && (third == 0xa8 || third == 0xa9) {
				dst = appendCanonicalStatisticLineSeparator(dst, third)
			} else {
				dst = append(dst, char, second, third)
			}
			continue
		}
		dst = appendCanonicalStatisticByte(dst, char)
	}
	return append(dst, '"')
}

func appendCanonicalStatisticByte(dst []byte, char byte) []byte {
	if char >= utf8.RuneSelf {
		return append(dst, char)
	}
	const hex = "0123456789abcdef"
	switch char {
	case '\\', '"':
		return append(dst, '\\', char)
	case '\b':
		return append(dst, '\\', 'b')
	case '\f':
		return append(dst, '\\', 'f')
	case '\n':
		return append(dst, '\\', 'n')
	case '\r':
		return append(dst, '\\', 'r')
	case '\t':
		return append(dst, '\\', 't')
	case '<', '>', '&':
		return append(dst, '\\', 'u', '0', '0', hex[char>>4], hex[char&0xf])
	default:
		if char < 0x20 {
			return append(dst, '\\', 'u', '0', '0', hex[char>>4], hex[char&0xf])
		}
		return append(dst, char)
	}
}

func appendCanonicalStatisticLineSeparator(dst []byte, tail byte) []byte {
	return append(dst, '\\', 'u', '2', '0', '2', "89"[tail-0xa8])
}

// CanonicalStatisticNumber validates and canonicalizes one JSON number. It is
// the direct path for already typed routing numbers and avoids interface-based
// generic JSON decoding.
func CanonicalStatisticNumber(value string) (string, error) {
	var buf [64]byte
	encoded, err := AppendCanonicalStatisticNumber(buf[:0], byteview.Bytes(value))
	if err != nil {
		return "", err
	}
	if len(encoded) == len(value) && string(encoded) == value {
		return value, nil
	}
	return string(encoded), nil
}

// AppendCanonicalStatisticNumber validates one unpadded JSON number and
// appends its normalized scientific spelling. It scans borrowed bytes and uses
// math/big only for the unbounded decimal exponent; no intermediate strings or
// mantissa buffers are constructed.
func AppendCanonicalStatisticNumber(dst, value []byte) ([]byte, error) {
	if err := validateJSONNumberBytes(value); err != nil {
		return dst, err
	}
	negative := value[0] == '-'
	mantissaStart := 0
	if negative {
		mantissaStart = 1
	}
	exponentAt := len(value)
	pointAt := -1
	for index := mantissaStart; index < len(value); index++ {
		switch value[index] {
		case '.':
			pointAt = index
		case 'e', 'E':
			exponentAt = index
			index = len(value)
		}
	}

	first, last := -1, -1
	for index := mantissaStart; index < exponentAt; index++ {
		if value[index] != '.' && value[index] != '0' {
			first = index
			break
		}
	}
	if first < 0 {
		return append(dst, '0'), nil
	}
	for index := exponentAt - 1; index >= first; index-- {
		if value[index] != '.' && value[index] != '0' {
			last = index
			break
		}
	}

	fractionDigits := int64(0)
	if pointAt >= 0 {
		fractionDigits = int64(exponentAt - pointAt - 1)
	}
	trailingZeros := int64(0)
	for index := last + 1; index < exponentAt; index++ {
		if value[index] == '0' {
			trailingZeros++
		}
	}
	significantDigits := int64(0)
	for index := first; index <= last; index++ {
		if value[index] != '.' {
			significantDigits++
		}
	}

	adjustment := -fractionDigits + trailingZeros + significantDigits - 1
	expBytes := value[exponentAt:]
	if exponentAt < len(value) {
		expBytes = value[exponentAt+1:]
	}
	var expInt int64
	fastExp := len(value) < (1 << 30)
	if fastExp && exponentAt < len(value) {
		negExp := false
		i := 0
		if expBytes[0] == '-' {
			negExp = true
			i = 1
		} else if expBytes[0] == '+' {
			i = 1
		}
		if len(expBytes)-i > 17 {
			fastExp = false
		} else {
			var mag int64
			for ; i < len(expBytes); i++ {
				mag = mag*10 + int64(expBytes[i]-'0')
			}
			if negExp {
				expInt = -mag
			} else {
				expInt = mag
			}
		}
	}
	if fastExp {
		expTotal := expInt + adjustment
		if negative {
			dst = append(dst, '-')
		}
		dst = append(dst, value[first])
		if significantDigits > 1 {
			dst = append(dst, '.')
			for index := first + 1; index <= last; index++ {
				if value[index] != '.' {
					dst = append(dst, value[index])
				}
			}
		}
		if expTotal != 0 {
			dst = append(dst, 'e')
			dst = strconv.AppendInt(dst, expTotal, 10)
		}
		return dst, nil
	}

	var exponent big.Int
	if exponentAt < len(value) {
		if _, ok := exponent.SetString(byteview.String(expBytes), 10); !ok {
			return dst, errors.New("number has an invalid exponent")
		}
	}
	var adjustmentInteger big.Int
	adjustmentInteger.SetInt64(adjustment)
	exponent.Add(&exponent, &adjustmentInteger)

	if negative {
		dst = append(dst, '-')
	}
	dst = append(dst, value[first])
	if significantDigits > 1 {
		dst = append(dst, '.')
		for index := first + 1; index <= last; index++ {
			if value[index] != '.' {
				dst = append(dst, value[index])
			}
		}
	}
	if exponent.Sign() != 0 {
		dst = append(dst, 'e')
		dst = exponent.Append(dst, 10)
	}
	return dst, nil
}

func trimJSONSpaceBytes(value []byte) []byte {
	start, end := 0, len(value)
	for start < end && isJSONSpace(value[start]) {
		start++
	}
	for end > start && isJSONSpace(value[end-1]) {
		end--
	}
	return value[start:end]
}

func isJSONSpace(value byte) bool {
	return value == ' ' || value == '\t' || value == '\r' || value == '\n'
}

func validateJSONNumberBytes(value []byte) error {
	if len(value) == 0 {
		return errors.New("number is empty")
	}
	index := 0
	if value[index] == '-' {
		index++
		if index == len(value) {
			return errors.New("number has no integer digits")
		}
	}
	if value[index] == '0' {
		index++
		if index < len(value) && value[index] >= '0' && value[index] <= '9' {
			return errors.New("number has a leading zero")
		}
	} else {
		if value[index] < '1' || value[index] > '9' {
			return errors.New("number has an invalid integer part")
		}
		for index < len(value) && value[index] >= '0' && value[index] <= '9' {
			index++
		}
	}
	if index < len(value) && value[index] == '.' {
		index++
		start := index
		for index < len(value) && value[index] >= '0' && value[index] <= '9' {
			index++
		}
		if index == start {
			return errors.New("number has no fractional digits")
		}
	}
	if index < len(value) && (value[index] == 'e' || value[index] == 'E') {
		index++
		if index < len(value) && (value[index] == '+' || value[index] == '-') {
			index++
		}
		start := index
		for index < len(value) && value[index] >= '0' && value[index] <= '9' {
			index++
		}
		if index == start {
			return errors.New("number has no exponent digits")
		}
	}
	if index != len(value) {
		return errors.New("number has trailing syntax")
	}
	return nil
}

type canonicalStatisticNumber struct {
	negative    bool
	coefficient string
	digitCount  int
	dot         int
	exponent    string
}

func parseCanonicalStatisticNumber(value string) (canonicalStatisticNumber, error) {
	result := canonicalStatisticNumber{}
	if len(value) != 0 && value[0] == '-' {
		result.negative = true
		value = value[1:]
	}
	result.exponent = "0"
	if index := strings.IndexByte(value, 'e'); index >= 0 {
		result.exponent = value[index+1:]
		value = value[:index]
	}
	if err := validateCanonicalInteger(result.exponent); err != nil {
		return canonicalStatisticNumber{}, fmt.Errorf("canonical number exponent: %w", err)
	}
	result.coefficient = value
	result.dot = strings.IndexByte(value, '.')
	result.digitCount = len(value)
	if result.dot >= 0 {
		result.digitCount--
		if result.dot != 1 || len(value) < 3 {
			return canonicalStatisticNumber{}, errors.New("canonical number has an invalid decimal point")
		}
	}
	if result.digitCount == 0 {
		return canonicalStatisticNumber{}, errors.New("canonical number has no digits")
	}
	for index, digit := range value {
		if index == result.dot {
			continue
		}
		if digit < '0' || digit > '9' {
			return canonicalStatisticNumber{}, errors.New("canonical number has a non-digit coefficient")
		}
	}
	if result.digitCount > 1 && (value[0] == '0' || value[len(value)-1] == '0') {
		return canonicalStatisticNumber{}, errors.New("canonical number has a non-normalized coefficient")
	}
	if result.digitCount == 1 && value[0] == '0' {
		result.negative = false
	}
	return result, nil
}

func validateCanonicalInteger(value string) error {
	if value == "" {
		return errors.New("integer is empty")
	}
	start := 0
	if value[0] == '-' {
		start = 1
		if start == len(value) {
			return errors.New("integer has no digits")
		}
	}
	if len(value)-start > 1 && value[start] == '0' {
		return errors.New("integer has a leading zero")
	}
	for index := start; index < len(value); index++ {
		if value[index] < '0' || value[index] > '9' {
			return errors.New("integer has a non-digit")
		}
	}
	return nil
}

func (n canonicalStatisticNumber) digit(index int) byte {
	if n.dot >= 0 && index >= n.dot {
		index++
	}
	return n.coefficient[index]
}

// CompareCanonicalScalarJSON compares two outputs of [CanonicalScalarJSON]
// under null < bool < number < string. Exact number comparison is proportional
// to the spelling length and never expands a decimal exponent.
func CompareCanonicalScalarJSON(left, right string) (int, error) {
	leftKind, err := canonicalStatisticKind(left)
	if err != nil {
		return 0, err
	}
	rightKind, err := canonicalStatisticKind(right)
	if err != nil {
		return 0, err
	}
	if leftKind != rightKind {
		if leftKind < rightKind {
			return -1, nil
		}
		return 1, nil
	}
	switch leftKind {
	case ckStatisticNull:
		return 0, nil
	case ckStatisticBool:
		return strings.Compare(left, right), nil
	case ckStatisticNumber:
		return compareCanonicalStatisticNumbers(left, right)
	case ckStatisticString:
		return compareCanonicalStatisticStrings(left, right)
	default:
		return 0, errors.New("unknown canonical statistic scalar kind")
	}
}

type canonicalStringCursor struct {
	value string
	index int
}

func compareCanonicalStatisticStrings(left, right string) (int, error) {
	if len(left) < 2 || left[0] != '"' || left[len(left)-1] != '"' ||
		len(right) < 2 || right[0] != '"' || right[len(right)-1] != '"' {
		return 0, errors.New("canonical string is not quoted")
	}
	a := canonicalStringCursor{value: left, index: 1}
	b := canonicalStringCursor{value: right, index: 1}
	for {
		leftRune, leftOK, err := a.next()
		if err != nil {
			return 0, err
		}
		rightRune, rightOK, err := b.next()
		if err != nil {
			return 0, err
		}
		if !leftOK || !rightOK {
			if leftOK {
				return 1, nil
			}
			if rightOK {
				return -1, nil
			}
			return 0, nil
		}
		if leftRune < rightRune {
			return -1, nil
		}
		if leftRune > rightRune {
			return 1, nil
		}
	}
}

func (c *canonicalStringCursor) next() (rune, bool, error) {
	end := len(c.value) - 1
	if c.index >= end {
		return 0, false, nil
	}
	char := c.value[c.index]
	if char != '\\' {
		if char < 0x20 || char == '"' {
			return 0, false, errors.New("canonical string contains an unescaped character")
		}
		runeValue, width := utf8.DecodeRuneInString(c.value[c.index:end])
		if runeValue == utf8.RuneError && width == 1 {
			return 0, false, errors.New("canonical string contains invalid UTF-8")
		}
		c.index += width
		return runeValue, true, nil
	}
	if c.index+1 >= end {
		return 0, false, errors.New("canonical string has a truncated escape")
	}
	escape := c.value[c.index+1]
	c.index += 2
	switch escape {
	case '"', '\\', '/':
		return rune(escape), true, nil
	case 'b':
		return '\b', true, nil
	case 'f':
		return '\f', true, nil
	case 'n':
		return '\n', true, nil
	case 'r':
		return '\r', true, nil
	case 't':
		return '\t', true, nil
	case 'u':
		if c.index+4 > end {
			return 0, false, errors.New("canonical string has a truncated Unicode escape")
		}
		var runeValue rune
		for offset := 0; offset < 4; offset++ {
			nibble, ok := hexNibble(c.value[c.index+offset])
			if !ok {
				return 0, false, errors.New("canonical string has an invalid Unicode escape")
			}
			runeValue = runeValue<<4 | rune(nibble)
		}
		c.index += 4
		if runeValue >= 0xd800 && runeValue <= 0xdfff {
			return 0, false, errors.New("canonical string contains a surrogate escape")
		}
		return runeValue, true, nil
	default:
		return 0, false, errors.New("canonical string has an invalid escape")
	}
}

func hexNibble(value byte) (byte, bool) {
	switch {
	case value >= '0' && value <= '9':
		return value - '0', true
	case value >= 'a' && value <= 'f':
		return value - 'a' + 10, true
	case value >= 'A' && value <= 'F':
		return value - 'A' + 10, true
	default:
		return 0, false
	}
}

const (
	ckStatisticNull = iota
	ckStatisticBool
	ckStatisticNumber
	ckStatisticString
)

func canonicalStatisticKind(value string) (int, error) {
	switch {
	case value == "null":
		return ckStatisticNull, nil
	case value == "false" || value == "true":
		return ckStatisticBool, nil
	case len(value) != 0 && value[0] == '"':
		return ckStatisticString, nil
	case len(value) != 0:
		return ckStatisticNumber, nil
	default:
		return 0, errors.New("empty canonical statistic scalar")
	}
}

func compareCanonicalStatisticNumbers(left, right string) (int, error) {
	a, err := parseCanonicalStatisticNumber(left)
	if err != nil {
		return 0, err
	}
	b, err := parseCanonicalStatisticNumber(right)
	if err != nil {
		return 0, err
	}
	aZero := a.digitCount == 1 && a.coefficient[0] == '0'
	bZero := b.digitCount == 1 && b.coefficient[0] == '0'
	if aZero || bZero {
		if aZero && bZero {
			return 0, nil
		}
		if aZero {
			if b.negative {
				return 1, nil
			}
			return -1, nil
		}
		if a.negative {
			return -1, nil
		}
		return 1, nil
	}
	if a.negative != b.negative {
		if a.negative {
			return -1, nil
		}
		return 1, nil
	}
	comparison := compareCanonicalInteger(a.exponent, b.exponent)
	if comparison == 0 {
		width := max(a.digitCount, b.digitCount)
		for i := 0; i < width; i++ {
			leftDigit, rightDigit := byte('0'), byte('0')
			if i < a.digitCount {
				leftDigit = a.digit(i)
			}
			if i < b.digitCount {
				rightDigit = b.digit(i)
			}
			if leftDigit < rightDigit {
				comparison = -1
				break
			}
			if leftDigit > rightDigit {
				comparison = 1
				break
			}
		}
	}
	if a.negative {
		comparison = -comparison
	}
	return comparison, nil
}

func compareCanonicalInteger(left, right string) int {
	leftNegative := left[0] == '-'
	rightNegative := right[0] == '-'
	if leftNegative != rightNegative {
		if leftNegative {
			return -1
		}
		return 1
	}
	leftDigits, rightDigits := left, right
	if leftNegative {
		leftDigits, rightDigits = left[1:], right[1:]
	}
	comparison := 0
	if len(leftDigits) < len(rightDigits) {
		comparison = -1
	} else if len(leftDigits) > len(rightDigits) {
		comparison = 1
	} else {
		comparison = strings.Compare(leftDigits, rightDigits)
	}
	if leftNegative {
		return -comparison
	}
	return comparison
}

// CanonicalNumberFitsDecimalBytes reports whether materializing canonical as
// a plain finite decimal is conservatively bounded by maxBytes. It rejects a
// huge positive or negative exponent using only exponent-sized arithmetic.
func CanonicalNumberFitsDecimalBytes(canonical string, maxBytes uint64) bool {
	if maxBytes == 0 {
		return true
	}
	number, err := parseCanonicalStatisticNumber(canonical)
	if err != nil {
		return false
	}
	digits := big.NewInt(int64(number.digitCount))
	var exponent big.Int
	if _, ok := exponent.SetString(number.exponent, 10); !ok {
		return false
	}
	var needed big.Int
	if exponent.Sign() >= 0 {
		digitsMinusOne := new(big.Int).Sub(new(big.Int).Set(digits), big.NewInt(1))
		if exponent.Cmp(digitsMinusOne) >= 0 {
			needed.Add(&exponent, big.NewInt(1))
		} else {
			needed.Add(digits, big.NewInt(1)) // decimal point inside the coefficient
		}
	} else {
		needed.Neg(&exponent)
		needed.Add(&needed, digits)
		needed.Add(&needed, big.NewInt(1)) // leading "0."
	}
	if number.negative {
		needed.Add(&needed, big.NewInt(1))
	}
	return needed.Cmp(new(big.Int).SetUint64(maxBytes)) <= 0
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

// RetainedBytes reports the exact owned flat-directory capacities plus the
// interned string arena. It excludes one StatisticsCatalog header.
func (c *StatisticsCatalog) RetainedBytes() uint64 {
	if c == nil {
		return 0
	}
	return uint64(cap(c.tables))*uint64(unsafe.Sizeof(compactTableStatistic{})) +
		uint64(cap(c.columns))*uint64(unsafe.Sizeof(compactColumnStatistic{})) +
		uint64(cap(c.common))*uint64(unsafe.Sizeof(compactValueFrequency{})) +
		uint64(cap(c.histogram))*uint64(unsafe.Sizeof(compactHistogramBucket{})) +
		uint64(cap(c.partitions))*uint64(unsafe.Sizeof(compactPartitionStatistic{})) +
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

// LikeSelectivityEstimate estimates the selectivity of `col LIKE pattern` using
// MCV matching, equi-depth histogram prefix-range bounds (`'prefix%'`), and
// null-fraction awareness. pattern may be either a canonical JSON string scalar
// (e.g. `"foo%"` or `"null"`) or a raw SQL LIKE pattern string.
func (s ColumnStatistic) LikeSelectivityEstimate(pattern string) Estimate {
	if pattern == "null" {
		return ExactEstimate(0)
	}
	rawPattern := pattern
	if len(pattern) >= 2 && pattern[0] == '"' && pattern[len(pattern)-1] == '"' {
		if decoded, ok := decodeCanonicalJSONString(pattern); ok {
			rawPattern = decoded
		}
	}

	kind, literal, litRunes := classifyLikePattern(rawPattern)
	if s.catalog == nil || int(s.index) >= len(s.catalog.columns) {
		return unknownLikeSelectivity(kind, litRunes)
	}
	entry := s.catalog.columns[s.index]
	nonNull := max(0.0, 1.0-float64(entry.nullFraction))
	if nonNull == 0 {
		return ExactEstimate(0)
	}

	switch kind {
	case likePatternMatchAll:
		return ExactEstimate(nonNull)
	case likePatternExact:
		canon, err := CanonicalStatisticString(literal)
		if err != nil {
			return unknownLikeSelectivity(kind, litRunes)
		}
		return s.EqualitySelectivityEstimate(canon)
	}

	// Sum exact heavy-hitter frequencies whose string value matches rawPattern.
	mcvSum := 0.0
	for i := uint32(0); i < entry.commonCount; i++ {
		vf := s.catalog.common[entry.commonBase+i]
		valJSON := s.catalog.string(vf.value)
		if decoded, ok := decodeCanonicalJSONString(valJSON); ok && sqlLikeMatch(decoded, rawPattern) {
			mcvSum += vf.frequency
		}
	}
	mcvSum = min(nonNull, mcvSum)

	if kind == likePatternPrefix && entry.histCount > 0 {
		if canonLo, err := CanonicalStatisticString(literal); err == nil {
			nextPref, hasHi := nextLexicographicPrefix(literal)
			canonHi := ""
			if hasHi {
				if ch, errHi := CanonicalStatisticString(nextPref); errHi == nil {
					canonHi = ch
				} else {
					hasHi = false
				}
			}
			histEst := estimateHistogramRange(s, true, true, canonLo, true, hasHi, canonHi, false)
			// Never underestimate below exact matching MCV mass.
			val := min(nonNull, max(histEst.Value, mcvSum))
			lo := min(val, max(histEst.Lower, mcvSum))
			hi := min(nonNull, max(val, histEst.Upper))
			return Estimate{
				Value:      val,
				Lower:      lo,
				Upper:      hi,
				Confidence: histEst.Confidence,
			}.Normalize(val)
		}
	}

	tailMass := max(0.0, nonNull-entry.commonTotal)
	tailNDV := max(1.0, entry.distinct.value-float64(entry.commonCount))
	var tailFactor float64
	if kind == likePatternPrefix {
		tailFactor = math.Pow(0.35, float64(min(litRunes, 6)))
		tailFactor = max(tailFactor, 1.0/tailNDV)
	} else {
		tailFactor = 0.25 * math.Pow(0.7, float64(min(max(0, litRunes-1), 6)))
		tailFactor = max(tailFactor, min(0.05, 1.0/tailNDV))
	}
	val := min(nonNull, mcvSum+tailMass*min(1.0, tailFactor))
	lo := min(val, mcvSum)
	hi := min(nonNull, max(val, mcvSum+tailMass))
	return Estimate{
		Value:      val,
		Lower:      lo,
		Upper:      hi,
		Confidence: float64(entry.distinct.confidence) * 0.5,
	}.Normalize(val)
}

type likePatternKind uint8

const (
	likePatternGeneral likePatternKind = iota
	likePatternMatchAll
	likePatternExact
	likePatternPrefix
)

// classifyLikePattern classifies a SQL LIKE pattern (using `%`, `_`, and `\`
// escape) into match-all, exact literal, pure prefix (`prefix%`), or general
// wildcard, returning the unescaped prefix/literal and total non-wildcard runes.
func classifyLikePattern(pattern string) (kind likePatternKind, literal string, litRunes int) {
	if pattern == "" {
		return likePatternExact, "", 0
	}
	var litBuf strings.Builder
	sawPercent := false
	sawUnderscore := false
	sawNonWildAfterPercent := false
	sawAnyLiteral := false
	escaped := false

	for i := 0; i < len(pattern); {
		r, w := utf8.DecodeRuneInString(pattern[i:])
		i += w
		if escaped {
			escaped = false
			sawAnyLiteral = true
			litRunes++
			if sawPercent {
				sawNonWildAfterPercent = true
			} else if !sawUnderscore {
				litBuf.WriteRune(r)
			}
			continue
		}
		if r == '\\' {
			escaped = true
			continue
		}
		if r == '%' {
			sawPercent = true
			continue
		}
		if r == '_' {
			sawUnderscore = true
			if sawPercent {
				sawNonWildAfterPercent = true
			}
			continue
		}
		sawAnyLiteral = true
		litRunes++
		if sawPercent {
			sawNonWildAfterPercent = true
		} else if !sawUnderscore {
			litBuf.WriteRune(r)
		}
	}
	if escaped {
		// Trailing backslash treated literally.
		sawAnyLiteral = true
		litRunes++
		if sawPercent {
			sawNonWildAfterPercent = true
		} else if !sawUnderscore {
			litBuf.WriteByte('\\')
		}
	}

	switch {
	case !sawAnyLiteral && !sawUnderscore && sawPercent:
		return likePatternMatchAll, "", 0
	case !sawPercent && !sawUnderscore:
		return likePatternExact, litBuf.String(), litRunes
	case sawPercent && !sawUnderscore && !sawNonWildAfterPercent && litBuf.Len() > 0:
		return likePatternPrefix, litBuf.String(), litRunes
	default:
		return likePatternGeneral, "", litRunes
	}
}

func unknownLikeSelectivity(kind likePatternKind, litRunes int) Estimate {
	switch kind {
	case likePatternMatchAll:
		return Estimate{Value: 0.95, Lower: 0, Upper: 1, Confidence: 0}
	case likePatternExact:
		return unknownEqualitySelectivity()
	case likePatternPrefix:
		v := max(0.01, 0.25*math.Pow(0.5, float64(min(max(0, litRunes-1), 4))))
		return Estimate{Value: v, Lower: 0, Upper: 1, Confidence: 0}
	default:
		v := max(0.02, 0.25*math.Pow(0.7, float64(min(max(0, litRunes-1), 5))))
		return Estimate{Value: v, Lower: 0, Upper: 1, Confidence: 0}
	}
}

// nextLexicographicPrefix returns the smallest valid UTF-8 string strictly
// greater than every string starting with prefix, or ("", false) if none exists.
func nextLexicographicPrefix(prefix string) (string, bool) {
	for len(prefix) > 0 {
		r, size := utf8.DecodeLastRuneInString(prefix)
		if r == utf8.RuneError && size == 1 {
			return "", false
		}
		next := r + 1
		if next >= 0xD800 && next <= 0xDFFF {
			next = 0xE000
		}
		if next <= utf8.MaxRune {
			return prefix[:len(prefix)-size] + string(next), true
		}
		prefix = prefix[:len(prefix)-size]
	}
	return "", false
}

// decodeCanonicalJSONString decodes a canonical JSON string scalar without
// allocations when no escape sequences are present.
func decodeCanonicalJSONString(val string) (string, bool) {
	if len(val) < 2 || val[0] != '"' || val[len(val)-1] != '"' {
		return "", false
	}
	inner := val[1 : len(val)-1]
	if strings.IndexByte(inner, '\\') < 0 {
		return inner, true
	}
	var b strings.Builder
	b.Grow(len(inner))
	cur := canonicalStringCursor{value: val, index: 1}
	for {
		r, ok, err := cur.next()
		if err != nil {
			return "", false
		}
		if !ok {
			return b.String(), true
		}
		b.WriteRune(r)
	}
}

// sqlLikeMatch reports whether text matches the SQL LIKE pattern (`%`, `_`, `\`
// escape) using an allocation-free greedy/backtracking rune matcher.
func sqlLikeMatch(text, pattern string) bool {
	ti, pi := 0, 0
	starPi, starTi := -1, 0

	for ti < len(text) {
		if pi < len(pattern) {
			if pattern[pi] == '%' {
				starPi = pi
				pi++
				starTi = ti
				continue
			}
			if pattern[pi] == '_' {
				_, tw := utf8.DecodeRuneInString(text[ti:])
				ti += tw
				pi++
				continue
			}
			esc := false
			pr, pw := utf8.DecodeRuneInString(pattern[pi:])
			if pr == '\\' && pi+1 < len(pattern) {
				esc = true
				pr, pw = utf8.DecodeRuneInString(pattern[pi+1:])
			}
			tr, tw := utf8.DecodeRuneInString(text[ti:])
			if tr == pr {
				ti += tw
				if esc {
					pi += 1 + pw
				} else {
					pi += pw
				}
				continue
			}
		}
		if starPi >= 0 {
			_, tw := utf8.DecodeRuneInString(text[starTi:])
			starTi += tw
			ti = starTi
			pi = starPi + 1
			continue
		}
		return false
	}
	for pi < len(pattern) && pattern[pi] == '%' {
		pi++
	}
	return pi == len(pattern)
}
