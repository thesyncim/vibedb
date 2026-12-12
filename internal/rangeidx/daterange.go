// Package rangeidx implements VibeDB's zero-allocation, SIMD-accelerated
// bi-temporal DATERANGE / discrete interval indexing engine.
//
// It provides two complementary index structures backed by a single canonical
// crash-safe .vrng binary sidecar format:
//
//   - RangeIndex: global unpartitioned DATERANGE GiST index supporting
//     point containment (@>), range overlap (&&), contained-by (<@),
//     range containment (@>), and adjacency (-|-) over sorted augmented
//     block-max Structure-of-Arrays (SoA) blocks scanned with AVX2/NEON SIMD.
//
//   - PartitionedRangeIndex: partitioned bi-temporal btree_gist index
//     powering PostgreSQL EXCLUDE USING gist (partition_key WITH =, valid_range WITH &&)
//     constraints and sub-30ns zero-alloc point-in-time lookups.
package rangeidx

import (
	"errors"
	"fmt"
	"math"
)

const (
	// NegInfDay represents an unbounded lower endpoint (-infinity).
	NegInfDay int32 = math.MinInt32

	// PosInfDay represents an unbounded upper endpoint (+infinity).
	PosInfDay int32 = math.MaxInt32

	// MinFiniteDay is the smallest finite day representable in a DateRange.
	MinFiniteDay int32 = math.MinInt32 + 1

	// MaxFiniteDay is the largest finite day representable in a DateRange.
	MaxFiniteDay int32 = math.MaxInt32 - 1

	// SQLStateExclusionViolation is the PostgreSQL SQLSTATE code for
	// exclusion constraint violations (EXCLUDE USING gist).
	SQLStateExclusionViolation = "23P01"
)

// EmptyRange is the canonical empty DateRange ([0, 0)).
var EmptyRange = DateRange{Lower: 0, Upper: 0}

// Sentinel errors returned without heap allocations on validation/parse failures.
var (
	ErrInvalidDateRange   = errors.New("rangeidx: malformed daterange literal")
	ErrInvalidDate        = errors.New("rangeidx: invalid calendar date")
	ErrInvertedRange      = errors.New("rangeidx: range lower bound must be less than or equal to range upper bound")
	ErrDateOutOfRange     = errors.New("rangeidx: date value out of int32 day range")
	ErrNonContiguousUnion = errors.New("rangeidx: result of range union would not be contiguous")
	ErrDuplicateDocID     = errors.New("rangeidx: duplicate docID in partition")
	ErrNotFound           = errors.New("rangeidx: entry not found")
)

// ExclusionViolationError is returned when an insert or update violates a
// non-overlapping range exclusion constraint (PostgreSQL SQLSTATE 23P01).
type ExclusionViolationError struct {
	ConflictDocID uint64
	Existing      DateRange
	Incoming      DateRange
}

// Error implements the error interface.
func (e *ExclusionViolationError) Error() string {
	return fmt.Sprintf(
		"rangeidx: conflicting range %s overlaps existing docID=%d range %s (SQLSTATE %s)",
		e.Incoming.String(), e.ConflictDocID, e.Existing.String(), SQLStateExclusionViolation,
	)
}

// SQLState returns PostgreSQL SQLSTATE "23P01" (exclusion_violation).
func (e *ExclusionViolationError) SQLState() string {
	return SQLStateExclusionViolation
}

// DateRange represents a PostgreSQL canonical discrete DATERANGE as a half-open
// interval [Lower, Upper) of int32 days since the Unix epoch (1970-01-01 = 0).
//
// Canonical invariants:
//   - Empty ranges have Lower == 0, Upper == 0 (and any value with Lower >= Upper
//     is treated as empty).
//   - Unbounded lower endpoints use Lower == NegInfDay (math.MinInt32).
//   - Unbounded upper endpoints use Upper == PosInfDay (math.MaxInt32).
//   - Non-empty ranges satisfy NegInfDay <= Lower < Upper <= PosInfDay.
type DateRange struct {
	Lower int32
	Upper int32
}

// NewDateRange constructs a canonical DateRange from bounds and inclusivity flags.
// Pass NegInfDay for an unbounded lower endpoint or PosInfDay for an unbounded upper endpoint.
func NewDateRange(lower, upper int32, lowerInc, upperInc bool) (DateRange, error) {
	if lower == PosInfDay && upper != PosInfDay {
		return EmptyRange, ErrInvertedRange
	}
	if upper == NegInfDay && lower != NegInfDay {
		return EmptyRange, ErrInvertedRange
	}
	if lower == PosInfDay && upper == PosInfDay {
		if lowerInc && upperInc {
			return EmptyRange, ErrDateOutOfRange
		}
		return EmptyRange, nil
	}
	if lower == NegInfDay && upper == NegInfDay {
		if lowerInc && upperInc {
			return EmptyRange, ErrDateOutOfRange
		}
		return EmptyRange, nil
	}

	// Raw bound ordering check matching PostgreSQL semantics before discrete canonicalization.
	if lower > upper {
		return EmptyRange, ErrInvertedRange
	}
	if lower == upper && (!lowerInc || !upperInc) {
		return EmptyRange, nil
	}

	cLower := lower
	if cLower != NegInfDay && !lowerInc {
		if cLower >= MaxFiniteDay {
			return EmptyRange, ErrDateOutOfRange
		}
		cLower++
	}

	cUpper := upper
	if cUpper != PosInfDay && upperInc {
		if cUpper >= MaxFiniteDay {
			return EmptyRange, ErrDateOutOfRange
		}
		cUpper++
	}

	if cLower >= cUpper {
		return EmptyRange, nil
	}
	return DateRange{Lower: cLower, Upper: cUpper}, nil
}

// Canonical returns the canonical representation of r (normalizing any
// Lower >= Upper state to EmptyRange).
func (r DateRange) Canonical() DateRange {
	if r.Lower >= r.Upper {
		return EmptyRange
	}
	return r
}

// IsEmpty reports whether r contains no dates.
func (r DateRange) IsEmpty() bool {
	return r.Lower >= r.Upper
}

// LowerInf reports whether r has an unbounded lower endpoint.
func (r DateRange) LowerInf() bool {
	return r.Lower < r.Upper && r.Lower == NegInfDay
}

// UpperInf reports whether r has an unbounded upper endpoint.
func (r DateRange) UpperInf() bool {
	return r.Lower < r.Upper && r.Upper == PosInfDay
}

// ContainsPoint reports whether r @> day (for finite days strictly between NegInfDay and PosInfDay).
func (r DateRange) ContainsPoint(day int32) bool {
	return r.Lower <= day && day < r.Upper
}

// ContainsRange reports whether r @> other (PostgreSQL range containment).
// Every range (including empty) contains empty; empty contains no non-empty range.
func (r DateRange) ContainsRange(other DateRange) bool {
	if other.Lower >= other.Upper {
		return true
	}
	if r.Lower >= r.Upper {
		return false
	}
	return r.Lower <= other.Lower && other.Upper <= r.Upper
}

// ContainedBy reports whether r <@ other (PostgreSQL range contained-by).
func (r DateRange) ContainedBy(other DateRange) bool {
	return other.ContainsRange(r)
}

// Overlaps reports whether r && other (PostgreSQL range overlap).
func (r DateRange) Overlaps(other DateRange) bool {
	if r.Lower >= r.Upper || other.Lower >= other.Upper {
		return false
	}
	return r.Lower < other.Upper && other.Lower < r.Upper
}

// Adjacent reports whether r -|- other (PostgreSQL range adjacency).
func (r DateRange) Adjacent(other DateRange) bool {
	if r.Lower >= r.Upper || other.Lower >= other.Upper {
		return false
	}
	return r.Upper == other.Lower || other.Upper == r.Lower
}

// StrictlyLeft reports whether r << other (every element of r is strictly less than every element of other).
func (r DateRange) StrictlyLeft(other DateRange) bool {
	if r.Lower >= r.Upper || other.Lower >= other.Upper {
		return false
	}
	return r.Upper <= other.Lower
}

// StrictlyRight reports whether r >> other (every element of r is strictly greater than every element of other).
func (r DateRange) StrictlyRight(other DateRange) bool {
	if r.Lower >= r.Upper || other.Lower >= other.Upper {
		return false
	}
	return other.Upper <= r.Lower
}

// DoesNotExtendRightOf reports whether r &< other.
func (r DateRange) DoesNotExtendRightOf(other DateRange) bool {
	if r.Lower >= r.Upper || other.Lower >= other.Upper {
		return false
	}
	return r.Upper <= other.Upper
}

// DoesNotExtendLeftOf reports whether r &> other.
func (r DateRange) DoesNotExtendLeftOf(other DateRange) bool {
	if r.Lower >= r.Upper || other.Lower >= other.Upper {
		return false
	}
	return r.Lower >= other.Lower
}

// Intersect returns r * other (the intersection of two ranges).
func (r DateRange) Intersect(other DateRange) DateRange {
	if r.Lower >= r.Upper || other.Lower >= other.Upper {
		return EmptyRange
	}
	lo := r.Lower
	if other.Lower > lo {
		lo = other.Lower
	}
	hi := r.Upper
	if other.Upper < hi {
		hi = other.Upper
	}
	if lo >= hi {
		return EmptyRange
	}
	return DateRange{Lower: lo, Upper: hi}
}

// Union returns r + other (PostgreSQL contiguous range union).
// Returns ErrNonContiguousUnion if both ranges are non-empty and neither overlap nor are adjacent.
func (r DateRange) Union(other DateRange) (DateRange, error) {
	if r.Lower >= r.Upper {
		return other.Canonical(), nil
	}
	if other.Lower >= other.Upper {
		return r.Canonical(), nil
	}
	if r.Lower > other.Upper || other.Lower > r.Upper {
		return EmptyRange, ErrNonContiguousUnion
	}
	lo := r.Lower
	if other.Lower < lo {
		lo = other.Lower
	}
	hi := r.Upper
	if other.Upper > hi {
		hi = other.Upper
	}
	return DateRange{Lower: lo, Upper: hi}, nil
}

// Span returns the smallest canonical range containing both r and other (bounding hull).
func (r DateRange) Span(other DateRange) DateRange {
	if r.Lower >= r.Upper {
		return other.Canonical()
	}
	if other.Lower >= other.Upper {
		return r.Canonical()
	}
	lo := r.Lower
	if other.Lower < lo {
		lo = other.Lower
	}
	hi := r.Upper
	if other.Upper > hi {
		hi = other.Upper
	}
	return DateRange{Lower: lo, Upper: hi}
}

// String formats r in canonical PostgreSQL daterange text form.
// For zero-allocation hot paths, use FormatAppend.
func (r DateRange) String() string {
	var buf [32]byte
	out := FormatAppend(buf[:0], r)
	return string(out)
}

// --- Zero-alloc Civil Date <-> int32 Epoch Day Conversion --------------------

// isLeapYear reports whether the proleptic Gregorian year is a leap year.
func isLeapYear(year int) bool {
	return (year%4 == 0 && year%100 != 0) || year%400 == 0
}

func daysInMonth(year, month int) int {
	switch month {
	case 1, 3, 5, 7, 8, 10, 12:
		return 31
	case 4, 6, 9, 11:
		return 30
	case 2:
		if isLeapYear(year) {
			return 29
		}
		return 28
	default:
		return 0
	}
}

// DaysFromDate converts a proleptic Gregorian (year, month, day) to int32 days
// since 1970-01-01 using Howard Hinnant's O(1) civil calendar algorithm.
func DaysFromDate(year, month, day int) (int32, error) {
	if month < 1 || month > 12 {
		return 0, ErrInvalidDate
	}
	dim := daysInMonth(year, month)
	if day < 1 || day > dim {
		return 0, ErrInvalidDate
	}

	y := int64(year)
	if month <= 2 {
		y--
	}
	var era int64
	if y >= 0 {
		era = y / 400
	} else {
		era = (y - 399) / 400
	}
	yoe := uint64(y - era*400) // [0, 399]
	var mp uint64
	if month > 2 {
		mp = uint64(month - 3)
	} else {
		mp = uint64(month + 9)
	}
	doy := (153*mp+2)/5 + uint64(day) - 1  // [0, 365]
	doe := yoe*365 + yoe/4 - yoe/100 + doy // [0, 146096]
	days := era*146097 + int64(doe) - 719468
	if days < int64(MinFiniteDay) || days > int64(MaxFiniteDay) {
		return 0, ErrDateOutOfRange
	}
	return int32(days), nil
}

// DateFromDays converts int32 days since 1970-01-01 to proleptic Gregorian (year, month, day).
func DateFromDays(days int32) (year, month, day int) {
	z := int64(days) + 719468
	var era int64
	if z >= 0 {
		era = z / 146097
	} else {
		era = (z - 146096) / 146097
	}
	doe := uint64(z - era*146097)                          // [0, 146096]
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365 // [0, 399]
	y := int64(yoe) + era*400                              // civil year (Mar-based)
	doy := doe - (365*yoe + yoe/4 - yoe/100)               // [0, 365]
	mp := (5*doy + 2) / 153                                // [0, 11]
	d := int(doy - (153*mp+2)/5 + 1)                       // [1, 31]
	var m int
	if mp < 10 {
		m = int(mp + 3)
	} else {
		m = int(mp - 9)
	}
	if m <= 2 {
		y++
	}
	return int(y), m, d
}

// ParseDate parses an ISO-8601 YYYY-MM-DD calendar date from b with 0 allocations.
func ParseDate(b []byte) (int32, error) {
	b = trimASCII(b)
	if len(b) < 10 {
		return 0, ErrInvalidDate
	}

	// Fast path for standard 4-digit year YYYY-MM-DD (len == 10).
	if len(b) == 10 && b[4] == '-' && b[7] == '-' {
		y0, ok0 := digit(b[0])
		y1, ok1 := digit(b[1])
		y2, ok2 := digit(b[2])
		y3, ok3 := digit(b[3])
		m0, ok4 := digit(b[5])
		m1, ok5 := digit(b[6])
		d0, ok6 := digit(b[8])
		d1, ok7 := digit(b[9])
		if !(ok0 && ok1 && ok2 && ok3 && ok4 && ok5 && ok6 && ok7) {
			return 0, ErrInvalidDate
		}
		year := y0*1000 + y1*100 + y2*10 + y3
		month := m0*10 + m1
		day := d0*10 + d1
		return DaysFromDate(year, month, day)
	}

	// Extended ISO year path (optional leading '-' and >=4 year digits: ±YYYY...-MM-DD).
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
	} else if b[0] == '+' {
		i = 1
	}
	dash1 := -1
	for j := i; j < len(b); j++ {
		if b[j] == '-' {
			dash1 = j
			break
		}
	}
	if dash1-i < 4 || dash1+6 != len(b) || b[dash1+3] != '-' {
		return 0, ErrInvalidDate
	}
	var year64 int64
	for j := i; j < dash1; j++ {
		d, ok := digit(b[j])
		if !ok {
			return 0, ErrInvalidDate
		}
		year64 = year64*10 + int64(d)
		if year64 > 5_900_000 {
			return 0, ErrDateOutOfRange
		}
	}
	if neg {
		year64 = -year64
	}
	m0, ok4 := digit(b[dash1+1])
	m1, ok5 := digit(b[dash1+2])
	d0, ok6 := digit(b[dash1+4])
	d1, ok7 := digit(b[dash1+5])
	if !(ok4 && ok5 && ok6 && ok7) {
		return 0, ErrInvalidDate
	}
	return DaysFromDate(int(year64), m0*10+m1, d0*10+d1)
}

// FormatDateAppend appends days formatted as YYYY-MM-DD to dst with 0 allocations.
func FormatDateAppend(dst []byte, days int32) []byte {
	year, month, day := DateFromDays(days)
	if year >= 0 && year <= 9999 {
		return append(dst,
			byte('0'+year/1000),
			byte('0'+(year/100)%10),
			byte('0'+(year/10)%10),
			byte('0'+year%10),
			'-',
			byte('0'+month/10),
			byte('0'+month%10),
			'-',
			byte('0'+day/10),
			byte('0'+day%10),
		)
	}

	if year < 0 {
		dst = append(dst, '-')
		year = -year
	}
	var ybuf [16]byte
	pos := len(ybuf)
	for year > 0 || len(ybuf)-pos < 4 {
		pos--
		ybuf[pos] = byte('0' + year%10)
		year /= 10
	}
	dst = append(dst, ybuf[pos:]...)
	return append(dst,
		'-',
		byte('0'+month/10),
		byte('0'+month%10),
		'-',
		byte('0'+day/10),
		byte('0'+day%10),
	)
}

// --- Zero-alloc PostgreSQL DATERANGE Parser & Formatter ----------------------

// ParseDateRange parses any PostgreSQL DATERANGE text representation into its
// canonical half-open [Lower, Upper) DateRange with 0 allocations on the happy path.
//
// Supported forms:
//   - empty (case-insensitive)
//   - [2020-01-01,2024-06-30), [2020-01-01,2024-06-30], (2020-01-01,2024-06-30), (2020-01-01,2024-06-30]
//   - [2020-01-01,), (,2024-06-30), (,), [,2024-06-30], [2020-01-01,]
//   - quoted bounds ("2020-01-01"), optional whitespace, and -infinity / infinity bounds.
func ParseDateRange(b []byte) (DateRange, error) {
	b = trimASCII(b)
	if len(b) == 0 {
		return EmptyRange, ErrInvalidDateRange
	}
	if equalFoldASCII(b, "empty") {
		return EmptyRange, nil
	}
	if len(b) < 3 {
		return EmptyRange, ErrInvalidDateRange
	}

	var lowerInc, upperInc bool
	switch b[0] {
	case '[':
		lowerInc = true
	case '(':
		lowerInc = false
	default:
		return EmptyRange, ErrInvalidDateRange
	}

	switch b[len(b)-1] {
	case ']':
		upperInc = true
	case ')':
		upperInc = false
	default:
		return EmptyRange, ErrInvalidDateRange
	}

	inner := b[1 : len(b)-1]
	commaIdx := -1
	inQuotes := false
	for i := 0; i < len(inner); i++ {
		c := inner[i]
		if c == '"' {
			inQuotes = !inQuotes
			continue
		}
		if c == ',' && !inQuotes {
			if commaIdx >= 0 {
				return EmptyRange, ErrInvalidDateRange
			}
			commaIdx = i
		}
	}
	if commaIdx < 0 || inQuotes {
		return EmptyRange, ErrInvalidDateRange
	}

	loRaw, loQuoted, err := unquoteBound(trimASCII(inner[:commaIdx]))
	if err != nil {
		return EmptyRange, err
	}
	hiRaw, hiQuoted, err := unquoteBound(trimASCII(inner[commaIdx+1:]))
	if err != nil {
		return EmptyRange, err
	}

	lower, loUnbounded, err := parseRangeBound(loRaw, loQuoted, true)
	if err != nil {
		return EmptyRange, err
	}
	upper, hiUnbounded, err := parseRangeBound(hiRaw, hiQuoted, false)
	if err != nil {
		return EmptyRange, err
	}

	if loUnbounded {
		lowerInc = false
	}
	if hiUnbounded {
		upperInc = false
	}
	return NewDateRange(lower, upper, lowerInc, upperInc)
}

func unquoteBound(b []byte) ([]byte, bool, error) {
	if len(b) == 0 {
		return b, false, nil
	}
	if b[0] == '"' {
		if len(b) < 2 || b[len(b)-1] != '"' {
			return nil, false, ErrInvalidDateRange
		}
		return b[1 : len(b)-1], true, nil
	}
	if b[len(b)-1] == '"' {
		return nil, false, ErrInvalidDateRange
	}
	return b, false, nil
}

func parseRangeBound(b []byte, quoted bool, isLower bool) (day int32, unbounded bool, err error) {
	if len(b) == 0 {
		if quoted {
			return 0, false, ErrInvalidDate
		}
		if isLower {
			return NegInfDay, true, nil
		}
		return PosInfDay, true, nil
	}
	if equalFoldASCII(b, "-infinity") {
		return NegInfDay, true, nil
	}
	if equalFoldASCII(b, "infinity") || equalFoldASCII(b, "+infinity") {
		return PosInfDay, true, nil
	}
	d, err := ParseDate(b)
	if err != nil {
		return 0, false, err
	}
	return d, false, nil
}

// FormatAppend appends the canonical PostgreSQL text representation of r to dst
// with 0 allocations when dst has sufficient capacity (at most 23 bytes for standard years).
func FormatAppend(dst []byte, r DateRange) []byte {
	if r.Lower >= r.Upper {
		return append(dst, "empty"...)
	}
	if r.Lower == NegInfDay {
		dst = append(dst, '(')
	} else {
		dst = append(dst, '[')
		dst = FormatDateAppend(dst, r.Lower)
	}
	dst = append(dst, ',')
	if r.Upper != PosInfDay {
		dst = FormatDateAppend(dst, r.Upper)
	}
	return append(dst, ')')
}

func digit(c byte) (int, bool) {
	if c < '0' || c > '9' {
		return 0, false
	}
	return int(c - '0'), true
}

func trimASCII(b []byte) []byte {
	start := 0
	for start < len(b) && isASCIISpace(b[start]) {
		start++
	}
	end := len(b)
	for end > start && isASCIISpace(b[end-1]) {
		end--
	}
	return b[start:end]
}

func isASCIISpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

func equalFoldASCII(b []byte, lit string) bool {
	if len(b) != len(lit) {
		return false
	}
	for i := 0; i < len(b); i++ {
		c := b[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lit[i] {
			return false
		}
	}
	return true
}
