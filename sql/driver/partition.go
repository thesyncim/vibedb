package driver

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// partitionError attaches an explicit PostgreSQL SQLSTATE code while keeping
// errors.Is matching the underlying driver/query/store sentinel error.
type partitionError struct {
	code  string
	cause error
	msg   string
}

func (e *partitionError) Error() string    { return e.msg }
func (e *partitionError) SQLState() string { return e.code }
func (e *partitionError) Unwrap() error    { return e.cause }

func newPartitionError(code string, cause error, format string, args ...any) error {
	return &partitionError{
		code:  code,
		cause: cause,
		msg:   fmt.Sprintf(format, args...),
	}
}

func canonicalAttachSQLType(sqlType string) string {
	var fold foldBuffer
	s := fold.upper(strings.TrimSpace(sqlType))
	switch s {
	case "INT", "INT4", "INTEGER":
		return "INTEGER"
	case "INT8", "BIGINT":
		return "BIGINT"
	case "INT2", "SMALLINT":
		return "SMALLINT"
	case "BOOL", "BOOLEAN":
		return "BOOLEAN"
	case "DOUBLE", "DOUBLE PRECISION", "FLOAT8":
		return "DOUBLE PRECISION"
	case "REAL", "FLOAT4", "FLOAT":
		return "REAL"
	case "JSON", "JSONB":
		return "JSONB"
	case "TIMESTAMP", "TIMESTAMP WITHOUT TIME ZONE":
		return "TIMESTAMP"
	case "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE":
		return "TIMESTAMPTZ"
	case "VARCHAR", "CHARACTER VARYING", "TEXT":
		return "TEXT"
	case "CHAR", "CHARACTER":
		return "CHARACTER"
	case "DECIMAL", "NUMERIC":
		return "NUMERIC"
	default:
		return s
	}
}

func extractDocPartitionKey(doc []byte, pm *tablePartitionMeta, keyScratch *[]byte) (keyNum int64, keyStr string, isNum bool, err error) {
	colName := strings.TrimPrefix(pm.KeyColumn, "/")
	root, ok, perr := parseObjectForRewrite(doc, "partition key")
	if perr != nil || !ok {
		return 0, "", false, newPartitionError("23514", ErrCheckViolation,
			"vibedb: partition key column %q cannot be extracted from row", colName)
	}
	found, rawVal, ferr := objectHasTopLevelKey(root, colName, keyScratch)
	if ferr != nil || !found || len(rawVal) == 0 || string(rawVal) == "null" {
		return 0, "", false, newPartitionError("23514", ErrCheckViolation,
			"vibedb: partition key column %q cannot be NULL", colName)
	}
	if rawVal[0] == '"' {
		unquoted, uerr := strconv.Unquote(string(rawVal))
		if uerr != nil {
			return 0, "", false, newPartitionError("23514", ErrCheckViolation,
				"vibedb: invalid string partition key value for column %q", colName)
		}
		keyNum, keyStr, isNum, err = parsePartitionBoundKey(pm.KeyType, unquoted, false)
		if err != nil {
			return 0, "", false, newPartitionError("23514", ErrCheckViolation, "%s", err.Error())
		}
		return keyNum, keyStr, isNum, nil
	}
	if rawVal[0] == '-' || (rawVal[0] >= '0' && rawVal[0] <= '9') {
		rawNum := string(rawVal)
		keyNum, keyStr, isNum, err = parsePartitionBoundKey(pm.KeyType, rawNum, true)
		if err != nil {
			if f, ferr := strconv.ParseFloat(rawNum, 64); ferr == nil && !math.IsNaN(f) && !math.IsInf(f, 0) && math.Trunc(f) == f && f >= math.MinInt64 && f <= math.MaxInt64 {
				keyNum, keyStr, isNum, err = parsePartitionBoundKey(pm.KeyType, strconv.FormatInt(int64(f), 10), true)
			}
			if err != nil {
				return 0, "", false, newPartitionError("23514", ErrCheckViolation, "%s", err.Error())
			}
		}
		return keyNum, keyStr, isNum, nil
	}
	return 0, "", false, newPartitionError("23514", ErrCheckViolation,
		"vibedb: unsupported partition key value for column %q", colName)
}

// tablePartitionMeta is persisted in tableMeta for both partitioned parent
// tables (KeyColumn != "") and attached child partition tables (Parent != "").
// Non-partitioned tables leave tableMeta.Partitioning == nil so hot OLTP paths
// pay only a single nil check with zero allocations.
type tablePartitionMeta struct {
	KeyColumn    string               `json:"key_column"`
	KeyType      string               `json:"key_type,omitempty"`
	RetentionNS  int64                `json:"retention_ns,omitempty"`
	IntervalNS   int64                `json:"interval_ns,omitempty"`
	ClusterBy    []string             `json:"cluster_by,omitempty"`
	SkipColumns  []string             `json:"skip_columns,omitempty"`
	DefaultChild string               `json:"default_child,omitempty"`
	Children     []childPartitionMeta `json:"children,omitempty"`
	Parent       string               `json:"parent,omitempty"`
}

// childPartitionMeta describes one half-open range partition [lower, upper).
// When !HasLower the range extends to -infinity; when !HasUpper it extends to
// +infinity. Children on a parent are strictly sorted and non-overlapping.
type childPartitionMeta struct {
	Name      string `json:"name"`
	Lower     string `json:"lower,omitempty"`
	Upper     string `json:"upper,omitempty"`
	HasLower  bool   `json:"has_lower,omitempty"`
	HasUpper  bool   `json:"has_upper,omitempty"`
	LowerNum  int64  `json:"lower_num,omitempty"`
	UpperNum  int64  `json:"upper_num,omitempty"`
	IsNumeric bool   `json:"is_numeric,omitempty"`
}

func (p *tablePartitionMeta) isParent() bool {
	return p != nil && p.KeyColumn != "" && p.Parent == ""
}

func (p *tablePartitionMeta) isChild() bool {
	return p != nil && p.Parent != ""
}

func (src *tablePartitionMeta) clone() *tablePartitionMeta {
	if src == nil {
		return nil
	}
	cp := *src
	if len(src.ClusterBy) != 0 {
		cp.ClusterBy = slices.Clone(src.ClusterBy)
	}
	if len(src.SkipColumns) != 0 {
		cp.SkipColumns = slices.Clone(src.SkipColumns)
	}
	if len(src.Children) != 0 {
		cp.Children = slices.Clone(src.Children)
	}
	return &cp
}

// --- Duration & Option Parsing ----------------------------------------------

var partitionTimestampLayouts = [...]string{
	time.RFC3339Nano,
	time.RFC3339,
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02 15:04:05Z07:00",
	"2006-01-02 15:04:05",
	"2006-01-02T15:04:05",
	"2006-01-02",
}

// parsePartitionDuration parses a duration literal such as "500ms", "60s",
// "1h", "6h", "1d", "7d", "30d", "2w", "1h30m", or a bare positive integer
// (nanoseconds for temporal columns, key units for integer columns).
func parsePartitionDuration(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, errors.New("vibedb: empty duration literal")
	}
	last := lowerASCIIByte(s[len(s)-1])
	if last >= '0' && last <= '9' {
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			if n <= 0 {
				return 0, fmt.Errorf("vibedb: partition duration must be positive, got %q", raw)
			}
			return n, nil
		}
	}
	// time.ParseDuration does not support days or weeks.
	if last == 'd' || last == 'w' {
		unit := int64(24 * time.Hour)
		if last == 'w' {
			unit *= 7
		}
		numStr := strings.TrimSpace(s[:len(s)-1])
		n, err := strconv.ParseInt(numStr, 10, 64)
		if err != nil || n <= 0 {
			return 0, fmt.Errorf("vibedb: invalid partition duration %q", raw)
		}
		if n > math.MaxInt64/unit {
			return 0, fmt.Errorf("vibedb: partition duration %q overflows int64", raw)
		}
		return n * unit, nil
	}
	fold := parserFoldBuffers.Get()
	defer parserFoldBuffers.Put(fold)
	d, err := time.ParseDuration(fold.lower(s))
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("vibedb: invalid partition duration %q", raw)
	}
	return int64(d), nil
}

func parsePartitionOptionList(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func parsePartitionOptions(opts []sqlast.TableOption) (retentionNS, intervalNS int64, clusterBy, skipCols []string, err error) {
	for _, opt := range opts {
		var fold foldBuffer
		switch fold.lower(opt.Name) {
		case "retention":
			retentionNS, err = parsePartitionDuration(opt.Value)
			if err != nil {
				return 0, 0, nil, nil, fmt.Errorf("vibedb: WITH (retention): %w", err)
			}
		case "partition_interval":
			intervalNS, err = parsePartitionDuration(opt.Value)
			if err != nil {
				return 0, 0, nil, nil, fmt.Errorf("vibedb: WITH (partition_interval): %w", err)
			}
		case "cluster_by":
			clusterBy = parsePartitionOptionList(opt.Value)
		case "skip_columns":
			skipCols = parsePartitionOptionList(opt.Value)
		default:
			return 0, 0, nil, nil, fmt.Errorf("vibedb: unsupported table option %q", opt.Name)
		}
	}
	return retentionNS, intervalNS, clusterBy, skipCols, nil
}

// --- Key Normalization & Comparison -----------------------------------------

func isTemporalPartitionType(keyType string) bool {
	var fold foldBuffer
	switch fold.upper(keyType) {
	case "TIMESTAMP", "TIMESTAMPTZ", "DATE", "TIMESTAMP WITHOUT TIME ZONE", "TIMESTAMP WITH TIME ZONE":
		return true
	default:
		return false
	}
}

func isNumericPartitionType(keyType string) bool {
	var fold foldBuffer
	switch fold.upper(keyType) {
	case "BIGINT", "INTEGER", "SMALLINT", "INT", "INT2", "INT4", "INT8", "OID", "NUMBER", "NUMERIC", "DOUBLE PRECISION", "TINYINT":
		return true
	default:
		return false
	}
}

func parseTimestampToNano(raw string) (int64, string, bool) {
	s := strings.TrimSpace(raw)
	for _, layout := range partitionTimestampLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			utc := t.UTC()
			return utc.UnixNano(), utc.Format(time.RFC3339Nano), true
		}
	}
	return 0, "", false
}

func parsePartitionBoundKey(keyType string, raw string, isNumberLit bool) (num int64, str string, isNum bool, err error) {
	if isTemporalPartitionType(keyType) {
		if isNumberLit {
			n, perr := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
			if perr != nil {
				return 0, "", false, fmt.Errorf("vibedb: invalid temporal partition bound %q", raw)
			}
			return n, time.Unix(0, n).UTC().Format(time.RFC3339Nano), true, nil
		}
		if n, canon, ok := parseTimestampToNano(raw); ok {
			return n, canon, true, nil
		}
		if n, perr := strconv.ParseInt(strings.TrimSpace(raw), 10, 64); perr == nil {
			return n, time.Unix(0, n).UTC().Format(time.RFC3339Nano), true, nil
		}
		return 0, "", false, fmt.Errorf("vibedb: invalid timestamp partition bound %q", raw)
	}
	if isNumericPartitionType(keyType) || (keyType == "" && isNumberLit) {
		n, perr := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
		if perr != nil {
			return 0, "", false, fmt.Errorf("vibedb: invalid integer partition bound %q", raw)
		}
		return n, strconv.FormatInt(n, 10), true, nil
	}
	if keyType == "" {
		if n, canon, ok := parseTimestampToNano(raw); ok {
			return n, canon, true, nil
		}
	}
	return 0, raw, false, nil
}

func parsePartitionBound(keyType string, b sqlast.PartitionBound) (has bool, num int64, str string, isNum bool, err error) {
	switch b.Kind {
	case sqlast.PartitionBoundMinValue, sqlast.PartitionBoundMaxValue:
		return false, 0, "", isTemporalPartitionType(keyType) || isNumericPartitionType(keyType), nil
	case sqlast.PartitionBoundValue:
		num, str, isNum, err = parsePartitionBoundKey(keyType, b.Value.Text, b.Value.Kind == sqlast.OperandNumber)
		if err != nil {
			return false, 0, "", false, err
		}
		return true, num, str, isNum, nil
	default:
		return false, 0, "", false, errors.New("vibedb: invalid partition bound")
	}
}

func buildChildPartitionMeta(name, keyType string, spec *sqlast.PartitionOfSpec) (childPartitionMeta, error) {
	if spec == nil {
		return childPartitionMeta{}, errors.New("vibedb: missing partition bound specification")
	}
	hasLo, loNum, loStr, loIsNum, err := parsePartitionBound(keyType, spec.From)
	if err != nil {
		return childPartitionMeta{}, err
	}
	hasHi, hiNum, hiStr, hiIsNum, err := parsePartitionBound(keyType, spec.To)
	if err != nil {
		return childPartitionMeta{}, err
	}
	isNum := loIsNum || hiIsNum || isTemporalPartitionType(keyType) || isNumericPartitionType(keyType)
	ch := childPartitionMeta{
		Name:      name,
		Lower:     loStr,
		Upper:     hiStr,
		HasLower:  hasLo,
		HasUpper:  hasHi,
		LowerNum:  loNum,
		UpperNum:  hiNum,
		IsNumeric: isNum,
	}
	if hasLo && hasHi && comparePartitionKey(loNum, loStr, hiNum, hiStr, isNum) >= 0 {
		return childPartitionMeta{}, fmt.Errorf("vibedb: partition lower bound %q must be less than upper bound %q", loStr, hiStr)
	}
	return ch, nil
}

func comparePartitionKey(aNum int64, aStr string, bNum int64, bStr string, isNum bool) int {
	if isNum {
		switch {
		case aNum < bNum:
			return -1
		case aNum > bNum:
			return 1
		default:
			return 0
		}
	}
	return strings.Compare(aStr, bStr)
}

// compareLowerBounds compares the lower endpoints of two ranges (-inf sorts first).
func compareLowerBounds(a, b childPartitionMeta) int {
	if !a.HasLower && !b.HasLower {
		return 0
	}
	if !a.HasLower {
		return -1
	}
	if !b.HasLower {
		return 1
	}
	return comparePartitionKey(a.LowerNum, a.Lower, b.LowerNum, b.Lower, a.IsNumeric || b.IsNumeric)
}

// partitionRangesOverlap reports whether [a.lower, a.upper) and [b.lower, b.upper) intersect.
func partitionRangesOverlap(a, b childPartitionMeta) bool {
	isNum := a.IsNumeric || b.IsNumeric
	if a.HasLower && b.HasUpper {
		if comparePartitionKey(a.LowerNum, a.Lower, b.UpperNum, b.Upper, isNum) >= 0 {
			return false
		}
	}
	if b.HasLower && a.HasUpper {
		if comparePartitionKey(b.LowerNum, b.Lower, a.UpperNum, a.Upper, isNum) >= 0 {
			return false
		}
	}
	return true
}

// insertChildSorted validates non-overlap using binary search and inserts desc
// into children maintaining strict ascending lower-bound order.
func insertChildSorted(children []childPartitionMeta, desc childPartitionMeta) ([]childPartitionMeta, int, error) {
	idx := sort.Search(len(children), func(i int) bool {
		return compareLowerBounds(children[i], desc) >= 0
	})
	if idx > 0 && partitionRangesOverlap(children[idx-1], desc) {
		return nil, -1, fmt.Errorf("vibedb: partition %q overlaps existing partition %q", desc.Name, children[idx-1].Name)
	}
	if idx < len(children) && partitionRangesOverlap(children[idx], desc) {
		return nil, -1, fmt.Errorf("vibedb: partition %q overlaps existing partition %q", desc.Name, children[idx].Name)
	}
	out := make([]childPartitionMeta, len(children)+1)
	copy(out, children[:idx])
	out[idx] = desc
	copy(out[idx+1:], children[idx:])
	return out, idx, nil
}

func childContainsKey(ch childPartitionMeta, keyNum int64, keyStr string, isNum bool) bool {
	useNum := ch.IsNumeric && isNum
	if ch.HasLower {
		if comparePartitionKey(keyNum, keyStr, ch.LowerNum, ch.Lower, useNum) < 0 {
			return false
		}
	}
	if ch.HasUpper {
		if comparePartitionKey(keyNum, keyStr, ch.UpperNum, ch.Upper, useNum) >= 0 {
			return false
		}
	}
	return true
}

// findRangePartitionForKey binary-searches sorted children in O(log P) time
// with zero allocations. Returns the child name and true if covered.
func findRangePartitionForKey(children []childPartitionMeta, keyNum int64, keyStr string, isNum bool) (string, bool) {
	n := len(children)
	if n == 0 {
		return "", false
	}
	idx := sort.Search(n, func(i int) bool {
		ch := &children[i]
		if !ch.HasUpper {
			return true
		}
		return comparePartitionKey(ch.UpperNum, ch.Upper, keyNum, keyStr, ch.IsNumeric && isNum) > 0
	})
	if idx < n && childContainsKey(children[idx], keyNum, keyStr, isNum) {
		return children[idx].Name, true
	}
	return "", false
}

func (p *tablePartitionMeta) findForKey(keyNum int64, keyStr string, isNum bool) (child string, isDefault bool, found bool) {
	if name, ok := findRangePartitionForKey(p.Children, keyNum, keyStr, isNum); ok {
		return name, false, true
	}
	if p.DefaultChild != "" {
		return p.DefaultChild, true, true
	}
	return "", false, false
}

func floorDivInt64(a, b int64) int64 {
	q := a / b
	r := a % b
	if r != 0 && (r < 0) != (b < 0) {
		q--
	}
	return q
}

func alignedBucket(keyNum, interval int64) (start, end int64, ok bool) {
	if interval <= 0 {
		return 0, 0, false
	}
	start = floorDivInt64(keyNum, interval) * interval
	if interval > 0 && start > math.MaxInt64-interval {
		return 0, 0, false
	}
	return start, start + interval, true
}

func autoChildTableName(parent string, bucketStart int64) string {
	if bucketStart < 0 {
		if bucketStart == math.MinInt64 {
			return parent + "_p_min"
		}
		return parent + "_p_m" + strconv.FormatInt(-bucketStart, 10)
	}
	return parent + "_p_" + strconv.FormatInt(bucketStart, 10)
}

func parsePartitionCutoff(op *sqlast.Operand, p *tablePartitionMeta) (cutoffNum int64, cutoffStr string, isNum bool, err error) {
	if op == nil {
		if p.RetentionNS <= 0 {
			return 0, "", false, errors.New("vibedb: EXPIRE PARTITIONS requires BEFORE <expr> or WITH (retention = ...)")
		}
		if !isTemporalPartitionType(p.KeyType) {
			return 0, "", false, fmt.Errorf(
				"vibedb: EXPIRE PARTITIONS without BEFORE requires a temporal partition key (TIMESTAMP, TIMESTAMPTZ, or DATE), got %q; specify an explicit BEFORE <expr> cutoff",
				p.KeyType,
			)
		}
		cutoff := time.Now().UTC().UnixNano() - p.RetentionNS
		return cutoff, time.Unix(0, cutoff).UTC().Format(time.RFC3339Nano), true, nil
	}
	if op.Kind == sqlast.OperandString {
		value := strings.TrimSpace(op.Text)
		if eqFoldASCII(value, "NOW()") {
			if !isTemporalPartitionType(p.KeyType) {
				return 0, "", false, fmt.Errorf(
					"vibedb: EXPIRE PARTITIONS BEFORE NOW() requires a temporal partition key (TIMESTAMP, TIMESTAMPTZ, or DATE), got %q",
					p.KeyType,
				)
			}
			now := time.Now().UTC().UnixNano()
			return now, time.Unix(0, now).UTC().Format(time.RFC3339Nano), true, nil
		}
		if hasPrefixFoldASCII(value, "NOW()-") {
			if !isTemporalPartitionType(p.KeyType) {
				return 0, "", false, fmt.Errorf(
					"vibedb: EXPIRE PARTITIONS BEFORE NOW()-... requires a temporal partition key (TIMESTAMP, TIMESTAMPTZ, or DATE), got %q",
					p.KeyType,
				)
			}
			dur, derr := parsePartitionDuration(op.Text[len("NOW()-"):])
			if derr != nil {
				return 0, "", false, derr
			}
			cutoff := time.Now().UTC().UnixNano() - dur
			return cutoff, time.Unix(0, cutoff).UTC().Format(time.RFC3339Nano), true, nil
		}
		if hasPrefixFoldASCII(value, "NOW()+") {
			if !isTemporalPartitionType(p.KeyType) {
				return 0, "", false, fmt.Errorf(
					"vibedb: EXPIRE PARTITIONS BEFORE NOW()+... requires a temporal partition key (TIMESTAMP, TIMESTAMPTZ, or DATE), got %q",
					p.KeyType,
				)
			}
			dur, derr := parsePartitionDuration(op.Text[len("NOW()+"):])
			if derr != nil {
				return 0, "", false, derr
			}
			cutoff := time.Now().UTC().UnixNano() + dur
			return cutoff, time.Unix(0, cutoff).UTC().Format(time.RFC3339Nano), true, nil
		}
	}
	return parsePartitionBoundKey(p.KeyType, op.Text, op.Kind == sqlast.OperandNumber)
}
