package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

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

func clonePartitionMeta(src *tablePartitionMeta) *tablePartitionMeta {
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
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		if n <= 0 {
			return 0, fmt.Errorf("vibedb: partition duration must be positive, got %q", raw)
		}
		return n, nil
	}
	lower := strings.ToLower(s)
	// Support 'd' (days) and 'w' (weeks) which time.ParseDuration does not accept.
	if strings.HasSuffix(lower, "d") || strings.HasSuffix(lower, "w") {
		unit := int64(24 * time.Hour)
		if strings.HasSuffix(lower, "w") {
			unit = 7 * 24 * int64(time.Hour)
		}
		numStr := strings.TrimSpace(lower[:len(lower)-1])
		n, err := strconv.ParseInt(numStr, 10, 64)
		if err != nil || n <= 0 {
			return 0, fmt.Errorf("vibedb: invalid partition duration %q", raw)
		}
		if n > math.MaxInt64/unit {
			return 0, fmt.Errorf("vibedb: partition duration %q overflows int64", raw)
		}
		return n * unit, nil
	}
	d, err := time.ParseDuration(lower)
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
		switch strings.ToLower(opt.Name) {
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
	switch strings.ToUpper(keyType) {
	case "TIMESTAMP", "TIMESTAMPTZ", "DATE":
		return true
	default:
		return false
	}
}

func isNumericPartitionType(keyType string) bool {
	switch strings.ToUpper(keyType) {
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
	// a.lower < b.upper
	if a.HasLower && b.HasUpper {
		if comparePartitionKey(a.LowerNum, a.Lower, b.UpperNum, b.Upper, isNum) >= 0 {
			return false
		}
	}
	// b.lower < a.upper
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
	// Find first child whose upper bound is strictly greater than key (or unbounded).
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

func findPartitionForKey(p *tablePartitionMeta, keyNum int64, keyStr string, isNum bool) (child string, isDefault bool, found bool) {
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
			return fmt.Sprintf("%s_p_min", parent)
		}
		return fmt.Sprintf("%s_p_m%d", parent, -bucketStart)
	}
	return fmt.Sprintf("%s_p_%d", parent, bucketStart)
}

func parsePartitionCutoff(op *sqlast.Operand, p *tablePartitionMeta) (cutoffNum int64, cutoffStr string, isNum bool, err error) {
	if op == nil {
		if p.RetentionNS <= 0 {
			return 0, "", false, errors.New("vibedb: EXPIRE PARTITIONS requires BEFORE <expr> or WITH (retention = ...)")
		}
		cutoff := time.Now().UTC().UnixNano() - p.RetentionNS
		return cutoff, time.Unix(0, cutoff).UTC().Format(time.RFC3339Nano), true, nil
	}
	if op.Kind == sqlast.OperandString {
		upper := strings.ToUpper(strings.TrimSpace(op.Text))
		if upper == "NOW()" {
			now := time.Now().UTC().UnixNano()
			return now, time.Unix(0, now).UTC().Format(time.RFC3339Nano), true, nil
		}
		if strings.HasPrefix(upper, "NOW()-") {
			dur, derr := parsePartitionDuration(op.Text[len("NOW()-"):])
			if derr != nil {
				return 0, "", false, derr
			}
			cutoff := time.Now().UTC().UnixNano() - dur
			return cutoff, time.Unix(0, cutoff).UTC().Format(time.RFC3339Nano), true, nil
		}
		if strings.HasPrefix(upper, "NOW()+") {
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

// --- Predicate Range Extraction & O(log P) Pruning --------------------------

type partitionPoint struct {
	num   int64
	str   string
	isNum bool
}

type partitionRange struct {
	hasLower       bool
	lowerExclusive bool
	lowerNum       int64
	lowerStr       string
	hasUpper       bool
	upperExclusive bool
	upperNum       int64
	upperStr       string
	isNum          bool
	empty          bool
	hasPoints      bool
	points         []partitionPoint
}

func (r *partitionRange) applyLower(num int64, str string, isNum, exclusive bool) {
	if r.empty {
		return
	}
	r.isNum = r.isNum || isNum
	if !r.hasLower {
		r.hasLower = true
		r.lowerNum = num
		r.lowerStr = str
		r.lowerExclusive = exclusive
	} else {
		cmp := comparePartitionKey(num, str, r.lowerNum, r.lowerStr, r.isNum)
		if cmp > 0 {
			r.lowerNum = num
			r.lowerStr = str
			r.lowerExclusive = exclusive
		} else if cmp == 0 && exclusive {
			r.lowerExclusive = true
		}
	}
	r.checkEmpty()
}

func (r *partitionRange) applyUpper(num int64, str string, isNum, exclusive bool) {
	if r.empty {
		return
	}
	r.isNum = r.isNum || isNum
	if !r.hasUpper {
		r.hasUpper = true
		r.upperNum = num
		r.upperStr = str
		r.upperExclusive = exclusive
	} else {
		cmp := comparePartitionKey(num, str, r.upperNum, r.upperStr, r.isNum)
		if cmp < 0 {
			r.upperNum = num
			r.upperStr = str
			r.upperExclusive = exclusive
		} else if cmp == 0 && exclusive {
			r.upperExclusive = true
		}
	}
	r.checkEmpty()
}

func (r *partitionRange) applyPoints(pts []partitionPoint) {
	if r.empty {
		return
	}
	if !r.hasPoints {
		r.hasPoints = true
		r.points = pts
		if len(pts) == 0 {
			r.empty = true
		}
		return
	}
	var inter []partitionPoint
	for _, a := range r.points {
		for _, b := range pts {
			if a.isNum == b.isNum && comparePartitionKey(a.num, a.str, b.num, b.str, a.isNum) == 0 {
				inter = append(inter, a)
				break
			}
		}
	}
	r.points = inter
	if len(inter) == 0 {
		r.empty = true
	}
}

func (r *partitionRange) checkEmpty() {
	if r.hasLower && r.hasUpper {
		cmp := comparePartitionKey(r.lowerNum, r.lowerStr, r.upperNum, r.upperStr, r.isNum)
		if cmp > 0 || (cmp == 0 && (r.lowerExclusive || r.upperExclusive)) {
			r.empty = true
		}
	}
}

func operandToPartitionPoint(op sqlast.Operand, keyType string, args []any) (partitionPoint, bool) {
	switch op.Kind {
	case sqlast.OperandNumber:
		num, str, isNum, err := parsePartitionBoundKey(keyType, op.Text, true)
		if err != nil {
			return partitionPoint{}, false
		}
		return partitionPoint{num: num, str: str, isNum: isNum}, true
	case sqlast.OperandString:
		num, str, isNum, err := parsePartitionBoundKey(keyType, op.Text, false)
		if err != nil {
			return partitionPoint{}, false
		}
		return partitionPoint{num: num, str: str, isNum: isNum}, true
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) || args[op.Ordinal] == nil {
			return partitionPoint{}, false
		}
		return anyToPartitionPoint(args[op.Ordinal], keyType)
	default:
		return partitionPoint{}, false
	}
}

func anyToPartitionPoint(val any, keyType string) (partitionPoint, bool) {
	switch v := val.(type) {
	case int64:
		return partitionPoint{num: v, str: strconv.FormatInt(v, 10), isNum: true}, true
	case *int64:
		if v == nil {
			return partitionPoint{}, false
		}
		return partitionPoint{num: *v, str: strconv.FormatInt(*v, 10), isNum: true}, true
	case int:
		return partitionPoint{num: int64(v), str: strconv.Itoa(v), isNum: true}, true
	case *int:
		if v == nil {
			return partitionPoint{}, false
		}
		return partitionPoint{num: int64(*v), str: strconv.Itoa(*v), isNum: true}, true
	case int32:
		return partitionPoint{num: int64(v), str: strconv.FormatInt(int64(v), 10), isNum: true}, true
	case *int32:
		if v == nil {
			return partitionPoint{}, false
		}
		return partitionPoint{num: int64(*v), str: strconv.FormatInt(int64(*v), 10), isNum: true}, true
	case uint32:
		return partitionPoint{num: int64(v), str: strconv.FormatUint(uint64(v), 10), isNum: true}, true
	case *uint32:
		if v == nil {
			return partitionPoint{}, false
		}
		return partitionPoint{num: int64(*v), str: strconv.FormatUint(uint64(*v), 10), isNum: true}, true
	case uint64:
		if v > math.MaxInt64 {
			return partitionPoint{}, false
		}
		return partitionPoint{num: int64(v), str: strconv.FormatUint(v, 10), isNum: true}, true
	case *uint64:
		if v == nil || *v > math.MaxInt64 {
			return partitionPoint{}, false
		}
		return partitionPoint{num: int64(*v), str: strconv.FormatUint(*v, 10), isNum: true}, true
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v {
			return partitionPoint{}, false
		}
		n := int64(v)
		return partitionPoint{num: n, str: strconv.FormatInt(n, 10), isNum: true}, true
	case *float64:
		if v == nil || math.IsNaN(*v) || math.IsInf(*v, 0) || math.Trunc(*v) != *v {
			return partitionPoint{}, false
		}
		n := int64(*v)
		return partitionPoint{num: n, str: strconv.FormatInt(n, 10), isNum: true}, true
	case float32:
		f := float64(v)
		if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f {
			return partitionPoint{}, false
		}
		n := int64(f)
		return partitionPoint{num: n, str: strconv.FormatInt(n, 10), isNum: true}, true
	case *float32:
		if v == nil {
			return partitionPoint{}, false
		}
		f := float64(*v)
		if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f {
			return partitionPoint{}, false
		}
		n := int64(f)
		return partitionPoint{num: n, str: strconv.FormatInt(n, 10), isNum: true}, true
	case time.Time:
		utc := v.UTC()
		return partitionPoint{num: utc.UnixNano(), str: utc.Format(time.RFC3339Nano), isNum: true}, true
	case *time.Time:
		if v == nil {
			return partitionPoint{}, false
		}
		utc := v.UTC()
		return partitionPoint{num: utc.UnixNano(), str: utc.Format(time.RFC3339Nano), isNum: true}, true
	case query.Number:
		num, str, isNum, err := parsePartitionBoundKey(keyType, string(v), true)
		if err != nil {
			return partitionPoint{}, false
		}
		return partitionPoint{num: num, str: str, isNum: isNum}, true
	case *query.Number:
		if v == nil {
			return partitionPoint{}, false
		}
		num, str, isNum, err := parsePartitionBoundKey(keyType, string(*v), true)
		if err != nil {
			return partitionPoint{}, false
		}
		return partitionPoint{num: num, str: str, isNum: isNum}, true
	case string:
		num, str, isNum, err := parsePartitionBoundKey(keyType, v, false)
		if err != nil {
			return partitionPoint{}, false
		}
		return partitionPoint{num: num, str: str, isNum: isNum}, true
	case *string:
		if v == nil {
			return partitionPoint{}, false
		}
		num, str, isNum, err := parsePartitionBoundKey(keyType, *v, false)
		if err != nil {
			return partitionPoint{}, false
		}
		return partitionPoint{num: num, str: str, isNum: isNum}, true
	case []byte:
		num, str, isNum, err := parsePartitionBoundKey(keyType, string(v), false)
		if err != nil {
			return partitionPoint{}, false
		}
		return partitionPoint{num: num, str: str, isNum: isNum}, true
	case *[]byte:
		if v == nil {
			return partitionPoint{}, false
		}
		num, str, isNum, err := parsePartitionBoundKey(keyType, string(*v), false)
		if err != nil {
			return partitionPoint{}, false
		}
		return partitionPoint{num: num, str: str, isNum: isNum}, true
	default:
		return partitionPoint{}, false
	}
}

func pathMatchesPointer(p *sqlast.PathExpr, keyPtr string) bool {
	if p == nil || len(p.Segments) == 0 {
		return false
	}
	var buf [128]byte
	return byteview.String(p.AppendPointer(buf[:0])) == keyPtr
}

func extractPartitionRange(where *sqlast.Expr, keyPtr, keyType string, args []any) partitionRange {
	var rng partitionRange
	if where == nil || keyPtr == "" {
		return rng
	}
	collectPartitionConjuncts(where, keyPtr, keyType, args, &rng)
	if rng.hasPoints && !rng.empty {
		// Filter point set by any range bounds.
		var kept []partitionPoint
		for _, pt := range rng.points {
			ok := true
			if rng.hasLower {
				cmp := comparePartitionKey(pt.num, pt.str, rng.lowerNum, rng.lowerStr, pt.isNum || rng.isNum)
				if cmp < 0 || (cmp == 0 && rng.lowerExclusive) {
					ok = false
				}
			}
			if ok && rng.hasUpper {
				cmp := comparePartitionKey(pt.num, pt.str, rng.upperNum, rng.upperStr, pt.isNum || rng.isNum)
				if cmp > 0 || (cmp == 0 && rng.upperExclusive) {
					ok = false
				}
			}
			if ok {
				kept = append(kept, pt)
			}
		}
		rng.points = kept
		if len(kept) == 0 {
			rng.empty = true
		}
	}
	return rng
}

func collectPartitionConjuncts(expr *sqlast.Expr, keyPtr, keyType string, args []any, rng *partitionRange) {
	if expr == nil || rng.empty {
		return
	}
	if expr.Kind == sqlast.ExprAnd {
		for _, kid := range expr.Kids {
			collectPartitionConjuncts(kid, keyPtr, keyType, args, rng)
		}
		return
	}
	if expr.Negated || expr.RightPath != nil || expr.Subquery != nil {
		return
	}
	if !pathMatchesPointer(expr.Path, keyPtr) {
		return
	}
	switch expr.Kind {
	case sqlast.ExprCompare:
		pt, ok := operandToPartitionPoint(expr.Value, keyType, args)
		if !ok {
			return
		}
		switch expr.Op {
		case sqlast.OpEq:
			rng.applyLower(pt.num, pt.str, pt.isNum, false)
			rng.applyUpper(pt.num, pt.str, pt.isNum, false)
			rng.applyPoints([]partitionPoint{pt})
		case sqlast.OpLt:
			rng.applyUpper(pt.num, pt.str, pt.isNum, true)
		case sqlast.OpLe:
			rng.applyUpper(pt.num, pt.str, pt.isNum, false)
		case sqlast.OpGt:
			rng.applyLower(pt.num, pt.str, pt.isNum, true)
		case sqlast.OpGe:
			rng.applyLower(pt.num, pt.str, pt.isNum, false)
		}
	case sqlast.ExprBetween:
		if len(expr.List) != 2 {
			return
		}
		lo, okLo := operandToPartitionPoint(expr.List[0], keyType, args)
		hi, okHi := operandToPartitionPoint(expr.List[1], keyType, args)
		if okLo {
			rng.applyLower(lo.num, lo.str, lo.isNum, false)
		}
		if okHi {
			rng.applyUpper(hi.num, hi.str, hi.isNum, false)
		}
	case sqlast.ExprIn:
		if len(expr.List) == 0 {
			rng.empty = true
			return
		}
		pts := make([]partitionPoint, 0, len(expr.List))
		for _, item := range expr.List {
			pt, ok := operandToPartitionPoint(item, keyType, args)
			if !ok {
				// Any non-constant item prevents sound pruning.
				return
			}
			pts = append(pts, pt)
		}
		rng.applyPoints(pts)
	}
}

// prunePartitions selects only the child partitions that can overlap rng in
// O(log P + K) time. Returns matched child names, pruned count, and total count.
func prunePartitions(p *tablePartitionMeta, rng partitionRange) (matched []string, pruned int, total int) {
	if p == nil {
		return nil, 0, 0
	}
	total = len(p.Children)
	if p.DefaultChild != "" {
		total++
	}
	if total == 0 || rng.empty {
		return nil, total, total
	}
	if rng.hasPoints {
		var seen bytemap.Set
		seen.Reserve(len(rng.points))
		needDefault := false
		for _, pt := range rng.points {
			if name, ok := findRangePartitionForKey(p.Children, pt.num, pt.str, pt.isNum); ok {
				if seen.AddString(name) {
					matched = append(matched, name)
				}
			} else if p.DefaultChild != "" {
				needDefault = true
			}
		}
		if needDefault {
			matched = append(matched, p.DefaultChild)
		}
		return matched, total - len(matched), total
	}

	n := len(p.Children)
	start := 0
	if rng.hasLower && n > 0 {
		// Find first child whose upper bound is strictly greater than rng.lower.
		start = sort.Search(n, func(i int) bool {
			ch := &p.Children[i]
			if !ch.HasUpper {
				return true
			}
			cmp := comparePartitionKey(ch.UpperNum, ch.Upper, rng.lowerNum, rng.lowerStr, ch.IsNumeric && rng.isNum)
			return cmp > 0
		})
	}
	for i := start; i < n; i++ {
		ch := &p.Children[i]
		if rng.hasUpper && ch.HasLower {
			cmp := comparePartitionKey(ch.LowerNum, ch.Lower, rng.upperNum, rng.upperStr, ch.IsNumeric && rng.isNum)
			if cmp > 0 || (cmp == 0 && rng.upperExclusive) {
				break
			}
		}
		matched = append(matched, ch.Name)
	}
	if p.DefaultChild != "" {
		matched = append(matched, p.DefaultChild)
	}
	return matched, total - len(matched), total
}

// --- DDL Execution ----------------------------------------------------------

func (d *database) createPartitionChildLockedContextJob(
	ctx context.Context,
	statement *query.DMLStatement,
	jobID uint64,
) (sqldriver.Result, error) {
	ct := statement.Tree().CreateTable
	spec := ct.PartitionOf
	childName := ct.Table
	if err := validateCatalogTableName(childName); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TABLE %q: %w", childName, err)
	}
	if _, exists := d.tables[childName]; exists {
		if ct.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableExists, childName)
	}
	parent, ok := d.tables[spec.Parent]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, spec.Parent)
	}
	if parent.meta == nil || !parent.meta.Partitioning.isParent() {
		return nil, fmt.Errorf("vibedb: table %q is not a partitioned table", spec.Parent)
	}
	if err := checkCatalogTableCount(len(d.tables) + 1); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TABLE %q: %w", childName, err)
	}
	pm := parent.meta.Partitioning
	var desc childPartitionMeta
	var newChildren []childPartitionMeta
	var err error
	if spec.Default {
		if pm.DefaultChild != "" {
			return nil, fmt.Errorf("vibedb: partitioned table %q already has default partition %q", spec.Parent, pm.DefaultChild)
		}
		desc = childPartitionMeta{Name: childName}
	} else {
		desc, err = buildChildPartitionMeta(childName, pm.KeyType, spec)
		if err != nil {
			return nil, err
		}
		newChildren, _, err = insertChildSorted(pm.Children, desc)
		if err != nil {
			return nil, err
		}
	}
	columnar := parent.meta.Columnar
	if ct.AccessMethod != "" {
		switch ct.AccessMethod {
		case "columnar":
			columnar = true
		case "row", "heap", "document":
			columnar = false
		default:
			return nil, fmt.Errorf("vibedb: unsupported table access method %q", ct.AccessMethod)
		}
	}
	child, childMeta, err := d.buildChildTableLocked(childName, spec.Parent, parent, desc, spec.Default, columnar)
	if err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	oldChildren := pm.Children
	oldDefault := pm.DefaultChild
	if spec.Default {
		pm.DefaultChild = childName
	} else {
		pm.Children = newChildren
	}
	d.catalog.Tables[childName] = childMeta
	d.tables[childName] = child
	if published, perr := d.persistCatalogJobLocked(jobID); perr != nil {
		if !published {
			pm.Children = oldChildren
			pm.DefaultChild = oldDefault
			delete(d.catalog.Tables, childName)
			delete(d.tables, childName)
		} else {
			d.advanceLayoutEpochLocked()
		}
		return nil, perr
	}
	d.advanceLayoutEpochLocked()
	return result{}, nil
}

func (d *database) buildChildTableLocked(
	childName, parentName string,
	parent *table,
	desc childPartitionMeta,
	isDefault bool,
	columnar bool,
) (*table, *tableMeta, error) {
	storage, err := d.newStorageIdentityLocked()
	if err != nil {
		return nil, nil, err
	}
	childMeta := cloneTableMeta(parent.meta)
	childMeta.Storage = storage
	childMeta.Columnar = columnar
	childMeta.Materialized = false
	childMeta.SealedRecoveryJournalBytes = 0
	childMeta.Stats = nil
	// Scope any inherited index names to the child table to avoid collisions.
	if len(childMeta.Indexes) != 0 {
		for i := range childMeta.Indexes {
			childMeta.Indexes[i].Name = childName + "_" + childMeta.Indexes[i].Name
		}
	}
	childPart := &tablePartitionMeta{
		KeyColumn: parent.meta.Partitioning.KeyColumn,
		KeyType:   parent.meta.Partitioning.KeyType,
		Parent:    parentName,
	}
	if !isDefault {
		childPart.Children = []childPartitionMeta{desc}
	}
	childMeta.Partitioning = childPart
	var primaries []vibejson.CompiledPointer
	if len(parent.primaries) > 1 {
		primaries = slices.Clone(parent.primaries)
	}
	child := &table{
		meta:      childMeta,
		schema:    parent.schema,
		primary:   parent.primary,
		primaries: primaries,
		schemaRev: d.nextTableSchemaRevLocked(),
	}
	if err := child.initColumnarLayout(); err != nil {
		return nil, nil, err
	}
	if err := durable.ValidateOptions(durableOptions(child)); err != nil {
		return nil, nil, fmt.Errorf("vibedb: partition %q cannot be represented durably: %w", childName, err)
	}
	return child, childMeta, nil
}

// ensureAutoPartitionChildrenLocked creates any missing aligned bucket children
// in one atomic catalog persist when IntervalNS > 0. Caller holds d.mu.
func (d *database) ensureAutoPartitionChildrenLocked(
	ctx context.Context,
	parentName string,
	parent *table,
	bucketStarts []int64,
) error {
	if len(bucketStarts) == 0 {
		return nil
	}
	pm := parent.meta.Partitioning
	if pm.IntervalNS <= 0 {
		return errors.New("vibedb: no partition matches row key")
	}
	type pendingChild struct {
		name string
		tbl  *table
		meta *tableMeta
	}
	oldChildren := pm.Children
	working := slices.Clone(pm.Children)
	var created []pendingChild
	isTemp := isTemporalPartitionType(pm.KeyType)
	for _, start := range bucketStarts {
		end := start + pm.IntervalNS
		childName := autoChildTableName(parentName, start)
		if _, exists := d.tables[childName]; exists {
			return fmt.Errorf("%w: auto partition %q already exists", ErrTableExists, childName)
		}
		if err := checkCatalogTableCount(len(d.tables) + len(created) + 1); err != nil {
			return err
		}
		loStr := strconv.FormatInt(start, 10)
		hiStr := strconv.FormatInt(end, 10)
		if isTemp {
			loStr = time.Unix(0, start).UTC().Format(time.RFC3339Nano)
			hiStr = time.Unix(0, end).UTC().Format(time.RFC3339Nano)
		}
		desc := childPartitionMeta{
			Name:      childName,
			Lower:     loStr,
			Upper:     hiStr,
			HasLower:  true,
			HasUpper:  true,
			LowerNum:  start,
			UpperNum:  end,
			IsNumeric: true,
		}
		var err error
		working, _, err = insertChildSorted(working, desc)
		if err != nil {
			return err
		}
		child, childMeta, err := d.buildChildTableLocked(childName, parentName, parent, desc, false, parent.meta.Columnar)
		if err != nil {
			return err
		}
		created = append(created, pendingChild{name: childName, tbl: child, meta: childMeta})
	}
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	pm.Children = working
	for _, pc := range created {
		d.catalog.Tables[pc.name] = pc.meta
		d.tables[pc.name] = pc.tbl
	}
	if published, err := d.persistCatalogLocked(); err != nil {
		if !published {
			pm.Children = oldChildren
			for _, pc := range created {
				delete(d.catalog.Tables, pc.name)
				delete(d.tables, pc.name)
			}
		} else {
			d.advanceLayoutEpochLocked()
		}
		return err
	}
	d.advanceLayoutEpochLocked()
	return nil
}

func (d *database) attachPartitionLocked(ctx context.Context, alt *sqlast.AlterTableStmt) error {
	parentName := alt.Table
	childName := alt.PartitionChild
	parent, ok := d.tables[parentName]
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, parentName)
	}
	if parent.meta == nil || !parent.meta.Partitioning.isParent() {
		return fmt.Errorf("vibedb: table %q is not a partitioned table", parentName)
	}
	child, ok := d.tables[childName]
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, childName)
	}
	if child.meta == nil || child.meta.Partitioning.isChild() {
		return fmt.Errorf("vibedb: table %q is already a partition of %q", childName, child.meta.Partitioning.Parent)
	}
	if child.meta.Partitioning.isParent() {
		return fmt.Errorf("vibedb: cannot attach partitioned table %q as a child partition", childName)
	}
	if child.meta.PrimaryKey != parent.meta.PrimaryKey || !slices.Equal(child.meta.PrimaryKeys, parent.meta.PrimaryKeys) {
		return fmt.Errorf("vibedb: partition %q primary key does not match parent %q", childName, parentName)
	}
	pm := parent.meta.Partitioning
	spec := alt.PartitionBound
	var desc childPartitionMeta
	var newChildren []childPartitionMeta
	var err error
	if spec.Default {
		if pm.DefaultChild != "" {
			return fmt.Errorf("vibedb: partitioned table %q already has default partition %q", parentName, pm.DefaultChild)
		}
		desc = childPartitionMeta{Name: childName}
	} else {
		desc, err = buildChildPartitionMeta(childName, pm.KeyType, spec)
		if err != nil {
			return err
		}
		newChildren, _, err = insertChildSorted(pm.Children, desc)
		if err != nil {
			return err
		}
	}
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	oldChildren := pm.Children
	oldDefault := pm.DefaultChild
	oldChildPart := child.meta.Partitioning
	if spec.Default {
		pm.DefaultChild = childName
	} else {
		pm.Children = newChildren
	}
	newChildPart := &tablePartitionMeta{
		KeyColumn: pm.KeyColumn,
		KeyType:   pm.KeyType,
		Parent:    parentName,
	}
	if !spec.Default {
		newChildPart.Children = []childPartitionMeta{desc}
	}
	child.meta.Partitioning = newChildPart
	if published, perr := d.persistCatalogLocked(); perr != nil {
		if !published {
			pm.Children = oldChildren
			pm.DefaultChild = oldDefault
			child.meta.Partitioning = oldChildPart
		} else {
			d.advanceLayoutEpochLocked()
		}
		return perr
	}
	d.advanceLayoutEpochLocked()
	return nil
}

func (d *database) detachPartitionLocked(ctx context.Context, alt *sqlast.AlterTableStmt) error {
	parentName := alt.Table
	childName := alt.PartitionChild
	parent, ok := d.tables[parentName]
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, parentName)
	}
	if parent.meta == nil || !parent.meta.Partitioning.isParent() {
		return fmt.Errorf("vibedb: table %q is not a partitioned table", parentName)
	}
	pm := parent.meta.Partitioning
	oldChildren := pm.Children
	oldDefault := pm.DefaultChild
	found := false
	if pm.DefaultChild == childName {
		pm.DefaultChild = ""
		found = true
	} else {
		for i := range pm.Children {
			if pm.Children[i].Name == childName {
				pm.Children = append(slices.Clone(pm.Children[:i]), pm.Children[i+1:]...)
				found = true
				break
			}
		}
	}
	if !found {
		return fmt.Errorf("vibedb: %q is not a partition of %q", childName, parentName)
	}
	child := d.tables[childName]
	var oldChildPart *tablePartitionMeta
	if child != nil && child.meta != nil {
		oldChildPart = child.meta.Partitioning
		child.meta.Partitioning = nil
	}
	if err := contextCheckpoint(ctx); err != nil {
		pm.Children = oldChildren
		pm.DefaultChild = oldDefault
		if child != nil && child.meta != nil {
			child.meta.Partitioning = oldChildPart
		}
		return err
	}
	if published, perr := d.persistCatalogLocked(); perr != nil {
		if !published {
			pm.Children = oldChildren
			pm.DefaultChild = oldDefault
			if child != nil && child.meta != nil {
				child.meta.Partitioning = oldChildPart
			}
		} else {
			d.advanceLayoutEpochLocked()
		}
		return perr
	}
	d.advanceLayoutEpochLocked()
	return nil
}

// expirePartitionsLocked atomically detaches all child partitions whose upper
// bound is <= cutoff and unlinks their storage files in batched O(1) catalog
// commits without row-level delete write amplification.
func (d *database) expirePartitionsLocked(ctx context.Context, alt *sqlast.AlterTableStmt) (int64, error) {
	parentName := alt.Table
	parent, ok := d.tables[parentName]
	if !ok {
		if alt.IfExists {
			return 0, nil
		}
		return 0, fmt.Errorf("%w: %q", ErrTableNotFound, parentName)
	}
	if parent.meta == nil || !parent.meta.Partitioning.isParent() {
		return 0, fmt.Errorf("vibedb: table %q is not a partitioned table", parentName)
	}
	pm := parent.meta.Partitioning
	cutoffNum, cutoffStr, cutoffIsNum, err := parsePartitionCutoff(alt.ExpireBefore, pm)
	if err != nil {
		return 0, err
	}
	// Collect expired child descriptors (upper_bound <= cutoff).
	var expired []string
	var kept []childPartitionMeta
	for i := range pm.Children {
		ch := &pm.Children[i]
		if ch.HasUpper && comparePartitionKey(ch.UpperNum, ch.Upper, cutoffNum, cutoffStr, ch.IsNumeric && cutoffIsNum) <= 0 {
			expired = append(expired, ch.Name)
		} else {
			kept = append(kept, *ch)
		}
	}
	if len(expired) == 0 {
		return 0, nil
	}
	var totalDropped int64
	for len(expired) > 0 {
		avail := maxRetiredTables - len(d.retired)
		if avail <= 0 {
			if err := d.settleDroppedTablesLocked(); err != nil {
				return totalDropped, err
			}
			avail = maxRetiredTables - len(d.retired)
			if avail <= 0 {
				return totalDropped, fmt.Errorf("%w: retirement queue full during EXPIRE PARTITIONS", ErrTooManyRetiredTables)
			}
		}
		batchSize := len(expired)
		if batchSize > avail {
			batchSize = avail
		}
		batch := expired[:batchSize]
		expired = expired[batchSize:]
		dropped, err := d.dropPartitionBatchLocked(ctx, parentName, pm, batch)
		totalDropped += dropped
		if err != nil {
			return totalDropped, err
		}
	}
	_ = kept
	return totalDropped, nil
}

func (d *database) dropPartitionBatchLocked(
	ctx context.Context,
	parentName string,
	pm *tablePartitionMeta,
	batch []string,
) (int64, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return 0, err
	}
	type savedPartitionEntry struct {
		name string
		meta *tableMeta
		tbl  *table
	}
	var batchSet bytemap.Set
	batchSet.Reserve(len(batch))
	for _, name := range batch {
		batchSet.AddString(name)
	}
	oldChildren := pm.Children
	oldDefault := pm.DefaultChild
	newChildren := make([]childPartitionMeta, 0, len(pm.Children))
	for _, ch := range pm.Children {
		if batchSet.HasString(ch.Name) {
			continue
		}
		newChildren = append(newChildren, ch)
	}
	if batchSet.HasString(pm.DefaultChild) {
		pm.DefaultChild = ""
	}
	pm.Children = newChildren

	saved := make([]savedPartitionEntry, 0, len(batch))
	var detached []*durable.Table
	previousPending := d.catalogWritePending
	retiredBefore := len(d.retired)

	for _, name := range batch {
		t, exists := d.tables[name]
		if !exists {
			continue
		}
		meta := d.catalog.Tables[name]
		storagePath := d.tablePathForMeta(meta)
		if t.collection != nil {
			if d.txnLog == nil {
				for _, dt := range detached {
					if aerr := d.txnLog.AdoptTable(dt); aerr != nil {
						d.retainTxnReattachLocked(dt)
					}
				}
				pm.Children = oldChildren
				pm.DefaultChild = oldDefault
				return 0, errors.New("vibedb: database transaction log is not open")
			}
			if err := d.txnLog.DetachTable(t.collection); err != nil {
				for _, dt := range detached {
					if aerr := d.txnLog.AdoptTable(dt); aerr != nil {
						d.retainTxnReattachLocked(dt)
					}
				}
				pm.Children = oldChildren
				pm.DefaultChild = oldDefault
				return 0, fmt.Errorf("vibedb: detach expired partition %q: %w", name, err)
			}
			detached = append(detached, t.collection)
		}
		saved = append(saved, savedPartitionEntry{name: name, meta: meta, tbl: t})
		delete(d.catalog.Tables, name)
		delete(d.tables, name)
		if t.collection != nil || t.file != nil {
			d.retired = append(d.retired, retiredTable{
				name: name, path: storagePath,
				journal: durable.RecoveryJournalPath(storagePath),
				file:    t.file, collection: t.collection,
			})
		}
	}

	published, err := d.persistCatalogLocked()
	if err != nil {
		if !published {
			pm.Children = oldChildren
			pm.DefaultChild = oldDefault
			for _, sv := range saved {
				d.catalog.Tables[sv.name] = sv.meta
				d.tables[sv.name] = sv.tbl
			}
			d.retired = d.retired[:retiredBefore]
			d.catalogWritePending = previousPending
			for _, dt := range detached {
				if aerr := d.txnLog.AdoptTable(dt); aerr != nil {
					d.retainTxnReattachLocked(dt)
					err = errors.Join(err, aerr)
				}
			}
		} else {
			d.advanceLayoutEpochLocked()
		}
		return 0, err
	}
	for _, sv := range saved {
		d.hnswOnDropTableLocked(sv.name)
		d.sidecarsOnDropTableLocked(sv.name)
	}
	d.advanceLayoutEpochLocked()
	if err := d.settleDroppedTablesLocked(); err != nil {
		return int64(len(saved)), err
	}
	_ = parentName
	return int64(len(saved)), nil
}

// sealTableStorage is the synchronous ALTER TABLE ... SEAL hook.
// Non-columnar and empty tables succeed as a no-op; columnar wide-block
// sealing wires into this single entry point.
func (d *database) sealTableStorage(ctx context.Context, name string, t *table) error {
	return d.sealTableStorageWithMeta(ctx, name, t, nil, nil)
}

func (d *database) sealTableStorageWithMeta(
	ctx context.Context,
	name string,
	t *table,
	parentClusterBy []string,
	parentSkipColumns []string,
) error {
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	if t == nil || t.meta == nil {
		return fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	if t.meta.Partitioning.isParent() {
		pm := t.meta.Partitioning
		for i := range pm.Children {
			chName := pm.Children[i].Name
			if ch := d.tables[chName]; ch != nil {
				if err := d.sealTableStorageWithMeta(ctx, chName, ch, pm.ClusterBy, pm.SkipColumns); err != nil {
					return err
				}
			}
		}
		if pm.DefaultChild != "" {
			if ch := d.tables[pm.DefaultChild]; ch != nil {
				if err := d.sealTableStorageWithMeta(ctx, pm.DefaultChild, ch, pm.ClusterBy, pm.SkipColumns); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if t.collection == nil || !t.isColumnar() {
		return nil
	}
	clusterByNames := parentClusterBy
	skipColNames := parentSkipColumns
	if pm := t.meta.Partitioning; pm != nil {
		if len(clusterByNames) == 0 {
			clusterByNames = pm.ClusterBy
		}
		if len(skipColNames) == 0 {
			skipColNames = pm.SkipColumns
		}
		if pm.isChild() && (len(clusterByNames) == 0 || len(skipColNames) == 0) {
			if parent := d.tables[pm.Parent]; parent != nil && parent.meta != nil && parent.meta.Partitioning != nil {
				if len(clusterByNames) == 0 {
					clusterByNames = parent.meta.Partitioning.ClusterBy
				}
				if len(skipColNames) == 0 {
					skipColNames = parent.meta.Partitioning.SkipColumns
				}
			}
		}
	}
	var clusterByCols []int
	var skipTextCols []int
	for _, colName := range clusterByNames {
		if idx := findColumnarColIndex(t.columnarCols, colName); idx >= 0 {
			clusterByCols = append(clusterByCols, idx)
		}
	}
	for _, colName := range skipColNames {
		if idx := findColumnarColIndex(t.columnarCols, colName); idx >= 0 {
			if t.columnarCols[idx].Type == columnbatch.TypeBytes {
				skipTextCols = append(skipTextCols, idx)
			}
		}
	}
	if len(skipTextCols) == 0 {
		for i := range t.columnarCols {
			if t.columnarCols[i].Type == columnbatch.TypeBytes {
				skipTextCols = append(skipTextCols, i)
			}
		}
	}
	_, err := t.collection.SealWideColumnar(clusterByCols, skipTextCols)
	return err
}

func findColumnarColIndex(cols []columnbatch.ColSpec, name string) int {
	clean := strings.TrimPrefix(name, "/")
	for i := range cols {
		if cols[i].Name == clean {
			return i
		}
	}
	return -1
}

// --- Write Routing ----------------------------------------------------------

func findInsertColumnIndex(cols []*sqlast.PathExpr, keyPtr string) int {
	for i, c := range cols {
		if pathMatchesPointer(c, keyPtr) {
			return i
		}
	}
	return -1
}

func resolveInsertRowPartitionKey(
	tree *sqlast.InsertStmt,
	row []sqlast.Operand,
	parentMeta *tableMeta,
	args []any,
) (keyNum int64, keyStr string, isNum bool, err error) {
	pm := parentMeta.Partitioning
	colIdx := -1
	if len(tree.Columns) > 0 {
		colIdx = findInsertColumnIndex(tree.Columns, pm.KeyColumn)
	} else if parentMeta.Schema != nil {
		for i := range parentMeta.Schema.Fields {
			if parentMeta.Schema.Fields[i].Path == pm.KeyColumn {
				colIdx = i
				break
			}
		}
	}
	if colIdx < 0 || colIdx >= len(row) {
		return 0, "", false, fmt.Errorf("vibedb: INSERT into partitioned table missing partition key column %q", strings.TrimPrefix(pm.KeyColumn, "/"))
	}
	op := row[colIdx]
	switch op.Kind {
	case sqlast.OperandNumber:
		keyNum, keyStr, isNum, err = parsePartitionBoundKey(pm.KeyType, op.Text, true)
		return keyNum, keyStr, isNum, err
	case sqlast.OperandString:
		keyNum, keyStr, isNum, err = parsePartitionBoundKey(pm.KeyType, op.Text, false)
		return keyNum, keyStr, isNum, err
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) || args[op.Ordinal] == nil {
			return 0, "", false, fmt.Errorf("vibedb: partition key column %q cannot be NULL", strings.TrimPrefix(pm.KeyColumn, "/"))
		}
		pt, ok := anyToPartitionPoint(args[op.Ordinal], pm.KeyType)
		if !ok {
			return 0, "", false, fmt.Errorf("vibedb: invalid partition key parameter value %T", args[op.Ordinal])
		}
		return pt.num, pt.str, pt.isNum, nil
	case sqlast.OperandNull:
		return 0, "", false, fmt.Errorf("vibedb: partition key column %q cannot be NULL", strings.TrimPrefix(pm.KeyColumn, "/"))
	default:
		return 0, "", false, fmt.Errorf("vibedb: unsupported partition key expression in INSERT")
	}
}

func (c *conn) validateChildPartitionInsertLocked(
	tree *sqlast.InsertStmt,
	args []any,
	child *table,
) error {
	pm := child.meta.Partitioning
	if pm == nil || !pm.isChild() {
		return nil
	}
	parent := c.db.tables[pm.Parent]
	isDefault := len(pm.Children) == 0
	for r := range tree.Rows {
		kNum, kStr, kIsNum, err := resolveInsertRowPartitionKey(tree, tree.Rows[r].Values, child.meta, args)
		if err != nil {
			return err
		}
		if isDefault {
			if parent != nil && parent.meta.Partitioning != nil {
				if existing, ok := findRangePartitionForKey(parent.meta.Partitioning.Children, kNum, kStr, kIsNum); ok {
					return fmt.Errorf("vibedb: row for default partition violates bound of existing partition %q", existing)
				}
			}
		} else {
			if !childContainsKey(pm.Children[0], kNum, kStr, kIsNum) {
				return fmt.Errorf("vibedb: new row violates partition constraint for partition %q", pm.Children[0].Name)
			}
		}
	}
	return nil
}

func prepareChildInsertDML(base *query.DMLStatement, childName string, rows []sqlast.InsertRow) (*query.DMLStatement, error) {
	origTree := base.Tree()
	childInsert := *origTree.Insert
	childInsert.Table = childName
	childInsert.Rows = rows
	childTree := *origTree
	childTree.Insert = &childInsert
	var scratch query.DMLScratch
	return scratch.Prepare("", &childTree, nil)
}

func (c *conn) insertPartitionedLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	parent *table,
	source *insertSelectPlan,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	parentName := statement.Table()
	pm := parent.meta.Partitioning
	tree := statement.Tree().Insert
	if source != nil {
		return nil, errors.New("vibedb: INSERT ... SELECT into partitioned table is not supported yet")
	}
	if len(tree.Rows) == 0 {
		return result{affected: 0}, nil
	}

	type insertPartitionGroup struct {
		name string
		rows []sqlast.InsertRow
	}
	var groupIdx bytemap.Table[uint32]
	var groups []insertPartitionGroup
	var missingBuckets []int64
	var missingSeen bytemap.Set
	var bucketKey [8]byte

	for r := range tree.Rows {
		kNum, kStr, kIsNum, err := resolveInsertRowPartitionKey(tree, tree.Rows[r].Values, parent.meta, args)
		if err != nil {
			return nil, err
		}
		childName, _, found := findPartitionForKey(pm, kNum, kStr, kIsNum)
		if !found {
			if pm.IntervalNS <= 0 || !kIsNum {
				return nil, fmt.Errorf("vibedb: no partition of relation %q found for row key %q", parentName, kStr)
			}
			bStart, _, ok := alignedBucket(kNum, pm.IntervalNS)
			if !ok {
				return nil, fmt.Errorf("vibedb: partition bucket overflow for key %d", kNum)
			}
			childName = autoChildTableName(parentName, bStart)
			binary.LittleEndian.PutUint64(bucketKey[:], uint64(bStart))
			if missingSeen.Add(bucketKey[:]) {
				missingBuckets = append(missingBuckets, bStart)
			}
		}
		idx, exists := groupIdx.GetString(childName)
		if !exists {
			idx = uint32(len(groups))
			groupIdx.PutString(childName, idx)
			groups = append(groups, insertPartitionGroup{name: childName})
		}
		groups[idx].rows = append(groups[idx].rows, tree.Rows[r])
	}

	if len(missingBuckets) > 0 {
		if err := c.db.ensureAutoPartitionChildrenLocked(ctx, parentName, parent, missingBuckets); err != nil {
			return nil, err
		}
	}

	var totalAffected int64
	for i := range groups {
		childName := groups[i].name
		child := c.db.tables[childName]
		if child == nil {
			return nil, fmt.Errorf("%w: partition %q", ErrTableNotFound, childName)
		}
		childDML, err := prepareChildInsertDML(statement, childName, groups[i].rows)
		if err != nil {
			return nil, err
		}
		res, err := c.insertLocked(ctx, childDML, args, child, nil, returning, returned)
		if err != nil {
			return nil, err
		}
		if res != nil {
			n, _ := res.RowsAffected()
			totalAffected += n
		}
	}
	return result{affected: totalAffected}, nil
}

func (c *conn) changePartitionedRowsLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	parent *table,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	pm := parent.meta.Partitioning
	origTree := statement.Tree()
	var where *sqlast.Expr
	if origTree.Kind == sqlast.KindUpdate && origTree.Update != nil && origTree.Update.Filter != nil {
		where = origTree.Update.Filter.Where
	} else if origTree.Kind == sqlast.KindDelete && origTree.Delete != nil && origTree.Delete.Filter != nil {
		where = origTree.Delete.Filter.Where
	}
	rng := extractPartitionRange(where, pm.KeyColumn, pm.KeyType, args)
	matched, _, _ := prunePartitions(pm, rng)
	var totalAffected int64
	for _, childName := range matched {
		child := c.db.tables[childName]
		if child == nil || child.collection == nil {
			continue
		}
		childTree := *origTree
		if origTree.Kind == sqlast.KindUpdate {
			u := *origTree.Update
			u.Table = childName
			if u.Filter != nil && len(u.Filter.From) > 0 {
				f := *u.Filter
				from := slices.Clone(f.From)
				from[0].Name = childName
				f.From = from
				u.Filter = &f
			}
			childTree.Update = &u
		} else {
			del := *origTree.Delete
			del.Table = childName
			if del.Filter != nil && len(del.Filter.From) > 0 {
				f := *del.Filter
				from := slices.Clone(f.From)
				from[0].Name = childName
				f.From = from
				del.Filter = &f
			}
			childTree.Delete = &del
		}
		var scratch query.DMLScratch
		childDML, err := scratch.Prepare("", &childTree, nil)
		if err != nil {
			return nil, err
		}
		res, err := c.changeRowsLocked(ctx, childDML, args, child, returning, returned)
		if err != nil {
			return nil, err
		}
		if res != nil {
			n, _ := res.RowsAffected()
			totalAffected += n
		}
	}
	return result{affected: totalAffected}, nil
}

// --- Query Pruning & Multi-Partition Execution ------------------------------

// partitionOverlay presents snapshots[0:] as an append-only overlay over a
// separate base snapshot so query.FromFileOverlay executes the full query plan
// (WHERE, COUNT(*), GROUP BY, ORDER BY, LIMIT, OFFSET) across multiple pruned
// partitions without touching query/.
type partitionOverlay struct {
	tables   []*table
	snaps    []*durable.Snapshot
	maxKey   int
	lenDelta int64
}

func (o *partitionOverlay) Lookup(_ []byte) ([]byte, bool, bool) {
	return nil, false, false
}

func (o *partitionOverlay) RangePresent(visit func(key, value []byte) error) error {
	for i := range o.snaps {
		if err := rangeTableSnapshotRaw(o.tables[i], o.snaps[i], o.maxKey, visit); err != nil {
			return err
		}
	}
	return nil
}

func (o *partitionOverlay) LenDelta() int64 {
	return o.lenDelta
}

func (s *stmt) queryPartitionedRows(ctx context.Context, parent *table, args []any) (*rows, error) {
	pm := parent.meta.Partitioning
	var where *sqlast.Expr
	if s.tree != nil && s.tree.Select != nil {
		where = s.tree.Select.Where
	}
	rng := extractPartitionRange(where, pm.KeyColumn, pm.KeyType, args)
	matched, _, _ := prunePartitions(pm, rng)

	type pinnedChild struct {
		tbl  *table
		snap *durable.Snapshot
	}
	pinned := make([]pinnedChild, 0, len(matched))
	releaseAll := func() {
		for i := range pinned {
			_ = pinned[i].snap.Close()
		}
	}
	hasColumnar := false
	for _, childName := range matched {
		ch := s.conn.db.tables[childName]
		if ch == nil || ch.collection == nil {
			continue
		}
		snap, err := ch.collection.Snapshot()
		if err != nil {
			s.conn.db.mu.RUnlock()
			releaseAll()
			return nil, err
		}
		if ch.isColumnar() {
			hasColumnar = true
		}
		pinned = append(pinned, pinnedChild{tbl: ch, snap: snap})
	}
	s.conn.db.mu.RUnlock()
	defer releaseAll()

	if len(pinned) == 0 {
		cursor, err := s.query.RunInto(&s.conn.exec, query.FromSnapshot(store.Snapshot{}), args)
		if err != nil {
			return nil, err
		}
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, cursor, nil), nil
	}

	var source query.Source
	if len(pinned) == 1 {
		if pinned[0].tbl.isColumnar() {
			source = query.FromFileColumnar(pinned[0].snap, pinned[0].tbl.columnarSchema)
		} else {
			source = query.FromFile(pinned[0].snap)
		}
	} else if !hasColumnar {
		ovTables := make([]*table, len(pinned)-1)
		ovSnaps := make([]*durable.Snapshot, len(pinned)-1)
		var delta int64
		for i := 1; i < len(pinned); i++ {
			ovTables[i-1] = pinned[i].tbl
			ovSnaps[i-1] = pinned[i].snap
			delta += int64(pinned[i].snap.Len())
		}
		limits, lerr := tableMutationLimits(pinned[0].tbl)
		maxKey := 4096
		if lerr == nil && limits.MaxKeyBytes > 0 {
			maxKey = limits.MaxKeyBytes
		}
		overlay := &partitionOverlay{
			tables:   ovTables,
			snaps:    ovSnaps,
			maxKey:   maxKey,
			lenDelta: delta,
		}
		holder := query.NewFileOverlaySource(overlay)
		source = query.FromFileOverlay(pinned[0].snap, &holder)
	} else {
		allColumnar := true
		for i := range pinned {
			if !pinned[i].tbl.isColumnar() {
				allColumnar = false
				break
			}
		}
		if allColumnar {
			snaps := make([]*durable.Snapshot, len(pinned))
			for i := range pinned {
				snaps[i] = pinned[i].snap
			}
			source = query.FromMultiFileColumnar(snaps, pinned[0].tbl.columnarSchema)
		} else {
			// Mixed row + columnar partitions (e.g., manual ATTACH PARTITION):
			// use the first row partition as the FromFileOverlay base without
			// allocating any transient store.Table.
			baseIdx := 0
			for i := range pinned {
				if !pinned[i].tbl.isColumnar() {
					baseIdx = i
					break
				}
			}
			ovTables := make([]*table, 0, len(pinned)-1)
			ovSnaps := make([]*durable.Snapshot, 0, len(pinned)-1)
			var delta int64
			for i := range pinned {
				if i == baseIdx {
					continue
				}
				ovTables = append(ovTables, pinned[i].tbl)
				ovSnaps = append(ovSnaps, pinned[i].snap)
				delta += int64(pinned[i].snap.Len())
			}
			limits, lerr := tableMutationLimits(pinned[baseIdx].tbl)
			maxKey := 4096
			if lerr == nil && limits.MaxKeyBytes > 0 {
				maxKey = limits.MaxKeyBytes
			}
			overlay := &partitionOverlay{
				tables:   ovTables,
				snaps:    ovSnaps,
				maxKey:   maxKey,
				lenDelta: delta,
			}
			holder := query.NewFileOverlaySource(overlay)
			source = query.FromFileOverlay(pinned[baseIdx].snap, &holder)
		}
	}

	cursor, err := s.query.RunInto(&s.conn.exec, source, args)
	if err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	s.conn.open = true
	return s.conn.resetRows(s, cursor, nil), nil
}

func (s *stmt) explainPartitionPruning(ctx context.Context, args []any) (string, error) {
	if s.conn.db == nil || s.query == nil {
		return "", nil
	}
	collection := s.query.Table()
	if collection == "" {
		return "", nil
	}
	if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
		return "", err
	}
	t := s.conn.db.tables[collection]
	if t == nil || t.meta == nil || !t.meta.Partitioning.isParent() {
		s.conn.db.mu.RUnlock()
		return "", nil
	}
	pm := t.meta.Partitioning
	var where *sqlast.Expr
	if s.tree != nil && s.tree.Select != nil {
		where = s.tree.Select.Where
	}
	rng := extractPartitionRange(where, pm.KeyColumn, pm.KeyType, args)
	matched, pruned, total := prunePartitions(pm, rng)
	s.conn.db.mu.RUnlock()
	return fmt.Sprintf("\n  Partitions Pruned: %d/%d (scanned: %d)", pruned, total, len(matched)), nil
}

// detachDroppedChildFromParentLocked removes a child partition descriptor from
// its parent tableMeta during DROP TABLE <child>. Caller holds d.mu.
func (d *database) detachDroppedChildFromParentLocked(childName string, childMeta *tableMeta) (restore func()) {
	if childMeta == nil || !childMeta.Partitioning.isChild() {
		return nil
	}
	parent := d.tables[childMeta.Partitioning.Parent]
	if parent == nil || parent.meta == nil || parent.meta.Partitioning == nil {
		return nil
	}
	pm := parent.meta.Partitioning
	oldChildren := pm.Children
	oldDefault := pm.DefaultChild
	if pm.DefaultChild == childName {
		pm.DefaultChild = ""
	} else {
		for i := range pm.Children {
			if pm.Children[i].Name == childName {
				pm.Children = append(slices.Clone(pm.Children[:i]), pm.Children[i+1:]...)
				break
			}
		}
	}
	return func() {
		pm.Children = oldChildren
		pm.DefaultChild = oldDefault
	}
}

// --- Zero-Decompression Columnar Equi-JOIN Pushdown & Partitioned JOIN Fallback ---

func extractPartitionRangeForSource(where *sqlast.Expr, srcIdx int, keyPtr, keyType string, args []any) partitionRange {
	var rng partitionRange
	if where == nil || keyPtr == "" {
		return rng
	}
	var walk func(expr *sqlast.Expr)
	walk = func(expr *sqlast.Expr) {
		if expr == nil || rng.empty {
			return
		}
		if expr.Kind == sqlast.ExprAnd {
			for _, kid := range expr.Kids {
				walk(kid)
			}
			return
		}
		if expr.Negated || expr.RightPath != nil || expr.Subquery != nil || expr.Path == nil {
			return
		}
		if expr.Path.Source != srcIdx || !pathMatchesPointer(expr.Path, keyPtr) {
			return
		}
		switch expr.Kind {
		case sqlast.ExprCompare:
			pt, ok := operandToPartitionPoint(expr.Value, keyType, args)
			if !ok {
				return
			}
			switch expr.Op {
			case sqlast.OpEq:
				rng.applyLower(pt.num, pt.str, pt.isNum, false)
				rng.applyUpper(pt.num, pt.str, pt.isNum, false)
				rng.applyPoints([]partitionPoint{pt})
			case sqlast.OpLt:
				rng.applyUpper(pt.num, pt.str, pt.isNum, true)
			case sqlast.OpLe:
				rng.applyUpper(pt.num, pt.str, pt.isNum, false)
			case sqlast.OpGt:
				rng.applyLower(pt.num, pt.str, pt.isNum, true)
			case sqlast.OpGe:
				rng.applyLower(pt.num, pt.str, pt.isNum, false)
			}
		case sqlast.ExprBetween:
			if len(expr.List) != 2 {
				return
			}
			lo, okLo := operandToPartitionPoint(expr.List[0], keyType, args)
			hi, okHi := operandToPartitionPoint(expr.List[1], keyType, args)
			if okLo {
				rng.applyLower(lo.num, lo.str, lo.isNum, false)
			}
			if okHi {
				rng.applyUpper(hi.num, hi.str, hi.isNum, false)
			}
		case sqlast.ExprIn:
			if len(expr.List) == 0 {
				rng.empty = true
				return
			}
			pts := make([]partitionPoint, 0, len(expr.List))
			for _, item := range expr.List {
				pt, ok := operandToPartitionPoint(item, keyType, args)
				if !ok {
					return
				}
				pts = append(pts, pt)
			}
			rng.applyPoints(pts)
		}
	}
	walk(where)
	return rng
}

func resolveTopLevelColumnIndex(t *table, p *sqlast.PathExpr) (int, bool) {
	if t == nil || p == nil || len(p.Segments) != 1 || p.Segments[0].IsIndex {
		return -1, false
	}
	idx := findColumnarColIndex(t.columnarCols, p.Segments[0].Key)
	return idx, idx >= 0
}

func parseOperandInt64(op sqlast.Operand, args []any) (int64, bool) {
	switch op.Kind {
	case sqlast.OperandNumber:
		v, err := strconv.ParseInt(strings.TrimSpace(op.Text), 10, 64)
		return v, err == nil
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) || args[op.Ordinal] == nil {
			return 0, false
		}
		switch v := args[op.Ordinal].(type) {
		case int64:
			return v, true
		case *int64:
			if v == nil {
				return 0, false
			}
			return *v, true
		case int:
			return int64(v), true
		case *int:
			if v == nil {
				return 0, false
			}
			return int64(*v), true
		case int32:
			return int64(v), true
		case *int32:
			if v == nil {
				return 0, false
			}
			return int64(*v), true
		case uint32:
			return int64(v), true
		case *uint32:
			if v == nil {
				return 0, false
			}
			return int64(*v), true
		case query.Number:
			n, err := strconv.ParseInt(strings.TrimSpace(string(v)), 10, 64)
			return n, err == nil
		case *query.Number:
			if v == nil {
				return 0, false
			}
			n, err := strconv.ParseInt(strings.TrimSpace(string(*v)), 10, 64)
			return n, err == nil
		}
	}
	return 0, false
}

func parseOperandFloat64(op sqlast.Operand, args []any) (float64, bool) {
	switch op.Kind {
	case sqlast.OperandNumber:
		f, err := strconv.ParseFloat(strings.TrimSpace(op.Text), 64)
		if err != nil || math.IsNaN(f) {
			return 0, false
		}
		return f, true
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) || args[op.Ordinal] == nil {
			return 0, false
		}
		switch v := args[op.Ordinal].(type) {
		case float64:
			if math.IsNaN(v) {
				return 0, false
			}
			return v, true
		case *float64:
			if v == nil || math.IsNaN(*v) {
				return 0, false
			}
			return *v, true
		case float32:
			f := float64(v)
			if math.IsNaN(f) {
				return 0, false
			}
			return f, true
		case *float32:
			if v == nil {
				return 0, false
			}
			f := float64(*v)
			if math.IsNaN(f) {
				return 0, false
			}
			return f, true
		case int64:
			return float64(v), true
		case *int64:
			if v == nil {
				return 0, false
			}
			return float64(*v), true
		case int:
			return float64(v), true
		case *int:
			if v == nil {
				return 0, false
			}
			return float64(*v), true
		case int32:
			return float64(v), true
		case *int32:
			if v == nil {
				return 0, false
			}
			return float64(*v), true
		case uint32:
			return float64(v), true
		case *uint32:
			if v == nil {
				return 0, false
			}
			return float64(*v), true
		case query.Number:
			f, err := strconv.ParseFloat(strings.TrimSpace(string(v)), 64)
			if err != nil || math.IsNaN(f) {
				return 0, false
			}
			return f, true
		case *query.Number:
			if v == nil {
				return 0, false
			}
			f, err := strconv.ParseFloat(strings.TrimSpace(string(*v)), 64)
			if err != nil || math.IsNaN(f) {
				return 0, false
			}
			return f, true
		}
	}
	return 0, false
}

func parseOperandString(op sqlast.Operand, args []any) (string, bool) {
	switch op.Kind {
	case sqlast.OperandString:
		return op.Text, true
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) || args[op.Ordinal] == nil {
			return "", false
		}
		switch v := args[op.Ordinal].(type) {
		case string:
			return v, true
		case *string:
			if v == nil {
				return "", false
			}
			return *v, true
		case []byte:
			return string(v), true
		case *[]byte:
			if v == nil {
				return "", false
			}
			return string(*v), true
		}
	}
	return "", false
}

func extractJoinCompressedPreds(
	where *sqlast.Expr,
	tbls [2]*table,
	args []any,
) (preds [2][]query.CompressedPredicate, ok bool) {
	if where == nil {
		return preds, true
	}
	var walk func(e *sqlast.Expr) bool
	walk = func(e *sqlast.Expr) bool {
		if e == nil {
			return true
		}
		if e.Kind == sqlast.ExprAnd {
			for _, kid := range e.Kids {
				if !walk(kid) {
					return false
				}
			}
			return true
		}
		if e.Negated || e.RightPath != nil || e.Subquery != nil || e.Path == nil || e.ScalarLeft != nil || e.ScalarRight != nil {
			return false
		}
		src := e.Path.Source
		if src != 0 && src != 1 {
			return false
		}
		t := tbls[src]
		ci, cok := resolveTopLevelColumnIndex(t, e.Path)
		if !cok {
			return false
		}
		ct := t.columnarCols[ci].Type
		switch e.Kind {
		case sqlast.ExprCompare:
			switch ct {
			case columnbatch.TypeInt64:
				v, vok := parseOperandInt64(e.Value, args)
				if !vok {
					return false
				}
				switch e.Op {
				case sqlast.OpEq:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, LoI64: v, HiI64: v, HasLo: true, HasHi: true})
				case sqlast.OpGe:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, LoI64: v, HasLo: true})
				case sqlast.OpGt:
					if v == math.MaxInt64 {
						return false
					}
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, LoI64: v + 1, HasLo: true})
				case sqlast.OpLe:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, HiI64: v, HasHi: true})
				case sqlast.OpLt:
					if v == math.MinInt64 {
						return false
					}
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, HiI64: v - 1, HasHi: true})
				default:
					return false
				}
				return true
			case columnbatch.TypeFloat64:
				f, fok := parseOperandFloat64(e.Value, args)
				if !fok {
					return false
				}
				switch e.Op {
				case sqlast.OpEq:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredFloat64Range, Col: ci, LoF64: f, HiF64: f, HasLo: true, HasHi: true})
				case sqlast.OpGe:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredFloat64Range, Col: ci, LoF64: f, HasLo: true})
				case sqlast.OpLe:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredFloat64Range, Col: ci, HiF64: f, HasHi: true})
				default:
					return false
				}
				return true
			case columnbatch.TypeBytes:
				sv, sok := parseOperandString(e.Value, args)
				if !sok {
					return false
				}
				b := []byte(sv)
				switch e.Op {
				case sqlast.OpEq:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredBytesEq, Col: ci, BytesVal: b})
				case sqlast.OpGe:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredBytesRange, Col: ci, LoBytes: b, HasLo: true})
				case sqlast.OpLe:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredBytesRange, Col: ci, HiBytes: b, HasHi: true})
				default:
					return false
				}
				return true
			default:
				return false
			}
		case sqlast.ExprBetween:
			if len(e.List) != 2 {
				return false
			}
			switch ct {
			case columnbatch.TypeInt64:
				lo, okLo := parseOperandInt64(e.List[0], args)
				hi, okHi := parseOperandInt64(e.List[1], args)
				if !okLo || !okHi {
					return false
				}
				preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, LoI64: lo, HiI64: hi, HasLo: true, HasHi: true})
				return true
			case columnbatch.TypeFloat64:
				lo, okLo := parseOperandFloat64(e.List[0], args)
				hi, okHi := parseOperandFloat64(e.List[1], args)
				if !okLo || !okHi {
					return false
				}
				preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredFloat64Range, Col: ci, LoF64: lo, HiF64: hi, HasLo: true, HasHi: true})
				return true
			case columnbatch.TypeBytes:
				lo, okLo := parseOperandString(e.List[0], args)
				hi, okHi := parseOperandString(e.List[1], args)
				if !okLo || !okHi {
					return false
				}
				preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredBytesRange, Col: ci, LoBytes: []byte(lo), HiBytes: []byte(hi), HasLo: true, HasHi: true})
				return true
			default:
				return false
			}
		case sqlast.ExprLike:
			if ct != columnbatch.TypeBytes {
				return false
			}
			pat, pok := parseOperandString(e.Value, args)
			if !pok {
				return false
			}
			preds[src] = append(preds[src], query.CompressedPredicate{
				Kind:            query.PredBytesLike,
				Col:             ci,
				Pattern:         pat,
				PatternBytes:    []byte(pat),
				CaseInsensitive: e.Insensitive,
			})
			return true
		default:
			return false
		}
	}
	if !walk(where) {
		return [2][]query.CompressedPredicate{}, false
	}
	return preds, true
}

func (s *stmt) snapshotTableOrPartitionsLocked(t *table, where *sqlast.Expr, srcIdx int, args []any) ([]*durable.Snapshot, bool, error) {
	if t == nil {
		return nil, false, nil
	}
	if !t.meta.Partitioning.isParent() {
		if !t.isColumnar() {
			return nil, false, nil
		}
		if t.collection == nil {
			return nil, true, nil
		}
		snap, err := t.collection.Snapshot()
		if err != nil {
			return nil, false, err
		}
		return []*durable.Snapshot{snap}, true, nil
	}
	pm := t.meta.Partitioning
	rng := extractPartitionRangeForSource(where, srcIdx, pm.KeyColumn, pm.KeyType, args)
	matched, _, _ := prunePartitions(pm, rng)
	snaps := make([]*durable.Snapshot, 0, len(matched))
	for _, chName := range matched {
		ch := s.conn.db.tables[chName]
		if ch == nil || ch.collection == nil {
			continue
		}
		if !ch.isColumnar() {
			for _, sn := range snaps {
				_ = sn.Close()
			}
			return nil, false, nil
		}
		snap, err := ch.collection.Snapshot()
		if err != nil {
			for _, sn := range snaps {
				_ = sn.Close()
			}
			return nil, false, err
		}
		snaps = append(snaps, snap)
	}
	return snaps, true, nil
}

// tryExecColumnarEquiJoinLocked intercepts eligible 2-table INNER equi-JOINs
// over single- or multi-partition USING columnar tables and executes them via
// query.CompressedDictEquiJoinInto (BuildEncodedDictCodeMap +
// JoinEncodedDictStripes, zero string decompression, WSK1/VTT1 block skipping).
//
// Caller holds s.conn.db.mu.RLock(). When handled == true, this method has
// released s.conn.db.mu.RUnlock(); when handled == false, the lock remains held
// so the caller seamlessly falls back to the general SQL join executor.
func (s *stmt) tryExecColumnarEquiJoinLocked(ctx context.Context, args []any) (*rows, bool, error) {
	if s == nil || s.conn == nil || s.conn.tx != nil || s.tree == nil || s.tree.Kind != sqlast.KindSelect {
		return nil, false, nil
	}
	sel := s.tree.Select
	if sel == nil || sel.With != nil || sel.Distinct || sel.Having != nil || len(sel.Windows) != 0 {
		return nil, false, nil
	}
	if len(sel.From) != 2 {
		return nil, false, nil
	}
	f0, f1 := &sel.From[0], &sel.From[1]
	if f0.Kind != sqlast.RelationTable || f1.Kind != sqlast.RelationTable {
		return nil, false, nil
	}
	if f1.Join != sqlast.JoinInner || f1.On == nil || len(f1.On.Keys) != 1 {
		return nil, false, nil
	}
	// Require simple single equi-join ON condition (no extra non-equi conjuncts).
	if f1.On.Expr != nil && (f1.On.Expr.Kind != sqlast.ExprCompare || f1.On.Expr.Op != sqlast.OpEq || f1.On.Expr.Negated) {
		return nil, false, nil
	}
	if len(sel.GroupBy) > 1 {
		return nil, false, nil
	}

	t0 := s.conn.db.tables[f0.Name]
	t1 := s.conn.db.tables[f1.Name]
	if t0 == nil || t1 == nil || !t0.isColumnar() || !t1.isColumnar() {
		return nil, false, nil
	}
	if len(t0.columnarCols) == 0 || len(t1.columnarCols) == 0 {
		return nil, false, nil
	}

	// Resolve join key columns (Left/Right may name source 0 or 1 in either order).
	key := f1.On.Keys[0]
	if key.Left == nil || key.Right == nil {
		return nil, false, nil
	}
	var factJoinCol, dimJoinCol int
	var okL, okR bool
	if key.Left.Source == 0 && key.Right.Source == 1 {
		factJoinCol, okL = resolveTopLevelColumnIndex(t0, key.Left)
		dimJoinCol, okR = resolveTopLevelColumnIndex(t1, key.Right)
	} else if key.Left.Source == 1 && key.Right.Source == 0 {
		dimJoinCol, okL = resolveTopLevelColumnIndex(t1, key.Left)
		factJoinCol, okR = resolveTopLevelColumnIndex(t0, key.Right)
	} else {
		return nil, false, nil
	}
	if !okL || !okR {
		return nil, false, nil
	}
	// Require matching physical types (dict join only matches identical ColTypes).
	if t0.columnarCols[factJoinCol].Type != t1.columnarCols[dimJoinCol].Type {
		return nil, false, nil
	}

	tbls := [2]*table{t0, t1}
	preds, predsOK := extractJoinCompressedPreds(sel.Where, tbls, args)
	if !predsOK {
		return nil, false, nil
	}

	// Optional GROUP BY (single column).
	grouped := len(sel.GroupBy) == 1
	var groupSide uint8
	groupCol := -1
	if grouped {
		gp := sel.GroupBy[0]
		if gp == nil || (gp.Source != 0 && gp.Source != 1) {
			return nil, false, nil
		}
		var gok bool
		groupCol, gok = resolveTopLevelColumnIndex(tbls[gp.Source], gp)
		if !gok {
			return nil, false, nil
		}
		groupSide = uint8(gp.Source)
	}

	// Translate SELECT outputs.
	headers := s.query.Columns()
	if len(headers) != len(sel.Columns) {
		return nil, false, nil
	}
	outputs := make([]query.CompressedJoinOutput, len(sel.Columns))
	for i := range sel.Columns {
		rc := &sel.Columns[i]
		if rc.AggDistinct || rc.AggFilter != nil || rc.Window != nil || rc.Scalar != nil {
			return nil, false, nil
		}
		out := query.CompressedJoinOutput{Header: headers[i]}
		switch rc.Agg {
		case sqlast.AggNone:
			if rc.Path == nil || (rc.Path.Source != 0 && rc.Path.Source != 1) {
				return nil, false, nil
			}
			ci, cok := resolveTopLevelColumnIndex(tbls[rc.Path.Source], rc.Path)
			if !cok {
				return nil, false, nil
			}
			out.Kind = query.JoinOutputGroupKey
			out.Side = uint8(rc.Path.Source)
			out.Col = ci
			if grouped && (out.Side != groupSide || out.Col != groupCol) {
				return nil, false, nil
			}
		case sqlast.AggCount:
			if rc.Path == nil || len(rc.Path.Segments) == 0 {
				out.Kind = query.JoinOutputCountStar
			} else {
				if rc.Path.Source != 0 && rc.Path.Source != 1 {
					return nil, false, nil
				}
				ci, cok := resolveTopLevelColumnIndex(tbls[rc.Path.Source], rc.Path)
				if !cok {
					return nil, false, nil
				}
				out.Kind = query.JoinOutputCountCol
				out.Side = uint8(rc.Path.Source)
				out.Col = ci
			}
		case sqlast.AggSum, sqlast.AggAvg, sqlast.AggMin, sqlast.AggMax:
			if rc.Path == nil || (rc.Path.Source != 0 && rc.Path.Source != 1) {
				return nil, false, nil
			}
			ci, cok := resolveTopLevelColumnIndex(tbls[rc.Path.Source], rc.Path)
			if !cok {
				return nil, false, nil
			}
			ct := tbls[rc.Path.Source].columnarCols[ci].Type
			if ct != columnbatch.TypeInt64 && ct != columnbatch.TypeFloat64 {
				return nil, false, nil
			}
			out.Side = uint8(rc.Path.Source)
			out.Col = ci
			switch rc.Agg {
			case sqlast.AggSum:
				out.Kind = query.JoinOutputSum
			case sqlast.AggAvg:
				out.Kind = query.JoinOutputAvg
			case sqlast.AggMin:
				out.Kind = query.JoinOutputMin
			case sqlast.AggMax:
				out.Kind = query.JoinOutputMax
			}
		default:
			return nil, false, nil
		}
		outputs[i] = out
	}

	// Translate ORDER BY terms matching output columns.
	var orders []query.CompressedJoinOrder
	for i := range sel.OrderBy {
		ot := &sel.OrderBy[i]
		if ot.Nulls != 0 || ot.Scalar != nil {
			return nil, false, nil
		}
		outIdx := -1
		if ot.Output > 0 {
			if ot.Output <= len(outputs) {
				outIdx = ot.Output - 1
			}
		} else if ot.Path != nil && len(ot.Path.Segments) == 1 && !ot.Path.Segments[0].IsIndex {
			if ot.Path.Source == 0 || ot.Path.Source == 1 {
				ci, cok := resolveTopLevelColumnIndex(tbls[ot.Path.Source], ot.Path)
				if cok {
					for oi := range outputs {
						if outputs[oi].Kind == query.JoinOutputGroupKey && outputs[oi].Side == uint8(ot.Path.Source) && outputs[oi].Col == ci {
							outIdx = oi
							break
						}
					}
				}
			}
			if outIdx < 0 {
				name := ot.Path.Segments[0].Key
				for oi := range headers {
					if headers[oi] == name {
						outIdx = oi
						break
					}
				}
			}
		}
		if outIdx < 0 {
			return nil, false, nil
		}
		orders = append(orders, query.CompressedJoinOrder{OutCol: outIdx, Desc: ot.Desc})
	}

	hasLimit := false
	limit := 0
	if sel.Limit != nil {
		v, vok := parseOperandInt64(*sel.Limit, args)
		if !vok || v < 0 {
			return nil, false, nil
		}
		hasLimit = true
		limit = int(v)
	}
	offset := 0
	if sel.Offset != nil {
		v, vok := parseOperandInt64(*sel.Offset, args)
		if !vok || v < 0 {
			return nil, false, nil
		}
		offset = int(v)
	}

	// Capture consistent snapshots under db.mu.RLock().
	factSnaps, fOK, fErr := s.snapshotTableOrPartitionsLocked(t0, sel.Where, 0, args)
	if fErr != nil {
		s.conn.db.mu.RUnlock()
		return nil, true, fErr
	}
	if !fOK {
		return nil, false, nil
	}
	dimSnaps, dOK, dErr := s.snapshotTableOrPartitionsLocked(t1, sel.Where, 1, args)
	if dErr != nil {
		for _, sn := range factSnaps {
			_ = sn.Close()
		}
		s.conn.db.mu.RUnlock()
		return nil, true, dErr
	}
	if !dOK {
		for _, sn := range factSnaps {
			_ = sn.Close()
		}
		return nil, false, nil
	}

	// Release lock before executing parallel compressed join.
	// Note: if CompressedDictEquiJoinInto declines (e.g. non-dict stripe encoding),
	// we re-acquire RLock and return (nil, false, nil) for clean general SQL fallback.
	s.conn.db.mu.RUnlock()
	releaseAll := func() {
		for _, sn := range factSnaps {
			_ = sn.Close()
		}
		for _, sn := range dimSnaps {
			_ = sn.Close()
		}
	}

	var totalFactRows uint64
	for _, sn := range factSnaps {
		totalFactRows += sn.Len()
	}
	workers := driverDynamicWorkers(s.conn.exec.Options.Workers, totalFactRows, false)
	cur, handled, err := query.CompressedDictEquiJoinInto(&s.conn.exec, query.CompressedJoinSpec{
		FactSnaps: factSnaps,
		FactCol:   factJoinCol,
		FactPreds: preds[0],
		DimSnaps:  dimSnaps,
		DimCol:    dimJoinCol,
		DimPreds:  preds[1],
		Grouped:   grouped,
		GroupSide: groupSide,
		GroupCol:  groupCol,
		Outputs:   outputs,
		Order:     orders,
		HasLimit:  hasLimit,
		Limit:     limit,
		Offset:    offset,
		Workers:   workers,
	})
	releaseAll()
	if err != nil {
		return nil, true, err
	}
	if !handled {
		if lerr := rlockContext(ctx, &s.conn.db.mu); lerr != nil {
			return nil, true, lerr
		}
		return nil, false, nil
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, true, err
	}
	s.conn.open = true
	return s.conn.resetRows(s, cur, nil), true, nil
}

// queryPartitionedJoinRowsLocked executes any general SQL JOIN referencing at
// least one partitioned parent table (LEFT/RIGHT/FULL/CROSS/non-dict/OR/etc.)
// by capturing consistent snapshots of all dependencies and pruned child
// partitions under db.mu.RLock() and passing them to query.FromNamedSnapshots.
//
// Caller holds s.conn.db.mu.RLock() and this method releases it.
func (s *stmt) queryPartitionedJoinRowsLocked(ctx context.Context, args []any) (*rows, error) {
	type pinnedDep struct {
		logicalName string
		tbl         *table
		snap        *durable.Snapshot
		maxKey      int
	}
	var pinned []pinnedDep
	releaseAll := func() {
		for i := range pinned {
			_ = pinned[i].snap.Close()
		}
	}

	var where *sqlast.Expr
	var from []sqlast.TableRef
	if s.tree != nil && s.tree.Kind == sqlast.KindSelect && s.tree.Select != nil {
		where = s.tree.Select.Where
		from = s.tree.Select.From
	}
	findFromIdx := func(name string) int {
		for i := range from {
			if from[i].Kind == sqlast.RelationTable && from[i].Name == name {
				return i
			}
		}
		return -1
	}

	for _, dep := range s.dependencies {
		t, ok := s.conn.db.tables[dep.name]
		if !ok {
			s.conn.db.mu.RUnlock()
			releaseAll()
			return nil, missingTableDependency(dep.name, dep.pos, false)
		}
		if t.meta.isUnpopulatedMatView() {
			s.conn.db.mu.RUnlock()
			releaseAll()
			return nil, fmt.Errorf("%w: %q; run REFRESH MATERIALIZED VIEW to populate it", ErrMaterializedViewNotPopulated, dep.name)
		}
		if !t.meta.Partitioning.isParent() {
			if t.collection == nil {
				continue
			}
			snap, err := t.collection.Snapshot()
			if err != nil {
				s.conn.db.mu.RUnlock()
				releaseAll()
				return nil, err
			}
			maxKey := 4096
			if limits, lerr := tableMutationLimits(t); lerr == nil && limits.MaxKeyBytes > 0 {
				maxKey = limits.MaxKeyBytes
			}
			pinned = append(pinned, pinnedDep{logicalName: dep.name, tbl: t, snap: snap, maxKey: maxKey})
			continue
		}
		pm := t.meta.Partitioning
		var matched []string
		if srcIdx := findFromIdx(dep.name); srcIdx >= 0 && where != nil {
			rng := extractPartitionRangeForSource(where, srcIdx, pm.KeyColumn, pm.KeyType, args)
			matched, _, _ = prunePartitions(pm, rng)
		} else {
			for i := range pm.Children {
				matched = append(matched, pm.Children[i].Name)
			}
			if pm.DefaultChild != "" {
				matched = append(matched, pm.DefaultChild)
			}
		}
		for _, chName := range matched {
			ch := s.conn.db.tables[chName]
			if ch == nil || ch.collection == nil {
				continue
			}
			snap, err := ch.collection.Snapshot()
			if err != nil {
				s.conn.db.mu.RUnlock()
				releaseAll()
				return nil, err
			}
			maxKey := 4096
			if limits, lerr := tableMutationLimits(ch); lerr == nil && limits.MaxKeyBytes > 0 {
				maxKey = limits.MaxKeyBytes
			}
			pinned = append(pinned, pinnedDep{logicalName: dep.name, tbl: ch, snap: snap, maxKey: maxKey})
		}
	}
	s.conn.db.mu.RUnlock()
	defer releaseAll()

	// Build one logical heap snapshot per dependency name (merging pruned child partitions).
	type partJoinDep struct {
		name    string
		builder *store.Builder
		seq     uint64
	}
	var depIdx bytemap.Table[uint32]
	depIdx.Reserve(len(s.dependencies))
	deps := make([]partJoinDep, 0, len(s.dependencies))
	for _, dep := range s.dependencies {
		if !depIdx.HasString(dep.name) {
			b, berr := store.NewBuilder(store.Options{})
			if berr != nil {
				return nil, berr
			}
			depIdx.PutString(dep.name, uint32(len(deps)))
			deps = append(deps, partJoinDep{name: dep.name, builder: b})
		}
	}
	var keyBuf [20]byte
	for i := range pinned {
		p := &pinned[i]
		slot, ok := depIdx.GetString(p.logicalName)
		if !ok {
			continue
		}
		d := &deps[slot]
		err := rangeTableSnapshotRaw(p.tbl, p.snap, p.maxKey, func(_, doc []byte) error {
			d.seq++
			key := strconv.AppendUint(keyBuf[:0], d.seq, 10)
			return d.builder.Append(byteview.String(key), doc)
		})
		if err != nil {
			return nil, err
		}
	}

	named := make([]query.NamedSnapshot, 0, len(deps))
	for i := range deps {
		tbl, err := deps[i].builder.Build()
		if err != nil {
			return nil, err
		}
		sn, err := tbl.Snapshot()
		if err != nil {
			return nil, err
		}
		named = append(named, query.NamedSnapshot{Name: deps[i].name, Snapshot: sn})
	}
	source := query.FromNamedSnapshots(named, s.query.Table())
	cursor, err := s.query.RunInto(&s.conn.exec, source, args)
	if err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	s.conn.open = true
	return s.conn.resetRows(s, cursor, nil), nil
}
