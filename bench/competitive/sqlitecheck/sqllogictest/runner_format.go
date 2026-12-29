package sqllogictest

import (
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
)

func checkQueryHash(file string, rec *Record, count int, digest [md5.Size]byte) *Failure {
	var hexBuf [md5.Size * 2]byte
	hex.Encode(hexBuf[:], digest[:])
	if count != rec.ExpectedHashCount || string(hexBuf[:]) != rec.ExpectedHash {
		return &Failure{
			File:     file,
			Line:     rec.Line,
			SQL:      rec.SQL,
			Expected: fmt.Sprintf("%d values hashing to %s", rec.ExpectedHashCount, rec.ExpectedHash),
			Actual:   fmt.Sprintf("%d values hashing to %s", count, string(hexBuf[:])),
			Message:  "query result hash mismatch",
		}
	}
	return nil
}

func verifyLabel(file string, rec *Record, count int, digest [md5.Size]byte, labels *labelTable) *Failure {
	if rec.Label == "" {
		return nil
	}
	idx, exists := labels.index.GetString(rec.Label)
	if !exists {
		idx = uint32(len(labels.entries))
		labels.entries = append(labels.entries, labelEntry{
			count: count,
			hash:  digest,
			line:  rec.Line,
		})
		labels.index.PutString(rec.Label, idx)
		return nil
	}
	prev := labels.entries[idx]
	if prev.count != count || prev.hash != digest {
		return &Failure{
			File:     file,
			Line:     rec.Line,
			SQL:      rec.SQL,
			Expected: fmt.Sprintf("label %q (from line %d): %d values hashing to %s", rec.Label, prev.line, prev.count, hex.EncodeToString(prev.hash[:])),
			Actual:   fmt.Sprintf("%d values hashing to %s", count, hex.EncodeToString(digest[:])),
			Message:  fmt.Sprintf("cross-query label %q mismatch", rec.Label),
		}
	}
	return nil
}

func applySort(values []string, nCols int, mode SortMode) {
	if len(values) == 0 {
		return
	}
	switch mode {
	case SortNone:
		return
	case SortValue:
		slices.Sort(values)
	case SortRow:
		if nCols <= 1 {
			slices.Sort(values)
			return
		}
		nRows := len(values) / nCols
		rowOrder := make([]int, nRows)
		for i := range rowOrder {
			rowOrder[i] = i
		}
		slices.SortFunc(rowOrder, func(a, b int) int {
			oa, ob := a*nCols, b*nCols
			for c := 0; c < nCols; c++ {
				if cmp := strings.Compare(values[oa+c], values[ob+c]); cmp != 0 {
					return cmp
				}
			}
			return 0
		})
		sorted := make([]string, len(values))
		for i, origRow := range rowOrder {
			copy(sorted[i*nCols:(i+1)*nCols], values[origRow*nCols:(origRow+1)*nCols])
		}
		copy(values, sorted)
	}
}

func hashValuesRaw(values []string) [md5.Size]byte {
	h := md5.New()
	for _, v := range values {
		_, _ = io.WriteString(h, v)
		_, _ = io.WriteString(h, "\n")
	}
	var sum [md5.Size]byte
	h.Sum(sum[:0])
	return sum
}

// hashValues computes the standard SQLLogicTest MD5 hash over formatted values:
// each value followed by '\n'.
func hashValues(values []string) string {
	sum := hashValuesRaw(values)
	return hex.EncodeToString(sum[:])
}

func formatValue(colType byte, val any) (string, error) {
	if val == nil {
		return "NULL", nil
	}
	switch colType {
	case 'I':
		return formatIntValue(val)
	case 'R':
		return formatRealValue(val)
	case 'T':
		return formatTextValue(val), nil
	case 'B':
		return formatBoolValue(val)
	default:
		return "", fmt.Errorf("unknown column type %q", colType)
	}
}

func formatIntValue(val any) (string, error) {
	switch v := val.(type) {
	case int64:
		return strconv.FormatInt(v, 10), nil
	case int:
		return strconv.Itoa(v), nil
	case int32:
		return strconv.FormatInt(int64(v), 10), nil
	case int16:
		return strconv.FormatInt(int64(v), 10), nil
	case int8:
		return strconv.FormatInt(int64(v), 10), nil
	case uint64:
		return strconv.FormatUint(v, 10), nil
	case uint32:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint:
		return strconv.FormatUint(uint64(v), 10), nil
	case float64:
		return formatFloatAsInt(v)
	case float32:
		return formatFloatAsInt(float64(v))
	case bool:
		if v {
			return "1", nil
		}
		return "0", nil
	case []byte:
		return parseIntString(string(v))
	case string:
		return parseIntString(v)
	default:
		return parseIntString(fmt.Sprint(v))
	}
}

func formatFloatAsInt(f float64) (string, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return "", fmt.Errorf("cannot format %v as integer (I)", f)
	}
	if f < math.MinInt64 || f >= float64(math.MaxInt64) {
		return "", fmt.Errorf("float %v overflows int64 for integer (I)", f)
	}
	return strconv.FormatInt(int64(f), 10), nil
}

func parseIntString(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return strconv.FormatInt(n, 10), nil
	}
	if isDecimalIntegerString(s) {
		return strings.TrimPrefix(s, "+"), nil
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return formatFloatAsInt(f)
	}
	return "", fmt.Errorf("cannot format %q as integer (I)", raw)
}

func isDecimalIntegerString(s string) bool {
	if s == "" {
		return false
	}
	i := 0
	if s[0] == '-' || s[0] == '+' {
		if len(s) == 1 {
			return false
		}
		i = 1
	}
	for ; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func formatRealValue(val any) (string, error) {
	var f float64
	switch v := val.(type) {
	case float64:
		f = v
	case float32:
		f = float64(v)
	case int64:
		f = float64(v)
	case int:
		f = float64(v)
	case int32:
		f = float64(v)
	case uint64:
		f = float64(v)
	case []byte:
		return parseAndFormatReal(string(v))
	case string:
		return parseAndFormatReal(v)
	default:
		return parseAndFormatReal(fmt.Sprint(v))
	}
	return formatFloatReal(f), nil
}

func parseAndFormatReal(raw string) (string, error) {
	f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil {
		return "", fmt.Errorf("cannot format %q as real (R): %w", raw, err)
	}
	return formatFloatReal(f), nil
}

func formatFloatReal(f float64) string {
	if math.IsNaN(f) {
		return "NaN"
	}
	if math.IsInf(f, 1) {
		return "Inf"
	}
	if math.IsInf(f, -1) {
		return "-Inf"
	}
	if f == 0 {
		f = 0 // normalize -0.0
	}
	out := fmt.Sprintf("%.3f", f)
	if out == "-0.000" {
		return "0.000"
	}
	return out
}

func formatTextValue(val any) string {
	switch v := val.(type) {
	case string:
		if v == "" {
			return "(empty)"
		}
		return v
	case []byte:
		if len(v) == 0 {
			return "(empty)"
		}
		return string(v)
	case int64:
		return strconv.FormatInt(v, 10)
	case float64:
		return strconv.FormatFloat(v, 'g', -1, 64)
	case bool:
		if v {
			return "true"
		}
		return "false"
	default:
		s := fmt.Sprint(v)
		if s == "" {
			return "(empty)"
		}
		return s
	}
}

func formatBoolValue(val any) (string, error) {
	switch v := val.(type) {
	case bool:
		if v {
			return "true", nil
		}
		return "false", nil
	case int64:
		if v != 0 {
			return "true", nil
		}
		return "false", nil
	case int:
		if v != 0 {
			return "true", nil
		}
		return "false", nil
	case []byte:
		return parseBoolString(string(v))
	case string:
		return parseBoolString(v)
	default:
		return parseBoolString(fmt.Sprint(v))
	}
}

func parseBoolString(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	switch {
	case strings.EqualFold(raw, "true"), strings.EqualFold(raw, "t"), raw == "1":
		return "true", nil
	case strings.EqualFold(raw, "false"), strings.EqualFold(raw, "f"), raw == "0":
		return "false", nil
	default:
		return "", fmt.Errorf("cannot format %q as bool (B)", raw)
	}
}

type txControlKind int

const (
	txControlNone txControlKind = iota
	txControlBegin
	txControlCommit
	txControlRollback
)

// classifyTxControl recognizes standalone BEGIN / COMMIT / ROLLBACK transaction
// statements (excluding ROLLBACK TO [SAVEPOINT]) so database/sql routes them
// through conn.BeginTx / tx.Commit / tx.Rollback while keeping SAVEPOINTs on
// the active transaction.
func nextASCIIField(s string) (field, rest string) {
	i := 0
	for i < len(s) && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r') {
		i++
	}
	start := i
	for i < len(s) && s[i] != ' ' && s[i] != '\t' && s[i] != '\n' && s[i] != '\r' {
		i++
	}
	return s[start:i], s[i:]
}

func classifyTxControl(sql string) txControlKind {
	s := stripSQLComments(sql)
	s = strings.TrimSpace(s)
	s = strings.TrimRight(s, "; \t\r\n")
	if s == "" {
		return txControlNone
	}
	f0, rest := nextASCIIField(s)
	if f0 == "" {
		return txControlNone
	}
	f1, rest := nextASCIIField(rest)
	f2, _ := nextASCIIField(rest)
	if f2 != "" {
		return txControlNone
	}
	switch {
	case strings.EqualFold(f0, "BEGIN"):
		if f1 == "" || strings.EqualFold(f1, "TRANSACTION") || strings.EqualFold(f1, "WORK") {
			return txControlBegin
		}
	case strings.EqualFold(f0, "START"):
		if strings.EqualFold(f1, "TRANSACTION") {
			return txControlBegin
		}
	case strings.EqualFold(f0, "COMMIT"), strings.EqualFold(f0, "END"):
		if f1 == "" || strings.EqualFold(f1, "TRANSACTION") || strings.EqualFold(f1, "WORK") {
			return txControlCommit
		}
	case strings.EqualFold(f0, "ROLLBACK"):
		if f1 == "" || strings.EqualFold(f1, "TRANSACTION") || strings.EqualFold(f1, "WORK") {
			return txControlRollback
		}
	}
	return txControlNone
}

// stripSQLComments removes -- line comments and /* ... */ block comments
// outside single-quoted string literals so standalone transaction control
// statements with leading or trailing comments are recognized accurately.
func stripSQLComments(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		switch {
		case s[i] == '\'':
			b.WriteByte(s[i])
			i++
			for i < len(s) {
				b.WriteByte(s[i])
				if s[i] == '\'' {
					i++
					if i < len(s) && s[i] == '\'' {
						b.WriteByte(s[i])
						i++
						continue
					}
					break
				}
				i++
			}
		case s[i] == '-' && i+1 < len(s) && s[i+1] == '-':
			i += 2
			for i < len(s) && s[i] != '\n' {
				i++
			}
		case s[i] == '/' && i+1 < len(s) && s[i+1] == '*':
			i += 2
			for i+1 < len(s) && !(s[i] == '*' && s[i+1] == '/') {
				i++
			}
			if i+1 < len(s) {
				i += 2
			} else {
				i = len(s)
			}
			b.WriteByte(' ')
		default:
			b.WriteByte(s[i])
			i++
		}
	}
	return b.String()
}

func describeMismatch(expected, actual []string, nCols int) string {
	if len(expected) != len(actual) {
		return fmt.Sprintf("value count mismatch: expected %d value(s) (%d row(s)), got %d value(s) (%d row(s))",
			len(expected), len(expected)/nCols, len(actual), len(actual)/nCols)
	}
	for i := range expected {
		if expected[i] != actual[i] {
			row := i / nCols
			col := i % nCols
			return fmt.Sprintf("value mismatch at row %d, col %d: expected %q, got %q", row, col, expected[i], actual[i])
		}
	}
	return "query result mismatch"
}

func formatValueList(values []string, nCols int) string {
	if len(values) == 0 {
		return "(0 rows)"
	}
	var b strings.Builder
	nRows := len(values) / nCols
	limit := nRows
	if limit > maxDiffPreview {
		limit = maxDiffPreview
	}
	for r := 0; r < limit; r++ {
		if r > 0 {
			b.WriteByte('\n')
		}
		for c := 0; c < nCols; c++ {
			if c > 0 {
				b.WriteByte('\t')
			}
			b.WriteString(values[r*nCols+c])
		}
	}
	if nRows > maxDiffPreview {
		fmt.Fprintf(&b, "\n... (%d more row(s))", nRows-maxDiffPreview)
	}
	return b.String()
}
