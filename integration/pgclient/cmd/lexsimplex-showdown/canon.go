package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

// The two engines return the same SQL values through different Go types:
// pgx decodes PostgreSQL's binary formats (float32 for real, pgtype.Numeric,
// time.Time for date, pgtype.Range for daterange, maps for jsonb), while the
// embedded database/sql driver returns int64/float64/string/[]byte/time.Time.
// canonValue maps both onto one engine-independent text form so a result set
// can be compared and hashed without trusting either driver's type choice.

const (
	canonNull      = "\\N"
	cellSeparator  = "\x1f"
	rowSeparator   = "\x1e"
	floatSigDigits = 6
)

// canonValue renders one result cell.
func canonValue(v any) string {
	switch x := v.(type) {
	case nil:
		return canonNull
	case bool:
		if x {
			return "t"
		}
		return "f"
	case int:
		return strconv.FormatInt(int64(x), 10)
	case int8:
		return strconv.FormatInt(int64(x), 10)
	case int16:
		return strconv.FormatInt(int64(x), 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint:
		return strconv.FormatUint(uint64(x), 10)
	case uint8:
		return strconv.FormatUint(uint64(x), 10)
	case uint16:
		return strconv.FormatUint(uint64(x), 10)
	case uint32:
		return strconv.FormatUint(uint64(x), 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float32:
		return canonFloat(float64(x))
	case float64:
		return canonFloat(x)
	case json.Number:
		return canonNumericText(string(x))
	case string:
		return canonString(x)
	case []byte:
		return canonString(string(x))
	case time.Time:
		return canonTime(x)
	case pgtype.Numeric:
		return canonNumeric(x)
	case pgtype.Range[any]:
		return canonRange(x)
	case pgtype.Date:
		if !x.Valid {
			return canonNull
		}
		if x.InfinityModifier != pgtype.Finite {
			return x.InfinityModifier.String()
		}
		return canonTime(x.Time)
	case pgtype.Text:
		if !x.Valid {
			return canonNull
		}
		return canonString(x.String)
	case map[string]any:
		return canonMap(x)
	case []any:
		return canonList(x)
	case []string:
		list := make([]any, len(x))
		for i := range x {
			list[i] = x[i]
		}
		return canonList(list)
	case fmt.Stringer:
		return canonString(x.String())
	default:
		return canonString(fmt.Sprint(x))
	}
}

// canonFloat rounds to floatSigDigits significant digits so float4 values,
// float8 values and differently ordered floating-point sums compare equal.
// Integral values print without an exponent so 70, 70.0 and numeric 70.00
// agree.
func canonFloat(f float64) string {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	}
	if f == math.Trunc(f) && math.Abs(f) < 1e15 {
		return strconv.FormatInt(int64(f), 10)
	}
	r, err := strconv.ParseFloat(strconv.FormatFloat(f, 'g', floatSigDigits, 64), 64)
	if err != nil {
		return strconv.FormatFloat(f, 'g', floatSigDigits, 64)
	}
	if r == math.Trunc(r) && math.Abs(r) < 1e15 {
		return strconv.FormatInt(int64(r), 10)
	}
	return strconv.FormatFloat(r, 'g', -1, 64)
}

func canonNumeric(n pgtype.Numeric) string {
	if !n.Valid {
		return canonNull
	}
	if n.NaN {
		return "NaN"
	}
	switch n.InfinityModifier {
	case pgtype.Infinity:
		return "Infinity"
	case pgtype.NegativeInfinity:
		return "-Infinity"
	}
	if n.Int == nil {
		return "0"
	}
	if n.Exp >= 0 {
		v := new(big.Int).Mul(n.Int, new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n.Exp)), nil))
		if v.IsInt64() && math.Abs(float64(v.Int64())) < 1e15 {
			return v.String()
		}
		f, _ := new(big.Float).SetInt(v).Float64()
		return canonFloat(f)
	}
	f, err := n.Float64Value()
	if err != nil || !f.Valid {
		return canonNull
	}
	return canonFloat(f.Float64)
}

// canonNumericText canonicalises a decimal literal through float rounding.
func canonNumericText(s string) string {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return s
	}
	return canonFloat(f)
}

func isDecimalLiteral(s string) bool {
	if s == "" {
		return false
	}
	i := 0
	if s[0] == '-' || s[0] == '+' {
		i = 1
	}
	digits, dot := 0, false
	for ; i < len(s); i++ {
		switch c := s[i]; {
		case c >= '0' && c <= '9':
			digits++
		case c == '.' && !dot:
			dot = true
		default:
			return false
		}
	}
	// A fractional literal of any length is a number (the embedded driver
	// renders numeric aggregates such as avg() with up to 34 digits). An
	// integer literal longer than float64 can hold exactly stays text so two
	// distinct long integers never collapse to one rounded value.
	return digits > 0 && (dot || digits <= 15)
}

func canonTime(t time.Time) string {
	u := t.UTC()
	if u.Hour() == 0 && u.Minute() == 0 && u.Second() == 0 && u.Nanosecond() == 0 {
		return u.Format("2006-01-02")
	}
	return u.Format(time.RFC3339Nano)
}

func canonRange(r pgtype.Range[any]) string {
	if !r.Valid {
		return canonNull
	}
	if r.LowerType == pgtype.Empty || r.UpperType == pgtype.Empty {
		return "empty"
	}
	var b strings.Builder
	if r.LowerType == pgtype.Inclusive {
		b.WriteByte('[')
	} else {
		b.WriteByte('(')
	}
	if r.LowerType != pgtype.Unbounded {
		b.WriteString(canonValue(r.Lower))
	}
	b.WriteByte(',')
	if r.UpperType != pgtype.Unbounded {
		b.WriteString(canonValue(r.Upper))
	}
	if r.UpperType == pgtype.Inclusive {
		b.WriteByte(']')
	} else {
		b.WriteByte(')')
	}
	return b.String()
}

func canonMap(m map[string]any) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.Quote(k))
		b.WriteByte(':')
		b.WriteString(canonNested(m[k]))
	}
	b.WriteByte('}')
	return b.String()
}

func canonList(list []any) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, v := range list {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(canonNested(v))
	}
	b.WriteByte(']')
	return b.String()
}

// canonNested renders a value inside a JSON document or array. Strings are
// quoted so the element "1" and the number 1 stay distinct inside JSON; array
// elements that one engine returns as text and the other as numbers are
// already unified by canonValue's numeric handling before quoting.
func canonNested(v any) string {
	switch x := v.(type) {
	case string:
		return strconv.Quote(x)
	case map[string]any:
		return canonMap(x)
	case []any:
		return canonList(x)
	default:
		return canonValue(x)
	}
}

// canonString recognises the text forms the embedded driver may use for
// values pgx decodes structurally: JSON documents, PostgreSQL array literals
// and decimal numbers.
func canonString(s string) string {
	if isDecimalLiteral(s) {
		return canonNumericText(s)
	}
	if len(s) >= 2 && (s[0] == '{' || s[0] == '[') {
		dec := json.NewDecoder(strings.NewReader(s))
		dec.UseNumber()
		var doc any
		if err := dec.Decode(&doc); err == nil && !dec.More() {
			return canonJSON(doc)
		}
		if s[0] == '{' && s[len(s)-1] == '}' {
			if elems, ok := parsePGArray(s); ok {
				return canonList(elems)
			}
		}
	}
	return s
}

func canonJSON(doc any) string {
	switch x := doc.(type) {
	case map[string]any:
		return canonMap(x)
	case []any:
		return canonList(x)
	case string:
		return strconv.Quote(x)
	default:
		return canonValue(x)
	}
}

// parsePGArray parses a one-dimensional PostgreSQL array literal such as
// {a,"b c",NULL}. Multi-dimensional literals are left to the caller.
func parsePGArray(s string) ([]any, bool) {
	body := s[1 : len(s)-1]
	if body == "" {
		return []any{}, true
	}
	var out []any
	var cur bytes.Buffer
	quoted, wasQuoted, escaped := false, false, false
	flush := func() {
		text := cur.String()
		if !wasQuoted && strings.EqualFold(text, "NULL") {
			out = append(out, nil)
		} else {
			out = append(out, text)
		}
		cur.Reset()
		wasQuoted = false
	}
	for i := 0; i < len(body); i++ {
		c := body[i]
		switch {
		case escaped:
			cur.WriteByte(c)
			escaped = false
		case c == '\\':
			escaped = true
		case c == '"':
			quoted = !quoted
			wasQuoted = true
		case c == '{' && !quoted:
			return nil, false
		case c == ',' && !quoted:
			flush()
		default:
			cur.WriteByte(c)
		}
	}
	if quoted || escaped {
		return nil, false
	}
	flush()
	return out, true
}

// canonRow renders one row as a single comparable string.
func canonRow(row []any) string {
	var b strings.Builder
	for i, v := range row {
		if i > 0 {
			b.WriteString(cellSeparator)
		}
		b.WriteString(canonValue(v))
	}
	return b.String()
}

// canonRows renders every row; with unordered it sorts them so a result
// multiset compares equal regardless of output order.
func canonRows(rows [][]any, unordered bool) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = canonRow(r)
	}
	if unordered {
		sort.Strings(out)
	}
	return out
}

// hashRows is a stable digest of canonical rows.
func hashRows(canon []string) string {
	h := sha256.New()
	for _, r := range canon {
		h.Write([]byte(r))
		h.Write([]byte(rowSeparator))
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// keyOverlap returns |A ∩ B| / |A| over the projection of each row onto
// keyCols, counting duplicates as a multiset. An empty reference with an
// empty candidate is a perfect overlap.
func keyOverlap(ref, cand [][]any, keyCols []int) float64 {
	if len(ref) == 0 {
		if len(cand) == 0 {
			return 1
		}
		return 0
	}
	project := func(r []any) string {
		parts := make([]string, 0, len(keyCols))
		for _, c := range keyCols {
			if c < len(r) {
				parts = append(parts, canonValue(r[c]))
			}
		}
		return strings.Join(parts, cellSeparator)
	}
	counts := make(map[string]int, len(cand))
	for _, r := range cand {
		counts[project(r)]++
	}
	hit := 0
	for _, r := range ref {
		k := project(r)
		if counts[k] > 0 {
			counts[k]--
			hit++
		}
	}
	return float64(hit) / float64(len(ref))
}

// firstDifference describes the first differing canonical row, truncated.
func firstDifference(a, b []string) string {
	n := min(len(a), len(b))
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			return fmt.Sprintf("row %d: pg=%s vibedb=%s", i, printableRow(a[i]), printableRow(b[i]))
		}
	}
	if len(a) != len(b) {
		return fmt.Sprintf("row count pg=%d vibedb=%d", len(a), len(b))
	}
	return ""
}

func printableRow(r string) string {
	r = strings.ReplaceAll(r, cellSeparator, " | ")
	const limit = 240
	if len(r) > limit {
		return r[:limit] + "..."
	}
	return r
}

// floatTolerance is the relative difference under which two numeric cells
// count as equal when the exact canonical forms differ.
const floatTolerance = 1e-5

// rowsClose reports whether two canonical result sets have the same shape
// and every cell is identical or numerically within floatTolerance. Rounding
// to fixed significant digits cannot absorb values that straddle a rounding
// boundary (0.0959459 vs 0.095946); this does.
func rowsClose(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] == b[i] {
			continue
		}
		ca := strings.Split(a[i], cellSeparator)
		cb := strings.Split(b[i], cellSeparator)
		if len(ca) != len(cb) {
			return false
		}
		for j := range ca {
			if ca[j] != cb[j] && !cellsClose(ca[j], cb[j]) {
				return false
			}
		}
	}
	return true
}

func cellsClose(a, b string) bool {
	x, errA := strconv.ParseFloat(a, 64)
	y, errB := strconv.ParseFloat(b, 64)
	if errA != nil || errB != nil {
		return false
	}
	diff := math.Abs(x - y)
	scale := math.Max(math.Abs(x), math.Abs(y))
	return diff <= floatTolerance*scale || diff < 1e-12
}
