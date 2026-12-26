package pgdiff

import (
	"bytes"
	"cmp"
	"fmt"
	"math/big"
	"slices"
	"strings"

	"github.com/thesyncim/vibejson"
)

// CanonicalKind classifies a normalized SQL result cell.
type CanonicalKind uint8

const (
	KindNull CanonicalKind = iota
	KindBool
	KindNumber
	KindString
	KindJSON
)

// CanonicalValue is a type-aware canonical representation of a SQL cell.
// KindNull is strictly distinct from KindString{"NULL"} and KindString{""}.
type CanonicalValue struct {
	Kind CanonicalKind
	Bool bool
	Text string
	// SortText is used for deterministic bag ordering (e.g., rounding
	// high-precision repeating decimals so equivalent AVG values sort together).
	SortText string
}

// String renders a human-readable representation for reproducer diffs.
func (v CanonicalValue) String() string {
	switch v.Kind {
	case KindNull:
		return "NULL"
	case KindBool:
		if v.Bool {
			return "true"
		}
		return "false"
	case KindNumber:
		return v.Text
	case KindString:
		return fmt.Sprintf("%q", v.Text)
	case KindJSON:
		return v.Text
	default:
		return v.Text
	}
}

// MismatchKind categorizes a differential discrepancy.
type MismatchKind string

const (
	MismatchNone           MismatchKind = ""
	MismatchErrorAgreement MismatchKind = "error_agreement"
	MismatchColumnCount    MismatchKind = "column_count"
	MismatchCommandTag     MismatchKind = "command_tag"
	MismatchTransaction    MismatchKind = "transaction_status"
	MismatchRowCount       MismatchKind = "row_count"
	MismatchRowOrder       MismatchKind = "row_order_or_value"
	MismatchRowBag         MismatchKind = "row_bag"
)

// Comparison holds the result of comparing PostgreSQL and VibeDB outputs.
type Comparison struct {
	Match    bool
	Kind     MismatchKind
	Reason   string
	PGRows   [][]CanonicalValue
	VibeRows [][]CanonicalValue
}

// CanonicalizeCell converts a wire DataRow cell using its RowDescription OID
// into a CanonicalValue that abstracts only intentional wire-format differences
// (e.g. VibeDB OID 114 JSON-quoted strings vs PostgreSQL OID 25 raw text,
// boolean t/f vs true/false, trailing decimal zeros).
func CanonicalizeCell(col ColumnDesc, cell Cell) CanonicalValue {
	if cell.Null {
		return CanonicalValue{Kind: KindNull}
	}
	raw := cell.Raw

	switch col.TypeOID {
	case OIDJSON, OIDJSONB:
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 {
			return CanonicalValue{Kind: KindString, Text: ""}
		}
		switch {
		case bytes.Equal(trimmed, []byte("null")):
			return CanonicalValue{Kind: KindNull}
		case bytes.Equal(trimmed, []byte("true")):
			return CanonicalValue{Kind: KindBool, Bool: true}
		case bytes.Equal(trimmed, []byte("false")):
			return CanonicalValue{Kind: KindBool, Bool: false}
		case trimmed[0] == '"':
			var s string
			if err := vibejson.Unmarshal(trimmed, &s); err == nil {
				return CanonicalValue{Kind: KindString, Text: s, SortText: s}
			}
		case trimmed[0] == '{' || trimmed[0] == '[':
			if canon, err := vibejson.AppendCanonicalize(nil, trimmed); err == nil {
				s := string(canon)
				return CanonicalValue{Kind: KindJSON, Text: s, SortText: s}
			}
		default:
			if num, sortKey, ok := normalizeDecimal(string(trimmed)); ok {
				return CanonicalValue{Kind: KindNumber, Text: num, SortText: sortKey}
			}
		}
		s := string(trimmed)
		return CanonicalValue{Kind: KindJSON, Text: s, SortText: s}

	case OIDBool:
		switch strings.ToLower(strings.TrimSpace(string(raw))) {
		case "t", "true", "1", "yes", "on":
			return CanonicalValue{Kind: KindBool, Bool: true}
		case "f", "false", "0", "no", "off":
			return CanonicalValue{Kind: KindBool, Bool: false}
		default:
			s := string(raw)
			return CanonicalValue{Kind: KindString, Text: s, SortText: s}
		}

	case OIDInt2, OIDInt4, OIDInt8, OIDNumeric, OIDFloat4, OIDFloat8:
		if num, sortKey, ok := normalizeDecimal(string(raw)); ok {
			return CanonicalValue{Kind: KindNumber, Text: num, SortText: sortKey}
		}
		s := strings.TrimSpace(string(raw))
		return CanonicalValue{Kind: KindNumber, Text: s, SortText: s}

	default:
		s := string(raw)
		return CanonicalValue{Kind: KindString, Text: s, SortText: s}
	}
}

// CanonicalizeRows converts all rows of a QueryResult to CanonicalValues.
func CanonicalizeRows(res QueryResult) [][]CanonicalValue {
	out := make([][]CanonicalValue, len(res.Rows))
	for i, row := range res.Rows {
		cRow := make([]CanonicalValue, len(row))
		for j, cell := range row {
			var col ColumnDesc
			if j < len(res.Columns) {
				col = res.Columns[j]
			}
			cRow[j] = CanonicalizeCell(col, cell)
		}
		out[i] = cRow
	}
	return out
}

const repeatingDecimalScale = 12

var (
	bigZero            = big.NewInt(0)
	bigOne             = big.NewInt(1)
	bigTwo             = big.NewInt(2)
	bigFive            = big.NewInt(5)
	repeatingTolerance = new(big.Rat).SetFrac(bigOne, new(big.Int).Exp(big.NewInt(10), big.NewInt(repeatingDecimalScale), nil))
)

// normalizeDecimal canonicalizes numeric strings (integers, decimals, scientific
// notation) by stripping leading/trailing zeros and normalizing -0 to 0.
// It also returns a sortKey that rounds high-precision fractional values
// (>= 12 fractional digits) to 12 places so equivalent AVG results sort identically.
func normalizeDecimal(raw string) (canonical string, sortKey string, ok bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", "", false
	}
	switch strings.ToLower(s) {
	case "nan":
		return "NaN", "NaN", true
	case "infinity", "+infinity", "inf", "+inf":
		return "Infinity", "Infinity", true
	case "-infinity", "-inf":
		return "-Infinity", "-Infinity", true
	}

	r, parsed := new(big.Rat).SetString(s)
	if !parsed {
		return "", "", false
	}
	if r.Sign() == 0 {
		return "0", "0", true
	}

	// Determine the exact decimal representation if finite (denominator of form 2^a * 5^b).
	if exact, finite := ratToExactDecimal(r); finite {
		sk := exact
		if fracDigits(exact) >= repeatingDecimalScale {
			sk = trimTrailingZeros(r.FloatString(repeatingDecimalScale))
		}
		return exact, sk, true
	}

	// Non-terminating rational (shouldn't happen from decimal input, fallback).
	dec := trimTrailingZeros(r.FloatString(34))
	sk := trimTrailingZeros(r.FloatString(repeatingDecimalScale))
	return dec, sk, true
}

func ratToExactDecimal(r *big.Rat) (string, bool) {
	denom := new(big.Int).Set(r.Denom())
	denom, pow2 := stripFactor(denom, bigTwo)
	denom, pow5 := stripFactor(denom, bigFive)
	if denom.Cmp(bigOne) != 0 {
		return "", false
	}
	scale := max(pow2, pow5)
	return trimTrailingZeros(r.FloatString(scale)), true
}

func stripFactor(n, factor *big.Int) (*big.Int, int) {
	rem := new(big.Int)
	count := 0
	for {
		q, m := new(big.Int).QuoRem(n, factor, rem)
		if m.Cmp(bigZero) != 0 {
			return n, count
		}
		n = q
		count++
	}
}

func trimTrailingZeros(s string) string {
	if strings.ContainsRune(s, '.') {
		s = strings.TrimRight(s, "0")
		s = strings.TrimRight(s, ".")
	}
	if s == "-0" || s == "" {
		return "0"
	}
	return s
}

func fracDigits(s string) int {
	_, frac, ok := strings.Cut(s, ".")
	if !ok {
		return 0
	}
	return len(frac)
}

// EqualCanonical compares two CanonicalValues for semantic equality.
func EqualCanonical(a, b CanonicalValue) bool {
	if a.Kind != b.Kind {
		return false
	}
	switch a.Kind {
	case KindNull:
		return true
	case KindBool:
		return a.Bool == b.Bool
	case KindNumber:
		if a.Text == b.Text {
			return true
		}
		// Allow bounded tolerance ONLY when at least one side is a high-precision
		// fractional decimal (e.g. AVG(1/3): PG 20 digits vs VibeDB 34 digits).
		if fracDigits(a.Text) >= repeatingDecimalScale || fracDigits(b.Text) >= repeatingDecimalScale {
			ra, okA := new(big.Rat).SetString(a.Text)
			rb, okB := new(big.Rat).SetString(b.Text)
			if okA && okB {
				diff := new(big.Rat).Sub(ra, rb)
				diff.Abs(diff)
				return diff.Cmp(repeatingTolerance) <= 0
			}
		}
		return false
	default:
		return a.Text == b.Text
	}
}

// CompareCanonical defines a total ordering over CanonicalValues for bag sorting.
func CompareCanonical(a, b CanonicalValue) int {
	if a.Kind != b.Kind {
		return cmp.Compare(a.Kind, b.Kind)
	}
	switch a.Kind {
	case KindNull:
		return 0
	case KindBool:
		if a.Bool == b.Bool {
			return 0
		}
		if !a.Bool {
			return -1
		}
		return 1
	case KindNumber:
		ra, okA := new(big.Rat).SetString(a.SortText)
		rb, okB := new(big.Rat).SetString(b.SortText)
		if okA && okB {
			return ra.Cmp(rb)
		}
		rankA := specialNumberRank(a.SortText, okA)
		rankB := specialNumberRank(b.SortText, okB)
		if rankA != rankB {
			return cmp.Compare(rankA, rankB)
		}
		return cmp.Compare(a.SortText, b.SortText)
	default:
		return cmp.Compare(a.Text, b.Text)
	}
}

func specialNumberRank(s string, isFinite bool) int {
	if isFinite {
		return 1
	}
	switch s {
	case "-Infinity":
		return 0
	case "Infinity":
		return 2
	case "NaN":
		return 3
	default:
		return 4
	}
}

func compareCanonicalRows(a, b []CanonicalValue) int {
	n := min(len(a), len(b))
	for i := 0; i < n; i++ {
		if c := CompareCanonical(a[i], b[i]); c != 0 {
			return c
		}
	}
	return cmp.Compare(len(a), len(b))
}

func equalCanonicalRows(a, b []CanonicalValue) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !EqualCanonical(a[i], b[i]) {
			return false
		}
	}
	return true
}

// CompareResults compares PostgreSQL and VibeDB QueryResults for semantic agreement.
// When ordered is true, row order must match exactly; when false, rows are
// compared as multisets (bags).
func CompareResults(pgRes, vibeRes QueryResult, ordered bool) Comparison {
	pgErr := pgRes.Err != nil
	vibeErr := vibeRes.Err != nil
	if pgErr != vibeErr {
		var reason string
		if pgErr {
			reason = fmt.Sprintf("PostgreSQL errored (%s) but VibeDB succeeded (%q, %d rows)",
				pgRes.Err.Error(), vibeRes.CommandTag, len(vibeRes.Rows))
		} else {
			reason = fmt.Sprintf("PostgreSQL succeeded (%q, %d rows) but VibeDB errored (%s)",
				pgRes.CommandTag, len(pgRes.Rows), vibeRes.Err.Error())
		}
		return Comparison{
			Match:  false,
			Kind:   MismatchErrorAgreement,
			Reason: reason,
		}
	}
	if pgRes.TxStatus != vibeRes.TxStatus {
		return Comparison{Kind: MismatchTransaction, Reason: fmt.Sprintf(
			"transaction status mismatch: PostgreSQL=%q, VibeDB=%q", pgRes.TxStatus, vibeRes.TxStatus)}
	}
	if pgErr && vibeErr {
		if pgRes.Err.Code != vibeRes.Err.Code {
			return Comparison{Kind: MismatchErrorAgreement, Reason: fmt.Sprintf(
				"SQLSTATE mismatch: PostgreSQL=%s, VibeDB=%s", pgRes.Err.Code, vibeRes.Err.Code)}
		}
		return Comparison{Match: true}
	}
	if pgRes.CommandTag != vibeRes.CommandTag {
		return Comparison{Kind: MismatchCommandTag, Reason: fmt.Sprintf(
			"command tag mismatch: PostgreSQL=%q, VibeDB=%q", pgRes.CommandTag, vibeRes.CommandTag)}
	}

	if len(pgRes.Columns) != len(vibeRes.Columns) {
		return Comparison{
			Match: false,
			Kind:  MismatchColumnCount,
			Reason: fmt.Sprintf("column count mismatch: PostgreSQL=%d, VibeDB=%d",
				len(pgRes.Columns), len(vibeRes.Columns)),
		}
	}

	pgRows := CanonicalizeRows(pgRes)
	vibeRows := CanonicalizeRows(vibeRes)

	if len(pgRows) != len(vibeRows) {
		return Comparison{
			Match:    false,
			Kind:     MismatchRowCount,
			Reason:   fmt.Sprintf("row count mismatch: PostgreSQL=%d, VibeDB=%d", len(pgRows), len(vibeRows)),
			PGRows:   pgRows,
			VibeRows: vibeRows,
		}
	}

	if ordered {
		for i := range pgRows {
			if !equalCanonicalRows(pgRows[i], vibeRows[i]) {
				return Comparison{
					Match:    false,
					Kind:     MismatchRowOrder,
					Reason:   fmt.Sprintf("ordered row %d differs: PostgreSQL=%s vs VibeDB=%s", i, formatRow(pgRows[i]), formatRow(vibeRows[i])),
					PGRows:   pgRows,
					VibeRows: vibeRows,
				}
			}
		}
		return Comparison{Match: true, PGRows: pgRows, VibeRows: vibeRows}
	}

	// Bag (multiset) comparison: sort copies deterministically.
	pgSorted := slices.Clone(pgRows)
	vibeSorted := slices.Clone(vibeRows)
	slices.SortFunc(pgSorted, compareCanonicalRows)
	slices.SortFunc(vibeSorted, compareCanonicalRows)
	for i := range pgSorted {
		if !equalCanonicalRows(pgSorted[i], vibeSorted[i]) {
			return Comparison{
				Match:    false,
				Kind:     MismatchRowBag,
				Reason:   fmt.Sprintf("bag row %d differs after sorting: PostgreSQL=%s vs VibeDB=%s", i, formatRow(pgSorted[i]), formatRow(vibeSorted[i])),
				PGRows:   pgRows,
				VibeRows: vibeRows,
			}
		}
	}
	return Comparison{Match: true, PGRows: pgRows, VibeRows: vibeRows}
}

func formatRow(row []CanonicalValue) string {
	parts := make([]string, len(row))
	for i, v := range row {
		parts[i] = v.String()
	}
	return "[" + strings.Join(parts, ", ") + "]"
}
