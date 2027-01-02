package pgdiff

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"
)

// TriBool models PostgreSQL three-valued logic (Kleene K3).
type TriBool uint8

const (
	TriNull TriBool = iota
	TriFalse
	TriTrue
)

func (t TriBool) String() string {
	switch t {
	case TriTrue:
		return "TRUE"
	case TriFalse:
		return "FALSE"
	default:
		return "NULL"
	}
}

func triNot(a TriBool) TriBool {
	switch a {
	case TriTrue:
		return TriFalse
	case TriFalse:
		return TriTrue
	default:
		return TriNull
	}
}

func triAnd(a, b TriBool) TriBool {
	if a == TriFalse || b == TriFalse {
		return TriFalse
	}
	if a == TriTrue && b == TriTrue {
		return TriTrue
	}
	return TriNull
}

func triOr(a, b TriBool) TriBool {
	if a == TriTrue || b == TriTrue {
		return TriTrue
	}
	if a == TriFalse && b == TriFalse {
		return TriFalse
	}
	return TriNull
}

func triFromBool(b bool) TriBool {
	if b {
		return TriTrue
	}
	return TriFalse
}

// pqsScalarKind classifies a scalar expression inside a synthesized predicate.
type pqsScalarKind uint8

const (
	sNull pqsScalarKind = iota
	sInt
	sFloat
	sBool
	sText
)

type pqsVal struct {
	kind   pqsScalarKind
	i      int64
	f      float64
	b      bool
	s      string
}

func (v pqsVal) isNull() bool { return v.kind == sNull }

func (v pqsVal) asTriBool() TriBool {
	if v.kind != sBool {
		return TriNull
	}
	return triFromBool(v.b)
}

func (r StressRow) colVal(col string) pqsVal {
	switch col {
	case "id":
		return pqsVal{kind: sInt, i: r.ID}
	case "grp":
		if r.Grp == nil {
			return pqsVal{kind: sNull}
		}
		return pqsVal{kind: sInt, i: *r.Grp}
	case "i_val":
		if r.IVal == nil {
			return pqsVal{kind: sNull}
		}
		return pqsVal{kind: sInt, i: *r.IVal}
	case "f_val":
		if r.FVal == nil {
			return pqsVal{kind: sNull}
		}
		return pqsVal{kind: sFloat, f: *r.FVal}
	case "active":
		if r.Active == nil {
			return pqsVal{kind: sNull}
		}
		return pqsVal{kind: sBool, b: *r.Active}
	case "host":
		if r.Host == nil {
			return pqsVal{kind: sNull}
		}
		return pqsVal{kind: sText, s: *r.Host}
	case "url":
		if r.URL == nil {
			return pqsVal{kind: sNull}
		}
		return pqsVal{kind: sText, s: *r.URL}
	case "req_uuid":
		if r.ReqUUID == nil {
			return pqsVal{kind: sNull}
		}
		return pqsVal{kind: sText, s: *r.ReqUUID}
	case "body":
		if r.Body == nil {
			return pqsVal{kind: sNull}
		}
		return pqsVal{kind: sText, s: *r.Body}
	default:
		return pqsVal{kind: sNull}
	}
}

// PQSPredicate is a generated SQL boolean expression together with its exact
// expected 3VL evaluation on PivotRow.
type PQSPredicate struct {
	SQL      string
	PivotRow StressRow
	Expected TriBool
	RawEval  TriBool
	Target   TriBool // TriTrue, TriFalse, or TriNull after rectification
	Category string
}

// GeneratePredicates generates count rich SQL predicates covering nested
// AND/OR/NOT, IS [NOT] NULL, IS [NOT] TRUE/FALSE, LIKE/ILIKE, IN/NOT IN with
// NULLs, BETWEEN, CASE, arithmetic, COALESCE, and casts.
// The same AST generator backs both NoREC and PQS.
func GeneratePredicates(seed uint64, rows []StressRow, count int) []PQSPredicate {
	if count <= 0 {
		count = 100
	}
	rng := rand.New(rand.NewPCG(seed^0x243f6a8885a308d3, seed^0x13198a2e03707344))
	out := make([]PQSPredicate, 0, count)
	for i := 0; i < count; i++ {
		var pivot StressRow
		if len(rows) > 0 {
			pivot = rows[rng.IntN(len(rows))]
		}
		depth := rng.IntN(4) // 0, 1, 2, or 3
		sql, val, cat := genBoolExpr(rng, pivot, depth)
		raw := val
		var target TriBool
		switch i % 3 {
		case 0:
			target = TriTrue
		case 1:
			target = TriFalse
		default:
			target = TriNull
		}
		// Keep half rectified to target polarity and half unrectified (with exact raw eval).
		rectifiedSQL := sql
		expected := raw
		if i%2 == 0 {
			rectifiedSQL = rectifyPredicate(sql, raw, target)
			expected = target
		} else {
			target = raw
		}
		out = append(out, PQSPredicate{
			SQL:      rectifiedSQL,
			PivotRow: pivot,
			Expected: expected,
			RawEval:  raw,
			Target:   target,
			Category: cat,
		})
	}
	return out
}

func rectifyPredicate(sql string, actual, target TriBool) string {
	if actual == target {
		return sql
	}
	switch target {
	case TriTrue:
		switch actual {
		case TriFalse:
			return fmt.Sprintf("NOT (%s)", sql)
		default: // TriNull
			return fmt.Sprintf("(%s) IS NULL", sql)
		}
	case TriFalse:
		switch actual {
		case TriTrue:
			return fmt.Sprintf("NOT (%s)", sql)
		default: // TriNull
			return fmt.Sprintf("(%s) IS NOT NULL", sql)
		}
	default: // TriNull
		switch actual {
		case TriTrue:
			return fmt.Sprintf("((%s) AND CAST(NULL AS BOOLEAN))", sql)
		default: // TriFalse
			return fmt.Sprintf("((%s) OR CAST(NULL AS BOOLEAN))", sql)
		}
	}
}

func genBoolExpr(rng *rand.Rand, row StressRow, depth int) (string, TriBool, string) {
	if depth <= 0 || rng.IntN(4) == 0 {
		return genBoolAtom(rng, row)
	}
	switch rng.IntN(6) {
	case 0:
		ls, lv, lc := genBoolExpr(rng, row, depth-1)
		rs, rv, _ := genBoolExpr(rng, row, depth-1)
		return fmt.Sprintf("(%s) AND (%s)", ls, rs), triAnd(lv, rv), "AND+" + lc
	case 1:
		ls, lv, lc := genBoolExpr(rng, row, depth-1)
		rs, rv, _ := genBoolExpr(rng, row, depth-1)
		return fmt.Sprintf("(%s) OR (%s)", ls, rs), triOr(lv, rv), "OR+" + lc
	case 2:
		s, v, c := genBoolExpr(rng, row, depth-1)
		return fmt.Sprintf("NOT (%s)", s), triNot(v), "NOT+" + c
	case 3:
		s, v, c := genBoolExpr(rng, row, depth-1)
		switch rng.IntN(6) {
		case 0:
			return fmt.Sprintf("(%s) IS TRUE", s), triFromBool(v == TriTrue), "IS_TRUE+" + c
		case 1:
			return fmt.Sprintf("(%s) IS NOT TRUE", s), triFromBool(v != TriTrue), "IS_NOT_TRUE+" + c
		case 2:
			return fmt.Sprintf("(%s) IS FALSE", s), triFromBool(v == TriFalse), "IS_FALSE+" + c
		case 3:
			return fmt.Sprintf("(%s) IS NOT FALSE", s), triFromBool(v != TriFalse), "IS_NOT_FALSE+" + c
		case 4:
			return fmt.Sprintf("(%s) IS NULL", s), triFromBool(v == TriNull), "IS_NULL+" + c
		default:
			return fmt.Sprintf("(%s) IS NOT NULL", s), triFromBool(v != TriNull), "IS_NOT_NULL+" + c
		}
	case 4:
		// Boolean CASE WHEN ... THEN ... ELSE ... END
		cs, cv, _ := genBoolExpr(rng, row, depth-1)
		ts, tv, _ := genBoolAtom(rng, row)
		es, ev, _ := genBoolAtom(rng, row)
		res := ev
		if cv == TriTrue {
			res = tv
		}
		return fmt.Sprintf("CASE WHEN (%s) THEN (%s) ELSE (%s) END", cs, ts, es), res, "CASE_BOOL"
	default:
		// COALESCE over nullable boolean expressions.
		ls, lv, _ := genBoolAtom(rng, row)
		rs, rv, _ := genBoolAtom(rng, row)
		res := lv
		if res == TriNull {
			res = rv
		}
		return fmt.Sprintf("COALESCE((%s), (%s))", ls, rs), res, "COALESCE_BOOL"
	}
}

func genBoolAtom(rng *rand.Rand, row StressRow) (string, TriBool, string) {
	switch rng.IntN(14) {
	case 0:
		return genIsNullAtom(rng, row)
	case 1:
		return genBoolColTruthAtom(rng, row)
	case 2:
		return genIntCmpAtom(rng, row)
	case 3:
		return genFloatCmpAtom(rng, row)
	case 4:
		return genTextCmpAtom(rng, row)
	case 5:
		return genLikeAtom(rng, row, false)
	case 6:
		return genLikeAtom(rng, row, true)
	case 7:
		return genInIntAtom(rng, row)
	case 8:
		return genInTextAtom(rng, row)
	case 9:
		return genBetweenIntAtom(rng, row)
	case 10:
		return genArithmeticAtom(rng, row)
	case 11:
		return genCoalesceAtom(rng, row)
	case 12:
		return genCaseScalarAtom(rng, row)
	default:
		return genCastAtom(rng, row)
	}
}

var allStressCols = []string{"id", "grp", "i_val", "f_val", "active", "host", "url", "req_uuid", "body"}

func genIsNullAtom(rng *rand.Rand, row StressRow) (string, TriBool, string) {
	col := allStressCols[rng.IntN(len(allStressCols))]
	isNull := row.colVal(col).isNull()
	if rng.IntN(2) == 0 {
		return col + " IS NULL", triFromBool(isNull), "IS_NULL"
	}
	return col + " IS NOT NULL", triFromBool(!isNull), "IS_NOT_NULL"
}

func genBoolColTruthAtom(rng *rand.Rand, row StressRow) (string, TriBool, string) {
	v := row.colVal("active").asTriBool()
	switch rng.IntN(6) {
	case 0:
		return "active IS TRUE", triFromBool(v == TriTrue), "BOOL_IS_TRUE"
	case 1:
		return "active IS FALSE", triFromBool(v == TriFalse), "BOOL_IS_FALSE"
	case 2:
		return "active IS NOT TRUE", triFromBool(v != TriTrue), "BOOL_IS_NOT_TRUE"
	case 3:
		return "active IS NOT FALSE", triFromBool(v != TriFalse), "BOOL_IS_NOT_FALSE"
	case 4:
		rhs := rng.IntN(2) == 0
		if v == TriNull {
			return fmt.Sprintf("active = %t", rhs), TriNull, "BOOL_EQ"
		}
		return fmt.Sprintf("active = %t", rhs), triFromBool((v == TriTrue) == rhs), "BOOL_EQ"
	default:
		return "active", v, "BOOL_COL"
	}
}

func genIntCmpAtom(rng *rand.Rand, row StressRow) (string, TriBool, string) {
	cols := []string{"id", "grp", "i_val"}
	col := cols[rng.IntN(len(cols))]
	lv := row.colVal(col)
	var rhs int64
	var rhsSQL string
	if rng.IntN(7) == 0 {
		rhsSQL = "NULL"
		op := []string{"=", "<>", "<", "<=", ">", ">="}[rng.IntN(6)]
		if rng.IntN(4) == 0 {
			if rng.IntN(2) == 0 {
				return fmt.Sprintf("%s IS DISTINCT FROM NULL", col), triFromBool(!lv.isNull()), "IS_DISTINCT"
			}
			return fmt.Sprintf("%s IS NOT DISTINCT FROM NULL", col), triFromBool(lv.isNull()), "IS_NOT_DISTINCT"
		}
		return fmt.Sprintf("%s %s %s", col, op, rhsSQL), TriNull, "INT_CMP_NULL"
	}
	switch col {
	case "grp":
		rhs = int64(rng.IntN(7) - 2)
	case "id":
		rhs = int64(rng.IntN(600))
	default:
		choices := []int64{-50, -10, 0, 1000, 1050, 1100, 1160, 100000, 100500}
		rhs = choices[rng.IntN(len(choices))]
		if !lv.isNull() && rng.IntN(2) == 0 {
			rhs = lv.i + int64(rng.IntN(5)-2)
		}
	}
	rhsSQL = strconv.FormatInt(rhs, 10)
	opIdx := rng.IntN(8)
	if opIdx == 6 {
		if lv.isNull() {
			return fmt.Sprintf("%s IS DISTINCT FROM %s", col, rhsSQL), TriTrue, "IS_DISTINCT"
		}
		return fmt.Sprintf("%s IS DISTINCT FROM %s", col, rhsSQL), triFromBool(lv.i != rhs), "IS_DISTINCT"
	}
	if opIdx == 7 {
		if lv.isNull() {
			return fmt.Sprintf("%s IS NOT DISTINCT FROM %s", col, rhsSQL), TriFalse, "IS_NOT_DISTINCT"
		}
		return fmt.Sprintf("%s IS NOT DISTINCT FROM %s", col, rhsSQL), triFromBool(lv.i == rhs), "IS_NOT_DISTINCT"
	}
	op := []string{"=", "<>", "<", "<=", ">", ">="}[opIdx]
	if lv.isNull() {
		return fmt.Sprintf("%s %s %s", col, op, rhsSQL), TriNull, "INT_CMP"
	}
	return fmt.Sprintf("%s %s %s", col, op, rhsSQL), triFromBool(cmpInt(lv.i, rhs, op)), "INT_CMP"
}

func genFloatCmpAtom(rng *rand.Rand, row StressRow) (string, TriBool, string) {
	lv := row.colVal("f_val")
	choices := []float64{-20.0, -12.5, 0.0, 10.25, 25.5, 50.0, 75.75, 100.0}
	rhs := choices[rng.IntN(len(choices))]
	if !lv.isNull() && rng.IntN(2) == 0 {
		rhs = lv.f
	}
	op := []string{"=", "<>", "<", "<=", ">", ">="}[rng.IntN(6)]
	rhsSQL := strconv.FormatFloat(rhs, 'f', -1, 64)
	if strings.IndexByte(rhsSQL, '.') < 0 {
		rhsSQL += ".0"
	}
	if lv.isNull() {
		return fmt.Sprintf("f_val %s %s", op, rhsSQL), TriNull, "FLT_CMP"
	}
	return fmt.Sprintf("f_val %s %s", op, rhsSQL), triFromBool(cmpFloat(lv.f, rhs, op)), "FLT_CMP"
}

func genTextCmpAtom(rng *rand.Rand, row StressRow) (string, TriBool, string) {
	textCols := []string{"host", "url", "req_uuid", "body"}
	col := textCols[rng.IntN(len(textCols))]
	lv := row.colVal(col)
	var rhs string
	if !lv.isNull() && rng.IntN(2) == 0 {
		rhs = lv.s
	} else {
		switch col {
		case "host":
			c := []string{"svc-00.edge.example.net", "svc-01.edge.example.net", "api-00.core.example.net", "NULL", "", "missing.example.net"}
			rhs = c[rng.IntN(len(c))]
		case "url":
			c := []string{"https://api.example.com/v2/items/1/detail?tab=overview", "https://cdn.example.com/v3/assets/6/render?fmt=webp", "https://other.example.com/"}
			rhs = c[rng.IntN(len(c))]
		case "req_uuid":
			if !lv.isNull() {
				rhs = strings.ToLower(lv.s)
			} else {
				rhs = "00000000-0000-0000-0000-000000000000"
			}
		default:
			rhs = "log-entry alpha-0007 beta-0013 gamma-0019 delta-0023 status=WARN"
		}
	}
	op := []string{"=", "<>", "<", "<=", ">", ">="}[rng.IntN(6)]
	sql := fmt.Sprintf("%s %s %s", col, op, sqlQuoteText(rhs))
	if lv.isNull() {
		return sql, TriNull, "TEXT_CMP"
	}
	return sql, triFromBool(cmpStr(lv.s, rhs, op)), "TEXT_CMP"
}

func genLikeAtom(rng *rand.Rand, row StressRow, ilike bool) (string, TriBool, string) {
	textCols := []string{"host", "url", "req_uuid", "body"}
	col := textCols[rng.IntN(len(textCols))]
	lv := row.colVal(col)
	var pat string
	switch col {
	case "host":
		pats := []string{"svc-%", "SVC-%", "%.edge.example.net", "api-__%.core.example.net", "%auth%", "z-high%", "a-low%", "NULL", ""}
		pat = pats[rng.IntN(len(pats))]
	case "url":
		pats := []string{"https://api.example.com/v2/items/%", "HTTPS://API.EXAMPLE.COM/%", "%/detail?tab=overview", "%/assets/%/render%", "https://z.example.org/%", "%missing%"}
		pat = pats[rng.IntN(len(pats))]
	case "req_uuid":
		if !lv.isNull() && len(lv.s) >= 8 && rng.IntN(2) == 0 {
			prefix := lv.s[:4]
			if ilike {
				prefix = strings.ToUpper(prefix)
			} else if rng.IntN(3) == 0 {
				prefix = strings.ToLower(prefix)
			}
			pat = prefix + "%"
		} else {
			pats := []string{"%-____-____-____-%", "a%", "A%", "%00%", "%f", "%F", "________-____-%"}
			pat = pats[rng.IntN(len(pats))]
		}
	default:
		pats := []string{"log-entry%", "%status=ERR", "%STATUS=WARN%", "%alpha-0%", "%retry_ok", "%quote's%", "%under_x%"}
		pat = pats[rng.IntN(len(pats))]
	}
	neg := rng.IntN(3) == 0
	kw := "LIKE"
	cat := "LIKE"
	if ilike {
		kw = "ILIKE"
		cat = "ILIKE"
	}
	if neg {
		kw = "NOT " + kw
		cat = "NOT_" + cat
	}
	sql := fmt.Sprintf("%s %s %s", col, kw, sqlQuoteText(pat))
	if lv.isNull() {
		return sql, TriNull, cat
	}
	matched := matchSQLLike(lv.s, pat, ilike)
	if neg {
		matched = !matched
	}
	return sql, triFromBool(matched), cat
}

// matchSQLLike implements exact SQL LIKE/ILIKE matching with '%' and '_'
// wildcards (no escape character specified; ASCII case-folding for ILIKE).
// All stress data is pure ASCII so byte-level matching matches PostgreSQL C/UTF-8.
func matchSQLLike(s, pat string, foldCase bool) bool {
	if foldCase {
		s = strings.ToLower(s)
		pat = strings.ToLower(pat)
	}
	si, pi := 0, 0
	starIdx, matchIdx := -1, 0
	for si < len(s) {
		if pi < len(pat) && (pat[pi] == '_' || pat[pi] == s[si]) {
			si++
			pi++
		} else if pi < len(pat) && pat[pi] == '%' {
			starIdx = pi
			matchIdx = si
			pi++
		} else if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		} else {
			return false
		}
	}
	for pi < len(pat) && pat[pi] == '%' {
		pi++
	}
	return pi == len(pat)
}

func genInIntAtom(rng *rand.Rand, row StressRow) (string, TriBool, string) {
	cols := []string{"grp", "i_val"}
	col := cols[rng.IntN(len(cols))]
	lv := row.colVal(col)
	neg := rng.IntN(2) == 0
	includeNull := rng.IntN(2) == 0
	listLen := 1 + rng.IntN(4)
	elems := make([]string, 0, listLen+1)
	vals := make([]int64, 0, listLen)
	for i := 0; i < listLen; i++ {
		var v int64
		if col == "grp" {
			v = int64(rng.IntN(6) - 1)
		} else {
			choices := []int64{-10, 0, 1000, 1020, 1050, 1100, 100000}
			v = choices[rng.IntN(len(choices))]
			if i == 0 && !lv.isNull() && rng.IntN(2) == 0 {
				v = lv.i
			}
		}
		vals = append(vals, v)
		elems = append(elems, strconv.FormatInt(v, 10))
	}
	if includeNull {
		elems = append(elems, "NULL")
	}
	kw := "IN"
	cat := "IN_INT"
	if neg {
		kw = "NOT IN"
		cat = "NOT_IN_INT"
	}
	if includeNull {
		cat += "_NULL"
	}
	sql := fmt.Sprintf("%s %s (%s)", col, kw, strings.Join(elems, ", "))
	if lv.isNull() {
		return sql, TriNull, cat
	}
	found := slices.Contains(vals, lv.i)
	var res TriBool
	if found {
		res = TriTrue
	} else if includeNull {
		res = TriNull
	} else {
		res = TriFalse
	}
	if neg {
		res = triNot(res)
	}
	return sql, res, cat
}

func genInTextAtom(rng *rand.Rand, row StressRow) (string, TriBool, string) {
	cols := []string{"host", "req_uuid"}
	col := cols[rng.IntN(len(cols))]
	lv := row.colVal(col)
	neg := rng.IntN(2) == 0
	includeNull := rng.IntN(2) == 0
	var pool []string
	if col == "host" {
		pool = []string{"svc-00.edge.example.net", "svc-01.edge.example.net", "svc-02.edge.example.net", "api-00.core.example.net", "NULL", ""}
	} else {
		pool = []string{"00000000-0000-0000-0000-000000000000", "ffffffff-ffff-ffff-ffff-ffffffffffff"}
		if !lv.isNull() {
			pool = append(pool, lv.s, strings.ToLower(lv.s))
		}
	}
	n := 1 + rng.IntN(3)
	vals := make([]string, 0, n)
	elems := make([]string, 0, n+1)
	for i := 0; i < n; i++ {
		s := pool[rng.IntN(len(pool))]
		vals = append(vals, s)
		elems = append(elems, sqlQuoteText(s))
	}
	if includeNull {
		elems = append(elems, "NULL")
	}
	kw := "IN"
	cat := "IN_TEXT"
	if neg {
		kw = "NOT IN"
		cat = "NOT_IN_TEXT"
	}
	if includeNull {
		cat += "_NULL"
	}
	sql := fmt.Sprintf("%s %s (%s)", col, kw, strings.Join(elems, ", "))
	if lv.isNull() {
		return sql, TriNull, cat
	}
	found := slices.Contains(vals, lv.s)
	var res TriBool
	if found {
		res = TriTrue
	} else if includeNull {
		res = TriNull
	} else {
		res = TriFalse
	}
	if neg {
		res = triNot(res)
	}
	return sql, res, cat
}

func genBetweenIntAtom(rng *rand.Rand, row StressRow) (string, TriBool, string) {
	cols := []string{"grp", "i_val"}
	col := cols[rng.IntN(len(cols))]
	lv := row.colVal(col)
	neg := rng.IntN(2) == 0
	var lo, hi int64
	loNull := rng.IntN(8) == 0
	hiNull := rng.IntN(8) == 0
	if col == "grp" {
		lo = int64(rng.IntN(5) - 1)
		hi = int64(rng.IntN(6))
	} else {
		lo = 990 + int64(rng.IntN(100))
		hi = 1040 + int64(rng.IntN(140))
	}
	if rng.IntN(10) == 0 {
		lo, hi = hi, lo // reversed bounds (always FALSE unless NULL)
	}
	loSQL := strconv.FormatInt(lo, 10)
	if loNull {
		loSQL = "NULL"
	}
	hiSQL := strconv.FormatInt(hi, 10)
	if hiNull {
		hiSQL = "NULL"
	}
	kw := "BETWEEN"
	cat := "BETWEEN"
	if neg {
		kw = "NOT BETWEEN"
		cat = "NOT_BETWEEN"
	}
	sql := fmt.Sprintf("%s %s %s AND %s", col, kw, loSQL, hiSQL)
	// Exact SQL semantics: x BETWEEN lo AND hi === (x >= lo) AND (x <= hi)
	var ge, le TriBool
	if lv.isNull() || loNull {
		ge = TriNull
	} else {
		ge = triFromBool(lv.i >= lo)
	}
	if lv.isNull() || hiNull {
		le = TriNull
	} else {
		le = triFromBool(lv.i <= hi)
	}
	res := triAnd(ge, le)
	if neg {
		res = triNot(res)
	}
	return sql, res, cat
}

func genArithmeticAtom(rng *rand.Rand, row StressRow) (string, TriBool, string) {
	gv := row.colVal("grp")
	iv := row.colVal("i_val")
	op := []string{"+", "-", "*"}[rng.IntN(3)]
	k := int64(rng.IntN(11) - 3)
	if k == 0 && op == "*" {
		k = 2
	}
	cmpOp := []string{"=", "<>", "<", "<=", ">", ">="}[rng.IntN(6)]
	switch rng.IntN(3) {
	case 0:
		rhs := int64(rng.IntN(15) - 5)
		sql := fmt.Sprintf("(grp %s %d) %s %d", op, k, cmpOp, rhs)
		if gv.isNull() {
			return sql, TriNull, "ARITH"
		}
		lhs := evalIntOp(gv.i, k, op)
		return sql, triFromBool(cmpInt(lhs, rhs, cmpOp)), "ARITH"
	case 1:
		rhs := int64(1000 + rng.IntN(200))
		sql := fmt.Sprintf("(i_val %s %d) %s %d", op, k, cmpOp, rhs)
		if iv.isNull() {
			return sql, TriNull, "ARITH"
		}
		lhs := evalIntOp(iv.i, k, op)
		return sql, triFromBool(cmpInt(lhs, rhs, cmpOp)), "ARITH"
	default:
		// Two-column arithmetic expression (propagates NULL if either column is NULL).
		sql := fmt.Sprintf("(i_val %s grp) %s 1050", op, cmpOp)
		if iv.isNull() || gv.isNull() {
			return sql, TriNull, "ARITH_2COL"
		}
		lhs := evalIntOp(iv.i, gv.i, op)
		return sql, triFromBool(cmpInt(lhs, 1050, cmpOp)), "ARITH_2COL"
	}
}

func evalIntOp(a, b int64, op string) int64 {
	switch op {
	case "+":
		return a + b
	case "-":
		return a - b
	default:
		return a * b
	}
}

func genCoalesceAtom(rng *rand.Rand, row StressRow) (string, TriBool, string) {
	switch rng.IntN(3) {
	case 0:
		gv := row.colVal("grp")
		fallback := int64(99)
		rhs := []int64{-1, 0, 2, 99}[rng.IntN(4)]
		op := []string{"=", "<>", ">", "<="}[rng.IntN(4)]
		v := fallback
		if !gv.isNull() {
			v = gv.i
		}
		return fmt.Sprintf("COALESCE(grp, %d) %s %d", fallback, op, rhs), triFromBool(cmpInt(v, rhs, op)), "COALESCE_INT"
	case 1:
		iv := row.colVal("i_val")
		gv := row.colVal("grp")
		rhs := int64(50)
		op := []string{">", "<=", "="}[rng.IntN(3)]
		var v *int64
		if !iv.isNull() {
			t := iv.i
			v = &t
		} else if !gv.isNull() {
			t := gv.i
			v = &t
		}
		sql := fmt.Sprintf("COALESCE(i_val, grp, -1) %s %d", op, rhs)
		if v == nil {
			return sql, triFromBool(cmpInt(-1, rhs, op)), "COALESCE_CHAIN"
		}
		return sql, triFromBool(cmpInt(*v, rhs, op)), "COALESCE_CHAIN"
	default:
		hv := row.colVal("host")
		fallback := "missing"
		pat := []string{"svc-%", "missing", "%.edge.example.net"}[rng.IntN(3)]
		s := fallback
		if !hv.isNull() {
			s = hv.s
		}
		return fmt.Sprintf("COALESCE(host, '%s') LIKE '%s'", fallback, pat), triFromBool(matchSQLLike(s, pat, false)), "COALESCE_LIKE"
	}
}

func genCaseScalarAtom(rng *rand.Rand, row StressRow) (string, TriBool, string) {
	gv := row.colVal("grp")
	if rng.IntN(2) == 0 {
		rhs := int64(10)
		sql := "CASE WHEN grp IS NULL THEN 0 WHEN grp < 2 THEN 10 ELSE 20 END = " + strconv.FormatInt(rhs, 10)
		var v int64
		if gv.isNull() {
			v = 0
		} else if gv.i < 2 {
			v = 10
		} else {
			v = 20
		}
		return sql, triFromBool(v == rhs), "CASE_SCALAR"
	}
	// CASE with a NULL ELSE branch.
	op := []string{">", "="}[rng.IntN(2)]
	sql := fmt.Sprintf("CASE WHEN active IS TRUE THEN 100 WHEN active IS FALSE THEN 0 ELSE NULL END %s 50", op)
	av := row.colVal("active").asTriBool()
	if av == TriNull {
		return sql, TriNull, "CASE_NULL"
	}
	v := int64(0)
	if av == TriTrue {
		v = 100
	}
	return sql, triFromBool(cmpInt(v, 50, op)), "CASE_NULL"
}

func genCastAtom(rng *rand.Rand, row StressRow) (string, TriBool, string) {
	switch rng.IntN(5) {
	case 0:
		gv := row.colVal("grp")
		rhs := strconv.FormatInt(int64(rng.IntN(5)), 10)
		sql := fmt.Sprintf("CAST(grp AS TEXT) = '%s'", rhs)
		if gv.isNull() {
			return sql, TriNull, "CAST_TEXT"
		}
		return sql, triFromBool(strconv.FormatInt(gv.i, 10) == rhs), "CAST_TEXT"
	case 1:
		gv := row.colVal("grp")
		fv := row.colVal("f_val")
		op := []string{"<", "<=", ">", ">="}[rng.IntN(4)]
		sql := fmt.Sprintf("CAST(grp AS DOUBLE PRECISION) %s f_val", op)
		if gv.isNull() || fv.isNull() {
			return sql, TriNull, "CAST_FLOAT"
		}
		return sql, triFromBool(cmpFloat(float64(gv.i), fv.f, op)), "CAST_FLOAT"
	case 2:
		av := row.colVal("active")
		target := []string{"true", "false"}[rng.IntN(2)]
		sql := fmt.Sprintf("CAST(active AS TEXT) = '%s'", target)
		if av.isNull() {
			return sql, TriNull, "CAST_BOOL_TEXT"
		}
		s := "false"
		if av.b {
			s = "true"
		}
		return sql, triFromBool(s == target), "CAST_BOOL_TEXT"
	case 3:
		iv := row.colVal("i_val")
		pat := []string{"10%", "-%", "50%", "0", "%0"}[rng.IntN(5)]
		sql := fmt.Sprintf("CAST(i_val AS TEXT) LIKE '%s'", pat)
		if iv.isNull() {
			return sql, TriNull, "CAST_INT_LIKE"
		}
		return sql, triFromBool(matchSQLLike(strconv.FormatInt(iv.i, 10), pat, false)), "CAST_INT_LIKE"
	default:
		fv := row.colVal("f_val")
		sql := "COALESCE(f_val, -1.0) >= 0.0"
		v := -1.0
		if !fv.isNull() {
			v = fv.f
		}
		return sql, triFromBool(v >= 0.0), "COALESCE_FLT"
	}
}

func cmpInt(a, b int64, op string) bool {
	switch op {
	case "=":
		return a == b
	case "<>":
		return a != b
	case "<":
		return a < b
	case "<=":
		return a <= b
	case ">":
		return a > b
	case ">=":
		return a >= b
	default:
		return false
	}
}

func cmpFloat(a, b float64, op string) bool {
	if math.IsNaN(a) || math.IsNaN(b) {
		return op == "<>"
	}
	switch op {
	case "=":
		return a == b
	case "<>":
		return a != b
	case "<":
		return a < b
	case "<=":
		return a <= b
	case ">":
		return a > b
	case ">=":
		return a >= b
	default:
		return false
	}
}

func cmpStr(a, b, op string) bool {
	switch op {
	case "=":
		return a == b
	case "<>":
		return a != b
	case "<":
		return a < b
	case "<=":
		return a <= b
	case ">":
		return a > b
	case ">=":
		return a >= b
	default:
		return false
	}
}

// PQSViolation captures a PQS pivot-containment or PG-oracle failure.
type PQSViolation struct {
	Seed        uint64           `json:"seed"`
	StorageMode TableStorageMode `json:"storage_mode"`
	Kind        string           `json:"kind"` // "pqs_pivot", "pqs_model_pg", "pg_diff", "error_mismatch"
	Category    string           `json:"category"`
	PivotID     int64            `json:"pivot_id"`
	Expected    string           `json:"expected"`
	Predicate   string           `json:"predicate"`
	Minimized   string           `json:"minimized,omitempty"`
	SQL         string           `json:"sql"`
	Reason      string           `json:"reason"`
	VibePresent bool             `json:"vibe_present"`
	PGPresent   *bool            `json:"pg_present,omitempty"`
}

// PQSReport summarizes a PQS run on one storage mode.
type PQSReport struct {
	StorageMode     TableStorageMode `json:"storage_mode"`
	ChecksRun       int              `json:"checks_run"`
	Passed          int              `json:"passed"`
	BothErrored     int              `json:"both_errored"`
	PivotViolations int              `json:"pivot_violations"`
	ModelMismatch   int              `json:"model_mismatch"`
	PGChecked       int              `json:"pg_checked"`
	PGViolations    int              `json:"pg_violations"`
	ViolationCount  int              `json:"violation_count"`
	Violations      []PQSViolation   `json:"violations,omitempty"`
}

// PQSConfig configures a Pivoted Query Synthesis run.
type PQSConfig struct {
	Seed          uint64
	Table         string
	PGTable       string
	Mode          TableStorageMode
	Predicates    []PQSPredicate
	PGClient      *Client
	Timeout       time.Duration
	MaxViolations int
	Minimize      bool
	// CheckFullScan forces SELECT id FROM t WHERE (P) (default true) instead of
	// adding AND id = pivot.id, so WSK1 block skip and compressed scan paths run.
	CheckFullScan bool
}

// RunPQS executes every synthesized predicate P against VibeDB and asserts
// the pivot row r appears in the query result iff Expected == TriTrue.
// When PGClient is non-nil, it also verifies the Go 3VL model against PG 18.6
// and cross-checks the full returned ID set between VibeDB and PG 18.6.
func RunPQS(ctx context.Context, vibeClient *Client, cfg PQSConfig) (*PQSReport, error) {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}
	if cfg.MaxViolations <= 0 {
		cfg.MaxViolations = 20
	}
	if cfg.PGTable == "" {
		cfg.PGTable = cfg.Table
	}
	report := &PQSReport{StorageMode: cfg.Mode}

	execIDs := func(client *Client, table, pred string, pivotID int64, filterPK bool) (map[int64]bool, *PGError, error) {
		var sql string
		if filterPK {
			sql = fmt.Sprintf("SELECT id FROM %s WHERE (%s) AND id = %d", table, pred, pivotID)
		} else {
			sql = fmt.Sprintf("SELECT id FROM %s WHERE (%s)", table, pred)
		}
		res, err := execWithTimeout(ctx, cfg.Timeout, client, sql)
		if err != nil {
			return nil, nil, err
		}
		if res.Err != nil {
			return nil, res.Err, nil
		}
		ids := make(map[int64]bool, len(res.Rows))
		for _, row := range res.Rows {
			if len(row) == 0 || row[0].Null {
				continue
			}
			id, err := strconv.ParseInt(strings.TrimSpace(string(row[0].Raw)), 10, 64)
			if err != nil {
				return nil, nil, fmt.Errorf("parse id %q: %w", string(row[0].Raw), err)
			}
			ids[id] = true
		}
		return ids, nil, nil
	}

	for idx, p := range cfg.Predicates {
		report.ChecksRun++
		filterPK := !cfg.CheckFullScan && idx%5 == 0
		sql := fmt.Sprintf("SELECT id FROM %s WHERE (%s)", cfg.Table, p.SQL)
		if filterPK {
			sql = fmt.Sprintf("SELECT id FROM %s WHERE (%s) AND id = %d", cfg.Table, p.SQL, p.PivotRow.ID)
		}

		vibeIDs, vibeErr, err := execIDs(vibeClient, cfg.Table, p.SQL, p.PivotRow.ID, filterPK)
		if err != nil {
			return report, fmt.Errorf("pqs vibedb transport error: %w", err)
		}

		var pgIDs map[int64]bool
		var pgErr *PGError
		hasPG := cfg.PGClient != nil
		if hasPG {
			pgIDs, pgErr, err = execIDs(cfg.PGClient, cfg.PGTable, p.SQL, p.PivotRow.ID, filterPK)
			if err != nil {
				return report, fmt.Errorf("pqs pg transport error: %w", err)
			}
			report.PGChecked++
		}

		if vibeErr != nil || pgErr != nil {
			if hasPG && vibeErr != nil && pgErr != nil {
				report.BothErrored++
				continue
			}
			var pgPresent *bool
			report.PGViolations++
			if len(report.Violations) < cfg.MaxViolations {
				report.Violations = append(report.Violations, PQSViolation{
					Seed:        cfg.Seed,
					StorageMode: cfg.Mode,
					Kind:        "error_mismatch",
					Category:    p.Category,
					PivotID:     p.PivotRow.ID,
					Expected:    p.Expected.String(),
					Predicate:   p.SQL,
					SQL:         sql,
					Reason:      fmt.Sprintf("error mismatch: vibeErr=%v pgErr=%v", vibeErr, pgErr),
					PGPresent:   pgPresent,
				})
			}
			continue
		}

		wantPresent := p.Expected == TriTrue
		vibePresent := vibeIDs[p.PivotRow.ID]

		if hasPG {
			pgPresent := pgIDs[p.PivotRow.ID]
			if pgPresent != wantPresent {
				// Our Go 3VL model disagreed with real PostgreSQL 18.6.
				// Report honestly as model_mismatch rather than blaming VibeDB!
				report.ModelMismatch++
				if len(report.Violations) < cfg.MaxViolations {
					pp := pgPresent
					report.Violations = append(report.Violations, PQSViolation{
						Seed:        cfg.Seed,
						StorageMode: cfg.Mode,
						Kind:        "pqs_model_pg",
						Category:    p.Category,
						PivotID:     p.PivotRow.ID,
						Expected:    p.Expected.String(),
						Predicate:   p.SQL,
						SQL:         sql,
						Reason:      fmt.Sprintf("PQS 3VL model predicted present=%v but PG 18.6 returned present=%v", wantPresent, pgPresent),
						VibePresent: vibePresent,
						PGPresent:   &pp,
					})
				}
				continue
			}
			if !mapsEqualBool(vibeIDs, pgIDs) {
				report.PGViolations++
				if len(report.Violations) < cfg.MaxViolations {
					pp := pgPresent
					minPred := p.SQL
					if cfg.Minimize {
						minPred = MinimizeBooleanPredicate(p.SQL, func(cand string) bool {
							vIDs, ve, e1 := execIDs(vibeClient, cfg.Table, cand, p.PivotRow.ID, false)
							pIDs, pe, e2 := execIDs(cfg.PGClient, cfg.PGTable, cand, p.PivotRow.ID, false)
							return e1 == nil && e2 == nil && ve == nil && pe == nil && !mapsEqualBool(vIDs, pIDs)
						})
					}
					report.Violations = append(report.Violations, PQSViolation{
						Seed:        cfg.Seed,
						StorageMode: cfg.Mode,
						Kind:        "pg_diff",
						Category:    p.Category,
						PivotID:     p.PivotRow.ID,
						Expected:    p.Expected.String(),
						Predicate:   p.SQL,
						Minimized:   minPred,
						SQL:         sql,
						Reason:      fmt.Sprintf("id set mismatch: VibeDB=%d rows vs PG=%d rows (vibePresent=%v pgPresent=%v)", len(vibeIDs), len(pgIDs), vibePresent, pgPresent),
						VibePresent: vibePresent,
						PGPresent:   &pp,
					})
				}
				continue
			}
		}

		if vibePresent != wantPresent {
			report.PivotViolations++
			if len(report.Violations) < cfg.MaxViolations {
				var pp *bool
				if hasPG {
					b := pgIDs[p.PivotRow.ID]
					pp = &b
				}
				report.Violations = append(report.Violations, PQSViolation{
					Seed:        cfg.Seed,
					StorageMode: cfg.Mode,
					Kind:        "pqs_pivot",
					Category:    p.Category,
					PivotID:     p.PivotRow.ID,
					Expected:    p.Expected.String(),
					Predicate:   p.SQL,
					SQL:         sql,
					Reason:      fmt.Sprintf("PQS pivot %d expected present=%v (P(r)=%s) but VibeDB returned present=%v", p.PivotRow.ID, wantPresent, p.Expected, vibePresent),
					VibePresent: vibePresent,
					PGPresent:   pp,
				})
			}
			continue
		}

		report.Passed++
	}

	report.ViolationCount = report.PivotViolations + report.PGViolations + report.ModelMismatch
	return report, nil
}

func mapsEqualBool(a, b map[int64]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}
