package sqloracle

import (
	"bytes"
	stdsql "database/sql"
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// Discrepancy describes an oracle invariant violation with a copy-pasteable
// minimal SQL reproducer.
type Discrepancy struct {
	Oracle  string
	Seed    uint64
	DDL     []string
	Inserts []string
	Queries []string
	Detail  string
}

func (d *Discrepancy) Error() string {
	return d.Reproducer()
}

// Reproducer formats a copy-pasteable SQL script that reproduces the discrepancy.
func (d *Discrepancy) Reproducer() string {
	var b strings.Builder
	fmt.Fprintf(&b, "SQL oracle discrepancy [%s] seed=0x%016x\n", d.Oracle, d.Seed)
	if d.Detail != "" {
		fmt.Fprintf(&b, "Detail: %s\n", d.Detail)
	}
	b.WriteString("\n-- Minimal SQL reproducer:\n")
	for _, stmt := range d.DDL {
		b.WriteString(stmt)
		b.WriteString(";\n")
	}
	for _, stmt := range d.Inserts {
		b.WriteString(stmt)
		b.WriteString(";\n")
	}
	b.WriteString("\n-- Failing oracle queries:\n")
	for _, q := range d.Queries {
		b.WriteString(q)
		b.WriteString(";\n")
	}
	return b.String()
}

// ExecSchema executes all DDL and INSERT statements in schema against db.
// Inserts are executed inside a single transaction to avoid per-row fsync
// overhead while keeping every statement individually reproducible.
func ExecSchema(db *stdsql.DB, schema Schema) error {
	for _, stmt := range schema.DDL {
		if _, err := db.Exec(stmt); err != nil {
			return fmt.Errorf("seed=0x%016x DDL failed: %s: %w", schema.Seed, stmt, err)
		}
	}
	if len(schema.Inserts) == 0 {
		return nil
	}
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("seed=0x%016x begin insert tx: %w", schema.Seed, err)
	}
	for _, stmt := range schema.Inserts {
		if _, err := tx.Exec(stmt); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("seed=0x%016x INSERT failed: %s: %w", schema.Seed, stmt, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("seed=0x%016x commit insert tx: %w", schema.Seed, err)
	}
	return nil
}

// canonicalRow encodes a row's typed cells into a collision-free string key.
type canonicalRow string

func encodeCellInto(dst []byte, v any) []byte {
	switch x := v.(type) {
	case nil:
		return append(dst, 'N')
	case bool:
		if x {
			return append(dst, "B:1"...)
		}
		return append(dst, "B:0"...)
	case int64:
		dst = append(dst, "I:"...)
		return strconv.AppendInt(dst, x, 10)
	case float64:
		dst = append(dst, "F:"...)
		return strconv.AppendFloat(dst, x, 'g', -1, 64)
	case []byte:
		dst = append(dst, "S:"...)
		dst = strconv.AppendInt(dst, int64(len(x)), 10)
		dst = append(dst, ':')
		return append(dst, x...)
	case string:
		dst = append(dst, "S:"...)
		dst = strconv.AppendInt(dst, int64(len(x)), 10)
		dst = append(dst, ':')
		return append(dst, x...)
	default:
		s := fmt.Sprint(x)
		dst = append(dst, "O:"...)
		dst = strconv.AppendInt(dst, int64(len(s)), 10)
		dst = append(dst, ':')
		return append(dst, s...)
	}
}

func encodeCell(v any) string {
	return string(encodeCellInto(nil, v))
}

func encodeRow(vals []any) canonicalRow {
	var buf []byte
	for i, v := range vals {
		if i > 0 {
			buf = append(buf, '|')
		}
		buf = encodeCellInto(buf, v)
	}
	return canonicalRow(buf)
}

// queryRows executes query and returns rows both as raw cell slices and
// canonical encoded keys. All []byte values are copied immediately.
func queryRows(db *stdsql.DB, query string) ([][]any, []canonicalRow, error) {
	rows, err := db.Query(query)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil, nil, err
	}
	n := len(cols)
	var rawRows [][]any
	var keys []canonicalRow

	scanVals := make([]any, n)
	scanPtrs := make([]any, n)
	for i := range scanVals {
		scanPtrs[i] = &scanVals[i]
	}

	for rows.Next() {
		for i := range scanVals {
			scanVals[i] = nil
		}
		if err := rows.Scan(scanPtrs...); err != nil {
			return nil, nil, err
		}
		copied := make([]any, n)
		for i, v := range scanVals {
			if bs, ok := v.([]byte); ok {
				cp := make([]byte, len(bs))
				copy(cp, bs)
				copied[i] = cp
			} else {
				copied[i] = v
			}
		}
		rawRows = append(rawRows, copied)
		keys = append(keys, encodeRow(copied))
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return rawRows, keys, nil
}

func multisetEqual(a, b []canonicalRow) (bool, string) {
	if len(a) != len(b) {
		return false, fmt.Sprintf("row count mismatch: got %d vs %d", len(a), len(b))
	}
	var ca, cb bytemap.Table[int]
	ca.Reserve(len(a))
	for _, r := range a {
		if p, ok := ca.GetPtrString(string(r)); ok {
			*p++
		} else {
			ca.PutString(string(r), 1)
		}
	}
	cb.Reserve(len(b))
	for _, r := range b {
		if p, ok := cb.GetPtrString(string(r)); ok {
			*p++
		} else {
			cb.PutString(string(r), 1)
		}
	}
	var mismatch string
	ca.Iterate(func(k []byte, va int) bool {
		vb, _ := cb.Get(k)
		if va != vb {
			mismatch = fmt.Sprintf("row %q count mismatch: left=%d right=%d", k, va, vb)
			return false
		}
		return true
	})
	if mismatch != "" {
		return false, mismatch
	}
	cb.Iterate(func(k []byte, vb int) bool {
		va, _ := ca.Get(k)
		if va != vb {
			mismatch = fmt.Sprintf("row %q count mismatch: left=%d right=%d", k, va, vb)
			return false
		}
		return true
	})
	if mismatch != "" {
		return false, mismatch
	}
	return true, ""
}

func orderedEqual(a, b []canonicalRow) (bool, string) {
	if len(a) != len(b) {
		return false, fmt.Sprintf("ordered row count mismatch: got %d vs %d", len(a), len(b))
	}
	for i := range a {
		if a[i] != b[i] {
			return false, fmt.Sprintf("ordered row[%d] mismatch: left=%q right=%q", i, a[i], b[i])
		}
	}
	return true, ""
}

func projectionList(tbl Table, qualified bool) string {
	cols := make([]string, len(tbl.Columns))
	for i, c := range tbl.Columns {
		if qualified {
			cols[i] = tbl.Name + "." + c.Name
		} else {
			cols[i] = c.Name
		}
	}
	return strings.Join(cols, ", ")
}

// CheckTLP executes the Ternary Logic Partitioning oracle on a single table:
// bag(WHERE (P)) + bag(WHERE NOT (P)) + bag(WHERE (P) IS NULL) == bag(unfiltered).
func CheckTLP(db *stdsql.DB, schema Schema, tbl Table, pred Predicate) error {
	proj := projectionList(tbl, false)
	qAll := fmt.Sprintf("SELECT %s FROM %s", proj, tbl.Name)
	qTrue := fmt.Sprintf("SELECT %s FROM %s WHERE (%s)", proj, tbl.Name, pred.SQL)
	qFalse := fmt.Sprintf("SELECT %s FROM %s WHERE NOT (%s)", proj, tbl.Name, pred.SQL)
	qNull := fmt.Sprintf("SELECT %s FROM %s WHERE (%s)", proj, tbl.Name, pred.NullSQL)
	queries := []string{qAll, qTrue, qFalse, qNull}

	_, rAll, err := queryRows(db, qAll)
	if err != nil {
		return &Discrepancy{Oracle: "TLP", Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("unfiltered query error: %v", err)}
	}
	_, rTrue, err := queryRows(db, qTrue)
	if err != nil {
		return &Discrepancy{Oracle: "TLP", Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("WHERE (P) error: %v", err)}
	}
	_, rFalse, err := queryRows(db, qFalse)
	if err != nil {
		return &Discrepancy{Oracle: "TLP", Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("WHERE NOT (P) error: %v", err)}
	}
	_, rNull, err := queryRows(db, qNull)
	if err != nil {
		return &Discrepancy{Oracle: "TLP", Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("WHERE (P) IS NULL error: %v", err)}
	}

	combined := make([]canonicalRow, 0, len(rTrue)+len(rFalse)+len(rNull))
	combined = append(combined, rTrue...)
	combined = append(combined, rFalse...)
	combined = append(combined, rNull...)

	if ok, detail := multisetEqual(rAll, combined); !ok {
		return &Discrepancy{
			Oracle:  "TLP",
			Seed:    schema.Seed,
			DDL:     schema.DDL,
			Inserts: schema.Inserts,
			Queries: queries,
			Detail:  fmt.Sprintf("%s (all=%d, true=%d, false=%d, null=%d)", detail, len(rAll), len(rTrue), len(rFalse), len(rNull)),
		}
	}
	return nil
}

// groupAgg holds exact aggregate state for one GROUP BY key.
type groupAgg struct {
	count int64
	sum   *big.Rat // nil if all values were NULL
	min   *big.Rat // nil if all values were NULL
	max   *big.Rat // nil if all values were NULL
}

func parseExactRat(v any) (*big.Rat, bool, error) {
	switch x := v.(type) {
	case nil:
		return nil, false, nil
	case int64:
		return new(big.Rat).SetInt64(x), true, nil
	case []byte:
		r, ok := new(big.Rat).SetString(string(x))
		if !ok {
			return nil, false, fmt.Errorf("invalid numeric value %q", string(x))
		}
		return r, true, nil
	case string:
		r, ok := new(big.Rat).SetString(x)
		if !ok {
			return nil, false, fmt.Errorf("invalid numeric value %q", x)
		}
		return r, true, nil
	case float64:
		r := new(big.Rat).SetFloat64(x)
		if r == nil {
			return nil, false, fmt.Errorf("non-finite float64 %v", x)
		}
		return r, true, nil
	default:
		return nil, false, fmt.Errorf("unexpected numeric type %T (%v)", v, v)
	}
}

func parseInt64(v any) (int64, error) {
	switch x := v.(type) {
	case int64:
		return x, nil
	case []byte:
		return strconv.ParseInt(string(x), 10, 64)
	case string:
		return strconv.ParseInt(x, 10, 64)
	default:
		return 0, fmt.Errorf("expected int64, got %T (%v)", v, v)
	}
}

type groupAggTable struct {
	index  bytemap.Table[uint32]
	values []groupAgg
}

func encodeGroupKeyInto(dst []byte, v any, colType ColType) ([]byte, error) {
	if v == nil {
		return append(dst, 'N'), nil
	}
	if colType == ColNumeric || colType == ColInteger {
		r, ok, err := parseExactRat(v)
		if err != nil {
			return dst, err
		}
		if !ok {
			return append(dst, 'N'), nil
		}
		dst = append(dst, "Q:"...)
		return append(dst, r.RatString()...), nil
	}
	return encodeCellInto(dst, v), nil
}

func mergeGroupRows(dst *groupAggTable, rows [][]any, groupColType ColType) error {
	var keyBuf []byte
	for _, row := range rows {
		if len(row) != 5 {
			return fmt.Errorf("expected 5 aggregate columns, got %d", len(row))
		}
		var err error
		keyBuf, err = encodeGroupKeyInto(keyBuf[:0], row[0], groupColType)
		if err != nil {
			return fmt.Errorf("GROUP BY key parse: %w", err)
		}
		cnt, err := parseInt64(row[1])
		if err != nil {
			return fmt.Errorf("COUNT(*) parse: %w", err)
		}
		sVal, sOK, err := parseExactRat(row[2])
		if err != nil {
			return fmt.Errorf("SUM parse: %w", err)
		}
		minVal, minOK, err := parseExactRat(row[3])
		if err != nil {
			return fmt.Errorf("MIN parse: %w", err)
		}
		maxVal, maxOK, err := parseExactRat(row[4])
		if err != nil {
			return fmt.Errorf("MAX parse: %w", err)
		}

		idx, ok := dst.index.Get(keyBuf)
		if !ok {
			idx = uint32(len(dst.values))
			dst.values = append(dst.values, groupAgg{})
			dst.index.Put(keyBuf, idx)
		}
		acc := &dst.values[idx]
		acc.count += cnt
		if sOK {
			if acc.sum == nil {
				acc.sum = new(big.Rat).Set(sVal)
			} else {
				acc.sum.Add(acc.sum, sVal)
			}
		}
		if minOK {
			if acc.min == nil || minVal.Cmp(acc.min) < 0 {
				acc.min = new(big.Rat).Set(minVal)
			}
		}
		if maxOK {
			if acc.max == nil || maxVal.Cmp(acc.max) > 0 {
				acc.max = new(big.Rat).Set(maxVal)
			}
		}
	}
	return nil
}

func ratEqual(a, b *big.Rat) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.Cmp(b) == 0
}

func formatRat(r *big.Rat) string {
	if r == nil {
		return "NULL"
	}
	return r.RatString()
}

func groupMapsEqual(wantMap, gotMap *groupAggTable) (bool, string) {
	if wantMap.index.Len() != gotMap.index.Len() {
		return false, fmt.Sprintf("group count mismatch: left=%d right=%d", wantMap.index.Len(), gotMap.index.Len())
	}
	type keyRef struct {
		key []byte
		idx uint32
	}
	keys := make([]keyRef, 0, wantMap.index.Len())
	wantMap.index.Iterate(func(k []byte, idx uint32) bool {
		keys = append(keys, keyRef{key: k, idx: idx})
		return true
	})
	slices.SortFunc(keys, func(a, b keyRef) int {
		return bytes.Compare(a.key, b.key)
	})
	for _, kr := range keys {
		w := &wantMap.values[kr.idx]
		gIdx, ok := gotMap.index.Get(kr.key)
		if !ok {
			return false, fmt.Sprintf("group %q missing in right result", kr.key)
		}
		g := &gotMap.values[gIdx]
		if w.count != g.count || !ratEqual(w.sum, g.sum) || !ratEqual(w.min, g.min) || !ratEqual(w.max, g.max) {
			return false, fmt.Sprintf("group %q mismatch: left=(cnt=%d sum=%s min=%s max=%s) right=(cnt=%d sum=%s min=%s max=%s)",
				kr.key, w.count, formatRat(w.sum), formatRat(w.min), formatRat(w.max),
				g.count, formatRat(g.sum), formatRat(g.min), formatRat(g.max))
		}
	}
	return true, ""
}

// CheckTLPGroupBy verifies TLP with GROUP BY / COUNT(*) / SUM / MIN / MAX.
func CheckTLPGroupBy(db *stdsql.DB, schema Schema, tbl Table, groupCol, aggCol Column, pred Predicate) error {
	sel := fmt.Sprintf("SELECT %s, COUNT(*), SUM(%s), MIN(%s), MAX(%s) FROM %s",
		groupCol.Name, aggCol.Name, aggCol.Name, aggCol.Name, tbl.Name)
	gb := " GROUP BY " + groupCol.Name

	qAll := sel + gb
	qTrue := fmt.Sprintf("%s WHERE (%s)%s", sel, pred.SQL, gb)
	qFalse := fmt.Sprintf("%s WHERE NOT (%s)%s", sel, pred.SQL, gb)
	qNull := fmt.Sprintf("%s WHERE (%s)%s", sel, pred.NullSQL, gb)
	queries := []string{qAll, qTrue, qFalse, qNull}

	rAll, _, err := queryRows(db, qAll)
	if err != nil {
		return &Discrepancy{Oracle: "TLP-GroupBy", Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("unfiltered GROUP BY error: %v", err)}
	}
	rTrue, _, err := queryRows(db, qTrue)
	if err != nil {
		return &Discrepancy{Oracle: "TLP-GroupBy", Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("WHERE (P) GROUP BY error: %v", err)}
	}
	rFalse, _, err := queryRows(db, qFalse)
	if err != nil {
		return &Discrepancy{Oracle: "TLP-GroupBy", Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("WHERE NOT (P) GROUP BY error: %v", err)}
	}
	rNull, _, err := queryRows(db, qNull)
	if err != nil {
		return &Discrepancy{Oracle: "TLP-GroupBy", Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("WHERE (P) IS NULL GROUP BY error: %v", err)}
	}

	var wantMap groupAggTable
	if err := mergeGroupRows(&wantMap, rAll, groupCol.Type); err != nil {
		return &Discrepancy{Oracle: "TLP-GroupBy", Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("unfiltered parse error: %v", err)}
	}
	var gotMap groupAggTable
	for _, part := range [][][]any{rTrue, rFalse, rNull} {
		if err := mergeGroupRows(&gotMap, part, groupCol.Type); err != nil {
			return &Discrepancy{Oracle: "TLP-GroupBy", Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("partition parse error: %v", err)}
		}
	}

	if ok, detail := groupMapsEqual(&wantMap, &gotMap); !ok {
		return &Discrepancy{
			Oracle:  "TLP-GroupBy",
			Seed:    schema.Seed,
			DDL:     schema.DDL,
			Inserts: schema.Inserts,
			Queries: queries,
			Detail:  detail,
		}
	}
	return nil
}

// CheckTLPJoin verifies TLP over an INNER JOIN or LEFT JOIN between two tables.
func CheckTLPJoin(db *stdsql.DB, schema Schema, left, right Table, joinType string, leftCol, rightCol Column, pred Predicate) error {
	proj := projectionList(left, true) + ", " + projectionList(right, true)
	from := fmt.Sprintf("%s %s %s ON %s.%s = %s.%s",
		left.Name, joinType, right.Name, left.Name, leftCol.Name, right.Name, rightCol.Name)

	qAll := fmt.Sprintf("SELECT %s FROM %s", proj, from)
	qTrue := fmt.Sprintf("SELECT %s FROM %s WHERE (%s)", proj, from, pred.SQL)
	qFalse := fmt.Sprintf("SELECT %s FROM %s WHERE NOT (%s)", proj, from, pred.SQL)
	qNull := fmt.Sprintf("SELECT %s FROM %s WHERE (%s)", proj, from, pred.NullSQL)
	queries := []string{qAll, qTrue, qFalse, qNull}

	_, rAll, err := queryRows(db, qAll)
	if err != nil {
		return &Discrepancy{Oracle: "TLP-" + joinType, Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("unfiltered join error: %v", err)}
	}
	_, rTrue, err := queryRows(db, qTrue)
	if err != nil {
		return &Discrepancy{Oracle: "TLP-" + joinType, Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("WHERE (P) join error: %v", err)}
	}
	_, rFalse, err := queryRows(db, qFalse)
	if err != nil {
		return &Discrepancy{Oracle: "TLP-" + joinType, Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("WHERE NOT (P) join error: %v", err)}
	}
	_, rNull, err := queryRows(db, qNull)
	if err != nil {
		return &Discrepancy{Oracle: "TLP-" + joinType, Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("WHERE (P) IS NULL join error: %v", err)}
	}

	combined := make([]canonicalRow, 0, len(rTrue)+len(rFalse)+len(rNull))
	combined = append(combined, rTrue...)
	combined = append(combined, rFalse...)
	combined = append(combined, rNull...)

	if ok, detail := multisetEqual(rAll, combined); !ok {
		return &Discrepancy{
			Oracle:  "TLP-" + joinType,
			Seed:    schema.Seed,
			DDL:     schema.DDL,
			Inserts: schema.Inserts,
			Queries: queries,
			Detail:  fmt.Sprintf("%s (all=%d, true=%d, false=%d, null=%d)", detail, len(rAll), len(rTrue), len(rFalse), len(rNull)),
		}
	}
	return nil
}

// CheckNoREC compares the optimized WHERE count against an unoptimized full-scan
// CASE WHEN count evaluated in a derived-table projection.
func CheckNoREC(db *stdsql.DB, schema Schema, tbl Table, pred Predicate) error {
	qOpt := fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE (%s)", tbl.Name, pred.SQL)
	qRef := fmt.Sprintf("SELECT COALESCE(SUM(v), 0) FROM (SELECT CASE WHEN (%s) THEN 1 ELSE 0 END AS v FROM %s) AS sub", pred.SQL, tbl.Name)
	queries := []string{qOpt, qRef}

	rOpt, _, err := queryRows(db, qOpt)
	if err != nil {
		return &Discrepancy{Oracle: "NoREC", Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("optimized query error: %v", err)}
	}
	rRef, _, err := queryRows(db, qRef)
	if err != nil {
		return &Discrepancy{Oracle: "NoREC", Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("reference query error: %v", err)}
	}
	if len(rOpt) != 1 || len(rOpt[0]) != 1 || len(rRef) != 1 || len(rRef[0]) != 1 {
		return &Discrepancy{Oracle: "NoREC", Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("unexpected scalar row shape: opt=%v ref=%v", rOpt, rRef)}
	}
	optCount, err := parseInt64(rOpt[0][0])
	if err != nil {
		return &Discrepancy{Oracle: "NoREC", Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("parse opt count: %v", err)}
	}
	refCount, err := parseInt64(rRef[0][0])
	if err != nil {
		return &Discrepancy{Oracle: "NoREC", Seed: schema.Seed, DDL: schema.DDL, Inserts: schema.Inserts, Queries: queries, Detail: fmt.Sprintf("parse ref count: %v", err)}
	}
	if optCount != refCount {
		return &Discrepancy{
			Oracle:  "NoREC",
			Seed:    schema.Seed,
			DDL:     schema.DDL,
			Inserts: schema.Inserts,
			Queries: queries,
			Detail:  fmt.Sprintf("COUNT mismatch: optimized=%d reference=%d", optCount, refCount),
		}
	}
	return nil
}

// RunTLPSeed generates a schema from seed and runs queriesPerSeed TLP checks
// covering basic WHERE, GROUP BY aggregates, and INNER/LEFT JOINs.
func RunTLPSeed(db *stdsql.DB, seed uint64, queriesPerSeed int) error {
	gen := NewGenerator(seed)
	schema := gen.GenerateSchema(2, 3)
	if err := ExecSchema(db, schema); err != nil {
		return err
	}

	for q := 0; q < queriesPerSeed; q++ {
		tbl := schema.Tables[q%len(schema.Tables)]
		switch q % 4 {
		case 0, 1:
			var pred Predicate
			if q%3 == 0 {
				pred = gen.GenerateIndexTargetedPredicate(tbl, false)
			} else {
				pred = gen.GeneratePredicate([]Table{tbl}, false, 2)
			}
			if err := CheckTLP(db, schema, tbl, pred); err != nil {
				return err
			}
		case 2:
			groupCol := gen.PickAnyColumn(tbl)
			aggCol, ok := gen.PickColumn(tbl, ColNumeric)
			if !ok || gen.rng.IntN(2) == 0 {
				aggCol, _ = gen.PickColumn(tbl, ColInteger)
			}
			var pred Predicate
			if gen.rng.IntN(3) == 0 {
				pred = gen.GenerateIndexTargetedPredicate(tbl, false)
			} else {
				pred = gen.GeneratePredicate([]Table{tbl}, false, 2)
			}
			if err := CheckTLPGroupBy(db, schema, tbl, groupCol, aggCol, pred); err != nil {
				return err
			}
		case 3:
			left := schema.Tables[0]
			right := schema.Tables[1]
			lc, rc := gen.PickJoinColumns(left, right)
			joinType := "INNER JOIN"
			if gen.rng.IntN(2) == 0 {
				joinType = "LEFT JOIN"
			}
			pred := gen.GeneratePredicate([]Table{left, right}, true, 2)
			if err := CheckTLPJoin(db, schema, left, right, joinType, lc, rc, pred); err != nil {
				return err
			}
		}
	}
	return nil
}

// RunNoRECSeed generates a schema from seed and runs queriesPerSeed NoREC checks.
func RunNoRECSeed(db *stdsql.DB, seed uint64, queriesPerSeed int) error {
	gen := NewGenerator(seed)
	schema := gen.GenerateSchema(1, 2)
	if err := ExecSchema(db, schema); err != nil {
		return err
	}

	for q := 0; q < queriesPerSeed; q++ {
		tbl := schema.Tables[q%len(schema.Tables)]
		var pred Predicate
		if q%2 == 0 {
			pred = gen.GenerateIndexTargetedPredicate(tbl, true)
		} else {
			pred = gen.GenerateCaseSafePredicate([]Table{tbl}, false, 2)
		}
		if err := CheckNoREC(db, schema, tbl, pred); err != nil {
			return err
		}
	}
	return nil
}

// RunDQPSeed builds identical unindexed (*_plain) and indexed (*_idx) tables
// from seed and verifies that SELECT / WHERE / ORDER BY / GROUP BY / JOIN
// queries produce identical canonical results on both.
func RunDQPSeed(db *stdsql.DB, seed uint64, queriesPerSeed int) error {
	gen := NewGenerator(seed)
	base := gen.GenerateSchema(2, 2)

	var plainTables, idxTables []Table
	var allDDL, allInserts []string
	for _, tbl := range base.Tables {
		tp := tbl.CloneRenamed(tbl.Name + "_plain")
		ti := tbl.CloneRenamed(tbl.Name + "_idx")
		plainTables = append(plainTables, tp)
		idxTables = append(idxTables, ti)

		// Unindexed baseline: no UNIQUE column constraints, no secondary indexes.
		allDDL = append(allDDL, tp.CreateTableSQL(false))
		// Indexed counterpart: UNIQUE constraints + single & composite indexes.
		allDDL = append(allDDL, ti.CreateTableSQL(true))
		for _, idx := range ti.Indexes {
			allDDL = append(allDDL, idx.CreateIndexSQL())
		}
		allInserts = append(allInserts, tp.InsertSQLs()...)
		allInserts = append(allInserts, ti.InsertSQLs()...)
	}

	dqpSchema := Schema{
		Seed:    seed,
		Tables:  append(append([]Table(nil), plainTables...), idxTables...),
		DDL:     allDDL,
		Inserts: allInserts,
	}
	if err := ExecSchema(db, dqpSchema); err != nil {
		return err
	}

	for q := 0; q < queriesPerSeed; q++ {
		idx := q % len(base.Tables)
		bt := base.Tables[idx]
		tp := plainTables[idx]
		ti := idxTables[idx]

		var qPlain, qIdx string
		ordered := false
		isGroupBy := false
		var groupColType ColType

		switch q % 5 {
		case 0:
			// SELECT ... WHERE (P), biasing heavily toward index-targeted predicates.
			var pred Predicate
			if gen.rng.IntN(5) < 3 {
				pred = gen.GenerateIndexTargetedPredicate(bt, false)
			} else {
				pred = gen.GeneratePredicate([]Table{bt}, false, 2)
			}
			proj := projectionList(bt, false)
			qPlain = fmt.Sprintf("SELECT %s FROM %s WHERE (%s)", proj, tp.Name, pred.SQL)
			qIdx = fmt.Sprintf("SELECT %s FROM %s WHERE (%s)", proj, ti.Name, pred.SQL)
		case 1:
			// SELECT ... WHERE (P) ORDER BY col, id
			var pred Predicate
			if gen.rng.IntN(5) < 3 {
				pred = gen.GenerateIndexTargetedPredicate(bt, false)
			} else {
				pred = gen.GeneratePredicate([]Table{bt}, false, 2)
			}
			orderCol := gen.PickAnyColumn(bt)
			dir := "ASC"
			if q%2 == 1 {
				dir = "DESC"
			}
			proj := projectionList(bt, false)
			orderClause := fmt.Sprintf("ORDER BY %s %s, id ASC", orderCol.Name, dir)
			qPlain = fmt.Sprintf("SELECT %s FROM %s WHERE (%s) %s", proj, tp.Name, pred.SQL, orderClause)
			qIdx = fmt.Sprintf("SELECT %s FROM %s WHERE (%s) %s", proj, ti.Name, pred.SQL, orderClause)
			ordered = true
		case 2:
			// GROUP BY with aggregates (both INTEGER and NUMERIC).
			var pred Predicate
			if gen.rng.IntN(5) < 3 {
				pred = gen.GenerateIndexTargetedPredicate(bt, false)
			} else {
				pred = gen.GeneratePredicate([]Table{bt}, false, 2)
			}
			groupCol := gen.PickAnyColumn(bt)
			aggCol, ok := gen.PickColumn(bt, ColNumeric)
			if !ok || gen.rng.IntN(2) == 0 {
				aggCol, ok = gen.PickColumn(bt, ColInteger)
				if !ok {
					aggCol = bt.Columns[0]
				}
			}
			qPlain = fmt.Sprintf("SELECT %s, COUNT(*), SUM(%s), MIN(%s), MAX(%s) FROM %s WHERE (%s) GROUP BY %s",
				groupCol.Name, aggCol.Name, aggCol.Name, aggCol.Name, tp.Name, pred.SQL, groupCol.Name)
			qIdx = fmt.Sprintf("SELECT %s, COUNT(*), SUM(%s), MIN(%s), MAX(%s) FROM %s WHERE (%s) GROUP BY %s",
				groupCol.Name, aggCol.Name, aggCol.Name, aggCol.Name, ti.Name, pred.SQL, groupCol.Name)
			isGroupBy = true
			groupColType = groupCol.Type
		case 3:
			// INNER JOIN
			lBase, rBase := base.Tables[0], base.Tables[1]
			lc, rc := gen.PickJoinColumns(lBase, rBase)
			pred := gen.GeneratePredicate([]Table{lBase, rBase}, true, 2)
			proj := projectionList(lBase, true) + ", " + projectionList(rBase, true)
			qPlain = fmt.Sprintf("SELECT %s FROM %s AS %s INNER JOIN %s AS %s ON %s.%s = %s.%s WHERE (%s)",
				proj, plainTables[0].Name, lBase.Name, plainTables[1].Name, rBase.Name,
				lBase.Name, lc.Name, rBase.Name, rc.Name, pred.SQL)
			qIdx = fmt.Sprintf("SELECT %s FROM %s AS %s INNER JOIN %s AS %s ON %s.%s = %s.%s WHERE (%s)",
				proj, idxTables[0].Name, lBase.Name, idxTables[1].Name, rBase.Name,
				lBase.Name, lc.Name, rBase.Name, rc.Name, pred.SQL)
		case 4:
			// LEFT JOIN
			lBase, rBase := base.Tables[0], base.Tables[1]
			lc, rc := gen.PickJoinColumns(lBase, rBase)
			pred := gen.GeneratePredicate([]Table{lBase, rBase}, true, 2)
			proj := projectionList(lBase, true) + ", " + projectionList(rBase, true)
			qPlain = fmt.Sprintf("SELECT %s FROM %s AS %s LEFT JOIN %s AS %s ON %s.%s = %s.%s WHERE (%s)",
				proj, plainTables[0].Name, lBase.Name, plainTables[1].Name, rBase.Name,
				lBase.Name, lc.Name, rBase.Name, rc.Name, pred.SQL)
			qIdx = fmt.Sprintf("SELECT %s FROM %s AS %s LEFT JOIN %s AS %s ON %s.%s = %s.%s WHERE (%s)",
				proj, idxTables[0].Name, lBase.Name, idxTables[1].Name, rBase.Name,
				lBase.Name, lc.Name, rBase.Name, rc.Name, pred.SQL)
		}

		queries := []string{qPlain, qIdx}
		rawPlain, rPlain, err := queryRows(db, qPlain)
		if err != nil {
			return &Discrepancy{Oracle: "DQP", Seed: seed, DDL: allDDL, Inserts: allInserts, Queries: queries, Detail: fmt.Sprintf("plain query error: %v", err)}
		}
		rawIdx, rIdx, err := queryRows(db, qIdx)
		if err != nil {
			return &Discrepancy{Oracle: "DQP", Seed: seed, DDL: allDDL, Inserts: allInserts, Queries: queries, Detail: fmt.Sprintf("indexed query error: %v", err)}
		}

		if isGroupBy {
			var plainMap groupAggTable
			if err := mergeGroupRows(&plainMap, rawPlain, groupColType); err != nil {
				return &Discrepancy{Oracle: "DQP", Seed: seed, DDL: allDDL, Inserts: allInserts, Queries: queries, Detail: fmt.Sprintf("plain group parse: %v", err)}
			}
			var idxMap groupAggTable
			if err := mergeGroupRows(&idxMap, rawIdx, groupColType); err != nil {
				return &Discrepancy{Oracle: "DQP", Seed: seed, DDL: allDDL, Inserts: allInserts, Queries: queries, Detail: fmt.Sprintf("indexed group parse: %v", err)}
			}
			if ok, detail := groupMapsEqual(&plainMap, &idxMap); !ok {
				return &Discrepancy{Oracle: "DQP", Seed: seed, DDL: allDDL, Inserts: allInserts, Queries: queries, Detail: detail}
			}
			continue
		}

		var ok bool
		var detail string
		if ordered {
			ok, detail = orderedEqual(rPlain, rIdx)
		} else {
			ok, detail = multisetEqual(rPlain, rIdx)
		}
		if !ok {
			return &Discrepancy{
				Oracle:  "DQP",
				Seed:    seed,
				DDL:     allDDL,
				Inserts: allInserts,
				Queries: queries,
				Detail:  detail,
			}
		}
	}
	return nil
}
