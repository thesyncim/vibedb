package sqloracle

import (
	stdsql "database/sql"
	"fmt"
	"math"
	"math/rand"
	"strconv"
	"strings"
)

// encodeCellStrict encodes both the concrete Go type and exact bit-level value
// of a scanned SQL cell so differential comparisons detect any type drift or
// representation mismatch between VCSB columnar, VCS1 document, and indexed plans.
func encodeCellStrict(v any) string {
	switch x := v.(type) {
	case nil:
		return "N"
	case bool:
		if x {
			return "B:1"
		}
		return "B:0"
	case int64:
		return "I:" + strconv.FormatInt(x, 10)
	case float64:
		// Normalize -0.0 to +0.0 while keeping all other IEEE-754 bits exact.
		if x == 0 {
			x = 0
		}
		return "F:" + strconv.FormatUint(math.Float64bits(x), 16)
	case string:
		return "STR:" + strconv.Itoa(len(x)) + ":" + x
	case []byte:
		return "BYTES:" + strconv.Itoa(len(x)) + ":" + string(x)
	default:
		s := fmt.Sprint(x)
		return fmt.Sprintf("T(%T):%d:%s", v, len(s), s)
	}
}

func encodeRowStrict(vals []any) canonicalRow {
	var b strings.Builder
	for i, v := range vals {
		if i > 0 {
			b.WriteByte('|')
		}
		b.WriteString(encodeCellStrict(v))
	}
	return canonicalRow(b.String())
}

func queryRowsStrict(db *stdsql.DB, query string) ([]canonicalRow, error) {
	rows, err := db.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	n := len(cols)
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
			return nil, err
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
		keys = append(keys, encodeRowStrict(copied))
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return keys, nil
}

type colOracleGen struct {
	rng *rand.Rand
}

func newColOracleGen(seed uint64) *colOracleGen {
	return &colOracleGen{rng: rand.New(rand.NewSource(int64(seed)))}
}

func (g *colOracleGen) pickStr(xs []string) string {
	return xs[g.rng.Intn(len(xs))]
}

func (g *colOracleGen) genItemValues(id int64) string {
	// dim_id: mostly matching 1..8, occasionally unmatched 99 or NULL.
	dimSQL := "NULL"
	if g.rng.Intn(6) != 0 {
		if g.rng.Intn(8) == 0 {
			dimSQL = "99"
		} else {
			dimSQL = strconv.Itoa(1 + g.rng.Intn(8))
		}
	}

	// grp: small cardinality with duplicates, negatives, and NULLs.
	grpVals := []string{"NULL", "-2", "-1", "0", "1", "2", "3"}
	grpSQL := g.pickStr(grpVals)

	// status: small cardinality with duplicates and NULLs.
	statusVals := []string{"NULL", "0", "1", "2", "3"}
	statusSQL := g.pickStr(statusVals)

	// val: BIGINT including NULL, negatives, 0, duplicates, 2^53+1, -(2^53+1).
	valChoices := []string{
		"NULL",
		"-9007199254740993",
		"-1000",
		"-7",
		"-1",
		"0",
		"1",
		"7",
		"42",
		"100",
		"9007199254740993",
	}
	valSQL := g.pickStr(valChoices)

	// score: DOUBLE PRECISION with NULL, negatives, exact binary fractions, duplicates.
	scoreChoices := []string{
		"NULL",
		"-12.5",
		"-1.25",
		"0.0",
		"0.5",
		"1.25",
		"2.5",
		"10.0",
		"100.75",
	}
	scoreSQL := g.pickStr(scoreChoices)

	// active: BOOLEAN with NULL.
	activeSQL := g.pickStr([]string{"NULL", "TRUE", "FALSE"})

	// region: TEXT with NULL, empty string, duplicates.
	regionSQL := g.pickStr([]string{"NULL", "''", "'alpha'", "'beta'", "'gamma'", "'delta'"})

	// amt: NUMERIC with NULL, negatives, exact decimals, and >2^53 precision.
	amtChoices := []string{
		"NULL",
		"-123.45",
		"-0.50",
		"0.00",
		"10.50",
		"42.00",
		"9007199254740993.25",
	}
	amtSQL := g.pickStr(amtChoices)

	// meta: JSONB with nested objects, nulls, booleans, arrays, missing keys.
	metaChoices := []string{
		"NULL",
		`'{"user":{"name":"alice","tier":1},"active":true,"score":10,"tags":["go","sql"]}'`,
		`'{"user":{"name":"bob","tier":2},"active":false,"score":20,"tags":["rust","sql"]}'`,
		`'{"user":{"name":"carol","tier":1},"active":true,"extra":"vip","tags":["go"]}'`,
		`'{"user":{"name":"dave","tier":3},"active":false,"score":null,"tags":[]}'`,
		`'{"active":true,"extra":"bare"}'`,
		`'{}'`,
	}
	metaSQL := g.pickStr(metaChoices)

	// tags: JSONB array with NULL and empty array.
	tagsChoices := []string{
		"NULL",
		`'["go","sql"]'`,
		`'["rust","sql"]'`,
		`'["go"]'`,
		`'["ops","go"]'`,
		`'[]'`,
	}
	tagsSQL := g.pickStr(tagsChoices)

	return fmt.Sprintf("(%d, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
		id, dimSQL, grpSQL, statusSQL, valSQL, scoreSQL, activeSQL, regionSQL, amtSQL, metaSQL, tagsSQL)
}

func (g *colOracleGen) genDimValues(id int) string {
	code := g.pickStr([]string{"'alpha'", "'beta'", "'gamma'", "'delta'", "NULL"})
	weight := g.pickStr([]string{"NULL", "-5", "0", "10", "25", "100"})
	flag := g.pickStr([]string{"NULL", "TRUE", "FALSE"})
	info := g.pickStr([]string{
		"NULL",
		`'{"kind":"core","priority":1}'`,
		`'{"kind":"edge","priority":2}'`,
		`'{"kind":"core","priority":3,"extra":true}'`,
	})
	return fmt.Sprintf("(%d, %s, %s, %s, %s)", id, code, weight, flag, info)
}

func (g *colOracleGen) genAtomPredicate(alias string) string {
	p := ""
	if alias != "" {
		p = alias + "."
	}
	switch g.rng.Intn(14) {
	case 0:
		return fmt.Sprintf("%sgrp = %s", p, g.pickStr([]string{"-2", "-1", "0", "1", "2", "3"}))
	case 1:
		return fmt.Sprintf("%sstatus = %s", p, g.pickStr([]string{"0", "1", "2", "3"}))
	case 2:
		return fmt.Sprintf("%sactive = %s", p, g.pickStr([]string{"TRUE", "FALSE"}))
	case 3:
		return fmt.Sprintf("%sregion = %s", p, g.pickStr([]string{"''", "'alpha'", "'beta'", "'gamma'", "'delta'"}))
	case 4:
		return fmt.Sprintf("%sval %s %s", p, g.pickStr([]string{"<", "<=", ">", ">=", "=", "<>"}),
			g.pickStr([]string{"-1000", "-1", "0", "7", "42", "9007199254740993"}))
	case 5:
		return fmt.Sprintf("%sscore BETWEEN %s AND %s", p,
			g.pickStr([]string{"-12.5", "-1.25", "0.0"}),
			g.pickStr([]string{"1.25", "10.0", "100.75"}))
	case 6:
		return fmt.Sprintf("%sgrp IN (%s, %s)", p,
			g.pickStr([]string{"-2", "-1", "0", "1"}),
			g.pickStr([]string{"1", "2", "3"}))
	case 7:
		return fmt.Sprintf("%s%s IS %sNULL", p,
			g.pickStr([]string{"grp", "val", "score", "active", "region", "amt", "meta", "tags"}),
			g.pickStr([]string{"", "NOT "}))
	case 8:
		return fmt.Sprintf("%smeta -> 'user' ->> 'name' = %s", p,
			g.pickStr([]string{"'alice'", "'bob'", "'carol'", "'dave'"}))
	case 9:
		return fmt.Sprintf("%smeta ->> 'extra' IS %sNULL", p, g.pickStr([]string{"", "NOT "}))
	case 10:
		return fmt.Sprintf("%stags ->> 0 = %s", p, g.pickStr([]string{"'go'", "'rust'", "'ops'"}))
	case 11:
		return fmt.Sprintf("%smeta @> %s", p, g.pickStr([]string{
			`'{"active":true}'`,
			`'{"active":false}'`,
			`'{"user":{"tier":1}}'`,
			`'{"user":{"name":"alice"},"active":true}'`,
		}))
	case 12:
		return fmt.Sprintf("%smeta ? %s", p, g.pickStr([]string{"'user'", "'extra'", "'score'", "'missing'"}))
	default:
		return fmt.Sprintf("%stags ? %s", p, g.pickStr([]string{"'go'", "'sql'", "'rust'", "'ops'"}))
	}
}

func (g *colOracleGen) genPredicate(alias string, depth int) string {
	if depth <= 0 || g.rng.Intn(3) == 0 {
		return "(" + g.genAtomPredicate(alias) + ")"
	}
	switch g.rng.Intn(3) {
	case 0:
		return "(" + g.genPredicate(alias, depth-1) + " AND " + g.genPredicate(alias, depth-1) + ")"
	case 1:
		return "(" + g.genPredicate(alias, depth-1) + " OR " + g.genPredicate(alias, depth-1) + ")"
	default:
		return "(NOT " + g.genPredicate(alias, depth-1) + ")"
	}
}

func (g *colOracleGen) genQuery(idx int) (query string, ordered bool) {
	switch idx % 6 {
	case 0:
		// Filtered projection with complex WHERE (AND/OR/NOT, IS NULL, IN, BETWEEN, JSONB) + ORDER BY + LIMIT/OFFSET.
		where := g.genPredicate("", 2)
		orderCol := g.pickStr([]string{"id", "grp", "val", "score", "region", "amt"})
		orderDir := g.pickStr([]string{"ASC", "DESC"})
		limitClause := ""
		if g.rng.Intn(2) == 0 {
			limitClause = fmt.Sprintf(" LIMIT %d OFFSET %d", 1+g.rng.Intn(12), g.rng.Intn(4))
		}
		q := fmt.Sprintf(
			`SELECT id, grp, status, val, score, active, region, amt, meta -> 'user' ->> 'name' AS uname, tags ->> 0 AS first_tag, meta ? 'extra' AS has_extra FROM items WHERE %s ORDER BY %s %s, id ASC%s`,
			where, orderCol, orderDir, limitClause,
		)
		return q, true

	case 1:
		// GROUP BY + HAVING + aggregates (SUM/COUNT/AVG/MIN/MAX).
		groupSpec := g.pickStr([]string{"grp", "status", "region", "active", "grp, active"})
		whereClause := ""
		if g.rng.Intn(3) != 0 {
			whereClause = " WHERE " + g.genPredicate("", 1)
		}
		havingClause := ""
		if g.rng.Intn(2) == 0 {
			havingClause = " HAVING " + g.pickStr([]string{
				"COUNT(*) >= 1",
				"COUNT(*) > 2",
				"COUNT(val) > 0",
				"MIN(val) < 100",
				"MAX(score) >= 0.0",
			})
		}
		limitClause := ""
		if g.rng.Intn(2) == 0 {
			limitClause = fmt.Sprintf(" LIMIT %d OFFSET %d", 1+g.rng.Intn(6), g.rng.Intn(2))
		}
		q := fmt.Sprintf(
			`SELECT %s, COUNT(*) AS cnt, COUNT(val) AS cnt_val, SUM(val) AS sum_val, AVG(val) AS avg_val, MIN(val) AS min_val, MAX(val) AS max_val, MIN(score) AS min_score, MAX(score) AS max_score, AVG(score) AS avg_score, SUM(amt) AS sum_amt FROM items%s GROUP BY %s%s ORDER BY %s%s`,
			groupSpec, whereClause, groupSpec, havingClause, groupSpec, limitClause,
		)
		return q, true

	case 2:
		// Window functions: ROW_NUMBER, RANK, DENSE_RANK, LAG, LEAD, running SUM/COUNT + JSONB filter.
		partCol := g.pickStr([]string{"grp", "status", "region", "active"})
		ordCol := g.pickStr([]string{"val", "score", "status", "id"})
		ordDir := g.pickStr([]string{"ASC", "DESC"})
		whereClause := ""
		if g.rng.Intn(3) != 0 {
			whereClause = " WHERE " + g.genPredicate("", 1)
		}
		limitClause := ""
		if g.rng.Intn(2) == 0 {
			limitClause = fmt.Sprintf(" LIMIT %d OFFSET %d", 2+g.rng.Intn(10), g.rng.Intn(3))
		}
		q := fmt.Sprintf(
			`SELECT id, %s, meta -> 'user' ->> 'name' AS uname, `+
				`ROW_NUMBER() OVER (PARTITION BY %s ORDER BY %s %s, id ASC) AS rn, `+
				`RANK() OVER (PARTITION BY %s ORDER BY %s %s) AS rnk, `+
				`DENSE_RANK() OVER (PARTITION BY %s ORDER BY %s %s) AS drnk, `+
				`LAG(val, 1, -1) OVER (PARTITION BY %s ORDER BY %s %s, id ASC) AS prev_val, `+
				`LEAD(val, 1, -1) OVER (PARTITION BY %s ORDER BY %s %s, id ASC) AS next_val, `+
				`SUM(val) OVER (PARTITION BY %s ORDER BY %s %s, id ASC) AS run_sum, `+
				`COUNT(*) OVER (PARTITION BY %s ORDER BY %s %s, id ASC) AS run_cnt, `+
				`COUNT(*) OVER () AS tot_cnt `+
				`FROM items%s ORDER BY id ASC%s`,
			partCol,
			partCol, ordCol, ordDir,
			partCol, ordCol, ordDir,
			partCol, ordCol, ordDir,
			partCol, ordCol, ordDir,
			partCol, ordCol, ordDir,
			partCol, ordCol, ordDir,
			partCol, ordCol, ordDir,
			whereClause, limitClause,
		)
		return q, true

	case 3:
		// JOINs (INNER / LEFT) between items and dims with JSONB + aggregates or projections.
		joinKind := g.pickStr([]string{"JOIN", "LEFT JOIN"})
		where := g.genPredicate("i", 1)
		if g.rng.Intn(2) == 0 {
			where = "(" + where + " AND " + g.pickStr([]string{
				"d.weight IS NOT NULL",
				"d.flag = TRUE",
				"d.info @> '{\"kind\":\"core\"}'",
				"d.info ? 'extra'",
				"d.code IS NOT NULL",
			}) + ")"
		}
		if g.rng.Intn(2) == 0 {
			q := fmt.Sprintf(
				`SELECT i.id, i.grp, i.val, i.meta -> 'user' ->> 'name' AS uname, d.code, d.weight, d.info ->> 'kind' AS dkind FROM items i %s dims d ON i.dim_id = d.id WHERE %s ORDER BY i.id ASC LIMIT %d`,
				joinKind, where, 3+g.rng.Intn(15),
			)
			return q, true
		}
		q := fmt.Sprintf(
			`SELECT d.code, COUNT(*) AS cnt, SUM(i.val) AS sum_val, MIN(i.score) AS min_score, MAX(d.weight) AS max_w FROM items i %s dims d ON i.dim_id = d.id WHERE %s GROUP BY d.code ORDER BY d.code ASC`,
			joinKind, where,
		)
		return q, true

	case 4:
		// Index-targeted queries (exact-index / composite-index on idxDB vs VCSB vs VCS1 brute force).
		idxPred := g.pickStr([]string{
			fmt.Sprintf("grp = %s", g.pickStr([]string{"-1", "0", "1", "2"})),
			fmt.Sprintf("grp = %s AND active = %s", g.pickStr([]string{"0", "1", "2"}), g.pickStr([]string{"TRUE", "FALSE"})),
			fmt.Sprintf("status = %s", g.pickStr([]string{"0", "1", "2", "3"})),
			fmt.Sprintf("region = %s", g.pickStr([]string{"'alpha'", "'beta'", "'gamma'"})),
			fmt.Sprintf("dim_id = %d", 1+g.rng.Intn(8)),
		})
		if g.rng.Intn(2) == 0 {
			q := fmt.Sprintf(
				`SELECT id, grp, status, val, score, amt, meta @> '{"active":true}' AS is_act, tags ? 'go' AS has_go FROM items WHERE %s ORDER BY id ASC`,
				idxPred,
			)
			return q, true
		}
		q := fmt.Sprintf(
			`SELECT COUNT(*) AS cnt, SUM(val) AS sum_val, AVG(score) AS avg_score, MIN(amt) AS min_amt, MAX(amt) AS max_amt FROM items WHERE %s`,
			idxPred,
		)
		return q, false

	default:
		// Direct vectorized VCSB scan projection & ungrouped aggregates without ORDER BY (multiset).
		pred := g.pickStr([]string{
			fmt.Sprintf("status = %s", g.pickStr([]string{"0", "1", "2", "3"})),
			fmt.Sprintf("grp = %s", g.pickStr([]string{"-2", "-1", "0", "1", "2", "3"})),
			fmt.Sprintf("active = %s", g.pickStr([]string{"TRUE", "FALSE"})),
			fmt.Sprintf("val >= %s AND val <= %s", g.pickStr([]string{"-1000", "-1", "0"}), g.pickStr([]string{"7", "100", "9007199254740993"})),
		})
		if g.rng.Intn(2) == 0 {
			return fmt.Sprintf(`SELECT id, grp, val, score, active, region, amt FROM items WHERE %s`, pred), false
		}
		return fmt.Sprintf(`SELECT COUNT(*) AS cnt, SUM(val) AS sum_val, AVG(val) AS avg_val, MIN(val) AS min_val, MAX(val) AS max_val, SUM(score) AS sum_score, AVG(score) AS avg_score FROM items WHERE %s`, pred), false
	}
}

// RunColumnarVCSBVsDocumentVCS1Seed executes a deterministic differential oracle
// comparing:
//  1. colDB: USING columnar ("VCSB") tables
//  2. docDB: default document ("VCS1") tables without secondary indexes (brute-force scan)
//  3. idxDB: default document ("VCS1") tables with secondary & composite indexes + ANALYZE
//
// All three databases execute the exact same DML lifecycle (INSERT, duplicate-PK
// rejection, UPDATE, DELETE, SAVEPOINT/ROLLBACK TO, full ROLLBACK, TRUNCATE + re-seed)
// and then execute numQueries randomized queries combining WHERE (nested AND/OR/NOT,
// IS NULL, IN, BETWEEN, JSONB ->/->>/@>/?), GROUP BY + HAVING + aggregates,
// Window functions, JOINs, ORDER BY, and LIMIT/OFFSET.
func RunColumnarVCSBVsDocumentVCS1Seed(docDB, colDB, idxDB *stdsql.DB, seed uint64, numQueries int) error {
	g := newColOracleGen(seed)
	var history []string

	execAll := func(stmt string) error {
		history = append(history, stmt)
		for name, db := range map[string]*stdsql.DB{"doc_vcs1": docDB, "col_vcsb": colDB, "idx_vcs1": idxDB} {
			if _, err := db.Exec(stmt); err != nil {
				return fmt.Errorf("seed=0x%016x [%s] exec failed: %s: %w", seed, name, stmt, err)
			}
		}
		return nil
	}

	// 1. Create identical schemas: docDB/idxDB use VCS1 document storage, colDB uses VCSB columnar storage.
	const itemsSchema = `CREATE TABLE items (
		id BIGINT PRIMARY KEY,
		dim_id INTEGER,
		grp INTEGER,
		status INTEGER,
		val BIGINT,
		score DOUBLE PRECISION,
		active BOOLEAN,
		region TEXT,
		amt NUMERIC,
		meta JSONB,
		tags JSONB
	)`
	const dimsSchema = `CREATE TABLE dims (
		id INTEGER PRIMARY KEY,
		code TEXT,
		weight INTEGER,
		flag BOOLEAN,
		info JSONB
	)`

	if _, err := docDB.Exec(itemsSchema); err != nil {
		return fmt.Errorf("seed=0x%016x docDB create items: %w", seed, err)
	}
	if _, err := docDB.Exec(dimsSchema); err != nil {
		return fmt.Errorf("seed=0x%016x docDB create dims: %w", seed, err)
	}
	if _, err := colDB.Exec(itemsSchema + " USING columnar"); err != nil {
		return fmt.Errorf("seed=0x%016x colDB create items columnar: %w", seed, err)
	}
	if _, err := colDB.Exec(dimsSchema + " USING columnar"); err != nil {
		return fmt.Errorf("seed=0x%016x colDB create dims columnar: %w", seed, err)
	}
	if _, err := idxDB.Exec(itemsSchema); err != nil {
		return fmt.Errorf("seed=0x%016x idxDB create items: %w", seed, err)
	}
	if _, err := idxDB.Exec(dimsSchema); err != nil {
		return fmt.Errorf("seed=0x%016x idxDB create dims: %w", seed, err)
	}

	// Create secondary & composite indexes on idxDB to test indexed/cost-reordered plans.
	for _, idxDDL := range []string{
		"CREATE INDEX idx_items_grp ON items (grp)",
		"CREATE INDEX idx_items_status ON items (status)",
		"CREATE INDEX idx_items_grp_active ON items (grp, active)",
		"CREATE INDEX idx_items_region ON items (region)",
		"CREATE INDEX idx_items_dim_id ON items (dim_id)",
		"CREATE INDEX idx_dims_code ON dims (code)",
	} {
		if _, err := idxDB.Exec(idxDDL); err != nil {
			return fmt.Errorf("seed=0x%016x idxDB %s: %w", seed, idxDDL, err)
		}
	}

	// Seed dims (8 rows).
	for id := 1; id <= 8; id++ {
		stmt := fmt.Sprintf("INSERT INTO dims (id, code, weight, flag, info) VALUES %s", g.genDimValues(id))
		if err := execAll(stmt); err != nil {
			return err
		}
	}

	seedItems := func(startID, count int64) error {
		var sb strings.Builder
		sb.WriteString("INSERT INTO items (id, dim_id, grp, status, val, score, active, region, amt, meta, tags) VALUES ")
		for i := int64(0); i < count; i++ {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(g.genItemValues(startID + i))
		}
		return execAll(sb.String())
	}

	// 2. Initial seed + duplicate PK rejection check.
	if err := seedItems(1, 30); err != nil {
		return err
	}
	dupStmt := fmt.Sprintf("INSERT INTO items (id, dim_id, grp, status, val, score, active, region, amt, meta, tags) VALUES %s", g.genItemValues(1))
	for name, db := range map[string]*stdsql.DB{"doc_vcs1": docDB, "col_vcsb": colDB, "idx_vcs1": idxDB} {
		if _, err := db.Exec(dupStmt); err == nil {
			return fmt.Errorf("seed=0x%016x [%s] expected duplicate PK error on id=1, got nil", seed, name)
		}
	}

	// 3. Lifecycle mutations: UPDATE, DELETE, SAVEPOINT rollback, full ROLLBACK.
	applyMutations := func(baseID int64) error {
		mutations := []string{
			fmt.Sprintf("UPDATE items SET val = 9007199254740993, score = -12.5, amt = 9007199254740993.25 WHERE id = %d", baseID+1),
			fmt.Sprintf("UPDATE items SET val = NULL, meta = NULL, tags = NULL WHERE id = %d", baseID+2),
			fmt.Sprintf("UPDATE items SET grp = -2, active = TRUE, region = 'alpha' WHERE id = %d", baseID+3),
			fmt.Sprintf("DELETE FROM items WHERE id = %d OR id = %d", baseID+4, baseID+5),
		}
		for _, m := range mutations {
			if err := execAll(m); err != nil {
				return err
			}
		}

		// Transaction with SAVEPOINT + ROLLBACK TO SAVEPOINT + COMMIT.
		spInsert1 := fmt.Sprintf("INSERT INTO items (id, dim_id, grp, status, val, score, active, region, amt, meta, tags) VALUES %s", g.genItemValues(baseID+100))
		spDelete := fmt.Sprintf("DELETE FROM items WHERE id = %d", baseID+6)
		spUpdate := fmt.Sprintf("UPDATE items SET val = -9007199254740993 WHERE id = %d", baseID+7)
		spInsert2 := fmt.Sprintf("INSERT INTO items (id, dim_id, grp, status, val, score, active, region, amt, meta, tags) VALUES %s", g.genItemValues(baseID+101))
		history = append(history, "-- SAVEPOINT tx", spInsert1, "SAVEPOINT sp1", spDelete, spUpdate, "ROLLBACK TO SAVEPOINT sp1", spInsert2, "COMMIT")
		for name, db := range map[string]*stdsql.DB{"doc_vcs1": docDB, "col_vcsb": colDB, "idx_vcs1": idxDB} {
			tx, err := db.Begin()
			if err != nil {
				return fmt.Errorf("seed=0x%016x [%s] begin sp tx: %w", seed, name, err)
			}
			for _, s := range []string{spInsert1, "SAVEPOINT sp1", spDelete, spUpdate, "ROLLBACK TO SAVEPOINT sp1", spInsert2} {
				if _, err := tx.Exec(s); err != nil {
					_ = tx.Rollback()
					return fmt.Errorf("seed=0x%016x [%s] sp tx %s: %w", seed, name, s, err)
				}
			}
			if err := tx.Commit(); err != nil {
				return fmt.Errorf("seed=0x%016x [%s] commit sp tx: %w", seed, name, err)
			}
		}

		// Transaction with full ROLLBACK.
		rbDelete := fmt.Sprintf("DELETE FROM items WHERE id = %d", baseID+8)
		rbUpdate := fmt.Sprintf("UPDATE items SET grp = 999 WHERE id = %d", baseID+9)
		for name, db := range map[string]*stdsql.DB{"doc_vcs1": docDB, "col_vcsb": colDB, "idx_vcs1": idxDB} {
			tx, err := db.Begin()
			if err != nil {
				return fmt.Errorf("seed=0x%016x [%s] begin rb tx: %w", seed, name, err)
			}
			for _, s := range []string{rbDelete, rbUpdate} {
				if _, err := tx.Exec(s); err != nil {
					_ = tx.Rollback()
					return fmt.Errorf("seed=0x%016x [%s] rb tx %s: %w", seed, name, s, err)
				}
			}
			if err := tx.Rollback(); err != nil {
				return fmt.Errorf("seed=0x%016x [%s] rollback tx: %w", seed, name, err)
			}
		}
		return nil
	}

	if err := applyMutations(1); err != nil {
		return err
	}

	// Verify EXPLAIN on colDB actually uses columnar_vcsb_scan.
	var colExplain string
	if err := colDB.QueryRow(`EXPLAIN SELECT SUM(val), COUNT(*) FROM items WHERE status = 1`).Scan(&colExplain); err != nil {
		return fmt.Errorf("seed=0x%016x colDB EXPLAIN failed: %w", seed, err)
	}
	if !strings.Contains(colExplain, `"columnar_vcsb_scan"`) {
		return fmt.Errorf("seed=0x%016x colDB did not use columnar_vcsb_scan: %s", seed, colExplain)
	}

	compareQuery := func(q string, ordered bool) error {
		docRows, docErr := queryRowsStrict(docDB, q)
		colRows, colErr := queryRowsStrict(colDB, q)
		idxRows, idxErr := queryRowsStrict(idxDB, q)

		if (docErr != nil) != (colErr != nil) {
			return &Discrepancy{
				Oracle:  "VCSB-vs-VCS1",
				Seed:    seed,
				Queries: []string{q},
				Detail:  fmt.Sprintf("error mismatch doc_vcs1=%v vs col_vcsb=%v", docErr, colErr),
			}
		}
		if (docErr != nil) != (idxErr != nil) {
			return &Discrepancy{
				Oracle:  "Indexed-vs-Scan",
				Seed:    seed,
				Queries: []string{q},
				Detail:  fmt.Sprintf("error mismatch doc_vcs1=%v vs idx_vcs1=%v", docErr, idxErr),
			}
		}
		if docErr != nil {
			return fmt.Errorf("seed=0x%016x all DBs errored on generated query %q: %w", seed, q, docErr)
		}

		checkPair := func(oracleName string, left, right []canonicalRow) error {
			var ok bool
			var detail string
			if ordered {
				ok, detail = orderedEqual(left, right)
			} else {
				ok, detail = multisetEqual(left, right)
			}
			if !ok {
				return &Discrepancy{
					Oracle:  oracleName,
					Seed:    seed,
					Queries: []string{q},
					Detail:  detail,
				}
			}
			return nil
		}

		if err := checkPair("VCSB-vs-VCS1", docRows, colRows); err != nil {
			return err
		}
		if err := checkPair("Indexed-vs-Scan", docRows, idxRows); err != nil {
			return err
		}
		return nil
	}

	// 4. Pre-TRUNCATE differential checks.
	preQueries := numQueries / 4
	if preQueries < 5 {
		preQueries = 5
	}
	for i := 0; i < preQueries; i++ {
		q, ordered := g.genQuery(i)
		if err := compareQuery(q, ordered); err != nil {
			return err
		}
	}

	// 5. TRUNCATE + re-seed + mutations + ANALYZE on idxDB.
	if err := execAll("TRUNCATE TABLE items"); err != nil {
		return err
	}
	if err := compareQuery("SELECT COUNT(*) FROM items", false); err != nil {
		return err
	}
	if err := seedItems(1000, 40); err != nil {
		return err
	}
	if err := applyMutations(1000); err != nil {
		return err
	}
	if _, err := idxDB.Exec("ANALYZE items"); err != nil {
		return fmt.Errorf("seed=0x%016x idxDB ANALYZE items: %w", seed, err)
	}
	if _, err := idxDB.Exec("ANALYZE dims"); err != nil {
		return fmt.Errorf("seed=0x%016x idxDB ANALYZE dims: %w", seed, err)
	}

	// 6. Main differential query loop.
	for i := preQueries; i < numQueries; i++ {
		q, ordered := g.genQuery(i)
		if err := compareQuery(q, ordered); err != nil {
			return err
		}
	}

	return nil
}
