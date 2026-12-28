package pgdiff

import (
	"fmt"
	"math/rand/v2"
)

// Profile selects the SQL generator breadth for differential fuzzing.
const (
	ProfileCore     = "core"
	ProfileExtended = "extended"
)

// GenerateExtendedSession builds a SQLsmith/SQLancer-grade deterministic session
// covering CTEs (including WITH RECURSIVE), correlated and LATERAL subqueries,
// EXISTS/NOT EXISTS/IN/NOT IN with NULLs, LEFT/RIGHT/FULL/semi/anti joins,
// GROUPING SETS/ROLLUP/CUBE, window frames (ROWS/RANGE/GROUPS), deterministic
// LIMIT/OFFSET, multi-statement transactions with SAVEPOINT, and JSONB/array/
// numeric/timestamp edge cases.
func GenerateExtendedSession(seed uint64, numQueries int) SessionPlan {
	if numQueries < 1 {
		numQueries = 1
	}
	rng := rand.New(rand.NewPCG(seed^0x517cc1b727220a95, seed^0x9e3779b97f4a7c15))
	prefix := fmt.Sprintf("pgx_%08x", uint32(seed^(seed>>32)))

	pTable := prefix + "_p"
	cTable := prefix + "_c"
	rTable := prefix + "_r"

	g := &extGen{
		rng:    rng,
		pTable: pTable,
		cTable: cTable,
		rTable: rTable,
		nextID: 100,
	}

	plan := SessionPlan{
		Seed:   seed,
		Prefix: prefix,
		Cleanup: []Statement{
			{SQL: "ROLLBACK", Kind: StmtCleanup},
			{SQL: fmt.Sprintf("DROP TABLE IF EXISTS %s", cTable), Kind: StmtCleanup},
			{SQL: fmt.Sprintf("DROP TABLE IF EXISTS %s", rTable), Kind: StmtCleanup},
			{SQL: fmt.Sprintf("DROP TABLE IF EXISTS %s", pTable), Kind: StmtCleanup},
		},
	}

	plan.Setup = append(plan.Setup,
		Statement{
			SQL: fmt.Sprintf(
				"CREATE TABLE %s ("+
					"id INTEGER PRIMARY KEY, "+
					"parent_id INTEGER, "+
					"grp INTEGER NOT NULL, "+
					"val INTEGER, "+
					"amt NUMERIC(12,4), "+
					"active BOOLEAN, "+
					"label TEXT, "+
					"payload JSONB, "+
					"tags INTEGER[], "+
					"ts TIMESTAMPTZ"+
					")", pTable),
			Kind: StmtDDL,
		},
		Statement{
			SQL: fmt.Sprintf(
				"CREATE TABLE %s ("+
					"id INTEGER PRIMARY KEY, "+
					"pid INTEGER, "+
					"grp INTEGER, "+
					"score INTEGER, "+
					"ratio NUMERIC(10,3), "+
					"flag BOOLEAN, "+
					"note TEXT"+
					")", cTable),
			Kind: StmtDDL,
		},
		Statement{
			SQL: fmt.Sprintf(
				"CREATE TABLE %s ("+
					"id INTEGER PRIMARY KEY, "+
					"grp INTEGER, "+
					"val INTEGER, "+
					"label TEXT"+
					")", rTable),
			Kind: StmtDDL,
		},
	)

	// Seed rich edge-case rows into parent table.
	parentRows := 8 + rng.IntN(5) // 8..12 rows
	for id := 1; id <= parentRows; id++ {
		parentRef := "NULL"
		if id > 2 && rng.IntN(3) != 0 {
			parentRef = fmt.Sprintf("%d", 1+rng.IntN(id-1))
		}
		plan.Setup = append(plan.Setup, Statement{
			SQL: fmt.Sprintf(
				"INSERT INTO %s (id, parent_id, grp, val, amt, active, label, payload, tags, ts) "+
					"VALUES (%d, %s, %d, %s, %s, %s, %s, %s, %s, %s)",
				pTable, id, parentRef, 1+rng.IntN(3),
				g.edgeInt(), g.edgeNumeric(), g.nullableBool(), g.nullableLabel(),
				g.edgeJSONB(id), g.edgeIntArray(), g.edgeTimestamp(),
			),
			Kind: StmtDML,
		})
	}
	g.maxParentID = parentRows

	// Seed child table including deliberate NULL pid and NULL score for 3VL testing.
	childRows := 10 + rng.IntN(5)
	for id := 1; id <= childRows; id++ {
		pid := "NULL"
		if rng.IntN(4) != 0 {
			pid = fmt.Sprintf("%d", 1+rng.IntN(parentRows+2)) // includes orphan pids for RIGHT/FULL joins
		}
		plan.Setup = append(plan.Setup, Statement{
			SQL: fmt.Sprintf(
				"INSERT INTO %s (id, pid, grp, score, ratio, flag, note) VALUES (%d, %s, %s, %s, %s, %s, %s)",
				cTable, id, pid, g.nullableGrp(), g.edgeInt(), g.edgeNumeric3(), g.nullableBool(), g.nullableLabel(),
			),
			Kind: StmtDML,
		})
	}
	g.maxChildID = childRows

	// Seed right/lookup table with overlapping + disjoint keys + NULL grp.
	for id := 1; id <= 5; id++ {
		grp := fmt.Sprintf("%d", id)
		if id == 5 {
			grp = "NULL"
		}
		plan.Setup = append(plan.Setup, Statement{
			SQL: fmt.Sprintf(
				"INSERT INTO %s (id, grp, val, label) VALUES (%d, %s, %s, %s)",
				rTable, id, grp, g.edgeInt(), g.nullableLabel(),
			),
			Kind: StmtDML,
		})
	}

	// Ensure every major SQL family appears deterministically at least once when
	// numQueries >= 14, then mix freely.
	families := []func() []Statement{
		g.genCTE,
		g.genRecursiveCTE,
		g.genCorrelatedSubquery,
		g.genLateralJoin,
		g.genSubqueryPredicates,
		g.genOuterAndSemiAntiJoins,
		g.genGroupingSets,
		g.genWindowFrames,
		g.genDeterministicLimitOffset,
		g.genSavepointTxBlock,
		g.genJSONBExprs,
		g.genArrayExprs,
		g.genNumericEdgeExprs,
		g.genTimestampExprs,
	}

	for len(plan.Queries) < numQueries {
		idx := len(plan.Queries)
		var batch []Statement
		if idx < len(families) {
			batch = families[idx]()
		} else {
			batch = families[rng.IntN(len(families))]()
		}
		if len(batch) > 1 && len(plan.Queries)+len(batch) > numQueries && len(plan.Queries) >= len(families) {
			// Avoid cutting a BEGIN..COMMIT savepoint block in half.
			batch = g.genDeterministicLimitOffset()
		}
		plan.Queries = append(plan.Queries, batch...)
	}

	return plan
}

type extGen struct {
	rng         *rand.Rand
	pTable      string
	cTable      string
	rTable      string
	maxParentID int
	maxChildID  int
	nextID      int
}

func (g *extGen) allocID() int {
	g.nextID++
	return g.nextID
}

func (g *extGen) edgeInt() string {
	vals := []string{"NULL", "0", "-1", "1", "10", "42", "-50", "100", "2"}
	return vals[g.rng.IntN(len(vals))]
}

func (g *extGen) nullableGrp() string {
	vals := []string{"NULL", "1", "2", "3", "4"}
	return vals[g.rng.IntN(len(vals))]
}

func (g *extGen) edgeNumeric() string {
	vals := []string{"NULL", "0.0000", "-0.0001", "0.0001", "12.3450", "-99.9999", "1000.5000", "1.5000"}
	return vals[g.rng.IntN(len(vals))]
}

func (g *extGen) edgeNumeric3() string {
	vals := []string{"NULL", "0.000", "1.250", "-2.500", "10.125", "3.333"}
	return vals[g.rng.IntN(len(vals))]
}

func (g *extGen) nullableBool() string {
	switch g.rng.IntN(4) {
	case 0:
		return "NULL"
	case 1:
		return "TRUE"
	default:
		return "FALSE"
	}
}

func (g *extGen) nullableLabel() string {
	vals := []string{"NULL", "'alpha'", "'beta'", "'gamma'", "'NULL'", "''", "'a_b'"}
	return vals[g.rng.IntN(len(vals))]
}

func (g *extGen) edgeJSONB(id int) string {
	switch g.rng.IntN(5) {
	case 0:
		return "NULL"
	case 1:
		return fmt.Sprintf(`'{"k":"v%d","n":%d,"ok":true}'::jsonb`, id, id*2)
	case 2:
		return `'{"k":null,"arr":[1,2,3]}'::jsonb`
	case 3:
		return `'{}'::jsonb`
	default:
		return fmt.Sprintf(`'{"k":"shared","n":%d,"nested":{"x":1}}'::jsonb`, -id)
	}
}

func (g *extGen) edgeIntArray() string {
	vals := []string{
		"NULL",
		"'{}'::integer[]",
		"ARRAY[1,2,3]",
		"ARRAY[1,NULL,3]",
		"ARRAY[2,4]",
		"ARRAY[0,-1]",
	}
	return vals[g.rng.IntN(len(vals))]
}

func (g *extGen) edgeTimestamp() string {
	vals := []string{
		"NULL",
		"'2024-02-29T12:00:00Z'::timestamptz",
		"'2025-01-01T00:00:00Z'::timestamptz",
		"'2025-06-15T23:59:59Z'::timestamptz",
		"'1970-01-01T00:00:00Z'::timestamptz",
		"'2026-11-01T01:30:00Z'::timestamptz",
	}
	return vals[g.rng.IntN(len(vals))]
}

func (g *extGen) genCTE() []Statement {
	return []Statement{{
		SQL: fmt.Sprintf(
			"WITH grp_stats AS ("+
				"SELECT grp, COUNT(*) AS cnt, SUM(val) AS sum_val FROM %s GROUP BY grp"+
				"), filtered AS ("+
				"SELECT p.id, p.grp, p.val, gs.cnt, gs.sum_val FROM %s p JOIN grp_stats gs ON p.grp = gs.grp WHERE gs.cnt >= 1"+
				") SELECT id, grp, val, cnt, sum_val FROM filtered ORDER BY id ASC",
			g.pTable, g.pTable,
		),
		Kind:    StmtQuery,
		Ordered: true,
	}}
}

func (g *extGen) genRecursiveCTE() []Statement {
	if g.rng.IntN(2) == 0 {
		// Bounded numeric sequence CTE.
		limit := 4 + g.rng.IntN(5)
		return []Statement{{
			SQL: fmt.Sprintf(
				"WITH RECURSIVE seq(n, total) AS ("+
					"SELECT 1, 1 "+
					"UNION ALL "+
					"SELECT n + 1, total + n + 1 FROM seq WHERE n < %d"+
					") SELECT n, total FROM seq ORDER BY n ASC",
				limit,
			),
			Kind:    StmtQuery,
			Ordered: true,
		}}
	}
	// Bounded tree walk over parent_id.
	return []Statement{{
		SQL: fmt.Sprintf(
			"WITH RECURSIVE tree AS ("+
				"SELECT id, parent_id, 0 AS depth FROM %s WHERE parent_id IS NULL "+
				"UNION ALL "+
				"SELECT p.id, p.parent_id, t.depth + 1 FROM %s p JOIN tree t ON p.parent_id = t.id WHERE t.depth < 8"+
				") SELECT id, parent_id, depth FROM tree ORDER BY depth ASC, id ASC",
			g.pTable, g.pTable,
		),
		Kind:    StmtQuery,
		Ordered: true,
	}}
}

func (g *extGen) genCorrelatedSubquery() []Statement {
	return []Statement{{
		SQL: fmt.Sprintf(
			"SELECT p.id, p.grp, p.val, "+
				"(SELECT COUNT(*) FROM %s c WHERE c.pid = p.id) AS child_cnt, "+
				"(SELECT MAX(c.score) FROM %s c WHERE c.pid = p.id AND c.score IS NOT NULL) AS max_score "+
				"FROM %s p "+
				"WHERE COALESCE(p.val, 0) >= COALESCE((SELECT MIN(r.val) FROM %s r WHERE r.grp = p.grp), -9999) "+
				"ORDER BY p.id ASC",
			g.cTable, g.cTable, g.pTable, g.rTable,
		),
		Kind:    StmtQuery,
		Ordered: true,
	}}
}

func (g *extGen) genLateralJoin() []Statement {
	return []Statement{{
		SQL: fmt.Sprintf(
			"SELECT p.id, lat.cid, lat.score "+
				"FROM %s p "+
				"LEFT JOIN LATERAL ("+
				"SELECT c.id AS cid, c.score FROM %s c WHERE c.pid = p.id ORDER BY c.id ASC LIMIT 2"+
				") AS lat ON TRUE "+
				"ORDER BY p.id ASC, COALESCE(lat.cid, -1) ASC",
			g.pTable, g.cTable,
		),
		Kind:    StmtQuery,
		Ordered: true,
	}}
}

func (g *extGen) genSubqueryPredicates() []Statement {
	switch g.rng.IntN(4) {
	case 0:
		return []Statement{{
			SQL: fmt.Sprintf(
				"SELECT p.id, p.grp FROM %s p WHERE EXISTS (SELECT 1 FROM %s c WHERE c.pid = p.id AND c.flag = TRUE) ORDER BY p.id ASC",
				g.pTable, g.cTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		}}
	case 1:
		return []Statement{{
			SQL: fmt.Sprintf(
				"SELECT p.id, p.grp FROM %s p WHERE NOT EXISTS (SELECT 1 FROM %s c WHERE c.pid = p.id AND c.score > 20) ORDER BY p.id ASC",
				g.pTable, g.cTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		}}
	case 2:
		return []Statement{{
			SQL: fmt.Sprintf(
				"SELECT p.id, p.grp FROM %s p WHERE p.grp IN (SELECT r.grp FROM %s r) ORDER BY p.id ASC",
				g.pTable, g.rTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		}}
	default:
		// Classic SQL 3VL trap: NOT IN over a subquery that may contain NULLs.
		return []Statement{{
			SQL: fmt.Sprintf(
				"SELECT p.id, p.grp FROM %s p WHERE p.grp NOT IN (SELECT r.grp FROM %s r) ORDER BY p.id ASC",
				g.pTable, g.rTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		}}
	}
}

func (g *extGen) genOuterAndSemiAntiJoins() []Statement {
	switch g.rng.IntN(4) {
	case 0:
		return []Statement{{
			SQL: fmt.Sprintf(
				"SELECT p.id, c.id, c.score FROM %s p LEFT JOIN %s c ON p.id = c.pid ORDER BY p.id ASC, COALESCE(c.id, -1) ASC",
				g.pTable, g.cTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		}}
	case 1:
		return []Statement{{
			SQL: fmt.Sprintf(
				"SELECT p.id, c.id, c.score FROM %s p RIGHT JOIN %s c ON p.id = c.pid ORDER BY c.id ASC, COALESCE(p.id, -1) ASC",
				g.pTable, g.cTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		}}
	case 2:
		return []Statement{{
			SQL: fmt.Sprintf(
				"SELECT p.id, c.id, COALESCE(p.grp, -1) AS pg, COALESCE(c.grp, -1) AS cg "+
					"FROM %s p FULL OUTER JOIN %s c ON p.id = c.pid "+
					"ORDER BY COALESCE(p.id, 9999) ASC, COALESCE(c.id, 9999) ASC",
				g.pTable, g.cTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		}}
	default:
		// Anti-join via LEFT JOIN ... IS NULL.
		return []Statement{{
			SQL: fmt.Sprintf(
				"SELECT p.id, p.grp FROM %s p LEFT JOIN %s c ON p.id = c.pid WHERE c.id IS NULL ORDER BY p.id ASC",
				g.pTable, g.cTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		}}
	}
}

func (g *extGen) genGroupingSets() []Statement {
	switch g.rng.IntN(3) {
	case 0:
		return []Statement{{
			SQL: fmt.Sprintf(
				"SELECT grp, active, COUNT(*) AS cnt, SUM(val) AS sum_val, GROUPING(grp, active) AS gmask "+
					"FROM %s GROUP BY GROUPING SETS ((grp), (active), ()) "+
					"ORDER BY grp ASC NULLS LAST, active ASC NULLS LAST, gmask ASC",
				g.pTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		}}
	case 1:
		return []Statement{{
			SQL: fmt.Sprintf(
				"SELECT grp, active, COUNT(*) AS cnt, SUM(val) AS sum_val, GROUPING(grp, active) AS gmask "+
					"FROM %s GROUP BY ROLLUP (grp, active) "+
					"ORDER BY grp ASC NULLS LAST, active ASC NULLS LAST, gmask ASC",
				g.pTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		}}
	default:
		return []Statement{{
			SQL: fmt.Sprintf(
				"SELECT grp, active, COUNT(*) AS cnt, COALESCE(SUM(val), 0) AS sum_val, GROUPING(grp, active) AS gmask "+
					"FROM %s GROUP BY CUBE (grp, active) "+
					"ORDER BY grp ASC NULLS LAST, active ASC NULLS LAST, gmask ASC",
				g.pTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		}}
	}
}

func (g *extGen) genWindowFrames() []Statement {
	switch g.rng.IntN(3) {
	case 0:
		return []Statement{{
			SQL: fmt.Sprintf(
				"SELECT id, grp, val, "+
					"SUM(val) OVER (PARTITION BY grp ORDER BY id ASC ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS win_rows "+
					"FROM %s ORDER BY id ASC",
				g.pTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		}}
	case 1:
		return []Statement{{
			SQL: fmt.Sprintf(
				"SELECT id, grp, val, "+
					"SUM(val) OVER (ORDER BY grp ASC RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS win_range "+
					"FROM %s ORDER BY id ASC",
				g.pTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		}}
	default:
		return []Statement{{
			SQL: fmt.Sprintf(
				"SELECT id, grp, val, "+
					"COUNT(*) OVER (ORDER BY grp ASC GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS win_groups "+
					"FROM %s ORDER BY id ASC",
				g.pTable,
			),
			Kind:    StmtQuery,
			Ordered: true,
		}}
	}
}

func (g *extGen) genDeterministicLimitOffset() []Statement {
	limit := 2 + g.rng.IntN(5)
	offset := g.rng.IntN(4)
	return []Statement{{
		SQL: fmt.Sprintf(
			"SELECT id, grp, val, amt FROM %s ORDER BY grp ASC, val DESC NULLS LAST, id ASC LIMIT %d OFFSET %d",
			g.pTable, limit, offset,
		),
		Kind:    StmtQuery,
		Ordered: true,
	}}
}

func (g *extGen) genSavepointTxBlock() []Statement {
	id1 := g.allocID()
	id2 := g.allocID()
	return []Statement{
		{SQL: "BEGIN", Kind: StmtDML},
		{SQL: fmt.Sprintf("INSERT INTO %s (id, grp, val, label) VALUES (%d, 1, 15, 'tx_keep')", g.rTable, id1), Kind: StmtDML},
		{SQL: "SAVEPOINT sp1", Kind: StmtDML},
		{SQL: fmt.Sprintf("INSERT INTO %s (id, grp, val, label) VALUES (%d, 2, 25, 'tx_undo')", g.rTable, id2), Kind: StmtDML},
		{SQL: "ROLLBACK TO SAVEPOINT sp1", Kind: StmtDML},
		{SQL: "RELEASE SAVEPOINT sp1", Kind: StmtDML},
		{SQL: "COMMIT", Kind: StmtDML},
		{SQL: fmt.Sprintf("SELECT id, grp, val, label FROM %s ORDER BY id ASC", g.rTable), Kind: StmtQuery, Ordered: true},
	}
}

func (g *extGen) genJSONBExprs() []Statement {
	return []Statement{{
		SQL: fmt.Sprintf(
			"SELECT id, payload->>'k' AS k_text, payload->'n' AS n_json, jsonb_typeof(payload->'k') AS k_type, "+
				"(payload ? 'k') AS has_k "+
				"FROM %s ORDER BY id ASC",
			g.pTable,
		),
		Kind:    StmtQuery,
		Ordered: true,
	}}
}

func (g *extGen) genArrayExprs() []Statement {
	return []Statement{{
		SQL: fmt.Sprintf(
			"SELECT id, array_length(tags, 1) AS len, tags[1] AS first_elem, "+
				"(1 = ANY(tags)) AS has_one, (tags @> ARRAY[1]) AS contains_one "+
				"FROM %s ORDER BY id ASC",
			g.pTable,
		),
		Kind:    StmtQuery,
		Ordered: true,
	}}
}

func (g *extGen) genNumericEdgeExprs() []Statement {
	return []Statement{{
		SQL: fmt.Sprintf(
			"SELECT id, amt, ROUND(amt, 2) AS r2, COALESCE(amt, 0) + 0.0001 AS nudged, "+
				"CASE WHEN amt < 0 THEN -amt ELSE amt END AS mag "+
				"FROM %s ORDER BY id ASC",
			g.pTable,
		),
		Kind:    StmtQuery,
		Ordered: true,
	}}
}

func (g *extGen) genTimestampExprs() []Statement {
	return []Statement{{
		SQL: fmt.Sprintf(
			"SELECT id, EXTRACT(YEAR FROM ts)::integer AS yr, "+
				"EXTRACT(MONTH FROM ts)::integer AS mo, "+
				"(ts > '2025-01-01T00:00:00Z'::timestamptz) AS after_2025 "+
				"FROM %s ORDER BY id ASC",
			g.pTable,
		),
		Kind:    StmtQuery,
		Ordered: true,
	}}
}
