package sql

import (
	"testing"
	"time"
)

func TestBindWalkAndUnknownLiteralsSOTAParityAndZeroAllocs(t *testing.T) {
	// 1. namesRelativeTime / nonFinite parity.
	for _, tc := range []struct {
		text string
		want bool
	}{
		{"now", true}, {"NOW()", true}, {"Today", true}, {"tomorrow + 1", true}, {"YESTERDAY", true},
		{"2026-12-23", false}, {"", false}, {"no", false},
	} {
		if got := namesRelativeTime(SQLTypeTimestamp, tc.text); got != tc.want {
			t.Fatalf("namesRelativeTime(%q) = %v, want %v", tc.text, got, tc.want)
		}
	}
	if op, err := nonFinite("NaN", SQLTypeFloat8); err != nil || op.Text != "NaN" {
		t.Fatalf("nonFinite(NaN) = (%+v, %v), want NaN", op, err)
	}
	if op, err := nonFinite("infinity", SQLTypeFloat8); err != nil || op.Text != "Infinity" {
		t.Fatalf("nonFinite(infinity) = (%+v, %v), want Infinity", op, err)
	}

	// 2. Parse a multi-CTE query (<= 9 SelectStmts) and a deep >9 CTE query.
	const cteSQL = `WITH a AS (SELECT id FROM t1), b AS (SELECT id FROM t2), c AS (SELECT a.id FROM a JOIN b ON a.id = b.id) SELECT c.id FROM c WHERE c.id IN (SELECT id FROM t3)`
	stmt, err := ParseStatement(cteSQL)
	if err != nil || stmt.Select == nil {
		t.Fatalf("ParseStatement failed: %v", err)
	}
	const deepSQL = `WITH a AS (SELECT 1 AS x), b AS (SELECT 2 AS x), c AS (SELECT 3 AS x), d AS (SELECT 4 AS x), e AS (SELECT 5 AS x), f AS (SELECT 6 AS x), g AS (SELECT 7 AS x), h AS (SELECT 8 AS x), i AS (SELECT 9 AS x), j AS (SELECT 10 AS x) SELECT * FROM a UNION ALL SELECT * FROM b UNION ALL SELECT * FROM c UNION ALL SELECT * FROM d UNION ALL SELECT * FROM e UNION ALL SELECT * FROM f UNION ALL SELECT * FROM g UNION ALL SELECT * FROM h UNION ALL SELECT * FROM i UNION ALL SELECT * FROM j`
	deepStmt, err := ParseStatement(deepSQL)
	if err != nil || deepStmt.Select == nil {
		t.Fatalf("ParseStatement deep failed: %v", err)
	}

	// Count visited nodes (must visit every CTE and subquery once).
	countNodes := func(root *SelectStmt) int {
		n := 0
		_ = WalkSelectStatements(root, func(*SelectStmt) error {
			n++
			return nil
		})
		return n
	}
	if got := countNodes(stmt.Select); got < 5 {
		t.Fatalf("WalkSelectStatements(cteSQL) visited %d nodes, want >= 5", got)
	}
	if got := countNodes(deepStmt.Select); got < 11 {
		t.Fatalf("WalkSelectStatements(deepSQL) visited %d nodes, want >= 11", got)
	}

	// BindColumnTypes + ResolveUnknownLiterals on both normal and >9 SelectStmt queries.
	colFn := func(table, ptr string) SQLType { return SQLTypeInt8 }
	if err := BindColumnTypes(stmt.Select, colFn); err != nil {
		t.Fatalf("BindColumnTypes(cteSQL) failed: %v", err)
	}
	if err := BindColumnTypes(deepStmt.Select, colFn); err != nil {
		t.Fatalf("BindColumnTypes(deepSQL) failed: %v", err)
	}
	if err := CoerceUnknownLiterals(stmt, nil, time.Unix(0, 0)); err != nil {
		t.Fatalf("CoerceUnknownLiterals(cteSQL) failed: %v", err)
	}

	// 3. Warm zero-alloc gates.
	gates := []struct {
		name string
		fn   func()
	}{
		{"walk_cte_5", func() { _ = WalkSelectStatements(stmt.Select, func(*SelectStmt) error { return nil }) }},
		{"names_rel_miss", func() { _ = namesRelativeTime(SQLTypeTimestamp, "2026-12-23T12:34:56Z") }},
		{"non_finite_nan", func() { _, _ = nonFinite("NaN", SQLTypeFloat8) }},
	}
	for _, g := range gates {
		if allocs := testing.AllocsPerRun(100, g.fn); allocs != 0 {
			t.Fatalf("zero-alloc gate %s failed: %.2f allocs/run", g.name, allocs)
		}
	}
}

func BenchmarkBindWalkAndLiterals(b *testing.B) {
	const cteSQL = `WITH a AS (SELECT id FROM t1), b AS (SELECT id FROM t2), c AS (SELECT a.id FROM a JOIN b ON a.id = b.id) SELECT c.id FROM c WHERE c.id IN (SELECT id FROM t3)`
	stmt, err := ParseStatement(cteSQL)
	if err != nil {
		b.Fatal(err)
	}
	colFn := func(table, ptr string) SQLType { return SQLTypeInt8 }
	now := time.Unix(0, 0)

	b.Run("walk_cte_5", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = WalkSelectStatements(stmt.Select, func(*SelectStmt) error { return nil })
		}
	})
	b.Run("bind_column_types_cte_5", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = BindColumnTypes(stmt.Select, colFn)
		}
	})
	b.Run("coerce_unknown_literals_cte_5", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = CoerceUnknownLiterals(stmt, nil, now)
		}
	})
	b.Run("names_relative_time_miss", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = namesRelativeTime(SQLTypeTimestamp, "2026-12-23T12:34:56Z")
		}
	})
}
