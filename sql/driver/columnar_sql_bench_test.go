package driver_test

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/sql/driver"
)

func setupOrdersBenchDB(b *testing.B, columnar bool, rows int) string {
	b.Helper()
	path := filepath.Join(b.TempDir(), fmt.Sprintf("orders_col_%t.vdb", columnar))
	db, err := sql.Open("vibedb", path)
	if err != nil {
		b.Fatalf("sql.Open: %v", err)
	}
	ddl := `CREATE TABLE orders (
		id BIGINT PRIMARY KEY,
		status INTEGER,
		amount BIGINT,
		price DOUBLE PRECISION,
		active BOOLEAN,
		region TEXT
	)`
	if columnar {
		ddl += ` USING columnar`
	}
	if _, err := db.Exec(ddl); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	const chunk = 64
	for start := 1; start <= rows; start += chunk {
		end := start + chunk - 1
		if end > rows {
			end = rows
		}
		var sb strings.Builder
		sb.WriteString(`INSERT INTO orders (id, status, amount, price, active, region) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "(%d, %d, %d, %.2f, %t, 'region-%d')",
				id, id%5, id*10, float64(id)*1.5, id%2 == 0, id%4)
		}
		if _, err := db.Exec(sb.String()); err != nil {
			b.Fatalf("bulk INSERT %d..%d: %v", start, end, err)
		}
	}
	if err := db.Close(); err != nil {
		b.Fatalf("db.Close: %v", err)
	}
	return path
}

func BenchmarkEndToEndSQLColumnarVsDocument(b *testing.B) {
	const benchRows = 20000
	const q = `SELECT SUM(amount), COUNT(*) FROM orders WHERE status = 1`

	colPath := setupOrdersBenchDB(b, true, benchRows)
	docPath := setupOrdersBenchDB(b, false, benchRows)

	for _, tc := range []struct {
		name string
		path string
	}{
		{"VCSB_Columnar_TypedRuntime", colPath},
		{"VCS1_Document_TypedRuntime", docPath},
	} {
		b.Run(tc.name, func(b *testing.B) {
			ctx := context.Background()
			rt, err := driver.Open(tc.path)
			if err != nil {
				b.Fatalf("driver.Open: %v", err)
			}
			defer func() { _ = rt.Close() }()
			sess, err := rt.NewSession(ctx)
			if err != nil {
				b.Fatalf("NewSession: %v", err)
			}
			defer func() { _ = sess.Close() }()
			ps, err := sess.Prepare(ctx, q)
			if err != nil {
				b.Fatalf("Prepare: %v", err)
			}
			defer func() { _ = ps.Close() }()

			// Warm up
			res, err := ps.Query(ctx, nil)
			if err != nil {
				b.Fatalf("warmup Query: %v", err)
			}
			if !res.Next() {
				b.Fatalf("expected 1 row")
			}
			_ = res.Close()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := ps.Query(ctx, nil)
				if err != nil {
					b.Fatalf("Query: %v", err)
				}
				if !res.Next() {
					b.Fatalf("expected 1 row")
				}
				if err := res.Close(); err != nil {
					b.Fatalf("Close: %v", err)
				}
			}
		})
	}

	for _, tc := range []struct {
		name string
		path string
	}{
		{"VCSB_Columnar_DatabaseSQL", colPath},
		{"VCS1_Document_DatabaseSQL", docPath},
	} {
		b.Run(tc.name, func(b *testing.B) {
			db, err := sql.Open("vibedb", tc.path)
			if err != nil {
				b.Fatalf("sql.Open: %v", err)
			}
			defer func() { _ = db.Close() }()
			stmt, err := db.Prepare(q)
			if err != nil {
				b.Fatalf("Prepare: %v", err)
			}
			defer func() { _ = stmt.Close() }()

			var sumAmt, cnt int64
			if err := stmt.QueryRow().Scan(&sumAmt, &cnt); err != nil {
				b.Fatalf("warmup Scan: %v", err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := stmt.QueryRow().Scan(&sumAmt, &cnt); err != nil {
					b.Fatalf("Scan: %v", err)
				}
			}
		})
	}
}
