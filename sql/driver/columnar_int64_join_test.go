package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

func execBulkInsert(tb testing.TB, sess *Session, table string, cols string, n int, rowFn func(i int) string) {
	tb.Helper()
	ctx := context.Background()
	const chunk = 128
	var b strings.Builder
	for start := 0; start < n; start += chunk {
		end := min(start+chunk, n)
		b.Reset()
		fmt.Fprintf(&b, "INSERT INTO %s (%s) VALUES ", table, cols)
		for i := start; i < end; i++ {
			if i > start {
				b.WriteByte(',')
			}
			b.WriteByte('(')
			b.WriteString(rowFn(i))
			b.WriteByte(')')
		}
		if _, err := sess.Exec(ctx, b.String()); err != nil {
			tb.Fatalf("bulk insert %s [%d..%d): %v", table, start, end, err)
		}
	}
}

func queryAllRowsStr(tb testing.TB, sess *Session, sql string) []string {
	tb.Helper()
	rows, err := sess.Query(context.Background(), sql)
	if err != nil {
		tb.Fatalf("query %q: %v", sql, err)
	}
	defer rows.Close()
	cols := len(rows.Columns())
	var out []string
	for rows.Next() {
		var sb strings.Builder
		for i := range cols {
			if i > 0 {
				sb.WriteByte('|')
			}
			c := rows.Cell(i)
			if c.IsNull() {
				sb.WriteString("NULL")
			} else if v, ok := c.Int64(); ok {
				fmt.Fprintf(&sb, "%d", v)
			} else {
				sb.WriteString(c.String())
			}
		}
		out = append(out, sb.String())
	}
	return out
}

func TestColumnarInt64JoinDifferentialParity(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "coljoin.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	// Create paired USING columnar (*_c) and standard row (*_r) tables.
	for _, suf := range []struct {
		tag  string
		opts string
	}{{"c", " USING columnar"}, {"r", ""}} {
		ddls := []string{
			fmt.Sprintf(`CREATE TABLE dim_u_%s (k BIGINT PRIMARY KEY, grp BIGINT, w BIGINT)%s`, suf.tag, suf.opts),
			fmt.Sprintf(`CREATE TABLE dim_d_%s (id BIGINT PRIMARY KEY, k BIGINT, grp BIGINT, w BIGINT)%s`, suf.tag, suf.opts),
			fmt.Sprintf(`CREATE TABLE dim_null_%s (id BIGINT PRIMARY KEY, k BIGINT)%s`, suf.tag, suf.opts),
			fmt.Sprintf(`CREATE TABLE dim_empty_%s (k BIGINT PRIMARY KEY)%s`, suf.tag, suf.opts),
			fmt.Sprintf(`CREATE TABLE fact_%s (id BIGINT PRIMARY KEY, k BIGINT, grp BIGINT, amt BIGINT)%s`, suf.tag, suf.opts),
		}
		for _, ddl := range ddls {
			if _, err := sess.Exec(ctx, ddl); err != nil {
				t.Fatalf("ddl %s: %v", ddl, err)
			}
		}
		// Unique dim: 200 keys (even multiples of 10).
		execBulkInsert(t, sess, "dim_u_"+suf.tag, "k, grp, w", 200, func(i int) string {
			return fmt.Sprintf("%d, %d, %d", i*10, i%5, (i+1)*3)
		})
		// Duplicate + nullable dim: 300 rows with repeated k and NULLs.
		execBulkInsert(t, sess, "dim_d_"+suf.tag, "id, k, grp, w", 300, func(i int) string {
			k := fmt.Sprintf("%d", (i%60)*10)
			if i%13 == 0 {
				k = "NULL"
			}
			return fmt.Sprintf("%d, %s, %d, %d", i+1, k, i%4, i+10)
		})
		// Dim with NULL for NOT IN 3VL check.
		execBulkInsert(t, sess, "dim_null_"+suf.tag, "id, k", 50, func(i int) string {
			if i == 7 {
				return fmt.Sprintf("%d, NULL", i+1)
			}
			return fmt.Sprintf("%d, %d", i+1, i*10)
		})
		// Fact: 1200 rows with hits, misses, duplicates, and NULL keys.
		execBulkInsert(t, sess, "fact_"+suf.tag, "id, k, grp, amt", 1200, func(i int) string {
			k := fmt.Sprintf("%d", (i*3)%2500)
			if i%11 == 0 {
				k = "NULL"
			}
			return fmt.Sprintf("%d, %s, %d, %d", i+1, k, i%6, (i%100)+1)
		})
	}

	cases := []struct {
		name      string
		queryTmpl string // %s replaced by "c" or "r"
		orderFree bool
	}{
		{"InnerUniqueCount", `SELECT COUNT(*) FROM fact_%s f JOIN dim_u_%s d ON d.k = f.k`, false},
		{"InnerUniqueSumMinMax", `SELECT COUNT(*), SUM(f.amt), MIN(f.amt), MAX(f.amt) FROM fact_%s f JOIN dim_u_%s d ON d.k = f.k`, false},
		{"InnerUniqueDimFilter", `SELECT COUNT(*), SUM(f.amt) FROM fact_%s f JOIN dim_u_%s d ON d.k = f.k WHERE d.grp >= 2 AND f.amt >= 20`, false},
		{"InnerDupCount", `SELECT COUNT(*) FROM fact_%s f JOIN dim_d_%s d ON d.k = f.k`, false},
		{"InnerDupSumBothSides", `SELECT COUNT(*), SUM(f.amt), SUM(d.w) FROM fact_%s f JOIN dim_d_%s d ON f.k = d.k WHERE f.grp < 4`, false},
		{"InnerDupGroupBy", `SELECT f.grp, COUNT(*), SUM(f.amt) FROM fact_%s f JOIN dim_d_%s d ON d.k = f.k GROUP BY f.grp ORDER BY f.grp ASC`, false},
		{"InnerEmptyDim", `SELECT COUNT(*) FROM fact_%s f JOIN dim_empty_%s d ON d.k = f.k`, false},
		{"ExistsUniqueCount", `SELECT COUNT(*) FROM fact_%s f WHERE EXISTS (SELECT 1 FROM dim_u_%s d WHERE d.k = f.k)`, false},
		{"ExistsReversedCorr", `SELECT COUNT(*), SUM(f.amt) FROM fact_%s f WHERE EXISTS (SELECT 1 FROM dim_u_%s d WHERE f.k = d.k)`, false},
		{"ExistsDupNoMultiply", `SELECT COUNT(*), SUM(f.amt) FROM fact_%s f WHERE EXISTS (SELECT 1 FROM dim_d_%s d WHERE d.k = f.k)`, false},
		{"ExistsWithFilters", `SELECT COUNT(*), SUM(f.amt) FROM fact_%s f WHERE f.grp >= 2 AND EXISTS (SELECT 1 FROM dim_u_%s d WHERE d.k = f.k AND d.grp = 1)`, false},
		{"ExistsGroupBy", `SELECT grp, COUNT(*), SUM(amt) FROM fact_%s f WHERE EXISTS (SELECT 1 FROM dim_u_%s d WHERE d.k = f.k) GROUP BY grp`, true},
		{"ExistsEmptyDim", `SELECT COUNT(*) FROM fact_%s f WHERE EXISTS (SELECT 1 FROM dim_empty_%s d WHERE d.k = f.k)`, false},
		{"NotExistsUnique", `SELECT COUNT(*) FROM fact_%s f WHERE NOT EXISTS (SELECT 1 FROM dim_u_%s d WHERE d.k = f.k)`, false},
		{"NotExistsDupNullable", `SELECT COUNT(*), SUM(f.amt) FROM fact_%s f WHERE NOT EXISTS (SELECT 1 FROM dim_d_%s d WHERE d.k = f.k)`, false},
		{"NotExistsEmptyDim", `SELECT COUNT(*) FROM fact_%s f WHERE NOT EXISTS (SELECT 1 FROM dim_empty_%s d WHERE d.k = f.k)`, false},
		{"NotExistsWithOuterFilter", `SELECT COUNT(*) FROM fact_%s f WHERE f.amt >= 50 AND NOT EXISTS (SELECT 1 FROM dim_u_%s d WHERE d.k = f.k AND d.grp = 0)`, false},
		{"InUnique", `SELECT COUNT(*) FROM fact_%s WHERE k IN (SELECT k FROM dim_u_%s)`, false},
		{"InDupNullable", `SELECT COUNT(*), SUM(amt) FROM fact_%s WHERE k IN (SELECT k FROM dim_d_%s WHERE grp >= 1)`, false},
		{"InEmptyDim", `SELECT COUNT(*) FROM fact_%s WHERE k IN (SELECT k FROM dim_empty_%s)`, false},
		{"NotInWithNull3VL", `SELECT COUNT(*) FROM fact_%s WHERE k NOT IN (SELECT k FROM dim_null_%s)`, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sqlC := fmt.Sprintf(tc.queryTmpl, "c", "c")
			sqlR := fmt.Sprintf(tc.queryTmpl, "r", "r")
			got := queryAllRowsStr(t, sess, sqlC)
			want := queryAllRowsStr(t, sess, sqlR)
			if tc.orderFree {
				sort.Strings(got)
				sort.Strings(want)
			}
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("parity mismatch:\n sql=%s\n got=%v\nwant=%v", sqlC, got, want)
			}
		})
	}
}

func BenchmarkColumnarInt64Join65k(b *testing.B) {
	ctx := context.Background()
	db, err := Open(filepath.Join(b.TempDir(), "coljoinbench.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer sess.Close()

	const (
		nDim  = 4_096
		nFact = 65_536
	)
	for _, suf := range []struct {
		tag  string
		opts string
	}{{"c", " USING columnar"}, {"r", ""}} {
		for _, ddl := range []string{
			fmt.Sprintf(`CREATE TABLE bdim_%s (k BIGINT PRIMARY KEY)%s`, suf.tag, suf.opts),
			fmt.Sprintf(`CREATE TABLE bfact1_%s (id BIGINT PRIMARY KEY, k BIGINT NOT NULL)%s`, suf.tag, suf.opts),
			fmt.Sprintf(`CREATE TABLE bfact10_%s (id BIGINT PRIMARY KEY, k BIGINT NOT NULL)%s`, suf.tag, suf.opts),
		} {
			if _, err := sess.Exec(ctx, ddl); err != nil {
				b.Fatal(err)
			}
		}
		execBulkInsert(b, sess, "bdim_"+suf.tag, "k", nDim, func(i int) string {
			return fmt.Sprintf("%d", i*100)
		})
		for _, pct := range []int{1, 10} {
			tbl := fmt.Sprintf("bfact%d_%s", pct, suf.tag)
			execBulkInsert(b, sess, tbl, "id, k", nFact, func(i int) string {
				if i%100 < pct {
					return fmt.Sprintf("%d, %d", i+1, (i%nDim)*100)
				}
				return fmt.Sprintf("%d, %d", i+1, nDim*100+i*100+1)
			})
		}
	}

	benches := []struct {
		name string
		sql  string
	}{
		{"Exists_1pct/Columnar", `SELECT COUNT(*) FROM bfact1_c WHERE EXISTS (SELECT 1 FROM bdim_c WHERE bdim_c.k = bfact1_c.k)`},
		{"Exists_1pct/Row", `SELECT COUNT(*) FROM bfact1_r WHERE EXISTS (SELECT 1 FROM bdim_r WHERE bdim_r.k = bfact1_r.k)`},
		{"Exists_10pct/Columnar", `SELECT COUNT(*) FROM bfact10_c WHERE EXISTS (SELECT 1 FROM bdim_c WHERE bdim_c.k = bfact10_c.k)`},
		{"Exists_10pct/Row", `SELECT COUNT(*) FROM bfact10_r WHERE EXISTS (SELECT 1 FROM bdim_r WHERE bdim_r.k = bfact10_r.k)`},
		{"In_1pct/Columnar", `SELECT COUNT(*) FROM bfact1_c WHERE k IN (SELECT k FROM bdim_c)`},
		{"Inner_1pct/Columnar", `SELECT COUNT(*) FROM bfact1_c JOIN bdim_c ON bdim_c.k = bfact1_c.k`},
		{"Inner_10pct/Columnar", `SELECT COUNT(*) FROM bfact10_c JOIN bdim_c ON bdim_c.k = bfact10_c.k`},
	}
	for _, tc := range benches {
		p, err := sess.Prepare(ctx, tc.sql)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name, func(b *testing.B) {
			// Warmup
			rows, err := p.Query(ctx, nil)
			if err != nil {
				b.Fatal(err)
			}
			rows.Next()
			_ = rows.Cell(0)
			rows.Close()
			b.ResetTimer()
			b.ReportAllocs()
			for range b.N {
				rows, err := p.Query(ctx, nil)
				if err != nil {
					b.Fatal(err)
				}
				rows.Next()
				_ = rows.Cell(0)
				rows.Close()
			}
		})
		_ = p.Close()
	}
}
