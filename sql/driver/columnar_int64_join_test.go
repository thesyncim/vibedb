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

func copyWideInt64Table(tb testing.TB, sess *Session, tbl string, cols []string, rows int, batches []CopyColumnBatch) {
	tb.Helper()
	ctx := context.Background()
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		tb.Fatalf("begin %s: %v", tbl, err)
	}
	bw, ok, err := sess.BeginCopyBulk(ctx, tbl, cols)
	if err != nil || !ok || bw == nil {
		_ = sess.Rollback(ctx)
		tb.Fatalf("BeginCopyBulk %s: ok=%v err=%v", tbl, ok, err)
	}
	const chunk = 4096
	for start := 0; start < rows; start += chunk {
		n := min(chunk, rows-start)
		sub := make([]CopyColumnBatch, len(batches))
		for c, b := range batches {
			nulls, nc := copyTestNulls(n, func(i int) bool {
				idx := start + i
				return len(b.Nulls) > idx>>6 && (b.Nulls[idx>>6]>>uint(idx&63))&1 != 0
			})
			sub[c] = CopyColumnBatch{
				Kind:      b.Kind,
				Ints:      b.Ints[start : start+n],
				Nulls:     nulls,
				NullCount: nc,
			}
		}
		if err := bw.WriteBatch(sub, n); err != nil {
			bw.Close()
			_ = sess.Rollback(ctx)
			tb.Fatalf("WriteBatch %s [%d..%d): %v", tbl, start, start+n, err)
		}
	}
	bw.Close()
	if err := sess.Commit(ctx); err != nil {
		tb.Fatalf("commit %s: %v", tbl, err)
	}
}

func TestColumnarInt64JoinWideDoDParity(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "coljoin_dod.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	const (
		nDim  = 512
		nFact = 16_384
	)
	dimU := make([]int64, nDim)
	for i := range nDim {
		dimU[i] = 100_000 + int64(i)*100 // [100_000, 151_100]
	}
	dimDID := make([]int64, nDim)
	dimDK := make([]int64, nDim)
	dimDW := make([]int64, nDim)
	dimDNulls, dimDNC := copyTestNulls(nDim, func(i int) bool { return i%17 == 0 })
	for i := range nDim {
		dimDID[i] = int64(i + 1)
		dimDK[i] = 100_000 + int64((i%128)*100)
		dimDW[i] = int64(i + 10)
	}

	factID := make([]int64, nFact)
	factK := make([]int64, nFact)
	factGrp := make([]int64, nFact)
	factNulls, factNC := copyTestNulls(nFact, func(i int) bool {
		// Entire mini-block 2 (rows 128..191) is NULL, plus sparse NULLs.
		return (i >= 128 && i < 192) || i%43 == 0
	})
	for i := range nFact {
		factID[i] = int64(i + 1)
		factGrp[i] = int64(i % 4)
		switch {
		case i < 2048:
			// Strictly below dimMin (100_000) -> mini-block min/max skip.
			factK[i] = 1_000 + int64(i)*10
		case i >= 2048 && i < 8192:
			// Overlapping [100_000, 151_100] with constant-stride misses (EncDoD).
			if i%100 < 5 {
				factK[i] = 100_000 + int64((i%nDim)*100)
			} else {
				factK[i] = 100_000 + int64(i)*10 + 1
			}
		default:
			// Strictly above dimMax (151_100) -> mini-block min/max skip.
			factK[i] = 500_000 + int64(i)*100 + 1
		}
	}

	noNullDim, _ := copyTestNulls(nDim, func(int) bool { return false })
	noNullFact, _ := copyTestNulls(nFact, func(int) bool { return false })
	for _, suf := range []struct {
		tag  string
		opts string
	}{{"c", " USING columnar"}, {"r", ""}} {
		for _, ddl := range []string{
			fmt.Sprintf(`CREATE TABLE wdim_u_%s (k BIGINT PRIMARY KEY)%s`, suf.tag, suf.opts),
			fmt.Sprintf(`CREATE TABLE wdim_d_%s (id BIGINT PRIMARY KEY, k BIGINT, w BIGINT)%s`, suf.tag, suf.opts),
			fmt.Sprintf(`CREATE TABLE wfact_%s (id BIGINT PRIMARY KEY, k BIGINT, grp BIGINT)%s`, suf.tag, suf.opts),
		} {
			if _, err := sess.Exec(ctx, ddl); err != nil {
				t.Fatalf("ddl %s: %v", ddl, err)
			}
		}
		copyWideInt64Table(t, sess, "wdim_u_"+suf.tag, []string{"k"}, nDim, []CopyColumnBatch{
			{Kind: CopyColumnInt64, Ints: dimU, Nulls: noNullDim},
		})
		copyWideInt64Table(t, sess, "wdim_d_"+suf.tag, []string{"id", "k", "w"}, nDim, []CopyColumnBatch{
			{Kind: CopyColumnInt64, Ints: dimDID, Nulls: noNullDim},
			{Kind: CopyColumnInt64, Ints: dimDK, Nulls: dimDNulls, NullCount: dimDNC},
			{Kind: CopyColumnInt64, Ints: dimDW, Nulls: noNullDim},
		})
		copyWideInt64Table(t, sess, "wfact_"+suf.tag, []string{"id", "k", "grp"}, nFact, []CopyColumnBatch{
			{Kind: CopyColumnInt64, Ints: factID, Nulls: noNullFact},
			{Kind: CopyColumnInt64, Ints: factK, Nulls: factNulls, NullCount: factNC},
			{Kind: CopyColumnInt64, Ints: factGrp, Nulls: noNullFact},
		})
	}

	cases := []struct {
		name string
		tmpl string
	}{
		{"InnerUniqueCount", `SELECT COUNT(*) FROM wfact_%s f JOIN wdim_u_%s d ON d.k = f.k`},
		{"InnerDupCount", `SELECT COUNT(*) FROM wfact_%s f JOIN wdim_d_%s d ON d.k = f.k`},
		{"InnerFiltered", `SELECT COUNT(*) FROM wfact_%s f JOIN wdim_u_%s d ON d.k = f.k WHERE f.grp >= 2`},
		{"ExistsUnique", `SELECT COUNT(*) FROM wfact_%s f WHERE EXISTS (SELECT 1 FROM wdim_u_%s d WHERE d.k = f.k)`},
		{"ExistsDup", `SELECT COUNT(*) FROM wfact_%s f WHERE EXISTS (SELECT 1 FROM wdim_d_%s d WHERE d.k = f.k)`},
		{"ExistsFiltered", `SELECT COUNT(*) FROM wfact_%s f WHERE f.grp = 1 AND EXISTS (SELECT 1 FROM wdim_u_%s d WHERE d.k = f.k)`},
		{"NotExistsUnique", `SELECT COUNT(*) FROM wfact_%s f WHERE NOT EXISTS (SELECT 1 FROM wdim_u_%s d WHERE d.k = f.k)`},
		{"NotExistsDupNullable", `SELECT COUNT(*) FROM wfact_%s f WHERE NOT EXISTS (SELECT 1 FROM wdim_d_%s d WHERE d.k = f.k)`},
		{"InUnique", `SELECT COUNT(*) FROM wfact_%s WHERE k IN (SELECT k FROM wdim_u_%s)`},
		{"InDupNullable", `SELECT COUNT(*) FROM wfact_%s WHERE k IN (SELECT k FROM wdim_d_%s)`},
		{"NotInNull3VL", `SELECT COUNT(*) FROM wfact_%s WHERE k NOT IN (SELECT k FROM wdim_d_%s)`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sqlC := fmt.Sprintf(tc.tmpl, "c", "c")
			sqlR := fmt.Sprintf(tc.tmpl, "r", "r")
			got := queryAllRowsStr(t, sess, sqlC)
			want := queryAllRowsStr(t, sess, sqlR)
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("parity mismatch:\n sql=%s\n got=%v\nwant=%v", sqlC, got, want)
			}
		})
	}
}

func BenchmarkColumnarInt64JoinWide65k(b *testing.B) {
	ctx := context.Background()
	db, err := Open(filepath.Join(b.TempDir(), "coljoin_wide_bench.vdb"))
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
	for _, ddl := range []string{
		`CREATE TABLE wbdim (k BIGINT PRIMARY KEY) USING columnar`,
		`CREATE TABLE wbfact1 (id BIGINT PRIMARY KEY, k BIGINT NOT NULL) USING columnar`,
		`CREATE TABLE wbfact10 (id BIGINT PRIMARY KEY, k BIGINT NOT NULL) USING columnar`,
	} {
		if _, err := sess.Exec(ctx, ddl); err != nil {
			b.Fatal(err)
		}
	}
	dimK := make([]int64, nDim)
	for i := range nDim {
		dimK[i] = int64(i * 100)
	}
	noNullDim, _ := copyTestNulls(nDim, func(int) bool { return false })
	copyWideInt64Table(b, sess, "wbdim", []string{"k"}, nDim, []CopyColumnBatch{
		{Kind: CopyColumnInt64, Ints: dimK, Nulls: noNullDim},
	})
	noNullFact, _ := copyTestNulls(nFact, func(int) bool { return false })
	for _, pct := range []int{1, 10} {
		ids := make([]int64, nFact)
		ks := make([]int64, nFact)
		for i := range nFact {
			ids[i] = int64(i + 1)
			if i%100 < pct {
				ks[i] = int64((i % nDim) * 100)
			} else {
				ks[i] = int64(nDim*100 + i*100 + 1)
			}
		}
		copyWideInt64Table(b, sess, fmt.Sprintf("wbfact%d", pct), []string{"id", "k"}, nFact, []CopyColumnBatch{
			{Kind: CopyColumnInt64, Ints: ids, Nulls: noNullFact},
			{Kind: CopyColumnInt64, Ints: ks, Nulls: noNullFact},
		})
	}

	benches := []struct {
		name string
		sql  string
	}{
		{"Exists_1pct", `SELECT COUNT(*) FROM wbfact1 WHERE EXISTS (SELECT 1 FROM wbdim WHERE wbdim.k = wbfact1.k)`},
		{"Exists_10pct", `SELECT COUNT(*) FROM wbfact10 WHERE EXISTS (SELECT 1 FROM wbdim WHERE wbdim.k = wbfact10.k)`},
		{"NotExists_1pct", `SELECT COUNT(*) FROM wbfact1 WHERE NOT EXISTS (SELECT 1 FROM wbdim WHERE wbdim.k = wbfact1.k)`},
		{"In_1pct", `SELECT COUNT(*) FROM wbfact1 WHERE k IN (SELECT k FROM wbdim)`},
		{"Inner_1pct", `SELECT COUNT(*) FROM wbfact1 JOIN wbdim ON wbdim.k = wbfact1.k`},
		{"Inner_10pct", `SELECT COUNT(*) FROM wbfact10 JOIN wbdim ON wbdim.k = wbfact10.k`},
	}
	for _, tc := range benches {
		p, err := sess.Prepare(ctx, tc.sql)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name, func(b *testing.B) {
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

func TestColumnarInt64JoinBitsetAndUnboundedParity(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "coljoin_bs_unb.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	// Unbounded 64-bit domain (span >> 4M, forces Hash+Bloom + inline range prefilter)
	// plus bounded domain with duplicates & NULLs (forces bitset fallback on dup INNER JOIN).
	const (
		nDim  = 256
		nFact = 8_192
		hiOff = int64(1) << 45
	)
	noNullD, _ := copyTestNulls(nDim, func(int) bool { return false })
	noNullF, _ := copyTestNulls(nFact, func(int) bool { return false })
	unbDim := make([]int64, nDim)
	for i := range nDim {
		if i == 0 {
			unbDim[i] = -hiOff
		} else {
			unbDim[i] = hiOff + int64(i)*1000
		}
	}
	unbFactID := make([]int64, nFact)
	unbFactK := make([]int64, nFact)
	unbFactNulls, unbFactNC := copyTestNulls(nFact, func(i int) bool { return i%53 == 0 })
	for i := range nFact {
		unbFactID[i] = int64(i + 1)
		switch i % 20 {
		case 0:
			unbFactK[i] = -hiOff
		case 1:
			unbFactK[i] = hiOff + int64((i%nDim)*1000)
		case 2:
			unbFactK[i] = 0 // strictly inside (-hiOff, +hiOff) but miss
		default:
			unbFactK[i] = hiOff + 500_000 + int64(i)*17
		}
	}
	for _, suf := range []struct{ tag, opts string }{{"c", " USING columnar"}, {"r", ""}} {
		for _, ddl := range []string{
			fmt.Sprintf(`CREATE TABLE udim_%s (k BIGINT PRIMARY KEY)%s`, suf.tag, suf.opts),
			fmt.Sprintf(`CREATE TABLE ufact_%s (id BIGINT PRIMARY KEY, k BIGINT)%s`, suf.tag, suf.opts),
		} {
			if _, err := sess.Exec(ctx, ddl); err != nil {
				t.Fatalf("ddl %s: %v", ddl, err)
			}
		}
		copyWideInt64Table(t, sess, "udim_"+suf.tag, []string{"k"}, nDim, []CopyColumnBatch{
			{Kind: CopyColumnInt64, Ints: unbDim, Nulls: noNullD},
		})
		copyWideInt64Table(t, sess, "ufact_"+suf.tag, []string{"id", "k"}, nFact, []CopyColumnBatch{
			{Kind: CopyColumnInt64, Ints: unbFactID, Nulls: noNullF},
			{Kind: CopyColumnInt64, Ints: unbFactK, Nulls: unbFactNulls, NullCount: unbFactNC},
		})
	}
	for _, tc := range []struct{ name, tmpl string }{
		{"UnboundedExists", `SELECT COUNT(*) FROM ufact_%s f WHERE EXISTS (SELECT 1 FROM udim_%s d WHERE d.k = f.k)`},
		{"UnboundedNotExists", `SELECT COUNT(*) FROM ufact_%s f WHERE NOT EXISTS (SELECT 1 FROM udim_%s d WHERE d.k = f.k)`},
		{"UnboundedIn", `SELECT COUNT(*) FROM ufact_%s WHERE k IN (SELECT k FROM udim_%s)`},
		{"UnboundedInner", `SELECT COUNT(*) FROM ufact_%s f JOIN udim_%s d ON d.k = f.k`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := queryAllRowsStr(t, sess, fmt.Sprintf(tc.tmpl, "c", "c"))
			want := queryAllRowsStr(t, sess, fmt.Sprintf(tc.tmpl, "r", "r"))
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("%s mismatch: got=%v want=%v", tc.name, got, want)
			}
		})
	}
}
